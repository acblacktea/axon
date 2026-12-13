// What an exchange does differently on the order path.
//
// The C++ counterpart of ems/base.py plus the four exchanges/<exchange>/ modules: this
// header is the interface, and each exchange supplies one instance of it from its
// own translation unit. ems_service.cpp holds no exchange knowledge at all.
//
// The table is NOT here to make the exchanges look alike. Their differences are
// load-bearing and documented throughout this codebase -- Deribit cancels by
// id alone, OKX accepts a request and rejects the order separately, Binance
// signs every message. The point is that each difference is stated ONCE, in a
// named field, instead of being rediscovered as `exchange == "..."` at every
// call site. It used to be spelled out in sixteen places, two of which were
// hand-kept copies of each other.

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include <string_view>

#include "axon/config.h"
#include "axon/core/decimal.h"
#include "axon/ems/ems_service.h"
#include "axon/ems/rate_limiter.h"
#include "axon/models/order.h"
#include "axon/exchanges/binance/binance_builder.h"
#include "axon/exchanges/binance/binance_rate_limit.h"
#include "axon/exchanges/bitget/bitget_builder.h"
#include "axon/exchanges/bitget/bitget_rate_limit.h"
#include "axon/exchanges/bybit/bybit_builder.h"
#include "axon/exchanges/bybit/bybit_rate_limit.h"
#include "axon/exchanges/deribit/deribit_builder.h"
#include "axon/exchanges/deribit/deribit_rate_limit.h"
#include "axon/exchanges/common/json_view.h"
#include "axon/exchanges/okx/okx_builder.h"
#include "axon/exchanges/okx/okx_rate_limit.h"

namespace axon::ems {

// One stack buffer serves every exchange, sized for the largest request any of
// them can produce. Checked here so an exchange whose limit grows past the others
// fails to compile rather than truncating an order.
inline constexpr std::size_t kMaxRequestBytes = exchanges::bybit::kMaxRequestBytes;
static_assert(kMaxRequestBytes >= exchanges::deribit::kMaxRequestBytes);
static_assert(kMaxRequestBytes >= exchanges::okx::kMaxRequestBytes);
static_assert(kMaxRequestBytes >= exchanges::binance::kMaxRequestBytes);
static_assert(kMaxRequestBytes >= exchanges::bitget::kMaxRequestBytes);

// Order-entry request ids start far above anything a session handshake
// consumes.
//
// This is not cosmetic. A session claims its own auth and subscribe replies by
// id before passing anything on, so an order that happened to draw the same id
// as the auth request would be read as a second authentication acknowledgement
// -- which on Deribit re-runs the subscription. Both counters used to start at
// 1, so the FIRST order on a connection could do exactly that.
inline constexpr std::int64_t kEmsFirstRequestId = 1'000'000;

// The mutable state behind order entry, one per EmsService: each exchange's
// request builder -- whose id counter correlates replies with requests -- and
// a scratch document for parsing replies.
//
// Owned by the EMS rather than kept in function-local statics, so the id
// counter and the EMS's table of requests awaiting a reply live and die
// together, and two EMS instances never share a counter. Like the EMS itself
// it is single-threaded: one EmsService is driven from one thread.
//
// Every exchange starts its ids at kEmsFirstRequestId. Only Deribit and Bybit
// strictly need it -- their sessions claim auth/subscribe replies by id on
// the same connection -- but one rule is easier to keep than four.
struct ExchangeState {
  exchanges::deribit::DeribitBuilder deribit{kEmsFirstRequestId};
  exchanges::okx::OkxBuilder okx{kEmsFirstRequestId};
  exchanges::bybit::BybitBuilder bybit{kEmsFirstRequestId};
  exchanges::binance::BinanceBuilder binance{kEmsFirstRequestId};
  exchanges::bitget::BitgetBuilder bitget{kEmsFirstRequestId};
  // Reply parsing scratch: sized once, reused, never reallocated per reply.
  exchanges::Document reply_doc{64 * 1024};

  // Reference data a builder depends on and an exchange's load_reference hook
  // keeps fresh -- OKX's instrument codes today. `in_flight` and
  // `next_attempt` (seconds, the EMS's clock) pace the fetch; `alive` lets a
  // late HTTP callback see that this state is gone.
  struct Reference {
    bool in_flight = false;
    double next_attempt = 0.0;
  };
  Reference okx_reference;
  std::shared_ptr<bool> alive = std::make_shared<bool>(true);

  // Each exchange's request limits, counted its own way (see rate_limiter.h).
  exchanges::binance::BinanceRateLimiter binance_limits;
  exchanges::okx::OkxRateLimiter okx_limits;
  exchanges::bybit::BybitRateLimiter bybit_limits;
  exchanges::bitget::BitgetRateLimiter bitget_limits;
  exchanges::deribit::DeribitRateLimiter deribit_limits;
};

// The rate limiter of one exchange, reached through the ExchangeOps table:
// one indirect call into a concrete type, inlined from there.
struct RateLimitOps {
  std::optional<std::string> (*check)(ExchangeState&, RequestKind, std::string_view symbol,
                                      double now);
  void (*record)(ExchangeState&, RequestKind, std::string_view symbol, double now);
  void (*observe)(ExchangeState&, const RateLimitFeedback&, double now);
  double (*utilisation)(ExchangeState&, double now);
  void (*configure)(ExchangeState&, const std::vector<RateLimitRule>&);
};

template <auto Member>
inline constexpr RateLimitOps kRateLimitOps{
    [](ExchangeState& s, RequestKind k, std::string_view sym, double now) {
      return (s.*Member).check(k, sym, now);
    },
    [](ExchangeState& s, RequestKind k, std::string_view sym, double now) {
      (s.*Member).record(k, sym, now);
    },
    [](ExchangeState& s, const RateLimitFeedback& f, double now) { (s.*Member).observe(f, now); },
    [](ExchangeState& s, double now) { return (s.*Member).utilisation(now); },
    [](ExchangeState& s, const std::vector<RateLimitRule>& r) { (s.*Member).configure(r); },
};

// What a builder needs beyond the request itself. Passed to every exchange so the
// signatures are uniform; an exchange ignores what it does not use.
struct BuildContext {
  // The builders. Never null when the EMS builds a request.
  ExchangeState* state;
  // Credentials. Null unless configured -- only Binance needs them per
  // request, because it signs each one rather than logging the session in.
  const ExchangeConfig* config;
  std::int64_t now_ms;
};

struct ExchangeOps {
  const char* name;

  // Binance and Bybit each need a second, order-entry-only connection. Deribit
  // and OKX send orders on the private stream they already have.
  bool own_trade_connection;

  // Deribit cancels and amends by order id alone. The others need the symbol,
  // which only the order store knows -- hence EmsService::set_order_lookup(),
  // and hence a cancel that fails locally when the order is not cached.
  bool needs_symbol;

  // Each returns the number of bytes written, or 0 if the request could not be
  // built. 0 is a rejection, not a retry: there is no second encoding.
  std::size_t (*build_place)(char* buf, std::size_t cap,
                             const models::OrderRequest& request,
                             const BuildContext& ctx, std::int64_t& id);
  std::size_t (*build_cancel)(char* buf, std::size_t cap,
                              std::string_view symbol, std::string_view order_id,
                              const BuildContext& ctx, std::int64_t& id);
  std::size_t (*build_modify)(char* buf, std::size_t cap,
                              const models::Order& existing,
                              std::optional<core::Qty> amount,
                              std::optional<core::Price> price,
                              const BuildContext& ctx, std::int64_t& id);

  // Interprets a reply the exchange itself called successful. The exchanges disagree
  // about what that means, which is the whole reason this is per-exchange: see
  // okx_ems.cpp.
  OrderResult (*interpret_reply)(std::string_view payload,
                                 const models::OrderRequest& request,
                                 ExchangeState& state);

  // The exchange's request limits: which windows each request counts
  // against. See rate_limiter.h.
  const RateLimitOps* rate_limits;

  // Reads what a reply -- success or error -- says about the account's
  // usage, and whether it says to stop. Null for an exchange that reports
  // nothing; local counting still applies.
  void (*read_rate_limits)(std::string_view payload, ExchangeState& state,
                           std::int64_t now_ms, RateLimitFeedback& out);

  // Applies the exchange's configuration to its builder once, at startup --
  // self-trade prevention today. Null for an exchange with nothing to set.
  void (*configure)(ExchangeState& state, const ExchangeConfig& config);

  // Loads, and periodically reloads, reference data the builders cannot work
  // without. Called at startup and then on every EmsService::poll(), so it
  // must cost one comparison when there is nothing to do. Null for an
  // exchange that needs none.
  void (*load_reference)(ExchangeState& state, const ExchangeConfig& config,
                         net::HttpClient& http, double now_seconds) = nullptr;
};

// The exchange this exchange name maps to, or nullptr if this build has no
// order-entry implementation for it. The ONLY place an exchange is chosen by name.
const ExchangeOps* ops_for(std::string_view exchange);

}  // namespace axon::ems
