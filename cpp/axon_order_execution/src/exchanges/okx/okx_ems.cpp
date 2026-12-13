#include "axon/exchanges/okx/okx_ems.h"

#include <memory>
#include <string>

#include <nlohmann/json.hpp>

#include "axon/util/logging.h"
#include "axon/util/metrics.h"
#include "axon/exchanges/common/json_view.h"

namespace axon::exchanges::okx {

using namespace axon::ems;
namespace {

auto& log() {
  static auto logger = util::get_logger("ems.okx");
  return logger;
}

// How long a loaded instrument table is trusted, and how soon a failed load is
// retried. New listings are rare; a missing table blocks all order entry.
constexpr double kReferenceRefreshSeconds = 3600.0;
constexpr double kReferenceRetrySeconds = 5.0;

// Loads instId -> instIdCode for every swap: OKX's WebSocket order operations
// accept nothing else (see OkxBuilder::set_instrument_code). One public REST
// read at startup, then hourly.
void load_reference(ExchangeState& state, const ExchangeConfig& config,
                    net::HttpClient& http, double now_seconds) {
  auto& ref = state.okx_reference;
  if (ref.in_flight || now_seconds < ref.next_attempt) {
    return;
  }
  ref.in_flight = true;

  net::HttpRequest req;
  req.host = std::string(kProductionRestHost);
  req.path = "/api/v5/public/instruments?instType=" + std::string(kInstType);
  if (config.is_testnet()) {
    req.headers.push_back({"x-simulated-trading", "1"});
  }
  http.submit(std::move(req), [&state, alive = std::weak_ptr<bool>(state.alive),
                               now_seconds](const net::HttpResponse& r) {
    if (alive.expired()) {
      return;  // the EMS that asked is gone
    }
    auto& done = state.okx_reference;
    done.in_flight = false;
    done.next_attempt = now_seconds + kReferenceRetrySeconds;

    if (!r.ok()) {
      AXON_LOG_ERROR(log(), "instrument list not loaded (HTTP %d %s); OKX orders are "
                            "refused until it is", r.status, r.error.c_str());
      return;
    }
    const auto j = nlohmann::json::parse(r.body, nullptr, false);
    if (j.is_discarded() || !j.contains("data") || !j["data"].is_array()) {
      AXON_LOG_ERROR(log(), "instrument list unreadable; OKX orders are refused until "
                            "it loads");
      return;
    }
    std::size_t loaded = 0;
    for (const auto& d : j["data"]) {
      if (!d.is_object() || !d.contains("instId") || !d["instId"].is_string() ||
          !d.contains("instIdCode") || !d["instIdCode"].is_number_integer()) {
        continue;
      }
      state.okx.set_instrument_code(d["instId"].get<std::string>(),
                                    d["instIdCode"].get<std::int64_t>());
      ++loaded;
    }
    if (loaded == 0) {
      AXON_LOG_ERROR(log(), "instrument list carried no instIdCode; OKX orders are "
                            "refused until it does");
      return;
    }
    done.next_attempt = now_seconds + kReferenceRefreshSeconds;
    AXON_LOG_INFO(log(), "loaded %zu instrument codes", loaded);
  });
}

// A request for an instrument with no code cannot be built. Said out loud:
// the EMS only knows the build failed.
void warn_if_unknown(const ExchangeState& state, std::string_view inst_id) {
  if (!state.okx.instrument_code(inst_id).has_value()) {
    AXON_LOG_WARN(log(), "no instIdCode for %.*s (%zu loaded): request refused", AXON_SV(inst_id),
                  state.okx.instrument_count());
  }
}

// OKX reports TWO outcomes per request: a top-level `code` for whether the
// request was processed, and an `sCode` PER ORDER for whether that order was
// accepted. The session checks the first; this checks the second.
//
// Missing this is how a rejected order reads as a successful one -- top-level
// code "0" with sCode "51008" (insufficient balance) is a perfectly normal
// shape.
std::optional<std::string> order_rejection(std::string_view payload,
                                           exchanges::Document& doc) {
  auto root = doc.parse_copy(payload);
  if (!root.has_value()) {
    return std::nullopt;
  }
  auto data = (*root)["data"].as_array();
  if (!data.has_value()) {
    return std::nullopt;
  }
  std::optional<std::string> rejection;
  data->for_each_object([&](exchanges::Object& entry) {
    if (rejection.has_value()) {
      return;
    }
    const auto s_code = entry["sCode"].as_string().value_or("0");
    if (s_code == "0") {
      return;
    }
    const auto s_msg = entry["sMsg"].as_string().value_or("");
    rejection = "okx rejected the order (sCode " + std::string(s_code) + "): " +
                std::string(s_msg);
  });
  return rejection;
}

std::size_t build_place(char* buf, std::size_t cap,
                        const models::OrderRequest& request, const BuildContext& ctx,
                        std::int64_t& id) {
  warn_if_unknown(*ctx.state, request.instrument);
  return ctx.state->okx.ws_place_order(buf, cap, request, id);
}

std::size_t build_cancel(char* buf, std::size_t cap, std::string_view symbol,
                         std::string_view order_id, const BuildContext& ctx,
                         std::int64_t& id) {
  warn_if_unknown(*ctx.state, symbol);
  return ctx.state->okx.ws_cancel_order(buf, cap, std::string(symbol),
                                   std::string(order_id), id);
}

std::size_t build_modify(char* buf, std::size_t cap,
                         const models::Order& existing,
                         std::optional<core::Qty> amount,
                         std::optional<core::Price> price, const BuildContext& ctx,
                         std::int64_t& id) {
  warn_if_unknown(*ctx.state, existing.instrument);
  return ctx.state->okx.ws_amend_order(buf, cap, existing.instrument,
                                  existing.order_id, amount, price, id);
}

// Acceptance of the REQUEST is not acceptance of the ORDER, so a reply OKX
// called successful still has to be inspected.
OrderResult interpret_reply(std::string_view payload,
                            const models::OrderRequest&, ExchangeState& state) {
  if (const auto rejection = order_rejection(payload, state.reply_doc);
      rejection.has_value()) {
    util::get_metrics().inc_order_rejected("okx", "exchange");
    return OrderResult{false, std::nullopt, *rejection};
  }
  return OrderResult{true, std::nullopt, {}};
}

// OKX reports no usage, only the refusal: code 50011 ("rate limit reached")
// or 50061 (sub-account limit), at the top level or per order in sCode.
bool is_throttle_code(std::string_view code) { return code == "50011" || code == "50061"; }

void read_rate_limits(std::string_view payload, ExchangeState& state, std::int64_t,
                      RateLimitFeedback& out) {
  auto root = state.reply_doc.parse_copy(payload);
  if (!root.has_value()) {
    return;
  }
  if (is_throttle_code((*root)["code"].as_string().value_or("0"))) {
    out.throttled = true;
    return;
  }
  if (auto data = (*root)["data"].as_array(); data.has_value()) {
    data->for_each_object([&](exchanges::Object& entry) {
      if (is_throttle_code(entry["sCode"].as_string().value_or("0"))) {
        out.throttled = true;
      }
    });
  }
}

void configure(ExchangeState& state, const ExchangeConfig& config) {
  state.okx.set_self_trade_prevention(config.self_trade_prevention);
}

}  // namespace

const ExchangeOps& ems_ops() {
  static const ExchangeOps kOps{
      "okx",
      /*own_trade_connection=*/false,  // orders ride the private stream
      /*needs_symbol=*/true,
      build_place, build_cancel, build_modify, interpret_reply,
      &kRateLimitOps<&ExchangeState::okx_limits>, read_rate_limits, configure, load_reference,
  };
  return kOps;
}

}  // namespace axon::exchanges::okx
