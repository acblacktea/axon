#include "axon/exchanges/bitget/bitget_ems.h"

#include <string>

#include "axon/util/metrics.h"
#include "axon/exchanges/bitget/bitget_builder.h"
#include "axon/exchanges/common/json_view.h"

namespace axon::exchanges::bitget {

using namespace axon::ems;
namespace {

std::size_t build_place(char* buf, std::size_t cap, const models::OrderRequest& request,
                        const BuildContext& ctx, std::int64_t& id) {
  return ctx.state->bitget.ws_place_order(buf, cap, request, id);
}

std::size_t build_cancel(char* buf, std::size_t cap, std::string_view symbol,
                         std::string_view order_id, const BuildContext& ctx,
                         std::int64_t& id) {
  return ctx.state->bitget.ws_cancel_order(buf, cap, symbol, order_id, id);
}

std::size_t build_modify(char* buf, std::size_t cap, const models::Order& existing,
                         std::optional<core::Qty> amount, std::optional<core::Price> price,
                         const BuildContext& ctx, std::int64_t& id) {
  return ctx.state->bitget.ws_modify_order(buf, cap, existing.instrument, existing.order_id,
                                           amount, price, id);
}

// A reply with code "0" is an accepted order: Bitget reports a rejection as
// event "error" with a non-zero code, which the session already turns into a
// failed reply. Unlike OKX there is no second, per-order verdict to check.
//
// A post-only order that would cross is the exception that proves it: it is
// ACCEPTED here, and its cancellation (post_only_fill_cancel) arrives on the
// order feed.
OrderResult interpret_reply(std::string_view, const models::OrderRequest&, ExchangeState&) {
  return OrderResult{true, std::nullopt, {}};
}

// The refusal codes that mean "slow down". The rateLimit echo in a reply is
// not used: the demo service answers a modify with {"limit":"0",
// "remaining":"0"}, which read literally would halt order entry.
bool is_throttle_code(std::string_view code) {
  return code == "429" || code == "30006" || code == "30007" || code == "40500";
}

void read_rate_limits(std::string_view payload, ExchangeState& state, std::int64_t,
                      RateLimitFeedback& out) {
  auto root = state.reply_doc.parse_copy(payload);
  if (!root.has_value()) {
    return;
  }
  const auto code = (*root)["code"].as_int();
  if (code.has_value() && is_throttle_code(std::to_string(*code))) {
    out.throttled = true;
  }
}

void configure(ExchangeState& state, const ExchangeConfig& config) {
  state.bitget.set_self_trade_prevention(config.self_trade_prevention);
}

}  // namespace

const ExchangeOps& ems_ops() {
  static const ExchangeOps kOps{
      "bitget",
      /*own_trade_connection=*/false,  // orders ride the private stream
      /*needs_symbol=*/true,
      build_place, build_cancel, build_modify, interpret_reply,
      &kRateLimitOps<&ExchangeState::bitget_limits>, read_rate_limits, configure, nullptr,
  };
  return kOps;
}

}  // namespace axon::exchanges::bitget
