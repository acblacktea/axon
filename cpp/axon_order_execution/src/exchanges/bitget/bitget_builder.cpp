#include "axon/exchanges/bitget/bitget_builder.h"

#include "axon/net/crypto_lite.h"

namespace axon::exchanges::bitget {

using axon::exchanges::detail::Writer;

// ---------------------------------------------------------------------------
std::string BitgetBuilder::ws_signature(std::string_view api_secret,
                                        std::int64_t timestamp_seconds) {
  const std::string pre_sign = std::to_string(timestamp_seconds) + "GET/user/verify";
  const auto digest = net::hmac_sha256(api_secret, pre_sign);
  return net::base64_encode(digest.data(), digest.size());  // base64, as OKX
}

std::size_t BitgetBuilder::ws_login(char* out, std::size_t cap, std::string_view api_key,
                                    std::string_view passphrase,
                                    std::string_view api_secret,
                                    std::int64_t timestamp_seconds) {
  const std::string signature = ws_signature(api_secret, timestamp_seconds);
  Writer w(out, cap);
  w.raw(R"({"op":"login","args":[{"apiKey":)");
  w.json_string(api_key);
  w.raw(R"(,"passphrase":)");
  w.json_string(passphrase);
  w.raw(R"(,"timestamp":")");
  w.integer(timestamp_seconds);
  w.raw(R"(","sign":)");
  w.json_string(signature);
  w.raw("}]}");
  return w.written(out);
}

std::size_t BitgetBuilder::ws_subscribe(char* out, std::size_t cap,
                                        const std::string_view* topics,
                                        std::size_t count) noexcept {
  Writer w(out, cap);
  w.raw(R"({"op":"subscribe","args":[)");
  for (std::size_t i = 0; i < count; ++i) {
    if (i > 0) {
      w.raw(",");
    }
    w.raw(R"({"instType":")");
    w.raw(kPrivateInstType);
    w.raw(R"(","topic":)");
    w.json_string(topics[i]);
    w.raw("}");
  }
  w.raw("]}");
  return w.written(out);
}

// ---------------------------------------------------------------------------
namespace {

// {"op":"trade","id":"<id>","topic":"<topic>","category":"usdt-futures","args":[{
void open_trade(Writer& w, std::int64_t id, std::string_view topic) noexcept {
  w.raw(R"({"op":"trade","id":")");
  w.integer(id);
  w.raw(R"(","topic":")");
  w.raw(topic);
  w.raw(R"(","category":")");
  w.raw(kWsCategory);
  w.raw(R"(","args":[{)");
}

std::size_t close_trade(Writer& w, const char* origin) noexcept {
  w.raw("}]}");
  return w.written(origin);
}

}  // namespace

std::size_t BitgetBuilder::ws_place_order(char* out, std::size_t cap,
                                          const models::OrderRequest& req,
                                          std::int64_t& out_id) noexcept {
  const std::int64_t id = next_id();
  out_id = id;
  Writer w(out, cap);
  open_trade(w, id, "place-order");

  w.raw(R"("symbol":)");
  w.json_string(req.instrument);
  w.raw(R"(,"side":")");
  w.raw(req.side == models::OrderSide::kBuy ? "buy" : "sell");

  const bool limit = req.order_type == models::OrderType::kLimit;
  w.raw(R"(","orderType":")");
  w.raw(limit ? "limit" : "market");
  w.raw("\"");

  // Quantity in the BASE coin for USDT futures, as a string.
  w.raw(R"(,"qty":")");
  w.decimal(req.amount);
  w.raw("\"");

  if (limit && req.price.has_value()) {
    w.raw(R"(,"price":")");
    w.decimal(*req.price);
    w.raw("\"");
  }

  // Post-only is a time-in-force here. A post-only order that would cross is
  // ACCEPTED and then cancelled (cancelReason post_only_fill_cancel), not
  // refused at entry.
  if (limit) {
    w.raw(R"(,"timeInForce":")");
    w.raw(req.post_only ? "post_only" : "gtc");
    w.raw("\"");
  }

  // Every order carries a client order id; see OrderRequest::exchange_client_id.
  w.raw(R"(,"clientOid":)");
  w.json_string(req.exchange_client_id());

  if (stp_ != models::SelfTradePrevention::kExchangeDefault) {
    w.raw(R"(,"stpMode":")");
    switch (stp_) {
      case models::SelfTradePrevention::kCancelTaker:
        w.raw("cancel_taker");
        break;
      case models::SelfTradePrevention::kCancelMaker:
        w.raw("cancel_maker");
        break;
      case models::SelfTradePrevention::kCancelBoth:
        w.raw("cancel_both");
        break;
      case models::SelfTradePrevention::kExchangeDefault:
        break;
    }
    w.raw("\"");
  }
  return close_trade(w, out);
}

std::size_t BitgetBuilder::ws_cancel_order(char* out, std::size_t cap,
                                           std::string_view symbol,
                                           std::string_view order_id,
                                           std::int64_t& out_id) noexcept {
  const std::int64_t id = next_id();
  out_id = id;
  Writer w(out, cap);
  open_trade(w, id, "cancel-order");
  w.raw(R"("orderId":)");
  w.json_string(order_id);
  w.raw(R"(,"symbol":)");
  w.json_string(symbol);
  return close_trade(w, out);
}

std::size_t BitgetBuilder::ws_modify_order(char* out, std::size_t cap,
                                           std::string_view symbol,
                                           std::string_view order_id,
                                           std::optional<core::Qty> amount,
                                           std::optional<core::Price> price,
                                           std::int64_t& out_id) noexcept {
  if (!amount.has_value() && !price.has_value()) {
    return 0;  // nothing to change; Bitget refuses an empty modify
  }
  const std::int64_t id = next_id();
  out_id = id;
  Writer w(out, cap);
  open_trade(w, id, "modify-order");
  w.raw(R"("orderId":)");
  w.json_string(order_id);
  w.raw(R"(,"symbol":)");
  w.json_string(symbol);
  if (amount.has_value()) {
    w.raw(R"(,"qty":")");
    w.decimal(*amount);
    w.raw("\"");
  }
  if (price.has_value()) {
    w.raw(R"(,"price":")");
    w.decimal(*price);
    w.raw("\"");
  }
  return close_trade(w, out);
}

}  // namespace axon::exchanges::bitget
