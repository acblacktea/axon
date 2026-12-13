// Bitget UTA (API v3): outbound message builder.
//
// One instrument category, USDT-FUTURES, covers both the crypto perpetuals
// (BTCUSDT) and the TradFi ones (TSLAUSDT, XAUUSDT, ...): same symbols space,
// same order operations, same feed. Nothing here distinguishes them.
//
// Signing:
//   WebSocket login: base64(HMAC_SHA256(secret, ts + "GET" + "/user/verify")),
//   ts a SECOND-resolution epoch as a string. Bitget's prose says
//   milliseconds; the demo service accepts seconds, and so do its SDK and
//   ccxt. Verified against wspap.bitget.com on 2026-12-13.
//   REST: base64(HMAC_SHA256(secret, ts_ms + METHOD + path?query + body)) --
//   milliseconds there. In bitget_oms.cpp.
//
// Orders are not signed one by one: they ride the logged-in private
// connection as {"op":"trade","topic":"place-order",...}, like OKX's.
//
// CASING IS PER INTERFACE, and a wrong one is refused:
//   WebSocket trade ops   category  "usdt-futures"  (lowercase, envelope level)
//   private subscriptions instType  "UTA"
//   REST                  category  "USDT-FUTURES"  (uppercase)
//
// ONE-WAY POSITION MODE ONLY. The engine's orders say buy or sell, never
// "open long" or "close short", so no posSide is sent -- which a hedge-mode
// account refuses. The account must be in one_way_mode.

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "axon/core/decimal.h"
#include "axon/models/order.h"
#include "axon/exchanges/common/json_writer.h"

namespace axon::exchanges::bitget {

inline constexpr std::string_view kExchangeName = "bitget";

inline constexpr std::string_view kProductionHost = "ws.bitget.com";
inline constexpr std::string_view kTestnetHost = "wspap.bitget.com";  // demo trading
inline constexpr std::string_view kPrivatePath = "/v3/ws/private";
// REST is one host for both; demo is selected by the header below.
inline constexpr std::string_view kRestHost = "api.bitget.com";
inline constexpr std::string_view kDemoHeader = "paptrading";

inline constexpr std::string_view kWsCategory = "usdt-futures";
inline constexpr std::string_view kRestCategory = "USDT-FUTURES";
inline constexpr std::string_view kPrivateInstType = "UTA";

inline constexpr std::string_view kOrderTopic = "order";
inline constexpr std::string_view kFillTopic = "fill";
inline constexpr std::string_view kAccountTopic = "account";

inline constexpr std::size_t kMaxRequestBytes = 1024;

class BitgetBuilder {
 public:
  explicit BitgetBuilder(std::int64_t first_id = 1) noexcept : next_id_(first_id) {}

  // Sent as stpMode on every new order.
  void set_self_trade_prevention(models::SelfTradePrevention stp) noexcept { stp_ = stp; }

  // --- session -------------------------------------------------------------

  // {"op":"login","args":[{apiKey, passphrase, timestamp, sign}]}
  static std::size_t ws_login(char* out, std::size_t cap, std::string_view api_key,
                              std::string_view passphrase, std::string_view api_secret,
                              std::int64_t timestamp_seconds);

  static std::string ws_signature(std::string_view api_secret,
                                  std::int64_t timestamp_seconds);

  // {"op":"subscribe","args":[{"instType":"UTA","topic":...}, ...]}
  static std::size_t ws_subscribe(char* out, std::size_t cap,
                                  const std::string_view* topics,
                                  std::size_t count) noexcept;

  // Bitget's heartbeat is the literal text "ping"; it answers "pong" and
  // closes a connection that has sent none for two minutes.
  static constexpr std::string_view ws_ping() noexcept { return "ping"; }

  // --- order entry ---------------------------------------------------------
  //
  // {"op":"trade","id":"<id>","topic":"place-order","category":"usdt-futures",
  //  "args":[{...}]}
  //
  // `id` is a string, echoed in the reply -- success and error alike -- and
  // is what correlates the two. Non-static because each consumes an id.

  std::size_t ws_place_order(char* out, std::size_t cap, const models::OrderRequest& req,
                             std::int64_t& out_id) noexcept;

  std::size_t ws_cancel_order(char* out, std::size_t cap, std::string_view symbol,
                              std::string_view order_id, std::int64_t& out_id) noexcept;

  // Either field may be omitted; Bitget keeps the other.
  std::size_t ws_modify_order(char* out, std::size_t cap, std::string_view symbol,
                              std::string_view order_id, std::optional<core::Qty> amount,
                              std::optional<core::Price> price,
                              std::int64_t& out_id) noexcept;

  std::int64_t peek_next_id() const noexcept { return next_id_; }

 private:
  models::SelfTradePrevention stp_ = models::SelfTradePrevention::kExchangeDefault;
  std::int64_t next_id() noexcept { return next_id_++; }
  std::int64_t next_id_ = 1;
};

}  // namespace axon::exchanges::bitget
