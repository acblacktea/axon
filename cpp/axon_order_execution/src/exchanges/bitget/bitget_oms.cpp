// Bitget: everything the OMS needs from this exchange.
//
// Bitget UTA (API v3), USDT-FUTURES -- crypto and TradFi perpetuals alike.
// One private connection carries the feed AND order entry (op:"trade"),
// logged in once. Only oms_exchange() is visible outside this file.

#include "axon/exchanges/bitget/bitget_oms.h"

#include <optional>
#include <string>

#include "axon/core/clock.h"
#include "axon/net/crypto_lite.h"
#include "axon/oms/detail/rest_json.h"
#include "axon/oms/detail/session_util.h"
#include "axon/util/logging.h"
#include "axon/exchanges/bitget/bitget_builder.h"
#include "axon/exchanges/bitget/bitget_parser.h"
#include "axon/exchanges/common/json_view.h"

namespace axon::exchanges::bitget {

using namespace axon::oms;
namespace {

using oms::detail::doc;
using oms::detail::http_error;
using oms::detail::monotonic_seconds;
using oms::detail::now_ms;
using oms::detail::parse_array_at;
using oms::detail::parse_object_at;
using oms::detail::parse_string_id;
using oms::detail::url_encode;

// Bitget closes a connection that has sent no text "ping" for two minutes.
// The WebSocket-level probes the base session sends are not that.
constexpr double kTextPingSeconds = 20.0;

// ===========================================================================
// The private feed session, which also carries order entry
// ===========================================================================
class BitgetSession final : public ExchangeSession {
 public:
  using ExchangeSession::ExchangeSession;

 protected:
  std::string host() const override {
    return std::string(exchange_.is_testnet() ? kTestnetHost : kProductionHost);
  }
  std::string path() const override { return std::string(kPrivatePath); }

  bool send_authentication() override {
    char buf[kMaxRequestBytes];
    // SECONDS. See bitget_builder.h.
    const std::int64_t seconds = core::wall_clock_ns() / 1'000'000'000LL;
    const std::size_t n = BitgetBuilder::ws_login(buf, sizeof(buf), exchange_.api_key,
                                                  exchange_.passphrase,
                                                  exchange_.api_secret, seconds);
    return n > 0 && send_raw(std::string_view(buf, n));
  }

  bool send_subscriptions() override {
    const std::string_view topics[] = {kOrderTopic, kFillTopic, kAccountTopic};
    char buf[kMaxRequestBytes];
    const std::size_t n = BitgetBuilder::ws_subscribe(buf, sizeof(buf), topics, 3);
    return n > 0 && send_raw(std::string_view(buf, n));
  }

  void on_poll() override {
    const double now = monotonic_seconds();
    if (now - last_text_ping_ >= kTextPingSeconds) {
      last_text_ping_ = now;
      send_raw(BitgetBuilder::ws_ping());
    }
  }

  bool handle_frame(const std::byte* data, std::size_t len,
                    std::size_t capacity) override {
    const std::string_view frame(reinterpret_cast<const char*>(data), len);
    if (frame == "pong") {
      return true;
    }
    // Every acknowledgement and every order-entry reply carries "event";
    // no data push does. Claimed here, before the push parser.
    if (frame.size() > 9 && frame.compare(0, 9, R"({"event":)") == 0) {
      handle_event(frame, len, capacity);
      return true;
    }
    Sink sink{this};
    parser_.parse(frame.data(), len, capacity, sink);
    return true;
  }

 private:
  // {"event":"login","code":0}                       login accepted
  // {"event":"subscribe","arg":{...}}                one per topic
  // {"event":"trade","id":"..","code":"0",...}       an order op accepted
  // {"event":"error","id":"..","code":"41101",..}    an order op refused
  // {"event":"error","code":30005,"msg":".."}        login/subscribe refused
  void handle_event(std::string_view frame, std::size_t len, std::size_t capacity) {
    auto root = reply_doc_.parse(frame.data(), len, capacity);
    if (!root.has_value()) {
      return;
    }
    const auto event = (*root)["event"].as_string().value_or("");
    // `code` is a string on order replies and a number on session ones.
    const std::int64_t code = (*root)["code"].as_int().value_or(0);
    const std::string msg(((*root)["msg"]).as_string().value_or(""));
    const auto id = parse_string_id((*root)["id"]);

    if (id.has_value() && (event == "trade" || event == "error")) {
      if (!handlers_.on_rpc_reply) {
        return;
      }
      if (event == "trade" && code == 0) {
        handlers_.on_rpc_reply(*id, true, frame, {});
      } else {
        handlers_.on_rpc_reply(*id, false, frame,
                               "bitget rejected the request (code " +
                                   std::to_string(code) + "): " + msg);
      }
      return;
    }
    if (event == "login") {
      if (code == 0) {
        on_auth_reply(true, {});
      } else {
        fail_session("bitget login refused (code " + std::to_string(code) + "): " + msg,
                     /*fatal=*/true);
      }
      return;
    }
    if (event == "subscribe") {
      // One ack per topic; the first is enough to call the session live.
      on_subscribe_reply(true, {});
      return;
    }
    if (event == "error") {
      // 30004-30015 are credential failures: reconnecting will not help.
      const bool fatal = code >= 30004 && code <= 30015;
      fail_session("bitget error (code " + std::to_string(code) + "): " + msg, fatal);
    }
  }

  struct Sink {
    BitgetSession* self;
    void on_order(const transport::OrderUpdateMsg& m) {
      if (self->handlers_.on_order) self->handlers_.on_order(m);
    }
    void on_fill(const transport::FillMsg& m) {
      if (self->handlers_.on_fill) self->handlers_.on_fill(m);
    }
    void on_account(const models::AccountSummary& a) {
      if (self->handlers_.on_account) self->handlers_.on_account(a);
    }
  };

  BitgetParser parser_;
  exchanges::Document reply_doc_{64 * 1024};
  double last_text_ping_ = 0.0;
};

// ===========================================================================
// REST snapshots: reconciliation, positions, tickers
// ===========================================================================
class BitgetRestImpl final : public ExchangeRest {
 public:
  BitgetRestImpl(ExchangeConfig exchange_config, net::HttpClient* http)
      : exchange_(std::move(exchange_config)), http_(http) {}

  const std::string& exchange_name() const override { return exchange_.name; }

  void get_ticker(const std::string& instrument, TickerCallback cb) override {
    send("/api/v3/market/tickers?category=" + std::string(kRestCategory) +
             "&symbol=" + url_encode(instrument),
         false, [cb, instrument](const net::HttpResponse& r) {
           if (!r.error.empty() || !r.ok()) {
             cb(std::nullopt, http_error(r));
             return;
           }
           auto root = doc().parse_copy(r.body);
           auto data = root.has_value() ? (*root)["data"].as_array() : std::nullopt;
           if (!data.has_value()) {
             cb(std::nullopt, "no ticker data");
             return;
           }
           std::optional<models::Ticker> ticker;
           data->for_each_object([&](exchanges::Object& d) {
             if (ticker.has_value()) return;
             models::Ticker t;
             t.instrument = instrument;
             t.best_bid_price = d["bid1Price"].as_decimal().value_or(core::Price{});
             t.best_bid_amount = d["bid1Size"].as_decimal().value_or(core::Qty{});
             t.best_ask_price = d["ask1Price"].as_decimal().value_or(core::Price{});
             t.best_ask_amount = d["ask1Size"].as_decimal().value_or(core::Qty{});
             t.last_price = d["lastPrice"].as_decimal();
             ticker = t;
           });
           if (!ticker.has_value()) {
             cb(std::nullopt, "ticker not found");
             return;
           }
           cb(ticker, {});
         });
  }

  void get_open_orders(const std::string&, OrdersCallback cb) override {
    send("/api/v3/trade/unfilled-orders?category=" + std::string(kRestCategory) +
             "&limit=100",
         true, [cb](const net::HttpResponse& r) {
           parse_array_at<models::Order>(r, {"data", "list"}, parse_order, cb);
         });
  }

  void get_order(const models::Order& order, OrderCallback cb) override {
    send("/api/v3/trade/order-info?orderId=" + url_encode(order.order_id), true,
         [cb](const net::HttpResponse& r) {
           parse_object_at<models::Order>(r, {"data"}, parse_order, cb);
         });
  }

  void get_positions(const std::string&, PositionsCallback cb) override {
    send("/api/v3/position/current-position?category=" + std::string(kRestCategory),
         true, [cb](const net::HttpResponse& r) {
           parse_array_at<models::Position>(r, {"data", "list"}, parse_position, cb);
         });
  }

  // At most 30 days per query, and Bitget keeps 90; the reconciler asks for
  // far less.
  void get_user_trades(const std::string&, std::int64_t start_ms, std::int64_t end_ms,
                       FillsCallback cb) override {
    send("/api/v3/trade/fills?category=" + std::string(kRestCategory) +
             "&startTime=" + std::to_string(start_ms) +
             "&endTime=" + std::to_string(end_ms) + "&limit=100",
         true, [cb](const net::HttpResponse& r) {
           parse_array_at<models::Fill>(r, {"data", "list"}, parse_fill, cb);
         });
  }

 private:
  static std::optional<models::Order> parse_order(exchanges::Object& d);
  static std::optional<models::Fill> parse_fill(exchanges::Object& d);
  static std::optional<models::Position> parse_position(exchanges::Object& d);

  // Signed: base64(HMAC_SHA256(secret, ts_ms + "GET" + path?query)). Demo
  // is the `paptrading: 1` header on the same host -- on public reads too,
  // because demo has its own order book.
  void send(const std::string& path, bool authenticated,
            std::function<void(const net::HttpResponse&)> handler) {
    net::HttpRequest req;
    req.method = "GET";
    req.host = std::string(kRestHost);
    req.path = path;
    if (authenticated) {
      const std::string timestamp = std::to_string(now_ms());
      const std::string pre = timestamp + "GET" + path;
      req.headers.push_back(
          {"ACCESS-SIGN",
           net::base64_encode(net::hmac_sha256(exchange_.api_secret, pre).data(), 32)});
      req.headers.push_back({"ACCESS-KEY", exchange_.api_key});
      req.headers.push_back({"ACCESS-TIMESTAMP", timestamp});
      req.headers.push_back({"ACCESS-PASSPHRASE", exchange_.passphrase});
    }
    if (exchange_.is_testnet()) {
      req.headers.push_back({std::string(kDemoHeader), "1"});
    }
    http_->submit(std::move(req), std::move(handler));
  }

  ExchangeConfig exchange_;
  net::HttpClient* http_;
};

std::optional<models::Order> BitgetRestImpl::parse_order(exchanges::Object& d) {
  models::Order o;
  o.exchange = std::string(kExchangeName);
  const auto id = d["orderId"].as_string();
  const auto symbol = d["symbol"].as_string();
  if (!id.has_value() || !symbol.has_value() || id->empty()) {
    return std::nullopt;
  }
  o.order_id = std::string(*id);
  o.instrument = std::string(*symbol);
  o.side = d["side"].as_string().value_or("buy") == "buy" ? models::OrderSide::kBuy
                                                          : models::OrderSide::kSell;
  o.order_type = map_order_type(d["orderType"].as_string().value_or("limit"));
  o.amount = d["qty"].as_decimal().value_or(core::Qty{});
  o.filled_amount = d["cumExecQty"].as_decimal().value_or(core::Qty{});
  o.price = set_price(d["price"]);
  o.average_price = set_price(d["avgPrice"]);
  o.status = map_order_status(d["orderStatus"].as_string().value_or("new")).status;
  const auto created = d["createdTime"].as_int();
  const auto updated = d["updatedTime"].as_int();
  o.created_at = core::Timestamp::from_millis(created.value_or(0));
  o.updated_at = core::Timestamp::from_millis(updated.value_or(created.value_or(0)));
  if (const auto cid = d["clientOid"].as_string(); cid.has_value() && !cid->empty()) {
    o.internal_order_id = std::string(*cid);
  }
  return o;
}

std::optional<models::Fill> BitgetRestImpl::parse_fill(exchanges::Object& d) {
  models::Fill f;
  f.exchange = std::string(kExchangeName);
  const auto exec_id = d["execId"].as_string();
  const auto order_id = d["orderId"].as_string();
  const auto symbol = d["symbol"].as_string();
  if (!exec_id.has_value() || !order_id.has_value() || !symbol.has_value() ||
      exec_id->empty()) {
    return std::nullopt;
  }
  f.trade_id = std::string(*exec_id);
  f.order_id = std::string(*order_id);
  f.instrument = std::string(*symbol);
  f.side = d["side"].as_string().value_or("buy") == "buy" ? models::OrderSide::kBuy
                                                          : models::OrderSide::kSell;
  f.amount = d["execQty"].as_decimal().value_or(core::Qty{});
  f.price = d["execPrice"].as_decimal().value_or(core::Price{});
  f.fee_currency = "USDT";
  if (auto details = d["feeDetail"].as_array(); details.has_value()) {
    bool first = true;
    details->for_each_object([&](exchanges::Object& fee) {
      if (!first) return;
      first = false;
      f.fee = fee["fee"].as_decimal().value_or(core::Price{});
      if (const auto c = fee["feeCoin"].as_string(); c.has_value() && !c->empty())
        f.fee_currency = std::string(*c);
    });
  }
  f.liquidity = d["tradeScope"].as_string().value_or("taker") == "maker"
                    ? models::Liquidity::kMaker
                    : models::Liquidity::kTaker;
  auto ts = d["createdTime"].as_int();
  if (!ts.has_value()) ts = d["execTime"].as_int();
  f.timestamp = core::Timestamp::from_millis(ts.value_or(0));
  return f;
}

// `total` is unsigned; the side is posSide. One-way mode reports a position
// as long or short too.
std::optional<models::Position> BitgetRestImpl::parse_position(exchanges::Object& d) {
  models::Position p;
  p.exchange = std::string(kExchangeName);
  const auto symbol = d["symbol"].as_string();
  if (!symbol.has_value()) {
    return std::nullopt;
  }
  p.instrument = std::string(*symbol);
  p.kind = "swap";
  p.size = d["total"].as_decimal().value_or(core::Qty{}).abs();
  const auto side = d["posSide"].as_string().value_or("long");
  p.direction = p.size.is_zero() ? "zero" : (side == "short" ? "sell" : "buy");
  p.average_price = d["avgPrice"].as_decimal().value_or(core::Price{});
  p.mark_price = d["markPrice"].as_decimal().value_or(core::Price{});
  p.floating_profit_loss = d["unrealisedPnl"].as_decimal().value_or(core::Price{});
  p.realized_profit_loss = d["curRealisedPnl"].as_decimal().value_or(core::Price{});
  p.total_profit_loss = p.floating_profit_loss;
  p.timestamp = core::Timestamp::now();
  return p;
}

std::unique_ptr<ExchangeSession> make_session(const ExchangeConfig& exchange_config,
                                              const WebSocketConfig& ws_config,
                                              const RuntimeConfig& runtime,
                                              const net::TlsContext* tls, ExchangeRest*,
                                              ExchangeSessionHandlers handlers) {
  return std::make_unique<BitgetSession>(exchange_config, ws_config, runtime, tls,
                                         std::move(handlers));
}

std::unique_ptr<ExchangeRest> make_rest(const ExchangeConfig& exchange_config,
                                        net::HttpClient* http) {
  return std::make_unique<BitgetRestImpl>(exchange_config, http);
}

}  // namespace

const OmsExchange& oms_exchange() {
  static const OmsExchange kExchange{
      "bitget",
      make_session,
      nullptr,  // no order-entry session: orders ride the feed session
      make_rest,
  };
  return kExchange;
}

}  // namespace axon::exchanges::bitget
