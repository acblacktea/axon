// Bitget UTA (v3): request builder and push parser, offline.
//
// The push fixtures are frames captured from the demo service on 2026-12-13
// (trimmed of fields the parser does not read), so these tests pin the shapes
// the exchange actually sends, not the ones its documentation describes.

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "axon/exchanges/bitget/bitget_builder.h"
#include "axon/exchanges/bitget/bitget_parser.h"

using namespace axon;
using axon::exchanges::ExchangeMessageKind;
using axon::models::Liquidity;
using axon::models::OrderSide;
using axon::models::OrderStatus;
using axon::models::OrderType;
using Json = nlohmann::json;

namespace {

struct Collector {
  std::vector<transport::OrderUpdateMsg> orders;
  std::vector<transport::FillMsg> fills;
  std::vector<models::AccountSummary> accounts;
  void on_order(const transport::OrderUpdateMsg& m) { orders.push_back(m); }
  void on_fill(const transport::FillMsg& m) { fills.push_back(m); }
  void on_account(const models::AccountSummary& a) { accounts.push_back(a); }
};

exchanges::ExchangeParseResult run(exchanges::bitget::BitgetParser& p, std::string_view json,
                                   Collector& c) {
  std::string buf(json);
  const std::size_t len = buf.size();
  buf.resize(len + exchanges::kJsonPadding, '\0');
  return p.parse(buf.data(), len, buf.size(), c);
}

core::Price D(const char* s) { return *core::Price::from_string(s); }

Json built(std::size_t n, const char* buf) {
  EXPECT_GT(n, 0u);
  return Json::parse(std::string(buf, n));
}

models::OrderRequest limit_buy() {
  models::OrderRequest r;
  r.instrument = "BTCUSDT";
  r.side = OrderSide::kBuy;
  r.amount = D("0.001");
  r.order_type = OrderType::kLimit;
  r.price = D("47056.4");
  r.internal_order_id = "abc123";
  return r;
}

}  // namespace

// ===========================================================================
// Builder
// ===========================================================================

// Reference computed independently (Python hmac/base64) over
// "1797143114GET/user/verify".
TEST(BitgetBuilder, LoginSignatureMatchesAnIndependentReference) {
  EXPECT_EQ(exchanges::bitget::BitgetBuilder::ws_signature("test-secret", 1797143114),
            "UJL4RkwDn6LUN4N/rpowOc0zOxs+2BHLdl+GBvtT8UI=");
}

TEST(BitgetBuilder, LoginCarriesKeyPassphraseSecondsAndSignature) {
  char buf[512];
  const auto j = built(exchanges::bitget::BitgetBuilder::ws_login(
                           buf, sizeof buf, "bg_key", "pass#1", "test-secret", 1797143114),
                       buf);
  EXPECT_EQ(j["op"], "login");
  const auto& a = j["args"][0];
  EXPECT_EQ(a["apiKey"], "bg_key");
  EXPECT_EQ(a["passphrase"], "pass#1");
  EXPECT_EQ(a["timestamp"], "1797143114");  // seconds, as a string
  EXPECT_EQ(a["sign"], "UJL4RkwDn6LUN4N/rpowOc0zOxs+2BHLdl+GBvtT8UI=");
}

TEST(BitgetBuilder, PrivateSubscriptionsUseTheUtaInstType) {
  char buf[256];
  const std::string_view topics[] = {"order", "fill"};
  const auto j = built(exchanges::bitget::BitgetBuilder::ws_subscribe(buf, sizeof buf, topics, 2),
                       buf);
  EXPECT_EQ(j, Json::parse(R"({"op":"subscribe","args":[{"instType":"UTA","topic":"order"},
                                                          {"instType":"UTA","topic":"fill"}]})"));
}

TEST(BitgetBuilder, PlaceIsATradeOpWithALowercaseCategory) {
  exchanges::bitget::BitgetBuilder b(1000000);
  char buf[1024];
  std::int64_t id = 0;
  const auto j = built(b.ws_place_order(buf, sizeof buf, limit_buy(), id), buf);
  EXPECT_EQ(id, 1000000);
  EXPECT_EQ(j["op"], "trade");
  EXPECT_EQ(j["id"], "1000000");  // a string, echoed in the reply
  EXPECT_EQ(j["topic"], "place-order");
  EXPECT_EQ(j["category"], "usdt-futures");
  const auto& a = j["args"][0];
  EXPECT_EQ(a["symbol"], "BTCUSDT");
  EXPECT_EQ(a["side"], "buy");
  EXPECT_EQ(a["orderType"], "limit");
  EXPECT_EQ(a["qty"], "0.001");
  EXPECT_EQ(a["price"], "47056.4");
  EXPECT_EQ(a["timeInForce"], "gtc");
  EXPECT_EQ(a["clientOid"], "abc123");
  // One-way mode: no position side, ever.
  EXPECT_FALSE(a.contains("posSide"));
  EXPECT_FALSE(a.contains("stpMode"));  // exchange default unless configured
}

TEST(BitgetBuilder, PostOnlyIsATimeInForce) {
  exchanges::bitget::BitgetBuilder b;
  auto r = limit_buy();
  r.post_only = true;
  char buf[1024];
  std::int64_t id = 0;
  const auto j = built(b.ws_place_order(buf, sizeof buf, r, id), buf);
  EXPECT_EQ(j["args"][0]["orderType"], "limit");
  EXPECT_EQ(j["args"][0]["timeInForce"], "post_only");
}

TEST(BitgetBuilder, MarketOrderHasNoPriceAndNoTimeInForce) {
  exchanges::bitget::BitgetBuilder b;
  auto r = limit_buy();
  r.order_type = OrderType::kMarket;
  r.side = OrderSide::kSell;
  char buf[1024];
  std::int64_t id = 0;
  const auto j = built(b.ws_place_order(buf, sizeof buf, r, id), buf);
  const auto& a = j["args"][0];
  EXPECT_EQ(a["orderType"], "market");
  EXPECT_EQ(a["side"], "sell");
  EXPECT_FALSE(a.contains("price"));
  EXPECT_FALSE(a.contains("timeInForce"));
}

TEST(BitgetBuilder, LabelIsTheClientOrderIdWhenSet) {
  exchanges::bitget::BitgetBuilder b;
  auto r = limit_buy();
  r.label = "chase7";
  char buf[1024];
  std::int64_t id = 0;
  EXPECT_EQ(built(b.ws_place_order(buf, sizeof buf, r, id), buf)["args"][0]["clientOid"],
            "chase7");
}

TEST(BitgetBuilder, SelfTradePreventionIsSentWhenConfigured) {
  exchanges::bitget::BitgetBuilder b;
  b.set_self_trade_prevention(models::SelfTradePrevention::kCancelTaker);
  char buf[1024];
  std::int64_t id = 0;
  EXPECT_EQ(built(b.ws_place_order(buf, sizeof buf, limit_buy(), id), buf)["args"][0]["stpMode"],
            "cancel_taker");
}

TEST(BitgetBuilder, CancelNamesTheOrderAndSymbol) {
  exchanges::bitget::BitgetBuilder b(7);
  char buf[512];
  std::int64_t id = 0;
  const auto j = built(b.ws_cancel_order(buf, sizeof buf, "TSLAUSDT", "1515893652423331841", id),
                       buf);
  EXPECT_EQ(id, 7);
  EXPECT_EQ(j["topic"], "cancel-order");
  EXPECT_EQ(j["category"], "usdt-futures");
  EXPECT_EQ(j["args"][0]["orderId"], "1515893652423331841");
  EXPECT_EQ(j["args"][0]["symbol"], "TSLAUSDT");
}

// Price alone is accepted by the demo service; quantity is left unchanged.
TEST(BitgetBuilder, ModifySendsOnlyWhatChanges) {
  exchanges::bitget::BitgetBuilder b;
  char buf[512];
  std::int64_t id = 0;
  auto j = built(b.ws_modify_order(buf, sizeof buf, "BTCUSDT", "42", std::nullopt,
                                   D("47046.4"), id),
                 buf);
  EXPECT_EQ(j["topic"], "modify-order");
  EXPECT_EQ(j["args"][0]["price"], "47046.4");
  EXPECT_FALSE(j["args"][0].contains("qty"));

  j = built(b.ws_modify_order(buf, sizeof buf, "BTCUSDT", "42", D("0.002"), std::nullopt, id),
            buf);
  EXPECT_EQ(j["args"][0]["qty"], "0.002");
  EXPECT_FALSE(j["args"][0].contains("price"));
}

TEST(BitgetBuilder, ModifyWithNothingToChangeIsNotBuilt) {
  exchanges::bitget::BitgetBuilder b;
  char buf[512];
  std::int64_t id = 0;
  EXPECT_EQ(b.ws_modify_order(buf, sizeof buf, "BTCUSDT", "42", std::nullopt, std::nullopt, id),
            0u);
}

TEST(BitgetBuilder, RefusesRatherThanTruncates) {
  exchanges::bitget::BitgetBuilder b;
  char buf[40];
  std::int64_t id = 0;
  EXPECT_EQ(b.ws_place_order(buf, sizeof buf, limit_buy(), id), 0u);
}

// ===========================================================================
// Parser
// ===========================================================================

TEST(BitgetParser, ParsesAWorkingOrder) {
  exchanges::bitget::BitgetParser p;
  Collector c;
  const auto r = run(p, R"({"action":"snapshot","arg":{"instType":"UTA","topic":"order"},
      "data":[{"category":"usdt-futures","symbol":"BTCUSDT","orderId":"1515893652423331841",
      "clientOid":"axprobe1797143131","price":"47056.4","qty":"0.001","holdMode":"hedge_mode",
      "holdSide":"long","tradeSide":"open","orderType":"limit","timeInForce":"post_only",
      "side":"buy","reduceOnly":"no","cumExecQty":"0","cumExecValue":"0","avgPrice":"0",
      "orderStatus":"new","cancelReason":"","feeDetail":[],"createdTime":"1797143131356",
      "updatedTime":"1797143131358"}],"ts":1797143131359})",
                     c);
  ASSERT_EQ(r.kind, ExchangeMessageKind::kOrderUpdate) << (r.error ? r.error : "");
  ASSERT_EQ(c.orders.size(), 1u);
  const auto& o = c.orders[0];
  EXPECT_EQ(o.exchange.view(), "bitget");
  EXPECT_EQ(o.order_id.view(), "1515893652423331841");
  EXPECT_EQ(o.instrument.view(), "BTCUSDT");
  EXPECT_EQ(o.internal_order_id.view(), "axprobe1797143131");
  EXPECT_EQ(static_cast<OrderSide>(o.side), OrderSide::kBuy);
  EXPECT_EQ(static_cast<OrderType>(o.order_type), OrderType::kLimit);
  EXPECT_EQ(static_cast<OrderStatus>(o.status), OrderStatus::kOpen);
  EXPECT_EQ(o.amount_raw, D("0.001").raw());
  EXPECT_EQ(o.price_raw, D("47056.4").raw());
  EXPECT_EQ(o.filled_amount_raw, 0);
  // avgPrice "0" means nothing has filled, not a fill at zero.
  EXPECT_EQ(o.has_average_price, 0);
  EXPECT_EQ(o.exchange_ts_ns, 1797143131358LL * 1'000'000LL);
  EXPECT_FALSE(r.unknown_order_state);
}

TEST(BitgetParser, CancelledHasTwoLsAndOneIsAlsoAccepted) {
  for (const char* s : {"cancelled", "canceled"}) {
    exchanges::bitget::BitgetParser p;
    Collector c;
    run(p, std::string(R"({"action":"snapshot","arg":{"instType":"UTA","topic":"order"},
        "data":[{"symbol":"BTCUSDT","orderId":"1","side":"buy","orderType":"limit",
        "qty":"0.001","price":"1","orderStatus":")") + s + R"("}]})",
        c);
    ASSERT_EQ(c.orders.size(), 1u) << s;
    EXPECT_EQ(static_cast<OrderStatus>(c.orders[0].status), OrderStatus::kCancelled) << s;
  }
}

TEST(BitgetParser, FilledMarketOrderHasAnAverageAndNoPrice) {
  exchanges::bitget::BitgetParser p;
  Collector c;
  run(p, R"({"action":"snapshot","arg":{"instType":"UTA","topic":"order"},
      "data":[{"symbol":"BTCUSDT","orderId":"9","clientOid":"m1","price":"","qty":"0.001",
      "orderType":"market","side":"sell","cumExecQty":"0.001","avgPrice":"48499.1",
      "orderStatus":"filled","updatedTime":"1797143140000"}]})",
      c);
  ASSERT_EQ(c.orders.size(), 1u);
  const auto& o = c.orders[0];
  EXPECT_EQ(static_cast<OrderStatus>(o.status), OrderStatus::kFilled);
  EXPECT_EQ(static_cast<OrderType>(o.order_type), OrderType::kMarket);
  EXPECT_EQ(o.has_price, 0);
  EXPECT_EQ(o.has_average_price, 1);
  EXPECT_EQ(o.average_price_raw, D("48499.1").raw());
  EXPECT_EQ(o.filled_amount_raw, D("0.001").raw());
}

TEST(BitgetParser, UnknownStatusIsFlagged) {
  exchanges::bitget::BitgetParser p;
  Collector c;
  const auto r = run(p, R"({"action":"snapshot","arg":{"instType":"UTA","topic":"order"},
      "data":[{"symbol":"BTCUSDT","orderId":"1","side":"buy","qty":"1","orderStatus":"weird"}]})",
                     c);
  EXPECT_TRUE(r.unknown_order_state);
}

TEST(BitgetParser, ParsesAFill) {
  exchanges::bitget::BitgetParser p;
  Collector c;
  const auto r = run(p, R"({"data":[{"symbol":"BTCUSDT","orderType":"market",
      "updatedTime":"1736378720623","side":"buy","orderId":"1288888888888888888",
      "execPnl":"0","feeDetail":[{"feeCoin":"USDT","fee":"0.569958"}],
      "execTime":"1736378720623","tradeScope":"taker","tradeSide":"open",
      "execId":"1288888888888888777","execPrice":"94993","holdSide":"long",
      "execValue":"949.93","category":"usdt-futures","execQty":"0.01",
      "clientOid":"1288888888888888889","isRPI":"no"}],
      "arg":{"instType":"UTA","topic":"fill"},"action":"snapshot","ts":1733904123981})",
                     c);
  ASSERT_EQ(r.kind, ExchangeMessageKind::kTradeUpdate);
  ASSERT_EQ(c.fills.size(), 1u);
  const auto& f = c.fills[0];
  EXPECT_EQ(f.exchange.view(), "bitget");
  EXPECT_EQ(f.trade_id.view(), "1288888888888888777");
  EXPECT_EQ(f.order_id.view(), "1288888888888888888");
  EXPECT_EQ(f.instrument.view(), "BTCUSDT");
  EXPECT_EQ(static_cast<OrderSide>(f.side), OrderSide::kBuy);
  EXPECT_EQ(f.amount_raw, D("0.01").raw());
  EXPECT_EQ(f.price_raw, D("94993").raw());
  EXPECT_EQ(f.fee_raw, D("0.569958").raw());
  EXPECT_EQ(f.fee_currency.view(), "USDT");
  EXPECT_EQ(static_cast<Liquidity>(f.liquidity), Liquidity::kTaker);
  EXPECT_EQ(f.exchange_ts_ns, 1736378720623LL * 1'000'000LL);
}

TEST(BitgetParser, MakerFillIsMaker) {
  exchanges::bitget::BitgetParser p;
  Collector c;
  run(p, R"({"arg":{"instType":"UTA","topic":"fill"},"data":[{"symbol":"TSLAUSDT",
      "orderId":"1","execId":"2","side":"sell","execQty":"0.01","execPrice":"412.5",
      "tradeScope":"maker","feeDetail":[{"feeCoin":"USDT","fee":"0.0008"}]}]})",
      c);
  ASSERT_EQ(c.fills.size(), 1u);
  EXPECT_EQ(static_cast<Liquidity>(c.fills[0].liquidity), Liquidity::kMaker);
  EXPECT_EQ(c.fills[0].instrument.view(), "TSLAUSDT");
}

TEST(BitgetParser, ParsesTheAccount) {
  exchanges::bitget::BitgetParser p;
  Collector c;
  const auto r = run(p, R"({"action":"snapshot","arg":{"instType":"UTA","topic":"account"},
      "data":[{"totalEquity":"313276.37","effEquity":"49975.06","mmr":"1.5","imr":"2.5",
      "mgnRatio":"0","unrealisedPnL":"0","coin":[{"coin":"USDT","balance":"50000"}]}],
      "ts":1797143114521})",
                     c);
  ASSERT_EQ(r.kind, ExchangeMessageKind::kPortfolioUpdate);
  ASSERT_EQ(c.accounts.size(), 1u);
  EXPECT_EQ(c.accounts[0].exchange, "bitget");
  EXPECT_EQ(c.accounts[0].equity.raw(), D("313276.37").raw());
  EXPECT_EQ(c.accounts[0].available_funds.raw(), D("49975.06").raw());
  EXPECT_EQ(c.accounts[0].maintenance_margin.raw(), D("1.5").raw());
}

TEST(BitgetParser, PositionPushesAndHeartbeatsEmitNothing) {
  exchanges::bitget::BitgetParser p;
  Collector c;
  EXPECT_EQ(run(p, "pong", c).kind, ExchangeMessageKind::kHeartbeat);
  run(p, R"({"action":"snapshot","arg":{"instType":"UTA","topic":"position"},"data":[],
      "ts":1797143114521})",
      c);
  EXPECT_TRUE(c.orders.empty());
  EXPECT_TRUE(c.fills.empty());
  EXPECT_TRUE(c.accounts.empty());
}
