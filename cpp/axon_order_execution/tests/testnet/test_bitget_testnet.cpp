// Bitget USDT-FUTURES -- crypto and TradFi perpetuals -- against the LIVE
// DEMO-TRADING environment.
//
// Everything else in this repo proves the bytes are right in isolation. This
// proves the exchange accepts them: the WebSocket login, the private feed,
// order entry (which Bitget carries on the same private connection), every
// signed REST read, and the round trip from an order sent to the update and
// fill that come back on the feed.
//
// TradFi contracts (TSLAUSDT, XAUUSDT, ...) are ordinary USDT-FUTURES symbols
// on Bitget: same API, same feed. The TradFi tests at the end run the same
// lifecycle on one, with its own tick, lot and tighter price band.
//
// SAFETY
//   * The exchange env is hard-coded to "testnet" (wspap.bitget.com, REST with
//     paptrading: 1). Whatever key is in the environment, nothing here can
//     place a production order.
//   * Runs only with AXON_TESTNET=1 and AXON_BITGET_API_KEY/_SECRET/_PASSPHRASE
//     set; otherwise every test is skipped, so a plain `ctest` never touches
//     the network.
//   * Resting orders are post-only below the bid, and every order a test
//     creates is cancelled by that test. The tests that trade buy the minimum
//     and sell it straight back.
//   * Pre-existing orders and positions on the account are never touched.
//
// ACCOUNT PREREQUISITES
//   * The key must be created under Demo Trading.
//   * The account must be in ONE-WAY position mode (holdMode one_way_mode):
//     the engine sends no posSide, which hedge mode requires.
//   * Sizes are in the BASE coin: BTCUSDT lot 0.0001, and at least 5 USDT
//     of notional per order.
//
//   export AXON_BITGET_API_KEY=... AXON_BITGET_API_SECRET=... AXON_BITGET_PASSPHRASE=...
//   AXON_TESTNET=1 ./build/tests/axon_testnet_tests --gtest_filter='BitgetTestnet.*'

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include <nlohmann/json.hpp>

#include "axon/config.h"
#include "axon/core/clock.h"
#include "axon/ems/ems_service.h"
#include "axon/models/order.h"
#include "axon/net/http_client.h"
#include "axon/net/tls_stream.h"
#include "axon/oms/exchange_rest.h"
#include "axon/oms/exchange_session.h"
#include "axon/transport/hot_messages.h"
#include "axon/util/logging.h"

namespace {

using namespace std::chrono_literals;
using axon::core::Price;
using axon::core::Qty;
using axon::ems::OrderResult;
using axon::models::Order;
using axon::models::OrderRequest;
using axon::models::OrderSide;
using axon::models::OrderStatus;
using axon::models::OrderType;
using Json = nlohmann::json;

std::string env(const char* name) {
  const char* v = std::getenv(name);
  return v == nullptr ? std::string() : std::string(v);
}

std::int64_t now_ms() { return axon::core::wall_clock_ns() / 1'000'000LL; }

// A client order id unique to this run. Alphanumeric: what every venue accepts.
std::string fresh_label(const char* tag) {
  static int n = 0;
  return std::string("axt") + tag + std::to_string(now_ms()) + "x" + std::to_string(n++);
}

// Formats `v` floored to `step` with `decimals` decimals, as an exchange string.
std::string to_step(double v, double step, int decimals) {
  const double floored = std::floor(v / step + 1e-9) * step;
  char buf[64];
  std::snprintf(buf, sizeof buf, "%.*f", decimals, floored);
  return buf;
}

constexpr const char* kExchange = "bitget";
constexpr const char* kSymbol = "BTCUSDT";
// priceMultiplier 0.1; quantityMultiplier 0.0001 BTC; minOrderAmount 5 USDT.
constexpr double kTick = 0.1;
constexpr int kPriceDecimals = 1;
constexpr const char* kPassiveQty = "0.001";
constexpr const char* kMarketQty = "0.0002";   // ~10 USDT, over the 5 USDT minimum
constexpr const char* kBelowMinQty = "0.00001";  // below the lot

// The exchange order id for client id `label` in one raw order-entry reply:
//   {"event":"trade","id":"..","topic":"place-order","code":"0",
//    "args":[{"symbol":"BTCUSDT","orderId":"..","clientOid":".."}]}
std::optional<std::string> order_id_in_reply(const Json& j, const std::string& label) {
  if (j.value("event", "") != "trade" || !j.contains("args") || !j["args"].is_array())
    return std::nullopt;
  for (const auto& a : j["args"]) {
    if (a.is_object() && a.value("clientOid", "") == label && !a.value("orderId", "").empty())
      return a.value("orderId", "");
  }
  return std::nullopt;
}

// ---------------------------------------------------------------------------
// The engine's Bitget wiring, minus ZMQ and persistence: REST, the private feed
// (which also carries order entry) and the EMS, driven by one busy-poll loop
// exactly as engine_main drives them.
// ---------------------------------------------------------------------------
class Harness {
 public:
  Harness() {
    exchange_.name = kExchange;
    exchange_.env = "testnet";  // never production, whatever the key is
    exchange_.api_key = env("AXON_BITGET_API_KEY");
    exchange_.api_secret = env("AXON_BITGET_API_SECRET");
    exchange_.passphrase = env("AXON_BITGET_PASSPHRASE");
    config_.exchanges[kExchange] = exchange_;
    config_.websocket.request_timeout_seconds = 15;

    tls_.use_default_trust_store();
    http_ = std::make_unique<axon::net::HttpClient>(&tls_);
    rest_ = axon::oms::make_exchange_rest(exchange_, http_.get());
    ems_ = std::make_unique<axon::ems::EmsService>(config_, http_.get());
    ems_->set_order_lookup([this](const std::string& id) -> std::optional<Order> {
      const auto it = known_.find(id);
      if (it == known_.end()) return std::nullopt;
      return it->second;
    });

    // Bitget has no separate order-entry connection: orders go out on the
    // private feed, and their replies come back on it.
    auto on_reply = [this](std::int64_t id, bool ok, std::string_view payload,
                           std::string_view error) {
      replies_.push_back(std::string(payload));
      ems_->on_rpc_reply(kExchange, id, ok, payload, error);
    };

    axon::oms::ExchangeSessionHandlers feed;
    feed.on_order = [this](const axon::transport::OrderUpdateMsg& m) {
      auto o = axon::transport::decode_order_update(m);
      known_[o.order_id] = o;
      updates_.push_back(std::move(o));
    };
    feed.on_fill = [this](const axon::transport::FillMsg& m) {
      fills_.push_back(axon::transport::decode_fill(m));
    };
    feed.on_account = [this](const axon::models::AccountSummary&) { ++account_updates_; };
    feed.on_rpc_reply = on_reply;
    feed.on_error = [this](const std::string& e) { errors_.push_back("feed: " + e); };
    feed_ = axon::oms::make_exchange_session(exchange_, config_.websocket, config_.runtime,
                                             &tls_, rest_.get(), std::move(feed));

    ems_->register_session(kExchange, feed_.get());
    feed_->start();
  }

  ~Harness() {
    feed_->stop();
  }

  void poll_once() {
    feed_->poll();
    http_->poll();
    ems_->poll();
  }

  bool pump(const std::function<bool()>& done, std::chrono::milliseconds timeout = 20s) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!done()) {
      if (std::chrono::steady_clock::now() > deadline) return false;
      poll_once();
    }
    return true;
  }

  void pump_for(std::chrono::milliseconds d) { pump([] { return false; }, d); }

  bool live() const { return feed_->live(); }

  // --- order entry, synchronously --------------------------------------------
  OrderResult place(const OrderRequest& req) {
    std::optional<OrderResult> out;
    ems_->place_order(kExchange, req, [&](const OrderResult& r) { out = r; });
    pump([&] { return out.has_value(); });
    return out.value_or(OrderResult{false, std::nullopt, "no reply"});
  }

  std::pair<bool, std::string> cancel(const std::string& order_id) {
    std::optional<std::pair<bool, std::string>> out;
    ems_->cancel_order(kExchange, order_id,
                       [&](bool ok, const std::string& e) { out = std::make_pair(ok, e); });
    pump([&] { return out.has_value(); });
    return out.value_or(std::make_pair(false, std::string("no reply")));
  }

  OrderResult modify(const std::string& order_id, std::optional<Qty> amount,
                     std::optional<Price> price) {
    std::optional<OrderResult> out;
    ems_->modify_order(kExchange, order_id, amount, price,
                       [&](const OrderResult& r) { out = r; });
    pump([&] { return out.has_value(); });
    return out.value_or(OrderResult{false, std::nullopt, "no reply"});
  }

  // The exchange's order id for the order placed with client id `label`, read
  // from the raw order-entry reply: neither venue's EMS surfaces it.
  std::optional<std::string> order_id_for(const std::string& label) {
    for (auto it = replies_.rbegin(); it != replies_.rend(); ++it) {
      const auto j = Json::parse(*it, nullptr, false);
      if (j.is_discarded()) continue;
      if (auto id = order_id_in_reply(j, label); id.has_value()) {
        if (std::find(created_.begin(), created_.end(), *id) == created_.end()) {
          created_.push_back(*id);
          for (const auto& a : j["args"])
            if (a.value("orderId", "") == *id) created_symbol_[*id] = a.value("symbol", kSymbol);
        }
        return id;
      }
    }
    return std::nullopt;
  }

  const std::vector<std::string>& replies() const { return replies_; }

  // Cancels every order this run created that is still working. Orders this
  // run did not create are never touched.
  void cancel_leftovers() {
    pump_for(1s);
    for (const auto& id : created_) {
      const auto o = latest(id);
      if (!o.has_value()) {
        Order unseen;
        unseen.order_id = id;
        unseen.instrument = created_symbol_.count(id) ? created_symbol_[id] : kSymbol;
        known_[id] = unseen;
        cancel(id);
      } else if (o->status == OrderStatus::kOpen ||
                 o->status == OrderStatus::kPartiallyFilled) {
        cancel(id);
        await_status(id, OrderStatus::kCancelled, 5s);
      }
    }
  }

  std::string seen() const {
    std::string out;
    for (const auto& u : updates_) {
      out += u.order_id + ":" + std::string(axon::models::to_string(u.status)) + " ";
    }
    return out.empty() ? "(no order updates at all)" : out;
  }

  std::optional<Order> latest(const std::string& order_id) const {
    for (auto it = updates_.rbegin(); it != updates_.rend(); ++it)
      if (it->order_id == order_id) return *it;
    return std::nullopt;
  }

  bool await_status(const std::string& order_id, OrderStatus status,
                    std::chrono::milliseconds timeout = 20s) {
    return pump([&] {
      auto o = latest(order_id);
      return o.has_value() && o->status == status;
    }, timeout);
  }

  // --- REST, synchronously ---------------------------------------------------
  std::pair<std::vector<Order>, std::string> open_orders() {
    std::optional<std::pair<std::vector<Order>, std::string>> out;
    rest_->get_open_orders("", [&](std::vector<Order> o, const std::string& e) {
      out = std::make_pair(std::move(o), e);
    });
    pump([&] { return out.has_value(); });
    return out.value_or(std::make_pair(std::vector<Order>{}, std::string("no reply")));
  }

  std::pair<std::vector<axon::models::Position>, std::string> positions() {
    std::optional<std::pair<std::vector<axon::models::Position>, std::string>> out;
    rest_->get_positions("", [&](std::vector<axon::models::Position> p, const std::string& e) {
      out = std::make_pair(std::move(p), e);
    });
    pump([&] { return out.has_value(); });
    return out.value_or(std::make_pair(std::vector<axon::models::Position>{},
                                       std::string("no reply")));
  }

  std::pair<std::vector<axon::models::Fill>, std::string> user_trades(std::int64_t from_ms) {
    std::optional<std::pair<std::vector<axon::models::Fill>, std::string>> out;
    rest_->get_user_trades(kSymbol, from_ms, now_ms() + 1000,
                           [&](std::vector<axon::models::Fill> f, const std::string& e) {
                             out = std::make_pair(std::move(f), e);
                           });
    pump([&] { return out.has_value(); });
    return out.value_or(std::make_pair(std::vector<axon::models::Fill>{},
                                       std::string("no reply")));
  }

  std::pair<std::optional<Order>, std::string> get_order(const Order& order) {
    std::optional<std::pair<std::optional<Order>, std::string>> out;
    rest_->get_order(order, [&](std::optional<Order> o, const std::string& e) {
      out = std::make_pair(std::move(o), e);
    });
    pump([&] { return out.has_value(); });
    return out.value_or(std::make_pair(std::optional<Order>{}, std::string("no reply")));
  }

  std::optional<axon::models::Ticker> ticker(const std::string& symbol = kSymbol) {
    std::optional<axon::models::Ticker> out;
    bool done = false;
    rest_->get_ticker(symbol, [&](std::optional<axon::models::Ticker> t, const std::string&) {
      out = t;
      done = true;
    });
    pump([&] { return done; });
    return out;
  }

  // Signed position size for the symbol, in the venue's unit.
  std::optional<double> position_size(const std::string& symbol = kSymbol) {
    auto [ps, err] = positions();
    if (!err.empty()) return std::nullopt;
    for (auto& p : ps)
      if (p.instrument == symbol)
        return (p.direction == "sell" ? -1.0 : 1.0) * p.size.to_double();
    return 0.0;
  }

  std::string price_str(double px) const { return to_step(px, kTick, kPriceDecimals); }

  // A post-only buy far enough below the touch that it rests. Defaults are
  // BTCUSDT's; a TradFi symbol passes its own tick, size and discount (its
  // price band is 2%, not 5%).
  OrderRequest passive_buy(const std::string& label, double discount = 0.98,
                           const std::string& symbol = kSymbol, double tick = kTick,
                           int decimals = kPriceDecimals, const char* qty = kPassiveQty) {
    auto t = ticker(symbol);
    EXPECT_TRUE(t.has_value()) << "no ticker for " << symbol;
    const double px = t ? t->best_bid_price.to_double() * discount : 0;
    OrderRequest r;
    r.instrument = symbol;
    r.side = OrderSide::kBuy;
    r.order_type = OrderType::kLimit;
    r.post_only = true;
    r.label = label;
    r.price = Price::from_string(to_step(px, tick, decimals));
    r.amount = *Qty::from_string(qty);
    return r;
  }

  const std::vector<Order>& updates() const { return updates_; }
  const std::vector<axon::models::Fill>& fills() const { return fills_; }
  const std::vector<std::string>& errors() const { return errors_; }
  int account_updates() const { return account_updates_; }
  std::map<std::string, Order>& known() { return known_; }

 private:
  axon::ExchangeConfig exchange_;
  axon::Config config_;
  axon::net::TlsContext tls_;
  std::unique_ptr<axon::net::HttpClient> http_;
  std::unique_ptr<axon::oms::ExchangeRest> rest_;
  std::unique_ptr<axon::ems::EmsService> ems_;
  std::unique_ptr<axon::oms::ExchangeSession> feed_;

  std::vector<Order> updates_;
  std::vector<axon::models::Fill> fills_;
  std::vector<std::string> replies_;
  std::vector<std::string> created_;
  std::map<std::string, std::string> created_symbol_;
  std::vector<std::string> errors_;
  std::map<std::string, Order> known_;
  int account_updates_ = 0;
};

// REST reads trail the WebSocket by a moment. Retries a bounded number of
// times, spaced out -- signed reads carry request weight.
bool eventually(Harness* h, const std::function<bool()>& check, int attempts = 5) {
  for (int i = 0; i < attempts; ++i) {
    if (i > 0) h->pump_for(500ms);
    if (check()) return true;
  }
  return false;
}

std::string join(const std::vector<std::string>& v) {
  std::string s;
  for (auto& x : v) s += x + "; ";
  return s;
}

// One connected harness for the whole suite: connecting is the slow part, and
// it is also what the first test asserts on.
class BitgetTestnet : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    if (env("AXON_TESTNET") != "1" || env("AXON_BITGET_API_KEY").empty() ||
        env("AXON_BITGET_API_SECRET").empty() || env("AXON_BITGET_PASSPHRASE").empty())
      return;
    axon::util::LoggingOptions logging;
    logging.level = axon::util::LogLevel::kWarn;
    axon::util::init_logging(logging);
    h_ = new Harness();
    h_->pump([] { return h_->live(); }, 30s);
    // Private streams can drop events right after subscribe; give them a beat
    // so the first test's order is seen.
    h_->pump_for(1s);
  }

  static void TearDownTestSuite() {
    if (h_ != nullptr) h_->cancel_leftovers();
    delete h_;
    h_ = nullptr;
  }

  void SetUp() override {
    if (h_ == nullptr)
      GTEST_SKIP() << "set AXON_TESTNET=1 and AXON_BITGET_API_KEY/_SECRET/_PASSPHRASE to run";
    ASSERT_TRUE(h_->live() || h_->pump([] { return h_->live(); }, 30s))
        << "sessions not live; errors: " << join(h_->errors());
    // Bitget allows 10 placements a second and the EMS stops new orders at
    // 8. Back-to-back tests place faster than that -- the limiter doing its
    // job -- so each starts with the window drained.
    h_->pump_for(1100ms);
  }

  // Places a resting order and returns its exchange id, or fails the test.
  std::string place_passive(const std::string& label, double discount = 0.98) {
    const auto req = h_->passive_buy(label, discount);
    const auto r = h_->place(req);
    EXPECT_TRUE(r.success) << r.error;
    const auto id = h_->order_id_for(label);
    EXPECT_TRUE(id.has_value()) << "no order-entry reply carried client id " << label
                                << "; replies: " << join(h_->replies());
    return id.value_or("");
  }

  static inline Harness* h_ = nullptr;
};

// ===========================================================================
// Connectivity and authentication
// ===========================================================================

// Bitget logs in with base64(HMAC-SHA256) over seconds+"GET/user/verify" and
// the passphrase. A wrong signature or passphrase never reaches live.
TEST_F(BitgetTestnet, FeedSessionGoesLive) {
  EXPECT_TRUE(h_->live());
  EXPECT_TRUE(h_->errors().empty()) << join(h_->errors());
}

// Every signed REST read the reconcilers depend on. An empty account has no
// positions, so only the absence of an error is asserted.
TEST_F(BitgetTestnet, SignedRestReadsAreAccepted) {
  auto [orders, oerr] = h_->open_orders();
  EXPECT_EQ(oerr, "");
  auto [positions, perr] = h_->positions();
  EXPECT_EQ(perr, "");
  auto [trades, terr] = h_->user_trades(now_ms() - 3600'000);
  EXPECT_EQ(terr, "");
}

TEST_F(BitgetTestnet, TickerHasATwoSidedBook) {
  auto t = h_->ticker();
  ASSERT_TRUE(t.has_value());
  EXPECT_GT(t->best_bid_price.to_double(), 0);
  EXPECT_GT(t->best_ask_price.to_double(), t->best_bid_price.to_double());
}

// ===========================================================================
// Order lifecycle: place -> feed open -> modify -> cancel -> feed cancelled
// ===========================================================================

TEST_F(BitgetTestnet, PlacedOrderIsAcceptedAndReportedOnTheFeed) {
  const auto label = fresh_label("p");
  const auto req = h_->passive_buy(label);
  const auto r = h_->place(req);
  ASSERT_TRUE(r.success) << r.error;
  const auto id = h_->order_id_for(label);
  ASSERT_TRUE(id.has_value()) << "replies: " << join(h_->replies());

  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kOpen)) << "never open; saw " << h_->seen();
  const auto o = *h_->latest(*id);
  EXPECT_EQ(o.instrument, kSymbol);
  EXPECT_EQ(o.side, OrderSide::kBuy);
  EXPECT_EQ(o.order_type, OrderType::kLimit);
  ASSERT_TRUE(o.price.has_value());
  EXPECT_EQ(o.price->raw(), req.price->raw());
  EXPECT_EQ(o.amount.raw(), req.amount.raw());
  EXPECT_EQ(o.filled_amount.raw(), 0);

  EXPECT_TRUE(eventually(h_, [&] {
    auto [orders, err] = h_->open_orders();
    for (auto& x : orders)
      if (x.order_id == *id) return true;
    return false;
  })) << "open-orders snapshot does not list " << *id;

  EXPECT_TRUE(h_->cancel(*id).first);
  EXPECT_TRUE(h_->await_status(*id, OrderStatus::kCancelled));
}

TEST_F(BitgetTestnet, CancelIsAcceptedAndReportedOnTheFeed) {
  const auto id = place_passive(fresh_label("c"));
  ASSERT_FALSE(id.empty());
  ASSERT_TRUE(h_->await_status(id, OrderStatus::kOpen)) << id << " never open; saw " << h_->seen();

  auto [ok, err] = h_->cancel(id);
  EXPECT_TRUE(ok) << err;
  ASSERT_TRUE(h_->await_status(id, OrderStatus::kCancelled));

  EXPECT_TRUE(eventually(h_, [&] {
    auto [orders, oerr] = h_->open_orders();
    if (!oerr.empty()) return false;
    for (auto& x : orders)
      if (x.order_id == id) return false;
    return true;
  })) << "cancelled order still listed open";
}

TEST_F(BitgetTestnet, ModifyMovesThePriceAndKeepsTheQuantity) {
  const auto id = place_passive(fresh_label("m"));
  ASSERT_FALSE(id.empty());
  ASSERT_TRUE(h_->await_status(id, OrderStatus::kOpen));
  const auto before = *h_->latest(id);

  const auto new_price = *Price::from_string(h_->price_str(before.price->to_double() - 10.0));
  const auto r = h_->modify(id, std::nullopt, new_price);
  EXPECT_TRUE(r.success) << r.error;

  ASSERT_TRUE(h_->pump([&] {
    auto o = h_->latest(id);
    return o && o->price && o->price->raw() == new_price.raw();
  })) << "the feed never reported the amended price; saw " << h_->seen();
  EXPECT_EQ(h_->latest(id)->amount.raw(), before.amount.raw());
  EXPECT_EQ(h_->latest(id)->status, OrderStatus::kOpen);

  EXPECT_TRUE(h_->cancel(id).first);
  EXPECT_TRUE(h_->await_status(id, OrderStatus::kCancelled));
}

// A post-only order that would take liquidity must never fill. Bitget accepts
// it and cancels it at once (cancelReason post_only_fill_cancel).
TEST_F(BitgetTestnet, PostOnlyThatWouldCrossNeverFills) {
  const auto label = fresh_label("x");
  auto t = h_->ticker();
  ASSERT_TRUE(t.has_value());
  auto req = h_->passive_buy(label);
  req.price = *Price::from_string(h_->price_str(t->best_ask_price.to_double() * 1.002));

  const size_t fills_before = h_->fills().size();
  const auto r = h_->place(req);
  if (!r.success) {
    EXPECT_FALSE(r.error.empty());
  } else {
    const auto id = h_->order_id_for(label);
    ASSERT_TRUE(id.has_value()) << "replies: " << join(h_->replies());
    ASSERT_TRUE(h_->await_status(*id, OrderStatus::kCancelled)) << "saw " << h_->seen();
    EXPECT_EQ(h_->latest(*id)->filled_amount.raw(), 0);
  }
  h_->pump_for(1s);
  EXPECT_EQ(h_->fills().size(), fills_before);
}

// ===========================================================================
// Rejections
// ===========================================================================

// The venue's reason must reach the caller, not a timeout.
TEST_F(BitgetTestnet, ExchangeRejectionCarriesTheExchangesReason) {
  auto req = h_->passive_buy(fresh_label("r"));
  req.amount = *Qty::from_string(kBelowMinQty);
  const auto r = h_->place(req);
  EXPECT_FALSE(r.success);
  EXPECT_FALSE(r.error.empty());
  EXPECT_NE(r.error, "the exchange did not reply in time");
}

TEST_F(BitgetTestnet, CancellingAnUnknownOrderFails) {
  Order fake;
  fake.order_id = "1";
  fake.instrument = kSymbol;
  h_->known()["1"] = fake;
  auto [ok, err] = h_->cancel("1");
  EXPECT_FALSE(ok);
  EXPECT_FALSE(err.empty());
}

// ===========================================================================
// Fills
// ===========================================================================

// The one test that trades: buys the minimum at market and sells it straight
// back, so the account's position is where it started.
TEST_F(BitgetTestnet, MarketOrderFillIsReportedAndReconcilable) {
  const auto start_ms = now_ms() - 5000;
  const auto before = h_->position_size();
  EXPECT_TRUE(before.has_value()) << "positions unreadable";

  const auto qty = *Qty::from_string(kMarketQty);
  auto market = [&](OrderSide side, const std::string& label) {
    OrderRequest r;
    r.instrument = kSymbol;
    r.side = side;
    r.order_type = OrderType::kMarket;
    r.amount = qty;
    r.label = label;
    return r;
  };

  const auto buy_label = fresh_label("f");
  const size_t fills_before = h_->fills().size();
  const auto r = h_->place(market(OrderSide::kBuy, buy_label));
  ASSERT_TRUE(r.success) << r.error;
  const auto id = h_->order_id_for(buy_label);
  ASSERT_TRUE(id.has_value()) << "replies: " << join(h_->replies());

  struct Unwind {
    Harness* h;
    std::function<OrderRequest()> make;
    ~Unwind() { h->place(make()); h->pump_for(2s); }
  } unwind{h_, [&] { return market(OrderSide::kSell, fresh_label("u")); }};

  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kFilled)) << "saw " << h_->seen();
  ASSERT_TRUE(h_->pump([&] {
    Qty sum{};
    for (size_t i = fills_before; i < h_->fills().size(); ++i)
      if (h_->fills()[i].order_id == *id) sum = sum + h_->fills()[i].amount;
    return sum.raw() >= qty.raw();
  })) << "fills on the feed never added up to the order";

  Qty filled{};
  std::vector<std::string> trade_ids;
  for (size_t i = fills_before; i < h_->fills().size(); ++i) {
    const auto& f = h_->fills()[i];
    if (f.order_id != *id) continue;
    EXPECT_EQ(f.instrument, kSymbol);
    EXPECT_EQ(f.side, OrderSide::kBuy);
    EXPECT_GT(f.price.to_double(), 0);
    EXPECT_FALSE(f.trade_id.empty());
    EXPECT_EQ(f.liquidity, axon::models::Liquidity::kTaker);
    filled = filled + f.amount;
    trade_ids.push_back(f.trade_id);
  }
  EXPECT_EQ(filled.raw(), qty.raw());
  EXPECT_EQ(h_->latest(*id)->filled_amount.raw(), qty.raw());

  // The fill reconciler's source agrees on the trade ids.
  bool listed = false;
  std::string trades_error;
  for (int attempt = 0; attempt < 8 && !listed; ++attempt) {
    if (attempt > 0) h_->pump_for(1s);
    auto [trades, err] = h_->user_trades(start_ms);
    trades_error = err;
    if (!err.empty()) break;
    size_t matched = 0;
    for (auto& tr : trades)
      for (auto& tid : trade_ids) matched += (tr.trade_id == tid && tr.order_id == *id);
    listed = matched == trade_ids.size();
  }
  EXPECT_TRUE(listed) << "REST fills do not list the feed's trade ids: " << trades_error;

  const auto after = h_->position_size();
  EXPECT_TRUE(after.has_value()) << "positions unreadable";
  if (before && after) {
    EXPECT_NEAR(*after - *before, qty.to_double(), 1e-9);
  }
}

// ===========================================================================
// Order-entry replies, client order ids, idempotency and lookup
// ===========================================================================

// The raw acceptance carries the exchange's order id, and it is the same id
// the feed then reports. (OrderResult::order is empty for both venues: their
// replies carry ids only, and the feed supplies the rest.)
TEST_F(BitgetTestnet, PlaceReplyCarriesTheOrderIdTheFeedReports) {
  const auto label = fresh_label("g");
  const auto r = h_->place(h_->passive_buy(label));
  ASSERT_TRUE(r.success) << r.error;
  const auto id = h_->order_id_for(label);
  ASSERT_TRUE(id.has_value()) << "replies: " << join(h_->replies());
  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kOpen)) << *id << " never open; saw " << h_->seen();
  EXPECT_EQ(h_->latest(*id)->internal_order_id.value_or(""), label);

  const auto [ok, err] = h_->cancel(*id);
  EXPECT_TRUE(ok) << err;
  EXPECT_TRUE(h_->await_status(*id, OrderStatus::kCancelled));
}

// With no label, the exchange is given our internal_order_id and echoes it on
// every update -- the handle that resolves an order whose reply was lost.
TEST_F(BitgetTestnet, FeedUpdatesCarryTheInternalOrderId) {
  auto req = h_->passive_buy("");
  req.label.reset();
  const auto r = h_->place(req);
  ASSERT_TRUE(r.success) << r.error;
  const auto id = h_->order_id_for(req.internal_order_id);
  ASSERT_TRUE(id.has_value()) << "the exchange did not echo the internal_order_id";
  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kOpen));
  EXPECT_EQ(h_->latest(*id)->internal_order_id.value_or(""), req.internal_order_id);

  h_->cancel(*id);
  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kCancelled));
  EXPECT_EQ(h_->latest(*id)->internal_order_id.value_or(""), req.internal_order_id);
}

TEST_F(BitgetTestnet, SingleOrderLookupReportsOpenAndFinalState) {
  const auto label = fresh_label("l");
  const auto id = place_passive(label);
  ASSERT_FALSE(id.empty());
  ASSERT_TRUE(h_->await_status(id, OrderStatus::kOpen));
  const auto local = *h_->latest(id);

  std::optional<Order> open;
  std::string err;
  eventually(h_, [&] {
    std::tie(open, err) = h_->get_order(local);
    return open.has_value();
  });
  ASSERT_TRUE(open.has_value()) << err;
  EXPECT_EQ(open->order_id, id);
  EXPECT_EQ(open->status, OrderStatus::kOpen);
  EXPECT_EQ(open->internal_order_id.value_or(""), label);

  ASSERT_TRUE(h_->cancel(id).first);
  ASSERT_TRUE(h_->await_status(id, OrderStatus::kCancelled));
  std::optional<Order> done;
  std::string err2;
  eventually(h_, [&] {
    std::tie(done, err2) = h_->get_order(local);
    return done.has_value() && done->status == OrderStatus::kCancelled;
  });
  ASSERT_TRUE(done.has_value()) << err2;
  EXPECT_EQ(done->status, OrderStatus::kCancelled);
}

// The retry a strategy reaches for after a timeout must not become a second
// order. The EMS refuses it before it is sent.
TEST_F(BitgetTestnet, ResubmittingTheSameRequestIsRefused) {
  const auto label = fresh_label("d");
  const auto req = h_->passive_buy(label);
  const auto first = h_->place(req);
  ASSERT_TRUE(first.success) << first.error;
  const auto id = h_->order_id_for(label);
  ASSERT_TRUE(id.has_value());

  const auto again = h_->place(req);
  EXPECT_FALSE(again.success);
  EXPECT_NE(again.error.find("duplicate internal_order_id"), std::string::npos) << again.error;

  int with_label = 0;
  eventually(h_, [&] {
    auto [orders, err] = h_->open_orders();
    with_label = 0;
    for (auto& o : orders) with_label += o.internal_order_id.value_or("") == label;
    return err.empty() && with_label > 0;
  });
  EXPECT_EQ(with_label, 1) << "the exchange holds more than one order for one request";

  h_->cancel(*id);
  h_->await_status(*id, OrderStatus::kCancelled);
}

// ===========================================================================
// Scenarios: the whole life of one order, checked at every step
// ===========================================================================

// A limit order that cannot fill: place it, check what comes back, find it in
// the open-orders snapshot, cancel it, and check the snapshot is back to what
// it was. Orders already on the account are left alone and compared against.
TEST_F(BitgetTestnet, ScenarioLimitOrderRestsIsListedAndCancels) {
  auto ids_of = [](const std::vector<Order>& orders) {
    std::vector<std::string> ids;
    for (auto& o : orders) ids.push_back(o.order_id);
    std::sort(ids.begin(), ids.end());
    return ids;
  };
  auto [orders_before, berr] = h_->open_orders();
  ASSERT_EQ(berr, "");
  const auto before_ids = ids_of(orders_before);

  // 1. Place, far from the touch.
  const auto label = fresh_label("s");
  const auto req = h_->passive_buy(label);
  const auto r = h_->place(req);
  ASSERT_TRUE(r.success) << r.error;
  EXPECT_FALSE(r.outcome_unknown);
  const auto id = h_->order_id_for(label);
  ASSERT_TRUE(id.has_value()) << "the order-entry reply carried no order id for " << label;

  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kOpen)) << "never open; saw " << h_->seen();
  {
    const auto o = *h_->latest(*id);
    EXPECT_EQ(o.order_id, *id);
    EXPECT_EQ(o.instrument, kSymbol);
    EXPECT_EQ(o.side, OrderSide::kBuy);
    EXPECT_EQ(o.order_type, OrderType::kLimit);
    ASSERT_TRUE(o.price.has_value());
    EXPECT_EQ(o.price->raw(), req.price->raw());
    EXPECT_EQ(o.amount.raw(), req.amount.raw());
    EXPECT_EQ(o.filled_amount.raw(), 0);
    EXPECT_EQ(o.internal_order_id.value_or(""), label);
  }

  // 2. The open-orders snapshot lists it, once, with the same fields, and
  //    nothing else changed.
  std::vector<Order> listed;
  ASSERT_TRUE(eventually(h_, [&] {
    std::string err;
    std::tie(listed, err) = h_->open_orders();
    return err.empty() && listed.size() == orders_before.size() + 1;
  })) << "open orders: expected " << orders_before.size() + 1 << ", got " << listed.size();
  int matches = 0;
  for (auto& o : listed) {
    if (o.order_id != *id) continue;
    ++matches;
    EXPECT_EQ(o.instrument, kSymbol);
    EXPECT_EQ(o.side, OrderSide::kBuy);
    EXPECT_EQ(o.order_type, OrderType::kLimit);
    EXPECT_EQ(o.status, OrderStatus::kOpen);
    ASSERT_TRUE(o.price.has_value());
    EXPECT_EQ(o.price->raw(), req.price->raw());
    EXPECT_EQ(o.amount.raw(), req.amount.raw());
    EXPECT_EQ(o.filled_amount.raw(), 0);
    EXPECT_EQ(o.internal_order_id.value_or(""), label);
  }
  EXPECT_EQ(matches, 1);

  // 3. Cancel: accepted, reported cancelled on the feed, nothing filled.
  const auto [ok, cerr] = h_->cancel(*id);
  EXPECT_TRUE(ok) << cerr;
  EXPECT_EQ(cerr, "");
  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kCancelled)) << "saw " << h_->seen();
  EXPECT_EQ(h_->latest(*id)->filled_amount.raw(), 0);
  EXPECT_EQ(h_->latest(*id)->instrument, kSymbol);

  // 4. The snapshot is back to exactly what it was -- empty, on a clean account.
  std::vector<std::string> after_ids;
  EXPECT_TRUE(eventually(h_, [&] {
    auto [orders, err] = h_->open_orders();
    after_ids = ids_of(orders);
    return err.empty() && after_ids == before_ids;
  })) << "open orders after the cancel: " << after_ids.size() << ", before the test: "
      << before_ids.size();
}

// A market order that fills: buy the minimum, check the order and the position
// it creates, sell it back, and check the position is where it started --
// gone, on a flat account.
TEST_F(BitgetTestnet, ScenarioMarketOrderOpensAndClosesAPosition) {
  auto position_row = [&]() -> std::optional<axon::models::Position> {
    auto [ps, err] = h_->positions();
    EXPECT_EQ(err, "");
    for (auto& p : ps)
      if (p.instrument == kSymbol && p.size.raw() != 0) return p;
    return std::nullopt;
  };
  const auto before = h_->position_size();
  ASSERT_TRUE(before.has_value()) << "positions unreadable";

  const auto qty = *Qty::from_string(kMarketQty);
  auto market = [&](OrderSide side, const std::string& label) {
    OrderRequest r;
    r.instrument = kSymbol;
    r.side = side;
    r.order_type = OrderType::kMarket;
    r.amount = qty;
    r.label = label;
    return r;
  };
  // Checks a market order from acceptance to its last fill.
  auto expect_filled = [&](OrderSide side, const std::string& label) -> std::optional<std::string> {
    const size_t fills_before = h_->fills().size();
    const auto r = h_->place(market(side, label));
    EXPECT_TRUE(r.success) << r.error;
    EXPECT_FALSE(r.outcome_unknown);
    if (!r.success) return std::nullopt;
    const auto id = h_->order_id_for(label);
    EXPECT_TRUE(id.has_value()) << "the order-entry reply carried no order id for " << label;
    if (!id) return std::nullopt;
    EXPECT_TRUE(h_->await_status(*id, OrderStatus::kFilled)) << "saw " << h_->seen();
    const auto o = h_->latest(*id);
    if (!o) return id;
    EXPECT_EQ(o->instrument, kSymbol);
    EXPECT_EQ(o->side, side);
    EXPECT_EQ(o->order_type, OrderType::kMarket);
    EXPECT_EQ(o->status, OrderStatus::kFilled);
    EXPECT_EQ(o->amount.raw(), qty.raw());
    EXPECT_EQ(o->filled_amount.raw(), qty.raw());
    EXPECT_TRUE(o->average_price.has_value() && o->average_price->to_double() > 0)
        << "a filled order reports no average price";
    EXPECT_EQ(o->internal_order_id.value_or(""), label);
    // Its fills arrive too, and add up.
    Qty filled{};
    h_->pump([&] {
      filled = Qty{};
      for (size_t i = fills_before; i < h_->fills().size(); ++i)
        if (h_->fills()[i].order_id == *id) filled = filled + h_->fills()[i].amount;
      return filled.raw() >= qty.raw();
    }, 10s);
    EXPECT_EQ(filled.raw(), qty.raw()) << "fills on the feed do not add up to the order";
    return id;
  };

  // 1. Buy at market.
  const auto buy_id = expect_filled(OrderSide::kBuy, fresh_label("o"));
  ASSERT_TRUE(buy_id.has_value());

  // Whatever fails below, do not leave the position open.
  struct Unwind {
    Harness* h;
    std::function<OrderRequest()> make;
    bool armed = true;
    ~Unwind() {
      if (!armed) return;
      h->place(make());
      h->pump_for(2s);
    }
  } unwind{h_, [&] { return market(OrderSide::kSell, fresh_label("u")); }};

  // 2. The position snapshot shows it.
  std::optional<double> opened;
  EXPECT_TRUE(eventually(h_, [&] {
    opened = h_->position_size();
    return opened && std::abs(*opened - *before - qty.to_double()) < 1e-9;
  })) << "position after the buy: " << opened.value_or(-1) << ", before: " << *before;
  if (*before == 0.0) {
    const auto row = position_row();
    ASSERT_TRUE(row.has_value()) << "no position listed for " << kSymbol;
    EXPECT_EQ(row->instrument, kSymbol);
    EXPECT_EQ(row->direction, "buy");
    EXPECT_EQ(row->size.raw(), qty.raw());
    EXPECT_GT(row->average_price.to_double(), 0);
  }

  // 3. Sell it back.
  unwind.armed = false;  // this IS the unwind; a second sell would go short
  const auto sell_id = expect_filled(OrderSide::kSell, fresh_label("q"));
  EXPECT_TRUE(sell_id.has_value());

  // 4. The position is back where it started -- no row at all if it was flat.
  std::optional<double> closed;
  EXPECT_TRUE(eventually(h_, [&] {
    closed = h_->position_size();
    return closed && std::abs(*closed - *before) < 1e-9;
  })) << "position after the sell: " << closed.value_or(-1) << ", before: " << *before;
  if (*before == 0.0) {
    EXPECT_FALSE(position_row().has_value()) << "a position is still listed for " << kSymbol;
  }
}

// ===========================================================================
// TradFi: a stock perpetual through the same path
// ===========================================================================
//
// TSLAUSDT is an ordinary USDT-FUTURES symbol with its own tick (0.01), lot
// (0.01 shares) and a 2% price band. These run the lifecycle on it to prove
// nothing in the path assumes a crypto symbol.

constexpr const char* kTradFiSymbol = "TSLAUSDT";
constexpr double kTradFiTick = 0.01;
constexpr int kTradFiDecimals = 2;
constexpr const char* kTradFiPassiveQty = "0.05";  // ~17 USDT
constexpr const char* kTradFiMarketQty = "0.02";   // ~7 USDT, over the minimum
constexpr double kTradFiDiscount = 0.99;           // inside the 2% band

TEST_F(BitgetTestnet, TradFiLimitOrderRestsModifiesAndCancels) {
  const auto label = fresh_label("t");
  const auto req = h_->passive_buy(label, kTradFiDiscount, kTradFiSymbol, kTradFiTick,
                                   kTradFiDecimals, kTradFiPassiveQty);
  const auto r = h_->place(req);
  ASSERT_TRUE(r.success) << r.error;
  const auto id = h_->order_id_for(label);
  ASSERT_TRUE(id.has_value()) << "replies: " << join(h_->replies());

  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kOpen)) << "never open; saw " << h_->seen();
  {
    const auto o = *h_->latest(*id);
    EXPECT_EQ(o.instrument, kTradFiSymbol);
    EXPECT_EQ(o.side, OrderSide::kBuy);
    EXPECT_EQ(o.order_type, OrderType::kLimit);
    ASSERT_TRUE(o.price.has_value());
    EXPECT_EQ(o.price->raw(), req.price->raw());
    EXPECT_EQ(o.amount.raw(), req.amount.raw());
    EXPECT_EQ(o.filled_amount.raw(), 0);
    EXPECT_EQ(o.internal_order_id.value_or(""), label);
  }

  EXPECT_TRUE(eventually(h_, [&] {
    auto [orders, err] = h_->open_orders();
    for (auto& x : orders)
      if (x.order_id == *id && x.instrument == kTradFiSymbol) return true;
    return false;
  })) << "open-orders snapshot does not list " << *id;

  const auto new_price = *Price::from_string(
      to_step(req.price->to_double() - 0.05, kTradFiTick, kTradFiDecimals));
  const auto m = h_->modify(*id, std::nullopt, new_price);
  EXPECT_TRUE(m.success) << m.error;
  EXPECT_TRUE(h_->pump([&] {
    auto o = h_->latest(*id);
    return o && o->price && o->price->raw() == new_price.raw();
  })) << "the feed never reported the amended price; saw " << h_->seen();

  const auto [ok, err] = h_->cancel(*id);
  EXPECT_TRUE(ok) << err;
  ASSERT_TRUE(h_->await_status(*id, OrderStatus::kCancelled)) << "saw " << h_->seen();
  EXPECT_EQ(h_->latest(*id)->filled_amount.raw(), 0);
}

TEST_F(BitgetTestnet, TradFiMarketOrderOpensAndClosesAPosition) {
  const auto before = h_->position_size(kTradFiSymbol);
  ASSERT_TRUE(before.has_value()) << "positions unreadable";
  const auto qty = *Qty::from_string(kTradFiMarketQty);
  auto market = [&](OrderSide side, const std::string& label) {
    OrderRequest r;
    r.instrument = kTradFiSymbol;
    r.side = side;
    r.order_type = OrderType::kMarket;
    r.amount = qty;
    r.label = label;
    return r;
  };
  auto fill = [&](OrderSide side, const std::string& label) -> bool {
    const auto r = h_->place(market(side, label));
    EXPECT_TRUE(r.success) << r.error;
    if (!r.success) return false;
    const auto id = h_->order_id_for(label);
    EXPECT_TRUE(id.has_value()) << "replies: " << join(h_->replies());
    if (!id) return false;
    EXPECT_TRUE(h_->await_status(*id, OrderStatus::kFilled)) << "saw " << h_->seen();
    const auto o = h_->latest(*id);
    if (!o) return false;
    EXPECT_EQ(o->instrument, kTradFiSymbol);
    EXPECT_EQ(o->filled_amount.raw(), qty.raw());
    EXPECT_TRUE(o->average_price.has_value() && o->average_price->to_double() > 0);
    return true;
  };

  ASSERT_TRUE(fill(OrderSide::kBuy, fresh_label("tb")));
  struct Unwind {
    Harness* h;
    std::function<OrderRequest()> make;
    bool armed = true;
    ~Unwind() {
      if (!armed) return;
      h->place(make());
      h->pump_for(2s);
    }
  } unwind{h_, [&] { return market(OrderSide::kSell, fresh_label("tu")); }};

  std::optional<double> opened;
  EXPECT_TRUE(eventually(h_, [&] {
    opened = h_->position_size(kTradFiSymbol);
    return opened && std::abs(*opened - *before - qty.to_double()) < 1e-9;
  })) << "position after the buy: " << opened.value_or(-1) << ", before: " << *before;

  unwind.armed = false;
  EXPECT_TRUE(fill(OrderSide::kSell, fresh_label("ts")));
  std::optional<double> closed;
  EXPECT_TRUE(eventually(h_, [&] {
    closed = h_->position_size(kTradFiSymbol);
    return closed && std::abs(*closed - *before) < 1e-9;
  })) << "position after the sell: " << closed.value_or(-1) << ", before: " << *before;
}

}  // namespace
