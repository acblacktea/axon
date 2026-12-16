// The shared data model: the local orderbook every adapter maintains, the
// venue-timestamp rule the age metric relies on, and the JSON shape published
// to subscribers.

#include "test_support.h"

#include "axon/market_data/parse.h"

#include <glaze/glaze.hpp>

#include <map>

namespace mds_test {
namespace {

TEST(Orderbook, BidsDescendAndAsksAscend) {
    Orderbook b;
    b.apply_bid(dec(99), dec(1));
    b.apply_bid(dec(101), dec(2));
    b.apply_bid(dec(100), dec(3));
    b.apply_ask(dec(103), dec(1));
    b.apply_ask(dec(102), dec(1));

    auto bids = b.top_bids(10);
    ASSERT_EQ(bids.size(), 3u);
    EXPECT_DOUBLE_EQ(dbl(bids[0].price), dbl(101));
    EXPECT_DOUBLE_EQ(dbl(bids[2].price), dbl(99));
    EXPECT_DOUBLE_EQ(dbl(b.best_ask()->price), dbl(102));
    EXPECT_DOUBLE_EQ(dbl(b.best_bid()->quantity), dbl(2));
}

// Every supported venue encodes "level removed" as quantity zero.
TEST(Orderbook, ZeroQuantityRemovesTheLevel) {
    Orderbook b;
    b.apply_bid(dec(100), dec(1));
    b.apply_bid(dec(100), dec(0));
    b.apply_ask(dec(101), dec(0));  // removing an absent level is harmless
    EXPECT_TRUE(b.empty());
}

TEST(Orderbook, SamePriceReplacesRatherThanAccumulates) {
    Orderbook b;
    b.apply_ask(dec(101), dec(1));
    b.apply_ask(dec(101), dec(7));
    EXPECT_EQ(b.asks.size(), 1u);
    EXPECT_DOUBLE_EQ(dbl(b.best_ask()->quantity), dbl(7));
}

TEST(Orderbook, MidAndSpreadNeedBothSides) {
    Orderbook b;
    b.apply_bid(dec(100), dec(1));
    EXPECT_FALSE(b.mid_price().has_value());
    EXPECT_FALSE(b.spread().has_value());
    b.apply_ask(dec(102), dec(1));
    EXPECT_DOUBLE_EQ(dbl(*b.mid_price()), dbl(101));
    EXPECT_DOUBLE_EQ(dbl(*b.spread()), dbl(2));
}

TEST(Orderbook, SnapshotCopiesTheTopLevelsAndMetadata) {
    Orderbook b;
    b.symbol = "ETH_USDT_SPOT";
    b.exchange = "binance_spot";
    b.sequence = 42;
    b.timestamp = 1000;
    b.local_timestamp = 1005;
    for (int i = 0; i < 10; ++i) {
        b.apply_bid(dec(100 - i), dec(1));
        b.apply_ask(dec(101 + i), dec(1));
    }
    auto s = b.snapshot(3);
    EXPECT_EQ(s.symbol, "ETH_USDT_SPOT");
    EXPECT_EQ(s.exchange, "binance_spot");
    EXPECT_EQ(s.sequence, 42);
    EXPECT_EQ(s.timestamp, 1000);
    EXPECT_EQ(s.local_timestamp, 1005);
    ASSERT_EQ(s.bids.size(), 3u);
    EXPECT_DOUBLE_EQ(dbl(s.bids[2].price), dbl(98));
    EXPECT_DOUBLE_EQ(dbl(s.asks[2].price), dbl(103));
}

TEST(Orderbook, ClearResetsLevelsAndSequence) {
    Orderbook b;
    b.apply_bid(dec(1), dec(1));
    b.sequence = 9;
    b.clear();
    EXPECT_TRUE(b.empty());
    EXPECT_EQ(b.sequence, 0);
}

// The age metric must skip streams that carry no venue time. Adapters mark
// those by stamping both fields from one now_ms() call.
TEST(VenueTimestamp, EqualStampsMeanTheVenueSentNone) {
    TickerData t;
    t.timestamp = t.local_timestamp = 1700000000000;
    EXPECT_EQ(venue_timestamp(t), 0);

    t.local_timestamp = t.timestamp + 12;
    EXPECT_EQ(venue_timestamp(t), 1700000000000);

    KlineData k;
    k.timestamp = 5;
    k.local_timestamp = 9;
    EXPECT_EQ(venue_timestamp(EventData{k}), 5);
}

TEST(Enums, MarketTypeRoundTripsAndDefaultsToSpot) {
    for (auto mt : {MarketType::Spot, MarketType::UsdtFutures, MarketType::CoinFutures})
        EXPECT_EQ(parse_market_type(to_string(mt)), mt);
    EXPECT_EQ(parse_market_type("nonsense"), MarketType::Spot);
    EXPECT_EQ(to_string(DataType::Depth), "depth");
    EXPECT_EQ(to_string(DataType::Ticker), "ticker");
    EXPECT_EQ(to_string(DataType::Kline), "kline");
}

// The published JSON is the subscriber contract (example/subscriber.py reads
// these keys). Renaming a field here breaks every consumer silently.
TEST(Serialization, OrderbookJsonShape) {
    OrderbookSnapshot s{"ETH_USDT_SPOT", "okx", {{dec(2000.5), dec(1.25)}}, {{dec(2001), dec(3)}}, 7, 100, 101};
    EXPECT_EQ(glz::write_json(s).value(),
              R"({"symbol":"ETH_USDT_SPOT","exchange":"okx","bids":[{"price":2000.5,"quantity":1.25}],)"
              R"("asks":[{"price":2001,"quantity":3}],"sequence":7,"timestamp":100,"local_timestamp":101})");
}

TEST(Serialization, TickerJsonShape) {
    TickerData t{"BTC_USDT_PERP", "bybit_linear", dec(1), dec(2), dec(3), dec(4), 5, 6};
    EXPECT_EQ(glz::write_json(t).value(),
              R"({"symbol":"BTC_USDT_PERP","exchange":"bybit_linear","best_bid_price":1,)"
              R"("best_bid_qty":2,"best_ask_price":3,"best_ask_qty":4,"timestamp":5,"local_timestamp":6})");
}

TEST(Serialization, KlineJsonShape) {
    KlineData k{"ETH_USD_PERP", "hyperliquid", "1m", 0, 59999, dec(1), dec(2), dec(0.5), dec(1.5), 10, 20, 3, true, 7, 8};
    EXPECT_EQ(glz::write_json(k).value(),
              R"({"symbol":"ETH_USD_PERP","exchange":"hyperliquid","interval":"1m","open_time":0,)"
              R"("close_time":59999,"open":1,"high":2,"low":0.5,"close":1.5,"volume":10,)"
              R"("quote_volume":20,"num_trades":3,"is_closed":true,"timestamp":7,"local_timestamp":8})");
}

// ---------------------------------------------------------------------------
// Book window and number parsing
// ---------------------------------------------------------------------------

TEST(OrderbookTrim, KeepsTheBestLevelsOnEachSide) {
    Orderbook ob;
    for (int i = 0; i < 10; ++i) {
        ob.apply_bid(dec(100.0 - i), dec(1.0));
        ob.apply_ask(dec(101.0 + i), dec(1.0));
    }
    ob.trim(3);
    ASSERT_EQ(ob.bids.size(), 3u);
    ASSERT_EQ(ob.asks.size(), 3u);
    EXPECT_EQ(ob.bids.at(0).price, dec(100));
    EXPECT_EQ(ob.bids.at(2).price, dec(98));
    EXPECT_EQ(ob.asks.at(0).price, dec(101));
    EXPECT_EQ(ob.asks.at(2).price, dec(103));

    ob.trim(50);  // already inside the window: untouched
    EXPECT_EQ(ob.bids.size(), 3u);
}

// The flat sides must behave exactly like the sorted maps they replaced,
// including deep inserts that take the binary-search path.
TEST(OrderbookSide, MatchesASortedMapUnderRandomUpdates) {
    Orderbook ob;
    std::map<double, double, std::greater<>> ref_b;
    std::map<double, double>                 ref_a;
    uint32_t x = 12345;
    auto rnd = [&] { x = x * 1664525u + 1013904223u; return x >> 8; };
    for (int n = 0; n < 20000; ++n) {
        const double px  = 1000 + static_cast<int>(rnd() % 200) * 0.5;
        const double qty = rnd() % 3 == 0 ? 0.0 : (rnd() % 100) / 10.0 + 0.1;
        if (rnd() & 1) {
            ob.apply_bid(dec(px), dec(qty));
            if (qty == 0) ref_b.erase(px); else ref_b[px] = qty;
        } else {
            ob.apply_ask(dec(px), dec(qty));
            if (qty == 0) ref_a.erase(px); else ref_a[px] = qty;
        }
    }
    ASSERT_EQ(ob.bids.size(), ref_b.size());
    ASSERT_EQ(ob.asks.size(), ref_a.size());
    size_t i = 0;
    for (auto& [p, q] : ref_b) { EXPECT_EQ(ob.bids.at(i).price, dec(p)); EXPECT_EQ(ob.bids.at(i).quantity, dec(q)); ++i; }
    i = 0;
    for (auto& [p, q] : ref_a) { EXPECT_EQ(ob.asks.at(i).price, dec(p)); EXPECT_EQ(ob.asks.at(i).quantity, dec(q)); ++i; }
}

TEST(OrderbookSide, RawTextFollowsItsLevel) {
    Orderbook ob;
    ob.apply_bid(dec(100), dec(1), "100:1");
    ob.apply_bid(dec(102), dec(2), "102:2");
    ob.apply_bid(dec(101), dec(3), "101:3");
    ob.apply_bid(dec(102), dec(0));
    ob.apply_bid(dec(101), dec(4), "101:4");
    ASSERT_EQ(ob.bids.size(), 2u);
    EXPECT_EQ(ob.bids.raw_at(0), "101:4");
    EXPECT_EQ(ob.bids.raw_at(1), "100:1");
    ob.trim(1);
    EXPECT_EQ(ob.bids.raw_at(0), "101:4");
    Orderbook plain;
    plain.apply_ask(dec(5), dec(1));
    EXPECT_EQ(plain.asks.raw_at(0), "");
}

TEST(OrderbookTrim, KeepsTheBestLevelsOfEachSide) {
    Orderbook b;
    for (int p = 1; p <= 10; ++p) {
        b.apply_bid(dec(p), dec(1));
        b.apply_ask(dec(100 + p), dec(1));
    }
    b.trim(3);
    ASSERT_EQ(b.bids.size(), 3u);
    ASSERT_EQ(b.asks.size(), 3u);
    EXPECT_EQ(b.bids.at(2).price, dec(8));
    EXPECT_EQ(b.asks.at(2).price, dec(103));
}

// ---------------------------------------------------------------------------
// MapOrderbook: the untrimmed book behind Binance's full-depth diff stream
// ---------------------------------------------------------------------------

TEST(MapOrderbook, BidsDescendAndAsksAscend) {
    MapOrderbook b;
    for (int p : {98, 100, 99}) b.apply_bid(dec(p), dec(1));
    for (int p : {103, 101, 102}) b.apply_ask(dec(p), dec(1));
    const auto s = b.snapshot(10);
    ASSERT_EQ(s.bids.size(), 3u);
    EXPECT_EQ(s.bids[0].price, dec(100));
    EXPECT_EQ(s.bids[2].price, dec(98));
    EXPECT_EQ(s.asks[0].price, dec(101));
    EXPECT_EQ(s.asks[2].price, dec(103));
    EXPECT_EQ(b.bids.at(1).price, dec(99));
}

TEST(MapOrderbook, ZeroRemovesAndSamePriceReplaces) {
    MapOrderbook b;
    b.apply_bid(dec(100), dec(1));
    b.apply_bid(dec(100), dec(5));
    EXPECT_EQ(b.bids.size(), 1u);
    EXPECT_EQ(b.bids.at(0).quantity, dec(5));
    b.apply_bid(dec(100), dec(0));
    b.apply_bid(dec(50), dec(0));  // removing an unknown level is a no-op
    EXPECT_TRUE(b.empty());
}

TEST(MapOrderbook, KeepsEveryLevelAndPublishesTheTop) {
    MapOrderbook b;
    b.symbol   = "BTC_USDT_PERP";
    b.exchange = "binance_usdt_futures";
    b.sequence = 7;
    for (int p = 1; p <= 5000; ++p) b.apply_bid(dec(p), dec(1));
    EXPECT_EQ(b.bids.size(), 5000u);
    const auto s = b.snapshot(50);
    ASSERT_EQ(s.bids.size(), 50u);
    EXPECT_EQ(s.bids.front().price, dec(5000));
    EXPECT_EQ(s.bids.back().price, dec(4951));
    EXPECT_TRUE(s.asks.empty());
    EXPECT_EQ(s.symbol, "BTC_USDT_PERP");
    EXPECT_EQ(s.exchange, "binance_usdt_futures");
    EXPECT_EQ(s.sequence, 7);
    b.clear();
    EXPECT_TRUE(b.empty());
    EXPECT_EQ(b.sequence, 0);
}

TEST(ParseNumbers, MatchStodAndRejectGarbage) {
    for (const char* s : {"0", "0.1", "97123.45", "0.00012300", "1e-8", "123456789.123456789"})
        EXPECT_EQ(parse_double(s), std::stod(s)) << s;
    EXPECT_EQ(parse_int64("1797136833232"), 1797136833232LL);
    EXPECT_THROW(parse_double(""), std::invalid_argument);
    EXPECT_THROW(parse_double("abc"), std::invalid_argument);
    EXPECT_THROW(parse_int64("x1"), std::invalid_argument);
}

}  // namespace
}  // namespace mds_test
