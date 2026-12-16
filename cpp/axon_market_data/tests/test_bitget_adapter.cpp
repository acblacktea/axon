// Bitget UTA (v3) public depth: books / books50 / books5 for spot,
// usdt-futures (crypto and TradFi perps) and coin-futures.
//
// The frames below are shaped exactly as the live venue sends them (captured
// 2026-12): "action", then "arg", then "data":[{"a","b","seq","pseq","ts"}].

#include "test_support.h"

namespace mds_test {
namespace {

using A = AdapterTestAccess;

std::string books(const std::string& topic, const std::string& symbol, const std::string& action,
                  const std::string& bids, const std::string& asks, int64_t seq, int64_t pseq,
                  int64_t ts = 0) {
    if (ts == 0) ts = now_ms() - 35;
    return R"({"action":")" + action + R"(","arg":{"instType":"usdt-futures","topic":")" + topic +
           R"(","symbol":")" + symbol + R"("},"data":[{"a":)" + asks + R"(,"b":)" + bids +
           R"(,"seq":)" + std::to_string(seq) + R"(,"pseq":)" + std::to_string(pseq) +
           R"(,"ts":")" + std::to_string(ts) + R"("}],"ts":)" + std::to_string(ts + 2) + "}";
}

class BitgetTest : public MetricsTest {
protected:
    std::shared_ptr<BitgetAdapter> make(MarketType mt, std::vector<std::string> depth,
                                        size_t depth_levels = 50,
                                        std::vector<std::string> ticker = {}) {
        return std::make_shared<BitgetAdapter>(
            ioc, exchange("bitget", mt, depth, ticker, {}, depth_levels), sink.callback(),
            log.logger);
    }

    net::io_context ioc;
    EventSink       sink;
    CapturedLogger  log;
};

// ===========================================================================
// Configuration
// ===========================================================================

TEST_F(BitgetTest, ExchangeNameCarriesTheProduct) {
    EXPECT_EQ(make(MarketType::Spot, {})->exchange_name(), "bitget_spot");
    EXPECT_EQ(make(MarketType::UsdtFutures, {})->exchange_name(), "bitget_usdt_futures");
    EXPECT_EQ(make(MarketType::CoinFutures, {})->exchange_name(), "bitget_coin_futures");
}

// Crypto and TradFi perps share one symbol space on USDT-FUTURES.
TEST_F(BitgetTest, UnifiedSymbolsMapToBitgetSymbols) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP", "TSLA_USDT_PERP", "XAU_USDT_PERP"});
    EXPECT_EQ(A::book_symbols(*a),
              (std::vector<std::string>{"BTCUSDT", "TSLAUSDT", "XAUUSDT"}));
}

TEST_F(BitgetTest, SubscribeArgumentNamesInstTypeTopicAndSymbol) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    EXPECT_EQ(A::topic_arg(*a, "BTCUSDT"),
              R"({"instType":"usdt-futures","topic":"books50","symbol":"BTCUSDT"})");
    auto s = make(MarketType::Spot, {"BTC_USDT_SPOT"});
    EXPECT_EQ(A::topic_arg(*s, "BTCUSDT"),
              R"({"instType":"spot","topic":"books50","symbol":"BTCUSDT"})");
}

// books5, books50 and books (1000 levels); a request rounds up.
TEST_F(BitgetTest, DepthRoundsUpToAnOfferedTopic) {
    struct Case { size_t want; const char* topic; size_t published; };
    for (auto c : {Case{1, "books5", 1}, Case{5, "books5", 5}, Case{6, "books50", 6},
                   Case{50, "books50", 50}, Case{51, "books", 51}, Case{400, "books", 400},
                   Case{5000, "books", 1000}}) {
        auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"}, c.want);
        EXPECT_EQ(A::book_topic(*a), c.topic) << c.want;
        EXPECT_EQ(A::depth_levels(*a), c.published) << c.want;
    }
}

TEST_F(BitgetTest, TickerAndKlineAreReportedUnsupported) {
    make(MarketType::UsdtFutures, {}, 50, {"BTC_USDT_PERP"});
    bool warned = false;
    for (const auto& l : log.lines()) warned |= l.find("only depth is supported") != std::string::npos;
    EXPECT_TRUE(warned);
}

// ===========================================================================
// Depth
// ===========================================================================

// Every event carries the moment its frame reached user space, so a reader
// on this host can measure the system's own latency as now - recv_ns.
TEST_F(BitgetTest, EventsCarryTheirFramesReceiveTime) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed_at(*a, books("books50", "BTCUSDT", "snapshot", R"([["1","1"]])", R"([["2","1"]])", 10, 0),
               111);
    A::feed_at(*a, books("books50", "BTCUSDT", "update", R"([["1","2"]])", "[]", 11, 10), 222);
    ASSERT_EQ(sink.size(), 2u);
    EXPECT_EQ(sink.events[0].recv_ns, 111);
    EXPECT_EQ(sink.events[1].recv_ns, 222);
}

TEST_F(BitgetTest, SnapshotThenIncrementsMaintainTheBook) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, books("books50", "BTCUSDT", "snapshot", R"([["48474.8","1"],["48474.7","2"]])",
                      R"([["48474.9","3"]])", 100, 0));
    ASSERT_EQ(sink.size(), 1u);
    EXPECT_EQ(sink.last().event_type, "snapshot");
    EXPECT_EQ(sink.last().exchange, "bitget_usdt_futures");
    EXPECT_EQ(sink.last().symbol, "BTC_USDT_PERP");
    EXPECT_EQ(sink.last_book().sequence, 100);

    // A zero size deletes a level; pseq names the push before.
    A::feed(*a, books("books50", "BTCUSDT", "update", R"([["48474.8","0"]])",
                      R"([["48474.85","5"]])", 104, 100));
    ASSERT_EQ(sink.size(), 2u);
    EXPECT_EQ(sink.last().event_type, "update");
    const auto& b = sink.last_book();
    EXPECT_EQ(b.sequence, 104);
    ASSERT_EQ(b.bids.size(), 1u);
    EXPECT_DOUBLE_EQ(dbl(b.bids[0].price), dbl(48474.7));
    ASSERT_EQ(b.asks.size(), 2u);
    EXPECT_DOUBLE_EQ(dbl(b.asks[0].price), dbl(48474.85));
    EXPECT_DOUBLE_EQ(dbl(b.asks[0].quantity), dbl(5.0));
}

TEST_F(BitgetTest, IncrementBeforeTheFirstSnapshotIsIgnored) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, books("books50", "BTCUSDT", "update", R"([["1","1"]])", "[]", 5, 4));
    EXPECT_EQ(sink.size(), 0u);
}

// An empty side is a valid snapshot; the increment after it still applies.
TEST_F(BitgetTest, AnEmptySnapshotStillAcceptsIncrements) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, books("books50", "BTCUSDT", "snapshot", "[]", "[]", 7, 0));
    A::feed(*a, books("books50", "BTCUSDT", "update", R"([["1","1"]])", "[]", 8, 7));
    ASSERT_EQ(sink.size(), 2u);
    EXPECT_EQ(sink.last_book().bids.size(), 1u);
}

// A broken pseq chain means a lost push: the book is dropped, the topic is
// re-subscribed for a fresh snapshot, and nothing stale is published.
TEST_F(BitgetTest, SequenceGapDropsTheBookAndCountsAResync) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, books("books50", "BTCUSDT", "snapshot", R"([["10","1"]])", R"([["11","1"]])", 100, 0));
    A::feed(*a, books("books50", "BTCUSDT", "update", R"([["10","2"]])", "[]", 120, 110));
    EXPECT_EQ(sink.size(), 1u);
    EXPECT_EQ(metric("axon_mds_orderbook_resync_total",
                     {{"exchange", "bitget_usdt_futures"}, {"reason", "sequence_gap"}}), 1.0);

    // Until the fresh snapshot arrives, increments have nothing to apply to.
    A::feed(*a, books("books50", "BTCUSDT", "update", R"([["10","3"]])", "[]", 121, 120));
    EXPECT_EQ(sink.size(), 1u);
    A::feed(*a, books("books50", "BTCUSDT", "snapshot", R"([["10","4"]])", "[]", 130, 0));
    ASSERT_EQ(sink.size(), 2u);
    EXPECT_DOUBLE_EQ(dbl(sink.last_book().bids[0].quantity), dbl(4.0));
}

// books5 is a full snapshot every push: each replaces the whole book.
TEST_F(BitgetTest, SnapshotOnlyTopicReplacesTheBookEachPush) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"}, 5);
    A::feed(*a, books("books5", "BTCUSDT", "snapshot", R"([["10","1"],["9","1"]])", R"([["11","1"]])", 1, 0));
    A::feed(*a, books("books5", "BTCUSDT", "snapshot", R"([["10","2"]])", R"([["12","1"]])", 2, 0));
    ASSERT_EQ(sink.size(), 2u);
    const auto& b = sink.last_book();
    ASSERT_EQ(b.bids.size(), 1u);
    EXPECT_DOUBLE_EQ(dbl(b.bids[0].quantity), dbl(2.0));
    ASSERT_EQ(b.asks.size(), 1u);
    EXPECT_DOUBLE_EQ(dbl(b.asks[0].price), dbl(12.0));
}

TEST_F(BitgetTest, PublishedDepthIsCapped) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"}, 2);
    A::feed(*a, books("books5", "BTCUSDT", "snapshot", R"([["10","1"],["9","1"],["8","1"]])",
                      R"([["11","1"],["12","1"],["13","1"]])", 1, 0));
    ASSERT_EQ(sink.size(), 1u);
    EXPECT_EQ(sink.last_book().bids.size(), 2u);
    EXPECT_EQ(sink.last_book().asks.size(), 2u);
}

// The local book keeps exactly the topic's 50 levels, whatever is published:
// a sweep uncovers levels past the published depth, and a level pushed out of
// the window by a better one is dropped rather than left to resurface.
TEST_F(BitgetTest, BookFollowsTheTopicsWindowNotThePublishedDepth) {
    auto ladder = [](int top, int n, int step, const char* qty) {
        std::string s = "[";
        for (int i = 0; i < n; ++i)
            s += (i ? "," : "") + std::string("[\"") + std::to_string(top + i * step) + "\",\"" + qty + "\"]";
        return s + "]";
    };
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"}, 10);
    A::feed(*a, books("books50", "BTCUSDT", "snapshot", ladder(100, 50, -1, "1"), "[]", 1, 0));
    // 101 enters at the top and pushes 51 out of the venue's window.
    A::feed(*a, books("books50", "BTCUSDT", "update", R"([["101","1"]])", "[]", 2, 1));
    // Every level from 101 down to 52 is taken.
    A::feed(*a, books("books50", "BTCUSDT", "update", ladder(101, 50, -1, "0"), "[]", 3, 2));
    EXPECT_TRUE(sink.last_book().bids.empty());  // 51 was trimmed, not kept
}

namespace {
std::string bitget_ladder(int top, int n, int step, const char* qty) {
    std::string s = "[";
    for (int i = 0; i < n; ++i)
        s += (i ? "," : "") + std::string("[\"") + std::to_string(top + i * step) + "\",\"" + qty + "\"]";
    return s + "]";
}
} // namespace

// "books" is followed untrimmed: the venue holds it at 1000 levels itself.
TEST_F(BitgetTest, FullDepthTopicWithinItsWindowIsNotReported) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"}, 200);
    A::feed(*a, books("books", "BTCUSDT", "snapshot", bitget_ladder(5000, 1000, -1, "1"), "[]", 1, 0));
    // The venue's own bookkeeping: 5001 enters, 4001 is pushed out and deleted.
    A::feed(*a, books("books", "BTCUSDT", "update", R"([["5001","1"],["4001","0"]])", "[]", 2, 1));
    EXPECT_EQ(sink.last_book().bids.size(), 200u);
    EXPECT_DOUBLE_EQ(dbl(sink.last_book().bids[0].price), dbl(5001.0));
    EXPECT_FALSE(metric("axon_mds_book_window_overflow_total", {{"exchange", "bitget_usdt_futures"}}).has_value());
}

// If the venue stops deleting what its window pushes out, the book outgrows
// 1000 levels. That is reported, once in the log and on every frame in the
// counter, rather than trimmed away.
TEST_F(BitgetTest, FullDepthTopicPastItsWindowIsReportedNotTrimmed) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"}, 200);
    A::feed(*a, books("books", "BTCUSDT", "snapshot", bitget_ladder(5000, 1000, -1, "1"), "[]", 1, 0));
    A::feed(*a, books("books", "BTCUSDT", "update", R"([["5001","1"]])", "[]", 2, 1));
    A::feed(*a, books("books", "BTCUSDT", "update", R"([["5002","1"]])", "[]", 3, 2));
    EXPECT_EQ(metric("axon_mds_book_window_overflow_total", {{"exchange", "bitget_usdt_futures"}}), 2.0);
    EXPECT_EQ(log.count_containing("past the 1000 the venue keeps"), 1u);
    // Untrimmed: sweeping the top 1001 levels still leaves 4001 standing.
    A::feed(*a, books("books", "BTCUSDT", "update", bitget_ladder(5002, 1001, -1, "0"), "[]", 4, 3));
    ASSERT_EQ(sink.last_book().bids.size(), 1u);
    EXPECT_DOUBLE_EQ(dbl(sink.last_book().bids[0].price), dbl(4001.0));
}

TEST_F(BitgetTest, VenueTimestampIsCarried) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, books("books50", "BTCUSDT", "snapshot", "[]", "[]", 1, 0, 1797142493647));
    ASSERT_EQ(sink.size(), 1u);
    EXPECT_EQ(sink.last_book().timestamp, 1797142493647);
}

TEST_F(BitgetTest, DisconnectCountsOneResyncPerBookAndForgetsThem) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP", "TSLA_USDT_PERP"});
    A::feed(*a, books("books50", "BTCUSDT", "snapshot", "[]", "[]", 1, 0));
    A::feed(*a, books("books50", "TSLAUSDT", "snapshot", "[]", "[]", 1, 0));

    A::connection_state(*a, false);
    EXPECT_EQ(metric("axon_mds_orderbook_resync_total",
                     {{"exchange", "bitget_usdt_futures"}, {"reason", "disconnect"}}), 2.0);

    A::feed(*a, books("books50", "BTCUSDT", "update", R"([["1","1"]])", "[]", 2, 1));
    EXPECT_EQ(sink.size(), 2u);
}

// ===========================================================================
// Control frames
// ===========================================================================

TEST_F(BitgetTest, PongAndSubscribeAcksPublishNothing) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, "pong");
    A::feed(*a, R"({"event":"subscribe","arg":{"instType":"usdt-futures","topic":"books50","symbol":"BTCUSDT"},"connId":"x"})");
    EXPECT_EQ(sink.size(), 0u);
}

TEST_F(BitgetTest, RefusedSubscriptionIsLoggedAsAnError) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, R"({"event":"error","code":30001,"msg":"{\"topic\":\"books15\"} doesn't exist","connId":"x"})");
    EXPECT_EQ(sink.size(), 0u);
    bool logged = false;
    for (const auto& l : log.lines()) logged |= l.find("subscription refused") != std::string::npos;
    EXPECT_TRUE(logged);
}

TEST_F(BitgetTest, MalformedFrameIsDroppedAndCounted) {
    auto a = make(MarketType::UsdtFutures, {"BTC_USDT_PERP"});
    A::feed(*a, R"({"action":"snapshot","arg":{"instType":"usdt-futures","topic":"books50","symbol":"BTCUSDT"},"data":[{"a":[["oops"]]}]})");
    EXPECT_EQ(sink.size(), 0u);
    EXPECT_EQ(metric("axon_mds_parse_error_total", {{"exchange", "bitget_usdt_futures"}}), 1.0);
}

}  // namespace
}  // namespace mds_test
