#include "axon/market_data/bitget_adapter.h"
#include "axon/market_data/parse.h"

#include "axon/market_data/metrics.h"

#include <algorithm>

namespace axon::market_data {

// ---------------------------------------------------------------------------
// Market type and depth mapping
// ---------------------------------------------------------------------------

static const char* bitget_inst_type(MarketType mt) {
    switch (mt) {
    case MarketType::UsdtFutures: return "usdt-futures";
    case MarketType::CoinFutures: return "coin-futures";
    default:                      return "spot";
    }
}

// The exchange name carries the product, as Binance's and Bybit's do, so a
// topic reads bitget_usdt_futures.depth.BTC_USDT_PERP.
static const char* bitget_name_suffix(MarketType mt) {
    switch (mt) {
    case MarketType::UsdtFutures: return "usdt_futures";
    case MarketType::CoinFutures: return "coin_futures";
    default:                      return "spot";
    }
}

// Every depth topic keeps a fixed window at the venue, which pushes whatever
// enters it. A request rounds up to the cheapest topic deep enough:
//   books5   5 levels, a full snapshot every push (10ms)
//   books50  50 levels, snapshot then increments (20ms)
//   books    1000 levels, snapshot then increments (50ms)
// "books" is documented as full depth with a per-pair maxDepth, but the live
// feed carries no maxDepth and holds every pair seen at exactly 1000 levels a
// side, deleting what its window pushes out (verified 2026-12 on BTC and SOL
// perps and BTC spot). So it is followed untrimmed, and a book that grows past
// 1000 is reported rather than cut: see keep_window().
static const char* bitget_book_topic(size_t wanted) {
    if (wanted <= 5)  return "books5";
    if (wanted <= 50) return "books50";
    return "books";
}

static size_t bitget_topic_levels(const std::string& topic) {
    if (topic == "books5")  return 5;
    if (topic == "books50") return 50;
    return 1000;
}

// ---------------------------------------------------------------------------
// Ctor / Dtor
// ---------------------------------------------------------------------------

BitgetAdapter::BitgetAdapter(net::io_context& ioc,
                             const ExchangeConfig& cfg,
                             EventCallback on_event,
                             axon::log::Logger logger)
    : BaseAdapter("bitget_" + std::string(bitget_name_suffix(cfg.market_type)),
                  std::move(on_event), std::move(logger))
    , ioc_(ioc)
    , cfg_(cfg)
    , inst_type_(bitget_inst_type(cfg.market_type))
    , book_topic_(bitget_book_topic(cfg.depth_levels))
{
    depth_levels_ = std::min(cfg_.depth_levels, bitget_topic_levels(book_topic_));

    for (const auto& unified : cfg_.subscriptions.depth) {
        auto exch = to_exchange_symbol(unified);
        sym_to_unified_[exch] = unified;
        declare_subscription(DataType::Depth, exch);
        book_symbols_.push_back(exch);
    }
    // Depth is what this adapter serves. Saying so beats subscribing a topic
    // that would only ever be reported silent.
    if (!cfg_.subscriptions.ticker.empty() || !cfg_.subscriptions.kline.empty())
        AXON_LOG_WARN(logger_, "[%s] only depth is supported; ticker/kline subscriptions ignored",
                      exchange_name_.c_str());

    WebSocketClient::Config ws_cfg;
    ws_cfg.host          = "ws.bitget.com";
    ws_cfg.port          = "443";
    ws_cfg.path          = "/v3/ws/public";
    ws_cfg.tag           = exchange_name_;
    // Bitget drops a connection that has sent nothing for 2 minutes and asks
    // for a text "ping" every 30 seconds.
    ws_cfg.ping_interval = std::chrono::seconds(25);
    ws_cfg.ping_text     = "ping";

    ws_client_ = std::make_shared<WebSocketClient>(
        ioc_, std::move(ws_cfg),
        [this](simdjson::padded_string_view msg, std::int64_t recv_ns) {
            frame_recv_ns_ = recv_ns;
            on_ws_message(msg);
        },
        [this](bool connected)       { on_ws_state_change(connected); },
        logger_);
}

BitgetAdapter::~BitgetAdapter() { stop(); }

// ---------------------------------------------------------------------------
// Symbol helpers
// ---------------------------------------------------------------------------

// BTC_USDT_PERP / TSLA_USDT_PERP / ETH_USDT_SPOT -> BTCUSDT / TSLAUSDT / ETHUSDT
std::string BitgetAdapter::to_exchange_symbol(const std::string& unified) const {
    std::string s = unified;
    if (s.ends_with("_SPOT") || s.ends_with("_PERP"))
        s.resize(s.size() - 5);
    std::erase(s, '_');
    return s;
}

std::string BitgetAdapter::topic_arg(const std::string& symbol) const {
    return R"({"instType":")" + inst_type_ + R"(","topic":")" + book_topic_ +
           R"(","symbol":")" + symbol + R"("})";
}

// ---------------------------------------------------------------------------
// Start / Stop
// ---------------------------------------------------------------------------

void BitgetAdapter::start() {
    if (running_) return;
    running_ = true;
    AXON_LOG_INFO(logger_, "[%s] starting (%zu depth topics, depth_levels=%zu via %s)",
                  exchange_name_.c_str(), book_symbols_.size(), depth_levels_, book_topic_.c_str());
    ws_client_->start();
}

void BitgetAdapter::stop() {
    running_ = false;
    if (ws_client_) ws_client_->stop();
}

// ---------------------------------------------------------------------------
// WebSocket callbacks
// ---------------------------------------------------------------------------

void BitgetAdapter::on_ws_message(simdjson::padded_string_view raw) {
    handle_message(raw);
}

void BitgetAdapter::on_ws_state_change(bool connected) {
    if (connected) {
        net::co_spawn(ioc_, subscribe_all(), net::detached);
    } else {
        AXON_LOG_WARN(logger_, "[%s] disconnected, dropping local books", exchange_name_.c_str());
        for (size_t i = 0; i < books_.size(); ++i)
            get_metrics().inc_resync(exchange_name_, ResyncReason::Disconnect);
        books_.clear();
    }
}

// ---------------------------------------------------------------------------
// Subscribe
// ---------------------------------------------------------------------------

net::awaitable<void> BitgetAdapter::subscribe_all() {
    if (book_symbols_.empty() || !ws_client_->is_connected()) co_return;

    for (size_t start = 0; start < book_symbols_.size(); start += SUBSCRIBE_BATCH) {
        const size_t end = std::min(start + SUBSCRIBE_BATCH, book_symbols_.size());
        std::string msg = R"({"op":"subscribe","args":[)";
        for (size_t i = start; i < end; ++i) {
            if (i > start) msg += ',';
            msg += topic_arg(book_symbols_[i]);
        }
        msg += "]}";
        co_await ws_client_->send(std::move(msg));
    }
    AXON_LOG_INFO(logger_, "[%s] subscribed to %zu %s topics", exchange_name_.c_str(),
                  book_symbols_.size(), book_topic_.c_str());
}

// Re-subscribing is how a fresh snapshot is obtained: the venue sends one as
// the first push of every subscription.
net::awaitable<void> BitgetAdapter::resubscribe_book(std::string symbol) {
    if (!ws_client_ || !ws_client_->is_connected()) co_return;
    const std::string args = "[" + topic_arg(symbol) + "]";
    co_await ws_client_->send(R"({"op":"unsubscribe","args":)" + args + "}");
    co_await ws_client_->send(R"({"op":"subscribe","args":)" + args + "}");
    AXON_LOG_INFO(logger_, "[%s] re-subscribed %s for %s", exchange_name_.c_str(), book_topic_.c_str(),
                  symbol.c_str());
}

// ---------------------------------------------------------------------------
// Message dispatch
// ---------------------------------------------------------------------------

void BitgetAdapter::handle_message(simdjson::padded_string_view raw) {
    if (raw == "pong") return;

    handle_frame([&] {
        // In place: the WS client leaves the padding behind the frame.
        auto doc = json_parser_.iterate(raw).value();

        // Field order in Bitget pushes: action, arg, data, ts. Control frames
        // carry "event" first instead.
        auto action_field = doc["action"];
        if (!has_field(action_field)) {
            doc.rewind();
            auto event_field = doc["event"];
            if (has_field(event_field) && event_field.get_string().value() == "error") {
                auto msg = doc["msg"];
                const std::string err = has_field(msg) ? std::string(msg.get_string().value())
                                                       : std::string("unknown");
                AXON_LOG_ERROR(logger_, "[%s] subscription refused: %s", exchange_name_.c_str(),
                               err.c_str());
            }
            return;
        }
        const bool is_snapshot = action_field.get_string().value() == "snapshot";

        auto arg = doc["arg"].get_object().value();
        std::string topic(arg["topic"].get_string().value());
        std::string symbol(arg["symbol"].get_string().value());
        if (!topic.starts_with("books")) return;

        handle_books(doc, symbol, is_snapshot);
    });
}

// ---------------------------------------------------------------------------
// Depth
// ---------------------------------------------------------------------------

void BitgetAdapter::keep_window(Orderbook& book, const std::string& symbol) {
    const size_t window = bitget_topic_levels(book_topic_);
    if (book_topic_ != "books") {
        book.trim(window);
        return;
    }
    if (book.bids.size() <= window && book.asks.size() <= window) return;
    get_metrics().inc_book_window_overflow(exchange_name_);
    if (window_overflow_warned_.insert(symbol).second)
        AXON_LOG_WARN(logger_, "[%s] %s book grew to %zu/%zu levels, past the %zu the venue keeps; "
                      "it may no longer delete levels its window pushes out",
                      exchange_name_.c_str(), symbol.c_str(), book.bids.size(), book.asks.size(),
                      window);
}

void BitgetAdapter::handle_books(simdjson::ondemand::document& doc,
                                 const std::string& symbol, bool is_snapshot) {
    auto data = doc["data"].get_array();
    if (!has_field(data)) return;

    for (auto entry : data.value()) {
        auto obj = entry.get_object().value();

        // An increment before the first snapshot has nothing to apply to.
        if (!is_snapshot && !books_.contains(symbol)) return;

        Orderbook  fresh;
        Orderbook& book = is_snapshot ? fresh : books_[symbol];

        // Field order: a, b, seq, pseq, ts.
        auto apply = [&](simdjson::ondemand::array levels, bool is_bid) {
            for (auto level : levels) {
                auto arr = level.get_array().value();
                auto it  = arr.begin();
                const Price price = parse_price((*it).get_string().value());
                ++it;
                const Qty qty   = parse_price((*it).get_string().value());
                if (is_bid) book.apply_bid(price, qty);
                else        book.apply_ask(price, qty);
            }
        };
        apply(obj["a"].get_array().value(), false);
        apply(obj["b"].get_array().value(), true);

        int64_t seq  = 0;
        int64_t pseq = 0;
        auto seq_field = obj["seq"];
        if (has_field(seq_field)) seq = seq_field.get_int64().value();
        auto pseq_field = obj["pseq"];
        if (has_field(pseq_field)) pseq = pseq_field.get_int64().value();
        int64_t ts = 0;
        auto ts_field = obj["ts"];
        if (has_field(ts_field)) ts = parse_int64(ts_field.get_string().value());

        if (is_snapshot) {
            fresh.symbol          = to_unified_symbol(symbol);
            fresh.exchange        = exchange_name_;
            fresh.sequence        = seq;
            fresh.timestamp       = ts;
            fresh.local_timestamp = now_ms();
            books_[symbol] = std::move(fresh);
            keep_window(books_[symbol], symbol);
            emit(DataType::Depth, symbol, "snapshot", books_[symbol].snapshot(depth_levels_));
            continue;
        }

        // The chain: this increment must follow the last one applied. The
        // levels were applied above, so a broken chain throws the book away.
        if (pseq != book.sequence) {
            AXON_LOG_WARN(logger_, "[%s] %s sequence gap: pseq=%lld expected=%lld",
                          exchange_name_.c_str(), symbol.c_str(), static_cast<long long>(pseq),
                          static_cast<long long>(book.sequence));
            get_metrics().inc_resync(exchange_name_, ResyncReason::SequenceGap);
            books_.erase(symbol);
            net::co_spawn(ioc_, resubscribe_book(symbol), net::detached);
            return;
        }

        book.sequence        = seq;
        book.timestamp       = ts;
        book.local_timestamp = now_ms();
        keep_window(book, symbol);
        emit(DataType::Depth, symbol, "update", book.snapshot(depth_levels_));
    }
}

} // namespace axon::market_data
