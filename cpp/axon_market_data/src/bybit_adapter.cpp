#include "axon/market_data/bybit_adapter.h"
#include "axon/market_data/parse.h"

#include "axon/market_data/metrics.h"

#include <algorithm>

namespace axon::market_data {

// ---------------------------------------------------------------------------
// Market type mapping (Bybit V5 categories)
// ---------------------------------------------------------------------------

// Bybit only serves orderbook.1 / .50 / .200 / .1000, so round the requested
// depth up to the next available topic. Level 1 is reserved for the ticker.
static int bybit_topic_depth(size_t wanted) {
    if (wanted <= 50)  return 50;
    if (wanted <= 200) return 200;
    return 1000;
}

static const char* bybit_category(MarketType mt) {
    switch (mt) {
    case MarketType::UsdtFutures: return "linear";
    case MarketType::CoinFutures: return "inverse";
    default:                      return "spot";
    }
}

// ---------------------------------------------------------------------------
// Ctor / Dtor
// ---------------------------------------------------------------------------

BybitAdapter::BybitAdapter(net::io_context& ioc,
                           const ExchangeConfig& cfg,
                           EventCallback on_event,
                           axon::log::Logger logger)
    : BaseAdapter("bybit_" + std::string(bybit_category(cfg.market_type)),
                  std::move(on_event), std::move(logger))
    , ioc_(ioc)
    , cfg_(cfg)
{
    const std::string category   = bybit_category(cfg_.market_type);
    book_depth_   = bybit_topic_depth(cfg_.depth_levels);
    depth_levels_ = std::min<size_t>(cfg_.depth_levels, book_depth_);

    auto add_symbols = [&](const std::vector<std::string>& syms, DataType dt,
                           const std::string& prefix) {
        for (auto& unified : syms) {
            auto exch = to_exchange_symbol(unified);
            sym_to_unified_[exch] = unified;
            declare_subscription(dt, exch);
            topics_.push_back(prefix + exch);
        }
    };
    add_symbols(cfg_.subscriptions.depth, DataType::Depth,
                "orderbook." + std::to_string(book_depth_) + ".");
    // Bybit's spot `tickers` topic carries no bid/ask, so the level-1 book is
    // the BBO source for every category.
    add_symbols(cfg_.subscriptions.ticker, DataType::Ticker, "orderbook.1.");
    add_symbols(cfg_.subscriptions.kline,  DataType::Kline,  "kline.1.");

    WebSocketClient::Config ws_cfg;
    ws_cfg.host          = "stream.bybit.com";
    ws_cfg.port          = "443";
    ws_cfg.path          = "/v5/public/" + category;
    ws_cfg.tag           = exchange_name_;
    ws_cfg.ping_interval = std::chrono::seconds(20); // Bybit requires 20s pings
    ws_cfg.ping_text     = R"({"op":"ping"})";

    ws_client_ = std::make_shared<WebSocketClient>(
        ioc_, std::move(ws_cfg),
        [this](simdjson::padded_string_view msg, std::int64_t recv_ns) {
            frame_recv_ns_ = recv_ns;
            on_ws_message(msg);
        },
        [this](bool connected)       { on_ws_state_change(connected); },
        logger_);
}

BybitAdapter::~BybitAdapter() { stop(); }

// ---------------------------------------------------------------------------
// Symbol helpers
// ---------------------------------------------------------------------------

// ETH_USDT_SPOT / ETH_USDT_PERP -> ETHUSDT
std::string BybitAdapter::to_exchange_symbol(const std::string& unified) const {
    std::string s = unified;
    if (s.ends_with("_SPOT") || s.ends_with("_PERP"))
        s.resize(s.size() - 5);
    std::erase(s, '_');
    return s;
}

// ---------------------------------------------------------------------------
// Start / Stop
// ---------------------------------------------------------------------------

void BybitAdapter::start() {
    if (running_) return;
    running_ = true;
    AXON_LOG_INFO(logger_, "[%s] starting (%zu topics, depth_levels=%zu via orderbook.%d)",
                  exchange_name_.c_str(), topics_.size(), depth_levels_, book_depth_);
    ws_client_->start();
}

void BybitAdapter::stop() {
    running_ = false;
    if (ws_client_) ws_client_->stop();
}

// ---------------------------------------------------------------------------
// WebSocket callbacks
// ---------------------------------------------------------------------------

void BybitAdapter::on_ws_message(simdjson::padded_string_view raw) {
    handle_message(raw);
}

void BybitAdapter::on_ws_state_change(bool connected) {
    if (connected) {
        net::co_spawn(ioc_, subscribe_topics(), net::detached);
    } else {
        AXON_LOG_WARN(logger_, "[%s] disconnected, dropping local books", exchange_name_.c_str());
        for (size_t i = 0; i < books_.size(); ++i)
            get_metrics().inc_resync(exchange_name_, ResyncReason::Disconnect);
        books_.clear();
        tickers_.clear();
    }
}

// ---------------------------------------------------------------------------
// Subscribe (batched — Bybit caps the args array per message)
// ---------------------------------------------------------------------------

net::awaitable<void> BybitAdapter::subscribe_topics() {
    if (topics_.empty() || !ws_client_->is_connected()) co_return;

    for (size_t start = 0; start < topics_.size(); start += SUBSCRIBE_BATCH) {
        size_t end = std::min(start + SUBSCRIBE_BATCH, topics_.size());

        std::string msg = R"({"op":"subscribe","args":[)";
        for (size_t i = start; i < end; ++i) {
            if (i > start) msg += ',';
            msg += '"';
            msg += topics_[i];
            msg += '"';
        }
        msg += "]}";

        co_await ws_client_->send(std::move(msg));
    }

    AXON_LOG_INFO(logger_, "[%s] subscribed to %zu topics", exchange_name_.c_str(), topics_.size());
}

// ---------------------------------------------------------------------------
// Message dispatch
// ---------------------------------------------------------------------------

void BybitAdapter::handle_message(simdjson::padded_string_view raw) {
    handle_frame([&] {
        // In place: the WS client leaves the padding behind the frame.
        auto doc = json_parser_.iterate(raw).value();

        auto topic_field = doc["topic"];
        if (!has_field(topic_field)) {
            // Control response: subscribe ack / pong
            auto success = doc["success"];
            if (has_field(success) && !success.get_bool().value()) {
                auto msg = doc["ret_msg"];
                const std::string_view err =
                    has_field(msg) ? msg.get_string().value() : std::string_view("unknown");
                AXON_LOG_ERROR(logger_, "[%s] subscription failed: %.*s", exchange_name_.c_str(),
                               static_cast<int>(err.size()), err.data());
            }
            return;
        }

        // Topic layout: orderbook.{depth}.{symbol} or kline.{interval}.{symbol}
        std::string topic(topic_field.get_string().value());
        auto first = topic.find('.');
        if (first == std::string::npos) return;
        auto second = topic.find('.', first + 1);
        if (second == std::string::npos) return;

        std::string kind   = topic.substr(0, first);
        std::string middle = topic.substr(first + 1, second - first - 1);
        std::string symbol = topic.substr(second + 1);

        if (kind == "orderbook")
            handle_orderbook(doc, symbol, middle == "1");
        else if (kind == "kline")
            handle_kline(doc, symbol);
    });
}

// ---------------------------------------------------------------------------
// Orderbook — depth (BOOK_DEPTH levels) and BBO (level 1, emitted as a ticker)
// ---------------------------------------------------------------------------

void BybitAdapter::handle_orderbook(simdjson::ondemand::document& doc,
                                    const std::string& symbol, bool is_bbo) {
    auto type_field = doc["type"];
    if (!has_field(type_field)) return;
    std::string type(type_field.get_string().value());
    const bool is_snapshot = (type == "snapshot");

    int64_t event_time = 0;
    auto ts_field = doc["ts"];
    if (has_field(ts_field)) event_time = ts_field.get_int64().value();

    auto data = doc["data"].get_object();
    if (!has_field(data)) return;
    auto obj = data.value();

    std::vector<std::pair<Price, Qty>> bid_updates, ask_updates;
    for (auto level : obj["b"].get_array().value()) {
        auto arr = level.get_array().value();
        auto it  = arr.begin();
        Price price = parse_price((*it).get_string().value());
        ++it;
        Qty qty   = parse_price((*it).get_string().value());
        bid_updates.emplace_back(price, qty);
    }
    for (auto level : obj["a"].get_array().value()) {
        auto arr = level.get_array().value();
        auto it  = arr.begin();
        Price price = parse_price((*it).get_string().value());
        ++it;
        Qty qty   = parse_price((*it).get_string().value());
        ask_updates.emplace_back(price, qty);
    }

    int64_t update_id = 0;
    auto u_field = obj["u"];
    if (has_field(u_field)) update_id = u_field.get_int64().value();

    // The level-1 stream feeds TickerData: a delta omits the side that did not
    // change, so the last known best price/qty is carried forward.
    if (is_bbo) {
        auto& tick = tickers_[symbol];
        if (is_snapshot) tick = TickerData{};
        tick.symbol   = to_unified_symbol(symbol);
        tick.exchange = exchange_name_;
        if (!bid_updates.empty()) {
            tick.best_bid_price = bid_updates.front().first;
            tick.best_bid_qty   = bid_updates.front().second;
        }
        if (!ask_updates.empty()) {
            tick.best_ask_price = ask_updates.front().first;
            tick.best_ask_qty   = ask_updates.front().second;
        }
        tick.timestamp       = event_time;
        tick.local_timestamp = now_ms();

        emit(DataType::Ticker, symbol, "update", tick);
        return;
    }

    if (is_snapshot) {
        Orderbook ob;
        ob.symbol   = to_unified_symbol(symbol);
        ob.exchange = exchange_name_;
        for (auto& [px, qty] : bid_updates) ob.apply_bid(px, qty);
        for (auto& [px, qty] : ask_updates) ob.apply_ask(px, qty);
        ob.sequence        = update_id;
        ob.timestamp       = event_time;
        ob.local_timestamp = now_ms();
        books_[symbol] = std::move(ob);
    } else {
        // u == 1 means Bybit restarted the stream; a fresh snapshot follows.
        if (update_id == 1) {
            get_metrics().inc_resync(exchange_name_, ResyncReason::StreamRestart);
            AXON_LOG_WARN(logger_, "[%s] %s stream restarted, waiting for snapshot",
                          exchange_name_.c_str(), symbol.c_str());
            books_.erase(symbol);
            return;
        }
        auto it = books_.find(symbol);
        if (it == books_.end()) return; // delta before the first snapshot
        auto& ob = it->second;
        for (auto& [px, qty] : bid_updates) ob.apply_bid(px, qty);
        for (auto& [px, qty] : ask_updates) ob.apply_ask(px, qty);
        ob.sequence        = update_id;
        ob.timestamp       = event_time;
        ob.local_timestamp = now_ms();
    }

    // The venue keeps exactly book_depth_ levels; keep the same window.
    books_[symbol].trim(static_cast<size_t>(book_depth_));
    emit(DataType::Depth, symbol, is_snapshot ? "snapshot" : "update",
         books_[symbol].snapshot(depth_levels_));
}

// ---------------------------------------------------------------------------
// Kline
// ---------------------------------------------------------------------------

void BybitAdapter::handle_kline(simdjson::ondemand::document& doc,
                                const std::string& symbol) {
    auto data = doc["data"].get_array();
    if (!has_field(data)) return;

    for (auto entry : data.value()) {
        auto obj = entry.get_object().value();

        KlineData kline;
        kline.symbol     = to_unified_symbol(symbol);
        kline.exchange   = exchange_name_;
        kline.interval   = "1m";
        kline.open_time  = obj["start"].get_int64().value();
        kline.close_time = obj["end"].get_int64().value();
        kline.open       = parse_price(obj["open"].get_string().value());
        kline.high       = parse_price(obj["high"].get_string().value());
        kline.low        = parse_price(obj["low"].get_string().value());
        kline.close      = parse_price(obj["close"].get_string().value());
        kline.volume     = parse_double(obj["volume"].get_string().value());
        kline.quote_volume = parse_double(obj["turnover"].get_string().value());
        kline.num_trades   = 0; // not provided by Bybit
        kline.is_closed    = obj["confirm"].get_bool().value();
        kline.timestamp    = obj["timestamp"].get_int64().value();
        kline.local_timestamp = now_ms();

        emit(DataType::Kline, symbol, "update", std::move(kline));
    }
}

} // namespace axon::market_data
