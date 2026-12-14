#include "axon/market_data/binance_adapter.h"
#include "axon/market_data/parse.h"

#include <algorithm>

#include "axon/market_data/metrics.h"

namespace axon::market_data {

// ---------------------------------------------------------------------------
// Endpoint tables
// ---------------------------------------------------------------------------

struct Endpoints {
    const char* ws_host;
    const char* ws_port;
    const char* rest_host;
    const char* depth_path;
};

// The REST snapshot only seeds the book; the diff stream then reports just the
// levels that change, so a level deeper than the snapshot stays invisible until
// it moves. Seeding at exactly `depth_levels` therefore lets the published book
// erode below it, and the snapshot is a one-off per sync — so ask for double
// the headroom, capped at what the venue allows.
//
// Spot accepts any limit up to 5000; the futures endpoints reject anything
// outside their fixed ladder (limit=400 -> "-4021 400 is not valid depth limit").
static int rest_depth_limit_for(MarketType mt, size_t wanted) {
    const size_t with_headroom = wanted * 2;

    if (mt == MarketType::Spot)
        return static_cast<int>(std::clamp<size_t>(with_headroom, 5, 5000));

    for (int allowed : {5, 10, 20, 50, 100, 500, 1000})
        if (with_headroom <= static_cast<size_t>(allowed)) return allowed;
    return 1000;
}

static const Endpoints& endpoints_for(MarketType mt) {
    static const Endpoints spot         {"stream.binance.com", "9443", "api.binance.com",  "/api/v3/depth"};
    static const Endpoints usdt_futures {"fstream.binance.com","443",  "fapi.binance.com", "/fapi/v1/depth"};
    static const Endpoints coin_futures {"dstream.binance.com","443",  "dapi.binance.com", "/dapi/v1/depth"};
    switch (mt) {
    case MarketType::UsdtFutures: return usdt_futures;
    case MarketType::CoinFutures: return coin_futures;
    default:                      return spot;
    }
}

// ---------------------------------------------------------------------------
// Ctor / Dtor
// ---------------------------------------------------------------------------

BinanceAdapter::BinanceAdapter(net::io_context& ioc,
                               const ExchangeConfig& cfg,
                               EventCallback on_event,
                               axon::log::Logger logger)
    : BaseAdapter("binance_" + std::string(to_string(cfg.market_type)),
                  std::move(on_event), std::move(logger))
    , ioc_(ioc)
    , cfg_(cfg)
{
    fetch_snapshot_ = [](std::string host,
                         std::string target) -> net::awaitable<HttpResponse> {
        co_return co_await axon::market_data::http_get(host, target);
    };

    depth_levels_     = cfg_.depth_levels;
    rest_depth_limit_ = rest_depth_limit_for(cfg_.market_type, cfg_.depth_levels);

    auto& ep    = endpoints_for(cfg_.market_type);
    rest_host_  = ep.rest_host;
    depth_path_ = ep.depth_path;

    // Build stream list and symbol mappings
    auto add_symbols = [&](const std::vector<std::string>& syms, DataType dt) {
        for (auto& unified : syms) {
            auto exch = to_exchange_symbol(unified);
            sym_to_unified_[exch]    = unified;
            sym_to_exchange_[unified] = exch;
            declare_subscription(dt, exch);
            all_streams_.push_back(stream_name(exch, dt));
            if (dt == DataType::Depth)
                depth_exchange_symbols_.insert(exch);
        }
    };
    add_symbols(cfg_.subscriptions.depth,  DataType::Depth);
    add_symbols(cfg_.subscriptions.ticker, DataType::Ticker);
    add_symbols(cfg_.subscriptions.kline,  DataType::Kline);

    // Create WebSocket client
    WebSocketClient::Config ws_cfg;
    ws_cfg.host = ep.ws_host;
    ws_cfg.port = ep.ws_port;
    ws_cfg.path = "/ws";
    ws_cfg.tag  = exchange_name_;
    ws_cfg.ping_interval = std::chrono::seconds(20);

    ws_client_ = std::make_shared<WebSocketClient>(
        ioc_, std::move(ws_cfg),
        [this](simdjson::padded_string_view msg, std::int64_t recv_ns) {
            frame_recv_ns_ = recv_ns;
            on_ws_message(msg);
        },
        [this](bool connected)       { on_ws_state_change(connected); },
        logger_);
}

BinanceAdapter::~BinanceAdapter() { stop(); }

// ---------------------------------------------------------------------------
// Symbol helpers
// ---------------------------------------------------------------------------

std::string BinanceAdapter::to_exchange_symbol(const std::string& unified) const {
    std::string s = unified;
    for (auto suffix : {"_SPOT", "_PERP"}) {
        if (s.size() > 5 && s.ends_with(suffix)) {
            s.resize(s.size() - std::strlen(suffix));
            break;
        }
    }
    std::erase(s, '_');
    return s;
}

std::string BinanceAdapter::stream_name(const std::string& exch, DataType dt) const {
    std::string lower;
    lower.reserve(exch.size());
    for (char c : exch) lower += static_cast<char>(std::tolower(c));

    switch (dt) {
    case DataType::Depth:  return lower + "@depth@" + cfg_.update_speed;
    case DataType::Ticker: return lower + "@bookTicker";
    case DataType::Kline:  return lower + "@kline_1m";
    }
    return lower;
}

// ---------------------------------------------------------------------------
// Start / Stop
// ---------------------------------------------------------------------------

void BinanceAdapter::start() {
    if (running_) return;
    running_ = true;
    AXON_LOG_INFO(logger_, "[%s] starting (%zu streams, depth_levels=%zu via REST limit=%d)",
                  exchange_name_.c_str(), all_streams_.size(), depth_levels_, rest_depth_limit_);
    ws_client_->start();
}

void BinanceAdapter::stop() {
    running_ = false;
    if (ws_client_) ws_client_->stop();
}

// ---------------------------------------------------------------------------
// WebSocket callbacks
// ---------------------------------------------------------------------------

void BinanceAdapter::on_ws_message(simdjson::padded_string_view raw) {
    handle_message(raw);
}

void BinanceAdapter::on_ws_state_change(bool connected) {
    if (connected) {
        // (Re)subscribe after connect
        net::co_spawn(ioc_, subscribe_streams(), net::detached);
    } else {
        AXON_LOG_WARN(logger_, "[%s] disconnected, clearing sync state", exchange_name_.c_str());
        // Every depth book is resynced from scratch on the next subscribe, so
        // count one rebuild per symbol -- the same unit the gap counters use,
        // which keeps the reason breakdown comparable.
        for (size_t i = 0; i < depth_exchange_symbols_.size(); ++i)
            get_metrics().inc_resync(exchange_name_, ResyncReason::Disconnect);
        syncing_.clear();
        awaiting_first_.clear();
        event_buffers_.clear();
    }
}

// ---------------------------------------------------------------------------
// Subscribe to streams (called after each connect/reconnect)
// ---------------------------------------------------------------------------

net::awaitable<void> BinanceAdapter::subscribe_streams() {
    if (all_streams_.empty() || !ws_client_->is_connected()) co_return;

    ++request_id_;
    std::string msg = R"({"method":"SUBSCRIBE","params":[)";
    for (size_t i = 0; i < all_streams_.size(); ++i) {
        if (i > 0) msg += ',';
        msg += '"';
        msg += all_streams_[i];
        msg += '"';
    }
    msg += R"(],"id":)";
    msg += std::to_string(request_id_);
    msg += '}';

    co_await ws_client_->send(std::move(msg));
    AXON_LOG_INFO(logger_, "[%s] subscribed to %zu streams", exchange_name_.c_str(), all_streams_.size());

    // Sync orderbooks
    for (auto& sym : depth_exchange_symbols_)
        schedule_sync(sym);
}

// ---------------------------------------------------------------------------
// Message dispatch
// ---------------------------------------------------------------------------

void BinanceAdapter::handle_message(simdjson::padded_string_view raw) {
    handle_frame([&] {
        // In place: the WS client leaves the padding behind the frame.
        auto doc = json_parser_.iterate(raw).value();

        // Skip subscription confirmations
        if (has_field(doc["result"])) return;

        // Check event type field
        auto e_field = doc["e"];
        if (has_field(e_field)) {
            auto etype = e_field.get_string().value();
            if (etype == "depthUpdate") {
                handle_depth_update(doc, raw);
                return;
            }
            if (etype == "kline") {
                handle_kline(doc);
                return;
            }
        }

        // bookTicker has no "e" field
        const bool has_u = has_field(doc["u"]);
        const bool has_b = has_field(doc["b"]);
        if (has_u && has_b) handle_book_ticker(doc);
    });
}

// ---------------------------------------------------------------------------
// Depth update
// ---------------------------------------------------------------------------

void BinanceAdapter::handle_depth_update(simdjson::ondemand::document& doc,
                                         std::string_view raw) {
    auto symbol_sv = doc["s"].get_string().value();
    std::string symbol(symbol_sv);

    int64_t first_update_id = doc["U"].get_int64().value();
    int64_t final_update_id = doc["u"].get_int64().value();
    int64_t event_time      = doc["E"].get_int64().value();

    // If syncing, buffer raw JSON for replay
    if (syncing_.contains(symbol)) {
        event_buffers_[symbol].emplace_back(raw);
        return;
    }

    // Sequence validation
    auto last_it = last_update_ids_.find(symbol);
    if (last_it != last_update_ids_.end()) {
        int64_t last_id = last_it->second;

        if (awaiting_first_.contains(symbol)) {
            // A REST snapshot id is not part of the diff chain, so neither "pu"
            // nor "U" can chain onto it. The first event after a snapshot has to
            // straddle it instead: U <= target <= u.
            int64_t target = join_target(last_id);
            if (final_update_id < target) return; // wholly older than the snapshot
            if (first_update_id > target) {
                AXON_LOG_WARN(logger_, "[%s] %s snapshot too old: U=%lld > target=%lld",
                              exchange_name_.c_str(), symbol.c_str(), static_cast<long long>(first_update_id),
                              static_cast<long long>(target));
                get_metrics().inc_resync(exchange_name_, ResyncReason::SnapshotTooOld);
                schedule_sync(symbol);
                return;
            }
            awaiting_first_.erase(symbol);
        } else {
            auto pu_field = doc["pu"];
            if (has_field(pu_field)) {
                int64_t prev_id = pu_field.get_int64().value();
                if (prev_id != last_id) {
                    AXON_LOG_WARN(logger_, "[%s] %s sequence gap: pu=%lld expected=%lld",
                                  exchange_name_.c_str(), symbol.c_str(), static_cast<long long>(prev_id),
                                  static_cast<long long>(last_id));
                    get_metrics().inc_resync(exchange_name_, ResyncReason::SequenceGap);
                    schedule_sync(symbol);
                    return;
                }
            } else {
                if (first_update_id > last_id + 1) {
                    AXON_LOG_WARN(logger_, "[%s] %s sequence gap: U=%lld expected<=%lld",
                                  exchange_name_.c_str(), symbol.c_str(), static_cast<long long>(first_update_id),
                                  static_cast<long long>(last_id + 1));
                    get_metrics().inc_resync(exchange_name_, ResyncReason::SequenceGap);
                    schedule_sync(symbol);
                    return;
                }
            }
        }
    }

    // Parse bids / asks
    auto& ob = orderbooks_[symbol];
    if (ob.symbol.empty()) {
        ob.symbol   = to_unified_symbol(symbol);
        ob.exchange = exchange_name_;
    }

    for (auto arr : doc["b"].get_array()) {
        auto a  = arr.get_array().value();
        auto it = a.begin();
        double price = parse_double((*it).get_string().value());
        ++it;
        double qty   = parse_double((*it).get_string().value());
        ob.apply_bid(price, qty);
    }
    for (auto arr : doc["a"].get_array()) {
        auto a  = arr.get_array().value();
        auto it = a.begin();
        double price = parse_double((*it).get_string().value());
        ++it;
        double qty   = parse_double((*it).get_string().value());
        ob.apply_ask(price, qty);
    }

    ob.sequence        = final_update_id;
    ob.timestamp       = event_time;
    ob.local_timestamp = now_ms();

    last_update_ids_[symbol] = final_update_id;

    ob.trim(book_window(depth_levels_));
    emit(DataType::Depth, symbol, "update", ob.snapshot(depth_levels_));

    // Publish first: the top of the book is still right, only its tail is
    // missing. The re-seed then pauses this symbol for one REST round trip.
    if (needs_refill(symbol, ob)) {
        AXON_LOG_WARN(logger_, "[%s] %s book fell to %zu/%zu levels (wanted %zu); re-seeding from REST",
                      exchange_name_.c_str(), symbol.c_str(), ob.bids.size(), ob.asks.size(),
                      depth_levels_);
        get_metrics().inc_resync(exchange_name_, ResyncReason::DepthExhausted);
        schedule_sync(symbol);
    }
}

// ---------------------------------------------------------------------------
// BookTicker
// ---------------------------------------------------------------------------

void BinanceAdapter::handle_book_ticker(simdjson::ondemand::document& doc) {
    auto symbol_sv = doc["s"].get_string().value();
    std::string symbol(symbol_sv);

    TickerData tick;
    tick.symbol          = to_unified_symbol(symbol);
    tick.exchange        = exchange_name_;
    tick.best_bid_price  = parse_double(doc["b"].get_string().value());
    tick.best_bid_qty    = parse_double(doc["B"].get_string().value());
    tick.best_ask_price  = parse_double(doc["a"].get_string().value());
    tick.best_ask_qty    = parse_double(doc["A"].get_string().value());
    tick.timestamp       = now_ms();
    tick.local_timestamp = tick.timestamp;

    emit(DataType::Ticker, symbol, "update", std::move(tick));
}

// ---------------------------------------------------------------------------
// Kline
// ---------------------------------------------------------------------------

void BinanceAdapter::handle_kline(simdjson::ondemand::document& doc) {
    auto symbol_sv = doc["s"].get_string().value();
    std::string symbol(symbol_sv);
    int64_t event_time = doc["E"].get_int64().value();

    auto k = doc["k"].get_object().value();

    KlineData kline;
    kline.symbol          = to_unified_symbol(symbol);
    kline.exchange        = exchange_name_;
    kline.interval        = std::string(k["i"].get_string().value());
    kline.open_time       = k["t"].get_int64().value();
    kline.close_time      = k["T"].get_int64().value();
    kline.open            = parse_double(k["o"].get_string().value());
    kline.close           = parse_double(k["c"].get_string().value());
    kline.high            = parse_double(k["h"].get_string().value());
    kline.low             = parse_double(k["l"].get_string().value());
    kline.volume          = parse_double(k["v"].get_string().value());
    kline.quote_volume    = parse_double(k["q"].get_string().value());
    kline.num_trades      = k["n"].get_int64().value();
    kline.is_closed       = k["x"].get_bool().value();
    kline.timestamp       = event_time;
    kline.local_timestamp = now_ms();

    emit(DataType::Kline, symbol, "update", std::move(kline));
}

// ---------------------------------------------------------------------------
// Sync orderbook via REST snapshot + buffered events
// ---------------------------------------------------------------------------

void BinanceAdapter::schedule_sync(std::string exchange_symbol) {
    syncing_.insert(exchange_symbol);
    awaiting_first_.erase(exchange_symbol);
    event_buffers_[exchange_symbol] = {};
    net::co_spawn(ioc_, sync_orderbook(std::move(exchange_symbol)), net::detached);
}

bool BinanceAdapter::needs_refill(const std::string& exchange_symbol, const Orderbook& ob) {
    const bool full = ob.bids.size() >= depth_levels_ && ob.asks.size() >= depth_levels_;
    if (full) {
        full_books_.insert(exchange_symbol);
        return false;
    }
    // A thin market that never filled the depth is not a sweep.
    if (!full_books_.contains(exchange_symbol)) return false;

    const double now = steady_seconds();
    auto [it, first] = last_refill_.try_emplace(exchange_symbol, now);
    if (!first && now - it->second < kRefillCooldownSeconds) return false;
    it->second = now;
    full_books_.erase(exchange_symbol);
    return true;
}

net::awaitable<void> BinanceAdapter::retry_sync(std::string exchange_symbol) {
    net::steady_timer timer(ioc_);
    timer.expires_after(std::chrono::seconds(1));
    co_await timer.async_wait(net::use_awaitable);
    if (running_) schedule_sync(std::move(exchange_symbol));
}

net::awaitable<void> BinanceAdapter::sync_orderbook(std::string exchange_symbol) {
    try {
        AXON_LOG_INFO(logger_, "[%s] syncing orderbook for %s", exchange_name_.c_str(),
                      exchange_symbol.c_str());

        std::string target = depth_path_;
        target += "?symbol=";
        target += exchange_symbol;
        target += "&limit=";
        target += std::to_string(rest_depth_limit_);

        const double rest_start = steady_seconds();
        auto resp = co_await fetch_snapshot_(rest_host_, target);
        // The book this sync publishes comes from this response, not from
        // whichever WebSocket frame was read last.
        frame_recv_ns_ = steady_ns();
        get_metrics().observe_rest_snapshot(exchange_name_,
                                            steady_seconds() - rest_start);
        auto& body = resp.body;

        simdjson::padded_string padded(body);
        simdjson::ondemand::parser parser;
        auto doc = parser.iterate(padded).value();

        int64_t snapshot_update_id = doc["lastUpdateId"].get_int64().value();

        Orderbook ob;
        ob.symbol   = to_unified_symbol(exchange_symbol);
        ob.exchange = exchange_name_;

        for (auto bid : doc["bids"].get_array()) {
            auto arr = bid.get_array().value();
            auto it  = arr.begin();
            double price = parse_double((*it).get_string().value());
            ++it;
            double qty   = parse_double((*it).get_string().value());
            ob.apply_bid(price, qty);
        }
        for (auto ask : doc["asks"].get_array()) {
            auto arr = ask.get_array().value();
            auto it  = arr.begin();
            double price = parse_double((*it).get_string().value());
            ++it;
            double qty   = parse_double((*it).get_string().value());
            ob.apply_ask(price, qty);
        }

        ob.sequence        = snapshot_update_id;
        ob.timestamp       = now_ms();
        ob.local_timestamp = ob.timestamp;

        // Replay buffered events
        auto buffered = std::move(event_buffers_[exchange_symbol]);
        event_buffers_.erase(exchange_symbol);

        orderbooks_[exchange_symbol] = std::move(ob);
        last_update_ids_[exchange_symbol] = snapshot_update_id;

        // Binance's own recipe, which differs by market:
        //   spot    – drop u <= lastUpdateId, first kept event needs
        //             U <= lastUpdateId+1 <= u, then U == previous u + 1
        //   futures – drop u <  lastUpdateId, first kept event needs
        //             U <= lastUpdateId <= u, then pu == previous u
        // Anything that breaks the chain means the snapshot and the buffer do
        // not overlap; silently skipping such an event would leave a hole.
        const int64_t join_id    = join_target(snapshot_update_id);
        int64_t       chained_id = snapshot_update_id;
        bool          chained    = false;
        bool          broken     = false;

        for (auto& raw_json : buffered) {
            // Every buffered frame already had its ids read when it arrived,
            // but the rest of it may still be bad. One that cannot be applied
            // in full is a hole in the chain like any other -- and may have
            // half-applied to the book -- so it breaks the replay.
            try {
                simdjson::padded_string buf_padded(raw_json);
                auto buf_doc = parser.iterate(buf_padded).value();

                auto e_field = buf_doc["e"];
                if (!has_field(e_field)) continue;
                if (e_field.get_string().value() != "depthUpdate") continue;
                if (buf_doc["s"].get_string().value() != exchange_symbol) continue;

                int64_t first_id = buf_doc["U"].get_int64().value();
                int64_t final_id = buf_doc["u"].get_int64().value();
                int64_t prev_id  = -1;
                auto    pu_field = buf_doc["pu"];
                if (has_field(pu_field)) prev_id = pu_field.get_int64().value();

                if (final_id < join_id) continue; // wholly older than the snapshot

                if (!chained) {
                    if (first_id > join_id) {
                        AXON_LOG_WARN(logger_, "[%s] %s buffer starts past the snapshot "
                                      "(U=%lld > join=%lld), resyncing",
                                      exchange_name_.c_str(), exchange_symbol.c_str(),
                                      static_cast<long long>(first_id), static_cast<long long>(join_id));
                        get_metrics().inc_resync(exchange_name_,
                                                 ResyncReason::SnapshotTooOld);
                        broken = true;
                        break;
                    }
                } else {
                    bool contiguous = is_futures() ? (prev_id == chained_id)
                                                   : (first_id == chained_id + 1);
                    if (!contiguous) {
                        AXON_LOG_WARN(logger_, "[%s] %s buffered events not contiguous "
                                      "(U=%lld pu=%lld after u=%lld), resyncing",
                                      exchange_name_.c_str(), exchange_symbol.c_str(),
                                      static_cast<long long>(first_id), static_cast<long long>(prev_id), static_cast<long long>(chained_id));
                        get_metrics().inc_resync(exchange_name_,
                                                 ResyncReason::SequenceGap);
                        broken = true;
                        break;
                    }
                }

                auto& local_ob = orderbooks_[exchange_symbol];
                for (auto arr : buf_doc["b"].get_array()) {
                    auto a = arr.get_array().value();
                    auto it = a.begin();
                    double price = parse_double((*it).get_string().value());
                    ++it;
                    double qty   = parse_double((*it).get_string().value());
                    local_ob.apply_bid(price, qty);
                }
                for (auto arr : buf_doc["a"].get_array()) {
                    auto a = arr.get_array().value();
                    auto it = a.begin();
                    double price = parse_double((*it).get_string().value());
                    ++it;
                    double qty   = parse_double((*it).get_string().value());
                    local_ob.apply_ask(price, qty);
                }
                local_ob.sequence = final_id;
                chained    = true;
                chained_id = final_id;
            } catch (const std::exception& e) {
                AXON_LOG_WARN(logger_, "[%s] %s malformed buffered event (%s), resyncing",
                              exchange_name_.c_str(), exchange_symbol.c_str(), e.what());
                get_metrics().inc_parse_error(exchange_name_);
                get_metrics().inc_resync(exchange_name_, ResyncReason::SequenceGap);
                broken = true;
                break;
            }
        }

        if (broken) {
            // Leave `syncing_` set so live events keep buffering harmlessly;
            // schedule_sync() resets the buffer when the retry fires.
            orderbooks_.erase(exchange_symbol);
            last_update_ids_.erase(exchange_symbol);
            if (running_)
                net::co_spawn(ioc_, retry_sync(exchange_symbol), net::detached);
            co_return;
        }

        last_update_ids_[exchange_symbol] = chained_id;
        // Nothing bridged the snapshot, so the next live event still has to
        // join it rather than chain onto it.
        if (!chained) awaiting_first_.insert(exchange_symbol);

        syncing_.erase(exchange_symbol);

        auto& synced_ob = orderbooks_[exchange_symbol];
        synced_ob.trim(book_window(depth_levels_));
        emit(DataType::Depth, exchange_symbol, "snapshot",
             synced_ob.snapshot(depth_levels_));

        AXON_LOG_INFO(logger_, "[%s] orderbook synced for %s (seq=%lld)",
                      exchange_name_.c_str(), exchange_symbol.c_str(),
                      static_cast<long long>(synced_ob.sequence));

    } catch (const std::exception& e) {
        get_metrics().inc_rest_snapshot_failure(exchange_name_);
        get_metrics().inc_resync(exchange_name_, ResyncReason::SnapshotFailed);
        AXON_LOG_ERROR(logger_, "[%s] sync_orderbook %s failed: %s",
                       exchange_name_.c_str(), exchange_symbol.c_str(), e.what());
        // The symbol stays in `syncing_` until the retry, exactly as on the
        // replay-failure path: live diffs keep buffering instead of being
        // applied to a book that no snapshot has seeded, and nothing is
        // published for it until a snapshot succeeds. schedule_sync() resets
        // the buffer when the retry fires.
        if (running_)
            net::co_spawn(ioc_, retry_sync(exchange_symbol), net::detached);
    }
}

} // namespace axon::market_data
