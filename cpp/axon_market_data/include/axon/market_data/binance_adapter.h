#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include <boost/asio.hpp>
#include <boost/beast.hpp>
#include <simdjson.h>
#include "axon/log/log.h"

#include "axon/market_data/adapter.h"
#include "axon/market_data/config.h"
#include "axon/market_data/http_client.h"
#include "axon/market_data/models.h"
#include "axon/market_data/websocket_client.h"

namespace axon::market_data {

namespace net = boost::asio;
using tcp     = net::ip::tcp;

class BinanceAdapter : public BaseAdapter,
                       public std::enable_shared_from_this<BinanceAdapter> {
public:
    BinanceAdapter(net::io_context& ioc,
                   const ExchangeConfig& cfg,
                   EventCallback on_event,
                   axon::log::Logger logger = {});
    ~BinanceAdapter();

    void start() override;
    void stop() override;

private:
    // Unit tests drive the message handlers directly with captured venue
    // payloads, without a socket. Defined only in tests/.
    friend struct AdapterTestAccess;

    // ----- WebSocket callbacks -----
    void on_ws_message(simdjson::padded_string_view raw);
    void on_ws_state_change(bool connected);

    // ----- subscribe after (re)connect -----
    net::awaitable<void> subscribe_streams();

    // ----- REST (for depth snapshot) -----
    // How the depth snapshot is fetched. An HTTPS GET in production; a seam so
    // the sync and replay logic can be exercised without a network.
    using SnapshotFetcher =
        std::function<net::awaitable<HttpResponse>(std::string host, std::string target)>;
    SnapshotFetcher fetch_snapshot_;

    // Both take the symbol BY VALUE: a coroutine frame stores a reference
    // parameter as a reference, so a caller's local string would dangle the
    // moment the caller returns.
    net::awaitable<void> sync_orderbook(std::string exchange_symbol);
    net::awaitable<void> retry_sync(std::string exchange_symbol);

    void schedule_sync(std::string exchange_symbol);

    // ----- message handling -----
    void handle_message(simdjson::padded_string_view raw);
    // `raw` is the frame being handled; it is what gets buffered for replay
    // while the book is syncing.
    void handle_depth_update(simdjson::ondemand::document& doc, std::string_view raw);
    void handle_book_ticker(simdjson::ondemand::document& doc);
    void handle_kline(simdjson::ondemand::document& doc);

    // ----- symbol helpers -----
    std::string to_exchange_symbol(const std::string& unified) const;
    std::string stream_name(const std::string& exchange_sym, DataType dt) const;

    // ----- core -----
    net::io_context&                ioc_;
    ExchangeConfig                  cfg_;
    std::shared_ptr<WebSocketClient> ws_client_;
    bool                            running_ = false;
    int                             request_id_ = 0;

    // ----- endpoints -----
    std::string rest_host_;
    std::string depth_path_;
    int         rest_depth_limit_ = 1000; // REST snapshot "limit" parameter

    // ----- subscriptions -----
    std::vector<std::string>     all_streams_;
    std::set<std::string>        depth_exchange_symbols_;

    // ----- symbol mapping -----
    std::unordered_map<std::string, std::string> sym_to_exchange_;

    // ----- orderbook state -----
    std::unordered_map<std::string, Orderbook>                orderbooks_;
    std::unordered_map<std::string, int64_t>                  last_update_ids_;
    std::set<std::string>                                     syncing_;
    // Symbols holding a fresh REST snapshot that no diff event has chained onto
    // yet. Their next live event is validated with Binance's join condition
    // rather than the steady-state one.
    std::set<std::string>                                     awaiting_first_;
    // Depth backstop. The diff stream never re-sends a level that does not
    // change, so once a sweep eats past every level we kept, the published
    // book stays short. A book that has been full and falls below the
    // published depth is re-seeded from REST, at most once per cooldown.
    std::set<std::string>                                     full_books_;
    std::unordered_map<std::string, double>                   last_refill_;
    static constexpr double kRefillCooldownSeconds = 5.0;
    bool needs_refill(const std::string& exchange_symbol, const Orderbook& ob);
    std::unordered_map<std::string, std::vector<std::string>> event_buffers_;

    // Futures carry "pu" and join the snapshot one id earlier than spot.
    bool    is_futures() const { return cfg_.market_type != MarketType::Spot; }
    int64_t join_target(int64_t snapshot_id) const {
        return is_futures() ? snapshot_id : snapshot_id + 1;
    }

    // ----- simdjson parser (reused) -----
    simdjson::ondemand::parser json_parser_;

    size_t depth_levels_ = 400;
};

} // namespace axon::market_data
