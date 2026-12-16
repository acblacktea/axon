#pragma once

// Bitget UTA (API v3) public order-book depth.
//
// One connection to /v3/ws/public. Every topic is subscribed as
//   {"instType":"usdt-futures","topic":"books50","symbol":"BTCUSDT"}
// and arrives as
//   {"action":"snapshot"|"update","arg":{...},"data":[{"a":[[px,sz],..],
//    "b":[..],"seq":N,"pseq":M,"ts":"ms"}],"ts":ms}
//
// Measured against the live venue (2026-12), not taken from documentation:
//   * books   -- 1000 levels: one snapshot, then increments every ~50 ms.
//   * books50 -- 50 levels:   one snapshot, then increments every ~20 ms.
//   * books5 / books1 -- a FULL snapshot on every push; no increments.
//   * No other depth exists (books15 / books20 are refused with 30001).
//   * An increment's `pseq` is the previous push's `seq`; a snapshot's pseq
//     is 0. A break in that chain is a lost message, and the book is rebuilt
//     by re-subscribing, which makes the venue send a fresh snapshot.
//   * There is NO checksum on the v3 books channels.
//   * The heartbeat is the text "ping", answered with the text "pong".
//
// Perpetuals on Bitget's USDT-FUTURES category include crypto and TradFi
// (stocks, metals, commodities: TSLAUSDT, XAUUSDT, ...). They share one
// symbol space and one channel, so nothing here distinguishes them.

#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include <boost/asio.hpp>
#include <simdjson.h>
#include "axon/log/log.h"

#include "axon/market_data/adapter.h"
#include "axon/market_data/config.h"
#include "axon/market_data/models.h"
#include "axon/market_data/websocket_client.h"

namespace axon::market_data {

namespace net = boost::asio;

class BitgetAdapter : public BaseAdapter,
                      public std::enable_shared_from_this<BitgetAdapter> {
public:
    BitgetAdapter(net::io_context& ioc,
                  const ExchangeConfig& cfg,
                  EventCallback on_event,
                  axon::log::Logger logger = {});
    ~BitgetAdapter();

    void start() override;
    void stop() override;

private:
    // Unit tests drive the message handlers directly with captured venue
    // payloads, without a socket. Defined only in tests/.
    friend struct AdapterTestAccess;

    // ----- WebSocket callbacks -----
    void on_ws_message(simdjson::padded_string_view raw);
    void on_ws_state_change(bool connected);

    net::awaitable<void> subscribe_all();
    net::awaitable<void> resubscribe_book(std::string symbol);

    // {"instType":"usdt-futures","topic":"books50","symbol":"BTCUSDT"}
    std::string topic_arg(const std::string& symbol) const;

    // ----- message handling -----
    void handle_message(simdjson::padded_string_view raw);
    // Trims books5 / books50 to their window; leaves "books" untrimmed and
    // reports it if it outgrows the 1000 levels the venue keeps.
    void keep_window(Orderbook& book, const std::string& symbol);
    void handle_books(simdjson::ondemand::document& doc, const std::string& symbol,
                      bool is_snapshot);

    // ----- symbol helpers -----
    std::string to_exchange_symbol(const std::string& unified) const;

    // ----- core -----
    net::io_context&                 ioc_;
    ExchangeConfig                   cfg_;
    std::shared_ptr<WebSocketClient> ws_client_;
    bool                             running_ = false;

    std::string              inst_type_;    // "usdt-futures" / "spot" / "coin-futures"
    std::string              book_topic_;   // "books" / "books50" / "books5"
    std::vector<std::string> book_symbols_; // exchange symbols subscribed for depth

    std::unordered_map<std::string, Orderbook> books_;
    // Symbols already warned about outgrowing the "books" window: the warning
    // is logged once, the counter counts every frame.
    std::set<std::string>                      window_overflow_warned_;

    simdjson::ondemand::parser json_parser_;

    size_t depth_levels_ = 400;

    // Bitget caps the args array of one subscribe request; batches stay well
    // under it.
    static constexpr size_t SUBSCRIBE_BATCH = 20;
};

} // namespace axon::market_data
