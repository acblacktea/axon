#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <type_traits>
#include <variant>
#include <vector>

#include <glaze/glaze.hpp>

#include "axon/core/decimal.h"

namespace axon::market_data {

// steady_clock (CLOCK_MONOTONIC) in ns: system-wide, so stamps taken in
// different processes on one host subtract. The same clock as shm::steady_ns.
inline int64_t steady_ns() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

inline int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// ---------------------------------------------------------------------------
// Enums
// ---------------------------------------------------------------------------

enum class DataType { Depth, Ticker, Kline };

constexpr std::string_view to_string(DataType dt) {
    switch (dt) {
    case DataType::Depth:  return "depth";
    case DataType::Ticker: return "ticker";
    case DataType::Kline:  return "kline";
    }
    return "unknown";
}

enum class MarketType { Spot, UsdtFutures, CoinFutures };

constexpr std::string_view to_string(MarketType mt) {
    switch (mt) {
    case MarketType::Spot:        return "spot";
    case MarketType::UsdtFutures: return "usdt_futures";
    case MarketType::CoinFutures: return "coin_futures";
    }
    return "unknown";
}

inline MarketType parse_market_type(std::string_view s) {
    if (s == "usdt_futures") return MarketType::UsdtFutures;
    if (s == "coin_futures") return MarketType::CoinFutures;
    return MarketType::Spot;
}

// ---------------------------------------------------------------------------
// Price level
// ---------------------------------------------------------------------------

// Prices and book quantities are fixed-point (core::Decimal, 9 decimals),
// parsed straight from the exchange's decimal text: exact, no binary rounding,
// and the same type the engine trades in. Range is +/- 9.22e9, enough for every
// price and for perp book sizes; a value past it is a parse error, never a
// silently clamped number. Kline volumes stay double -- they are statistics, and
// a day's quote volume overflows the range.
using Price = axon::core::Price;
using Qty   = axon::core::Qty;

struct PriceLevel {
    Price price;
    Qty   quantity;
};

// ---------------------------------------------------------------------------
// Orderbook (mutable, maintained locally) — for venues whose channel keeps a
// fixed depth window (OKX, Bybit, Bitget). Binance has no window and uses
// MapOrderbook below.
// ---------------------------------------------------------------------------

struct OrderbookSnapshot;

// One side of a local book: a flat array kept sorted with the BEST level at
// the back (bids ascending, asks descending). Nearly every change lands within
// a few levels of the touch, so inserts and erases there move only the tail
// of the array, and books are trimmed to the venue's window (50 to 400
// levels), so the whole side is a few cache lines -- no per-level allocation, no pointer chasing as in a
// std::map. Index 0 of at()/raw_at() is the best level.
template <bool IsBid>
class BookSide {
public:
    size_t size() const { return lv_.size(); }
    bool   empty() const { return lv_.empty(); }

    // i-th best level, 0 = best.
    const PriceLevel&  at(size_t i) const { return lv_[lv_.size() - 1 - i]; }
    // The exchange's own "<price>:<quantity>" text for the i-th best level.
    // Only kept once some level arrived with it (OKX's checksum); empty
    // everywhere else.
    const std::string& raw_at(size_t i) const {
        static const std::string kNone;
        return track_raw_ ? raw_[raw_.size() - 1 - i] : kNone;
    }

    // Zero quantity removes the level.
    void set(Price price, Qty quantity, std::string raw = {}) {
        if (!raw.empty() && !track_raw_) {
            track_raw_ = true;
            raw_.resize(lv_.size());
        }
        const size_t i = upper(price);  // first slot holding a better price
        if (i > 0 && lv_[i - 1].price == price) {
            if (quantity.is_zero()) {
                lv_.erase(lv_.begin() + static_cast<std::ptrdiff_t>(i - 1));
                if (track_raw_) raw_.erase(raw_.begin() + static_cast<std::ptrdiff_t>(i - 1));
            } else {
                lv_[i - 1].quantity = quantity;
                if (track_raw_) raw_[i - 1] = std::move(raw);
            }
        } else if (!quantity.is_zero()) {
            lv_.insert(lv_.begin() + static_cast<std::ptrdiff_t>(i), PriceLevel{price, quantity});
            if (track_raw_) raw_.insert(raw_.begin() + static_cast<std::ptrdiff_t>(i), std::move(raw));
        }
    }

    // Keep the best `keep` levels: the worst ones sit at the front.
    void trim(size_t keep) {
        if (lv_.size() <= keep) return;
        const auto drop = static_cast<std::ptrdiff_t>(lv_.size() - keep);
        lv_.erase(lv_.begin(), lv_.begin() + drop);
        if (track_raw_) raw_.erase(raw_.begin(), raw_.begin() + drop);
    }

    void clear() {
        lv_.clear();
        raw_.clear();
        track_raw_ = false;
    }

    std::vector<PriceLevel> top(size_t n) const {
        std::vector<PriceLevel> out;
        const size_t k = n < lv_.size() ? n : lv_.size();
        out.reserve(k);
        for (size_t i = 0; i < k; ++i) out.push_back(at(i));
        return out;
    }

private:
    static bool better(Price a, Price b) { return IsBid ? a > b : a < b; }

    // Index of the first level strictly better than `price`. Scan the few
    // levels at the touch linearly (where nearly all updates land), and fall
    // back to binary search for deep ones.
    size_t upper(Price price) const {
        size_t i = lv_.size();
        for (int step = 0; step < 8 && i > 0; ++step, --i)
            if (!better(lv_[i - 1].price, price)) return i;
        if (i == 0) return 0;
        auto it = std::partition_point(lv_.begin(), lv_.begin() + static_cast<std::ptrdiff_t>(i),
                                       [price](const PriceLevel& l) { return !better(l.price, price); });
        return static_cast<size_t>(it - lv_.begin());
    }

    std::vector<PriceLevel>  lv_;
    std::vector<std::string> raw_;  // parallel to lv_ while track_raw_
    bool                     track_raw_ = false;
};

struct Orderbook {
    std::string symbol;   // unified symbol
    std::string exchange;
    BookSide<true>  bids;
    BookSide<false> asks;
    int64_t sequence        = 0;
    int64_t timestamp       = 0;
    int64_t local_timestamp = 0;

    // A zero quantity removes the level, which is how every supported exchange
    // encodes a deletion.
    void apply_bid(Price price, Qty quantity, std::string raw = {}) {
        bids.set(price, quantity, std::move(raw));
    }

    void apply_ask(Price price, Qty quantity, std::string raw = {}) {
        asks.set(price, quantity, std::move(raw));
    }

    // Drop everything past the first `keep` levels on each side. Called with
    // the depth of the venue channel the book follows: the venue maintains
    // exactly that many levels and pushes whatever enters its window, but does
    // not promise to delete a level its window pushed out. Trimming to the same
    // depth keeps the local book the venue's window, never a stale level past
    // it that could resurface after the levels in front of it are taken.
    void trim(size_t keep) {
        bids.trim(keep);
        asks.trim(keep);
    }

    void clear() {
        bids.clear();
        asks.clear();
        sequence  = 0;
        timestamp = 0;
    }

    bool empty() const { return bids.empty() && asks.empty(); }

    std::optional<PriceLevel> best_bid() const {
        if (bids.empty()) return std::nullopt;
        return bids.at(0);
    }

    std::optional<PriceLevel> best_ask() const {
        if (asks.empty()) return std::nullopt;
        return asks.at(0);
    }

    std::optional<double> mid_price() const {
        auto bb = best_bid();
        auto ba = best_ask();
        if (bb && ba) return (bb->price.to_double() + ba->price.to_double()) / 2.0;
        return std::nullopt;
    }

    std::optional<double> spread() const {
        auto bb = best_bid();
        auto ba = best_ask();
        if (bb && ba) return (ba->price - bb->price).to_double();
        return std::nullopt;
    }

    std::vector<PriceLevel> top_bids(size_t n) const { return bids.top(n); }
    std::vector<PriceLevel> top_asks(size_t n) const { return asks.top(n); }

    // The top-N view every adapter publishes.
    OrderbookSnapshot snapshot(size_t depth) const;
};

// ---------------------------------------------------------------------------
// Orderbook snapshot (immutable, for ZMQ publishing)
// ---------------------------------------------------------------------------

struct OrderbookSnapshot {
    std::string           symbol;
    std::string           exchange;
    std::vector<PriceLevel> bids;
    std::vector<PriceLevel> asks;
    int64_t               sequence        = 0;
    int64_t               timestamp       = 0;
    int64_t               local_timestamp = 0;
};

inline OrderbookSnapshot Orderbook::snapshot(size_t depth) const {
    OrderbookSnapshot snap;
    snap.symbol          = symbol;
    snap.exchange        = exchange;
    snap.bids            = top_bids(depth);
    snap.asks            = top_asks(depth);
    snap.sequence        = sequence;
    snap.timestamp       = timestamp;
    snap.local_timestamp = local_timestamp;
    return snap;
}

// ---------------------------------------------------------------------------
// Untrimmed book for a full-depth diff stream (Binance)
// ---------------------------------------------------------------------------
//
// A venue with no depth window -- Binance's @depth reports a change at any
// price -- leaves nothing to trim to: every level the stream mentions is kept.
// The book therefore grows past the snapshot to every price the stream has
// ever touched, which is what a tree is for. A flat array is the wrong shape
// here: a deep insert moves every level in front of it, so its cost grows with
// the book (see bench/book_bench.cpp: past ~5k levels a sorted vector loses to
// this, and at 100k its worst frame takes milliseconds).
//
// Levels past the REST snapshot that have not changed since are missing, not
// wrong -- so the deep end has holes. Near the touch they fill within about a
// second, because nearly every level there changes and is re-sent; the deep
// end does not, and is not meant to be read.
template <bool IsBid>
class MapBookSide {
public:
    size_t size() const { return lv_.size(); }
    bool   empty() const { return lv_.empty(); }

    // i-th best level, 0 = best. Walks the tree: fine for the top, not for
    // indexing deep into the book.
    PriceLevel at(size_t i) const {
        auto it = lv_.begin();
        std::advance(it, static_cast<std::ptrdiff_t>(i));
        return PriceLevel{it->first, it->second};
    }

    // Zero quantity removes the level.
    void set(Price price, Qty quantity) {
        if (quantity.is_zero()) lv_.erase(price);
        else                    lv_.insert_or_assign(price, quantity);
    }

    void clear() { lv_.clear(); }

    std::vector<PriceLevel> top(size_t n) const {
        std::vector<PriceLevel> out;
        out.reserve(n < lv_.size() ? n : lv_.size());
        for (auto it = lv_.begin(); it != lv_.end() && out.size() < n; ++it)
            out.push_back(PriceLevel{it->first, it->second});
        return out;
    }

private:
    // Best first: bids descending, asks ascending.
    using Compare = std::conditional_t<IsBid, std::greater<Price>, std::less<Price>>;
    std::map<Price, Qty, Compare> lv_;
};

struct MapOrderbook {
    std::string symbol;   // unified symbol
    std::string exchange;
    MapBookSide<true>  bids;
    MapBookSide<false> asks;
    int64_t sequence        = 0;
    int64_t timestamp       = 0;
    int64_t local_timestamp = 0;

    void apply_bid(Price price, Qty quantity) { bids.set(price, quantity); }
    void apply_ask(Price price, Qty quantity) { asks.set(price, quantity); }

    void clear() {
        bids.clear();
        asks.clear();
        sequence  = 0;
        timestamp = 0;
    }

    bool empty() const { return bids.empty() && asks.empty(); }

    OrderbookSnapshot snapshot(size_t depth) const {
        OrderbookSnapshot snap;
        snap.symbol          = symbol;
        snap.exchange        = exchange;
        snap.bids            = bids.top(depth);
        snap.asks            = asks.top(depth);
        snap.sequence        = sequence;
        snap.timestamp       = timestamp;
        snap.local_timestamp = local_timestamp;
        return snap;
    }
};

// ---------------------------------------------------------------------------
// Ticker (bookTicker)
// ---------------------------------------------------------------------------

struct TickerData {
    std::string symbol;
    std::string exchange;
    Price       best_bid_price;
    Qty         best_bid_qty;
    Price       best_ask_price;
    Qty         best_ask_qty;
    int64_t     timestamp       = 0;
    int64_t     local_timestamp = 0;
};

// ---------------------------------------------------------------------------
// Kline
// ---------------------------------------------------------------------------

struct KlineData {
    std::string symbol;
    std::string exchange;
    std::string interval;
    int64_t     open_time    = 0;
    int64_t     close_time   = 0;
    Price       open;
    Price       high;
    Price       low;
    Price       close;
    double      volume       = 0.0;
    double      quote_volume = 0.0;
    int64_t     num_trades   = 0;
    bool        is_closed    = false;
    int64_t     timestamp       = 0;
    int64_t     local_timestamp = 0;
};

// ---------------------------------------------------------------------------
// Unified market data event
// ---------------------------------------------------------------------------

using EventData = std::variant<OrderbookSnapshot, TickerData, KlineData>;

struct MarketDataEvent {
    DataType    data_type;
    std::string event_type; // "snapshot", "update"
    std::string symbol;     // unified symbol (e.g. ETH_USDT_SPOT)
    std::string exchange;
    EventData   data;
    int64_t     timestamp = 0;
    // steady_ns() when the frame that produced this event reached user space
    // (the WebSocket read returned it), or the REST snapshot response did.
    // A reader on this host gets the system's own latency as now - recv_ns.
    int64_t     recv_ns   = 0;
};

// The venue's own stamp on a payload, whatever shape it came in, or 0 when
// there is no venue stamp to report.
//
// Several streams carry no exchange-side time at all: Binance's spot
// bookTicker, OKX's candle1m and Hyperliquid's candle. For those the adapters
// write `timestamp = now_ms()` and then `local_timestamp = timestamp`, from
// the *same* value -- so an exact equality between the two is the marker that
// the stamp is ours rather than the venue's. Reporting those as an age of
// zero would put a flat 0 ms line on the dashboard for a leg that was never
// measured, which reads as a perfect feed instead of an unmeasurable one.
//
// A real venue stamp that happens to equal our local millisecond is skipped
// too, but that sample would have been 0 ms regardless, so nothing is lost.
inline int64_t venue_timestamp(const EventData& data) {
    return std::visit(
        [](const auto& d) -> int64_t {
            return d.timestamp == d.local_timestamp ? 0 : d.timestamp;
        },
        data);
}

// ---------------------------------------------------------------------------
// Glaze metadata for JSON serialization (ZMQ output)
// ---------------------------------------------------------------------------

} // namespace axon::market_data

// Decimal goes out as a plain JSON number in exact decimal text ("97123.45"),
// so ZMQ subscribers see the same shape they did when these were doubles.
template <>
struct glz::to<glz::JSON, axon::core::Price> {
    template <auto Opts>
    static void op(const axon::core::Price& v, glz::is_context auto&&, auto&& b, auto& ix) {
        char buf[axon::core::Price::kMaxChars];
        const size_t n = v.write(buf, sizeof buf);
        glz::dump(std::string_view(buf, n), b, ix);
    }
};

template <>
struct glz::meta<axon::market_data::PriceLevel> {
    using T = axon::market_data::PriceLevel;
    static constexpr auto value = object("price", &T::price, "quantity", &T::quantity);
};

template <>
struct glz::meta<axon::market_data::OrderbookSnapshot> {
    using T = axon::market_data::OrderbookSnapshot;
    static constexpr auto value = object(
        "symbol", &T::symbol,
        "exchange", &T::exchange,
        "bids", &T::bids,
        "asks", &T::asks,
        "sequence", &T::sequence,
        "timestamp", &T::timestamp,
        "local_timestamp", &T::local_timestamp);
};

template <>
struct glz::meta<axon::market_data::TickerData> {
    using T = axon::market_data::TickerData;
    static constexpr auto value = object(
        "symbol", &T::symbol,
        "exchange", &T::exchange,
        "best_bid_price", &T::best_bid_price,
        "best_bid_qty", &T::best_bid_qty,
        "best_ask_price", &T::best_ask_price,
        "best_ask_qty", &T::best_ask_qty,
        "timestamp", &T::timestamp,
        "local_timestamp", &T::local_timestamp);
};

template <>
struct glz::meta<axon::market_data::KlineData> {
    using T = axon::market_data::KlineData;
    static constexpr auto value = object(
        "symbol", &T::symbol,
        "exchange", &T::exchange,
        "interval", &T::interval,
        "open_time", &T::open_time,
        "close_time", &T::close_time,
        "open", &T::open,
        "high", &T::high,
        "low", &T::low,
        "close", &T::close,
        "volume", &T::volume,
        "quote_volume", &T::quote_volume,
        "num_trades", &T::num_trades,
        "is_closed", &T::is_closed,
        "timestamp", &T::timestamp,
        "local_timestamp", &T::local_timestamp);
};
