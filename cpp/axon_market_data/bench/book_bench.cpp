// Local orderbook: flat vector (BookSide) against std::map, on a replayed
// Binance diff-depth stream.
//
// Input is the binary file written by bench/book_prep.py: one REST snapshot,
// then every diff event that chains onto it, already parsed to fixed-point so
// that only the book itself is timed. Each event is timed as "apply every level
// in it, then take the top N levels" -- what the adapter does per frame.
//
// `--pad K` adds K synthetic levels per side past the snapshot, at the
// snapshot's own tick, to stand in for a book that has run untrimmed for hours
// and collected every deep level the diff stream ever mentioned.
//
// Usage: mds_book_bench FILE [--top 50] [--runs 5] [--pad 0]

#include <algorithm>
#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "axon/market_data/models.h"

using axon::market_data::BookSide;
using axon::market_data::Price;
using axon::market_data::PriceLevel;
using axon::market_data::Qty;

namespace {

struct Op {
    std::uint8_t  is_bid;
    std::int64_t  price;
    std::int64_t  qty;
};

struct Event {
    std::uint32_t first;  // index into ops
    std::uint32_t count;
};

struct Data {
    std::vector<Op>    snap_bids, snap_asks;  // best first
    std::vector<Op>    ops;
    std::vector<Event> events;
};

template <class T>
T rd(std::ifstream& in) {
    T v{};
    in.read(reinterpret_cast<char*>(&v), sizeof v);
    return v;
}

Data load(const char* path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) { std::fprintf(stderr, "cannot open %s\n", path); std::exit(1); }
    Data d;
    auto read_levels = [&](std::vector<Op>& out, bool bid) {
        const auto n = rd<std::uint32_t>(in);
        for (std::uint32_t i = 0; i < n; ++i) {
            const auto p = rd<std::int64_t>(in);
            const auto q = rd<std::int64_t>(in);
            out.push_back({static_cast<std::uint8_t>(bid), p, q});
        }
    };
    read_levels(d.snap_bids, true);
    read_levels(d.snap_asks, false);
    const auto n_events = rd<std::uint32_t>(in);
    for (std::uint32_t e = 0; e < n_events; ++e) {
        const auto n = rd<std::uint32_t>(in);
        d.events.push_back({static_cast<std::uint32_t>(d.ops.size()), n});
        for (std::uint32_t i = 0; i < n; ++i) {
            Op op;
            op.is_bid = rd<std::uint8_t>(in);
            op.price  = rd<std::int64_t>(in);
            op.qty    = rd<std::int64_t>(in);
            d.ops.push_back(op);
        }
    }
    return d;
}

// Snapshot plus `pad` synthetic deeper levels per side.
void seed_levels(const Data& d, std::size_t pad, std::vector<Op>& bids, std::vector<Op>& asks) {
    bids = d.snap_bids;
    asks = d.snap_asks;
    auto extend = [pad](std::vector<Op>& side, std::int64_t dir) {
        if (side.size() < 2 || pad == 0) return;
        // The finest gap seen in the snapshot is the tick.
        std::int64_t tick = INT64_MAX;
        for (std::size_t i = 1; i < side.size(); ++i)
            tick = std::min<std::int64_t>(tick, std::llabs(side[i].price - side[i - 1].price));
        std::int64_t p = side.back().price;
        const std::int64_t q = side.back().qty;
        for (std::size_t i = 0; i < pad; ++i) {
            p += dir * tick;
            if (p <= 0) break;
            side.push_back({side.back().is_bid, p, q});
        }
    };
    extend(bids, -1);
    extend(asks, +1);
}

// --- the books under test ----------------------------------------------------

struct VecBook {
    BookSide<true>  bids;
    BookSide<false> asks;
    std::size_t     trim_to = 0;  // 0 = never trim
    // Boundary filter: levels worse than the snapshot's last one are dropped.
    bool            bounded = false;
    std::int64_t    bid_floor = 0, ask_ceil = 0;

    void seed(const std::vector<Op>& b, const std::vector<Op>& a) {
        // Worst first, so every insert lands at the front of an empty side
        // only once; seeding is not timed.
        for (auto it = b.rbegin(); it != b.rend(); ++it)
            bids.set(Price::from_raw(it->price), Qty::from_raw(it->qty));
        for (auto it = a.rbegin(); it != a.rend(); ++it)
            asks.set(Price::from_raw(it->price), Qty::from_raw(it->qty));
        bid_floor = b.empty() ? 0 : b.back().price;
        ask_ceil  = a.empty() ? 0 : a.back().price;
    }

    void apply(const Op& op) {
        if (op.is_bid) {
            if (bounded && op.price < bid_floor) return;
            bids.set(Price::from_raw(op.price), Qty::from_raw(op.qty));
        } else {
            if (bounded && op.price > ask_ceil) return;
            asks.set(Price::from_raw(op.price), Qty::from_raw(op.qty));
        }
    }

    void end_event() {
        if (trim_to) {
            bids.trim(trim_to);
            asks.trim(trim_to);
        }
    }

    std::size_t top(std::size_t n, std::vector<PriceLevel>& b, std::vector<PriceLevel>& a) const {
        b.clear();
        a.clear();
        for (std::size_t i = 0; i < n && i < bids.size(); ++i) b.push_back(bids.at(i));
        for (std::size_t i = 0; i < n && i < asks.size(); ++i) a.push_back(asks.at(i));
        return b.size() + a.size();
    }

    std::size_t bid_size() const { return bids.size(); }
    std::size_t ask_size() const { return asks.size(); }
};

struct MapBook {
    std::map<std::int64_t, std::int64_t, std::greater<>> bids;  // best first
    std::map<std::int64_t, std::int64_t, std::less<>>    asks;

    void seed(const std::vector<Op>& b, const std::vector<Op>& a) {
        for (const auto& o : b) bids.emplace(o.price, o.qty);
        for (const auto& o : a) asks.emplace(o.price, o.qty);
    }

    template <class M>
    static void set(M& m, std::int64_t p, std::int64_t q) {
        if (q == 0) m.erase(p);
        else m.insert_or_assign(p, q);
    }

    void apply(const Op& op) {
        if (op.is_bid) set(bids, op.price, op.qty);
        else           set(asks, op.price, op.qty);
    }

    void end_event() {}

    std::size_t top(std::size_t n, std::vector<PriceLevel>& b, std::vector<PriceLevel>& a) const {
        b.clear();
        a.clear();
        for (auto it = bids.begin(); it != bids.end() && b.size() < n; ++it)
            b.push_back({Price::from_raw(it->first), Qty::from_raw(it->second)});
        for (auto it = asks.begin(); it != asks.end() && a.size() < n; ++it)
            a.push_back({Price::from_raw(it->first), Qty::from_raw(it->second)});
        return b.size() + a.size();
    }

    std::size_t bid_size() const { return bids.size(); }
    std::size_t ask_size() const { return asks.size(); }
};

// --- driver ------------------------------------------------------------------

struct Result {
    std::vector<std::int64_t> ns;  // per event
    std::size_t               bids = 0, asks = 0;
    std::uint64_t             checksum = 0;  // keeps top() from being optimised out
    std::vector<PriceLevel>   last_bids, last_asks;
};

template <class Book>
Result run(Book book, const Data& d, const std::vector<Op>& sb, const std::vector<Op>& sa,
           std::size_t top_n) {
    book.seed(sb, sa);
    Result r;
    r.ns.reserve(d.events.size());
    std::vector<PriceLevel> b, a;
    b.reserve(top_n);
    a.reserve(top_n);
    for (const auto& ev : d.events) {
        const auto t0 = std::chrono::steady_clock::now();
        for (std::uint32_t i = 0; i < ev.count; ++i) book.apply(d.ops[ev.first + i]);
        book.end_event();
        r.checksum += book.top(top_n, b, a);
        const auto t1 = std::chrono::steady_clock::now();
        r.ns.push_back(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    }
    r.bids      = book.bid_size();
    r.asks      = book.ask_size();
    r.last_bids = b;
    r.last_asks = a;
    return r;
}

std::int64_t pct(std::vector<std::int64_t> v, double q) {
    if (v.empty()) return 0;
    const auto k = static_cast<std::size_t>(q * static_cast<double>(v.size() - 1));
    std::nth_element(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(k), v.end());
    return v[k];
}

bool same_top(const Result& x, const Result& y) {
    auto eq = [](const std::vector<PriceLevel>& p, const std::vector<PriceLevel>& q) {
        if (p.size() != q.size()) return false;
        for (std::size_t i = 0; i < p.size(); ++i)
            if (p[i].price != q[i].price || p[i].quantity != q[i].quantity) return false;
        return true;
    };
    return eq(x.last_bids, y.last_bids) && eq(x.last_asks, y.last_asks);
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "usage: %s FILE [--top N] [--runs R] [--pad K]\n", argv[0]);
        return 2;
    }
    std::size_t top_n = 50, runs = 5, pad = 0;
    for (int i = 2; i + 1 < argc; i += 2) {
        if (!std::strcmp(argv[i], "--top"))  top_n = std::stoul(argv[i + 1]);
        if (!std::strcmp(argv[i], "--runs")) runs  = std::stoul(argv[i + 1]);
        if (!std::strcmp(argv[i], "--pad"))  pad   = std::stoul(argv[i + 1]);
    }

    const Data d = load(argv[1]);
    std::vector<Op> sb, sa;
    seed_levels(d, pad, sb, sa);
    std::printf("events=%zu level-updates=%zu (%.1f per event)  seeded book=%zu/%zu  top=%zu runs=%zu\n",
                d.events.size(), d.ops.size(),
                static_cast<double>(d.ops.size()) / static_cast<double>(d.events.size()),
                sb.size(), sa.size(), top_n, runs);

    struct Variant {
        const char* name;
        std::function<Result()> fn;
    };
    const Variant variants[] = {
        {"A vector, trim 1000", [&] { VecBook b; b.trim_to = 1000; return run(b, d, sb, sa, top_n); }},
        {"B vector, no trim  ", [&] { VecBook b; return run(b, d, sb, sa, top_n); }},
        {"C std::map, no trim", [&] { MapBook b; return run(b, d, sb, sa, top_n); }},
        {"D vector, bounded  ", [&] { VecBook b; b.bounded = true; return run(b, d, sb, sa, top_n); }},
    };

    std::printf("\n%-20s %9s %9s %9s %9s %10s %14s\n", "variant", "p50 ns", "p90 ns", "p99 ns",
                "max ns", "total ms", "final bids/asks");
    Result reference;
    bool   have_reference = false;
    for (const auto& v : variants) {
        std::vector<std::int64_t> p50s, p90s, p99s, maxs, totals;
        Result last;
        for (std::size_t r = 0; r < runs; ++r) {
            last = v.fn();
            p50s.push_back(pct(last.ns, 0.50));
            p90s.push_back(pct(last.ns, 0.90));
            p99s.push_back(pct(last.ns, 0.99));
            maxs.push_back(*std::max_element(last.ns.begin(), last.ns.end()));
            std::int64_t t = 0;
            for (auto x : last.ns) t += x;
            totals.push_back(t);
        }
        // Median across runs, so one noisy run does not set the number.
        std::printf("%-20s %9" PRId64 " %9" PRId64 " %9" PRId64 " %9" PRId64 " %10.2f %8zu/%zu%s\n",
                    v.name, pct(p50s, 0.5), pct(p90s, 0.5), pct(p99s, 0.5), pct(maxs, 0.5),
                    static_cast<double>(pct(totals, 0.5)) / 1e6, last.bids, last.asks,
                    !have_reference ? "" : (same_top(reference, last) ? "" : "  TOP DIFFERS"));
        if (!have_reference) { reference = last; have_reference = true; }
    }
    return 0;
}
