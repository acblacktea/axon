#!/usr/bin/env python3
"""Turns a recorded Binance USD-M diff-depth stream into mds_book_bench input.

Inputs: SNAPSHOT.json (GET /fapi/v1/depth, taken after the stream was opened)
and DIFFS.jsonl (one raw @depth frame per line). Applies the documented
futures sync rules -- drop events with u < lastUpdateId, the first kept event
must straddle lastUpdateId, every later one must have pu == previous u -- and
writes only the events that chain, already converted to 9-decimal fixed point
so the benchmark times the book and nothing else.

Usage: book_prep.py SNAPSHOT.json DIFFS.jsonl OUT.bin
"""
import json
import struct
import sys
from decimal import Decimal

SCALE = Decimal(10) ** 9


def fx(s):
    return int(Decimal(s) * SCALE)


def main():
    snap_path, diffs_path, out_path = sys.argv[1:4]
    snap = json.load(open(snap_path))
    last_id = snap["lastUpdateId"]

    events, prev_u, started, gaps, dropped = [], None, False, 0, 0
    for line in open(diffs_path):
        m = json.loads(line)
        if m["u"] < last_id:
            dropped += 1
            continue
        if not started:
            if not (m["U"] <= last_id <= m["u"]):
                sys.exit(f"first event does not straddle the snapshot: U={m['U']} u={m['u']} id={last_id}")
            started = True
        elif m["pu"] != prev_u:
            gaps += 1
            break  # the book is no longer valid past here
        prev_u = m["u"]
        ops = [(1, fx(p), fx(q)) for p, q in m["b"]] + [(0, fx(p), fx(q)) for p, q in m["a"]]
        events.append(ops)

    with open(out_path, "wb") as f:
        for side in ("bids", "asks"):
            f.write(struct.pack("<I", len(snap[side])))
            for p, q in snap[side]:
                f.write(struct.pack("<qq", fx(p), fx(q)))
        f.write(struct.pack("<I", len(events)))
        for ops in events:
            f.write(struct.pack("<I", len(ops)))
            for side, p, q in ops:
                f.write(struct.pack("<Bqq", side, p, q))

    # How much of the traffic lands outside the snapshot's price range: that
    # is what an untrimmed book accumulates and a bounded one drops.
    bid_floor = fx(snap["bids"][-1][0])
    ask_ceil = fx(snap["asks"][-1][0])
    total = sum(len(e) for e in events)
    outside = sum(1 for e in events for s, p, _ in e if (s and p < bid_floor) or (not s and p > ask_ceil))
    deep_prices = {(s, p) for e in events for s, p, _ in e if (s and p < bid_floor) or (not s and p > ask_ceil)}
    print(f"events kept={len(events)} dropped_before_snapshot={dropped} gap={'yes' if gaps else 'no'}")
    print(f"level updates={total}, outside snapshot range={outside} ({100.0 * outside / max(total, 1):.1f}%), "
          f"distinct deep prices={len(deep_prices)}")


if __name__ == "__main__":
    main()
