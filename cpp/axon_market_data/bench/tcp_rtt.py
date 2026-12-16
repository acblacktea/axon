#!/usr/bin/env python3
"""TCP connect round trip to exchange endpoints, per resolved IP.

connect() returns once the SYN-ACK is back, so its duration is one network
round trip to whatever answers the handshake (usually the venue's load
balancer), measured on the local monotonic clock: no clock sync is involved.
It does not see what lies behind that load balancer (gateway, matching
engine); compare zones by market-data one-way latency and order round trip
as well.

Each hostname is resolved several times, since DNS rotates through a pool,
and every IP seen is probed. Run with: python3 -I tcp_rtt.py [host[:port] ...]
"""

import argparse
import socket
import statistics
import sys
import time

DEFAULT_TARGETS = [
    "fstream.binance.com:443",  # USD-M futures market data
    "ws-fapi.binance.com:443",  # USD-M futures WebSocket API (orders)
    "fapi.binance.com:443",  # USD-M futures REST
    "stream.binance.com:9443",  # spot market data
    "ws-api.binance.com:443",  # spot WebSocket API
    "api.binance.com:443",  # spot REST
]


def parse_target(text):
    host, _, port = text.rpartition(":")
    if not host or not port.isdigit():
        return text, 443
    return host, int(port)


def resolve_all(host, port, lookups):
    ips = []
    for _ in range(lookups):
        for info in socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM):
            ip = info[4][0]
            if ip not in ips:
                ips.append(ip)
        time.sleep(0.1)
    return ips


def connect_us(ip, port, timeout):
    """One connect, in microseconds; None if it failed or timed out."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        start = time.perf_counter_ns()
        sock.connect((ip, port))
        return (time.perf_counter_ns() - start) / 1e3
    except OSError:
        return None
    finally:
        sock.close()


def quantile(sorted_values, q):
    return sorted_values[round(q * (len(sorted_values) - 1))]


def summary(values):
    v = sorted(values)
    return (
        f"min {v[0]:7.0f}  p50 {statistics.median(v):7.0f}  "
        f"p90 {quantile(v, 0.9):7.0f}  p99 {quantile(v, 0.99):7.0f}  max {v[-1]:7.0f}"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("targets", nargs="*", default=DEFAULT_TARGETS, help="host[:port], port defaults to 443")
    parser.add_argument("-n", "--samples", type=int, default=30, help="connects per IP (default 30)")
    parser.add_argument("-i", "--interval", type=float, default=0.05, help="seconds between connects (default 0.05)")
    parser.add_argument("--lookups", type=int, default=10, help="DNS lookups per host to collect its IPs (default 10)")
    parser.add_argument("--timeout", type=float, default=2.0, help="connect timeout in seconds (default 2)")
    args = parser.parse_args()

    print(f"TCP connect RTT in microseconds, {args.samples} samples per IP")
    for target in args.targets:
        host, port = parse_target(target)
        try:
            ips = resolve_all(host, port, args.lookups)
        except socket.gaierror as e:
            print(f"\n{host}:{port}  DNS failed: {e}")
            continue
        print(f"\n{host}:{port}  ({len(ips)} IPs)")
        pooled = []
        for ip in ips:
            values, failed = [], 0
            for _ in range(args.samples):
                us = connect_us(ip, port, args.timeout)
                if us is None:
                    failed += 1
                else:
                    values.append(us)
                time.sleep(args.interval)
            note = f"  failed {failed}" if failed else ""
            if values:
                print(f"  {ip:16s} {summary(values)}{note}")
                pooled.extend(values)
            else:
                print(f"  {ip:16s} all {failed} connects failed")
        if len(ips) > 1 and pooled:
            print(f"  {'all IPs':16s} {summary(pooled)}")


if __name__ == "__main__":
    sys.exit(main())
