// Example strategy process. There is no Python equivalent to port: on that
// side a strategy is a script that imports StrategyClient. This is the same
// thing in C++ -- a worked example of the client.
//
//     axon_strategy --id my_strategy --ticker deribit:BTC-PERPETUAL
//     axon_strategy --id my_strategy --shm /dev/shm --watch
//
// The engine must already be running. With --shm the client attaches to the
// rings the engine created for this strategy id; without it, everything goes
// over ZMQ.

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>

#include "axon/client/strategy_client.h"
#include "axon/util/logging.h"

namespace {

std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop.store(true, std::memory_order_release); }

void usage() {
  std::printf(
      "usage: axon_strategy --id <strategy> [options]\n"
      "  --router <endpoint>          default tcp://localhost:5555\n"
      "  --pub <endpoint>             default tcp://localhost:5556\n"
      "  --shm <directory>            attach to the shared-memory fast path\n"
      "  --ticker <exchange:instrument>  print one ticker and exit\n"
      "  --orders                     print active orders and exit\n"
      "  --watch                      stream order and fill events\n"
      "  --hot-ping <exchange>        push a cancel of a nonexistent order\n"
      "                               through the shared-memory ring\n");
}

// Splits "deribit:BTC-PERPETUAL". Returns false when there is no colon.
bool split_pair(const std::string& in, std::string& left, std::string& right) {
  const auto pos = in.find(':');
  if (pos == std::string::npos) {
    return false;
  }
  left = in.substr(0, pos);
  right = in.substr(pos + 1);
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  axon::client::StrategyClientConfig config;
  std::string ticker_arg;
  bool list_orders = false;
  bool watch = false;
  std::string hot_ping;

  for (int i = 1; i < argc; ++i) {
    const auto next = [&](const char* what) -> std::string {
      if (i + 1 >= argc) {
        std::printf("%s needs a value\n", what);
        std::exit(2);
      }
      return argv[++i];
    };
    if (std::strcmp(argv[i], "--id") == 0) {
      config.strategy_id = next("--id");
    } else if (std::strcmp(argv[i], "--router") == 0) {
      config.router_endpoint = next("--router");
    } else if (std::strcmp(argv[i], "--pub") == 0) {
      config.pub_endpoint = next("--pub");
    } else if (std::strcmp(argv[i], "--shm") == 0) {
      config.shm_directory = next("--shm");
    } else if (std::strcmp(argv[i], "--ticker") == 0) {
      ticker_arg = next("--ticker");
    } else if (std::strcmp(argv[i], "--orders") == 0) {
      list_orders = true;
    } else if (std::strcmp(argv[i], "--watch") == 0) {
      watch = true;
    } else if (std::strcmp(argv[i], "--hot-ping") == 0) {
      hot_ping = next("--hot-ping");
    } else {
      usage();
      return argv[i] == std::string("--help") ? 0 : 2;
    }
  }

  if (config.strategy_id.empty()) {
    usage();
    return 2;
  }

  // This is a command-line tool: what it reports is its output, so it goes to
  // stdout (errors to stderr) rather than to the log, which has no console.

  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  axon::client::StrategyClient client;
  axon::client::StrategyEvents events;
  events.on_order = [](const axon::models::Order& order) {
    std::printf("order %s %s %.*s %.*s filled %s/%s\n", order.order_id.c_str(),
                order.instrument.c_str(), AXON_SV(axon::models::to_string(order.side)),
                AXON_SV(axon::models::to_string(order.status)),
                order.filled_amount.to_string().c_str(), order.amount.to_string().c_str());
    std::fflush(stdout);
  };
  events.on_fill = [](const axon::models::Fill& fill) {
    std::printf("fill %s %s %s @ %s\n", fill.trade_id.c_str(), fill.instrument.c_str(),
                fill.amount.to_string().c_str(), fill.price.to_string().c_str());
    std::fflush(stdout);
  };

  try {
    client.connect(config, std::move(events));
  } catch (const std::exception& e) {
    std::fprintf(stderr, "could not connect: %s\n", e.what());
    return 1;
  }
  std::printf("connected as '%s' (fast path: %s)\n", config.strategy_id.c_str(),
              client.fast_path_available() ? "yes" : "no");

  int exit_code = 0;
  std::string error;

  if (!ticker_arg.empty()) {
    std::string exchange;
    std::string instrument;
    if (!split_pair(ticker_arg, exchange, instrument)) {
      std::fprintf(stderr, "--ticker wants exchange:instrument\n");
      exit_code = 2;
    } else if (const auto ticker = client.get_ticker(exchange, instrument, error);
               ticker.has_value()) {
      std::printf("%s bid %s / ask %s last %s\n", instrument.c_str(),
                  ticker->best_bid_price.to_string().c_str(),
                  ticker->best_ask_price.to_string().c_str(),
                  ticker->last_price.has_value() ? ticker->last_price->to_string().c_str()
                                                 : "-");
    } else {
      std::fprintf(stderr, "ticker failed: %s\n", error.c_str());
      exit_code = 1;
    }
  }

  if (list_orders) {
    const auto orders = client.get_active_orders(error);
    if (!error.empty()) {
      std::fprintf(stderr, "get_active_orders failed: %s\n", error.c_str());
      exit_code = 1;
    }
    std::printf("%zu active order(s)\n", orders.size());
    for (const auto& o : orders) {
      std::printf("  %s %s %.*s %.*s\n", o.order_id.c_str(), o.instrument.c_str(),
                  AXON_SV(axon::models::to_string(o.side)),
                  AXON_SV(axon::models::to_string(o.status)));
    }
  }

  if (!hot_ping.empty()) {
    // Deliberately a CANCEL of an id that cannot exist: it proves the ring,
    // the engine's dequeue and the EMS dispatch all work, and the exchange
    // rejects it without anything being traded. Safe to run against live keys.
    if (!client.fast_path_available()) {
      std::fprintf(stderr, "--hot-ping needs --shm and an engine that created "
                           "a ring for this strategy id\n");
      exit_code = 1;
    } else if (client.cancel_order_fast(hot_ping, "PING", "axon-hot-ping")) {
      std::printf("hot ping pushed to the ring; the engine log should "
                  "show a rejected cancel\n");
    } else {
      std::fprintf(stderr, "hot ping could not be pushed: the ring is full\n");
      exit_code = 1;
    }
  }

  if (watch) {
    std::printf("watching; ctrl-c to stop\n");
    std::fflush(stdout);
    while (!g_stop.load(std::memory_order_acquire)) {
      // Busy-poll only when the shared-memory path is live, because that is
      // the only case where sleeping would throw away the latency it buys.
      // Over ZMQ alone, a millisecond of sleep costs nothing that matters and
      // keeps a core free.
      if (client.poll() == 0 && !client.fast_path_available()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    }
  }

  client.close();
  axon::util::shutdown_logging();
  return exit_code;
}
