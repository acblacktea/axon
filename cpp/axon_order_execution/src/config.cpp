#include "axon/config.h"

#include <yaml-cpp/yaml.h>

#include <cctype>
#include <cstdlib>
#include <stdexcept>

namespace axon {
namespace {

template <typename T>
T get_or(const YAML::Node& node, const char* key, T fallback) {
  if (!node || !node.IsMap()) {
    return fallback;
  }
  const YAML::Node child = node[key];
  if (!child || child.IsNull()) {
    return fallback;
  }
  return child.as<T>();
}

// A decimal limit may be written as a YAML number or string; both are read as
// text so it goes through the exact decimal parser, never a double.
template <typename D>
std::optional<D> decimal_or_none(const YAML::Node& node, const char* key) {
  if (!node || !node.IsMap() || !node[key] || node[key].IsNull()) {
    return std::nullopt;
  }
  const auto text = node[key].as<std::string>();
  auto value = D::from_string(text);
  if (!value.has_value()) {
    throw std::runtime_error(std::string("risk limit '") + key + "' is not a number: " + text);
  }
  return value;
}

RiskLimits read_limits(const YAML::Node& node) {
  RiskLimits l;
  l.max_order_qty = decimal_or_none<core::Qty>(node, "max_order_qty");
  l.max_order_notional = decimal_or_none<core::Price>(node, "max_order_notional");
  l.max_position = decimal_or_none<core::Qty>(node, "max_position");
  if (node && node.IsMap() && node["max_price_deviation"] &&
      !node["max_price_deviation"].IsNull()) {
    l.max_price_deviation = node["max_price_deviation"].as<double>();
  }
  return l;
}

std::string upper(std::string s) {
  for (char& c : s) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return s;
}

const char* env_or_null(const std::string& name) {
  return std::getenv(name.c_str());
}

}  // namespace

Config load_config(const std::string& path) {
  YAML::Node root;
  try {
    root = YAML::LoadFile(path);
  } catch (const YAML::Exception& e) {
    throw std::runtime_error("could not load config '" + path + "': " + e.what());
  }

  Config config;

  const YAML::Node exchanges = root["exchanges"];
  if (exchanges && exchanges.IsMap()) {
    for (const auto& entry : exchanges) {
      const auto name = entry.first.as<std::string>();
      const YAML::Node& data = entry.second;
      ExchangeConfig ex;
      ex.name = name;
      ex.env = get_or<std::string>(data, "env", "testnet");
      ex.api_key = get_or<std::string>(data, "api_key", "");
      ex.api_secret = get_or<std::string>(data, "api_secret", "");
      ex.passphrase = get_or<std::string>(data, "passphrase", "");
      const auto stp = get_or<std::string>(data, "self_trade_prevention", "cancel_taker");
      if (stp == "cancel_taker") {
        ex.self_trade_prevention = models::SelfTradePrevention::kCancelTaker;
      } else if (stp == "cancel_maker") {
        ex.self_trade_prevention = models::SelfTradePrevention::kCancelMaker;
      } else if (stp == "cancel_both") {
        ex.self_trade_prevention = models::SelfTradePrevention::kCancelBoth;
      } else if (stp == "exchange_default") {
        ex.self_trade_prevention = models::SelfTradePrevention::kExchangeDefault;
      } else {
        throw std::runtime_error("exchanges." + name + ".self_trade_prevention must be "
                                 "cancel_taker, cancel_maker, cancel_both or "
                                 "exchange_default, not '" + stp + "'");
      }
      if (const YAML::Node limits = data["rate_limits"]; limits && limits.IsSequence()) {
        for (const auto& l : limits) {
          RateLimitRule rule;
          rule.window_seconds = get_or(l, "window_seconds", 1.0);
          rule.limit = get_or(l, "limit", 0);
          if (rule.window_seconds <= 0.0 || rule.limit <= 0) {
            throw std::runtime_error("exchanges." + name +
                                     ".rate_limits: window_seconds and limit must be positive");
          }
          ex.rate_limits.push_back(rule);
        }
      }
      config.exchanges.emplace(name, std::move(ex));
    }
  }

  const YAML::Node rec = root["reconciliation"];
  config.reconciliation.enabled = get_or(rec, "enabled", true);
  config.reconciliation.interval_seconds = get_or(rec, "interval_seconds", 30);
  config.reconciliation.after_live_settle_seconds =
      get_or(rec, "after_live_settle_seconds", 3.0);

  const YAML::Node frec = root["fill_reconciliation"];
  config.fill_reconciliation.enabled = get_or(frec, "enabled", true);
  config.fill_reconciliation.interval_seconds = get_or(frec, "interval_seconds", 60);
  config.fill_reconciliation.lookback_seconds = get_or(frec, "lookback_seconds", 86400);
  config.fill_reconciliation.overlap_seconds = get_or(frec, "overlap_seconds", 30);

  const YAML::Node ws = root["websocket"];
  config.websocket.heartbeat_interval_seconds =
      get_or(ws, "heartbeat_interval_seconds", 10);
  config.websocket.reconnect_delay_seconds = get_or(ws, "reconnect_delay_seconds", 1);
  config.websocket.max_reconnect_delay_seconds =
      get_or(ws, "max_reconnect_delay_seconds", 60);
  config.websocket.request_timeout_seconds = get_or(ws, "request_timeout_seconds", 30);
  // NOTE: config.py defaults this to 20 in load_config while the dataclass says
  // 3. The loader wins there, so it wins here too -- matching behaviour, not
  // the declaration.
  config.websocket.max_request_retries = get_or(ws, "max_request_retries", 20);
  config.websocket.retry_delay_seconds = get_or(ws, "retry_delay_seconds", 1.0);

  const YAML::Node portfolio = root["portfolio"];
  if (portfolio && portfolio["currencies"] && portfolio["currencies"].IsSequence()) {
    config.portfolio.currencies.clear();
    for (const auto& c : portfolio["currencies"]) {
      config.portfolio.currencies.push_back(c.as<std::string>());
    }
  }
  config.portfolio.position_refresh_interval_seconds =
      get_or(portfolio, "position_refresh_interval_seconds", 10);

  const YAML::Node zmq = root["zmq"];
  config.zmq.router_endpoint = get_or<std::string>(zmq, "router_endpoint", "tcp://*:5555");
  config.zmq.pub_endpoint = get_or<std::string>(zmq, "pub_endpoint", "tcp://*:5556");
  config.zmq.router_connect =
      get_or<std::string>(zmq, "router_connect", "tcp://localhost:5555");
  config.zmq.pub_connect =
      get_or<std::string>(zmq, "pub_connect", "tcp://localhost:5556");

  const YAML::Node db = root["database"];
  if (db && !db.IsNull()) {
    DatabaseConfig d;
    d.dsn = get_or<std::string>(db, "dsn", "postgresql://localhost:5432/axon");
    d.pool_min = get_or(db, "pool_min", 2);
    d.pool_max = get_or(db, "pool_max", 10);
    config.database = d;
  }

  const YAML::Node metrics = root["metrics"];
  config.metrics.enabled = get_or(metrics, "enabled", true);
  config.metrics.host = get_or<std::string>(metrics, "host", "0.0.0.0");
  config.metrics.port = get_or(metrics, "port", 9100);

  const YAML::Node logging = root["logging"];
  config.logging.file = get_or<std::string>(logging, "file", "");
  config.logging.level = get_or<std::string>(logging, "level", "info");
  config.logging.retention_days = get_or(logging, "retention_days", 30u);

  // C++-only section; absent from a Python-authored file, which is fine.
  const YAML::Node cpp = root["cpp"];
  config.runtime.rx_buffer_bytes =
      get_or<std::size_t>(cpp, "rx_buffer_bytes", 1u << 18);
  config.runtime.tx_buffer_bytes =
      get_or<std::size_t>(cpp, "tx_buffer_bytes", 1u << 16);
  config.runtime.max_message_bytes =
      get_or<std::size_t>(cpp, "max_message_bytes", 8u << 20);
  config.runtime.engine_core = get_or(cpp, "engine_core", -1);
  config.runtime.lock_memory = get_or(cpp, "lock_memory", false);
  config.runtime.order_pool_size =
      get_or<std::uint32_t>(cpp, "order_pool_size", 65536);
  config.runtime.verify_tls = get_or(cpp, "verify_tls", true);
  config.runtime.extra_ca_file = get_or<std::string>(cpp, "extra_ca_file", "");
  if (cpp && cpp["shm_strategies"] && cpp["shm_strategies"].IsSequence()) {
    for (const auto& n : cpp["shm_strategies"]) {
      config.runtime.shm_strategies.push_back(n.as<std::string>());
    }
  }
  config.runtime.shm_directory =
      get_or<std::string>(cpp, "shm_directory", "/dev/shm");
  config.runtime.shm_slots = get_or<std::uint32_t>(cpp, "shm_slots", 4096);

  // Under `cpp:` because the Python loader ignores that section; a top-level
  // `risk:` would make a shared config.yaml fail to load there.
  const YAML::Node risk = cpp ? cpp["risk"] : YAML::Node();
  config.risk.enabled = get_or(risk, "enabled", true);
  config.risk.defaults = read_limits(risk ? risk["defaults"] : YAML::Node());
  if (risk && risk["instruments"] && risk["instruments"].IsMap()) {
    for (const auto& entry : risk["instruments"]) {
      config.risk.instruments[entry.first.as<std::string>()] = read_limits(entry.second);
    }
  }
  config.risk.max_orders_per_strategy_per_second =
      get_or(risk, "max_orders_per_strategy_per_second", 0);
  config.risk.reference_price_max_age_seconds =
      get_or(risk, "reference_price_max_age_seconds", 60.0);
  config.risk.reference_refresh_seconds = get_or(risk, "reference_refresh_seconds", 5);
  config.risk.kill_switch_file = get_or<std::string>(risk, "kill_switch_file", "");
  config.risk.cancel_all_on_kill = get_or(risk, "cancel_all_on_kill", true);
  if (risk && risk["max_loss"] && !risk["max_loss"].IsNull()) {
    config.risk.max_loss = risk["max_loss"].as<double>();
    if (*config.risk.max_loss <= 0.0) {
      throw std::runtime_error("cpp.risk.max_loss must be positive: it is the loss, not the PnL");
    }
  }
  if (risk && risk["pnl_exclude_exchanges"] && risk["pnl_exclude_exchanges"].IsSequence()) {
    config.risk.pnl_exclude_exchanges.clear();
    for (const auto& e : risk["pnl_exclude_exchanges"]) {
      config.risk.pnl_exclude_exchanges.push_back(e.as<std::string>());
    }
  }
  config.risk.self_trade_prevention = get_or(risk, "self_trade_prevention", true);
  config.risk.exchange_down_halt_seconds = get_or(risk, "exchange_down_halt_seconds", 5.0);

  return config;
}

void apply_credentials_from_environment(Config& config) {
  for (auto& [name, exchange] : config.exchanges) {
    const std::string prefix = "AXON_" + upper(name) + "_";
    if (const char* v = env_or_null(prefix + "API_KEY")) {
      exchange.api_key = v;
    }
    if (const char* v = env_or_null(prefix + "API_SECRET")) {
      exchange.api_secret = v;
    }
    if (const char* v = env_or_null(prefix + "PASSPHRASE")) {
      exchange.passphrase = v;
    }
  }
}

}  // namespace axon
