#include "axon/ems/ems_service.h"

#include "axon/core/clock.h"
#include "axon/ems/exchange_ops.h"
#include "axon/util/logging.h"
#include "axon/util/metrics.h"

namespace axon::ems {
namespace {

auto& log() {
  static auto logger = util::get_logger("ems");
  return logger;
}

double now_seconds() {
  return static_cast<double>(core::monotonic_ns()) / 1e9;
}

std::string pending_key(const std::string& exchange, std::int64_t id) {
  return exchange + ":" + std::to_string(id);
}

}  // namespace


EmsService::EmsService(const Config& config, net::HttpClient* http)
    : config_(config), http_(http), exchanges_(std::make_unique<ExchangeState>()) {
  for (const auto& [name, exchange_config] : config_.exchanges) {
    if (const ExchangeOps* ops = ops_for(name); ops != nullptr) {
      if (ops->configure != nullptr) ops->configure(*exchanges_, exchange_config);
      ops->rate_limits->configure(*exchanges_, exchange_config.rate_limits);
    }
    if (const ExchangeOps* ops = ops_for(name);
        ops != nullptr && ops->load_reference != nullptr && http_ != nullptr) {
      reference_loaders_.push_back({ops, &exchange_config});
    }
  }
  load_reference();
}

void EmsService::load_reference() {
  if (reference_loaders_.empty()) {
    return;
  }
  const double now = now_seconds();
  for (const auto& loader : reference_loaders_) {
    loader.ops->load_reference(*exchanges_, *loader.config, *http_, now);
  }
}

bool EmsService::reference_ready(const std::string& exchange) const {
  if (exchange == "okx") {
    return exchanges_->okx.instrument_count() > 0;
  }
  return true;
}

EmsService::~EmsService() = default;

void EmsService::register_session(const std::string& exchange,
                                  oms::ExchangeSession* session) {
  // Loud at startup rather than at the first order. A session can be perfectly
  // live for an exchange this build cannot construct a request for, and that
  // combination used to surface as "order entry is unavailable: session is
  // live" -- a message that contradicts itself.
  if (ops_for(exchange) == nullptr) {
    AXON_LOG_ERROR(log(), "no order-entry implementation for exchange '%s'",
                   exchange.c_str());
  }
  sessions_[exchange] = session;
}

void EmsService::register_trade_session(const std::string& exchange,
                                        oms::ExchangeSession* session) {
  trade_sessions_[exchange] = session;
}

oms::ExchangeSession* EmsService::ws_entry_session(const std::string& exchange,
                                               const ExchangeOps& ops) const {
  const auto& from = ops.own_trade_connection ? trade_sessions_ : sessions_;
  const auto it = from.find(exchange);
  return (it != from.end() && it->second != nullptr && it->second->live())
             ? it->second
             : nullptr;
}

std::string EmsService::order_entry_unavailable(const std::string& exchange,
                                                const ExchangeOps& ops) const {
  // Reads the same map ws_entry_session just tried, because both are told
  // which one by the same field rather than each working it out.
  const auto& from = ops.own_trade_connection ? trade_sessions_ : sessions_;
  const auto it = from.find(exchange);
  if (it == from.end() || it->second == nullptr) {
    return "no order-entry session for " + exchange;
  }
  // Naming the state is the difference between "the exchange is down" and "this
  // build never connected", which are diagnosed completely differently.
  return exchange + " order entry is unavailable: session is " +
         oms::to_string(it->second->state());
}

const ExchangeConfig* EmsService::exchange_config(const std::string& name) const {
  const auto it = config_.exchanges.find(name);
  return it == config_.exchanges.end() ? nullptr : &it->second;
}

bool EmsService::rate_limited(const std::string& exchange, const ExchangeOps& ops,
                              RequestKind kind, std::string_view symbol, std::string& why) {
  const auto refused = ops.rate_limits->check(*exchanges_, kind, symbol, now_seconds());
  if (!refused.has_value()) {
    return false;
  }
  util::get_metrics().inc_order_place_failure(exchange, "rate_limit");
  why = "exchange rate limit: " + *refused;
  return true;
}

double EmsService::rate_limit_utilisation(const std::string& exchange) {
  const ExchangeOps* ops = ops_for(exchange);
  return ops == nullptr ? 0.0 : ops->rate_limits->utilisation(*exchanges_, now_seconds());
}

// ---------------------------------------------------------------------------
void EmsService::place_order(const std::string& exchange,
                             const models::OrderRequest& request,
                             OrderCallback callback) {
  if (const auto invalid = request.validate(); invalid.has_value()) {
    // Rejected locally, before it costs a round trip.
    callback(OrderResult{false, std::nullopt, *invalid});
    return;
  }

  const ExchangeOps* ops = ops_for(exchange);
  if (ops == nullptr) {
    callback(OrderResult{false, std::nullopt,
                         "no order-entry implementation for " + exchange});
    return;
  }

  // Idempotency. A strategy that resubmits after a timeout carries the same
  // internal_order_id, and the first attempt may be live; refusing here is
  // what stops one intent becoming two orders.
  const std::string key = exchange + ":" + request.internal_order_id;
  if (submitted_.count(key) != 0) {
    util::get_metrics().inc_order_place_failure(exchange, "duplicate");
    callback(OrderResult{false, std::nullopt,
                         "duplicate internal_order_id " + request.internal_order_id +
                             ": an order with this id was already sent; confirm "
                             "its state before resubmitting"});
    return;
  }

  if (std::string why;
      rate_limited(exchange, *ops, RequestKind::kPlace, request.instrument, why)) {
    callback(OrderResult{false, std::nullopt, why});
    return;
  }

  if (risk_ != nullptr) {
    if (const auto refused = risk_->check_new_order(exchange, request, now_seconds())) {
      util::get_metrics().inc_order_place_failure(exchange, "risk_" + refused->code);
      AXON_LOG_WARN(log(), "[%s] risk refused %s %s: %s", exchange.c_str(),
                    request.internal_order_id.c_str(), request.instrument.c_str(),
                    refused->message.c_str());
      callback(OrderResult{false, std::nullopt, "risk: " + refused->message});
      return;
    }
  }

  if (place_via_websocket(exchange, *ops, request, callback)) {
    ops->rate_limits->record(*exchanges_, RequestKind::kPlace, request.instrument, now_seconds());
    remember_submission(key);
    if (risk_ != nullptr) {
      // Counted from the moment it leaves, not from the ack: a burst sent
      // before the first ack must still add up against the position limit.
      risk_->on_order_sent(exchange, request, now_seconds());
    }
    return;
  }
  // There is no second way to place an order. An exchange whose session is not
  // live cannot trade, and saying so immediately beats queueing an order
  // against a connection that may be minutes from coming back -- by which
  // point the price the strategy decided on is long gone.
  callback(
      OrderResult{false, std::nullopt, order_entry_unavailable(exchange, *ops)});
}

bool EmsService::place_via_websocket(const std::string& exchange,
                                     const ExchangeOps& ops,
                                     const models::OrderRequest& request,
                                     const OrderCallback& callback) {
  oms::ExchangeSession* session = ws_entry_session(exchange, ops);
  if (session == nullptr) {
    util::get_metrics().inc_ems_request_error(exchange, "place_order",
                                              "session_down");
    return false;
  }

  char buf[kMaxRequestBytes];

  const BuildContext ctx{exchanges_.get(), exchange_config(exchange),
                         core::wall_clock_ns() / 1'000'000LL};
  std::int64_t id = 0;
  const std::size_t n = ops.build_place(buf, sizeof(buf), request, ctx, id);
  if (n == 0) {
    // Could not be built -- too long, or a label Binance cannot sign as sent.
    // There is no other encoding to fall back to, so this becomes a rejection.
    return false;
  }

  Pending pending;
  pending.is_place = true;
  pending.exchange = exchange;
  pending.order_callback = callback;
  pending.request = request;
  pending.deadline =
      now_seconds() + static_cast<double>(config_.websocket.request_timeout_seconds);
  pending_[pending_key(exchange, id)] = std::move(pending);

  if (!session->send_raw(std::string_view(buf, n))) {
    // The send buffer is full. Drop the pending entry WITHOUT calling its
    // callback -- the caller still owns it and reports the failure.
    pending_.erase(pending_key(exchange, id));
    return false;
  }
  return true;
}

bool EmsService::cancel_via_websocket(const std::string& exchange,
                                      const ExchangeOps& ops,
                                      const std::string& order_id,
                                      const std::string& symbol,
                                      const BoolCallback& callback) {
  oms::ExchangeSession* session = ws_entry_session(exchange, ops);
  if (session == nullptr) {
    return false;
  }
  if (ops.needs_symbol && symbol.empty()) {
    return false;
  }

  char buf[kMaxRequestBytes];
  const BuildContext ctx{exchanges_.get(), exchange_config(exchange),
                         core::wall_clock_ns() / 1'000'000LL};
  std::int64_t id = 0;
  const std::size_t n =
      ops.build_cancel(buf, sizeof(buf), symbol, order_id, ctx, id);
  if (n == 0) {
    return false;
  }

  Pending pending;
  pending.exchange = exchange;
  pending.bool_callback = callback;
  pending.deadline =
      now_seconds() + static_cast<double>(config_.websocket.request_timeout_seconds);
  pending_[pending_key(exchange, id)] = std::move(pending);

  if (!session->send_raw(std::string_view(buf, n))) {
    pending_.erase(pending_key(exchange, id));
    return false;
  }
  return true;
}

bool EmsService::modify_via_websocket(const std::string& exchange,
                                      const ExchangeOps& ops,
                                      const models::Order& existing,
                                      std::optional<core::Qty> amount,
                                      std::optional<core::Price> price,
                                      const OrderCallback& callback) {
  oms::ExchangeSession* session = ws_entry_session(exchange, ops);
  if (session == nullptr) {
    return false;
  }

  char buf[kMaxRequestBytes];
  const BuildContext ctx{exchanges_.get(), exchange_config(exchange),
                         core::wall_clock_ns() / 1'000'000LL};
  std::int64_t id = 0;
  const std::size_t n =
      ops.build_modify(buf, sizeof(buf), existing, amount, price, ctx, id);
  if (n == 0) {
    return false;
  }

  Pending pending;
  pending.exchange = exchange;
  pending.order_callback = callback;
  pending.deadline =
      now_seconds() + static_cast<double>(config_.websocket.request_timeout_seconds);
  pending_[pending_key(exchange, id)] = std::move(pending);

  if (!session->send_raw(std::string_view(buf, n))) {
    pending_.erase(pending_key(exchange, id));
    return false;
  }
  return true;
}

// ---------------------------------------------------------------------------
void EmsService::cancel_order(const std::string& exchange,
                              const std::string& order_id, BoolCallback callback) {
  const ExchangeOps* ops = ops_for(exchange);
  if (ops == nullptr) {
    callback(false, "no order-entry implementation for " + exchange);
    return;
  }

  // Most exchanges need the symbol, and a strategy only holds an id.
  std::string symbol;
  if (ops->needs_symbol && lookup_) {
    if (const auto order = lookup_(order_id); order.has_value()) {
      symbol = order->instrument;
    }
  }
  if (ops->needs_symbol && symbol.empty()) {
    callback(false, "order " + order_id +
                        " is not known locally, so its symbol cannot be "
                        "resolved for cancellation");
    return;
  }

  if (std::string why; rate_limited(exchange, *ops, RequestKind::kCancel, symbol, why)) {
    callback(false, why);
    return;
  }

  if (cancel_via_websocket(exchange, *ops, order_id, symbol, callback)) {
    ops->rate_limits->record(*exchanges_, RequestKind::kCancel, symbol, now_seconds());
    return;
  }
  callback(false, order_entry_unavailable(exchange, *ops));
}

void EmsService::modify_order(const std::string& exchange,
                              const std::string& order_id,
                              std::optional<core::Qty> amount,
                              std::optional<core::Price> price,
                              OrderCallback callback) {
  const ExchangeOps* ops = ops_for(exchange);
  if (ops == nullptr) {
    callback(OrderResult{false, std::nullopt,
                         "no order-entry implementation for " + exchange});
    return;
  }

  models::Order existing;
  if (!ops->needs_symbol) {
    // Deribit amends by order id alone, so nothing HAS to be looked up -- but
    // the risk check needs the order's instrument, side and size, so use the
    // local copy when there is one.
    existing.order_id = order_id;
    if (lookup_) {
      if (auto found = lookup_(order_id); found.has_value()) {
        existing = std::move(*found);
      }
    }
  } else {
    std::optional<models::Order> found;
    if (lookup_) {
      found = lookup_(order_id);
    }
    if (!found.has_value()) {
      callback(OrderResult{false, std::nullopt,
                           "order " + order_id +
                               " is not known locally, so it cannot be amended"});
      return;
    }
    existing = std::move(*found);
  }

  if (std::string why;
      rate_limited(exchange, *ops, RequestKind::kModify, existing.instrument, why)) {
    callback(OrderResult{false, std::nullopt, why});
    return;
  }

  if (risk_ != nullptr) {
    if (const auto refused =
            risk_->check_modify(exchange, existing, amount, price, now_seconds())) {
      util::get_metrics().inc_order_place_failure(exchange, "risk_" + refused->code);
      AXON_LOG_WARN(log(), "[%s] risk refused amend of %s: %s", exchange.c_str(),
                    order_id.c_str(), refused->message.c_str());
      callback(OrderResult{false, std::nullopt, "risk: " + refused->message});
      return;
    }
  }

  if (modify_via_websocket(exchange, *ops, existing, amount, price, callback)) {
    ops->rate_limits->record(*exchanges_, RequestKind::kModify, existing.instrument,
                             now_seconds());
    return;
  }
  callback(
      OrderResult{false, std::nullopt, order_entry_unavailable(exchange, *ops)});
}

// ---------------------------------------------------------------------------
void EmsService::on_rpc_reply(const std::string& exchange, std::int64_t id,
                              bool success, std::string_view payload,
                              std::string_view error) {
  // Every reply, ours or not, success or error, may carry the exchange's view
  // of the account's usage -- and a throttle must be heard even when the
  // request it answers has already timed out.
  if (const ExchangeOps* ops = ops_for(exchange);
      ops != nullptr && ops->read_rate_limits != nullptr) {
    RateLimitFeedback feedback;
    ops->read_rate_limits(payload, *exchanges_, core::wall_clock_ns() / 1'000'000LL,
                          feedback);
    if (!feedback.usage.empty() || feedback.throttled) {
      ops->rate_limits->observe(*exchanges_, feedback, now_seconds());
    }
    if (feedback.throttled) {
      util::get_metrics().inc_order_place_failure(exchange, "exchange_throttled");
      if (feedback.retry_after_seconds > 0.0) {
        AXON_LOG_ERROR(log(), "[%s] the exchange throttled this account; order entry "
                              "paused for %.1fs",
                       exchange.c_str(), feedback.retry_after_seconds);
      } else {
        AXON_LOG_ERROR(log(), "[%s] the exchange throttled this account without saying "
                              "for how long; order entry briefly paused",
                       exchange.c_str());
      }
    }
  }

  auto node = pending_.extract(pending_key(exchange, id));
  if (node.empty()) {
    return;  // not ours
  }
  Pending& pending = node.mapped();

  if (pending.bool_callback) {
    pending.bool_callback(success, std::string(error));
    return;
  }
  if (!pending.order_callback) {
    return;
  }

  if (!success) {
    util::get_metrics().inc_order_place_failure(exchange, "exchange_error");
    if (pending.is_place) {
      // A definite no: nothing is live, so the same id may be retried.
      const std::string key = exchange + ":" + pending.request.internal_order_id;
      submitted_.erase(key);
      if (risk_ != nullptr) {
        risk_->on_order_rejected(exchange, pending.request);
      }
    }
    pending.order_callback(OrderResult{false, std::nullopt, std::string(error)});
    return;
  }

  const ExchangeOps* ops = ops_for(exchange);
  if (ops == nullptr) {
    // Unreachable in practice -- nothing can be in flight for an exchange with no
    // ops -- but a reply that matched a pending entry must always answer it.
    pending.order_callback(
        OrderResult{false, std::nullopt, "no order-entry implementation for " + exchange});
    return;
  }
  pending.order_callback(ops->interpret_reply(payload, pending.request, *exchanges_));
}

void EmsService::remember_submission(const std::string& key) {
  if (!submitted_.insert(key).second) {
    return;
  }
  submitted_order_.push_back(key);
  while (submitted_order_.size() > kMaxRememberedSubmissions) {
    submitted_.erase(submitted_order_.front());
    submitted_order_.pop_front();
  }
}

void EmsService::poll() {
  load_reference();
  if (pending_.empty()) {
    return;
  }
  const double now = now_seconds();
  for (auto it = pending_.begin(); it != pending_.end();) {
    if (now <= it->second.deadline) {
      ++it;
      continue;
    }
    // A reply that never came. Answering with a timeout beats leaving a
    // strategy blocked forever on a request the exchange silently dropped.
    AXON_LOG_WARN(log(), "request %s timed out", it->first.c_str());
    util::get_metrics().inc_order_place_failure(it->second.exchange, "timeout");
    if (it->second.order_callback) {
      // Sent, unanswered: the exchange may well have acted on it. Unknown, not
      // failed -- and the id stays remembered so a blind retry is refused.
      OrderResult unknown{false, std::nullopt, "the exchange did not reply in time"};
      unknown.outcome_unknown = true;
      it->second.order_callback(unknown);
    } else if (it->second.bool_callback) {
      it->second.bool_callback(false, "the exchange did not reply in time");
    }
    it = pending_.erase(it);
  }
}

}  // namespace axon::ems
