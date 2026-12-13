// Binance's request limits: which windows each order-entry request counts
// against. The counting itself is ems/rate_limiter.h.
#pragma once

#include <string_view>

#include "axon/ems/rate_limiter.h"

namespace axon::exchanges::binance {

using ems::RateLimitFeedback;
using ems::RateLimiter;
using ems::RequestKind;
using ems::Window;

// Binance USDT-M: place and modify count against the account's ORDERS
// budget (300 / 10s, 1200 / 1min). Cancel does not; it, like modify, costs
// one unit of the IP's REQUEST_WEIGHT (2400 / 1min). Every reply reports all
// three counters.
class BinanceRateLimiter : public RateLimiter<BinanceRateLimiter> {
 public:
  enum Scope { kOrders = 0, kWeight = 1 };

  template <typename F>
  bool visit(RequestKind kind, std::string_view, F&& f) {
    switch (kind) {
      case RequestKind::kPlace:
        return ems::visit_each(f, orders_10s_, orders_1m_);
      case RequestKind::kModify:
        return ems::visit_each(f, orders_10s_, orders_1m_, weight_1m_);
      case RequestKind::kCancel:
        return ems::visit_each(f, weight_1m_);
    }
    return false;
  }
  template <typename F>
  void visit_all(F&& f) {
    f(orders_10s_);
    f(orders_1m_);
    f(weight_1m_);
  }
  void apply(const RateLimitFeedback::Usage& u, double now) {
    if (u.scope == kWeight) {
      if (u.window_seconds == weight_1m_.seconds()) weight_1m_.report(u.used, u.limit, now);
    } else if (u.window_seconds == orders_10s_.seconds()) {
      orders_10s_.report(u.used, u.limit, now);
    } else if (u.window_seconds == orders_1m_.seconds()) {
      orders_1m_.report(u.used, u.limit, now);
    }
  }

 private:
  Window orders_10s_{10.0, 300};
  Window orders_1m_{60.0, 1200};
  Window weight_1m_{60.0, 2400};
};

}  // namespace axon::exchanges::binance
