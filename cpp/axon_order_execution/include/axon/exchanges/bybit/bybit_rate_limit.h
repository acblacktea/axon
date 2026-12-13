// Bybit's request limits: which windows each order-entry request counts
// against. The counting itself is ems/rate_limiter.h.
#pragma once

#include <string_view>

#include "axon/ems/rate_limiter.h"

namespace axon::exchanges::bybit {

using ems::RateLimitFeedback;
using ems::RateLimiter;
using ems::RequestKind;
using ems::Window;

// order.create, order.amend and order.cancel: 10 per second each, per UID
// on the default tier. Every reply reports the quota of the operation it
// answers, which replaces this figure (scope = RequestKind).
class BybitRateLimiter : public ems::PerOperationRateLimiter {
 public:
  BybitRateLimiter() : PerOperationRateLimiter(1.0, 10) {}
};

}  // namespace axon::exchanges::bybit
