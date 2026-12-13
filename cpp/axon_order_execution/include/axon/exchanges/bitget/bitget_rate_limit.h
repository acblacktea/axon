// Bitget's request limits: which windows each order-entry request counts
// against. The counting itself is ems/rate_limiter.h.
#pragma once

#include <string_view>

#include "axon/ems/rate_limiter.h"

namespace axon::exchanges::bitget {

using ems::RateLimitFeedback;
using ems::RateLimiter;
using ems::RequestKind;
using ems::Window;

// Place, cancel and modify: 10 per second each, per UID.
class BitgetRateLimiter : public ems::PerOperationRateLimiter {
 public:
  BitgetRateLimiter() : PerOperationRateLimiter(1.0, 10) {}
};

}  // namespace axon::exchanges::bitget
