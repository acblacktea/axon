// Deribit's request limits: which windows each order-entry request counts
// against. The counting itself is ems/rate_limiter.h.
#pragma once

#include <string_view>

#include "axon/ems/rate_limiter.h"

namespace axon::exchanges::deribit {

using ems::RateLimitFeedback;
using ems::RateLimiter;
using ems::RequestKind;
using ems::Window;

// Deribit: one credit pool for everything, refilled at 5 requests a second
// on the default tier. Reports no usage, only the refusal.
class DeribitRateLimiter : public RateLimiter<DeribitRateLimiter> {
 public:
  template <typename F>
  bool visit(RequestKind, std::string_view, F&& f) {
    return f(all_);
  }
  template <typename F>
  void visit_all(F&& f) {
    f(all_);
  }
  void apply(const RateLimitFeedback::Usage&, double) {}

 private:
  Window all_{1.0, 5};
};

}  // namespace axon::exchanges::deribit
