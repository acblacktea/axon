// OKX's request limits: which windows each order-entry request counts
// against. The counting itself is ems/rate_limiter.h.
#pragma once

#include <string_view>
#include <array>
#include <functional>
#include <map>
#include <string>

#include "axon/ems/rate_limiter.h"

namespace axon::exchanges::okx {

using ems::RateLimitFeedback;
using ems::RateLimiter;
using ems::RequestKind;
using ems::Window;

// OKX: place, cancel and amend each 60 per 2s PER INSTRUMENT, plus 1000 new
// and amended orders per 2s across the sub-account. OKX reports no usage.
class OkxRateLimiter : public RateLimiter<OkxRateLimiter> {
 public:
  template <typename F>
  bool visit(RequestKind kind, std::string_view symbol, F&& f) {
    auto it = per_instrument_.find(symbol);
    if (it == per_instrument_.end()) {
      // First request for this instrument: the one allocation.
      it = per_instrument_
               .emplace(std::string(symbol),
                        std::array<Window, 3>{Window{2.0, 60}, Window{2.0, 60}, Window{2.0, 60}})
               .first;
    }
    if (f(it->second[static_cast<std::size_t>(kind)])) return true;
    return kind != RequestKind::kCancel && f(account_orders_);
  }
  template <typename F>
  void visit_all(F&& f) {
    for (auto& [symbol, ws] : per_instrument_)
      for (auto& w : ws) f(w);
    f(account_orders_);
  }
  void apply(const RateLimitFeedback::Usage&, double) {}

 private:
  std::map<std::string, std::array<Window, 3>, std::less<>> per_instrument_;
  Window account_orders_{2.0, 1000};
};

}  // namespace axon::exchanges::okx
