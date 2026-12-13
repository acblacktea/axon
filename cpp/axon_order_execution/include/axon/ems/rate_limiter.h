// The exchange's own request limits, counted on our side of the wire: the
// shared counting. Each exchange's rules -- which windows a request lands in,
// and their sizes -- are in exchanges/<exchange>/<exchange>_rate_limit.h.
//
// Every exchange caps how many requests an account may send, and each counts
// differently -- Binance per account with cancels on a separate weight
// budget, Bitget and Bybit per operation, OKX per instrument. So the counting
// (sliding windows, headroom, the throttle pause) is shared in RateLimiter<>,
// and each exchange only says which windows a request lands in.
//
// Two sources, the stricter one wins: our own count of what we sent, and what
// the exchange reports on its replies, when it reports anything.
//
// New orders and amends stop at a headroom below the limit; cancels may use
// it all -- a kill switch that cannot cancel is no kill switch.
//
// Hot path: no allocation and no lookup by exchange name. Windows are fixed
// rings sized at construction; the one exception is OKX's per-instrument
// windows, created the first time an instrument is seen.
//
// Single-threaded, like the EMS that owns it.

#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "axon/config.h"

namespace axon::ems {

enum class RequestKind : std::uint8_t { kPlace = 0, kCancel = 1, kModify = 2 };

// What one reply said about the account's usage. `scope` is the exchange's
// own label for which budget a figure belongs to (see each limiter below).
struct RateLimitFeedback {
  struct Usage {
    double window_seconds = 0.0;
    int used = 0;
    int limit = 0;
    int scope = 0;
  };
  std::vector<Usage> usage;
  // The exchange said we are over: stop sending until `retry_after_seconds`
  // from now (0 = the exchange did not say; a default pause applies).
  bool throttled = false;
  double retry_after_seconds = 0.0;
};

// One sliding window: the send times inside it, in a ring allocated once.
class Window {
 public:
  Window(double seconds, int limit)
      : seconds_(seconds), limit_(limit), ring_(static_cast<std::size_t>(std::max(limit, 1))) {}

  int used(double now) noexcept {
    while (size_ > 0 && now - ring_[head_] >= seconds_) {
      head_ = (head_ + 1) % ring_.size();
      --size_;
    }
    int n = static_cast<int>(size_);
    if (reported_at_ >= 0.0 && now - reported_at_ < seconds_) n = std::max(n, reported_used_);
    return n;
  }

  // Refused at `share` of the limit (the headroom for new orders, 1 for cancels).
  bool full(double now, double share) noexcept {
    return used(now) >= static_cast<int>(std::floor(limit_ * share));
  }

  void add(double now) noexcept {
    used(now);  // expire first
    if (size_ == ring_.size()) {  // at capacity: drop the oldest
      head_ = (head_ + 1) % ring_.size();
      --size_;
    }
    ring_[(head_ + size_) % ring_.size()] = now;
    ++size_;
  }

  // The exchange's own count for this window, trusted for one window length.
  void report(int count, int cap, double now) {
    reported_used_ = count;
    reported_at_ = now;
    if (cap > 0 && cap != limit_) set_limit(cap);
  }

  double seconds() const noexcept { return seconds_; }
  int limit() const noexcept { return limit_; }

 private:
  // Rare -- a configured or reported limit -- so it may reallocate.
  void set_limit(int cap) {
    if (static_cast<std::size_t>(cap) > ring_.size()) {
      std::vector<double> grown(static_cast<std::size_t>(cap));
      for (std::size_t i = 0; i < size_; ++i) grown[i] = ring_[(head_ + i) % ring_.size()];
      ring_ = std::move(grown);
      head_ = 0;
    }
    limit_ = cap;
  }

  double seconds_;
  int limit_;
  std::vector<double> ring_;
  std::size_t head_ = 0;
  std::size_t size_ = 0;
  int reported_used_ = 0;
  double reported_at_ = -1.0;
};

// The shared counting. `Derived` provides:
//   template <class F> bool visit(RequestKind, std::string_view symbol, F&& f)
//       calls f(Window&) for every window the request counts against, and
//       stops (returning true) as soon as f returns true;
//   template <class F> void visit_all(F&& f)
//   void apply(const RateLimitFeedback::Usage&, double now)
//       maps an exchange-reported figure onto its window, if any.
template <typename Derived>
class RateLimiter {
 public:
  // nullopt if the request may go out now; otherwise why not. The reason is
  // only formatted on a refusal.
  std::optional<std::string> check(RequestKind kind, std::string_view symbol, double now) {
    if (now < paused_until_) {
      return "the exchange throttled this account; paused for another " +
             std::to_string(paused_until_ - now) + "s";
    }
    const double share = kind == RequestKind::kCancel ? 1.0 : headroom_;
    Window* hit = nullptr;
    auto test = [&](Window& w) {
      if (w.full(now, share)) hit = &w;
      return hit != nullptr;
    };
    if (!self().visit(kind, symbol, test)) {
      for (auto& w : account_) {
        if (test(w)) break;
      }
    }
    if (hit == nullptr) return std::nullopt;
    return std::to_string(hit->used(now)) + " requests in the last " +
           std::to_string(static_cast<int>(hit->seconds())) + "s against a limit of " +
           std::to_string(hit->limit()) +
           (kind == RequestKind::kCancel ? "" : " (new orders stop at the headroom)");
  }

  void record(RequestKind kind, std::string_view symbol, double now) {
    self().visit(kind, symbol, [&](Window& w) {
      w.add(now);
      return false;
    });
    for (auto& w : account_) w.add(now);
  }

  void observe(const RateLimitFeedback& feedback, double now) {
    for (const auto& u : feedback.usage) self().apply(u, now);
    if (feedback.throttled) {
      const double pause = feedback.retry_after_seconds > 0.0 ? feedback.retry_after_seconds : 1.0;
      paused_until_ = std::max(paused_until_, now + pause);
    }
  }

  // The busiest window, as a fraction of its limit. For metrics.
  double utilisation(double now) {
    double worst = 0.0;
    auto measure = [&](Window& w) {
      if (w.limit() > 0) worst = std::max(worst, static_cast<double>(w.used(now)) / w.limit());
    };
    self().visit_all(measure);
    for (auto& w : account_) measure(w);
    return worst;
  }

  // Extra account-wide windows from the config, counted on every request on
  // top of the exchange's own rules. For an account with a tighter tier.
  void configure(const std::vector<RateLimitRule>& rules) {
    account_.clear();
    for (const auto& r : rules) account_.emplace_back(r.window_seconds, r.limit);
  }

  bool paused(double now) const noexcept { return now < paused_until_; }

 protected:
  double headroom_ = 0.8;

 private:
  Derived& self() noexcept { return static_cast<Derived&>(*this); }
  std::vector<Window> account_;
  double paused_until_ = 0.0;
};

// Calls f on each window in `ws` until one returns true.
template <typename F, typename... W>
bool visit_each(F& f, W&... ws) {
  return (f(ws) || ...);
}

// One window per operation -- place, cancel, modify -- each its own budget.
// The shape Bitget's and Bybit's limits take; a reported figure's scope is
// the RequestKind it belongs to.
class PerOperationRateLimiter : public RateLimiter<PerOperationRateLimiter> {
 public:
  PerOperationRateLimiter(double seconds, int limit)
      : ops_{Window{seconds, limit}, Window{seconds, limit}, Window{seconds, limit}} {}

  template <typename F>
  bool visit(RequestKind kind, std::string_view, F&& f) {
    return f(ops_[static_cast<std::size_t>(kind)]);
  }
  template <typename F>
  void visit_all(F&& f) {
    for (auto& w : ops_) f(w);
  }
  void apply(const RateLimitFeedback::Usage& u, double now) {
    if (u.scope >= 0 && u.scope < 3) ops_[static_cast<std::size_t>(u.scope)].report(u.used, u.limit, now);
  }

 private:
  std::array<Window, 3> ops_;
};

}  // namespace axon::ems
