// Logging for every Axon C++ service.
//
// NanoLog underneath: a log call stores its arguments in binary into a
// thread-local buffer (~10ns, no lock, no formatting) and a background thread
// compresses them to disk. Files are binary; read them with
//
//   nanolog_decompressor decompress logs/engine_2026-12-13.log
//
// Files are partitioned by local date ("logs/engine.log" writes
// logs/engine_YYYY-MM-DD.log, switching at local midnight) and only the last
// `retention_days` days are kept.
//
// Formats are printf-style and must be string literals:
//
//   AXON_LOG_INFO(log, "order %s filled %.8f @ %.2f", id.c_str(), qty, px);
//
// Pass std::string as .c_str(); std::string_view is not null-terminated, so
// pass it as "%.*s", static_cast<int>(sv.size()), sv.data(). A mismatch is a
// compile error (-Werror=format).
//
// RULE: still no logging inside the receive loop or between a decision and a
// send. Cheap is not free: every call takes buffer space and cache lines.

#pragma once

#include <array>  // NanoLogCpp17.h needs it and does not include it
#include <atomic>
#include <ctime>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "NanoLogCpp17.h"

namespace axon::log {

enum class Level : int { kTrace = 0, kDebug, kInfo, kWarn, kError, kCritical, kOff };

// trace / debug / info / warn (warning) / error (err) / critical / off.
// Throws std::invalid_argument otherwise.
Level parse_level(std::string_view name);
// "trace", "debug", "info", "warning", "error", "critical", "off".
const char* to_string(Level level) noexcept;

struct Options {
  Level level = Level::kInfo;
  // "logs/engine.log" writes logs/engine_YYYY-MM-DD.log. Empty discards
  // everything (there is no console output: NanoLog only writes files).
  std::string file_path;
  // Days of files to keep, today included. Older "<stem>_YYYY-MM-DD<ext>"
  // files are deleted at startup and at each midnight switch. 0 keeps all.
  unsigned retention_days = 30;
};

// Safe to call again: loggers already handed out keep working and follow the
// new level and file. Throws if the file cannot be opened.
void init(const Options& options);

// Waits until everything logged so far is on disk.
void flush();

// Flushes, and stops the midnight file switch. Logging afterwards still
// works, into the current file.
void shutdown();

// The dated file being written now, empty when output is discarded.
std::string current_file();

namespace detail {

inline std::atomic<int> g_level{static_cast<int>(Level::kInfo)};

inline bool enabled(Level level) noexcept {
  return static_cast<int>(level) >= g_level.load(std::memory_order_relaxed);
}

// Test hook: receives every line logged through one logger, formatted.
class Capture {
 public:
  virtual ~Capture() = default;
  virtual void write(Level level, std::string_view message) = 0;
};

struct LoggerState {
  std::string name;
  std::atomic<Capture*> capture{nullptr};
  std::atomic<int> capture_level{static_cast<int>(Level::kTrace)};
};

// Switches to the file for the local date of `now`, as the midnight timer
// does, and applies retention. For tests.
void rotate_for(std::time_t now);

}  // namespace detail

// A named source of log lines. Cheap to copy; lines carry "[name]".
class Logger {
 public:
  // The "default" logger.
  Logger();
  explicit Logger(std::shared_ptr<detail::LoggerState> state) : state_(std::move(state)) {}

  const char* name() const noexcept { return state_->name.c_str(); }

  bool capturing() const noexcept {
    return state_->capture.load(std::memory_order_acquire) != nullptr;
  }

  // Formats and hands the line to the installed capture, if any. Only
  // reached when capturing() is true, i.e. in tests.
  void capture(Level level, const char* format, ...) const
      __attribute__((format(printf, 3, 4)));

 private:
  std::shared_ptr<detail::LoggerState> state_;
};

// One logger per name, created on first use and kept for the process.
Logger get_logger(std::string_view name);

// Test helper: a logger of its own whose lines are kept in memory as
// "<level> <message>", e.g. "warning venue went quiet". Lines are captured
// whatever the global level is.
class CaptureSink {
 public:
  explicit CaptureSink(std::string name = "test");
  ~CaptureSink();
  CaptureSink(const CaptureSink&) = delete;
  CaptureSink& operator=(const CaptureSink&) = delete;

  Logger logger() const { return Logger(state_); }
  std::vector<std::string> lines() const;

 private:
  class Impl;
  std::shared_ptr<detail::LoggerState> state_;
  std::unique_ptr<Impl> impl_;
};

}  // namespace axon::log

// Internal. `tag` lets trace and critical keep their names in a file that
// only knows NanoLog's four severities (DEBUG, NOTICE, WARNING, ERROR).
//
// Arguments are evaluated once on the normal path; with a capture installed
// (tests only) they are evaluated a second time for the capture, so keep them
// free of side effects.
#define AXON_LOG_AT_(lvl, severity, tag, logger, fmt, ...)                         \
  do {                                                                            \
    const ::axon::log::Logger& axon_log_logger_ = (logger);                       \
    if (::axon::log::detail::enabled(lvl)) {                                      \
      NANO_LOG(severity, tag "[%s] " fmt, axon_log_logger_.name(), ##__VA_ARGS__); \
    }                                                                             \
    if (__builtin_expect(axon_log_logger_.capturing(), 0)) {                      \
      axon_log_logger_.capture(lvl, fmt, ##__VA_ARGS__);                          \
    }                                                                             \
  } while (0)

#define AXON_LOG_TRACE(logger, fmt, ...) \
  AXON_LOG_AT_(::axon::log::Level::kTrace, DEBUG, "TRACE ", logger, fmt, ##__VA_ARGS__)
#define AXON_LOG_DEBUG(logger, fmt, ...) \
  AXON_LOG_AT_(::axon::log::Level::kDebug, DEBUG, "", logger, fmt, ##__VA_ARGS__)
#define AXON_LOG_INFO(logger, fmt, ...) \
  AXON_LOG_AT_(::axon::log::Level::kInfo, NOTICE, "", logger, fmt, ##__VA_ARGS__)
#define AXON_LOG_WARN(logger, fmt, ...) \
  AXON_LOG_AT_(::axon::log::Level::kWarn, WARNING, "", logger, fmt, ##__VA_ARGS__)
#define AXON_LOG_ERROR(logger, fmt, ...) \
  AXON_LOG_AT_(::axon::log::Level::kError, ERROR, "", logger, fmt, ##__VA_ARGS__)
#define AXON_LOG_CRITICAL(logger, fmt, ...) \
  AXON_LOG_AT_(::axon::log::Level::kCritical, ERROR, "CRITICAL ", logger, fmt, ##__VA_ARGS__)
