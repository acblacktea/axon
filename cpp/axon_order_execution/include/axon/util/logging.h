// Logging.
//
// A thin facade over axon/log/log.h, the logging layer shared by every Axon
// C++ service: NanoLog underneath, which copies binary arguments into a
// thread-local buffer on the calling thread (~10ns) and compresses them to a
// daily, binary file on a background thread. Read the files with
//
//   nanolog_decompressor decompress logs/engine_YYYY-MM-DD.log
//
// Formats are printf-style string literals (see axon/log/log.h). There is no
// console output: anything a person must see at startup goes to stderr too.
//
// RULE: no logging inside the receive loop or between a decision and a send.
// Log the decision after the order is on the wire, not before.

#pragma once

#include <string>
#include <string_view>

#include "axon/log/log.h"

namespace axon::util {

using LogLevel = axon::log::Level;

struct LoggingOptions {
  LogLevel level = LogLevel::kInfo;
  // Daily file: "logs/engine.log" writes logs/engine_YYYY-MM-DD.log, a new
  // file at local midnight. Empty discards all output.
  std::string file_path;
  // Days of files to keep, today included; older ones are deleted at startup
  // and at each rollover. 0 keeps everything.
  unsigned retention_days = 30;
};

// Parses trace / debug / info / warn / error / critical; throws otherwise.
inline LogLevel parse_log_level(std::string_view name) { return axon::log::parse_level(name); }

// Safe to call again: loggers already handed out follow the new file/level.
inline void init_logging(const LoggingOptions& options) {
  axon::log::init({options.level, options.file_path, options.retention_days});
}

// Named logger, one per subsystem, matching get_logger(__name__) in the Python.
inline axon::log::Logger get_logger(std::string_view name) { return axon::log::get_logger(name); }

inline void shutdown_logging() { axon::log::shutdown(); }

}  // namespace axon::util

// A std::string_view as the two arguments "%.*s" wants: a view is not
// null-terminated, so it cannot go to "%s". `sv` is evaluated twice; pass a
// variable or a pure call such as models::to_string(side).
#define AXON_SV(sv) static_cast<int>((sv).size()), (sv).data()
