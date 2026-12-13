#pragma once

#include <string>

#include "axon/log/log.h"

namespace axon::market_data {

struct LogConfig {
    // Log file, partitioned by local date: "logs/axon_market_data.log" writes
    // "logs/axon_market_data_2026-08-28.log", switching at local midnight.
    // The files are NanoLog binary; read them with
    //   nanolog_decompressor decompress logs/axon_market_data_2026-08-28.log
    // Empty discards all output: there is no console sink.
    std::string file      = "logs/axon_market_data.log";
    std::string level     = "info";
    // Days of files to keep, today included; older ones are deleted at
    // startup and at each midnight switch. 0 keeps everything.
    unsigned    retention_days = 30;
};

// Initialises the process-wide log (level, file, retention) and returns the
// service's "mds" logger. Throws on an unknown level or an unopenable file.
axon::log::Logger make_logger(const LogConfig& cfg);

} // namespace axon::market_data
