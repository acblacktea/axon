#include "axon/market_data/logging.h"

namespace axon::market_data {

axon::log::Logger make_logger(const LogConfig& cfg) {
    axon::log::init({axon::log::parse_level(cfg.level), cfg.file, cfg.retention_days});
    return axon::log::get_logger("mds");
}

} // namespace axon::market_data
