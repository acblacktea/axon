#include <cstdio>
#include <iostream>
#include <string>

#include "axon/log/log.h"

#include "axon/market_data/config.h"
#include "axon/market_data/logging.h"
#include "axon/market_data/metrics.h"
#include "axon/market_data/service.h"

int main(int argc, char* argv[]) {
    std::string config_path = "config.yml";
    if (argc > 1) config_path = argv[1];

    // The config names the log file, but load_config() can throw before we
    // get there. Until then the logger writes nowhere, so a fatal error also
    // goes to stderr below: there is no console sink.
    axon::log::Logger logger = axon::log::get_logger("mds");

    std::cout << "start" << std::endl;
    try {
        auto cfg = axon::market_data::load_config(config_path);

        logger = axon::market_data::make_logger(cfg.logging);

        // Before the adapters exist: their constructors declare every topic
        // they subscribe to, and those calls need a live registry.
        axon::market_data::init_metrics(cfg.metrics);

        AXON_LOG_INFO(logger, "Loaded config: %zu exchange(s), pub=%s",
                      cfg.exchanges.size(), cfg.pub_address.c_str());
        if (cfg.metrics.enabled)
            AXON_LOG_INFO(logger, "Metrics on http://%s:%d/metrics",
                          cfg.metrics.host.c_str(), cfg.metrics.port);
        if (!cfg.logging.file.empty())
            AXON_LOG_INFO(logger, "Logging to %s (daily, %u days kept), level=%s",
                          cfg.logging.file.c_str(), cfg.logging.retention_days,
                          cfg.logging.level.c_str());
        for (auto& ex : cfg.exchanges) {
            const std::string_view market = axon::market_data::to_string(ex.market_type);
            AXON_LOG_INFO(logger, "  %s (%.*s) – depth:%zu ticker:%zu kline:%zu",
                          ex.name.c_str(), static_cast<int>(market.size()), market.data(),
                          ex.subscriptions.depth.size(),
                          ex.subscriptions.ticker.size(),
                          ex.subscriptions.kline.size());
        }

        axon::market_data::Service service(cfg, logger);
        service.run();

    } catch (const std::exception& e) {
        std::fprintf(stderr, "Fatal: %s\n", e.what());
        AXON_LOG_CRITICAL(logger, "Fatal: %s", e.what());
        axon::log::shutdown();
        return 1;
    }

    axon::log::shutdown();
    return 0;
}
