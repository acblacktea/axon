#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <boost/asio.hpp>
#include "axon/log/log.h"

#include "axon/market_data/adapter.h"
#include "axon/market_data/binance_adapter.h"
#include "axon/market_data/bitget_adapter.h"
#include "axon/market_data/bybit_adapter.h"
#include "axon/market_data/config.h"
#include "axon/market_data/hyperliquid_adapter.h"
#include "axon/market_data/okx_adapter.h"
#include "axon/market_data/shm_publisher.h"
#include "axon/market_data/zmq_publisher.h"

namespace axon::market_data {

class Service {
public:
    explicit Service(const AppConfig& cfg,
                     axon::log::Logger logger = {});
    ~Service();

    // Blocking – runs the io_context event loop.
    void run();
    void stop();

private:
    void on_event(const MarketDataEvent& event);
    void schedule_shm_tick();

    AppConfig                    cfg_;
    axon::log::Logger logger_;
    boost::asio::io_context      ioc_;
    boost::asio::steady_timer    silent_check_;
    ZmqPublisher                 publisher_;
    // Same events, same thread, for strategies on this host. Empty when
    // disabled or when the segment could not be created.
    std::optional<ShmPublisher>  shm_;
    boost::asio::steady_timer    shm_tick_;
    std::vector<std::shared_ptr<Adapter>> adapters_;
    bool                         running_ = false;
};

} // namespace axon::market_data
