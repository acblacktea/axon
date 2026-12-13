#include "axon/market_data/service.h"

#include <boost/asio/signal_set.hpp>

#include <cerrno>
#include <cstring>
#include <thread>

#include <pthread.h>
#include <sched.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>

namespace axon::market_data {

namespace {

// Pins the calling thread. Threads started earlier (logging, metrics, ZMQ's
// I/O thread) keep running anywhere; ones started later inherit the pin.
void pin_this_thread(int core, const axon::log::Logger& log) {
    if (core < 0) return;
    if (core >= static_cast<int>(std::thread::hardware_concurrency())) {
        AXON_LOG_WARN(log, "runtime.cpu_core %d does not exist (%u CPUs); not pinned", core,
                 std::thread::hardware_concurrency());
        return;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(static_cast<unsigned>(core), &set);
    if (int rc = ::pthread_setaffinity_np(::pthread_self(), sizeof set, &set); rc != 0)
        AXON_LOG_WARN(log, "pinning to CPU %d failed: %s", core, std::strerror(rc));
    else
        AXON_LOG_INFO(log, "event loop pinned to CPU %d", core);
}

// MCL_FUTURE under a finite RLIMIT_MEMLOCK makes every later allocation past
// the limit fail -- a crash at some random moment -- so lock only when the
// limit cannot bite: unlimited, or root.
void lock_memory(const axon::log::Logger& log) {
    rlimit lim{};
    ::getrlimit(RLIMIT_MEMLOCK, &lim);
    if (lim.rlim_cur != RLIM_INFINITY && ::geteuid() != 0) {
        AXON_LOG_WARN(log, "runtime.lock_memory skipped: RLIMIT_MEMLOCK is %llu KB; "
                 "run with `ulimit -l unlimited` (or LimitMEMLOCK=infinity)",
                 static_cast<unsigned long long>(lim.rlim_cur / 1024));
        return;
    }
    if (::mlockall(MCL_CURRENT | MCL_FUTURE) != 0)
        AXON_LOG_WARN(log, "mlockall failed: %s", std::strerror(errno));
    else
        AXON_LOG_INFO(log, "memory locked (mlockall)");
}

} // namespace

Service::Service(const AppConfig& cfg, axon::log::Logger logger)
    : cfg_(cfg)
    , logger_(std::move(logger))
    , silent_check_(ioc_)
    , publisher_(cfg.pub_address, logger_)
    , shm_tick_(ioc_) {
    if (cfg_.shm.enabled) {
        try {
            shm_.emplace(cfg_.shm, logger_);
        } catch (const std::exception& e) {
            // ZMQ alone still serves every subscriber, so this is not fatal --
            // but a strategy configured for shared memory will see nothing.
            AXON_LOG_ERROR(logger_, "shared-memory feed disabled: %s", e.what());
        }
    }
}

Service::~Service() { stop(); }

void Service::run() {
    publisher_.start();

    // Create adapters from config
    for (auto& ex_cfg : cfg_.exchanges) {
        auto on_ev = [this](const MarketDataEvent& ev) { on_event(ev); };

        std::shared_ptr<Adapter> adapter;
        if (ex_cfg.name == "binance")
            adapter = std::make_shared<BinanceAdapter>(ioc_, ex_cfg, on_ev, logger_);
        else if (ex_cfg.name == "okx")
            adapter = std::make_shared<OkxAdapter>(ioc_, ex_cfg, on_ev, logger_);
        else if (ex_cfg.name == "bybit")
            adapter = std::make_shared<BybitAdapter>(ioc_, ex_cfg, on_ev, logger_);
        else if (ex_cfg.name == "bitget")
            adapter = std::make_shared<BitgetAdapter>(ioc_, ex_cfg, on_ev, logger_);
        else if (ex_cfg.name == "hyperliquid")
            adapter = std::make_shared<HyperliquidAdapter>(ioc_, ex_cfg, on_ev, logger_);
        else {
            AXON_LOG_WARN(logger_, "Unknown exchange: %s", ex_cfg.name.c_str());
            continue;
        }

        adapter->start();
        adapters_.push_back(std::move(adapter));
    }

    // A venue's subscribe acknowledgement does not mean data will follow, so
    // check once, after every stream has had time to deliver something.
    if (cfg_.silent_topic_check_seconds > 0) {
        silent_check_.expires_after(
            std::chrono::seconds(cfg_.silent_topic_check_seconds));
        silent_check_.async_wait([this](const boost::system::error_code& ec) {
            if (ec) return; // cancelled by shutdown
            for (auto& adapter : adapters_)
                adapter->warn_if_silent();
        });
    }

    if (shm_) schedule_shm_tick();

    // Graceful shutdown on SIGINT / SIGTERM
    boost::asio::signal_set signals(ioc_, SIGINT, SIGTERM);
    signals.async_wait([this](const boost::system::error_code&, int sig) {
        AXON_LOG_INFO(logger_, "Received signal %d, shutting down...", sig);
        stop();
    });

    // Last, so the helper threads above (ZMQ's I/O thread among them) are not
    // pinned onto the event loop's core along with it.
    if (cfg_.runtime.lock_memory) lock_memory(logger_);
    pin_this_thread(cfg_.runtime.cpu_core, logger_);

    running_ = true;
    AXON_LOG_INFO(logger_, "Service running – press Ctrl+C to stop");
    ioc_.run();
}

void Service::stop() {
    if (!running_) return;
    running_ = false;

    silent_check_.cancel();
    shm_tick_.cancel();

    for (auto& adapter : adapters_)
        adapter->stop();

    ioc_.stop();
    publisher_.stop();
    AXON_LOG_INFO(logger_, "Service stopped");
}

void Service::on_event(const MarketDataEvent& event) {
    // Shared memory first: it is the cheaper of the two and the one a
    // same-host strategy is waiting on.
    if (shm_) shm_->publish(event);
    publisher_.publish(event);
}

void Service::schedule_shm_tick() {
    shm_tick_.expires_after(std::chrono::seconds(1));
    shm_tick_.async_wait([this](const boost::system::error_code& ec) {
        if (ec) return; // cancelled by shutdown
        shm_->tick();
        schedule_shm_tick();
    });
}

} // namespace axon::market_data
