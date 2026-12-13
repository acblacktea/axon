// Logging: the daily file, retention by date, the midnight switch, and the
// re-init engine_main does once the config is read. Files are NanoLog's
// binary format, so content checks go through the decompressor.

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include "axon/config.h"
#include "axon/util/logging.h"

namespace {

namespace fs = std::filesystem;
using axon::util::LoggingOptions;

class LoggingTest : public ::testing::Test {
 protected:
  void SetUp() override {
    dir_ = fs::temp_directory_path() /
           ("axon_logs_" + std::to_string(::getpid()) + "_" +
            ::testing::UnitTest::GetInstance()->current_test_info()->name());
    fs::remove_all(dir_);
    fs::create_directories(dir_);
  }
  void TearDown() override {
    axon::util::init_logging({});  // output discarded, files closed
    fs::remove_all(dir_);
  }

  // engine_YYYY-MM-DD.log for `t` plus `days` (negative: in the past).
  static std::string dated(int days, std::time_t t = std::time(nullptr)) {
    t += static_cast<std::time_t>(days) * 86400;
    std::tm tm{};
    localtime_r(&t, &tm);
    char buf[32];
    std::strftime(buf, sizeof buf, "engine_%Y-%m-%d.log", &tm);
    return buf;
  }
  void touch(const std::string& name) { std::ofstream(dir_ / name) << "old\n"; }
  std::vector<std::string> files() const {
    std::vector<std::string> out;
    for (const auto& e : fs::directory_iterator(dir_)) out.push_back(e.path().filename().string());
    std::sort(out.begin(), out.end());
    return out;
  }
  // The file as text, through the decompressor.
  std::string read(const std::string& name) const {
    axon::log::flush();
    const std::string cmd = std::string(AXON_NANOLOG_DECOMPRESSOR) + " decompress '" +
                            (dir_ / name).string() + "' 2>&1";
    std::string out;
    if (FILE* p = ::popen(cmd.c_str(), "r")) {
      char buf[4096];
      std::size_t n = 0;
      while ((n = std::fread(buf, 1, sizeof buf, p)) > 0) out.append(buf, n);
      ::pclose(p);
    }
    return out;
  }
  LoggingOptions file_options(unsigned days) const {
    LoggingOptions o;
    o.file_path = (dir_ / "engine.log").string();
    o.retention_days = days;
    return o;
  }

  fs::path dir_;
};

TEST_F(LoggingTest, KeepsTheLastNDaysByDateAndNothingElseOfOurs) {
  touch(dated(-2));
  touch(dated(-3));  // just outside a 3-day window
  touch(dated(-40));
  touch("engine_notadate.log");
  touch("mds_2020-01-01.log");  // another service's file in the same folder

  axon::util::init_logging(file_options(3));
  AXON_LOG_INFO(axon::util::get_logger("t"), "x");
  axon::log::flush();

  std::vector<std::string> want{dated(-2), dated(0), "engine_notadate.log",
                                "mds_2020-01-01.log"};
  std::sort(want.begin(), want.end());
  EXPECT_EQ(files(), want);
}

TEST_F(LoggingTest, ZeroRetentionKeepsEverything) {
  touch(dated(-400));
  axon::util::init_logging(file_options(0));
  EXPECT_EQ(files().size(), 2u);  // the old one + today's
}

// engine_main gets its loggers before the config is read, then calls
// init_logging with the file: loggers it already holds must follow, at the
// configured level.
TEST_F(LoggingTest, LoggersCreatedBeforeReinitWriteToTheFile) {
  axon::util::init_logging({});
  auto log = axon::util::get_logger("main");

  LoggingOptions o = file_options(7);
  o.level = axon::util::LogLevel::kWarn;
  axon::util::init_logging(o);
  AXON_LOG_INFO(log, "filtered out");
  AXON_LOG_WARN(log, "venue went quiet: %d of %zu", 2, std::size_t{3});

  const std::string text = read(dated(0));
  EXPECT_EQ(text.find("filtered out"), std::string::npos) << text;
  EXPECT_NE(text.find("WARNING"), std::string::npos) << text;
  EXPECT_NE(text.find("[main] venue went quiet: 2 of 3"), std::string::npos) << text;
}

// Trace and critical have no NanoLog severity of their own; the line says
// which they were.
TEST_F(LoggingTest, TraceAndCriticalKeepTheirNames) {
  LoggingOptions o = file_options(7);
  o.level = axon::util::LogLevel::kTrace;
  axon::util::init_logging(o);
  auto log = axon::util::get_logger("risk");
  AXON_LOG_TRACE(log, "fine detail");
  AXON_LOG_CRITICAL(log, "kill switch");

  const std::string text = read(dated(0));
  EXPECT_NE(text.find("TRACE [risk] fine detail"), std::string::npos) << text;
  EXPECT_NE(text.find("CRITICAL [risk] kill switch"), std::string::npos) << text;
}

// At midnight the file switches to the new date, and retention runs again.
TEST_F(LoggingTest, MidnightSwitchStartsTheNextDaysFile) {
  touch(dated(-1));
  axon::util::init_logging(file_options(2));  // yesterday and today
  auto log = axon::util::get_logger("main");
  AXON_LOG_WARN(log, "before midnight");

  const std::time_t tomorrow = std::time(nullptr) + 86400;
  axon::log::detail::rotate_for(tomorrow);
  AXON_LOG_WARN(log, "after midnight");
  EXPECT_EQ(axon::log::current_file(), (dir_ / dated(1)).string());

  const std::string today = read(dated(0));
  const std::string next = read(dated(1));
  EXPECT_NE(today.find("before midnight"), std::string::npos) << today;
  EXPECT_EQ(today.find("after midnight"), std::string::npos) << today;
  EXPECT_NE(next.find("after midnight"), std::string::npos) << next;
  EXPECT_EQ(next.find("before midnight"), std::string::npos) << next;

  // Seen from tomorrow, a two-day window is today and tomorrow.
  EXPECT_EQ(files(), (std::vector<std::string>{dated(0), dated(1)}));
}

// A restart on the same day appends to the day's file; both runs read back.
TEST_F(LoggingTest, ReopeningTheSameDayAppends) {
  auto log = axon::util::get_logger("main");
  axon::util::init_logging(file_options(7));
  AXON_LOG_WARN(log, "first run");
  axon::util::init_logging({});
  axon::util::init_logging(file_options(7));
  AXON_LOG_WARN(log, "second run");

  const std::string text = read(dated(0));
  EXPECT_NE(text.find("first run"), std::string::npos) << text;
  EXPECT_NE(text.find("second run"), std::string::npos) << text;
}

TEST_F(LoggingTest, ConfigSectionIsReadAndOptional) {
  const fs::path with = dir_ / "with.yml";
  std::ofstream(with) << "logging:\n  file: logs/engine.log\n  level: debug\n"
                         "  retention_days: 7\n";
  const axon::Config c = axon::load_config(with.string());
  EXPECT_EQ(c.logging.file, "logs/engine.log");
  EXPECT_EQ(c.logging.level, "debug");
  EXPECT_EQ(c.logging.retention_days, 7u);

  const fs::path without = dir_ / "without.yml";
  std::ofstream(without) << "metrics:\n  enabled: false\n";
  const axon::Config d = axon::load_config(without.string());
  EXPECT_TRUE(d.logging.file.empty());
  EXPECT_EQ(d.logging.level, "info");
  EXPECT_EQ(d.logging.retention_days, 30u);
}

TEST(LogLevel, ParsesNamesAndRejectsTypos) {
  EXPECT_EQ(axon::util::parse_log_level("debug"), axon::util::LogLevel::kDebug);
  EXPECT_EQ(axon::util::parse_log_level("warn"), axon::util::LogLevel::kWarn);
  EXPECT_THROW(axon::util::parse_log_level("verbose"), std::invalid_argument);
}

}  // namespace
