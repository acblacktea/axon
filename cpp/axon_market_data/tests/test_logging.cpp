// Logging: files partitioned by local date, retention by date swept at
// startup, level filtering, and the midnight switch. The files are NanoLog
// binary, so content is checked by running the decompressor on them.

#include "test_support.h"

#include <cstdio>
#include <filesystem>
#include <fstream>

#include "axon/market_data/logging.h"

namespace mds_test {
namespace {

namespace fs = std::filesystem;

class LoggingTest : public ::testing::Test {
protected:
    void SetUp() override {
        dir_ = fs::temp_directory_path() / ("mds_logs_" + std::to_string(::getpid()) + "_" +
                                            ::testing::UnitTest::GetInstance()->current_test_info()->name());
        fs::remove_all(dir_);
        fs::create_directories(dir_);
    }
    void TearDown() override {
        axon::log::init({});  // stop writing into dir_ before it goes
        fs::remove_all(dir_);
    }

    void touch(const std::string& name) { std::ofstream(dir_ / name) << "old\n"; }

    std::vector<std::string> files() const {
        std::vector<std::string> out;
        for (auto& e : fs::directory_iterator(dir_)) out.push_back(e.path().filename().string());
        std::sort(out.begin(), out.end());
        return out;
    }

    // mds_YYYY-MM-DD.log for today plus `days` (negative: in the past).
    static std::string dated(int days) {
        auto t = std::time(nullptr) + static_cast<std::time_t>(days) * 86400;
        std::tm tm{};
        localtime_r(&t, &tm);
        char buf[32];
        std::strftime(buf, sizeof buf, "mds_%Y-%m-%d.log", &tm);
        return buf;
    }
    std::string today_file() const { return dated(0); }

    LogConfig config(const std::string& level, unsigned days) const {
        return {(dir_ / "mds.log").string(), level, days};
    }

    // The file as text, through the decompressor.
    std::string decompress(const std::string& name) const {
        axon::log::flush();
        const std::string cmd = std::string("\"") + AXON_NANOLOG_DECOMPRESSOR +
                                "\" decompress \"" + (dir_ / name).string() + "\" 2>&1";
        std::FILE* p = ::popen(cmd.c_str(), "r");
        if (p == nullptr) return {};
        std::string out;
        char buf[4096];
        for (std::size_t n; (n = std::fread(buf, 1, sizeof buf, p)) > 0;) out.append(buf, n);
        ::pclose(p);
        return out;
    }

    fs::path dir_;
};

// Retention is by date, not by count: files dated within the last N days stay
// (gaps or not), anything older goes, even a backlog left by downtime.
TEST_F(LoggingTest, StartupSweepKeepsTheLastNDaysByDate) {
    touch(dated(-2));
    touch(dated(-3));  // exactly outside a 3-day window
    touch(dated(-10));
    touch("mds_2020-01-01.log");
    touch("unrelated.txt");
    touch("mds_notadate.log");

    make_logger(config("info", 3));

    std::vector<std::string> want{dated(-2), today_file(), "mds_notadate.log", "unrelated.txt"};
    std::sort(want.begin(), want.end());
    EXPECT_EQ(files(), want);
}

TEST_F(LoggingTest, ZeroRetentionKeepsEverything) {
    for (int d = 1; d <= 5; ++d) touch("mds_2020-01-0" + std::to_string(d) + ".log");
    make_logger(config("info", 0));
    EXPECT_EQ(files().size(), 6u);  // five old + today's
}

TEST_F(LoggingTest, LinesCarryTheLevelTheLoggerAndTheMessage) {
    auto logger = make_logger(config("info", 0));
    AXON_LOG_WARN(logger, "venue went quiet after %d s", 30);

    const std::string text = decompress(today_file());
    EXPECT_NE(text.find("WARNING"), std::string::npos) << text;
    EXPECT_NE(text.find("[mds] venue went quiet after 30 s"), std::string::npos) << text;
}

TEST_F(LoggingTest, LevelFiltersLowerSeverity) {
    auto logger = make_logger(config("warn", 0));
    AXON_LOG_INFO(logger, "should not appear");
    AXON_LOG_ERROR(logger, "should appear");

    const std::string text = decompress(today_file());
    EXPECT_EQ(text.find("should not appear"), std::string::npos) << text;
    EXPECT_NE(text.find("should appear"), std::string::npos) << text;
}

TEST_F(LoggingTest, UnknownLevelIsRejected) {
    EXPECT_THROW(make_logger(config("verbose", 0)), std::invalid_argument);
}

// At local midnight the log moves to the next day's file; what was written
// before stays in the old one.
TEST_F(LoggingTest, MidnightSwitchStartsTheNextDaysFile) {
    auto logger = make_logger(config("info", 0));
    AXON_LOG_INFO(logger, "before midnight");
    axon::log::detail::rotate_for(std::time(nullptr) + 86400);
    AXON_LOG_INFO(logger, "after midnight");

    const std::string today    = decompress(today_file());
    const std::string tomorrow = decompress(dated(1));
    EXPECT_NE(today.find("before midnight"), std::string::npos) << today;
    EXPECT_EQ(today.find("after midnight"), std::string::npos) << today;
    EXPECT_NE(tomorrow.find("after midnight"), std::string::npos) << tomorrow;
    EXPECT_EQ(tomorrow.find("before midnight"), std::string::npos) << tomorrow;
}

TEST_F(LoggingTest, EmptyFileWritesNothing) {
    auto logger = make_logger({"", "info", 2});
    AXON_LOG_INFO(logger, "discarded");
    axon::log::flush();
    EXPECT_TRUE(files().empty());
    EXPECT_TRUE(axon::log::current_file().empty());
}

}  // namespace
}  // namespace mds_test
