#include "axon/log/log.h"

#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdio>
#include <filesystem>
#include <map>
#include <mutex>
#include <stdexcept>
#include <thread>

namespace axon::log {
namespace {

namespace fs = std::filesystem;

std::string local_date(std::time_t t) {
  std::tm tm{};
  localtime_r(&t, &tm);
  char buf[11];
  std::strftime(buf, sizeof buf, "%Y-%m-%d", &tm);
  return buf;
}

// "logs/engine.log" + 2026-12-13 -> "logs/engine_2026-12-13.log"
std::string dated_path(const std::string& base, std::time_t t) {
  const fs::path p(base);
  fs::path out = p.parent_path() / (p.stem().string() + "_" + local_date(t) + p.extension().string());
  return out.string();
}

// The next local midnight after `t`. mktime normalises day 32 and the like,
// and tm_isdst = -1 lets it pick the right offset across a DST change.
std::time_t next_midnight(std::time_t t) {
  std::tm tm{};
  localtime_r(&t, &tm);
  tm.tm_mday += 1;
  tm.tm_hour = tm.tm_min = tm.tm_sec = 0;
  tm.tm_isdst = -1;
  return std::mktime(&tm);
}

// After "<stem>_YYYY-MM-DD": "<ext>" (a NanoLog file), or "<ext>.txt" /
// "<ext>.<n>.txt" (a text log from before NanoLog, set aside by
// set_aside_text_log).
bool is_log_suffix(std::string_view tail, std::string_view ext) {
  if (!tail.starts_with(ext)) return false;
  tail.remove_prefix(ext.size());
  if (tail.empty() || tail == ".txt") return true;
  if (!tail.starts_with('.') || !tail.ends_with(".txt") || tail.size() <= 5) return false;
  const std::string_view n = tail.substr(1, tail.size() - 5);
  return n.find_first_not_of("0123456789") == std::string_view::npos;
}

// Deletes "<stem>_YYYY-MM-DD<ext>" files dated before the last `days` days.
// Retention is by date, not count, so a backlog left by downtime goes too.
// Returns the number removed.
std::size_t prune_old_logs(const std::string& base, unsigned days, std::time_t now) {
  if (days == 0) return 0;
  const fs::path file(base);
  const fs::path dir = file.has_parent_path() ? file.parent_path() : fs::path(".");
  const std::string prefix = file.stem().string() + "_";
  const std::string ext = file.extension().string();
  // ISO dates compare correctly as strings.
  const std::string cutoff = local_date(now - static_cast<std::time_t>(days - 1) * 86400);

  std::size_t removed = 0;
  std::error_code ec;
  for (const auto& entry : fs::directory_iterator(dir, ec)) {
    const std::string name = entry.path().filename().string();
    if (name.size() < prefix.size() + 10 + ext.size() || !name.starts_with(prefix) ||
        !is_log_suffix(std::string_view(name).substr(prefix.size() + 10), ext)) {
      continue;
    }
    const std::string_view date(name.data() + prefix.size(), 10);
    if (date[4] != '-' || date[7] != '-' || date >= std::string_view(cutoff)) continue;
    std::error_code rm;
    if (fs::remove(entry.path(), rm)) ++removed;
  }
  return removed;
}

// True for a text log (what spdlog wrote before NanoLog). A NanoLog file
// starts with a binary checkpoint (rdtsc, time, a double), so some byte in
// the first 64 is all but certain to be a control character other than the
// tab, newline, CR and ESC a coloured text log uses.
bool looks_like_text(const fs::path& path) {
  std::FILE* f = std::fopen(path.c_str(), "rb");
  if (f == nullptr) return false;
  unsigned char buf[64];
  const std::size_t n = std::fread(buf, 1, sizeof buf, f);
  std::fclose(f);
  if (n == 0) return false;
  for (std::size_t i = 0; i < n; ++i) {
    const unsigned char c = buf[i];
    if (c < 0x20 && c != '\t' && c != '\n' && c != '\r' && c != 0x1b) return false;
    if (c == 0x7f) return false;
  }
  return true;
}

// A text log already at today's name would be appended to in binary and
// become unreadable. Move it to "<name>.txt" (or "<name>.<n>.txt").
void set_aside_text_log(const fs::path& path) {
  std::error_code ec;
  if (!fs::exists(path, ec) || fs::file_size(path, ec) == 0 || !looks_like_text(path)) return;
  fs::path to = path.string() + ".txt";
  for (int n = 1; fs::exists(to, ec); ++n) to = path.string() + "." + std::to_string(n) + ".txt";
  fs::rename(path, to, ec);
}

struct State {
  std::mutex mutex;  // guards everything below, and serialises setLogFile
  Options options;
  std::string current;

  std::thread rotator;
  std::condition_variable wake;
  bool stop = false;
};

State& state() {
  static State s;
  return s;
}

// Registry of named loggers. Never shrinks: Loggers hold pointers into it.
std::mutex& registry_mutex() {
  static std::mutex m;
  return m;
}
std::map<std::string, std::shared_ptr<detail::LoggerState>, std::less<>>& registry() {
  static std::map<std::string, std::shared_ptr<detail::LoggerState>, std::less<>> r;
  return r;
}

Logger internal_logger() { return get_logger("logging"); }

// Caller holds state().mutex.
void open_for_locked(State& s, std::time_t now) {
  if (s.options.file_path.empty()) {
    if (!s.current.empty()) NanoLog::setLogFile("/dev/null");
    s.current.clear();
    return;
  }
  const std::string path = dated_path(s.options.file_path, now);
  if (path != s.current) {
    const fs::path parent = fs::path(path).parent_path();
    if (!parent.empty()) fs::create_directories(parent);
    set_aside_text_log(path);
    // Appends: a restart on the same day continues the day's file, and the
    // decompressor reads the sessions back in order.
    NanoLog::setLogFile(path.c_str());
    s.current = path;
  }
}

void rotator_main() {
  State& s = state();
  std::unique_lock lock(s.mutex);
  while (!s.stop) {
    const auto due = std::chrono::system_clock::from_time_t(next_midnight(std::time(nullptr)));
    s.wake.wait_until(lock, due, [&] { return s.stop; });
    if (s.stop) break;
    // A spurious or early wake re-opens the same file: a no-op.
    const std::time_t now = std::time(nullptr);
    std::size_t pruned = 0;
    try {
      open_for_locked(s, now);
      pruned = prune_old_logs(s.options.file_path, s.options.retention_days, now);
    } catch (const std::exception& e) {
      // Keep writing to yesterday's file rather than losing lines.
      std::fprintf(stderr, "axon_log: could not switch log file: %s\n", e.what());
      AXON_LOG_ERROR(internal_logger(), "could not switch log file: %s", e.what());
    }
    if (pruned > 0) {
      AXON_LOG_INFO(internal_logger(), "removed %zu log file(s) older than %u days", pruned,
                    s.options.retention_days);
    }
  }
}

void stop_rotator() {
  State& s = state();
  {
    std::lock_guard lock(s.mutex);
    s.stop = true;
  }
  s.wake.notify_all();
  if (s.rotator.joinable()) s.rotator.join();
  std::lock_guard lock(s.mutex);
  s.stop = false;
}

}  // namespace

Level parse_level(std::string_view name) {
  if (name == "trace") return Level::kTrace;
  if (name == "debug") return Level::kDebug;
  if (name == "info") return Level::kInfo;
  if (name == "warn" || name == "warning") return Level::kWarn;
  if (name == "error" || name == "err") return Level::kError;
  if (name == "critical") return Level::kCritical;
  if (name == "off") return Level::kOff;
  throw std::invalid_argument("unknown log level: " + std::string(name));
}

const char* to_string(Level level) noexcept {
  switch (level) {
    case Level::kTrace: return "trace";
    case Level::kDebug: return "debug";
    case Level::kInfo: return "info";
    case Level::kWarn: return "warning";
    case Level::kError: return "error";
    case Level::kCritical: return "critical";
    case Level::kOff: return "off";
  }
  return "info";
}

void init(const Options& options) {
  stop_rotator();
  State& s = state();
  const std::time_t now = std::time(nullptr);
  std::size_t pruned = 0;
  {
    std::lock_guard lock(s.mutex);
    s.options = options;
    // NanoLog filters by its own four levels too; let every line through and
    // gate on ours, which keeps trace and critical distinct.
    NanoLog::setLogLevel(NanoLog::DEBUG);
    detail::g_level.store(static_cast<int>(options.level), std::memory_order_relaxed);
    // Prune before opening, so today's file is never a candidate.
    pruned = prune_old_logs(options.file_path, options.retention_days, now);
    open_for_locked(s, now);
    if (!options.file_path.empty()) s.rotator = std::thread(rotator_main);
  }
  if (pruned > 0) {
    AXON_LOG_INFO(internal_logger(), "removed %zu log file(s) older than %u days", pruned,
                  options.retention_days);
  }
}

void flush() {
  // setLogFile is not safe against a concurrent sync; take the same lock.
  std::lock_guard lock(state().mutex);
  NanoLog::sync();
}

void shutdown() {
  stop_rotator();
  flush();
}

std::string current_file() {
  std::lock_guard lock(state().mutex);
  return state().current;
}

void detail::rotate_for(std::time_t now) {
  State& s = state();
  std::lock_guard lock(s.mutex);
  open_for_locked(s, now);
  prune_old_logs(s.options.file_path, s.options.retention_days, now);
}

// --- loggers ----------------------------------------------------------------

Logger::Logger() : Logger(get_logger("default")) {}

Logger get_logger(std::string_view name) {
  std::lock_guard lock(registry_mutex());
  auto& r = registry();
  auto it = r.find(name);
  if (it == r.end()) {
    auto st = std::make_shared<detail::LoggerState>();
    st->name = std::string(name);
    it = r.emplace(st->name, std::move(st)).first;
  }
  return Logger(it->second);
}

void Logger::capture(Level level, const char* format, ...) const {
  detail::Capture* c = state_->capture.load(std::memory_order_acquire);
  if (c == nullptr || static_cast<int>(level) < state_->capture_level.load()) return;
  char stack[512];
  va_list args;
  va_start(args, format);
  va_list again;
  va_copy(again, args);
  const int n = std::vsnprintf(stack, sizeof stack, format, args);
  va_end(args);
  if (n < 0) {
    va_end(again);
    return;
  }
  if (static_cast<std::size_t>(n) < sizeof stack) {
    va_end(again);
    c->write(level, std::string_view(stack, static_cast<std::size_t>(n)));
    return;
  }
  std::string big(static_cast<std::size_t>(n) + 1, '\0');
  std::vsnprintf(big.data(), big.size(), format, again);
  va_end(again);
  big.resize(static_cast<std::size_t>(n));
  c->write(level, big);
}

class CaptureSink::Impl : public detail::Capture {
 public:
  void write(Level level, std::string_view message) override {
    std::lock_guard lock(mutex);
    lines.push_back(std::string(to_string(level)) + " " + std::string(message));
  }
  mutable std::mutex mutex;
  std::vector<std::string> lines;
};

CaptureSink::CaptureSink(std::string name)
    : state_(std::make_shared<detail::LoggerState>()), impl_(std::make_unique<Impl>()) {
  state_->name = std::move(name);
  state_->capture.store(impl_.get(), std::memory_order_release);
}

CaptureSink::~CaptureSink() { state_->capture.store(nullptr, std::memory_order_release); }

std::vector<std::string> CaptureSink::lines() const {
  std::lock_guard lock(impl_->mutex);
  return impl_->lines;
}

}  // namespace axon::log
