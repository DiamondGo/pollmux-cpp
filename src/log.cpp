#include "pollmux/log.hpp"

#include <cstdio>
#include <string>

namespace pollmux {

namespace {

void default_handler(LogLevel level, std::string_view msg) {
  if (level < LogLevel::warn) return;
  std::string line = std::string(level == LogLevel::warn ? "WARN " : "ERROR ") + std::string(msg) + "\n";
  std::fputs(line.c_str(), stderr);
}

LogHandler& handler() {
  static LogHandler h = default_handler;
  return h;
}

bool& is_default() {
  static bool d = true;
  return d;
}

}  // namespace

void set_log_handler(LogHandler h) {
  is_default() = false;
  handler() = std::move(h);
}

namespace detail {

bool log_enabled(LogLevel level) {
  if (!handler()) return false;
  return !is_default() || level >= LogLevel::warn;
}

void log(LogLevel level, std::string_view msg) {
  if (log_enabled(level)) handler()(level, msg);
}

}  // namespace detail

}  // namespace pollmux
