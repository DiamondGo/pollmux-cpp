#pragma once

#include <functional>
#include <string_view>

namespace pollmux {

enum class LogLevel { debug, info, warn, error };

using LogHandler = std::function<void(LogLevel, std::string_view)>;

/// Routes pollmux's log messages. The default prints warn and error to
/// stderr; pass nullptr to silence everything. Not thread-safe: set it
/// before starting any connection.
void set_log_handler(LogHandler handler);

namespace detail {
void log(LogLevel level, std::string_view msg);
bool log_enabled(LogLevel level);
}  // namespace detail

}  // namespace pollmux
