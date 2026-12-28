#include "pollmux/error.hpp"

namespace pollmux {

const char* to_string(ErrorKind kind) noexcept {
  switch (kind) {
    case ErrorKind::connect: return "connect failed";
    case ErrorKind::unauthorized: return "unauthorized";
    case ErrorKind::protocol_version: return "protocol version mismatch";
    case ErrorKind::protocol: return "protocol error";
    case ErrorKind::frame_too_large: return "frame too large";
    case ErrorKind::transport_failed: return "transport failed";
    case ErrorKind::closed: return "closed";
    case ErrorKind::reset: return "reset";
    case ErrorKind::timeout: return "timeout";
    case ErrorKind::io: return "i/o error";
    case ErrorKind::invalid_argument: return "invalid argument";
  }
  return "error";
}

Error::Error(ErrorKind kind, const std::string& what, int status, std::string body)
    : std::runtime_error("pollmux: " + std::string(to_string(kind)) + ": " + what),
      kind_(kind),
      status_(status),
      body_(std::move(body)) {}

}  // namespace pollmux
