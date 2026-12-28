#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>

namespace pollmux {

/// What went wrong; see Error.
enum class ErrorKind {
  /// The server refused the connect (status() and body() say how).
  connect,
  /// Authentication was rejected: 401, or a 3xx redirect (PROTOCOL.md §4.3).
  unauthorized,
  /// The server does not speak this protocol version (426). Do not retry.
  protocol_version,
  /// The peer violated the protocol.
  protocol,
  /// A frame's length field exceeded the bound for its type.
  frame_too_large,
  /// The transport failed; the session cannot carry more bytes.
  transport_failed,
  /// The session or stream was closed.
  closed,
  /// A yamux stream was reset by either end.
  reset,
  /// An operation did not finish in time.
  timeout,
  /// A network or HTTP-level failure.
  io,
  /// The caller passed an invalid argument or configuration.
  invalid_argument,
};

/// The exception pollmux throws.
class Error : public std::runtime_error {
 public:
  Error(ErrorKind kind, const std::string& what, int status = 0, std::string body = {});

  ErrorKind kind() const noexcept { return kind_; }
  /// The HTTP status, for connect and unauthorized; 0 otherwise.
  int status() const noexcept { return status_; }
  /// The response body, for connect and unauthorized.
  const std::string& body() const noexcept { return body_; }

 private:
  ErrorKind kind_;
  int status_;
  std::string body_;
};

const char* to_string(ErrorKind kind) noexcept;

}  // namespace pollmux
