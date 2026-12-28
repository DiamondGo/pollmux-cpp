#pragma once

// A connected byte socket, plain TCP or TLS, for the HTTP layers.

#include <chrono>
#include <cstdint>
#include <memory>
#include <span>
#include <string>

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>
#include <asio/ip/tcp.hpp>

#include "pollmux/protocol.hpp"

namespace pollmux::detail {

class Socket {
 public:
  virtual ~Socket() = default;

  virtual asio::any_io_executor get_executor() const = 0;
  /// Up to buf.size() bytes; 0 at the end of the stream. Throws Error (io).
  virtual asio::awaitable<std::size_t> read_some(std::span<std::uint8_t> buf) = 0;
  /// Throws Error (io).
  virtual asio::awaitable<void> write_all(ByteView data) = 0;
  /// Ends the sending direction.
  virtual void shutdown_send() = 0;
  /// Closes at once; pending operations fail.
  virtual void close() = 0;
  virtual asio::ip::tcp::socket& tcp() = 0;

  /// For an idle keep-alive connection: true if the peer closed it or sent
  /// anything unsolicited, either of which makes it unusable.
  bool idle_dead();
};

struct TlsOptions {
  bool accept_invalid_certs = false;
  /// PEM certificates trusted besides the system roots; empty for none.
  std::string ca_file;
};

/// Resolves and connects to host:port, then performs the TLS handshake if
/// tls is set, all within timeout. Throws Error (connect).
asio::awaitable<std::unique_ptr<Socket>> dial(asio::any_io_executor ex, std::string host, std::uint16_t port, bool tls,
                                              TlsOptions opts, std::chrono::steady_clock::duration timeout);

/// Wraps an accepted TCP socket.
std::unique_ptr<Socket> make_tcp_socket(asio::ip::tcp::socket s);

/// Whether this build supports TLS.
bool tls_available();

}  // namespace pollmux::detail
