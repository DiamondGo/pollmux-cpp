#pragma once

// RFC 6455 framing over an upgraded HTTP connection, for both roles.
// Binary messages only; pings are answered, a close is echoed.

#include <memory>
#include <optional>
#include <string>

#include "http_client.hpp"
#include "signal.hpp"

namespace pollmux::detail {

inline constexpr std::string_view kWebSocketGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Sec-WebSocket-Accept for a Sec-WebSocket-Key.
std::string ws_accept_key(std::string_view key);
/// A fresh random Sec-WebSocket-Key.
std::string ws_new_key();

class WebSocket {
 public:
  enum class Role { client, server };

  WebSocket(std::unique_ptr<HttpConn> conn, Role role, std::size_t max_message);
  ~WebSocket();

  /// The next binary message; nullopt once the peer closed (a Close frame
  /// or the end of the stream). Text messages are skipped. Throws Error
  /// (protocol) on a framing violation or an oversized message.
  asio::awaitable<std::optional<Bytes>> read_message();
  /// One binary message in a single frame.
  asio::awaitable<void> write_binary(ByteView data);
  /// Sends a Close frame (once).
  asio::awaitable<void> write_close(std::uint16_t code = 1000);
  /// Closes the connection at once.
  void abort();

 private:
  asio::awaitable<void> write_frame(std::uint8_t opcode, ByteView payload);

  std::unique_ptr<HttpConn> conn_;
  Role role_;
  std::size_t max_message_;
  bool writing_ = false;
  bool close_sent_ = false;
  Signal write_sig_;
};

}  // namespace pollmux::detail
