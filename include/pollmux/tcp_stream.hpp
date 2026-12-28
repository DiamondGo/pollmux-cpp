#pragma once

// An AsyncStream over a connected TCP socket.

#include <asio/ip/tcp.hpp>

#include "pollmux/stream.hpp"

namespace pollmux {

class TcpStream final : public AsyncStream {
 public:
  /// Takes a connected socket and disables Nagle's algorithm on it.
  explicit TcpStream(asio::ip::tcp::socket socket);

  /// Resolves host and connects to the first address that answers.
  static asio::awaitable<TcpStream> connect(asio::any_io_executor ex, std::string host, std::uint16_t port);

  asio::any_io_executor get_executor() const override { return ex_; }
  asio::awaitable<std::size_t> read(std::span<std::uint8_t> buf) override;
  asio::awaitable<void> write(ByteView data) override;
  /// Shuts down the sending side (FIN).
  asio::awaitable<void> close() override;

  asio::ip::tcp::socket& socket() { return socket_; }

 private:
  asio::ip::tcp::socket socket_;
  asio::any_io_executor ex_;
};

}  // namespace pollmux
