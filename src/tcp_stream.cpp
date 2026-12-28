#include "pollmux/tcp_stream.hpp"

#include <asio/connect.hpp>
#include <asio/redirect_error.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include "pollmux/error.hpp"

namespace pollmux {

TcpStream::TcpStream(asio::ip::tcp::socket socket) : socket_(std::move(socket)), ex_(socket_.get_executor()) {
  std::error_code ec;
  socket_.set_option(asio::ip::tcp::no_delay(true), ec);
}

asio::awaitable<TcpStream> TcpStream::connect(asio::any_io_executor ex, std::string host, std::uint16_t port) {
  asio::ip::tcp::resolver resolver(ex);
  std::error_code ec;
  auto results = co_await resolver.async_resolve(host, std::to_string(port), asio::redirect_error(asio::use_awaitable, ec));
  if (ec) throw Error(ErrorKind::connect, "resolve " + host + ": " + ec.message());
  asio::ip::tcp::socket socket(ex);
  co_await asio::async_connect(socket, results, asio::redirect_error(asio::use_awaitable, ec));
  if (ec) throw Error(ErrorKind::connect, "connect " + host + ":" + std::to_string(port) + ": " + ec.message());
  co_return TcpStream(std::move(socket));
}

asio::awaitable<std::size_t> TcpStream::read(std::span<std::uint8_t> buf) {
  std::error_code ec;
  std::size_t n = co_await socket_.async_read_some(asio::buffer(buf.data(), buf.size()),
                                                   asio::redirect_error(asio::use_awaitable, ec));
  if (ec == asio::error::eof) co_return 0;
  if (ec) throw Error(ErrorKind::io, "tcp read: " + ec.message());
  co_return n;
}

asio::awaitable<void> TcpStream::write(ByteView data) {
  std::error_code ec;
  co_await asio::async_write(socket_, asio::buffer(data.data(), data.size()), asio::redirect_error(asio::use_awaitable, ec));
  if (ec) throw Error(ErrorKind::io, "tcp write: " + ec.message());
}

asio::awaitable<void> TcpStream::close() {
  std::error_code ec;
  socket_.shutdown(asio::ip::tcp::socket::shutdown_send, ec);
  co_return;
}

}  // namespace pollmux
