#include "socket.hpp"

#include <asio/connect.hpp>
#include <asio/redirect_error.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

#include "pollmux/error.hpp"
#include "race.hpp"

#ifdef POLLMUX_HAS_TLS
#include <asio/ssl.hpp>
#endif

namespace pollmux::detail {

bool Socket::idle_dead() {
  auto& s = tcp();
  std::error_code ec;
  if (s.available(ec) > 0 || ec) return true;
  s.non_blocking(true, ec);
  if (ec) return true;
  char b;
  std::size_t n = s.receive(asio::buffer(&b, 1), asio::socket_base::message_peek, ec);
  std::error_code ignored;
  s.non_blocking(false, ignored);
  if (ec == asio::error::would_block || ec == asio::error::try_again) return false;
  (void)n;
  return true;
}

namespace {

class TcpSocket final : public Socket {
 public:
  explicit TcpSocket(asio::ip::tcp::socket s) : s_(std::move(s)), ex_(s_.get_executor()) {}

  asio::any_io_executor get_executor() const override { return ex_; }

  asio::awaitable<std::size_t> read_some(std::span<std::uint8_t> buf) override {
    std::error_code ec;
    std::size_t n = co_await s_.async_read_some(asio::buffer(buf.data(), buf.size()),
                                                asio::redirect_error(asio::use_awaitable, ec));
    if (ec == asio::error::eof) co_return 0;
    if (ec) throw Error(ErrorKind::io, "read: " + ec.message());
    co_return n;
  }

  asio::awaitable<void> write_all(ByteView data) override {
    std::error_code ec;
    co_await asio::async_write(s_, asio::buffer(data.data(), data.size()), asio::redirect_error(asio::use_awaitable, ec));
    if (ec) throw Error(ErrorKind::io, "write: " + ec.message());
  }

  void shutdown_send() override {
    std::error_code ec;
    s_.shutdown(asio::ip::tcp::socket::shutdown_send, ec);
  }

  void close() override {
    std::error_code ec;
    s_.close(ec);
  }

  asio::ip::tcp::socket& tcp() override { return s_; }

 private:
  asio::ip::tcp::socket s_;
  asio::any_io_executor ex_;
};

#ifdef POLLMUX_HAS_TLS

asio::ssl::context& client_context(bool verify) {
  auto make = [](bool verify) {
    asio::ssl::context ctx(asio::ssl::context::tls_client);
    ctx.set_options(asio::ssl::context::default_workarounds | asio::ssl::context::no_sslv2 |
                    asio::ssl::context::no_sslv3 | asio::ssl::context::no_tlsv1 | asio::ssl::context::no_tlsv1_1);
    if (verify) {
      std::error_code ec;
      ctx.set_default_verify_paths(ec);
      ctx.set_verify_mode(asio::ssl::verify_peer);
    } else {
      ctx.set_verify_mode(asio::ssl::verify_none);
    }
    return ctx;
  };
  static asio::ssl::context verifying = make(true);
  static asio::ssl::context lax = make(false);
  return verify ? verifying : lax;
}

class TlsSocket final : public Socket {
 public:
  TlsSocket(asio::ip::tcp::socket s, asio::ssl::context& ctx) : s_(std::move(s), ctx), ex_(s_.get_executor()) {}

  asio::awaitable<void> handshake(const std::string& host, bool verify) {
    if (!SSL_set_tlsext_host_name(s_.native_handle(), host.c_str()))
      throw Error(ErrorKind::connect, "TLS: cannot set SNI host name");
    if (verify) s_.set_verify_callback(asio::ssl::host_name_verification(host));
    std::error_code ec;
    co_await s_.async_handshake(asio::ssl::stream_base::client, asio::redirect_error(asio::use_awaitable, ec));
    if (ec) throw Error(ErrorKind::connect, "TLS handshake with " + host + ": " + ec.message());
  }

  asio::any_io_executor get_executor() const override { return ex_; }

  asio::awaitable<std::size_t> read_some(std::span<std::uint8_t> buf) override {
    std::error_code ec;
    std::size_t n = co_await s_.async_read_some(asio::buffer(buf.data(), buf.size()),
                                                asio::redirect_error(asio::use_awaitable, ec));
    if (ec == asio::error::eof || ec == asio::ssl::error::stream_truncated) co_return 0;
    if (ec) throw Error(ErrorKind::io, "TLS read: " + ec.message());
    co_return n;
  }

  asio::awaitable<void> write_all(ByteView data) override {
    std::error_code ec;
    co_await asio::async_write(s_, asio::buffer(data.data(), data.size()), asio::redirect_error(asio::use_awaitable, ec));
    if (ec) throw Error(ErrorKind::io, "TLS write: " + ec.message());
  }

  void shutdown_send() override {
    std::error_code ec;
    s_.lowest_layer().shutdown(asio::ip::tcp::socket::shutdown_send, ec);
  }

  void close() override {
    std::error_code ec;
    s_.lowest_layer().close(ec);
  }

  asio::ip::tcp::socket& tcp() override { return s_.next_layer(); }

 private:
  asio::ssl::stream<asio::ip::tcp::socket> s_;
  asio::any_io_executor ex_;
};

#endif

asio::awaitable<std::unique_ptr<Socket>> dial_inner(asio::any_io_executor ex, std::string host, std::uint16_t port,
                                                    bool tls, TlsOptions opts) {
  asio::ip::tcp::resolver resolver(ex);
  std::error_code ec;
  auto results =
      co_await resolver.async_resolve(host, std::to_string(port), asio::redirect_error(asio::use_awaitable, ec));
  if (ec) throw Error(ErrorKind::connect, "resolve " + host + ": " + ec.message());
  asio::ip::tcp::socket s(ex);
  co_await asio::async_connect(s, results, asio::redirect_error(asio::use_awaitable, ec));
  if (ec) throw Error(ErrorKind::connect, "connect " + host + ":" + std::to_string(port) + ": " + ec.message());
  s.set_option(asio::ip::tcp::no_delay(true), ec);
  s.set_option(asio::socket_base::keep_alive(true), ec);
  if (!tls) co_return std::make_unique<TcpSocket>(std::move(s));
#ifdef POLLMUX_HAS_TLS
  auto t = std::make_unique<TlsSocket>(std::move(s), client_context(!opts.accept_invalid_certs));
  co_await t->handshake(host, !opts.accept_invalid_certs);
  co_return t;
#else
  (void)opts;
  throw Error(ErrorKind::connect, "https needs a pollmux built with TLS (POLLMUX_TLS)");
#endif
}

}  // namespace

asio::awaitable<std::unique_ptr<Socket>> dial(asio::any_io_executor ex, std::string host, std::uint16_t port, bool tls,
                                              TlsOptions opts, std::chrono::steady_clock::duration timeout) {
  asio::steady_timer t(ex, timeout);
  auto r = co_await race(dial_inner(ex, host, port, tls, opts), t.async_wait(asio::use_awaitable));
  if (r.index() == 1) throw Error(ErrorKind::connect, "connect " + host + ":" + std::to_string(port) + ": timed out");
  co_return std::move(std::get<0>(r));
}

std::unique_ptr<Socket> make_tcp_socket(asio::ip::tcp::socket s) {
  std::error_code ec;
  s.set_option(asio::ip::tcp::no_delay(true), ec);
  return std::make_unique<TcpSocket>(std::move(s));
}

bool tls_available() {
#ifdef POLLMUX_HAS_TLS
  return true;
#else
  return false;
#endif
}

}  // namespace pollmux::detail
