#pragma once

#include <memory>
#include <string>
#include <vector>

#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/use_awaitable.hpp>
#include <asio/write.hpp>

namespace check {

/// A TCP proxy whose connections can all be cut at once.
class CutProxy {
 public:
  CutProxy(asio::any_io_executor ex, std::string host, std::uint16_t port)
      : acc_(ex, {asio::ip::make_address("127.0.0.1"), 0}), host_(std::move(host)), port_(port) {}

  std::string url() const { return "http://127.0.0.1:" + std::to_string(acc_.local_endpoint().port()); }
  int cuts() const { return cuts_; }

  asio::awaitable<void> run() {
    for (;;) {
      auto down = std::make_shared<asio::ip::tcp::socket>(co_await acc_.async_accept(asio::use_awaitable));
      auto up = std::make_shared<asio::ip::tcp::socket>(acc_.get_executor());
      co_await up->async_connect({asio::ip::make_address(host_), port_}, asio::use_awaitable);
      socks_.push_back(down);
      socks_.push_back(up);
      asio::co_spawn(acc_.get_executor(), pump(down, up), asio::detached);
      asio::co_spawn(acc_.get_executor(), pump(up, down), asio::detached);
    }
  }

  void cut() {
    ++cuts_;
    for (auto& w : socks_)
      if (auto s = w.lock()) {
        std::error_code ec;
        s->close(ec);
      }
    socks_.clear();
  }

  void stop() {
    std::error_code ec;
    acc_.close(ec);
    cut();
  }

 private:
  static asio::awaitable<void> pump(std::shared_ptr<asio::ip::tcp::socket> from,
                                    std::shared_ptr<asio::ip::tcp::socket> to) {
    std::vector<std::uint8_t> buf(32 << 10);
    try {
      for (;;) {
        std::size_t n = co_await from->async_read_some(asio::buffer(buf), asio::use_awaitable);
        co_await asio::async_write(*to, asio::buffer(buf.data(), n), asio::use_awaitable);
      }
    } catch (const std::exception&) {
    }
    std::error_code ec;
    to->shutdown(asio::ip::tcp::socket::shutdown_send, ec);
  }

  asio::ip::tcp::acceptor acc_;
  std::string host_;
  std::uint16_t port_;
  std::vector<std::weak_ptr<asio::ip::tcp::socket>> socks_;
  int cuts_ = 0;
};

}  // namespace check
