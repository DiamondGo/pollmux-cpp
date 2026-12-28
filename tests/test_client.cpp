// The client against the Go reference's pollmux-testserver. Skipped unless
// POLLMUX_TESTSERVER names the binary.

#include <cstdlib>
#include <string>

#include <asio/detached.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/write.hpp>

#include "check.hpp"
#include "child.hpp"
#include "pollmux/client.hpp"
#include "pollmux/yamux.hpp"

using namespace pollmux;
using namespace std::chrono_literals;

namespace {

const char* testserver() {
  const char* s = std::getenv("POLLMUX_TESTSERVER");
  if (!s || !*s) {
    std::fprintf(stderr, "  skipped: POLLMUX_TESTSERVER is not set\n");
    return nullptr;
  }
  return s;
}

Bytes pattern(std::size_t n, std::uint32_t seed) {
  Bytes b(n);
  for (std::size_t i = 0; i < n; ++i) b[i] = static_cast<std::uint8_t>((i * 31 + seed * 7) ^ (i >> 9));
  return b;
}

struct Variant {
  const char* name;
  const char* flags;
  bool stream, websocket, resume;
  const char* transport;
};

const Variant kVariants[] = {
    {"batch", "", false, false, false, "batch/batch"},
    {"stream", "-poll-mode stream", true, false, false, "stream/stream"},
    {"websocket", "-websocket", false, true, false, "websocket"},
    {"resume-batch", "-resume", false, false, true, "batch/batch"},
    {"resume-stream", "-resume -poll-mode stream", true, false, true, "stream/stream"},
    {"resume-websocket", "-resume -websocket", false, true, true, "websocket"},
};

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

std::pair<std::string, std::uint16_t> host_port(const std::string& url) {
  auto hp = url.substr(url.find("://") + 3);
  auto colon = hp.rfind(':');
  return {hp.substr(0, colon), static_cast<std::uint16_t>(std::stoi(hp.substr(colon + 1)))};
}

Connector connector(const std::string& url, const Variant& v) {
  Connector c(url);
  c.prefer_stream(v.stream).prefer_websocket(v.websocket).prefer_resume(v.resume).meta("client", "pollmux-cpp");
  return c;
}

}  // namespace

TEST_CASE(client_raw_echo) {
  const char* bin = testserver();
  if (!bin) return;
  for (const auto& v : kVariants) {
    check::Child server(std::string(bin) + " -mode raw " + v.flags);
    REQUIRE(!server.listen().empty());
    check::run_async([&](asio::any_io_executor) -> asio::awaitable<void> {
      auto conn = co_await connector(server.listen(), v).connect();
      CHECK_EQ_MSG(conn.transport(), std::string(v.transport), v.name);
      CHECK_EQ_MSG(conn.resumable(), v.resume, v.name);
      auto status = conn.status();
      Bytes data = pattern(3u << 20, 1);
      check::Tasks writer;
      writer.spawn(conn.get_executor(), [](Conn& c, const Bytes& d) -> asio::awaitable<void> {
        for (std::size_t at = 0; at < d.size(); at += 100000)
          co_await c.write(ByteView(d).subspan(at, std::min<std::size_t>(100000, d.size() - at)));
      }(conn, data));
      Bytes got(data.size());
      co_await check::with_timeout(read_exact(conn, got), 60s);
      CHECK_MSG(got == data, v.name);
      co_await writer.join(10s);
      co_await conn.close();
      CHECK_MSG(status.ended() == Ended::closed, v.name);
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(client_yamux_echo) {
  const char* bin = testserver();
  if (!bin) return;
  for (const auto& v : kVariants) {
    check::Child server(std::string(bin) + " -mode yamux-echo " + v.flags);
    REQUIRE(!server.listen().empty());
    check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto conn = co_await connector(server.listen(), v).connect();
      auto status = conn.status();
      auto sess = yamux::Session::client(std::move(conn));
      check::Tasks clients;
      for (std::uint32_t i = 0; i < 4; ++i) {
        clients.spawn(ex, [](yamux::Session sess, std::uint32_t i) -> asio::awaitable<void> {
          Bytes data = pattern((1u << 20) + i * 777, i);
          auto st = sess.open_stream();
          check::Tasks writer;
          writer.spawn(co_await asio::this_coro::executor, [](yamux::Stream& st, const Bytes& d) -> asio::awaitable<void> {
            co_await st.write(d);
            co_await st.close();
          }(st, data));
          Bytes got = co_await read_to_end(st);
          co_await writer.join(30s);
          CHECK_MSG(got == data, "stream " + std::to_string(i));
        }(sess, i));
      }
      co_await clients.join(60s);
      co_await sess.close();
      auto how = co_await check::with_timeout(status.wait(), 10s);
      CHECK_MSG(how == Ended::closed, v.name);
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(client_resume_after_cuts) {
  const char* bin = testserver();
  if (!bin) return;
  for (const auto& v : kVariants) {
    if (!v.resume) continue;
    check::Child server(std::string(bin) + " -mode raw " + v.flags);
    REQUIRE(!server.listen().empty());
    check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto hp = host_port(server.listen());
      CutProxy proxy(ex, hp.first, hp.second);
      asio::co_spawn(ex, proxy.run(), asio::detached);
      auto conn = co_await connector(proxy.url(), v).connect();
      auto status = conn.status();
      Bytes data = pattern(4u << 20, 2);
      check::Tasks writer;
      writer.spawn(ex, [](Conn& c, const Bytes& d) -> asio::awaitable<void> {
        for (std::size_t at = 0; at < d.size(); at += 65536) {
          co_await c.write(ByteView(d).subspan(at, std::min<std::size_t>(65536, d.size() - at)));
          co_await check::sleep_for(1ms);
        }
      }(conn, data));
      Bytes got(data.size());
      std::size_t at = 0;
      while (at < got.size()) {
        std::size_t n = co_await check::with_timeout(conn.read(std::span(got).subspan(at)), 60s);
        REQUIRE(n > 0);
        std::size_t before = at;
        at += n;
        if ((before < (1u << 20) && at >= (1u << 20)) || (before < (5u << 19) && at >= (5u << 19))) proxy.cut();
      }
      CHECK_MSG(got == data, v.name);
      CHECK_EQ_MSG(proxy.cuts(), 2, v.name);
      CHECK_MSG(!status.ended().has_value(), v.name);
      co_await writer.join(10s);
      co_await conn.close();
      CHECK_MSG(status.ended() == Ended::closed, v.name);
      proxy.stop();
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(client_cut_without_resume_fails) {
  const char* bin = testserver();
  if (!bin) return;
  for (const auto& v : kVariants) {
    if (v.resume) continue;
    check::Child server(std::string(bin) + " -mode raw " + v.flags);
    REQUIRE(!server.listen().empty());
    check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto hp = host_port(server.listen());
      CutProxy proxy(ex, hp.first, hp.second);
      asio::co_spawn(ex, proxy.run(), asio::detached);
      auto conn = co_await connector(proxy.url(), v).connect();
      auto status = conn.status();
      co_await conn.write(pattern(1000, 3));
      Bytes got(1000);
      co_await check::with_timeout(read_exact(conn, got), 10s);
      proxy.cut();
      auto how = co_await check::with_timeout(status.wait(), 30s);
      CHECK_MSG(how == Ended::failed, v.name);
      Bytes rest(16);
      CHECK_EQ_MSG(co_await conn.read(rest), std::size_t{0}, v.name);
      CHECK_THROWS_KIND(co_await conn.write(rest), ErrorKind::closed);
      proxy.stop();
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(client_server_closes) {
  const char* bin = testserver();
  if (!bin) return;
  for (const auto& v : kVariants) {
    check::Child server(std::string(bin) + " -mode raw -close-on BYE " + v.flags);
    REQUIRE(!server.listen().empty());
    check::run_async([&](asio::any_io_executor) -> asio::awaitable<void> {
      auto conn = co_await connector(server.listen(), v).connect();
      auto status = conn.status();
      co_await conn.write(ByteView(reinterpret_cast<const std::uint8_t*>("hello BYE"), 9));
      Bytes all = co_await check::with_timeout(read_to_end(conn), 30s);
      CHECK_MSG(all.size() <= 9, v.name);
      auto how = co_await check::with_timeout(status.wait(), 10s);
      CHECK_MSG(how == Ended::failed, v.name);
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(client_auth) {
  const char* bin = testserver();
  if (!bin) return;
  check::Child server(std::string(bin) + " -mode raw -token s3cret");
  REQUIRE(!server.listen().empty());
  check::run_async([&](asio::any_io_executor) -> asio::awaitable<void> {
    bool refused = false;
    try {
      co_await Connector(server.listen()).auth_token("wrong").connect();
    } catch (const Error& e) {
      refused = e.kind() == ErrorKind::unauthorized && e.status() == 401;
    }
    CHECK(refused);
    auto conn = co_await Connector(server.listen()).auth_token("s3cret").connect();
    co_await conn.write(ByteView(reinterpret_cast<const std::uint8_t*>("ok"), 2));
    Bytes got(2);
    co_await check::with_timeout(read_exact(conn, got), 10s);
    CHECK_EQ(std::string(got.begin(), got.end()), std::string("ok"));
    co_await conn.close();
  });
}
