// The server in process, driven by this library's client.

#include <string>
#include <vector>

#include <asio/detached.hpp>

#include "check.hpp"
#include "pollmux/client.hpp"
#include "pollmux/server.hpp"
#include "pollmux/yamux.hpp"
#include "proxy.hpp"

using namespace pollmux;
using namespace std::chrono_literals;

namespace {

Bytes pattern(std::size_t n, std::uint32_t seed) {
  Bytes b(n);
  for (std::size_t i = 0; i < n; ++i) b[i] = static_cast<std::uint8_t>((i * 13 + seed * 5) ^ (i >> 11));
  return b;
}

struct Variant {
  const char* name;
  PollMode poll_mode;
  bool websocket, resume;
  const char* transport;
};

const Variant kVariants[] = {
    {"batch", PollMode::batch, false, false, "batch/batch"},
    {"stream", PollMode::stream, false, false, "stream/stream"},
    {"websocket", PollMode::batch, true, false, "websocket"},
    {"resume-batch", PollMode::batch, false, true, "batch/batch"},
    {"resume-stream", PollMode::stream, false, true, "stream/stream"},
    {"resume-websocket", PollMode::batch, true, true, "websocket"},
};

ServerConfig config(const Variant& v) {
  ServerConfig c;
  c.poll_mode = v.poll_mode;
  c.enable_websocket = v.websocket;
  c.enable_resume = v.resume;
  c.poll_timeout = 2s;
  c.heartbeat_interval = 500ms;
  c.stream_max_duration = 3s;
  return c;
}

Connector connector(const std::string& url, const Variant& v) {
  Connector c(url);
  c.prefer_stream(v.poll_mode == PollMode::stream).prefer_websocket(v.websocket).prefer_resume(v.resume);
  c.meta("client", "pollmux-cpp");
  return c;
}

asio::awaitable<void> echo(ServerSession s) {
  std::vector<std::uint8_t> buf(32 << 10);
  try {
    for (;;) {
      std::size_t n = co_await s.read(buf);
      if (n == 0) break;
      co_await s.write(ByteView(buf.data(), n));
    }
  } catch (const Error&) {
  }
}

asio::awaitable<void> yamux_echo_stream(yamux::Stream st) {
  try {
    Bytes all = co_await read_to_end(st);
    co_await st.write(all);
    co_await st.close();
  } catch (const Error&) {
  }
}

asio::awaitable<void> yamux_echo(ServerSession s) {
  auto ex = s.get_executor();
  auto sess = yamux::Session::server(std::move(s));
  try {
    for (;;) asio::co_spawn(ex, yamux_echo_stream(co_await sess.accept_stream()), asio::detached);
  } catch (const Error&) {
  }
}

class EchoApp final : public Application {
 public:
  bool yamux = false;
  std::string token;
  std::vector<std::string> connected;
  std::vector<DisconnectReason> disconnects;

  asio::awaitable<Meta> authenticate(const Headers& headers, const ConnectRequest&) override {
    if (!token.empty() && headers.get("Authorization").value_or("") != "Bearer " + token)
      throw StatusError(403, "forbidden");
    Meta m;
    m.emplace("server", "pollmux-cpp");
    co_return m;
  }

  asio::awaitable<void> on_connect(ServerSession s) override {
    connected.push_back(s.id());
    auto ex = s.get_executor();
    if (yamux)
      asio::co_spawn(ex, yamux_echo(std::move(s)), asio::detached);
    else
      asio::co_spawn(ex, echo(std::move(s)), asio::detached);
    co_return;
  }

  void on_disconnect(const SessionHandle&, DisconnectReason reason) override { disconnects.push_back(reason); }
};

std::string url_of(const asio::ip::tcp::endpoint& ep) {
  return "http://127.0.0.1:" + std::to_string(ep.port());
}

asio::ip::tcp::endpoint loopback() { return {asio::ip::make_address("127.0.0.1"), 0}; }

}  // namespace

TEST_CASE(server_raw_echo) {
  for (const auto& v : kVariants) {
    check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto app = std::make_shared<EchoApp>();
      Server server(ex, config(v), app);
      auto url = url_of(server.listen(loopback()));
      auto conn = co_await connector(url, v).connect();
      CHECK_EQ_MSG(conn.transport(), std::string(v.transport), v.name);
      CHECK_EQ_MSG(conn.resumable(), v.resume, v.name);
      CHECK_EQ_MSG(conn.meta().count("server"), std::size_t{1}, v.name);
      REQUIRE(app->connected.size() == 1);
      auto handle = server.get(app->connected[0]);
      REQUIRE(handle.has_value());
      CHECK_EQ_MSG(handle->meta().count("client"), std::size_t{1}, v.name);
      CHECK_EQ_MSG(handle->websocket(), v.websocket, v.name);
      CHECK_EQ_MSG(handle->resumable(), v.resume, v.name);

      auto status = conn.status();
      Bytes data = pattern(2u << 20, 1);
      check::Tasks writer;
      writer.spawn(ex, [](Conn& c, const Bytes& d) -> asio::awaitable<void> {
        for (std::size_t at = 0; at < d.size(); at += 70000)
          co_await c.write(ByteView(d).subspan(at, std::min<std::size_t>(70000, d.size() - at)));
      }(conn, data));
      Bytes got(data.size());
      co_await check::with_timeout(read_exact(conn, got), 60s);
      CHECK_MSG(got == data, v.name);
      co_await writer.join(10s);
      co_await conn.close();
      CHECK_MSG(status.ended() == Ended::closed, v.name);
      CHECK_MSG(app->disconnects.size() == 1 && app->disconnects[0] == DisconnectReason::client_delete, v.name);
      CHECK_MSG(server.sessions().empty(), v.name);
      server.stop();
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(server_yamux_echo) {
  for (const auto& v : kVariants) {
    check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto app = std::make_shared<EchoApp>();
      app->yamux = true;
      Server server(ex, config(v), app);
      auto conn = co_await connector(url_of(server.listen(loopback())), v).connect();
      auto status = conn.status();
      auto sess = yamux::Session::client(std::move(conn));
      check::Tasks clients;
      for (std::uint32_t i = 0; i < 4; ++i) {
        clients.spawn(ex, [](yamux::Session sess, std::uint32_t i) -> asio::awaitable<void> {
          Bytes data = pattern((512u << 10) + i * 1001, i);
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
      server.close_all();
      server.stop();
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(server_resume_after_cuts) {
  for (const auto& v : kVariants) {
    if (!v.resume) continue;
    check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto app = std::make_shared<EchoApp>();
      Server server(ex, config(v), app);
      auto ep = server.listen(loopback());
      check::CutProxy proxy(ex, "127.0.0.1", ep.port());
      asio::co_spawn(ex, proxy.run(), asio::detached);
      auto conn = co_await connector(proxy.url(), v).connect();
      auto status = conn.status();
      Bytes data = pattern(3u << 20, 2);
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
        if ((before < (1u << 20) && at >= (1u << 20)) || (before < (2u << 20) && at >= (2u << 20))) proxy.cut();
      }
      CHECK_MSG(got == data, v.name);
      CHECK_EQ_MSG(proxy.cuts(), 2, v.name);
      CHECK_MSG(!status.ended().has_value(), v.name);
      CHECK_MSG(app->disconnects.empty(), v.name);
      co_await writer.join(10s);
      co_await conn.close();
      CHECK_MSG(status.ended() == Ended::closed, v.name);
      proxy.stop();
      server.stop();
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(server_close_session_ends_client) {
  for (const auto& v : kVariants) {
    check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto app = std::make_shared<EchoApp>();
      Server server(ex, config(v), app);
      auto conn = co_await connector(url_of(server.listen(loopback())), v).connect();
      auto status = conn.status();
      co_await conn.write(pattern(100, 4));
      Bytes got(100);
      co_await check::with_timeout(read_exact(conn, got), 10s);
      auto handle = server.get(conn.session_id());
      REQUIRE(handle.has_value());
      CHECK(server.close_session(*handle, DisconnectReason::evicted));
      CHECK(!server.close_session(*handle, DisconnectReason::evicted));
      auto how = co_await check::with_timeout(status.wait(), 10s);
      CHECK_MSG(how == Ended::failed, v.name);
      CHECK_MSG(app->disconnects.size() == 1 && app->disconnects[0] == DisconnectReason::evicted, v.name);
      CHECK_MSG(server.sessions().empty(), v.name);
      server.stop();
    });
    std::fprintf(stderr, "  %s ok\n", v.name);
  }
}

TEST_CASE(server_rejects_bad_auth) {
  check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto app = std::make_shared<EchoApp>();
    app->token = "s3cret";
    Server server(ex, ServerConfig{}, app);
    auto url = url_of(server.listen(loopback()));
    int status = 0;
    try {
      co_await Connector(url).auth_token("wrong").connect();
    } catch (const Error& e) {
      status = e.status();
    }
    CHECK_EQ(status, 403);
    CHECK(app->connected.empty());
    auto conn = co_await Connector(url).auth_token("s3cret").connect();
    co_await conn.write(ByteView(reinterpret_cast<const std::uint8_t*>("ok"), 2));
    Bytes got(2);
    co_await check::with_timeout(read_exact(conn, got), 10s);
    CHECK_EQ(std::string(got.begin(), got.end()), std::string("ok"));
    co_await conn.close();
    server.stop();
  });
}

TEST_CASE(server_sweeps_abandoned_sessions) {
  check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto app = std::make_shared<EchoApp>();
    ServerConfig cfg;
    cfg.session_timeout = 500ms;
    cfg.sweep_interval = 100ms;
    cfg.poll_timeout = 200ms;
    Server server(ex, cfg, app);
    auto ep = server.listen(loopback());
    check::CutProxy proxy(ex, "127.0.0.1", ep.port());
    asio::co_spawn(ex, proxy.run(), asio::detached);
    {
      auto conn = co_await Connector(proxy.url()).connect();
      proxy.stop();
      CHECK_EQ(server.sessions().size(), std::size_t{1});
      co_await check::sleep_for(1500ms);
      CHECK(server.sessions().empty());
      CHECK(app->disconnects.size() == 1 && app->disconnects[0] == DisconnectReason::evicted);
    }
    server.stop();
  });
}
