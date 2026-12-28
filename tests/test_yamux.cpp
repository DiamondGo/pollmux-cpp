#include <optional>

#include "../src/duplex.hpp"
#include "check.hpp"
#include "pollmux/error.hpp"
#include "pollmux/yamux.hpp"
#include "vectors.hpp"

using namespace pollmux;
using namespace std::chrono_literals;
using check::run_async;
using check::with_timeout;
using vectors::hex_field;

namespace {

Bytes bytes(std::string_view s) { return Bytes(s.begin(), s.end()); }

// GCC 15 can leave the hidden object of a structured binding declared in a
// coroutine undestroyed, so the coroutines below bind pairs explicitly.
std::pair<yamux::Session, yamux::Session> session_pair(asio::any_io_executor ex) {
  auto [a, b] = detail::duplex_pair(ex);
  return {yamux::Session::client(a), yamux::Session::server(b)};
}

// yamux.json scenarios, with this yamux in the reference's place: the
// harness plays the peer, and this implementation must produce exactly what
// the reference produced (pollmux-spec vectors/README.md, use 2).
asio::awaitable<void> step(const json::Value& s, AsyncStream& peer, yamux::Session& session,
                           std::optional<yamux::Stream>& stream) {
  std::string op = s.str("op");
  Bytes want = hex_field(s, "hex");
  if (op == "send") {
    Bytes b = want;
    b.resize(want.size() + s.u64("filler_zeros"), 0);
    co_await peer.write(b);
  } else if (op == "expect") {
    Bytes got(want.size());
    co_await read_exact(peer, got);
    CHECK_EQ_MSG(got, want, op);
  } else if (op == "expect_closed") {
    Bytes got = co_await read_to_end(peer);
    CHECK_MSG(got.empty() || got == want, "got " + check::hex(got));
  } else if (op == "ref_accept") {
    stream.emplace(co_await session.accept_stream());
  } else if (op == "ref_open") {
    stream.emplace(session.open_stream());
  } else if (op == "ref_open_fails") {
    CHECK_THROWS_KIND(session.open_stream(), ErrorKind::closed);
  } else if (op == "ref_write") {
    co_await stream->write(want);
  } else if (op == "ref_read") {
    Bytes got(want.size());
    co_await read_exact(*stream, got);
    CHECK_EQ_MSG(got, want, op);
  } else if (op == "ref_read_zeros") {
    Bytes got(s.u64("count"), 1);
    co_await read_exact(*stream, got);
    CHECK(std::all_of(got.begin(), got.end(), [](std::uint8_t b) { return b == 0; }));
  } else if (op == "ref_read_eof") {
    std::uint8_t b[16];
    CHECK_EQ(co_await stream->read(b), 0u);
  } else if (op == "ref_read_reset") {
    std::uint8_t b[16];
    bool failed = false;
    try {
      co_await stream->read(b);
    } catch (const Error&) {
      failed = true;
    }
    CHECK_MSG(failed, "read after reset must fail");
  } else if (op == "ref_close") {
    co_await stream->close();
  } else {
    throw std::runtime_error("unknown op " + op);
  }
}

}  // namespace

TEST_CASE(yamux_frames) {
  for (auto& c : vectors::cases(vectors::load("yamux.json"), "frames")) {
    auto h = yamux::encode_header(static_cast<std::uint8_t>(c.u64("type")), static_cast<std::uint16_t>(c.u64("flags")),
                                  static_cast<std::uint32_t>(c.u64("stream_id")),
                                  static_cast<std::uint32_t>(c.u64("length")));
    Bytes got(h.begin(), h.end());
    Bytes payload = hex_field(c, "payload_hex");
    got.insert(got.end(), payload.begin(), payload.end());
    CHECK_EQ_MSG(check::hex(got), c.str("hex"), c.str("name"));
  }
}

TEST_CASE(yamux_scenarios) {
  for (auto& sc : vectors::cases(vectors::load("yamux.json"), "scenarios")) {
    int before = check::failures;
    run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
      auto ourspeer_ = detail::duplex_pair(ex);
      auto& ours = ourspeer_.first;
      auto& peer = ourspeer_.second;
      yamux::Session session(ours, sc.str("reference_role") == "client");
      ours.reset();
      std::optional<yamux::Stream> stream;
      int i = 0;
      for (auto& s : *sc.find("steps")->as_array()) {
        try {
          co_await with_timeout(step(s, *peer, session, stream), 5s);
        } catch (const std::exception& e) {
          check::fail(__FILE__, __LINE__, sc.str("name") + " step " + std::to_string(i) + " " + s.str("op") + ": " + e.what());
          break;
        }
        ++i;
      }
      stream.reset();
      co_await session.close();
    });
    if (check::failures != before) std::fprintf(stderr, "  in scenario %s\n", sc.str("name").c_str());
  }
}

TEST_CASE(yamux_half_close_both_ways) {
  run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto cs_ = session_pair(ex);
    auto& c = cs_.first;
    auto& s = cs_.second;
    auto a = c.open_stream();
    co_await a.write(bytes("ping"));
    co_await a.close();
    auto b = co_await s.accept_stream();
    CHECK_EQ(co_await read_to_end(b), bytes("ping"));
    co_await b.write(bytes("pong"));
    co_await b.close();
    CHECK_EQ(co_await read_to_end(a), bytes("pong"));
    CHECK_THROWS_KIND(co_await a.write(bytes("x")), ErrorKind::closed);
  });
}

TEST_CASE(yamux_window_backpressure_with_slow_reader) {
  run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto cs_ = session_pair(ex);
    auto& c = cs_.first;
    auto& s = cs_.second;
    Bytes data(3000000);
    for (std::size_t i = 0; i < data.size(); ++i) data[i] = static_cast<std::uint8_t>(i * 7);
    check::Tasks tasks;
    tasks.spawn(ex, [](yamux::Session c, const Bytes& data) -> asio::awaitable<void> {
      auto a = c.open_stream();
      co_await a.write(data);
      co_await a.close();
    }(c, data));
    auto b = co_await s.accept_stream();
    co_await check::sleep_for(100ms);
    CHECK_MSG(!tasks.done(), "writer must block once the window is used");
    Bytes got;
    std::uint8_t buf[10000];
    for (;;) {
      std::size_t n = co_await b.read(buf);
      if (n == 0) break;
      got.insert(got.end(), buf, buf + n);
    }
    CHECK(got == data);
    co_await tasks.join(5s);
  });
}

TEST_CASE(yamux_dropping_an_open_stream_resets_it) {
  run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto cs_ = session_pair(ex);
    auto& c = cs_.first;
    auto& s = cs_.second;
    std::optional<yamux::Stream> a(c.open_stream());
    auto b = co_await s.accept_stream();
    a.reset();
    std::uint8_t buf[4];
    CHECK_THROWS_KIND(co_await with_timeout(b.read(buf), 5s), ErrorKind::reset);
  });
}

TEST_CASE(yamux_closing_the_session_ends_streams_and_peer) {
  run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto cs_ = session_pair(ex);
    auto& c = cs_.first;
    auto& s = cs_.second;
    auto a = c.open_stream();
    auto b = co_await s.accept_stream();
    co_await c.close();
    CHECK(c.is_closed());
    co_await with_timeout(s.closed(), 5s);
    std::uint8_t buf[4];
    CHECK_EQ(co_await b.read(buf), 0u);
    CHECK_EQ(co_await a.read(buf), 0u);
    CHECK_THROWS_KIND(co_await a.write(bytes("x")), ErrorKind::closed);
    CHECK_THROWS_KIND(c.open_stream(), ErrorKind::closed);
    CHECK_THROWS_KIND(co_await s.accept_stream(), ErrorKind::closed);
  });
}

TEST_CASE(yamux_dropping_the_session_closes_it) {
  run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto ab_ = detail::duplex_pair(ex);
    auto& a = ab_.first;
    auto& b = ab_.second;
    std::optional<yamux::Session> c(yamux::Session::client(a));
    auto s = yamux::Session::server(b);
    a.reset();
    b.reset();
    c.reset();
    co_await with_timeout(s.closed(), 5s);
  });
}

TEST_CASE(yamux_go_away_refuses_new_streams) {
  run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto cs_ = session_pair(ex);
    auto& c = cs_.first;
    auto& s = cs_.second;
    s.go_away();
    auto a = c.open_stream();
    std::vector<yamux::Stream> extra;
    for (int i = 0; i < 100; ++i) {
      try {
        extra.push_back(c.open_stream());
      } catch (const Error&) {
        break;
      }
      co_await check::sleep_for(10ms);
    }
    CHECK_THROWS_KIND(c.open_stream(), ErrorKind::closed);
    co_await a.write(bytes("still works"));
    auto b = co_await s.accept_stream();
    Bytes got(11);
    co_await read_exact(b, got);
    CHECK_EQ(got, bytes("still works"));
  });
}

TEST_CASE(yamux_many_concurrent_streams) {
  run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto cs_ = session_pair(ex);
    auto& c = cs_.first;
    auto& s = cs_.second;
    check::Tasks server;
    server.spawn(ex, [](yamux::Session s, asio::any_io_executor ex) -> asio::awaitable<void> {
      check::Tasks handlers;
      for (;;) {
        std::optional<yamux::Stream> st;
        try {
          st.emplace(co_await s.accept_stream());
        } catch (const Error&) {
          break;
        }
        handlers.spawn(ex, [](yamux::Stream st) -> asio::awaitable<void> {
          Bytes buf = co_await read_to_end(st);
          co_await st.write(buf);
          co_await st.close();
        }(std::move(*st)));
      }
      co_await handlers.join(20s);
    }(s, ex));
    check::Tasks clients;
    for (std::uint32_t i = 0; i < 64; ++i) {
      clients.spawn(ex, [](yamux::Session c, std::uint32_t i) -> asio::awaitable<void> {
        Bytes data(i * 5000);
        for (std::uint32_t j = 0; j < data.size(); ++j) data[j] = static_cast<std::uint8_t>(i + j);
        auto st = c.open_stream();
        co_await st.write(data);
        co_await st.close();
        Bytes got = co_await read_to_end(st);
        CHECK(got == data);
      }(c, i));
    }
    co_await clients.join(20s);
    co_await c.close();
    co_await server.join(5s);
  });
}
