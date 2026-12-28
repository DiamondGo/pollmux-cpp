// Interop with the Go reference's yamux (tests/interop/yamux-peer). Skipped
// unless POLLMUX_YAMUX_PEER names the peer binary; CMake sets it for the
// pollmux_interop test when Go is installed.

#include <cstdio>
#include <cstdlib>
#include <string>

#include "check.hpp"
#include "pollmux/error.hpp"
#include "pollmux/tcp_stream.hpp"
#include "pollmux/yamux.hpp"

#ifdef _WIN32
#define popen _popen
#define pclose _pclose
#endif

using namespace pollmux;
using namespace std::chrono_literals;

namespace {

Bytes pattern(std::size_t n, std::uint32_t seed) {
  Bytes b(n);
  for (std::size_t i = 0; i < n; ++i) b[i] = static_cast<std::uint8_t>((i * 31 + seed * 7) ^ (i >> 9));
  return b;
}

}  // namespace

TEST_CASE(interop_go_yamux) {
  const char* peer = std::getenv("POLLMUX_YAMUX_PEER");
  if (!peer || !*peer) {
    std::fprintf(stderr, "  skipped: POLLMUX_YAMUX_PEER is not set\n");
    return;
  }
  std::FILE* child = popen(peer, "r");
  REQUIRE(child != nullptr);
  char line[256] = {};
  bool listening = std::fgets(line, sizeof line, child) != nullptr;
  std::string addr = line;
  REQUIRE(listening && addr.rfind("LISTEN ", 0) == 0);
  addr = addr.substr(7, addr.find_last_not_of("\r\n") - 6);
  std::string host = addr.substr(0, addr.rfind(':'));
  auto port = static_cast<std::uint16_t>(std::stoi(addr.substr(addr.rfind(':') + 1)));

  check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto sess = yamux::Session::client(co_await TcpStream::connect(ex, host, port));
    check::Tasks accepted;
    accepted.spawn(ex, [](yamux::Session sess) -> asio::awaitable<void> {
      auto echo = co_await sess.accept_stream();
      Bytes data = co_await read_to_end(echo);
      CHECK_EQ(data.size(), std::size_t{1} << 20);
      co_await echo.write(data);
      co_await echo.close();
      auto verdict = co_await sess.accept_stream();
      Bytes v = co_await read_to_end(verdict);
      CHECK_EQ(std::string(v.begin(), v.end()), std::string("PASS"));
    }(sess));
    check::Tasks clients;
    for (std::uint32_t i = 0; i < 8; ++i) {
      clients.spawn(ex, [](yamux::Session sess, std::uint32_t i) -> asio::awaitable<void> {
        Bytes data = pattern((2u << 20) + i * 1000, i);
        auto st = sess.open_stream();
        check::Tasks writer;
        writer.spawn(co_await asio::this_coro::executor, [](yamux::Stream& st, const Bytes& data) -> asio::awaitable<void> {
          co_await st.write(data);
          co_await st.close();
        }(st, data));
        Bytes got = co_await read_to_end(st);
        co_await writer.join(30s);
        CHECK_MSG(got == data, "stream " + std::to_string(i));
      }(sess, i));
    }
    co_await clients.join(60s);
    co_await accepted.join(30s);
    co_await sess.close();
  });
  pclose(child);
}
