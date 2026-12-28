// pollmux-testserver: this library's server packaged for black-box tests.
//
// Takes the Go reference's pollmux-testserver flags, prints one line,
// "LISTEN http://host:port", once it accepts connections, and serves until
// killed. -mode:
//
// - raw: echo every byte of the session back; with -close-on, a read that
//   contains the marker closes the session instead.
// - yamux-echo: run a yamux server session and echo every stream.
// - yamux-open: run a yamux client session, open one stream, write
//   -greeting on it, then echo it.

#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>

#include "pollmux/error.hpp"
#include "pollmux/log.hpp"
#include "pollmux/server.hpp"
#include "pollmux/yamux.hpp"

using namespace pollmux;

namespace {

enum class Mode { raw, yamux_echo, yamux_open };

struct Args {
  std::string listen = "127.0.0.1:0";
  std::string prefix = "/tunnel";
  Mode mode = Mode::yamux_echo;
  std::string greeting = "hello\n";
  std::string close_on;
  ServerConfig config;
  std::string token;
  bool verbose = false;
};

struct Usage : std::runtime_error {
  using std::runtime_error::runtime_error;
};

constexpr const char* kUsage =
    "usage: pollmux-testserver [-listen addr] [-prefix /tunnel] [-mode raw|yamux-echo|yamux-open]\n"
    "  [-greeting text] [-close-on marker] [-poll-mode batch|stream] [-token t] [-poll-timeout d]\n"
    "  [-session-timeout d] [-poll-buffer n] [-max-send n] [-heartbeat d] [-stream-max-duration d]\n"
    "  [-websocket] [-resume] [-resume-grace d] [-v]";

/// A Go time.Duration string ("1.5s", "1m30s", "200ms", "0").
Duration parse_duration(std::string_view text) {
  auto bad = [&] { return Usage("invalid duration \"" + std::string(text) + "\""); };
  std::string_view s = text;
  if (!s.empty() && s.front() == '+') s.remove_prefix(1);
  if (!s.empty() && s.front() == '-') throw Usage("negative duration \"" + std::string(text) + "\"");
  if (s == "0") return Duration::zero();
  if (s.empty()) throw bad();
  double total = 0;
  while (!s.empty()) {
    std::size_t n = 0;
    while (n < s.size() && (std::isdigit(static_cast<unsigned char>(s[n])) || s[n] == '.')) ++n;
    if (n == 0) throw bad();
    double num;
    try {
      std::size_t used = 0;
      num = std::stod(std::string(s.substr(0, n)), &used);
      if (used != n) throw bad();
    } catch (const std::logic_error&) {
      throw bad();
    }
    s.remove_prefix(n);
    std::size_t u = 0;
    while (u < s.size() && !(std::isdigit(static_cast<unsigned char>(s[u])) || s[u] == '.')) ++u;
    std::string_view unit = s.substr(0, u);
    double scale;
    if (unit == "ns") scale = 1e-9;
    else if (unit == "us" || unit == "\xc2\xb5s" || unit == "\xce\xbcs") scale = 1e-6;
    else if (unit == "ms") scale = 1e-3;
    else if (unit == "s") scale = 1;
    else if (unit == "m") scale = 60;
    else if (unit == "h") scale = 3600;
    else throw bad();
    total += num * scale;
    s.remove_prefix(u);
  }
  return std::chrono::duration_cast<Duration>(std::chrono::duration<double>(total));
}

bool parse_bool(std::string_view t) {
  if (t == "1" || t == "t" || t == "T" || t == "true" || t == "TRUE" || t == "True") return true;
  if (t == "0" || t == "f" || t == "F" || t == "false" || t == "FALSE" || t == "False") return false;
  throw Usage("invalid boolean \"" + std::string(t) + "\"");
}

Args parse_args(int argc, char** argv) {
  Args a;
  for (int i = 1; i < argc; ++i) {
    std::string_view arg = argv[i];
    std::string_view name;
    if (arg.substr(0, 2) == "--")
      name = arg.substr(2);
    else if (arg.substr(0, 1) == "-")
      name = arg.substr(1);
    else
      throw Usage("unexpected argument \"" + std::string(arg) + "\"\n" + kUsage);
    std::optional<std::string> inline_value;
    if (auto eq = name.find('='); eq != std::string_view::npos) {
      inline_value = std::string(name.substr(eq + 1));
      name = name.substr(0, eq);
    }
    if (name == "websocket" || name == "resume" || name == "v") {
      bool on = inline_value ? parse_bool(*inline_value) : true;
      if (name == "v") a.verbose = on;
      else if (name == "websocket") a.config.enable_websocket = on;
      else a.config.enable_resume = on;
      continue;
    }
    std::string value;
    if (inline_value) {
      value = *inline_value;
    } else {
      if (i + 1 >= argc) throw Usage("flag needs an argument: -" + std::string(name));
      value = argv[++i];
    }
    auto num = [&] {
      try {
        std::size_t used = 0;
        auto n = std::stoull(value, &used);
        if (used != value.size()) throw std::invalid_argument("");
        return static_cast<std::size_t>(n);
      } catch (const std::logic_error&) {
        throw Usage("invalid value \"" + value + "\" for -" + std::string(name));
      }
    };
    auto& cfg = a.config;
    if (name == "listen") {
      a.listen = value;
    } else if (name == "prefix") {
      a.prefix = value;
    } else if (name == "mode") {
      if (value == "raw") a.mode = Mode::raw;
      else if (value == "yamux-echo") a.mode = Mode::yamux_echo;
      else if (value == "yamux-open") a.mode = Mode::yamux_open;
      else throw Usage("unknown -mode \"" + value + "\"");
    } else if (name == "greeting") {
      a.greeting = value;
    } else if (name == "close-on") {
      a.close_on = value;
    } else if (name == "poll-mode") {
      if (value == "batch") cfg.poll_mode = PollMode::batch;
      else if (value == "stream") cfg.poll_mode = PollMode::stream;
      else throw Usage("-poll-mode \"" + value + "\": only batch and stream are implemented");
    } else if (name == "token") {
      a.token = value;
    } else if (name == "poll-timeout" || name == "session-timeout" || name == "heartbeat" ||
               name == "stream-max-duration" || name == "resume-grace") {
      Duration d = parse_duration(value);
      if (d > Duration::zero()) {
        if (name == "poll-timeout") cfg.poll_timeout = d;
        else if (name == "session-timeout") cfg.session_timeout = d;
        else if (name == "heartbeat") cfg.heartbeat_interval = d;
        else if (name == "stream-max-duration") cfg.stream_max_duration = d;
        else cfg.resume_grace = d;
      }
    } else if (name == "poll-buffer" || name == "max-send") {
      std::size_t n = num();
      if (n > 0) (name == "poll-buffer" ? cfg.poll_buffer_bytes : cfg.max_send_bytes) = n;
    } else {
      throw Usage("flag provided but not defined: -" + std::string(name) + "\n" + kUsage);
    }
  }
  if (a.token.empty())
    if (const char* t = std::getenv("POLLMUX_TOKEN")) a.token = t;
  return a;
}

bool constant_time_eq(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  unsigned char acc = 0;
  for (std::size_t i = 0; i < a.size(); ++i) acc |= static_cast<unsigned char>(a[i] ^ b[i]);
  return acc == 0;
}

asio::awaitable<void> echo(AsyncStream& st) {
  std::vector<std::uint8_t> buf(64 << 10);
  try {
    for (;;) {
      std::size_t n = co_await st.read(buf);
      if (n == 0) break;
      co_await st.write(ByteView(buf.data(), n));
    }
    co_await st.close();
  } catch (const Error&) {
  }
}

asio::awaitable<void> echo_stream(yamux::Stream st) { co_await echo(st); }

asio::awaitable<void> raw(ServerSession s, std::string marker) {
  std::vector<std::uint8_t> buf(64 << 10);
  try {
    for (;;) {
      std::size_t n = co_await s.read(buf);
      if (n == 0) break;
      std::string_view chunk(reinterpret_cast<const char*>(buf.data()), n);
      if (!marker.empty() && chunk.find(marker) != std::string_view::npos) break;
      co_await s.write(ByteView(buf.data(), n));
    }
  } catch (const Error&) {
  }
  s.handle().close();
}

asio::awaitable<void> yamux_echo(ServerSession session) {
  auto handle = session.handle();
  auto ex = session.get_executor();
  auto sess = yamux::Session::server(std::move(session));
  try {
    for (;;) asio::co_spawn(ex, echo_stream(co_await sess.accept_stream()), asio::detached);
  } catch (const Error&) {
  }
  co_await sess.close();
  handle.close();
}

asio::awaitable<void> yamux_open(ServerSession session, std::string greeting) {
  auto handle = session.handle();
  auto sess = yamux::Session::client(std::move(session));
  bool opened = false;
  try {
    auto st = sess.open_stream();
    co_await st.write(ByteView(reinterpret_cast<const std::uint8_t*>(greeting.data()), greeting.size()));
    opened = true;
    co_await echo(st);
  } catch (const Error&) {
  }
  if (opened) co_await sess.closed();
  co_await sess.close();
  handle.close();
}

class TestApp final : public Application {
 public:
  explicit TestApp(const Args& a) : mode_(a.mode), greeting_(a.greeting), close_on_(a.close_on), token_(a.token) {}

  asio::awaitable<Meta> authenticate(const Headers& headers, const ConnectRequest&) override {
    if (!token_.empty()) {
      std::string want = "Bearer " + token_;
      if (!constant_time_eq(headers.get("Authorization").value_or(""), want)) throw StatusError(401, "bad token");
    }
    co_return Meta{};
  }

  asio::awaitable<void> on_connect(ServerSession session) override {
    auto ex = session.get_executor();
    switch (mode_) {
      case Mode::raw:
        asio::co_spawn(ex, raw(std::move(session), close_on_), asio::detached);
        break;
      case Mode::yamux_echo:
        asio::co_spawn(ex, yamux_echo(std::move(session)), asio::detached);
        break;
      case Mode::yamux_open:
        asio::co_spawn(ex, yamux_open(std::move(session), greeting_), asio::detached);
        break;
    }
    co_return;
  }

 private:
  Mode mode_;
  std::string greeting_;
  std::string close_on_;
  std::string token_;
};

asio::ip::tcp::endpoint parse_listen(const std::string& s) {
  auto colon = s.rfind(':');
  if (colon == std::string::npos) throw Usage("invalid -listen \"" + s + "\"");
  std::string host = s.substr(0, colon);
  if (host.size() >= 2 && host.front() == '[' && host.back() == ']') host = host.substr(1, host.size() - 2);
  if (host.empty() || host == "localhost") host = host.empty() ? "0.0.0.0" : "127.0.0.1";
  std::error_code ec;
  auto addr = asio::ip::make_address(host, ec);
  if (ec) throw Usage("invalid -listen host \"" + host + "\"");
  int port = 0;
  try {
    port = std::stoi(s.substr(colon + 1));
  } catch (const std::logic_error&) {
    throw Usage("invalid -listen port in \"" + s + "\"");
  }
  return {addr, static_cast<std::uint16_t>(port)};
}

}  // namespace

int main(int argc, char** argv) {
  Args a;
  asio::ip::tcp::endpoint ep;
  try {
    a = parse_args(argc, argv);
    a.config.check();
    ep = parse_listen(a.listen);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "pollmux-testserver: %s\n", e.what());
    return 2;
  }
  if (a.verbose) {
    set_log_handler([](LogLevel level, std::string_view msg) {
      static const char* names[] = {"DEBUG", "INFO", "WARN", "ERROR"};
      std::fprintf(stderr, "%s %.*s\n", names[static_cast<int>(level)], static_cast<int>(msg.size()), msg.data());
    });
  }
  try {
    asio::io_context io(1);
    Server server(io.get_executor(), a.config, std::make_shared<TestApp>(a));
    auto bound = server.listen(ep, a.prefix);
    std::string host = bound.address().is_v6() ? "[" + bound.address().to_string() + "]" : bound.address().to_string();
    std::printf("LISTEN http://%s:%u\n", host.c_str(), static_cast<unsigned>(bound.port()));
    std::fflush(stdout);
    asio::signal_set signals(io, SIGINT, SIGTERM);
    signals.async_wait([&](const std::error_code&, int) {
      server.close_all();
      server.stop();
      io.stop();
    });
    io.run();
  } catch (const std::exception& e) {
    std::fprintf(stderr, "pollmux-testserver: %s\n", e.what());
    return 1;
  }
  return 0;
}
