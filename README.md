# pollmux-cpp

A C++20 implementation of [pollmux](https://github.com/DiamondGo/pollmux-spec):
a bidirectional byte stream carried over plain HTTP/1.1 polling, streaming or
WebSocket, with optional yamux multiplexing and resumable sessions.

It aims to interoperate with every other implementation (Go, Rust, Python)
at every conformance level, and to stay small: the only required dependency
is standalone [Asio](https://think-async.com/Asio/) (header-only, fetched
automatically when not installed); OpenSSL is optional for `https`/`wss`.

**Status:** under development. Done so far: protocol types, frame and
WebSocket message codecs, JSON, the resumable byte layer, yamux
(hashicorp/yamux v0.1.2 compatible, checked against the spec scenarios and
the Go implementation), and the client at every level — batch and streamed
directions with the upload probe, WebSocket, and resume — checked against
the Go reference server — and the server at every level, which passes the Go
reference's conformance and external interop suites.

## Client

```cpp
#include <pollmux/client.hpp>
#include <pollmux/yamux.hpp>

asio::awaitable<void> run() {
  auto conn = co_await pollmux::Connector("https://example.com")
                  .auth_token("secret")
                  .prefer_stream(true)
                  .prefer_websocket(true)
                  .prefer_resume(true)
                  .connect();
  auto status = conn.status();
  auto session = pollmux::yamux::Session::client(std::move(conn));
  auto stream = session.open_stream();
  // ...
}
```

`Conn` is an `AsyncStream`; the server decides which of the preferred
transports the session uses (`conn.transport()`).

## Server

```cpp
#include <pollmux/server.hpp>

class App final : public pollmux::Application {
  asio::awaitable<void> on_connect(pollmux::ServerSession session) override {
    auto ex = session.get_executor();
    asio::co_spawn(ex, serve(std::move(session)), asio::detached);
    co_return;
  }
};

pollmux::ServerConfig cfg;
cfg.poll_mode = pollmux::PollMode::stream;
cfg.enable_websocket = true;
cfg.enable_resume = true;
pollmux::Server server(io.get_executor(), cfg, std::make_shared<App>());
server.listen({asio::ip::make_address("0.0.0.0"), 8080}, "/tunnel");
```

`ServerSession` is an `AsyncStream` too; wrap it in
`pollmux::yamux::Session::server` for multiplexing. `Application` can also
override `authenticate` (throw `StatusError` to reject), `on_poll`,
`on_poll_dropped` and `on_disconnect`.

`tools/pollmux-testserver` is the server packaged for black-box tests, with
the Go reference's flags. To run the Go conformance suite against it:

```sh
cd pollmux   # github.com/DiamondGo/pollmux
POLLMUX_CONFORMANCE_SERVER=/path/to/build/tools/pollmux-testserver \
POLLMUX_CONFORMANCE_OFFERS=websocket,resume go test -run 'Conformance|External' .
```

## Building

```sh
cmake -G Ninja -B build
cmake --build build
ctest --test-dir build
```

Options:

| Option | Default | Meaning |
| --- | --- | --- |
| `POLLMUX_TLS` | `AUTO` | `ON`, `OFF` or `AUTO`: TLS through OpenSSL |
| `POLLMUX_BUILD_TESTS` | top-level only | Build the tests |
| `POLLMUX_BUILD_TESTSERVER` | top-level only | Build `tools/pollmux-testserver` |
| `POLLMUX_ASIO_TAG` | `asio-1-38-2` | Asio release fetched when no system Asio 1.28+ is found |
| `POLLMUX_GO_INTEROP` | on if Go is found | Build the Go peers and run the interop tests |
| `POLLMUX_GO_REFERENCE` | `v0.2.6` | Version of the Go reference the client tests run against |

Supported toolchains: GCC 11+, Clang 14+, Apple Clang 15+, MSVC 2022.

## Concurrency

Objects belonging to one connection or server run on one executor: a
single-threaded `io_context`, or a strand. Call them from coroutines on that
same executor.

## Specification

The normative test vectors are copied into `spec/vectors`, pinned by
`spec/SPEC_VERSION`. Run `scripts/sync-spec.sh` to update them and
`scripts/sync-spec.sh --check` to verify the copy.

## License

See [LICENSE](LICENSE).
