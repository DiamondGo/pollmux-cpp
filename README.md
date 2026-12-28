# pollmux-cpp

A C++20 implementation of [pollmux](https://github.com/DiamondGo/pollmux-spec):
a bidirectional byte stream carried over plain HTTP/1.1 polling, streaming or
WebSocket, with optional yamux multiplexing and resumable sessions.

It interoperates with every other implementation (Go, Rust, Python) at
every conformance level, and stays small: the only required dependency
is standalone [Asio](https://think-async.com/Asio/) (header-only, fetched
automatically when not installed); OpenSSL is optional for `https`/`wss`.

**Status:** client and server at every conformance level (L0–L4: batch,
streamed download, streamed upload with the probe, WebSocket, resumable
sessions), with yamux compatible with hashicorp/yamux v0.1.2. Tested on
Linux (GCC, Clang with ASan/UBSan and TSan), macOS and Windows (MSVC).

## Interoperability

Checked in CI, both directions (this client against each server, each
client against this server):

| Peer | How |
| --- | --- |
| Go reference v0.2.6 | its conformance and external interop suites against `pollmux-testserver` |
| Go reference v0.1.0 – v0.2.6 | `scripts/go-compat.sh`, every release |
| [pollmux-rs](https://github.com/DiamondGo/pollmux-rs) | its interop tests, and this client against its testserver |
| [pollmux-py](https://github.com/DiamondGo/pollmux-py) | likewise |

Old Go releases have bugs no client can work around, which the matrix skips:
v0.1.0 ends a streamed poll on a closed session with End instead of Gone (a
server-side close goes unnoticed); v0.1.2 has streamed upload but predates
the probe and takes its filler for data (configure
`upload_stream_preference(UploadPreference::stream)` or `batch` against it);
v0.2.1 can fail to detach an idle WebSocket, so resuming it may answer 503
until the grace runs out.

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
transports the session uses (`conn.transport()`). For `https`/`wss` the
system roots are trusted (on Windows, the system store too); `ca_file` adds
a private CA and `danger_accept_invalid_certs` turns verification off.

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

## Using it

From CMake, with `FetchContent` (or `add_subdirectory` on a checkout):

```cmake
include(FetchContent)
FetchContent_Declare(pollmux GIT_REPOSITORY https://github.com/DiamondGo/pollmux-cpp GIT_TAG v0.1.0)
FetchContent_MakeAvailable(pollmux)
target_link_libraries(your_app PRIVATE pollmux::pollmux)
```

As a subproject it builds neither its tests nor the testserver.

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

Needs a C++20 compiler with coroutines. CI builds and tests with GCC 13 and
Clang 18 on Ubuntu 24.04, Apple Clang on macOS, and MSVC (Visual Studio
2026) on Windows; the Windows build also cross-compiles with MinGW-w64.
On Windows, timers follow the system tick (about 15 ms unless the
application raises the timer resolution), which coarsens the 2 ms
coalescing window but changes nothing else.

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
