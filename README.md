# pollmux-cpp

A C++20 implementation of [pollmux](https://github.com/DiamondGo/pollmux-spec):
a bidirectional byte stream carried over plain HTTP/1.1 polling, streaming or
WebSocket, with optional yamux multiplexing and resumable sessions.

It aims to interoperate with every other implementation (Go, Rust, Python)
at every conformance level, and to stay small: the only required dependency
is standalone [Asio](https://think-async.com/Asio/) (header-only, fetched
automatically when not installed); OpenSSL is optional for `https`/`wss`.

**Status:** under development. Done so far: protocol types, frame and
WebSocket message codecs, JSON, the resumable byte layer, and yamux
(hashicorp/yamux v0.1.2 compatible, checked against the spec scenarios and
the Go implementation).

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
| `POLLMUX_ASIO_TAG` | `asio-1-38-2` | Asio release fetched when no system Asio 1.28+ is found |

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
