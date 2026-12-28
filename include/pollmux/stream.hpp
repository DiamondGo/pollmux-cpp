#pragma once

// The byte-stream interface shared by pollmux connections, yamux streams and
// anything a yamux session can run over.

#include <cstddef>
#include <cstdint>
#include <span>

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>

#include "pollmux/protocol.hpp"

namespace pollmux {

/// A bidirectional byte stream used from coroutines on its executor. All
/// operations throw pollmux::Error on failure. At most one read and one
/// write may be in progress at a time.
class AsyncStream {
 public:
  virtual ~AsyncStream() = default;

  virtual asio::any_io_executor get_executor() const = 0;
  /// Reads up to buf.size() (> 0) bytes; returns 0 at the end of the stream.
  virtual asio::awaitable<std::size_t> read(std::span<std::uint8_t> buf) = 0;
  /// Writes all of data.
  virtual asio::awaitable<void> write(ByteView data) = 0;
  /// Ends the write direction; reading may continue where the stream
  /// supports half-close. Idempotent.
  virtual asio::awaitable<void> close() = 0;
};

/// Fills buf completely; throws Error (closed) if the stream ends first.
asio::awaitable<void> read_exact(AsyncStream& s, std::span<std::uint8_t> buf);

/// Reads until the end of the stream; throws Error (io) past limit bytes.
asio::awaitable<Bytes> read_to_end(AsyncStream& s, std::size_t limit = SIZE_MAX);

}  // namespace pollmux
