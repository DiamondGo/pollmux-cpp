#pragma once

// An unbounded byte queue between a transport and the application side,
// with the reference's BufferedPipe semantics. Writes never block: what
// bounds a pipe is yamux flow control upstream. Every read takes its bytes
// synchronously after its last suspension, so cancelling a read loses
// nothing.

#include <cstddef>
#include <optional>
#include <string>

#include "pollmux/protocol.hpp"
#include "signal.hpp"

namespace pollmux::detail {

/// A FIFO of bytes: append at the back, take from the front.
class ByteQueue {
 public:
  std::size_t size() const { return buf_.size() - head_; }
  bool empty() const { return size() == 0; }
  void push(ByteView data);
  Bytes take(std::size_t n);
  /// Moves up to dst.size() bytes into dst; returns how many.
  std::size_t take_into(std::span<std::uint8_t> dst);
  /// Copies bytes [pos, pos + n) without removing them.
  Bytes peek(std::size_t pos, std::size_t n) const;
  void drop(std::size_t n);
  void clear() {
    buf_.clear();
    buf_.shrink_to_fit();
    head_ = 0;
  }

 private:
  Bytes buf_;
  std::size_t head_ = 0;
};

enum class Wait {
  /// Bytes are buffered; take them before the next suspension.
  ready,
  timeout,
  /// Closed and drained.
  closed,
  /// interrupt() was called: re-check state and wait again.
  interrupted,
};

class Pipe {
 public:
  explicit Pipe(asio::any_io_executor ex) : sig_(ex), space_sig_(std::move(ex)) {}

  /// False once closed.
  bool write(ByteView data);
  void close();
  bool closed() const { return closed_; }
  /// Makes the current or next wait_available return interrupted.
  /// Level-triggered; a spurious one is harmless.
  void interrupt();
  Bytes take(std::size_t n);
  std::size_t size() const { return buf_.size(); }

  /// Up to n bytes; empty once closed and drained.
  asio::awaitable<Bytes> read(std::size_t n);
  /// Up to dst.size() bytes into dst; 0 once closed and drained.
  asio::awaitable<std::size_t> read_into(std::span<std::uint8_t> dst);
  /// Waits up to timeout for the first byte, then up to coalesce for more
  /// unless n bytes are already there. A pending interrupt wins over
  /// buffered data; one arriving during the coalesce wait cuts it short and
  /// is reported by the next call.
  asio::awaitable<Wait> wait_available(std::size_t n, Duration timeout, Duration coalesce);
  /// wait_available and take: nullopt once closed and drained, empty after
  /// the timeout or an interrupt.
  asio::awaitable<std::optional<Bytes>> read_available(std::size_t n, Duration timeout, Duration coalesce);

  /// Waits until fewer than limit bytes are buffered or the pipe is closed:
  /// backpressure for a writer that wants a bound.
  asio::awaitable<void> wait_below(std::size_t limit);

  /// Logs one warning the first time threshold bytes are buffered at once.
  void watch_high_water(std::size_t threshold, std::string label);
  std::size_t hi_water() const { return hi_water_; }

 private:
  template <typename Ready>
  asio::awaitable<void> wait_until(std::optional<TimePoint> deadline, Ready ready);

  Signal sig_;
  Signal space_sig_;
  ByteQueue buf_;
  bool closed_ = false;
  bool intr_ = false;
  std::size_t hi_water_ = 0;
  std::size_t warn_at_ = 0;
  bool warned_ = false;
  std::string label_;
};

}  // namespace pollmux::detail
