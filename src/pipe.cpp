#include "pipe.hpp"

#include <algorithm>
#include <cstring>

#include "pollmux/log.hpp"

namespace pollmux::detail {

void ByteQueue::push(ByteView data) {
  if (data.empty()) return;
  if (head_ > 0 && head_ >= buf_.size() / 2) {
    buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(head_));
    head_ = 0;
  }
  buf_.insert(buf_.end(), data.begin(), data.end());
}

Bytes ByteQueue::take(std::size_t n) {
  n = std::min(n, size());
  Bytes out(buf_.begin() + static_cast<std::ptrdiff_t>(head_),
            buf_.begin() + static_cast<std::ptrdiff_t>(head_ + n));
  drop(n);
  return out;
}

std::size_t ByteQueue::take_into(std::span<std::uint8_t> dst) {
  std::size_t n = std::min(dst.size(), size());
  if (n > 0) std::memcpy(dst.data(), buf_.data() + head_, n);
  drop(n);
  return n;
}

Bytes ByteQueue::peek(std::size_t pos, std::size_t n) const {
  if (pos >= size()) return {};
  n = std::min(n, size() - pos);
  auto b = buf_.begin() + static_cast<std::ptrdiff_t>(head_ + pos);
  return Bytes(b, b + static_cast<std::ptrdiff_t>(n));
}

void ByteQueue::drop(std::size_t n) {
  n = std::min(n, size());
  head_ += n;
  if (head_ == buf_.size()) {
    head_ = 0;
    buf_.clear();
    if (buf_.capacity() > (1u << 20)) buf_.shrink_to_fit();
  }
}

bool Pipe::write(ByteView data) {
  if (closed_) return false;
  buf_.push(data);
  std::size_t n = buf_.size();
  if (n > hi_water_) {
    hi_water_ = n;
    if (warn_at_ > 0 && !warned_ && n >= warn_at_) {
      warned_ = true;
      log(LogLevel::warn, "pollmux: buffered pipe passed its high-water threshold: " + label_ + " buffered " +
                              std::to_string(n) + " bytes (threshold " + std::to_string(warn_at_) + ")");
    }
  }
  sig_.notify();
  return true;
}

void Pipe::close() {
  closed_ = true;
  sig_.notify();
  space_sig_.notify();
}

void Pipe::interrupt() {
  intr_ = true;
  sig_.notify();
}

Bytes Pipe::take(std::size_t n) {
  auto b = buf_.take(n);
  if (!b.empty()) space_sig_.notify();
  return b;
}

asio::awaitable<void> Pipe::wait_below(std::size_t limit) {
  while (buf_.size() >= limit && !closed_) co_await space_sig_.wait();
}

void Pipe::watch_high_water(std::size_t threshold, std::string label) {
  warn_at_ = threshold;
  label_ = std::move(label);
}

template <typename Ready>
asio::awaitable<void> Pipe::wait_until(std::optional<TimePoint> deadline, Ready ready) {
  while (!ready()) {
    if (!co_await sig_.wait(deadline)) co_return;
  }
}

asio::awaitable<Bytes> Pipe::read(std::size_t n) {
  co_await wait_until(std::nullopt, [&] { return !buf_.empty() || closed_; });
  co_return take(n);
}

asio::awaitable<std::size_t> Pipe::read_into(std::span<std::uint8_t> dst) {
  co_await wait_until(std::nullopt, [&] { return !buf_.empty() || closed_; });
  std::size_t n = buf_.take_into(dst);
  if (n > 0) space_sig_.notify();
  co_return n;
}

asio::awaitable<Wait> Pipe::wait_available(std::size_t n, Duration timeout, Duration coalesce) {
  if (intr_) {
    intr_ = false;
    co_return Wait::interrupted;
  }
  co_await wait_until(Clock::now() + timeout, [&] { return !buf_.empty() || closed_ || intr_; });
  if (buf_.empty()) {
    if (closed_) co_return Wait::closed;
    if (intr_) {
      intr_ = false;
      co_return Wait::interrupted;
    }
    co_return Wait::timeout;
  }
  if (coalesce > Duration::zero()) {
    co_await wait_until(Clock::now() + coalesce, [&] { return buf_.size() >= n || closed_ || intr_; });
  }
  co_return Wait::ready;
}

asio::awaitable<std::optional<Bytes>> Pipe::read_available(std::size_t n, Duration timeout, Duration coalesce) {
  switch (co_await wait_available(n, timeout, coalesce)) {
    case Wait::ready:
      co_return take(n);
    case Wait::closed:
      co_return std::nullopt;
    default:
      co_return Bytes{};
  }
}

}  // namespace pollmux::detail
