#pragma once

// Wake-all notification for coroutines on one executor. A waiter checks its
// condition, then waits; with a single-threaded executor nothing can slip in
// between, so no wakeup is lost.

#include <algorithm>
#include <chrono>
#include <optional>
#include <vector>

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>
#include <asio/redirect_error.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>

namespace pollmux::detail {

using Clock = std::chrono::steady_clock;
using Duration = Clock::duration;
using TimePoint = Clock::time_point;

class Signal {
 public:
  explicit Signal(asio::any_io_executor ex) : ex_(std::move(ex)) {}
  Signal(const Signal&) = delete;
  Signal& operator=(const Signal&) = delete;

  void notify() {
    for (auto* t : waiters_) t->cancel();
  }

  /// Resolves when notified (true) or at the deadline (false). Cancelling
  /// the awaiting coroutine also resolves it (true).
  asio::awaitable<bool> wait(std::optional<TimePoint> deadline = std::nullopt) {
    asio::steady_timer t(ex_, deadline.value_or(TimePoint::max()));
    waiters_.push_back(&t);
    std::error_code ec;
    try {
      co_await t.async_wait(asio::redirect_error(asio::use_awaitable, ec));
    } catch (...) {
      remove(&t);
      throw;
    }
    remove(&t);
    co_return ec == asio::error::operation_aborted;
  }

  asio::awaitable<bool> wait_for(Duration d) { return wait(Clock::now() + d); }

  const asio::any_io_executor& executor() const { return ex_; }

 private:
  void remove(asio::steady_timer* t) { waiters_.erase(std::find(waiters_.begin(), waiters_.end(), t)); }

  asio::any_io_executor ex_;
  std::vector<asio::steady_timer*> waiters_;
};

}  // namespace pollmux::detail
