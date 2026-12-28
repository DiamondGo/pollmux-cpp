#pragma once

// race(a, b): runs two awaitables and resolves with whichever finishes first,
// cancelling the other. Unlike Asio's operator|| (first *success*), an
// exception from the first to finish is rethrown at once instead of waiting
// for the other.

#include <exception>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

#include <asio/awaitable.hpp>
#include <asio/co_spawn.hpp>
#include <asio/deferred.hpp>
#include <asio/experimental/parallel_group.hpp>
#include <asio/this_coro.hpp>
#include <asio/use_awaitable.hpp>

namespace pollmux::detail {

template <typename T>
using RaceValue = std::conditional_t<std::is_void_v<T>, std::monostate, T>;

template <typename T>
asio::awaitable<RaceValue<T>> race_wrap(asio::awaitable<T> a) {
  if constexpr (std::is_void_v<T>) {
    co_await std::move(a);
    co_return std::monostate{};
  } else {
    co_return co_await std::move(a);
  }
}

template <typename A, typename B>
asio::awaitable<std::variant<RaceValue<A>, RaceValue<B>>> race(asio::awaitable<A> a, asio::awaitable<B> b) {
  using Result = std::variant<RaceValue<A>, RaceValue<B>>;
  auto ex = co_await asio::this_coro::executor;
  // No structured binding: GCC 15 can leave its hidden object undestroyed
  // in a coroutine.
  auto r = co_await asio::experimental::make_parallel_group(asio::co_spawn(ex, race_wrap(std::move(a)), asio::deferred),
                                                            asio::co_spawn(ex, race_wrap(std::move(b)), asio::deferred))
               .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
  if (std::get<0>(r)[0] == 0) {
    if (std::get<1>(r)) std::rethrow_exception(std::get<1>(r));
    co_return Result(std::in_place_index<0>, std::move(std::get<2>(r)));
  }
  if (std::get<3>(r)) std::rethrow_exception(std::get<3>(r));
  co_return Result(std::in_place_index<1>, std::move(std::get<4>(r)));
}

}  // namespace pollmux::detail
