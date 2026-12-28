#pragma once

// An in-memory AsyncStream pair: what one end writes, the other reads.
// Destroying an end closes both directions.

#include <memory>
#include <utility>

#include "pipe.hpp"
#include "pollmux/error.hpp"
#include "pollmux/stream.hpp"

namespace pollmux::detail {

class DuplexEnd final : public AsyncStream {
 public:
  DuplexEnd(asio::any_io_executor ex, std::shared_ptr<Pipe> in, std::shared_ptr<Pipe> out)
      : ex_(std::move(ex)), in_(std::move(in)), out_(std::move(out)) {}
  ~DuplexEnd() override {
    in_->close();
    out_->close();
  }

  asio::any_io_executor get_executor() const override { return ex_; }
  asio::awaitable<std::size_t> read(std::span<std::uint8_t> buf) override { co_return co_await in_->read_into(buf); }
  asio::awaitable<void> write(ByteView data) override {
    if (!out_->write(data)) throw Error(ErrorKind::closed, "duplex closed");
    co_return;
  }
  asio::awaitable<void> close() override {
    out_->close();
    co_return;
  }

 private:
  asio::any_io_executor ex_;
  std::shared_ptr<Pipe> in_;
  std::shared_ptr<Pipe> out_;
};

inline std::pair<std::shared_ptr<DuplexEnd>, std::shared_ptr<DuplexEnd>> duplex_pair(asio::any_io_executor ex) {
  auto a = std::make_shared<Pipe>(ex);
  auto b = std::make_shared<Pipe>(ex);
  return {std::make_shared<DuplexEnd>(ex, a, b), std::make_shared<DuplexEnd>(ex, b, a)};
}

}  // namespace pollmux::detail
