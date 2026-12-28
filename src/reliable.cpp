#include "reliable.hpp"

#include <string>
#include <variant>

#include <asio/experimental/awaitable_operators.hpp>

#include "pollmux/log.hpp"

namespace pollmux::detail {

using namespace asio::experimental::awaitable_operators;

RecvCheck check_recv(std::uint64_t recv_offset, std::uint64_t off, std::size_t len) {
  if (off > recv_offset) return {RecvResult::gap};
  if (off + len <= recv_offset) return {RecvResult::duplicate};
  return {RecvResult::deliver, static_cast<std::size_t>(recv_offset - off)};
}

AckResult check_ack(std::uint64_t acked_offset, std::uint64_t send_offset, std::uint64_t ack) {
  if (ack > send_offset) return AckResult::bad_ack;
  if (ack <= acked_offset) return AckResult::ignore;
  return AckResult::advance;
}

bool check_resume(std::uint64_t acked_offset, std::uint64_t send_offset, std::uint64_t peer_recv) {
  return peer_recv >= acked_offset && peer_recv <= send_offset;
}

std::string_view to_string(RelError e) {
  switch (e) {
    case RelError::ok:
      return "ok";
    case RelError::gap:
      return "resumable stream has a gap: peer skipped bytes";
    case RelError::bad_ack:
      return "peer acknowledged bytes that were never sent";
    case RelError::closed:
      return "session closed";
  }
  return "unknown";
}

Reliable::Reliable(std::shared_ptr<Pipe> o, std::shared_ptr<Pipe> i, std::size_t max_replay)
    : Reliable(std::move(o), std::move(i), true, max_replay ? max_replay : kDefaultMaxReplayBytes) {}

Reliable::Reliable(std::shared_ptr<Pipe> o, std::shared_ptr<Pipe> i, bool resumable, std::size_t max_replay)
    : out(std::move(o)),
      inp(std::move(i)),
      resumable_(resumable),
      max_replay_(max_replay),
      ack_eager_(resumable ? kAckEagerBytes : 0) {}

std::unique_ptr<Reliable> Reliable::plain(std::shared_ptr<Pipe> o, std::shared_ptr<Pipe> i) {
  std::unique_ptr<Reliable> r(new Reliable(std::move(o), std::move(i), false, 0));
  r->broken_ = true;
  return r;
}

void Reliable::mark_broken() {
  broken_ = true;
  replay_.clear();
  acked_offset_ = send_offset_;
  sent_cursor_ = send_offset_;
}

std::optional<Next> Reliable::take_replay(std::size_t n) {
  if (broken_ || sent_cursor_ >= send_offset_) return std::nullopt;
  auto start = static_cast<std::size_t>(sent_cursor_ - acked_offset_);
  Next r{Next::data, sent_cursor_, replay_.peek(start, n)};
  sent_cursor_ += r.bytes.size();
  return r;
}

asio::awaitable<Next> Reliable::next_out(std::size_t n, Duration timeout, Duration coalesce, Attachment* att) {
  if (att && att->is_kicked()) co_return Next{Next::kicked, 0, {}};
  if (auto r = take_replay(n)) co_return std::move(*r);
  Wait w;
  if (att) {
    auto res = co_await (out->wait_available(n, timeout, coalesce) || att->kicked());
    if (res.index() == 1) co_return Next{Next::kicked, 0, {}};
    w = std::get<0>(res);
  } else {
    w = co_await out->wait_available(n, timeout, coalesce);
  }
  switch (w) {
    case Wait::ready:
      break;
    case Wait::timeout:
      co_return Next{Next::timeout, 0, {}};
    case Wait::closed:
      co_return Next{Next::closed, 0, {}};
    case Wait::interrupted:
      co_return Next{Next::interrupted, 0, {}};
  }
  if (att && att->is_kicked()) co_return Next{Next::kicked, 0, {}};
  Bytes data = out->take(n);
  if (data.empty()) co_return Next{Next::timeout, 0, {}};
  std::uint64_t off = send_offset_;
  send_offset_ += data.size();
  sent_cursor_ = send_offset_;
  if (!broken_) {
    replay_.push(data);
    if (replay_.size() > max_replay_) {
      log(LogLevel::warn, "pollmux: replay buffer passed " + std::to_string(max_replay_) +
                              " bytes; the session is no longer resumable");
      mark_broken();
    }
  }
  co_return Next{Next::data, off, std::move(data)};
}

RelError Reliable::recv_in(std::uint64_t off, ByteView p) {
  RecvCheck c = check_recv(recv_offset_, off, p.size());
  if (c.result == RecvResult::gap) {
    mark_broken();
    return RelError::gap;
  }
  if (c.result == RecvResult::duplicate) return RelError::ok;
  p = p.subspan(c.skip);
  if (!inp->write(p)) return RelError::closed;
  recv_offset_ += p.size();
  if (ack_eager_ > 0 && recv_offset_ - last_ack_ >= ack_eager_) out->interrupt();
  return RelError::ok;
}

RelError Reliable::push_in(ByteView p) {
  if (p.empty() || inp->write(p)) return RelError::ok;
  return RelError::closed;
}

RelError Reliable::ack(std::uint64_t n) {
  switch (check_ack(acked_offset_, send_offset_, n)) {
    case AckResult::bad_ack:
      mark_broken();
      return RelError::bad_ack;
    case AckResult::ignore:
      return RelError::ok;
    case AckResult::advance:
      break;
  }
  if (broken_) return RelError::ok;
  replay_.drop(static_cast<std::size_t>(n - acked_offset_));
  acked_offset_ = n;
  if (sent_cursor_ < n) sent_cursor_ = n;
  return RelError::ok;
}

std::optional<std::uint64_t> Reliable::take_ack() {
  if (!resumable_ || recv_offset_ == last_ack_) return std::nullopt;
  last_ack_ = recv_offset_;
  return recv_offset_;
}

bool Reliable::resume_out(std::uint64_t peer_recv) {
  if (broken_ || !check_resume(acked_offset_, send_offset_, peer_recv)) return false;
  replay_.drop(static_cast<std::size_t>(peer_recv - acked_offset_));
  acked_offset_ = peer_recv;
  sent_cursor_ = peer_recv;
  return true;
}

}  // namespace pollmux::detail
