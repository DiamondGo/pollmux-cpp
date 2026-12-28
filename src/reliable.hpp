#pragma once

// The resumable byte layer (§14), shared by both ends.
//
// Each direction is a cumulative byte count. Bytes taken from `out` get
// consecutive offsets and stay in `replay` until the peer acknowledges
// them; a resume rewinds `sent_cursor` to what the peer says it has.
// Received bytes are written to `inp` only where they extend `recv_offset`:
// a replayed duplicate is dropped, a gap is fatal.
//
// A non-resumable session uses the same type in plain mode: nothing is
// retained, numbered or acknowledged, so every leg is written once.

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include "pipe.hpp"

namespace pollmux::detail {

inline constexpr std::size_t kDefaultMaxReplayBytes = 16u << 20;
/// Half a yamux stream window: received bytes that prompt an early ack.
inline constexpr std::size_t kAckEagerBytes = 128u << 10;

enum class RecvResult { deliver, duplicate, gap };
enum class AckResult { advance, ignore, bad_ack };

/// Data at off with len bytes against a contiguous receive offset. For
/// deliver, the first `skip` bytes are already held.
struct RecvCheck {
  RecvResult result;
  std::size_t skip = 0;
};
RecvCheck check_recv(std::uint64_t recv_offset, std::uint64_t off, std::size_t len);
AckResult check_ack(std::uint64_t acked_offset, std::uint64_t send_offset, std::uint64_t ack);
/// Whether a peer's recv_offset in a resume handshake is within [acked, sent].
bool check_resume(std::uint64_t acked_offset, std::uint64_t send_offset, std::uint64_t peer_recv);

enum class RelError {
  ok,
  /// The peer sent data past our contiguous offset.
  gap,
  /// The peer acknowledged bytes never sent.
  bad_ack,
  /// The receiving pipe is closed: the session is over.
  closed,
};

std::string_view to_string(RelError e);

/// One handler's claim on a direction of a resumable session (§14.6). Once
/// kick() returns, the displaced handler can never number, take or accept
/// another byte, so a newcomer or a resume may proceed at once.
class Attachment {
 public:
  explicit Attachment(asio::any_io_executor ex) : sig_(std::move(ex)) {}
  void kick() {
    kicked_ = true;
    sig_.notify();
  }
  bool is_kicked() const { return kicked_; }
  /// Resolves once kicked.
  asio::awaitable<void> kicked() {
    while (!kicked_) co_await sig_.wait();
  }

 private:
  Signal sig_;
  bool kicked_ = false;
};

/// What Reliable::next_out produced.
struct Next {
  enum Kind {
    data,
    timeout,
    /// `out` is closed and drained.
    closed,
    /// Woken early: an ack may be due, or the leg is being replaced.
    interrupted,
    /// The caller's attachment was displaced.
    kicked,
  } kind;
  std::uint64_t offset = 0;
  Bytes bytes;
};

class Reliable {
 public:
  /// Resumable mode; max_replay 0 means the default.
  Reliable(std::shared_ptr<Pipe> out, std::shared_ptr<Pipe> inp, std::size_t max_replay);
  /// Plain mode for a non-resumable session.
  static std::unique_ptr<Reliable> plain(std::shared_ptr<Pipe> out, std::shared_ptr<Pipe> inp);

  /// Bytes the local application wants delivered to the peer.
  const std::shared_ptr<Pipe> out;
  /// Bytes received from the peer, for the local application.
  const std::shared_ptr<Pipe> inp;

  /// Whether this session negotiated resume (it may have broken since).
  bool resumable() const { return resumable_; }
  /// For a receive direction whose every request or response already
  /// carries the cumulative ack (batch).
  void disable_eager_ack() { ack_eager_ = 0; }

  /// The next chunk to send and its offset: pending replay first, then
  /// `out`. Only one caller per direction at a time.
  asio::awaitable<Next> next_out(std::size_t n, Duration timeout, Duration coalesce, Attachment* att = nullptr);

  /// Accepts numbered data from the peer.
  RelError recv_in(std::uint64_t off, ByteView p);
  /// Accepts unnumbered data (plain mode).
  RelError push_in(ByteView p);
  /// The peer's cumulative acknowledgement.
  RelError ack(std::uint64_t n);
  /// The offset to acknowledge, if it moved since the last one taken.
  std::optional<std::uint64_t> take_ack();
  /// A fresh attachment opens with an ack even if one was already sent.
  void reset_ack() { last_ack_ = 0; }
  /// Rewinds the send side to what the peer has; false if that is outside
  /// [acked, sent] or the layer is broken.
  bool resume_out(std::uint64_t peer_recv);
  /// Resend everything unacknowledged next (batch download, §14.7).
  void rewind_to_acked() {
    if (!broken_) sent_cursor_ = acked_offset_;
  }

  std::uint64_t recv_offset() const { return recv_offset_; }
  /// (acked, received): evidence of progress the peer has seen.
  std::pair<std::uint64_t, std::uint64_t> progress() const { return {acked_offset_, recv_offset_}; }
  std::size_t unacked() const { return replay_.size(); }
  bool is_broken() const { return broken_; }
  void mark_broken();

 private:
  Reliable(std::shared_ptr<Pipe> out, std::shared_ptr<Pipe> inp, bool resumable, std::size_t max_replay);
  std::optional<Next> take_replay(std::size_t n);

  bool resumable_;
  std::size_t max_replay_;
  std::size_t ack_eager_;
  std::uint64_t send_offset_ = 0;
  std::uint64_t acked_offset_ = 0;
  std::uint64_t sent_cursor_ = 0;
  ByteQueue replay_;
  bool broken_ = false;
  std::uint64_t recv_offset_ = 0;
  std::uint64_t last_ack_ = 0;
};

}  // namespace pollmux::detail
