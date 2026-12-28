#include "pollmux/yamux.hpp"

#include <algorithm>
#include <cstring>
#include <deque>
#include <optional>
#include <string>
#include <unordered_map>

#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include "pipe.hpp"
#include "pollmux/error.hpp"
#include "pollmux/log.hpp"
#include "race.hpp"
#include "signal.hpp"

namespace pollmux::yamux {

using pollmux::detail::ByteQueue;
using pollmux::detail::Signal;
using pollmux::detail::log;

std::array<std::uint8_t, kHeaderLen> encode_header(std::uint8_t type, std::uint16_t flags, std::uint32_t stream_id,
                                                   std::uint32_t length) {
  return {kVersion,
          type,
          static_cast<std::uint8_t>(flags >> 8),
          static_cast<std::uint8_t>(flags),
          static_cast<std::uint8_t>(stream_id >> 24),
          static_cast<std::uint8_t>(stream_id >> 16),
          static_cast<std::uint8_t>(stream_id >> 8),
          static_cast<std::uint8_t>(stream_id),
          static_cast<std::uint8_t>(length >> 24),
          static_cast<std::uint8_t>(length >> 16),
          static_cast<std::uint8_t>(length >> 8),
          static_cast<std::uint8_t>(length)};
}

namespace detail {

namespace {

std::uint32_t be32(const std::uint8_t* p) {
  return (std::uint32_t{p[0]} << 24) | (std::uint32_t{p[1]} << 16) | (std::uint32_t{p[2]} << 8) | p[3];
}

/// Exact reads from a transport through a buffer.
class Reader {
 public:
  explicit Reader(AsyncStream& io) : io_(io), buf_(64u << 10) {}

  /// False if the transport ended first.
  asio::awaitable<bool> read_exact(std::span<std::uint8_t> dst) {
    std::size_t have = std::min(dst.size(), end_ - pos_);
    if (have) std::memcpy(dst.data(), buf_.data() + pos_, have);
    pos_ += have;
    dst = dst.subspan(have);
    while (!dst.empty()) {
      if (dst.size() >= buf_.size()) {
        std::size_t n = co_await io_.read(dst);
        if (n == 0) co_return false;
        dst = dst.subspan(n);
        continue;
      }
      std::size_t n = co_await io_.read(buf_);
      if (n == 0) co_return false;
      std::size_t k = std::min(n, dst.size());
      std::memcpy(dst.data(), buf_.data(), k);
      pos_ = k;
      end_ = n;
      dst = dst.subspan(k);
    }
    co_return true;
  }

  asio::awaitable<bool> discard(std::size_t n) {
    std::uint8_t scratch[16384];
    while (n > 0) {
      std::size_t k = std::min(n, sizeof scratch);
      if (!co_await read_exact(std::span(scratch, k))) co_return false;
      n -= k;
    }
    co_return true;
  }

 private:
  AsyncStream& io_;
  Bytes buf_;
  std::size_t pos_ = 0;
  std::size_t end_ = 0;
};

}  // namespace

struct StreamState {
  explicit StreamState(asio::any_io_executor ex) : sig(std::move(ex)) {}

  ByteQueue buf;
  std::uint32_t recv_window = kWindow;
  std::uint32_t unreturned = 0;
  std::uint32_t send_window = kWindow;
  bool local_fin = false;
  bool remote_fin = false;
  bool reset = false;
  /// The Stream was destroyed after its FIN: incoming data is discarded
  /// until the peer's FIN or RST.
  bool detached = false;
  Signal sig;

  void on_flags(std::uint16_t flags) {
    if (flags & kFlagFin) remote_fin = true;
    if (flags & kFlagRst) reset = true;
    if (flags & (kFlagFin | kFlagRst)) sig.notify();
  }
};

struct Core : std::enable_shared_from_this<Core> {
  Core(std::shared_ptr<AsyncStream> transport, bool client)
      : ex(transport->get_executor()),
        io(std::move(transport)),
        next_id(client ? 1 : 2),
        accept_sig(ex),
        out_sig(ex),
        state_sig(ex) {}

  asio::any_io_executor ex;
  std::shared_ptr<AsyncStream> io;
  std::unordered_map<std::uint32_t, std::shared_ptr<StreamState>> streams;
  std::uint32_t next_id;
  bool remote_go_away = false;
  bool closed = false;
  bool write_done = false;
  std::deque<Stream> accept_q;
  Signal accept_sig;
  Bytes out;
  Signal out_sig;
  Signal state_sig;

  std::shared_ptr<StreamState> find(std::uint32_t id) {
    auto it = streams.find(id);
    return it == streams.end() ? nullptr : it->second;
  }

  void send(ByteView frame) {
    if (closed) return;
    out.insert(out.end(), frame.begin(), frame.end());
    out_sig.notify();
  }

  void send_header(std::uint8_t type, std::uint16_t flags, std::uint32_t sid, std::uint32_t length) {
    auto h = encode_header(type, flags, sid, length);
    send(h);
  }

  void terminate() {
    if (closed) return;
    closed = true;
    for (auto& [id, st] : streams) st->sig.notify();
    accept_sig.notify();
    out_sig.notify();
    state_sig.notify();
  }

  static asio::awaitable<void> write_loop(std::shared_ptr<Core> self) {
    for (;;) {
      while (self->out.empty() && !self->closed) co_await self->out_sig.wait();
      if (self->out.empty()) break;
      Bytes batch;
      batch.swap(self->out);
      try {
        co_await self->io->write(batch);
      } catch (const std::exception& e) {
        log(LogLevel::debug, std::string("yamux: transport write failed: ") + e.what());
        break;
      }
    }
    self->terminate();
    try {
      co_await self->io->close();
    } catch (const std::exception&) {
    }
    self->write_done = true;
    self->state_sig.notify();
  }

  static asio::awaitable<void> recv_loop(std::shared_ptr<Core> self) {
    std::optional<std::string> violation;
    try {
      auto res = co_await pollmux::detail::race(self->recv_frames(), self->wait_closed());
      if (res.index() == 0) violation = std::get<0>(std::move(res));
    } catch (const std::exception& e) {
      log(LogLevel::debug, std::string("yamux: transport read failed: ") + e.what());
    }
    if (violation) {
      log(LogLevel::debug, "yamux: protocol violation: " + *violation);
      self->send_header(kTypeGoAway, 0, 0, kGoAwayProtocolError);
    }
    self->terminate();
  }

  asio::awaitable<void> wait_closed() {
    while (!closed) co_await state_sig.wait();
  }

  /// Returns a protocol violation, or nullopt when the session just ends.
  asio::awaitable<std::optional<std::string>> recv_frames() {
    Reader r(*io);
    std::uint8_t hdr[kHeaderLen];
    for (;;) {
      if (!co_await r.read_exact(hdr)) co_return std::nullopt;
      std::uint8_t version = hdr[0], type = hdr[1];
      auto flags = static_cast<std::uint16_t>((hdr[2] << 8) | hdr[3]);
      std::uint32_t sid = be32(hdr + 4), length = be32(hdr + 8);
      if (version != kVersion || type > kTypeGoAway) {
        log(LogLevel::debug, "yamux: invalid header");
        co_return std::nullopt;
      }
      switch (type) {
        case kTypeData: {
          if (auto v = stream_for(flags, sid)) co_return v;
          auto st = find(sid);
          bool wanted = st && !st->reset;
          if (wanted && length > st->recv_window)
            co_return "stream " + std::to_string(sid) + " received " + std::to_string(length) + " bytes beyond its window";
          Bytes payload;
          if (wanted) {
            payload.resize(length);
            if (!co_await r.read_exact(payload)) co_return std::nullopt;
          } else if (!co_await r.discard(length)) {
            co_return std::nullopt;
          }
          if (auto s = find(sid)) {
            if (s->detached) {
              if (length > 0) send_header(kTypeWindowUpdate, 0, sid, length);
            } else if (!payload.empty() && !s->remote_fin && !s->reset) {
              s->recv_window -= static_cast<std::uint32_t>(payload.size());
              s->buf.push(payload);
              s->sig.notify();
            }
            s->on_flags(flags);
            forget_if_done(sid, *s);
          }
          break;
        }
        case kTypeWindowUpdate: {
          if (auto v = stream_for(flags, sid)) co_return v;
          if (auto s = find(sid)) {
            s->send_window = length > UINT32_MAX - s->send_window ? UINT32_MAX : s->send_window + length;
            s->sig.notify();
            s->on_flags(flags);
            forget_if_done(sid, *s);
          }
          break;
        }
        case kTypePing:
          if (flags & kFlagSyn) send_header(kTypePing, kFlagAck, 0, length);
          break;
        default:
          if (length == kGoAwayNormal) {
            remote_go_away = true;
          } else {
            log(LogLevel::debug, "yamux: peer sent GoAway(" + std::to_string(length) + ")");
            co_return std::nullopt;
          }
      }
    }
  }

  void forget_if_done(std::uint32_t sid, const StreamState& s) {
    if (s.detached && (s.remote_fin || s.reset)) streams.erase(sid);
  }

  /// Handles the SYN flag on a frame for sid: a new incoming stream is
  /// acknowledged and queued for accept, or reset if the backlog is full.
  std::optional<std::string> stream_for(std::uint16_t flags, std::uint32_t sid) {
    if (!(flags & kFlagSyn)) return std::nullopt;
    if (streams.count(sid)) return "duplicate SYN for stream " + std::to_string(sid);
    if (closed) return std::nullopt;
    if (accept_q.size() >= kAcceptBacklog) {
      send_header(kTypeWindowUpdate, kFlagRst, sid, 0);
      return std::nullopt;
    }
    streams.emplace(sid, std::make_shared<StreamState>(ex));
    accept_q.push_back(Stream(shared_from_this(), sid));
    send_header(kTypeWindowUpdate, kFlagAck, sid, 0);
    accept_sig.notify();
    return std::nullopt;
  }
};

}  // namespace detail

namespace {
Error reset_error(std::uint32_t id) { return Error(ErrorKind::reset, "yamux: stream " + std::to_string(id) + " reset"); }
Error session_closed() { return Error(ErrorKind::closed, "yamux: session closed"); }
}  // namespace

Stream::Stream(Stream&& other) noexcept : core_(std::move(other.core_)), id_(other.id_) {}

Stream& Stream::operator=(Stream&& other) noexcept {
  if (this != &other) {
    release();
    core_ = std::move(other.core_);
    id_ = other.id_;
  }
  return *this;
}

Stream::~Stream() { release(); }

void Stream::release() {
  if (!core_) return;
  auto it = core_->streams.find(id_);
  if (it != core_->streams.end()) {
    auto& st = *it->second;
    if (!core_->closed && st.local_fin && !st.remote_fin && !st.reset) {
      auto unread = static_cast<std::uint32_t>(st.buf.size()) + st.unreturned;
      st.buf.clear();
      st.unreturned = 0;
      st.recv_window += unread;
      st.detached = true;
      if (unread > 0) core_->send_header(kTypeWindowUpdate, 0, id_, unread);
    } else {
      bool rst = !core_->closed && !st.reset && !(st.local_fin && st.remote_fin);
      core_->streams.erase(it);
      if (rst) core_->send_header(kTypeWindowUpdate, kFlagRst, id_, 0);
    }
  }
  core_.reset();
}

asio::any_io_executor Stream::get_executor() const { return core_->ex; }

asio::awaitable<std::size_t> Stream::read(std::span<std::uint8_t> buf) {
  auto core = core_;
  for (;;) {
    auto st = core ? core->find(id_) : nullptr;
    if (!st) co_return 0;
    if (st->reset) throw reset_error(id_);
    if (!st->buf.empty()) {
      std::size_t n = st->buf.take_into(buf);
      st->unreturned += static_cast<std::uint32_t>(n);
      if (st->unreturned >= kWindow / 2 && !core->closed) {
        std::uint32_t delta = std::exchange(st->unreturned, 0);
        st->recv_window += delta;
        core->send_header(kTypeWindowUpdate, 0, id_, delta);
      }
      co_return n;
    }
    if (st->remote_fin || core->closed) co_return 0;
    co_await st->sig.wait();
  }
}

asio::awaitable<void> Stream::write(ByteView data) {
  auto core = core_;
  while (!data.empty()) {
    auto st = core ? core->find(id_) : nullptr;
    if (!st) throw Error(ErrorKind::closed, "yamux: stream not connected");
    if (st->reset) throw reset_error(id_);
    if (st->local_fin) throw Error(ErrorKind::closed, "yamux: stream " + std::to_string(id_) + " closed for writing");
    if (core->closed) throw session_closed();
    if (st->send_window == 0) {
      co_await st->sig.wait();
      continue;
    }
    std::size_t n = std::min({data.size(), std::size_t{st->send_window}, kMaxDataFrame});
    st->send_window -= static_cast<std::uint32_t>(n);
    Bytes frame;
    frame.reserve(kHeaderLen + n);
    auto h = encode_header(kTypeData, 0, id_, static_cast<std::uint32_t>(n));
    frame.insert(frame.end(), h.begin(), h.end());
    frame.insert(frame.end(), data.begin(), data.begin() + static_cast<std::ptrdiff_t>(n));
    core->send(frame);
    data = data.subspan(n);
  }
}

asio::awaitable<void> Stream::close() {
  if (core_) {
    auto st = core_->find(id_);
    if (st && !(st->local_fin || st->reset || core_->closed)) {
      st->local_fin = true;
      core_->send_header(kTypeWindowUpdate, kFlagFin, id_, 0);
    }
  }
  co_return;
}

void Stream::reset() {
  if (!core_) return;
  auto st = core_->find(id_);
  if (!st || st->reset || core_->closed) return;
  st->reset = true;
  st->sig.notify();
  core_->send_header(kTypeWindowUpdate, kFlagRst, id_, 0);
}

struct Session::Handle {
  std::shared_ptr<detail::Core> core;
  Handle() = default;
  Handle(const Handle&) = delete;
  Handle& operator=(const Handle&) = delete;
  ~Handle() {
    if (!core) return;
    core->terminate();
    core->accept_q.clear();
  }
};

Session::Session(std::shared_ptr<AsyncStream> io, bool client) {
  auto core = std::make_shared<detail::Core>(std::move(io), client);
  asio::co_spawn(core->ex, detail::Core::recv_loop(core), asio::detached);
  asio::co_spawn(core->ex, detail::Core::write_loop(core), asio::detached);
  h_ = std::make_shared<Handle>();
  h_->core = std::move(core);
}

Stream Session::open_stream() {
  auto& core = h_->core;
  if (core->closed) throw session_closed();
  if (core->remote_go_away) throw Error(ErrorKind::closed, "yamux: remote sent GoAway");
  std::uint32_t id = core->next_id;
  if (id > UINT32_MAX - 2) throw Error(ErrorKind::closed, "yamux: stream IDs exhausted");
  core->next_id = id + 2;
  core->streams.emplace(id, std::make_shared<detail::StreamState>(core->ex));
  core->send_header(kTypeWindowUpdate, kFlagSyn, id, 0);
  return Stream(core, id);
}

asio::awaitable<Stream> Session::accept_stream() {
  auto core = h_->core;
  while (core->accept_q.empty() && !core->closed) co_await core->accept_sig.wait();
  if (core->accept_q.empty()) throw session_closed();
  Stream s = std::move(core->accept_q.front());
  core->accept_q.pop_front();
  co_return s;
}

void Session::go_away() {
  if (h_->core->closed) throw session_closed();
  h_->core->send_header(kTypeGoAway, 0, 0, kGoAwayNormal);
}

asio::awaitable<void> Session::close() {
  auto core = h_->core;
  core->terminate();
  while (!core->write_done) co_await core->state_sig.wait();
}

bool Session::is_closed() const { return h_->core->closed; }

asio::awaitable<void> Session::closed() {
  auto core = h_->core;
  co_await core->wait_closed();
}

asio::any_io_executor Session::get_executor() const { return h_->core->ex; }

}  // namespace pollmux::yamux
