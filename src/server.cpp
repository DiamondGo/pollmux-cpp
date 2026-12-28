#include "pollmux/server.hpp"

#include <algorithm>
#include <cstdio>
#include <map>

#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>

#include "base64.hpp"
#include "http_server.hpp"
#include "pollmux/error.hpp"
#include "pollmux/log.hpp"
#include "race.hpp"
#include "random.hpp"
#include "reliable.hpp"
#include "websocket.hpp"

namespace pollmux {

namespace {

std::string fmt(Duration d) {
  return std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(d).count()) + "ms";
}

std::uint64_t millis(Duration d) {
  return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(d).count());
}

}  // namespace

void ServerConfig::check() const {
  auto bad = [](const std::string& m) { throw Error(ErrorKind::invalid_argument, m); };
  if (session_timeout < 2 * poll_timeout)
    bad("session_timeout=" + fmt(session_timeout) + " is below 2×poll_timeout=" + fmt(poll_timeout) +
        "; a healthy client between polls would be swept as dead");
  if (poll_mode == PollMode::stream && stream_max_duration < 2 * heartbeat_interval)
    bad("stream_max_duration=" + fmt(stream_max_duration) + " is below 2×heartbeat_interval=" +
        fmt(heartbeat_interval));
  if (poll_timeout <= Duration::zero() || sweep_interval <= Duration::zero() ||
      coalesce_window <= Duration::zero() || heartbeat_interval <= Duration::zero())
    bad("poll_timeout, sweep_interval, coalesce_window and heartbeat_interval must be positive");
  if (poll_buffer_bytes == 0 || max_send_bytes == 0) bad("poll_buffer_bytes and max_send_bytes must be positive");
  if (resume_grace > kMaxResumeGrace) bad("resume_grace=" + fmt(resume_grace) + " exceeds " + fmt(kMaxResumeGrace));
  if (enable_resume && resume_grace <= Duration::zero()) bad("resume_grace must be positive when resume is enabled");
}

asio::awaitable<Meta> Application::authenticate(const Headers&, const ConnectRequest&) { co_return Meta{}; }
void Application::on_poll(const SessionHandle&, const Headers&) {}
void Application::on_poll_dropped(const SessionHandle&) {}
void Application::on_disconnect(const SessionHandle&, DisconnectReason) {}

namespace detail {

namespace {

constexpr Duration kStreamReadGrace = std::chrono::seconds(10);
// How long past its declared poll interval a resumable pure-batch session
// may sit between polls before it counts as detached (§15.3).
constexpr Duration kBatchPollGapAllowance = std::chrono::seconds(10);
constexpr std::size_t kMaxConnectBody = 64 << 10;
constexpr std::size_t kIoBuffer = 256 << 10;

void log_at(LogLevel level, const std::string& msg) {
  if (log_enabled(level)) log(level, msg);
}

bool header_is_true(const Headers& h, std::string_view name) {
  auto v = h.get(name);
  return v && *v == "true";
}

/// Exactly one header of decimal digits (§14.7); nullopt with err set.
std::optional<std::uint64_t> batch_offset(const Headers& h, std::string_view name, std::string& err) {
  auto values = h.get_all(name);
  auto v = parse_offset_header(values);
  if (!v) {
    if (values.size() != 1)
      err = "expected exactly one " + std::string(name) + " header";
    else
      err = "invalid " + std::string(name) + ": \"" + std::string(values[0]) + "\"";
  }
  return v;
}

ServerResponse error(int status, std::string_view msg) { return ServerResponse::error(status, msg); }

enum class Dir { down, up, both };

}  // namespace

/// Which handler owns each direction of a resumable session (§14.6). A
/// newcomer displaces the current owner.
struct Attachments {
  std::shared_ptr<Attachment> down, up;
  bool resuming = false;

  /// nullptr while a resume handshake is in progress (503).
  std::shared_ptr<Attachment> attach(const asio::any_io_executor& ex, Dir dir) {
    if (resuming) return nullptr;
    auto a = std::make_shared<Attachment>(ex);
    if (dir != Dir::up) {
      if (down) down->kick();
      down = a;
    }
    if (dir != Dir::down) {
      if (up) up->kick();
      up = a;
    }
    return a;
  }

  void detach(const std::shared_ptr<Attachment>& a) {
    if (down == a) down = nullptr;
    if (up == a) up = nullptr;
  }

  bool begin_resume() {
    if (resuming) return false;
    resuming = true;
    if (down) down->kick();
    if (up) up->kick();
    down = nullptr;
    up = nullptr;
    return true;
  }
};

struct SessionInner {
  SessionInner(asio::any_io_executor e) : ex(e), up(std::make_shared<Pipe>(e)), down(std::make_shared<Pipe>(e)), closed_sig(e) {}

  asio::any_io_executor ex;
  std::string id;
  Meta meta;
  bool stream_download = false;
  bool stream_upload = false;
  bool websocket = false;
  bool batch_resume = false;
  std::shared_ptr<Pipe> up, down;
  /// Set for a resumable session: out is down, in is up.
  std::unique_ptr<Reliable> rs;
  Attachments att;
  Duration resume_grace{};
  /// A resumable pure-batch session's normal gap between polls.
  Duration poll_gap{};

  bool closed = false;
  std::optional<TimePoint> closed_at;
  std::uint32_t poll_in_flight = 0;
  TimePoint last_active{};
  /// When the last transport left; a resumable session's grace runs from here.
  TimePoint detached_at{};
  bool ws_attached = false;
  Signal closed_sig;

  bool resumable() const { return rs && !rs->is_broken(); }
  bool in_resume_grace(TimePoint now) const {
    return resumable() && poll_in_flight == 0 && now - detached_at <= resume_grace;
  }
  bool resume_expired(TimePoint now) const {
    return resumable() && poll_in_flight == 0 && now - detached_at > resume_grace;
  }
  void finish_close() {
    up->close();
    down->close();
    closed_sig.notify();
  }
  bool mark_closed() {
    if (closed) return false;
    closed = true;
    closed_at = Clock::now();
    finish_close();
    return true;
  }
};

struct ServerInner : std::enable_shared_from_this<ServerInner> {
  ServerInner(asio::any_io_executor e, ServerConfig c, std::shared_ptr<Application> a)
      : ex(std::move(e)), cfg(std::move(c)), app(std::move(a)) {}

  asio::any_io_executor ex;
  ServerConfig cfg;
  std::shared_ptr<Application> app;
  std::map<std::string, std::shared_ptr<SessionInner>, std::less<>> sessions;
  std::shared_ptr<HttpServer> http;
  std::string prefix;
  std::shared_ptr<asio::steady_timer> sweeper;

  static SessionHandle handle(std::shared_ptr<SessionInner> s) { return SessionHandle(std::move(s)); }
  static ServerSession app_session(std::shared_ptr<SessionInner> s) {
    auto ex = s->ex;
    return ServerSession(SessionHandle(std::move(s)), std::move(ex));
  }

  std::shared_ptr<SessionInner> get(std::string_view id) const {
    auto it = sessions.find(id);
    return it == sessions.end() ? nullptr : it->second;
  }

  bool remove_and_close(const std::shared_ptr<SessionInner>& s, bool require_idle) {
    auto it = sessions.find(s->id);
    if (it == sessions.end() || it->second != s) return false;
    if (s->closed || (require_idle && (s->poll_in_flight != 0 || s->in_resume_grace(Clock::now())))) return false;
    s->closed = true;
    s->closed_at = Clock::now();
    sessions.erase(it);
    s->finish_close();
    return true;
  }

  bool close_session(const std::shared_ptr<SessionInner>& s, DisconnectReason reason, bool require_idle = false) {
    if (!remove_and_close(s, require_idle)) return false;
    app->on_disconnect(handle(s), reason);
    return true;
  }

  void sweep() {
    auto now = Clock::now();
    auto timeout = cfg.session_timeout;
    std::vector<std::shared_ptr<SessionInner>> expired;
    std::vector<std::pair<TimePoint, std::shared_ptr<SessionInner>>> detached;
    for (auto it = sessions.begin(); it != sessions.end();) {
      auto& s = it->second;
      bool keep = true;
      if (s->closed) {
        keep = !s->closed_at || now - *s->closed_at <= timeout;
      } else if (s->poll_in_flight == 0) {
        bool idle;
        if (s->resumable()) {
          auto away = now - s->detached_at;
          if (away <= s->resume_grace && away > s->poll_gap) detached.emplace_back(s->detached_at, s);
          idle = away > s->resume_grace;
        } else {
          idle = now - s->last_active > timeout;
        }
        if (idle) {
          s->closed = true;
          s->closed_at = now;
          expired.push_back(s);
          keep = false;
        }
      }
      it = keep ? std::next(it) : sessions.erase(it);
    }
    auto cap = cfg.max_detached_resumable;
    if (cap > 0 && detached.size() > cap) {
      std::sort(detached.begin(), detached.end(), [](auto& a, auto& b) { return a.first < b.first; });
      for (std::size_t i = 0; i < detached.size() - cap; ++i) {
        auto& s = detached[i].second;
        if (!s->closed && s->poll_in_flight == 0 && now - s->detached_at > s->poll_gap) {
          s->closed = true;
          s->closed_at = now;
          sessions.erase(s->id);
          expired.push_back(s);
        }
      }
    }
    for (auto& s : expired) {
      s->finish_close();
      log_at(LogLevel::info, "pollmux: evicting idle session " + s->id);
      app->on_disconnect(handle(s), DisconnectReason::evicted);
    }
  }

  asio::awaitable<void> run_sweeper(std::shared_ptr<asio::steady_timer> t) {
    auto self = shared_from_this();
    for (;;) {
      t->expires_after(cfg.sweep_interval);
      std::error_code ec;
      co_await t->async_wait(asio::redirect_error(asio::use_awaitable, ec));
      if (ec || sweeper != t) co_return;
      sweep();
    }
  }

  asio::awaitable<ServerResponse> route(ServerRequest& req);
  asio::awaitable<ServerResponse> connect(ServerRequest& req);
  asio::awaitable<ServerResponse> poll(const std::string& id, ServerRequest& req);
  asio::awaitable<ServerResponse> send_stream(std::shared_ptr<SessionInner> s, ServerRequest& req);
  asio::awaitable<ServerResponse> batch_resumable(std::shared_ptr<SessionInner> s, ServerRequest& req, bool send);
  ServerResponse websocket(const std::string& id, ServerRequest& req);
  asio::awaitable<ServerResponse> resume(const std::string& id, ServerRequest& req);
  ServerResponse remove(const std::string& id);
};

namespace {

/// Holds a poll or transport attached to its session; reports a poll that
/// never delivered its response.
class PollGuard {
 public:
  PollGuard(std::shared_ptr<ServerInner> server, std::shared_ptr<SessionInner> s, bool websocket = false)
      : server_(std::move(server)), s_(std::move(s)), websocket_(websocket) {}
  PollGuard(const PollGuard&) = delete;
  PollGuard& operator=(const PollGuard&) = delete;
  ~PollGuard() {
    auto now = Clock::now();
    --s_->poll_in_flight;
    s_->last_active = now;
    if (websocket_) s_->ws_attached = false;
    if (s_->poll_in_flight == 0) s_->detached_at = now;
    if (!delivered_) server_->app->on_poll_dropped(ServerInner::handle(s_));
  }
  void mark_delivered() { delivered_ = true; }
  const std::shared_ptr<SessionInner>& session() const { return s_; }

 private:
  std::shared_ptr<ServerInner> server_;
  std::shared_ptr<SessionInner> s_;
  bool websocket_;
  bool delivered_ = false;
};

/// Releases a direction of a resumable session when its handler ends.
class AttGuard {
 public:
  AttGuard(std::shared_ptr<SessionInner> s, std::shared_ptr<Attachment> a) : s_(std::move(s)), att(std::move(a)) {}
  AttGuard(const AttGuard&) = delete;
  AttGuard& operator=(const AttGuard&) = delete;
  ~AttGuard() { s_->att.detach(att); }

 private:
  std::shared_ptr<SessionInner> s_;

 public:
  std::shared_ptr<Attachment> att;
};

std::unique_ptr<AttGuard> attach(const std::shared_ptr<SessionInner>& s, Dir dir) {
  auto a = s->att.attach(s->ex, dir);
  if (!a) return nullptr;
  return std::make_unique<AttGuard>(s, std::move(a));
}

std::unique_ptr<PollGuard> begin_poll(const std::shared_ptr<ServerInner>& server,
                                      const std::shared_ptr<SessionInner>& s) {
  auto now = Clock::now();
  if (s->closed || s->resume_expired(now)) return nullptr;
  ++s->poll_in_flight;
  s->last_active = now;
  return std::make_unique<PollGuard>(server, s);
}

ServerResponse octets(int status, Bytes body) {
  ServerResponse r;
  r.status = status;
  r.headers.add("Content-Type", "application/octet-stream");
  r.body = std::move(body);
  return r;
}

struct StreamPoll {
  std::unique_ptr<PollGuard> guard;
  std::unique_ptr<AttGuard> att;
  TimePoint deadline;
};

/// The frames of a streamed download leg (§11).
asio::awaitable<void> stream_frames(std::shared_ptr<StreamPoll> st, ServerConfig cfg, ChunkSink& sink) {
  auto s = st->guard->session();
  bool ended = false;
  while (!ended) {
    Bytes out;
    if (s->rs && st->att) {
      auto& rs = *s->rs;
      auto* att = st->att->att.get();
      for (;;) {
        Next next = co_await rs.next_out(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window, att);
        if (next.kind == Next::closed) {
          ended = true;
          append_frame(out, kFrameGone, 0, {});
          break;
        }
        if (next.kind == Next::kicked) {
          st->guard->mark_delivered();
          co_return;
        }
        if (!att->is_kicked())
          if (auto ack = rs.take_ack()) append_frame(out, kFrameAck, *ack, {});
        if (next.kind == Next::data)
          append_frame(out, kFrameSeqData, next.offset, next.bytes);
        else if (next.kind != Next::interrupted)
          append_frame(out, kFrameHeartbeat, 0, {});
        if (!out.empty()) break;
      }
    } else {
      auto got = co_await s->down->read_available(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window);
      if (!got) {
        ended = true;
        append_frame(out, kFrameGone, 0, {});
      } else if (got->empty()) {
        append_frame(out, kFrameHeartbeat, 0, {});
      } else {
        append_frame(out, kFrameData, 0, *got);
      }
    }
    if (!ended && Clock::now() > st->deadline) {
      append_frame(out, kFrameEnd, 0, {});
      ended = true;
    }
    co_await sink.write(out);
  }
  st->guard->mark_delivered();
}

ServerResponse stream_poll(std::unique_ptr<PollGuard> guard, const ServerConfig& cfg) {
  auto s = guard->session();
  std::unique_ptr<AttGuard> att;
  if (s->rs) {
    att = attach(s, Dir::down);
    if (!att) {
      guard->mark_delivered();
      return error(503, "a resume is in progress, retry");
    }
    s->rs->reset_ack();
  }
  auto st = std::make_shared<StreamPoll>(StreamPoll{std::move(guard), std::move(att), Clock::now() + cfg.stream_max_duration});
  ServerResponse r;
  r.headers.add("Content-Type", "application/octet-stream");
  r.headers.add("X-Accel-Buffering", "no");
  r.stream = [st, cfg](ChunkSink& sink) { return stream_frames(st, cfg, sink); };
  return r;
}

/// Whether a body of unknown length carries no bytes.
asio::awaitable<bool> body_is_empty(ServerRequest& req) {
  if (req.body_known_empty()) co_return true;
  std::uint8_t b[512];
  try {
    for (;;) {
      auto n = co_await timed(req.read(b), kStreamReadGrace);
      if (!n) co_return false;
      if (*n > 0) co_return false;
      if (req.body_done()) co_return true;
    }
  } catch (const Error&) {
  }
  co_return false;
}

enum class WsEnd { session_closed, failed };

asio::awaitable<std::string> ws_read_loop(std::shared_ptr<SessionInner> s, Attachment* att, WebSocket& ws,
                                          Duration idle) {
  try {
    for (;;) {
      auto m = co_await timed(ws.read_message(), idle);
      if (!m) co_return "no message for " + fmt(idle);
      if (!*m) co_return std::string("peer closed");
      Frame f = decode_ws_message(**m);
      switch (f.kind) {
        case kFrameHeartbeat:
          break;
        case kFrameData:
          if (s->rs) {
            s->rs->mark_broken();
            co_return std::string("unnumbered data frame on a resumable session");
          }
          if (!f.data.empty() && !s->up->write(f.data)) co_return std::string("session closed");
          break;
        case kFrameSeqData:
        case kFrameAck: {
          if (!s->rs || !att) co_return "unexpected websocket frame type " + std::to_string(f.kind);
          if (att->is_kicked()) co_return std::string("displaced");
          RelError r = f.kind == kFrameAck ? s->rs->ack(f.offset) : s->rs->recv_in(f.offset, f.data);
          if (r != RelError::ok) co_return std::string(to_string(r));
          break;
        }
        default:
          co_return "unexpected websocket frame type " + std::to_string(f.kind);
      }
    }
  } catch (const std::exception& e) {
    co_return std::string(e.what());
  }
}

asio::awaitable<WsEnd> ws_write_loop(std::shared_ptr<SessionInner> s, Attachment* att, WebSocket& ws,
                                     ServerConfig cfg, Duration idle) {
  try {
    for (;;) {
      std::vector<Frame> msgs;
      if (s->rs && att) {
        auto& rs = *s->rs;
        Next next = co_await rs.next_out(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window, att);
        if (next.kind == Next::closed) co_return WsEnd::session_closed;
        if (next.kind == Next::kicked) co_return WsEnd::failed;
        if (!att->is_kicked())
          if (auto ack = rs.take_ack()) msgs.push_back(Frame::ack(*ack));
        if (next.kind == Next::data)
          msgs.push_back(Frame::seq_data(next.offset, next.bytes));
        else if (next.kind != Next::interrupted)
          msgs.push_back(Frame::of(kFrameHeartbeat));
      } else {
        auto got =
            co_await s->down->read_available(cfg.poll_buffer_bytes, cfg.heartbeat_interval, cfg.coalesce_window);
        if (!got) co_return WsEnd::session_closed;
        if (got->empty())
          msgs.push_back(Frame::of(kFrameHeartbeat));
        else
          msgs.push_back(Frame{kFrameData, std::move(*got), 0});
      }
      for (const auto& f : msgs) {
        auto ok = co_await timed(ws.write_binary(encode_ws_message(f)), idle);
        if (!ok) co_return WsEnd::failed;
      }
    }
  } catch (const std::exception&) {
    co_return WsEnd::failed;
  }
}

asio::awaitable<WsEnd> ws_legs(std::shared_ptr<SessionInner> s, Attachment* att, WebSocket& ws, ServerConfig cfg,
                               Duration idle) {
  auto r = co_await race(ws_read_loop(s, att, ws, idle), ws_write_loop(s, att, ws, cfg, idle));
  if (r.index() == 0) {
    log_at(LogLevel::debug, "pollmux: websocket attachment of " + s->id + " ended: " + std::get<0>(r));
    co_return WsEnd::failed;
  }
  co_return std::get<1>(r);
}

asio::awaitable<void> run_websocket(std::unique_ptr<HttpConn> conn, std::shared_ptr<PollGuard> guard,
                                    std::shared_ptr<AttGuard> attg, ServerConfig cfg) {
  auto s = guard->session();
  Attachment* att = attg ? attg->att.get() : nullptr;
  if (s->rs && att) {
    if (att->is_kicked()) co_return;
    s->rs->reset_ack();
  }
  Duration idle = cfg.heartbeat_interval + kStreamReadGrace;
  WebSocket ws(std::move(conn), WebSocket::Role::server, cfg.max_send_bytes + 1 + kOffsetLen);
  WsEnd end = WsEnd::failed;
  try {
    if (att) {
      auto r = co_await race(ws_legs(s, att, ws, cfg, idle), att->kicked());
      if (r.index() == 0) end = std::get<0>(r);
    } else {
      end = co_await ws_legs(s, att, ws, cfg, idle);
    }
  } catch (const std::exception&) {
  }
  if (end == WsEnd::session_closed) {
    try {
      co_await timed(ws.write_close(1000), std::chrono::seconds(1));
    } catch (const std::exception&) {
    }
  }
}

}  // namespace

asio::awaitable<ServerResponse> ServerInner::route(ServerRequest& req) {
  std::string_view path = req.path();
  if (!prefix.empty()) {
    if (path.substr(0, prefix.size()) != prefix || path.size() == prefix.size() || path[prefix.size()] != '/')
      co_return error(404, "not found");
    path.remove_prefix(prefix.size());
  }
  path.remove_prefix(1);
  const std::string& m = req.method();
  auto method_not_allowed = [](const char* allow) {
    auto r = ServerResponse::empty(405);
    r.headers.add("Allow", allow);
    return r;
  };
  if (path == "connect") {
    if (m != "POST") co_return method_not_allowed("POST");
    co_return co_await connect(req);
  }
  auto slash = path.find('/');
  std::string id(path.substr(0, slash));
  if (id.empty()) co_return error(404, "not found");
  if (slash == std::string_view::npos) {
    if (m != "DELETE") co_return method_not_allowed("DELETE");
    co_return remove(id);
  }
  auto rest = path.substr(slash + 1);
  if (rest == "poll") {
    if (m != "POST") co_return method_not_allowed("POST");
    co_return co_await poll(id, req);
  }
  if (rest == "ws") {
    if (m != "GET") co_return method_not_allowed("GET");
    co_return websocket(id, req);
  }
  if (rest == "resume") {
    if (m != "POST") co_return method_not_allowed("POST");
    co_return co_await resume(id, req);
  }
  co_return error(404, "not found");
}

asio::awaitable<ServerResponse> ServerInner::connect(ServerRequest& req) {
  auto self = shared_from_this();
  Bytes body;
  if (co_await req.read_all(kMaxConnectBody, body) != ServerRequest::ReadAll::ok)
    co_return error(400, "malformed connect request");
  auto cr = ConnectRequest::parse(std::string_view(reinterpret_cast<const char*>(body.data()), body.size()));
  if (!cr) co_return error(400, "malformed connect request");
  if (cr->protocol_version != kProtocolVersion)
    co_return error(426, "unsupported protocol_version " + std::to_string(cr->protocol_version) +
                             ", this server speaks " + std::to_string(kProtocolVersion));
  Meta meta = cr->meta;
  std::optional<ServerResponse> rejected;
  try {
    Meta extra = co_await app->authenticate(req.headers(), *cr);
    for (auto& kv : extra) meta[kv.first] = kv.second;
  } catch (const StatusError& e) {
    rejected = error(e.status(), e.what());
  }
  if (rejected) co_return std::move(*rejected);

  bool offers_stream = cfg.poll_mode == PollMode::stream;
  bool stream_down = offers_stream && cr->prefer_stream_mode;
  bool stream_up = offers_stream && cr->prefer_stream_upload;
  bool websocket = cfg.enable_websocket && cr->prefer_websocket;
  // §6: WebSocket, both directions streamed, or the batch capability.
  bool resumable =
      cfg.enable_resume && cr->prefer_resume && (websocket || cr->batch_resume || (stream_down && stream_up));
  bool batch_resume = resumable && cr->batch_resume;

  auto s = std::make_shared<SessionInner>(ex);
  s->id = random_session_id();
  s->meta = meta;
  s->stream_download = stream_down;
  s->stream_upload = stream_up;
  s->websocket = websocket;
  s->batch_resume = batch_resume;
  s->resume_grace = cfg.resume_grace;
  if (cfg.high_water_warn > 0) {
    s->up->watch_high_water(cfg.high_water_warn, "session " + s->id + " to_server");
    s->down->watch_high_water(cfg.high_water_warn, "session " + s->id + " to_client");
  }
  if (resumable) {
    s->rs = std::make_unique<Reliable>(s->down, s->up, cfg.max_replay_bytes);
    if (!websocket && !stream_up) {
      // Every upload response carries the upstream ack.
      s->rs->disable_eager_ack();
      if (!stream_down) {
        auto ms = std::min<std::uint64_t>(cr->poll_interval_ms, millis(cfg.resume_grace));
        s->poll_gap = std::chrono::milliseconds(ms) + kBatchPollGapAllowance;
      }
    }
  }
  auto now = Clock::now();
  s->last_active = now;
  s->detached_at = now;
  sessions[s->id] = s;
  std::string failure;
  try {
    co_await app->on_connect(app_session(s));
  } catch (const std::exception& e) {
    failure = e.what();
    if (failure.empty()) failure = "error";
  }
  if (!failure.empty()) {
    log_at(LogLevel::error, "pollmux: on_connect rejected session " + s->id + ": " + failure);
    auto it = sessions.find(s->id);
    if (it != sessions.end() && it->second == s) sessions.erase(it);
    s->mark_closed();
    co_return error(500, "failed to set up session");
  }
  log_at(LogLevel::info, "pollmux: session created " + s->id + " (resumable: " + (resumable ? "true" : "false") + ")");

  ConnectResponse resp;
  resp.protocol_version = kProtocolVersion;
  resp.session_id = s->id;
  resp.limits.max_send_bytes = cfg.max_send_bytes;
  resp.limits.poll_timeout_ms = millis(cfg.poll_timeout);
  resp.limits.session_timeout_ms = millis(cfg.session_timeout);
  resp.limits.poll_buffer_bytes = cfg.poll_buffer_bytes;
  if (stream_down || stream_up || websocket) {
    resp.limits.heartbeat_interval_ms = millis(cfg.heartbeat_interval);
    resp.limits.stream_max_duration_ms = millis(cfg.stream_max_duration);
  }
  if (resumable) resp.limits.resume_grace_ms = millis(cfg.resume_grace);
  resp.meta = meta;
  resp.poll_mode = std::string(stream_down ? kPollModeStream : kPollModeBatch);
  if (stream_up) resp.upload_stream_mode = std::string(kPollModeStream);
  if (websocket) resp.transport = std::string(kTransportWebSocket);
  resp.resumable = resumable;
  resp.batch_resume = batch_resume;
  co_return ServerResponse::json(200, resp.to_json());
}

asio::awaitable<ServerResponse> ServerInner::poll(const std::string& id, ServerRequest& req) {
  auto self = shared_from_this();
  auto s = get(id);
  if (!s) co_return error(404, "session not found");
  auto guard = begin_poll(self, s);
  if (!guard) co_return error(410, "session closed");
  app->on_poll(handle(s), req.headers());
  const Headers& headers = req.headers();

  if (header_is_true(headers, kHeaderSendStream)) {
    guard->mark_delivered();
    if (s->rs && (s->websocket || !s->stream_upload)) co_return error(400, "session did not negotiate streamed uploads");
    co_return co_await send_stream(s, req);
  }
  if (s->rs) {
    bool send = header_is_true(headers, kHeaderSendOnly);
    bool receive = header_is_true(headers, kHeaderReceiveOnly);
    if (s->websocket || send == receive) {
      guard->mark_delivered();
      co_return error(400, "resumable HTTP session requires exactly one direction");
    }
    if (receive && s->stream_download) co_return stream_poll(std::move(guard), cfg);
    if (s->batch_resume && (!send || !s->stream_upload)) {
      auto resp = co_await batch_resumable(s, req, send);
      guard->mark_delivered();
      co_return resp;
    }
    guard->mark_delivered();
    co_return error(400, "session did not negotiate this batch direction");
  }
  Bytes data;
  switch (co_await req.read_all(cfg.max_send_bytes, data)) {
    case ServerRequest::ReadAll::ok:
      s->up->write(data);
      break;
    case ServerRequest::ReadAll::too_large:
      log_at(LogLevel::error, "pollmux: closing session " + id +
                                  ": request body exceeded max_send_bytes=" + std::to_string(cfg.max_send_bytes));
      guard->mark_delivered();
      close_session(s, DisconnectReason::protocol_violation);
      co_return error(413, "request body exceeds max_send_bytes=" + std::to_string(cfg.max_send_bytes));
    case ServerRequest::ReadAll::error:
      guard->mark_delivered();
      co_return error(400, "failed to read request body");
  }
  if (header_is_true(headers, kHeaderSendOnly)) {
    guard->mark_delivered();
    co_return ServerResponse::empty(200);
  }
  if (s->stream_download) co_return stream_poll(std::move(guard), cfg);
  auto got = co_await s->down->read_available(cfg.poll_buffer_bytes, cfg.poll_timeout, cfg.coalesce_window);
  guard->mark_delivered();
  if (!got) co_return error(410, "session closed");
  if (got->empty()) co_return ServerResponse::empty(204);
  co_return octets(200, std::move(*got));
}

asio::awaitable<ServerResponse> ServerInner::send_stream(std::shared_ptr<SessionInner> s, ServerRequest& req) {
  bool probe = header_is_true(req.headers(), kHeaderSendStreamProbe);
  Reliable* rs = probe ? nullptr : s->rs.get();
  std::unique_ptr<AttGuard> attg;
  if (rs) {
    attg = attach(s, Dir::up);
    if (!attg) co_return error(503, "a resume is in progress, retry");
  }
  Attachment* att = attg ? attg->att.get() : nullptr;
  FrameDecoder dec(cfg.max_send_bytes);
  Duration idle = cfg.heartbeat_interval + kStreamReadGrace;
  Bytes buf(64 << 10);
  for (;;) {
    std::optional<std::size_t> n;
    try {
      if (att) {
        auto r = co_await race(timed(req.read(buf), idle), att->kicked());
        if (r.index() == 1) co_return error(503, "displaced by a newer transport");
        n = std::get<0>(r);
      } else {
        n = co_await timed(req.read(buf), idle);
      }
    } catch (const Error&) {
      co_return error(400, "send stream failed");
    }
    if (!n) {
      log_at(LogLevel::debug, "pollmux: send stream for " + s->id + " went idle");
      co_return error(408, "send stream idle");
    }
    if (*n == 0) {
      if (dec.at_boundary()) co_return ServerResponse::empty(200);
      co_return error(400, "send stream ended mid-frame");
    }
    std::vector<Frame> frames;
    try {
      frames = dec.feed(ByteView(buf.data(), *n));
    } catch (const Error& e) {
      co_return error(400, std::string("undecodable frame: ") + e.what());
    }
    for (const auto& f : frames) {
      switch (f.kind) {
        case kFrameData:
          if (f.data.empty() || probe) break;
          if (rs) {
            rs->mark_broken();
            co_return error(400, "resumable session requires seq-data frames");
          }
          if (!s->up->write(f.data)) co_return error(410, "session closed");
          break;
        case kFrameSeqData:
        case kFrameAck: {
          if (!rs || !att) co_return error(400, "seq-data and ack frames require a resumable session");
          if (att->is_kicked()) co_return error(503, "displaced by a newer transport");
          RelError r = f.kind == kFrameAck ? rs->ack(f.offset) : rs->recv_in(f.offset, f.data);
          if (r == RelError::closed) co_return error(410, "session closed");
          if (r != RelError::ok) {
            log_at(LogLevel::warn, "pollmux: send stream of " + s->id +
                                       " rejected, no longer resumable: " + std::string(to_string(r)));
            co_return error(400, to_string(r));
          }
          break;
        }
        case kFrameHeartbeat:
          break;
        case kFrameEnd:
          co_return ServerResponse::empty(200);
        default: {
          char b[8];
          std::snprintf(b, sizeof b, "%#x", f.kind);
          co_return error(400, std::string("unexpected frame type ") + b + " on send-stream");
        }
      }
    }
  }
}

asio::awaitable<ServerResponse> ServerInner::batch_resumable(std::shared_ptr<SessionInner> s, ServerRequest& req,
                                                             bool send) {
  auto self = shared_from_this();
  Reliable* rs = s->rs.get();
  if (!rs) co_return error(400, "session is not resumable");
  std::string err;
  auto ack = batch_offset(req.headers(), kHeaderRecvOffset, err);
  if (!ack) co_return error(400, err);
  std::uint64_t off = 0;
  if (send) {
    auto o = batch_offset(req.headers(), kHeaderSendOffset, err);
    if (!o) co_return error(400, err);
    off = *o;
  } else if (!co_await body_is_empty(req)) {
    co_return error(400, "receive-only batch must have an empty body");
  }
  auto attg = attach(s, send ? Dir::up : Dir::down);
  if (!attg) co_return error(503, "a resume is in progress, retry");
  Attachment* att = attg->att.get();
  Bytes data;
  if (send) {
    auto r = co_await race(req.read_all(cfg.max_send_bytes, data), att->kicked());
    if (r.index() == 1) co_return error(503, "displaced by a newer transport");
    switch (std::get<0>(r)) {
      case ServerRequest::ReadAll::ok:
        break;
      case ServerRequest::ReadAll::too_large:
        close_session(s, DisconnectReason::protocol_violation);
        co_return error(413, "batch body exceeds max_send_bytes");
      case ServerRequest::ReadAll::error:
        co_return error(400, "failed to read batch body");
    }
  }
  if (att->is_kicked()) co_return error(503, "displaced by a newer transport");
  if (RelError e = rs->ack(*ack); e != RelError::ok) co_return error(400, to_string(e));
  if (send) {
    RelError e = rs->recv_in(off, data);
    if (e == RelError::closed) co_return error(410, "session closed");
    if (e != RelError::ok) co_return error(400, to_string(e));
    auto r = ServerResponse::empty(200);
    r.headers.add(std::string(kHeaderRecvOffset), std::to_string(rs->recv_offset()));
    co_return r;
  }
  // A batch client polls serially: anything past its ack went out in a
  // response it never got.
  rs->rewind_to_acked();
  Next next = co_await rs->next_out(cfg.poll_buffer_bytes, cfg.poll_timeout, cfg.coalesce_window, att);
  std::string recv = std::to_string(rs->recv_offset());
  switch (next.kind) {
    case Next::closed:
      co_return error(410, "session closed");
    case Next::kicked:
      co_return error(503, "displaced by a newer transport");
    case Next::data: {
      auto r = octets(200, std::move(next.bytes));
      r.headers.add(std::string(kHeaderRecvOffset), recv);
      r.headers.add(std::string(kHeaderSendOffset), std::to_string(next.offset));
      co_return r;
    }
    default: {
      auto r = ServerResponse::empty(204);
      r.headers.add(std::string(kHeaderRecvOffset), recv);
      co_return r;
    }
  }
}

ServerResponse ServerInner::websocket(const std::string& id, ServerRequest& req) {
  auto s = get(id);
  if (!s) return error(404, "session not found");
  if (!s->websocket) return error(400, "session was not negotiated for websocket transport");
  std::shared_ptr<AttGuard> attg;
  if (s->rs) {
    attg = attach(s, Dir::both);
    if (!attg) return error(503, "a resume is in progress, retry");
  }
  auto now = Clock::now();
  if (s->closed || s->resume_expired(now)) return error(410, "session closed");
  if (!attg && s->ws_attached) return error(409, "session already has a websocket attached");
  s->ws_attached = true;
  ++s->poll_in_flight;
  s->last_active = now;
  auto guard = std::make_shared<PollGuard>(shared_from_this(), s, !attg);
  guard->mark_delivered();

  const Headers& h = req.headers();
  auto key = h.get("Sec-WebSocket-Key");
  auto key_bytes = key ? base64_decode(trim(*key)) : std::nullopt;
  if (!h.has_token("Connection", "upgrade") || !h.has_token("Upgrade", "websocket"))
    return error(400, "Connection: upgrade and Upgrade: websocket required");
  if (h.get("Sec-WebSocket-Version") != std::optional<std::string_view>("13")) {
    auto r = error(426, "Sec-WebSocket-Version: 13 required");
    r.headers.add("Sec-WebSocket-Version", "13");
    return r;
  }
  if (!key_bytes || key_bytes->size() != 16) return error(400, "invalid Sec-WebSocket-Key");

  ServerResponse r;
  r.status = 101;
  r.headers.add("Upgrade", "websocket");
  r.headers.add("Connection", "Upgrade");
  r.headers.add("Sec-WebSocket-Accept", ws_accept_key(trim(*key)));
  auto c = cfg;
  r.upgrade = [guard, attg, c](std::unique_ptr<HttpConn> conn) {
    return run_websocket(std::move(conn), guard, attg, c);
  };
  return r;
}

asio::awaitable<ServerResponse> ServerInner::resume(const std::string& id, ServerRequest& req) {
  auto self = shared_from_this();
  auto s = get(id);
  if (!s) co_return error(404, "session not found");
  Bytes body;
  if (co_await req.read_all(kMaxConnectBody, body) != ServerRequest::ReadAll::ok)
    co_return error(400, "malformed resume request");
  auto rq = ResumeRequest::parse(std::string_view(reinterpret_cast<const char*>(body.data()), body.size()));
  if (!rq) co_return error(400, "malformed resume request");
  if (rq->protocol_version != kProtocolVersion)
    co_return error(426, "unsupported protocol_version " + std::to_string(rq->protocol_version) +
                             ", this server speaks " + std::to_string(kProtocolVersion));
  Reliable* rs = s->rs.get();
  if (!rs) co_return error(409, "session was not negotiated as resumable");
  auto guard = begin_poll(self, s);
  if (!guard) co_return error(410, "session closed");
  guard->mark_delivered();
  if (rs->is_broken()) co_return error(409, "session is no longer resumable");
  if (!s->att.begin_resume()) co_return error(503, "another resume is in progress");
  bool resumed = rs->resume_out(rq->recv_offset);
  if (!resumed) {
    log_at(LogLevel::warn, "pollmux: refusing to resume " + id + " from offset " + std::to_string(rq->recv_offset) +
                               ", outside the replayable range");
    rs->mark_broken();
  }
  std::uint64_t up = rs->recv_offset();
  s->att.resuming = false;
  if (!resumed) co_return error(409, "recv_offset is outside the replayable range");
  log_at(LogLevel::info, "pollmux: session resumed " + id + " (client recv_offset " +
                             std::to_string(rq->recv_offset) + ", server recv_offset " + std::to_string(up) + ")");
  ResumeResponse rr;
  rr.recv_offset = up;
  co_return ServerResponse::json(200, rr.to_json());
}

ServerResponse ServerInner::remove(const std::string& id) {
  auto s = get(id);
  if (!s) return error(404, "session not found");
  if (!close_session(s, DisconnectReason::client_delete)) sessions.erase(id);
  log_at(LogLevel::info, "pollmux: session deleted " + id);
  return ServerResponse::empty(200);
}

asio::awaitable<ServerResponse> route_weak(std::weak_ptr<ServerInner> weak, ServerRequest& req) {
  auto inner = weak.lock();
  if (!inner) co_return error(503, "server stopped");
  co_return co_await inner->route(req);
}

}  // namespace detail

// --- SessionHandle ---

const std::string& SessionHandle::id() const { return s_->id; }
const Meta& SessionHandle::meta() const { return s_->meta; }
bool SessionHandle::stream_download() const { return s_->stream_download; }
bool SessionHandle::stream_upload() const { return s_->stream_upload; }
bool SessionHandle::websocket() const { return s_->websocket; }
bool SessionHandle::resumable() const { return s_->resumable(); }
std::optional<std::chrono::steady_clock::time_point> SessionHandle::resume_deadline() const {
  if (!s_->resumable() || s_->poll_in_flight != 0 || s_->closed) return std::nullopt;
  return s_->detached_at + s_->resume_grace;
}
std::uint32_t SessionHandle::poll_in_flight() const { return s_->poll_in_flight; }
std::pair<std::size_t, std::size_t> SessionHandle::hi_water() const {
  return {s_->up->hi_water(), s_->down->hi_water()};
}
bool SessionHandle::is_closed() const { return s_->closed; }
void SessionHandle::close() const { s_->mark_closed(); }
asio::awaitable<void> SessionHandle::closed() const {
  auto s = s_;
  while (!s->closed) co_await s->closed_sig.wait();
}

// --- ServerSession ---

ServerSession& ServerSession::operator=(ServerSession&& o) noexcept {
  if (this != &o) {
    if (live_) handle_.close();
    handle_ = std::move(o.handle_);
    ex_ = std::move(o.ex_);
    live_ = o.live_;
    o.live_ = false;
  }
  return *this;
}

ServerSession::~ServerSession() {
  if (live_ && handle_.s_) handle_.close();
}

asio::any_io_executor ServerSession::get_executor() const { return ex_; }

asio::awaitable<std::size_t> ServerSession::read(std::span<std::uint8_t> buf) {
  auto s = handle_.s_;
  co_return co_await s->up->read_into(buf);
}

asio::awaitable<void> ServerSession::write(ByteView data) {
  auto s = handle_.s_;
  if (s->closed) throw Error(ErrorKind::closed, "pollmux: session closed");
  while (!data.empty()) {
    co_await s->down->wait_below(detail::kIoBuffer);
    if (s->closed) throw Error(ErrorKind::closed, "pollmux: session closed");
    auto n = std::min(data.size(), detail::kIoBuffer);
    s->down->write(data.first(n));
    data = data.subspan(n);
  }
}

asio::awaitable<void> ServerSession::close() {
  handle_.close();
  co_return;
}

// --- Server ---

Server::Server(asio::any_io_executor ex, ServerConfig config, std::shared_ptr<Application> app) {
  config.check();
  if (!app) throw Error(ErrorKind::invalid_argument, "pollmux: server needs an application");
  s_ = std::make_shared<detail::ServerInner>(std::move(ex), std::move(config), std::move(app));
}

asio::ip::tcp::endpoint Server::listen(const asio::ip::tcp::endpoint& endpoint, std::string prefix) {
  auto& s = *s_;
  std::string_view p = prefix;
  while (!p.empty() && p.front() == '/') p.remove_prefix(1);
  while (!p.empty() && p.back() == '/') p.remove_suffix(1);
  s.prefix = p.empty() ? std::string() : "/" + std::string(p);
  if (!s.http) {
    std::weak_ptr<detail::ServerInner> weak = s_;
    s.http = std::make_shared<detail::HttpServer>(
        s.ex, [weak](detail::ServerRequest& req) { return detail::route_weak(weak, req); });
  }
  auto acc = std::make_shared<asio::ip::tcp::acceptor>(s.ex);
  acc->open(endpoint.protocol());
  acc->set_option(asio::ip::tcp::acceptor::reuse_address(true));
  acc->bind(endpoint);
  acc->listen();
  auto bound = acc->local_endpoint();
  auto http = s.http;
  asio::co_spawn(s.ex, http->serve(acc), [http](std::exception_ptr) {});
  if (!s.sweeper) {
    s.sweeper = std::make_shared<asio::steady_timer>(s.ex);
    asio::co_spawn(s.ex, s.run_sweeper(s.sweeper), asio::detached);
  }
  return bound;
}

void Server::stop() {
  auto& s = *s_;
  if (s.http) {
    s.http->stop();
    s.http = nullptr;
  }
  if (s.sweeper) {
    s.sweeper->cancel();
    s.sweeper = nullptr;
  }
}

const ServerConfig& Server::config() const { return s_->cfg; }

std::optional<SessionHandle> Server::get(std::string_view id) const {
  auto s = s_->get(id);
  if (!s) return std::nullopt;
  return detail::ServerInner::handle(std::move(s));
}

std::vector<SessionHandle> Server::sessions() const {
  std::vector<SessionHandle> out;
  for (auto& kv : s_->sessions) out.push_back(detail::ServerInner::handle(kv.second));
  return out;
}

bool Server::close_session(const SessionHandle& s, DisconnectReason reason) const {
  return s_->close_session(s.s_, reason);
}

bool Server::close_if_idle(const SessionHandle& s, DisconnectReason reason) const {
  return s_->close_session(s.s_, reason, true);
}

void Server::close_all() const {
  for (auto& s : sessions()) close_session(s, DisconnectReason::server_close);
}

void Server::sweep() const { s_->sweep(); }

}  // namespace pollmux
