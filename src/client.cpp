#include "pollmux/client.hpp"

#include <algorithm>
#include <cstdio>

#include <asio/bind_cancellation_slot.hpp>
#include <asio/cancellation_signal.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/steady_timer.hpp>
#include <asio/this_coro.hpp>
#include <asio/use_awaitable.hpp>

#include "http_client.hpp"
#include "pollmux/error.hpp"
#include "pollmux/log.hpp"
#include "race.hpp"
#include "random.hpp"
#include "reliable.hpp"
#include "websocket.hpp"

namespace pollmux {

std::optional<UploadPreference> parse_upload_preference(std::string_view s) {
  if (s.empty() || s == "auto") return UploadPreference::automatic;
  if (s == "stream") return UploadPreference::stream;
  if (s == "batch") return UploadPreference::batch;
  return std::nullopt;
}

namespace detail {

namespace {

constexpr std::size_t kPipeBytes = 256 << 10;
// A bit over the 256 KiB a buffering proxy typically holds back.
constexpr std::size_t kProbeFillerBytes = (256 << 10) + (4 << 10);
constexpr std::size_t kProbeChunk = 32 << 10;
constexpr Duration kFlushOnClose = std::chrono::seconds(2);
constexpr Duration kResumeInitialBackoff = std::chrono::milliseconds(250);
constexpr Duration kResumeMaxBackoff = std::chrono::seconds(2);
constexpr Duration kLegsMinStable = std::chrono::seconds(2);
constexpr int kMaxConsecutiveFastResumes = 5;
constexpr int kMaxConsecutiveBodyTimeouts = 3;
constexpr std::size_t kErrorBodyLimit = 64 << 10;
constexpr std::size_t kReadChunk = 64 << 10;

ByteView view(std::string_view s) { return ByteView(reinterpret_cast<const std::uint8_t*>(s.data()), s.size()); }

Duration ms(std::uint64_t n) { return std::chrono::milliseconds(n); }

std::string fmt_duration(Duration d) {
  return std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(d).count()) + "ms";
}

void log_at(LogLevel level, const std::string& msg) {
  if (log_enabled(level)) log(level, msg);
}

/// Why a set of legs ended.
class LegError : public std::runtime_error {
 public:
  enum Kind {
    /// The server says the session is over (410, a Gone frame, 404).
    gone,
    /// A response status the leg cannot work with.
    status,
    /// The byte layer caught an inconsistency or the session closed.
    rel,
    /// A batch download started but did not finish in time.
    body_timeout,
    other,
  };

  LegError(Kind k, const std::string& msg, int code = 0, RelError r = RelError::ok)
      : std::runtime_error(msg), kind(k), code(code), rel_error(r) {}

  bool session_gone() const {
    return kind == gone || (kind == rel && rel_error == RelError::closed) ||
           (kind == status && (code == 404 || code == 410));
  }

  Kind kind;
  int code;
  RelError rel_error;
};

LegError other(const std::string& msg) { return LegError(LegError::other, msg); }

LegError status_err(int status, std::string_view body) {
  std::string b(trim(body));
  if (status == 410) return LegError(LegError::gone, "session gone: status 410 " + b, 410);
  return LegError(LegError::status, "status " + std::to_string(status) + (b.empty() ? "" : ": " + b), status);
}

void check_rel(RelError e) {
  if (e != RelError::ok) throw LegError(LegError::rel, std::string(to_string(e)), 0, e);
}

/// a, or nullopt once d has passed.
template <typename T>
asio::awaitable<std::optional<RaceValue<T>>> timed(asio::awaitable<T> a, Duration d) {
  asio::steady_timer t(co_await asio::this_coro::executor, d);
  auto r = co_await race(std::move(a), t.async_wait(asio::use_awaitable));
  if (r.index() == 1) co_return std::nullopt;
  co_return std::optional<RaceValue<T>>(std::get<0>(std::move(r)));
}

asio::awaitable<void> sleep_for(Duration d) {
  asio::steady_timer t(co_await asio::this_coro::executor, d);
  co_await t.async_wait(asio::use_awaitable);
}

Duration jitter(Duration d) {
  std::uint8_t b[4];
  random_bytes(b, sizeof b);
  std::uint32_t r = (std::uint32_t{b[0]} << 24) | (std::uint32_t{b[1]} << 16) | (std::uint32_t{b[2]} << 8) | b[3];
  double f = 0.8 + 0.4 * static_cast<double>(r % 10000) / 10000.0;
  return std::chrono::duration_cast<Duration>(d * f);
}

/// The body of an error response, best effort.
asio::awaitable<std::string> error_text(Exchange& x) {
  std::string text;
  try {
    auto b = co_await x.read_all(kErrorBodyLimit);
    text.assign(b.begin(), b.end());
  } catch (const std::exception&) {
  }
  co_return text;
}

std::uint64_t header_offset(const Headers& h, std::string_view name) {
  auto values = h.get_all(name);
  auto v = parse_offset_header(values);
  if (!v) {
    if (values.size() != 1) throw other("expected exactly one " + std::string(name) + " header");
    throw other("invalid " + std::string(name) + ": \"" + std::string(values[0]) + "\"");
  }
  return *v;
}

asio::awaitable<void> delete_session(HttpClient& http, const Url& url, const Headers& base) {
  try {
    co_await http.request("DELETE", url, base, {}, kDefaultDeleteTimeout);
  } catch (const std::exception&) {
  }
}

void check_limits(const ConnectResponse& cr, Duration poll_interval) {
  cr.validate();
  if (cr.websocket()) return;
  const auto& lim = cr.limits;
  if (ms(lim.poll_timeout_ms) + poll_interval >= ms(lim.session_timeout_ms))
    throw Error(ErrorKind::protocol, "poll_timeout + poll_interval must stay below session_timeout");
  if (cr.resumable && !cr.stream_download() && !cr.stream_upload() && poll_interval >= ms(lim.resume_grace_ms))
    throw Error(ErrorKind::protocol,
                "poll_interval reaches resume_grace: a healthy batch session would expire between polls");
}

asio::awaitable<ConnectResponse> do_connect(HttpClient& http, const Url& url, Headers h, std::string body,
                                            Duration timeout) {
  h.add("Content-Type", "application/json");
  auto r = co_await http.request("POST", url, std::move(h), view(body), timeout);
  int status = r.head.status;
  std::string text = r.text();
  if (status == 426)
    throw Error(ErrorKind::protocol_version, "server requires another protocol version: " + text, status, text);
  if (status == 401 || (status >= 300 && status < 400))
    throw Error(ErrorKind::unauthorized, "unauthorized (status " + std::to_string(status) + ")", status, text);
  if (status != 200)
    throw Error(ErrorKind::connect, "connect refused with status " + std::to_string(status), status, text);
  auto v = json::parse(text);
  if (!v) throw Error(ErrorKind::protocol, "connect response: invalid JSON");
  co_return ConnectResponse::from_json(*v);
}

asio::awaitable<bool> probe_once(HttpClient& http, const Url& url, Headers h) {
  auto x = co_await http.open("POST", url, std::move(h), std::nullopt);
  Bytes zeros(kProbeChunk);
  Bytes frame;
  for (std::size_t sent = 0; sent < kProbeFillerBytes;) {
    std::size_t n = std::min(kProbeChunk, kProbeFillerBytes - sent);
    frame.clear();
    append_frame(frame, kFrameData, 0, ByteView(zeros.data(), n));
    co_await x->write(frame);
    sent += n;
  }
  co_await x->write(encode_frame(Frame::of(kFrameEnd)));
  co_await x->finish();
  auto head = co_await x->response();
  co_await x->read_all(kErrorBodyLimit);
  co_return head.status == 200;
}

/// The connect-time upload probe (§12.4): a real send-stream request of
/// filler the server discards, which must be answered 200 in time.
asio::awaitable<bool> probe_upload_stream(HttpClient& http, const Url& url, Headers h, Duration limit) {
  h.add(std::string(kHeaderSendStream), "true");
  h.add(std::string(kHeaderSendStreamProbe), "true");
  h.add("Content-Type", "application/octet-stream");
  try {
    auto r = co_await timed(probe_once(http, url, std::move(h)), limit);
    co_return r.has_value() && *r;
  } catch (const std::exception&) {
    co_return false;
  }
}

}  // namespace

struct ConnStatusState {
  explicit ConnStatusState(asio::any_io_executor ex) : sig(std::move(ex)) {}
  std::optional<Ended> ended;
  Signal sig;
};

struct ConnShared {
  ConnShared(const Connector& c, asio::any_io_executor e, std::shared_ptr<HttpClient> h, ConnectResponse r,
             bool upload_stream_, Headers base)
      : ex(e),
        http(std::move(h)),
        response(std::move(r)),
        base_headers(std::move(base)),
        local_health(c.local_health_),
        poll_interval(c.poll_interval_),
        poll_grace(c.poll_grace_),
        send_timeout(c.send_timeout_),
        dial_timeout(c.dial_timeout_),
        coalesce(c.coalesce_window_),
        upload_stream(upload_stream_),
        status(std::make_shared<ConnStatusState>(e)),
        done_sig(e) {
    const auto& id = response.session_id;
    poll_url = Url::parse(c.url("/" + id + "/poll"));
    delete_url = Url::parse(c.url("/" + id));
    resume_url = Url::parse(c.url("/" + id + "/resume"));
    ws_url = Url::parse(c.url("/" + id + "/ws"));
    const auto& lim = response.limits;
    std::uint64_t chunk = c.max_send_chunk_ > 0 ? c.max_send_chunk_ : kDefaultMaxSendChunk;
    max_send = static_cast<std::size_t>(std::max<std::uint64_t>(std::min(lim.max_send_bytes, chunk), 1));
    max_frame =
        static_cast<std::size_t>(std::max<std::uint64_t>(std::min(response.poll_buffer_bytes(), lim.max_send_bytes), 1));
    auto out = std::make_shared<Pipe>(e);
    auto inp = std::make_shared<Pipe>(e);
    if (response.resumable) {
      rl = std::make_unique<Reliable>(out, inp, c.max_replay_bytes_);
      if (!response.websocket() && !response.stream_download()) rl->disable_eager_ack();
    } else {
      rl = Reliable::plain(out, inp);
    }
  }

  void end(Ended how) {
    if (status->ended) return;
    status->ended = how;
    status->sig.notify();
    rl->out->close();
  }

  Headers headers() const { return base_headers; }
  Headers download_headers() const {
    Headers h = base_headers;
    h.add(std::string(kHeaderReceiveOnly), "true");
    if (local_health) h.add(std::string(kHeaderLocalHealth), local_health() ? "ok" : "down");
    return h;
  }
  Duration poll_timeout() const { return ms(response.limits.poll_timeout_ms); }
  Duration heartbeat() const { return ms(response.limits.heartbeat_interval_ms); }
  /// How long a streamed or WebSocket download may stay silent.
  Duration idle() const { return heartbeat() + poll_grace; }
  bool websocket() const { return response.websocket(); }

  asio::any_io_executor ex;
  std::shared_ptr<HttpClient> http;
  ConnectResponse response;
  Headers base_headers;
  std::function<bool()> local_health;
  Duration poll_interval, poll_grace, send_timeout, dial_timeout, coalesce;
  Url poll_url, delete_url, resume_url, ws_url;
  /// Bytes per batch upload.
  std::size_t max_send = 1;
  /// Bytes per downstream response or message, and per upstream frame.
  std::size_t max_frame = 1;
  bool upload_stream;
  std::unique_ptr<Reliable> rl;
  std::shared_ptr<ConnStatusState> status;
  bool closing = false;
  bool running = false;
  Signal done_sig;
  asio::cancellation_signal cancel;
};

namespace {

void deliver(Reliable& rl, const Frame& f) {
  bool resumable = rl.resumable();
  switch (f.kind) {
    case kFrameHeartbeat:
      return;
    case kFrameData:
      if (resumable) throw other("server sent an unnumbered data frame on a resumable session");
      check_rel(rl.push_in(f.data));
      return;
    case kFrameSeqData:
      if (!resumable) break;
      check_rel(rl.recv_in(f.offset, f.data));
      return;
    case kFrameAck:
      if (!resumable) break;
      check_rel(rl.ack(f.offset));
      return;
    default:
      break;
  }
  char buf[8];
  std::snprintf(buf, sizeof buf, "%#x", f.kind);
  throw other(std::string("unexpected frame type ") + buf + " on download");
}

/// `GET {prefix}/{id}/ws` over an HTTP/1.1 upgrade (§13.1).
asio::awaitable<std::unique_ptr<WebSocket>> ws_handshake(ConnShared& sh, Headers h, std::string key) {
  auto x = co_await sh.http->open("GET", sh.ws_url, std::move(h), 0);
  auto head = co_await x->response();
  if (head.status != 101) {
    std::string text = co_await error_text(*x);
    throw status_err(head.status, text);
  }
  auto accept = head.headers.get("Sec-WebSocket-Accept");
  if (!accept || *accept != ws_accept_key(key)) throw other("websocket handshake: bad Sec-WebSocket-Accept");
  co_return std::make_unique<WebSocket>(x->take_connection(), WebSocket::Role::client,
                                        static_cast<std::size_t>(sh.response.poll_buffer_bytes()) + 1 + kOffsetLen);
}

asio::awaitable<std::unique_ptr<WebSocket>> dial_ws(ConnShared& sh) {
  Headers h = sh.headers();
  std::string key = ws_new_key();
  h.add("Connection", "Upgrade");
  h.add("Upgrade", "websocket");
  h.add("Sec-WebSocket-Version", "13");
  h.add("Sec-WebSocket-Key", key);
  auto r = co_await timed(ws_handshake(sh, std::move(h), key), sh.dial_timeout);
  if (!r) throw other("websocket dial timed out");
  co_return std::move(*r);
}

struct BatchPoll {
  int status = 0;
  Headers headers;
  Bytes body;
};

asio::awaitable<void> batch_poll(ConnShared& sh, Headers h, std::size_t limit, BatchPoll& p) {
  auto x = co_await sh.http->open("POST", sh.poll_url, std::move(h), 0);
  auto head = co_await x->response();
  p.status = head.status;
  if (p.status != 200 && p.status != 204) {
    std::string text = co_await error_text(*x);
    throw status_err(p.status, text);
  }
  p.headers = std::move(head.headers);
  Bytes buf(kReadChunk);
  for (;;) {
    std::size_t n = co_await x->read(std::span(buf));
    if (n == 0) break;
    p.body.insert(p.body.end(), buf.begin(), buf.begin() + static_cast<std::ptrdiff_t>(n));
    if (p.body.size() > limit) throw other("poll response exceeds poll_buffer_bytes");
  }
}

asio::awaitable<void> batch_download(ConnShared& sh) {
  auto& rl = *sh.rl;
  bool resumable = rl.resumable();
  auto limit = static_cast<std::size_t>(sh.response.poll_buffer_bytes());
  Duration deadline = sh.poll_timeout() + sh.poll_grace;
  if (resumable) deadline += sh.dial_timeout;
  for (;;) {
    Headers h = sh.download_headers();
    if (resumable) h.add(std::string(kHeaderRecvOffset), std::to_string(rl.recv_offset()));
    BatchPoll p;
    auto done = co_await timed(batch_poll(sh, std::move(h), limit, p), deadline);
    if (!done) {
      if (p.status == 200) throw LegError(LegError::body_timeout, "batch poll response body did not finish in time");
      throw other("batch poll timed out");
    }
    if (resumable) {
      if (p.status == 200 && p.body.empty()) throw other("batch response is 200 with an empty body");
      auto ack = header_offset(p.headers, kHeaderRecvOffset);
      if (p.status == 200) check_rel(rl.recv_in(header_offset(p.headers, kHeaderSendOffset), p.body));
      check_rel(rl.ack(ack));
    } else {
      check_rel(rl.push_in(p.body));
    }
    if (p.body.empty() && sh.poll_interval > Duration::zero()) co_await sleep_for(sh.poll_interval);
  }
}

asio::awaitable<std::unique_ptr<Exchange>> open_poll_stream(ConnShared& sh) {
  auto x = co_await sh.http->open("POST", sh.poll_url, sh.download_headers(), 0);
  auto head = co_await x->response();
  if (head.status != 200) {
    std::string text = co_await error_text(*x);
    throw status_err(head.status, text);
  }
  co_return x;
}

asio::awaitable<void> stream_download(ConnShared& sh) {
  Duration idle = sh.idle();
  const char* idle_msg = "stream leg idle for longer than heartbeat interval plus grace";
  Bytes buf(kReadChunk);
  for (;;) {
    auto opened = co_await timed(open_poll_stream(sh), idle);
    if (!opened) throw other(idle_msg);
    std::unique_ptr<Exchange> x = std::move(*opened);
    FrameDecoder dec(sh.response.poll_buffer_bytes());
    bool ended = false;
    while (!ended) {
      auto n = co_await timed(x->read(std::span(buf)), idle);
      if (!n) throw other(idle_msg);
      if (*n == 0) break;
      auto frames = dec.feed(ByteView(buf.data(), *n));
      for (const auto& f : frames) {
        if (f.kind == kFrameEnd) {
          ended = true;
          break;
        }
        if (f.kind == kFrameGone) throw LegError(LegError::gone, "session gone: gone frame");
        deliver(*sh.rl, f);
      }
    }
    if (!ended && !dec.at_boundary()) throw other("stream leg ended mid-frame");
  }
}

/// Returns once the application side is closed and drained.
asio::awaitable<void> batch_upload(ConnShared& sh) {
  auto& rl = *sh.rl;
  bool resumable = rl.resumable();
  bool ack_only = resumable && sh.response.stream_download();
  if (resumable) rl.reset_ack();
  for (;;) {
    Next next = co_await rl.next_out(sh.max_send, sh.poll_timeout(), sh.coalesce);
    if (next.kind == Next::closed) co_return;
    std::uint64_t off = 0;
    Bytes data;
    if (next.kind == Next::data) {
      off = next.offset;
      data = std::move(next.bytes);
    }
    bool due = rl.take_ack().has_value();
    if (data.empty() && !(due && ack_only)) continue;
    Headers h = sh.headers();
    h.add(std::string(kHeaderSendOnly), "true");
    h.add("Content-Type", "application/octet-stream");
    if (resumable) {
      h.add(std::string(kHeaderSendOffset), std::to_string(off));
      h.add(std::string(kHeaderRecvOffset), std::to_string(rl.recv_offset()));
    }
    auto r = co_await sh.http->request("POST", sh.poll_url, std::move(h), data, sh.send_timeout);
    int status = r.head.status;
    if (!resumable) {
      if (status != 200 && status != 204) throw status_err(status, r.text());
      continue;
    }
    if (status != 200) throw status_err(status, r.text());
    auto ack = header_offset(r.head.headers, kHeaderRecvOffset);
    if (!r.body.empty()) throw other("unexpected batch send response body");
    check_rel(rl.ack(ack));
  }
}

/// Feeds one send-stream request; true if it ended because the application
/// closed, false at the leg's maximum duration.
asio::awaitable<bool> feed_send_stream(ConnShared& sh, Exchange& x) {
  auto& rl = *sh.rl;
  auto deadline = Clock::now() + ms(sh.response.limits.stream_max_duration_ms);
  rl.reset_ack();
  for (;;) {
    Next next = co_await rl.next_out(sh.max_frame, sh.heartbeat(), sh.coalesce);
    Bytes out;
    if (next.kind == Next::closed) {
      append_frame(out, kFrameEnd, 0, {});
      co_await x.write(out);
      co_await x.finish();
      co_return true;
    }
    if (auto ack = rl.take_ack()) append_frame(out, kFrameAck, *ack, {});
    if (next.kind == Next::data) {
      if (rl.resumable())
        append_frame(out, kFrameSeqData, next.offset, next.bytes);
      else
        append_frame(out, kFrameData, 0, next.bytes);
    } else if (next.kind != Next::interrupted) {
      append_frame(out, kFrameHeartbeat, 0, {});
    }
    if (Clock::now() > deadline) {
      append_frame(out, kFrameEnd, 0, {});
      co_await x.write(out);
      co_await x.finish();
      co_return false;
    }
    if (!out.empty()) co_await x.write(out);
  }
}

asio::awaitable<bool> send_stream_leg(ConnShared& sh, Headers h) {
  auto x = co_await sh.http->open("POST", sh.poll_url, std::move(h), std::nullopt);
  std::optional<bool> app_closed;
  ResponseHead head;
  auto first = co_await race(x->response(), feed_send_stream(sh, *x));
  if (first.index() == 0) {
    head = std::get<0>(std::move(first));
  } else {
    app_closed = std::get<1>(first);
    head = co_await x->response();
  }
  std::string text = co_await error_text(*x);
  if (head.status != 200) throw status_err(head.status, text);
  co_return app_closed.value_or(false);
}

/// One send-stream request after another (§12); returns once the
/// application side is closed.
asio::awaitable<void> stream_upload(ConnShared& sh) {
  Duration limit = ms(sh.response.limits.stream_max_duration_ms) + sh.heartbeat() + sh.poll_grace;
  for (;;) {
    Headers h = sh.headers();
    h.add(std::string(kHeaderSendStream), "true");
    h.add("Content-Type", "application/octet-stream");
    auto r = co_await timed(send_stream_leg(sh, std::move(h)), limit);
    if (!r) throw other("send-stream request timed out");
    if (*r) co_return;
  }
}

asio::awaitable<void> ws_read(ConnShared& sh, WebSocket& ws) {
  Duration idle = sh.idle();
  for (;;) {
    auto m = co_await timed(ws.read_message(), idle);
    if (!m) throw other("websocket silent for " + fmt_duration(idle));
    if (!*m) throw other("websocket closed");
    deliver(*sh.rl, decode_ws_message(**m));
  }
}

asio::awaitable<void> ws_write(ConnShared& sh, WebSocket& ws) {
  auto& rl = *sh.rl;
  Duration idle = sh.idle();
  rl.reset_ack();
  for (;;) {
    Next next = co_await rl.next_out(sh.max_frame, sh.heartbeat(), sh.coalesce);
    if (next.kind == Next::closed) {
      try {
        co_await timed(ws.write_close(1000), std::chrono::seconds(1));
      } catch (const std::exception&) {
      }
      co_return;
    }
    std::vector<Frame> msgs;
    if (auto ack = rl.take_ack()) msgs.push_back(Frame::ack(*ack));
    if (next.kind == Next::data) {
      if (rl.resumable())
        msgs.push_back(Frame::seq_data(next.offset, next.bytes));
      else
        msgs.push_back(Frame{kFrameData, std::move(next.bytes), 0});
    } else if (next.kind != Next::interrupted) {
      msgs.push_back(Frame::of(kFrameHeartbeat));
    }
    for (const auto& f : msgs) {
      auto ok = co_await timed(ws.write_binary(encode_ws_message(f)), idle);
      if (!ok) throw other("websocket write timed out");
    }
  }
}

/// One transport's legs, until the first fails. Returns once the
/// application has closed its side.
asio::awaitable<void> run_legs(ConnShared& sh, std::unique_ptr<WebSocket> ws) {
  if (ws) {
    co_await race(ws_read(sh, *ws), ws_write(sh, *ws));
    co_return;
  }
  auto down = sh.response.stream_download() ? stream_download(sh) : batch_download(sh);
  auto up = sh.upload_stream ? stream_upload(sh) : batch_upload(sh);
  co_await race(std::move(down), std::move(up));
}

asio::awaitable<std::uint64_t> do_resume(ConnShared& sh) {
  ResumeRequest rq;
  rq.recv_offset = sh.rl->recv_offset();
  Headers h = sh.headers();
  h.add("Content-Type", "application/json");
  std::string body = rq.to_json();
  auto r = co_await sh.http->request("POST", sh.resume_url, std::move(h), view(body), sh.send_timeout);
  std::string text = r.text();
  if (r.head.status != 200)
    throw LegError(LegError::status, "status " + std::to_string(r.head.status) + ": " + std::string(trim(text)),
                   r.head.status);
  auto v = json::parse(text);
  if (!v) throw other("resume response: invalid JSON");
  auto resumed = v->find("resumed");
  if (!resumed || resumed->as_bool() != true)
    throw LegError(LegError::status, "status 409: server did not resume the session", 409);
  auto off = v->find("recv_offset");
  if (!off || !off->as_uint64()) throw other("resume response without recv_offset");
  co_return *off->as_uint64();
}

/// The resume handshake, retried with jittered backoff within the grace; a
/// refusal below 500 is final (§14.5).
asio::awaitable<std::unique_ptr<WebSocket>> resume(ConnShared& sh) {
  auto deadline = Clock::now() + ms(sh.response.limits.resume_grace_ms);
  Duration backoff = kResumeInitialBackoff;
  for (;;) {
    std::optional<LegError> err;
    std::optional<std::uint64_t> server_recv;
    try {
      server_recv = co_await do_resume(sh);
    } catch (const LegError& e) {
      if ((e.kind == LegError::status && e.code < 500) || e.kind == LegError::gone) throw;
      err = e;
    } catch (const std::exception& e) {
      err = other(e.what());
    }
    if (server_recv) {
      if (!sh.rl->resume_out(*server_recv))
        throw other("server's recv_offset " + std::to_string(*server_recv) + " is outside what this side can replay");
      if (!sh.websocket()) co_return nullptr;
      try {
        co_return co_await dial_ws(sh);
      } catch (const LegError& e) {
        err = e;
      } catch (const std::exception& e) {
        err = other(e.what());
      }
    }
    if (Clock::now() >= deadline) throw other(std::string("resume grace exhausted: ") + err->what());
    log_at(LogLevel::debug, std::string("pollmux: resume attempt failed, retrying: ") + err->what());
    co_await sleep_for(jitter(backoff));
    backoff = std::min(backoff * 2, kResumeMaxBackoff);
  }
}

/// Runs one set of legs after another: a resumable session is resumed after
/// a transport failure (§14.5); anything else ends the session.
asio::awaitable<Ended> supervise(ConnShared& sh, std::unique_ptr<WebSocket> ws) {
  auto& rl = *sh.rl;
  const std::string& id = sh.response.session_id;
  int fast = 0;
  int body_timeouts = 0;
  for (;;) {
    auto started = Clock::now();
    auto before = rl.progress();
    std::optional<LegError> err;
    try {
      co_await run_legs(sh, std::move(ws));
      co_return Ended::closed;
    } catch (const LegError& e) {
      err = e;
    } catch (const std::exception& e) {
      err = other(e.what());
    }
    if (sh.closing) co_return Ended::closed;
    if (!rl.resumable()) {
      log_at(LogLevel::debug, "pollmux: transport of " + id + " ended: " + err->what());
      co_return Ended::failed;
    }
    if (err->session_gone()) {
      log_at(LogLevel::debug, "pollmux: session " + id + " ended: " + err->what());
      co_return Ended::failed;
    }
    if (err->kind == LegError::rel || rl.is_broken()) {
      log_at(LogLevel::warn,
             std::string("pollmux: resumable session is no longer consistent, giving up on it: ") + err->what());
      co_return Ended::failed;
    }
    bool received = rl.progress().second != before.second;
    if (err->kind == LegError::body_timeout && !received) {
      if (++body_timeouts >= kMaxConsecutiveBodyTimeouts) {
        log_at(LogLevel::warn,
               "pollmux: batch poll responses keep timing out before they finish arriving, abandoning session; "
               "poll_buffer_bytes=" +
                   std::to_string(sh.max_frame) + " is likely too large for this link");
        co_return Ended::failed;
      }
    } else {
      body_timeouts = 0;
    }
    log_at(LogLevel::warn, std::string("pollmux: transport failed, resuming the session: ") + err->what());
    sh.http->clear_idle();
    try {
      ws = co_await resume(sh);
    } catch (const LegError& e) {
      if (e.session_gone())
        log_at(LogLevel::debug, "pollmux: session " + id + " ended: " + e.what());
      else
        log_at(LogLevel::warn, std::string("pollmux: could not resume the session: ") + e.what());
      co_return Ended::failed;
    } catch (const std::exception& e) {
      log_at(LogLevel::warn, std::string("pollmux: could not resume the session: ") + e.what());
      co_return Ended::failed;
    }
    if (Clock::now() - started >= kLegsMinStable || rl.progress() != before) {
      fast = 0;
    } else if (++fast >= kMaxConsecutiveFastResumes) {
      log_at(LogLevel::warn,
             "pollmux: replacement legs failed too quickly after consecutive resumes, abandoning session");
      co_return Ended::failed;
    }
    log_at(LogLevel::info, "pollmux: session resumed (recv_offset " + std::to_string(rl.recv_offset()) + ", unacked " +
                               std::to_string(rl.unacked()) + " bytes)");
  }
}

asio::awaitable<void> run(std::shared_ptr<ConnShared> sh, std::unique_ptr<WebSocket> ws) {
  Ended how = Ended::failed;
  try {
    how = co_await supervise(*sh, std::move(ws));
  } catch (const std::exception&) {
  }
  sh->rl->inp->close();
  if (sh->closing) how = Ended::closed;
  sh->end(how);
}

void start(const std::shared_ptr<ConnShared>& sh, std::unique_ptr<WebSocket> ws) {
  sh->running = true;
  asio::co_spawn(sh->ex, run(sh, std::move(ws)),
                 asio::bind_cancellation_slot(sh->cancel.slot(), [sh](std::exception_ptr) {
                   sh->running = false;
                   sh->done_sig.notify();
                 }));
}

/// Flushes what the application wrote (for a bounded time), stops the
/// transport and DELETEs the session.
asio::awaitable<void> shut_down(std::shared_ptr<ConnShared> sh) {
  sh->rl->out->close();
  auto deadline = Clock::now() + kFlushOnClose;
  while (sh->running && co_await sh->done_sig.wait(deadline)) {
  }
  if (sh->running) {
    sh->cancel.emit(asio::cancellation_type::terminal);
    while (sh->running) co_await sh->done_sig.wait();
  }
  sh->end(Ended::closed);
  co_await delete_session(*sh->http, sh->delete_url, sh->base_headers);
}

}  // namespace

}  // namespace detail

// --- ConnStatus ---

std::optional<Ended> ConnStatus::ended() const { return s_->ended; }

asio::awaitable<Ended> ConnStatus::wait() const {
  auto s = s_;
  while (!s->ended) co_await s->sig.wait();
  co_return *s->ended;
}

// --- Connector ---

Connector& Connector::path_prefix(std::string prefix) {
  path_prefix_ = std::move(prefix);
  return *this;
}
Connector& Connector::auth_token(std::string token) {
  auth_token_ = std::move(token);
  return *this;
}
Connector& Connector::meta(std::string key, std::string value) {
  meta_[std::move(key)] = std::move(value);
  return *this;
}
Connector& Connector::prefer_stream(bool prefer) {
  prefer_stream_ = prefer;
  return *this;
}
Connector& Connector::upload_stream_preference(UploadPreference p) {
  upload_preference_ = p;
  return *this;
}
Connector& Connector::upload_probe_timeout(Duration d) {
  upload_probe_timeout_ = d > Duration::zero() ? d : kDefaultUploadProbeTimeout;
  return *this;
}
Connector& Connector::prefer_websocket(bool prefer) {
  prefer_websocket_ = prefer;
  return *this;
}
Connector& Connector::prefer_resume(bool prefer) {
  prefer_resume_ = prefer;
  return *this;
}
Connector& Connector::max_replay_bytes(std::size_t n) {
  max_replay_bytes_ = n > 0 ? n : kDefaultMaxReplayBytes;
  return *this;
}
Connector& Connector::poll_interval(Duration d) {
  poll_interval_ = std::max(d, Duration::zero());
  return *this;
}
Connector& Connector::poll_grace(Duration d) {
  poll_grace_ = d > Duration::zero() ? d : kDefaultPollGrace;
  return *this;
}
Connector& Connector::send_timeout(Duration d) {
  send_timeout_ = d > Duration::zero() ? d : kDefaultSendTimeout;
  return *this;
}
Connector& Connector::dial_timeout(Duration d) {
  dial_timeout_ = d > Duration::zero() ? d : kDefaultDialTimeout;
  return *this;
}
Connector& Connector::coalesce_window(Duration d) {
  coalesce_window_ = std::max(d, Duration::zero());
  return *this;
}
Connector& Connector::max_send_chunk(std::uint64_t n) {
  max_send_chunk_ = n;
  return *this;
}
Connector& Connector::danger_accept_invalid_certs(bool accept) {
  accept_invalid_certs_ = accept;
  return *this;
}
Connector& Connector::local_health(std::function<bool()> f) {
  local_health_ = std::move(f);
  return *this;
}

std::string Connector::url(std::string_view path) const {
  std::string_view base = base_url_;
  while (!base.empty() && base.back() == '/') base.remove_suffix(1);
  std::string_view prefix = path_prefix_;
  while (!prefix.empty() && prefix.front() == '/') prefix.remove_prefix(1);
  while (!prefix.empty() && prefix.back() == '/') prefix.remove_suffix(1);
  std::string u(base);
  if (!prefix.empty()) {
    u += '/';
    u += prefix;
  }
  u += path;
  return u;
}

asio::awaitable<Conn> Connector::connect() const {
  using namespace detail;
  Connector cfg = *this;
  auto ex = co_await asio::this_coro::executor;
  HttpClient::Options o;
  o.dial_timeout = cfg.dial_timeout_;
  o.tls.accept_invalid_certs = cfg.accept_invalid_certs_;
  auto http = std::make_shared<HttpClient>(ex, o);
  Headers base;
  if (cfg.auth_token_) base.add("Authorization", "Bearer " + *cfg.auth_token_);
  Url connect_url = Url::parse(cfg.url("/connect"));
  bool prefer_resume = cfg.prefer_resume_;
  bool force_batch_upload = false;
  for (;;) {
    ConnectRequest rq;
    rq.meta = cfg.meta_;
    rq.prefer_stream_mode = cfg.prefer_stream_;
    rq.prefer_stream_upload = !force_batch_upload && cfg.upload_preference_ != UploadPreference::batch;
    rq.prefer_websocket = cfg.prefer_websocket_;
    rq.prefer_resume = prefer_resume;
    rq.batch_resume = prefer_resume;
    rq.poll_interval_ms =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(cfg.poll_interval_).count());
    ConnectResponse cr = co_await do_connect(*http, connect_url, base, rq.to_json(), cfg.send_timeout_);
    Url delete_url = Url::parse(cfg.url("/" + cr.session_id));
    std::exception_ptr invalid;
    try {
      check_limits(cr, cfg.poll_interval_);
    } catch (...) {
      invalid = std::current_exception();
    }
    if (invalid) {
      co_await delete_session(*http, delete_url, base);
      std::rethrow_exception(invalid);
    }
    bool upload_stream = cr.stream_upload();
    if (upload_stream && cfg.upload_preference_ == UploadPreference::automatic) {
      Url poll_url = Url::parse(cfg.url("/" + cr.session_id + "/poll"));
      if (!co_await probe_upload_stream(*http, poll_url, base, cfg.upload_probe_timeout_)) {
        if (cr.resumable) {
          log_at(LogLevel::warn, "pollmux: upload-stream probe did not pass; reconnecting with batch uploads");
          co_await delete_session(*http, delete_url, base);
          prefer_resume = cr.batch_resume;
          force_batch_upload = true;
          continue;
        }
        log_at(LogLevel::warn, "pollmux: upload-stream probe did not pass within " +
                                   fmt_duration(cfg.upload_probe_timeout_) +
                                   ", falling back to batch uploads — a proxy on this path likely buffers a "
                                   "long-lived request body");
        upload_stream = false;
      }
    }
    auto sh = std::make_shared<ConnShared>(cfg, ex, http, std::move(cr), upload_stream, base);
    std::unique_ptr<WebSocket> ws;
    if (sh->websocket()) {
      std::string err;
      try {
        ws = co_await dial_ws(*sh);
      } catch (const std::exception& e) {
        err = e.what();
      }
      if (!ws) {
        co_await delete_session(*http, sh->delete_url, base);
        throw Error(ErrorKind::transport_failed, "websocket dial failed: " + err);
      }
    }
    start(sh, std::move(ws));
    co_return Conn(sh);
  }
}

// --- Conn ---

Conn::Conn(Conn&&) noexcept = default;

Conn& Conn::operator=(Conn&& o) noexcept {
  if (this != &o) {
    Conn old(std::move(*this));
    s_ = std::move(o.s_);
  }
  return *this;
}

Conn::~Conn() {
  if (!s_ || s_->closing) return;
  s_->closing = true;
  asio::co_spawn(s_->ex, detail::shut_down(s_), asio::detached);
}

const std::string& Conn::session_id() const { return s_->response.session_id; }
const Limits& Conn::limits() const { return s_->response.limits; }
const Meta& Conn::meta() const { return s_->response.meta; }
const ConnectResponse& Conn::response() const { return s_->response; }
bool Conn::upload_streamed() const { return s_->upload_stream; }
bool Conn::resumable() const { return s_->response.resumable; }

std::string Conn::transport() const {
  if (s_->websocket()) return std::string(kTransportWebSocket);
  auto mode = [](bool s) { return s ? "stream" : "batch"; };
  return std::string(mode(s_->response.stream_download())) + "/" + mode(s_->upload_stream);
}

ConnStatus Conn::status() const { return ConnStatus(s_->status); }
bool Conn::is_closed() const { return s_->status->ended.has_value(); }
asio::any_io_executor Conn::get_executor() const { return s_->ex; }

asio::awaitable<std::size_t> Conn::read(std::span<std::uint8_t> buf) {
  if (!s_) co_return 0;
  auto s = s_;
  co_return co_await s->rl->inp->read_into(buf);
}

asio::awaitable<void> Conn::write(ByteView data) {
  auto s = s_;
  auto closed = [&] { return !s || s->closing || s->status->ended.has_value(); };
  if (closed()) throw Error(ErrorKind::closed, "pollmux: connection closed");
  while (!data.empty()) {
    co_await s->rl->out->wait_below(detail::kPipeBytes);
    if (closed()) throw Error(ErrorKind::closed, "pollmux: connection closed");
    auto n = std::min(data.size(), detail::kPipeBytes);
    s->rl->out->write(data.first(n));
    data = data.subspan(n);
  }
}

asio::awaitable<void> Conn::close() {
  if (!s_ || s_->closing) co_return;
  s_->closing = true;
  co_await detail::shut_down(s_);
}

}  // namespace pollmux
