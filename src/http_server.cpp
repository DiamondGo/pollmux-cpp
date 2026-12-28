#include "http_server.hpp"

#include <cstring>

#include <asio/co_spawn.hpp>
#include <asio/use_awaitable.hpp>

#include "pollmux/error.hpp"
#include "race.hpp"

namespace pollmux::detail {

namespace {

constexpr std::size_t kMaxHeadBytes = 1 << 20;
constexpr Duration kKeepAliveIdle = std::chrono::minutes(5);
// net/http drains this much of an unread request body before answering.
constexpr std::size_t kUnreadBodyDrain = 256 << 10;
constexpr Duration kDrainTimeout = std::chrono::seconds(1);
constexpr Duration kLingerTimeout = std::chrono::milliseconds(500);

ByteView view(std::string_view s) { return ByteView(reinterpret_cast<const std::uint8_t*>(s.data()), s.size()); }

/// Resolves when the client closes the connection once the request body
/// has been read; data it sends meanwhile (a pipelined request) is kept.
asio::awaitable<void> client_gone(HttpConn& c, ServerRequest& req) {
  co_await req.wait_body_done();
  if (!c.buffered().empty()) co_await forever();
  bool more = false;
  try {
    more = co_await c.fill();
  } catch (const Error&) {
  }
  if (more) co_await forever();
}

asio::awaitable<void> discard_until_eof(Socket& s) {
  std::uint8_t buf[4096];
  for (std::size_t total = 0; total < kUnreadBodyDrain;) {
    std::size_t n = co_await s.read_some(buf);
    if (n == 0) co_return;
    total += n;
  }
}

/// Ends the response stream, then reads for a moment so that a client
/// still sending gets the response instead of a reset.
asio::awaitable<void> lingering_close(Socket& s) {
  s.shutdown_send();
  try {
    co_await timed(discard_until_eof(s), kLingerTimeout);
  } catch (const std::exception&) {
  }
  s.close();
}

}  // namespace

ServerRequest::ServerRequest(HttpConn& conn, RequestHead head, BodyFraming framing)
    : conn_(conn), head_(std::move(head)), framing_(framing), done_sig_(conn.sock->get_executor()) {
  path_ = head_.target.substr(0, head_.target.find('?'));
  remaining_ = framing_.size;
  done_ = framing_.kind == BodyFraming::none || (framing_.kind == BodyFraming::length && remaining_ == 0);
  auto expect = head_.headers.get("Expect");
  expect_continue_ = !done_ && head_.minor_version >= 1 && expect && iequal(trim(*expect), "100-continue");
}

bool ServerRequest::body_known_empty() const {
  return framing_.kind == BodyFraming::none || (framing_.kind == BodyFraming::length && framing_.size == 0);
}

asio::awaitable<void> ServerRequest::send_continue() {
  if (!expect_continue_) co_return;
  expect_continue_ = false;
  co_await conn_.sock->write_all(view("HTTP/1.1 100 Continue\r\n\r\n"));
}

asio::awaitable<std::size_t> ServerRequest::read(std::span<std::uint8_t> dst) {
  if (done_ || dst.empty()) co_return 0;
  co_await send_continue();
  auto finish = [this] {
    done_ = true;
    done_sig_.notify();
  };
  if (framing_.kind == BodyFraming::length) {
    auto want = static_cast<std::size_t>(std::min<std::uint64_t>(dst.size(), remaining_));
    std::size_t n = co_await conn_.read_some(dst.first(want));
    if (n == 0) throw Error(ErrorKind::io, "request body truncated");
    remaining_ -= n;
    if (remaining_ == 0) finish();
    co_return n;
  }
  for (;;) {
    if (decoded_pos_ < decoded_.size()) {
      std::size_t n = std::min(dst.size(), decoded_.size() - decoded_pos_);
      std::memcpy(dst.data(), decoded_.data() + decoded_pos_, n);
      decoded_pos_ += n;
      if (decoded_pos_ == decoded_.size()) {
        decoded_.clear();
        decoded_pos_ = 0;
        if (chunks_.done()) finish();
      }
      co_return n;
    }
    if (chunks_.done()) {
      finish();
      co_return 0;
    }
    if (conn_.buffered().empty() && !co_await conn_.fill()) throw Error(ErrorKind::io, "request body truncated");
    ByteView in = conn_.buffered();
    std::size_t before = in.size();
    if (!chunks_.feed(in, decoded_)) throw Error(ErrorKind::io, "malformed chunked request body");
    conn_.consume(before - in.size());
  }
}

asio::awaitable<ServerRequest::ReadAll> ServerRequest::read_all(std::size_t limit, Bytes& out) {
  Bytes buf(64 << 10);
  try {
    for (;;) {
      std::size_t n = co_await read(buf);
      if (n == 0) co_return ReadAll::ok;
      if (out.size() + n > limit) co_return ReadAll::too_large;
      out.insert(out.end(), buf.begin(), buf.begin() + static_cast<std::ptrdiff_t>(n));
    }
  } catch (const Error&) {
  }
  co_return ReadAll::error;
}

asio::awaitable<bool> ServerRequest::drain(std::size_t limit) {
  Bytes buf(16 << 10);
  try {
    for (std::size_t total = 0; !done_;) {
      std::size_t n = co_await read(buf);
      total += n;
      if (n == 0 || total > limit) break;
    }
  } catch (const Error&) {
  }
  co_return done_;
}

asio::awaitable<void> ServerRequest::wait_body_done() {
  while (!done_) co_await done_sig_.wait();
}

asio::awaitable<void> ChunkSink::write(ByteView data) {
  if (data.empty()) co_return;
  if (!chunked_) {
    co_await sock_.write_all(data);
    co_return;
  }
  Bytes out;
  append_chunk(out, data);
  co_await sock_.write_all(out);
}

ServerResponse ServerResponse::empty(int status) {
  ServerResponse r;
  r.status = status;
  return r;
}

ServerResponse ServerResponse::json(int status, std::string body) {
  ServerResponse r;
  r.status = status;
  r.headers.add("Content-Type", "application/json");
  body += '\n';
  r.body.assign(body.begin(), body.end());
  return r;
}

ServerResponse ServerResponse::error(int status, std::string_view message) {
  return json(status, error_body(message));
}

asio::awaitable<void> HttpServer::serve(std::shared_ptr<asio::ip::tcp::acceptor> acc) {
  auto self = shared_from_this();
  acceptors_.push_back(acc);
  for (;;) {
    asio::ip::tcp::socket s(ex_);
    std::error_code ec;
    co_await acc->async_accept(s, asio::redirect_error(asio::use_awaitable, ec));
    if (stopped_ || !acc->is_open()) co_return;
    if (ec) {
      if (ec == asio::error::operation_aborted) co_return;
      // Out of descriptors and the like: back off instead of spinning.
      co_await sleep_for(std::chrono::milliseconds(10));
      continue;
    }
    asio::co_spawn(ex_, serve_conn(std::move(s)), [self](std::exception_ptr) {});
  }
}

void HttpServer::stop() {
  stopped_ = true;
  for (auto& w : acceptors_)
    if (auto a = w.lock()) {
      std::error_code ec;
      a->close(ec);
    }
  acceptors_.clear();
  for (auto* s : conns_) s->close();
}

asio::awaitable<void> HttpServer::serve_conn(asio::ip::tcp::socket s) {
  std::error_code ec;
  s.set_option(asio::ip::tcp::no_delay(true), ec);
  auto owner = std::make_unique<HttpConn>(make_tcp_socket(std::move(s)));
  Socket* raw = owner->sock.get();
  conns_.insert(raw);
  try {
    for (;;) {
      bool upgraded = false;
      bool keep = co_await serve_one(owner, upgraded);
      if (!keep || upgraded || stopped_) break;
    }
  } catch (const std::exception&) {
  }
  conns_.erase(raw);
  if (owner) owner->sock->close();
}

asio::awaitable<bool> HttpServer::serve_one(std::unique_ptr<HttpConn>& owner, bool& upgraded) {
  HttpConn& c = *owner;
  std::optional<std::string> text;
  try {
    text = co_await timed(c.read_head(kMaxHeadBytes), kKeepAliveIdle);
  } catch (const Error&) {
  }
  if (!text || text->empty()) co_return false;
  auto head = parse_request_head(*text);
  std::optional<BodyFraming> framing;
  if (head) framing = request_framing(*head);
  if (!head || !framing) {
    auto r = ServerResponse::error(400, "malformed request");
    r.headers.add("Connection", "close");
    r.headers.add("Content-Length", std::to_string(r.body.size()));
    std::string h = serialize_head("HTTP/1.1 400 Bad Request", r.headers);
    Bytes out(h.begin(), h.end());
    out.insert(out.end(), r.body.begin(), r.body.end());
    co_await c.sock->write_all(out);
    co_await lingering_close(*c.sock);
    co_return false;
  }
  ServerRequest req(c, std::move(*head), *framing);
  auto handled = co_await race(handler_(req), client_gone(c, req));
  if (handled.index() == 1) co_return false;
  ServerResponse resp = std::get<0>(std::move(handled));

  bool close = stopped_ || !keep_alive(req.head().minor_version, req.headers());
  if (!req.body_done()) {
    if (req.continue_pending()) {
      close = true;
    } else {
      auto drained = co_await timed(req.drain(kUnreadBodyDrain), kDrainTimeout);
      if (!drained || !*drained) close = true;
    }
  }
  bool upgrade = resp.status == 101 && resp.upgrade;
  bool streaming = !upgrade && resp.stream;
  bool chunked = streaming && req.head().minor_version >= 1;
  Headers& h = resp.headers;
  if (streaming) {
    if (chunked)
      h.set("Transfer-Encoding", "chunked");
    else
      close = true;
  } else if (!upgrade && resp.status >= 200 && resp.status != 204 && resp.status != 304) {
    h.set("Content-Length", std::to_string(resp.body.size()));
  }
  if (close && !upgrade) h.set("Connection", "close");
  std::string start = "HTTP/1.1 " + std::to_string(resp.status) + " " + std::string(reason_phrase(resp.status));
  std::string headtext = serialize_head(start, h);

  if (upgrade) {
    co_await c.sock->write_all(view(headtext));
    upgraded = true;
    co_await resp.upgrade(std::move(owner));
    co_return false;
  }
  if (streaming) {
    co_await c.sock->write_all(view(headtext));
    ChunkSink sink(*c.sock, chunked);
    auto streamed = co_await race(resp.stream(sink), client_gone(c, req));
    if (streamed.index() == 1) co_return false;
    if (chunked) co_await c.sock->write_all(view(kLastChunk));
  } else {
    Bytes out(headtext.begin(), headtext.end());
    out.insert(out.end(), resp.body.begin(), resp.body.end());
    co_await c.sock->write_all(out);
  }
  if (close) {
    co_await lingering_close(*c.sock);
    co_return false;
  }
  co_return true;
}

}  // namespace pollmux::detail
