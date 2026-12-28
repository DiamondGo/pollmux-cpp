#include "http_client.hpp"

#include <algorithm>
#include <cstring>

#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>

#include "pollmux/error.hpp"
#include "race.hpp"

namespace pollmux::detail {

using Clock = std::chrono::steady_clock;

void HttpConn::consume(std::size_t n) {
  pos_ += n;
  if (pos_ >= end_) pos_ = end_ = 0;
}

asio::awaitable<bool> HttpConn::fill() {
  if (pos_ > 0) {
    std::memmove(buf_.data(), buf_.data() + pos_, end_ - pos_);
    end_ -= pos_;
    pos_ = 0;
  }
  if (buf_.size() - end_ < 4096) buf_.resize(std::max<std::size_t>(16384, buf_.size() * 2));
  std::size_t n = co_await sock->read_some(std::span(buf_.data() + end_, buf_.size() - end_));
  end_ += n;
  co_return n > 0;
}

asio::awaitable<std::size_t> HttpConn::read_some(std::span<std::uint8_t> dst) {
  if (dst.empty()) co_return 0;
  if (end_ == pos_) {
    if (dst.size() >= 4096) co_return co_await sock->read_some(dst);
    if (!co_await fill()) co_return 0;
  }
  std::size_t n = std::min(dst.size(), end_ - pos_);
  std::memcpy(dst.data(), buf_.data() + pos_, n);
  consume(n);
  co_return n;
}

asio::awaitable<std::string> HttpConn::read_head(std::size_t limit) {
  for (;;) {
    // Tolerate empty lines before a message (RFC 9112 §2.2).
    while (end_ > pos_ && (buf_[pos_] == '\r' || buf_[pos_] == '\n')) consume(1);
    std::string_view v(reinterpret_cast<const char*>(buf_.data() + pos_), end_ - pos_);
    std::size_t at = std::string_view::npos;
    for (std::size_t i = v.find('\n'); i != std::string_view::npos; i = v.find('\n', i + 1)) {
      if (i + 1 < v.size() && v[i + 1] == '\n') {
        at = i + 2;
        break;
      }
      if (i + 2 < v.size() && v[i + 1] == '\r' && v[i + 2] == '\n') {
        at = i + 3;
        break;
      }
    }
    if (at != std::string_view::npos) {
      std::string head(v.substr(0, at));
      consume(at);
      co_return head;
    }
    if (v.size() > limit) throw Error(ErrorKind::io, "message head larger than " + std::to_string(limit) + " bytes");
    bool empty = v.empty();
    if (!co_await fill()) {
      if (empty) co_return std::string();
      throw Error(ErrorKind::io, "connection closed inside a message head");
    }
  }
}

Exchange::Exchange(std::shared_ptr<HttpClient> client, std::unique_ptr<HttpConn> conn, std::string method,
                   bool chunked, std::uint64_t length, bool reused)
    : client_(std::move(client)),
      conn_(std::move(conn)),
      method_(std::move(method)),
      chunked_(chunked),
      length_(length),
      reused_(reused) {
  if (!chunked_ && length_ == 0) request_done_ = true;
}

Exchange::~Exchange() { abort(); }

void Exchange::abort() {
  if (conn_) conn_->sock->close();
}

asio::awaitable<void> Exchange::send_head(const std::string& head, ByteView data) {
  Bytes out(head.begin(), head.end());
  if (chunked_) {
    append_chunk(out, data);
  } else {
    out.insert(out.end(), data.begin(), data.end());
    written_ += data.size();
    if (written_ > length_) throw Error(ErrorKind::invalid_argument, "request body longer than its Content-Length");
    if (written_ == length_) request_done_ = true;
  }
  co_await conn_->sock->write_all(out);
}

asio::awaitable<void> Exchange::write(ByteView data) {
  if (!conn_) throw Error(ErrorKind::closed, "request abandoned");
  if (data.empty()) co_return;
  if (chunked_) {
    Bytes out;
    out.reserve(data.size() + 16);
    append_chunk(out, data);
    co_await conn_->sock->write_all(out);
    co_return;
  }
  if (written_ + data.size() > length_) throw Error(ErrorKind::invalid_argument, "request body longer than its Content-Length");
  written_ += data.size();
  co_await conn_->sock->write_all(data);
  if (written_ == length_) {
    request_done_ = true;
    maybe_release();
  }
}

asio::awaitable<void> Exchange::finish() {
  if (!conn_ || request_done_) co_return;
  if (!chunked_) throw Error(ErrorKind::invalid_argument, "request body shorter than its Content-Length");
  co_await conn_->sock->write_all(ByteView(reinterpret_cast<const std::uint8_t*>(kLastChunk.data()), kLastChunk.size()));
  request_done_ = true;
  maybe_release();
}

asio::awaitable<ResponseHead> Exchange::response() {
  if (!conn_) throw Error(ErrorKind::closed, "request abandoned");
  for (;;) {
    std::string text = co_await conn_->read_head(64 << 10);
    if (text.empty()) throw Error(ErrorKind::io, "connection closed before a response");
    auto h = parse_response_head(text);
    if (!h) throw Error(ErrorKind::protocol, "malformed HTTP response head");
    if (h->status >= 100 && h->status < 200 && h->status != 101) continue;
    auto framing = response_framing(*h, method_);
    if (!framing) throw Error(ErrorKind::protocol, "invalid response body framing");
    framing_ = *framing;
    remaining_ = framing_.size;
    reusable_ = h->status != 101 && framing_.kind != BodyFraming::until_close && keep_alive(h->minor_version, h->headers);
    head_read_ = true;
    if (framing_.kind == BodyFraming::none || (framing_.kind == BodyFraming::length && remaining_ == 0)) {
      body_done_ = true;
      maybe_release();
    }
    co_return std::move(*h);
  }
}

asio::awaitable<std::size_t> Exchange::read(std::span<std::uint8_t> dst) {
  if (body_done_ || dst.empty()) co_return 0;
  if (!conn_) throw Error(ErrorKind::closed, "request abandoned");
  switch (framing_.kind) {
    case BodyFraming::none:
      co_return 0;
    case BodyFraming::length: {
      auto want = static_cast<std::size_t>(std::min<std::uint64_t>(remaining_, dst.size()));
      std::size_t n = co_await conn_->read_some(dst.first(want));
      if (n == 0) throw Error(ErrorKind::io, "response body truncated");
      remaining_ -= n;
      if (remaining_ == 0) {
        body_done_ = true;
        maybe_release();
      }
      co_return n;
    }
    case BodyFraming::chunked:
      for (;;) {
        if (decoded_pos_ < decoded_.size()) {
          std::size_t n = std::min(dst.size(), decoded_.size() - decoded_pos_);
          std::memcpy(dst.data(), decoded_.data() + decoded_pos_, n);
          decoded_pos_ += n;
          co_return n;
        }
        if (chunks_.done()) {
          body_done_ = true;
          maybe_release();
          co_return 0;
        }
        ByteView in = conn_->buffered();
        if (in.empty()) {
          if (!co_await conn_->fill()) throw Error(ErrorKind::io, "chunked response body truncated");
          continue;
        }
        decoded_.clear();
        decoded_pos_ = 0;
        std::size_t before = in.size();
        if (!chunks_.feed(in, decoded_)) throw Error(ErrorKind::protocol, "malformed chunked response body");
        conn_->consume(before - in.size());
      }
    case BodyFraming::until_close: {
      std::size_t n = co_await conn_->read_some(dst);
      if (n == 0) body_done_ = true;
      co_return n;
    }
  }
  co_return 0;
}

asio::awaitable<Bytes> Exchange::read_all(std::size_t limit) {
  Bytes out;
  std::uint8_t chunk[16384];
  for (;;) {
    std::size_t n = co_await read(chunk);
    if (n == 0) co_return out;
    if (n > limit - std::min(limit, out.size()) || out.size() + n > limit)
      throw Error(ErrorKind::io, "response body larger than " + std::to_string(limit) + " bytes");
    out.insert(out.end(), chunk, chunk + n);
  }
}

void Exchange::maybe_release() {
  if (conn_ && request_done_ && body_done_ && reusable_ && conn_->buffered().empty()) client_->put_idle(std::move(conn_));
}

void HttpClient::put_idle(std::unique_ptr<HttpConn> c) {
  c->idle_since = Clock::now();
  auto& q = idle_[c->key];
  if (q.size() >= opts_.max_idle_per_host) q.pop_front();
  q.push_back(std::move(c));
}

std::unique_ptr<HttpConn> HttpClient::take_idle(const std::string& key) {
  auto it = idle_.find(key);
  if (it == idle_.end()) return nullptr;
  auto& q = it->second;
  while (!q.empty()) {
    auto c = std::move(q.back());
    q.pop_back();
    if (Clock::now() - c->idle_since < opts_.idle_timeout && !c->sock->idle_dead()) return c;
  }
  return nullptr;
}

asio::awaitable<std::unique_ptr<Exchange>> HttpClient::open(std::string method, const Url& url, Headers headers,
                                                            std::optional<std::uint64_t> content_length,
                                                            ByteView initial) {
  std::string key = url.scheme + "://" + url.authority();
  Headers h;
  h.add("Host", url.authority());
  if (!headers.has("User-Agent") && !opts_.user_agent.empty()) h.add("User-Agent", opts_.user_agent);
  for (auto& [k, v] : headers.fields()) h.add(k, v);
  bool chunked = !content_length.has_value();
  if (chunked) {
    h.set("Transfer-Encoding", "chunked");
  } else if (*content_length > 0 || (method != "GET" && method != "HEAD")) {
    h.set("Content-Length", std::to_string(*content_length));
  }
  std::string head = serialize_head(method + " " + url.target + " HTTP/1.1", h);
  for (int attempt = 0;; ++attempt) {
    auto conn = attempt == 0 ? take_idle(key) : nullptr;
    bool reused = conn != nullptr;
    if (!conn) {
      conn = std::make_unique<HttpConn>(co_await dial(ex_, url.host, url.port, url.tls(), opts_.tls, opts_.dial_timeout));
      conn->key = key;
    }
    auto ex = std::make_unique<Exchange>(shared_from_this(), std::move(conn), method, chunked, content_length.value_or(0),
                                         reused);
    try {
      co_await ex->send_head(head, initial);
    } catch (const Error&) {
      if (reused) continue;
      throw;
    }
    co_return ex;
  }
}

asio::awaitable<SimpleResponse> HttpClient::request_once(std::string method, const Url& url, Headers headers,
                                                         ByteView body, std::size_t limit, bool& reused,
                                                         bool& got_response) {
  auto ex = co_await open(std::move(method), url, std::move(headers), body.size(), body);
  reused = ex->reused();
  SimpleResponse r;
  r.head = co_await ex->response();
  got_response = true;
  r.body = co_await ex->read_all(limit);
  co_return r;
}

asio::awaitable<SimpleResponse> HttpClient::request(std::string method, const Url& url, Headers headers, ByteView body,
                                                    Clock::duration timeout, std::size_t limit) {
  auto deadline = Clock::now() + timeout;
  for (int attempt = 0;; ++attempt) {
    bool reused = false, got_response = false;
    asio::steady_timer t(ex_, deadline);
    try {
      auto r = co_await race(request_once(method, url, headers, body, limit, reused, got_response),
                             t.async_wait(asio::use_awaitable));
      if (r.index() == 1) throw Error(ErrorKind::timeout, method + " " + url.target + ": timed out");
      co_return std::move(std::get<0>(r));
    } catch (const Error& e) {
      if (attempt == 0 && reused && !got_response && body.empty() && e.kind() == ErrorKind::io) continue;
      throw;
    }
  }
}

}  // namespace pollmux::detail
