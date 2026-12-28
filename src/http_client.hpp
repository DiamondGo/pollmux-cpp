#pragma once

// An HTTP/1.1 client with keep-alive pooling, chunked request bodies and
// responses read while the request body is still being written.

#include <chrono>
#include <deque>
#include <map>
#include <memory>
#include <optional>
#include <string>

#include "http.hpp"
#include "socket.hpp"

namespace pollmux::detail {

/// A connection with a read buffer.
class HttpConn {
 public:
  explicit HttpConn(std::unique_ptr<Socket> s) : sock(std::move(s)) {}

  std::unique_ptr<Socket> sock;
  std::string key;
  std::chrono::steady_clock::time_point idle_since;

  ByteView buffered() const { return ByteView(buf_.data() + pos_, end_ - pos_); }
  void consume(std::size_t n);
  /// Reads more into the buffer; false at the end of the stream.
  asio::awaitable<bool> fill();
  /// Buffered bytes first, then the socket; 0 at the end of the stream.
  asio::awaitable<std::size_t> read_some(std::span<std::uint8_t> dst);
  /// A message head up to and including its empty line. Throws Error (io)
  /// past limit bytes or at the end of the stream; returns "" if the
  /// stream ended before any byte.
  asio::awaitable<std::string> read_head(std::size_t limit);

 private:
  Bytes buf_;
  std::size_t pos_ = 0;
  std::size_t end_ = 0;
};

class HttpClient;

/// One request and its response on a connection.
class Exchange {
 public:
  Exchange(std::shared_ptr<HttpClient> client, std::unique_ptr<HttpConn> conn, std::string method, bool chunked,
           std::uint64_t length, bool reused);
  ~Exchange();
  Exchange(const Exchange&) = delete;
  Exchange& operator=(const Exchange&) = delete;

  /// Whether the connection came from the pool.
  bool reused() const { return reused_; }

  /// Request body: raw for a fixed length, one chunk when chunked.
  asio::awaitable<void> write(ByteView data);
  /// Ends the request body (the last chunk when chunked).
  asio::awaitable<void> finish();

  /// The final response head (informational responses other than 101 are
  /// skipped). Throws Error (io) if the connection fails first.
  asio::awaitable<ResponseHead> response();
  /// Response body; 0 at its end.
  asio::awaitable<std::size_t> read(std::span<std::uint8_t> dst);
  /// The rest of the response body; throws Error (io) past limit bytes.
  asio::awaitable<Bytes> read_all(std::size_t limit);
  bool body_done() const { return body_done_; }

  /// After a 101 response: the connection, for the upgraded protocol.
  std::unique_ptr<HttpConn> take_connection() { return std::move(conn_); }
  /// Closes the connection; pending operations fail.
  void abort();

  /// Writes the request head (and data, if given) in one write.
  asio::awaitable<void> send_head(const std::string& head, ByteView data);

 private:
  void maybe_release();

  std::shared_ptr<HttpClient> client_;
  std::unique_ptr<HttpConn> conn_;
  std::string method_;
  bool chunked_;
  std::uint64_t length_;
  std::uint64_t written_ = 0;
  bool reused_;
  bool request_done_ = false;
  bool head_read_ = false;
  bool body_done_ = false;
  bool reusable_ = false;
  BodyFraming framing_;
  std::uint64_t remaining_ = 0;
  ChunkedDecoder chunks_;
  Bytes decoded_;
  std::size_t decoded_pos_ = 0;
};

struct SimpleResponse {
  ResponseHead head;
  Bytes body;
  std::string text() const { return std::string(body.begin(), body.end()); }
};

class HttpClient : public std::enable_shared_from_this<HttpClient> {
 public:
  struct Options {
    std::chrono::steady_clock::duration dial_timeout = std::chrono::seconds(10);
    std::chrono::steady_clock::duration idle_timeout = std::chrono::seconds(50);
    std::size_t max_idle_per_host = 8;
    TlsOptions tls;
    std::string user_agent = "pollmux-cpp/0.1";
  };

  HttpClient(asio::any_io_executor ex, Options opts) : ex_(std::move(ex)), opts_(std::move(opts)) {}

  /// Sends a request head on a pooled or new connection. A body is chunked
  /// when content_length is nullopt; initial is written with the head.
  asio::awaitable<std::unique_ptr<Exchange>> open(std::string method, const Url& url, Headers headers,
                                                  std::optional<std::uint64_t> content_length, ByteView initial = {});

  /// A whole request and response within timeout. A request that fails on
  /// a pooled connection before any response is retried once on a new one,
  /// unless it has a body the server may already have acted on.
  asio::awaitable<SimpleResponse> request(std::string method, const Url& url, Headers headers, ByteView body,
                                          std::chrono::steady_clock::duration timeout, std::size_t limit = 1 << 20);

  void put_idle(std::unique_ptr<HttpConn> c);
  /// Drops every idle connection.
  void clear_idle() { idle_.clear(); }
  const asio::any_io_executor& executor() const { return ex_; }

 private:
  std::unique_ptr<HttpConn> take_idle(const std::string& key);
  asio::awaitable<SimpleResponse> request_once(std::string method, const Url& url, Headers headers, ByteView body,
                                               std::size_t limit, bool& reused, bool& got_response);

  asio::any_io_executor ex_;
  Options opts_;
  std::map<std::string, std::deque<std::unique_ptr<HttpConn>>> idle_;
};

}  // namespace pollmux::detail
