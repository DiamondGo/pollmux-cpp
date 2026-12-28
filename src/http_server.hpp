#pragma once

// An HTTP/1.1 server for the pollmux endpoints: keep-alive, request bodies
// read as the handler wants them, streamed (chunked) responses, protocol
// upgrades, and the net/http habits clients rely on — an unread request
// body is drained before the response goes out, and a handler waiting with
// its request fully read is cancelled when the client goes away.

#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <string>

#include <asio/ip/tcp.hpp>

#include "http.hpp"
#include "http_client.hpp"
#include "signal.hpp"

namespace pollmux::detail {

class ServerRequest {
 public:
  ServerRequest(HttpConn& conn, RequestHead head, BodyFraming framing);

  const RequestHead& head() const { return head_; }
  const std::string& method() const { return head_.method; }
  /// The target's path, without the query.
  const std::string& path() const { return path_; }
  const Headers& headers() const { return head_.headers; }

  /// Body bytes; 0 at its end. Throws Error (io) on a broken body.
  asio::awaitable<std::size_t> read(std::span<std::uint8_t> dst);
  enum class ReadAll { ok, too_large, error };
  /// The whole body into out, unless it exceeds limit.
  asio::awaitable<ReadAll> read_all(std::size_t limit, Bytes& out);
  bool body_done() const { return done_; }
  /// Whether the body is known to be empty without reading it.
  bool body_known_empty() const;
  /// Reads and drops up to limit more body bytes; true if the body ended.
  asio::awaitable<bool> drain(std::size_t limit);
  /// Resolves once the body has been read to its end.
  asio::awaitable<void> wait_body_done();
  /// Whether the client is still waiting for 100 Continue before sending
  /// the body.
  bool continue_pending() const { return expect_continue_ && !done_; }

 private:
  asio::awaitable<void> send_continue();

  HttpConn& conn_;
  RequestHead head_;
  std::string path_;
  BodyFraming framing_;
  std::uint64_t remaining_ = 0;
  ChunkedDecoder chunks_;
  Bytes decoded_;
  std::size_t decoded_pos_ = 0;
  bool done_ = false;
  bool expect_continue_ = false;
  Signal done_sig_;
};

/// Writes a streamed response body, one chunk per write.
class ChunkSink {
 public:
  ChunkSink(Socket& sock, bool chunked) : sock_(sock), chunked_(chunked) {}
  asio::awaitable<void> write(ByteView data);

 private:
  Socket& sock_;
  bool chunked_;
};

struct ServerResponse {
  int status = 200;
  Headers headers;
  Bytes body;
  /// A streamed body: called once the head is out; the response ends when
  /// it returns.
  std::function<asio::awaitable<void>(ChunkSink&)> stream;
  /// For 101: takes the connection once the head is out.
  std::function<asio::awaitable<void>(std::unique_ptr<HttpConn>)> upgrade;

  static ServerResponse empty(int status);
  static ServerResponse json(int status, std::string body);
  /// {"error": message}
  static ServerResponse error(int status, std::string_view message);
};

using Handler = std::function<asio::awaitable<ServerResponse>(ServerRequest&)>;

class HttpServer : public std::enable_shared_from_this<HttpServer> {
 public:
  HttpServer(asio::any_io_executor ex, Handler handler) : ex_(std::move(ex)), handler_(std::move(handler)) {}

  /// Accepts on acc until it is closed or stop() is called.
  asio::awaitable<void> serve(std::shared_ptr<asio::ip::tcp::acceptor> acc);
  /// Stops accepting and closes every connection.
  void stop();

 private:
  asio::awaitable<void> serve_conn(asio::ip::tcp::socket sock);
  asio::awaitable<bool> serve_one(std::unique_ptr<HttpConn>& owner, bool& upgraded);

  asio::any_io_executor ex_;
  Handler handler_;
  std::vector<std::weak_ptr<asio::ip::tcp::acceptor>> acceptors_;
  std::set<Socket*> conns_;
  bool stopped_ = false;
};

}  // namespace pollmux::detail
