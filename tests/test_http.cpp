#include <chrono>
#include <string>

#include <asio/ip/tcp.hpp>

#include "../src/http.hpp"
#include "../src/http_client.hpp"
#include "../src/websocket.hpp"
#include "check.hpp"

using namespace pollmux;
using namespace pollmux::detail;
using namespace std::chrono_literals;

namespace {

ByteView view(std::string_view s) { return ByteView(reinterpret_cast<const std::uint8_t*>(s.data()), s.size()); }
std::string str(const Bytes& b) { return std::string(b.begin(), b.end()); }

/// Serves requests on one listener: echoes request bodies, chunked
/// responses for /chunked, a WebSocket echo for /ws.
struct MiniServer {
  asio::ip::tcp::acceptor acc;
  int accepts = 0;
  int requests = 0;

  explicit MiniServer(asio::any_io_executor ex) : acc(ex, {asio::ip::make_address("127.0.0.1"), 0}) {}
  std::uint16_t port() const { return acc.local_endpoint().port(); }

  asio::awaitable<void> run() {
    for (;;) {
      auto s = co_await acc.async_accept(asio::use_awaitable);
      ++accepts;
      asio::co_spawn(acc.get_executor(), serve(std::make_unique<HttpConn>(make_tcp_socket(std::move(s)))),
                     [](std::exception_ptr) {});
    }
  }

  asio::awaitable<void> serve(std::unique_ptr<HttpConn> c) {
    for (;;) {
      auto text = co_await c->read_head(64 << 10);
      if (text.empty()) co_return;
      auto req = parse_request_head(text);
      if (!req) co_return;
      ++requests;
      auto framing = request_framing(*req);
      Bytes body;
      if (framing->kind == BodyFraming::length) {
        body.resize(framing->size);
        std::size_t at = 0;
        while (at < body.size()) at += co_await c->read_some(std::span(body.data() + at, body.size() - at));
      } else if (framing->kind == BodyFraming::chunked) {
        ChunkedDecoder dec;
        while (!dec.done()) {
          if (c->buffered().empty() && !co_await c->fill()) co_return;
          auto in = c->buffered();
          auto before = in.size();
          if (!dec.feed(in, body)) co_return;
          c->consume(before - in.size());
        }
      }
      Headers h;
      if (req->target == "/ws") {
        h.add("Upgrade", "websocket");
        h.add("Connection", "Upgrade");
        h.add("Sec-WebSocket-Accept", ws_accept_key(*req->headers.get("Sec-WebSocket-Key")));
        co_await c->sock->write_all(view(serialize_head("HTTP/1.1 101 Switching Protocols", h)));
        WebSocket ws(std::move(c), WebSocket::Role::server, 1 << 20);
        while (auto m = co_await ws.read_message()) co_await ws.write_binary(*m);
        co_return;
      }
      if (req->target == "/chunked") {
        h.add("Transfer-Encoding", "chunked");
        Bytes out;
        auto head = serialize_head("HTTP/1.1 200 OK", h);
        out.insert(out.end(), head.begin(), head.end());
        append_chunk(out, view("hello "));
        append_chunk(out, body);
        out.insert(out.end(), kLastChunk.begin(), kLastChunk.end());
        co_await c->sock->write_all(out);
        continue;
      }
      h.add("Content-Length", std::to_string(body.size()));
      auto head = serialize_head("HTTP/1.1 200 OK", h);
      Bytes out(head.begin(), head.end());
      out.insert(out.end(), body.begin(), body.end());
      co_await c->sock->write_all(out);
    }
  }
};

}  // namespace

TEST_CASE(http_url_parse) {
  auto u = Url::parse("http://example.com/a?b=1");
  CHECK_EQ(u.host, std::string("example.com"));
  CHECK_EQ(u.port, 80);
  CHECK_EQ(u.target, std::string("/a?b=1"));
  CHECK_EQ(u.authority(), std::string("example.com"));
  auto v = Url::parse("https://[::1]:8443");
  CHECK_EQ(v.host, std::string("::1"));
  CHECK_EQ(v.port, 8443);
  CHECK_EQ(v.target, std::string("/"));
  CHECK_EQ(v.authority(), std::string("[::1]:8443"));
  CHECK(v.tls());
  CHECK_THROWS_KIND(Url::parse("ftp://x"), ErrorKind::invalid_argument);
  CHECK_THROWS_KIND(Url::parse("http://x:99999/"), ErrorKind::invalid_argument);
}

TEST_CASE(http_response_head) {
  auto h = parse_response_head("HTTP/1.1 200 OK\r\nContent-Length: 5\r\nX-A: 1\nx-a:  2 \r\n\r\n");
  REQUIRE(h.has_value());
  CHECK_EQ(h->status, 200);
  CHECK_EQ(h->headers.get_all("X-A").size(), 2u);
  CHECK_EQ(std::string(h->headers.get_all("X-A")[1]), std::string("2"));
  auto f = response_framing(*h, "POST");
  REQUIRE(f.has_value());
  CHECK(f->kind == BodyFraming::length && f->size == 5);
  CHECK(response_framing(*h, "HEAD")->kind == BodyFraming::none);
  auto bad = parse_response_head("HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\n");
  REQUIRE(bad.has_value());
  CHECK(!response_framing(*bad, "GET").has_value());
  CHECK(!parse_response_head("garbage\r\n\r\n").has_value());
}

TEST_CASE(http_chunked_decoder) {
  std::string wire = "5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nTrailer: x\r\n\r\nNEXT";
  for (std::size_t step : {std::size_t{1}, std::size_t{3}, wire.size()}) {
    ChunkedDecoder d;
    Bytes out;
    std::size_t at = 0;
    while (!d.done() && at < wire.size()) {
      std::size_t n = std::min(step, wire.size() - at);
      ByteView in = view(std::string_view(wire).substr(at, n));
      REQUIRE(d.feed(in, out));
      at += n - in.size();
    }
    CHECK(d.done());
    CHECK_EQ(str(out), std::string("hello world"));
    CHECK_EQ(wire.substr(at), std::string("NEXT"));
  }
  ChunkedDecoder d;
  Bytes out;
  ByteView in = view("zz\r\n");
  CHECK(!d.feed(in, out));
}

TEST_CASE(websocket_accept_key) {
  CHECK_EQ(ws_accept_key("dGhlIHNhbXBsZSBub25jZQ=="), std::string("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));
  CHECK_EQ(ws_new_key().size(), 24u);
}

TEST_CASE(http_client_keep_alive_and_chunked) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    MiniServer srv(ex);
    asio::co_spawn(ex, srv.run(), [](std::exception_ptr) {});
    auto client = std::make_shared<HttpClient>(ex, HttpClient::Options{});
    auto url = Url::parse("http://127.0.0.1:" + std::to_string(srv.port()) + "/echo");
    for (int i = 0; i < 3; ++i) {
      auto r = co_await client->request("POST", url, {}, view("body" + std::to_string(i)), 5s);
      CHECK_EQ(r.head.status, 200);
      CHECK_EQ(r.text(), "body" + std::to_string(i));
    }
    auto curl = Url::parse("http://127.0.0.1:" + std::to_string(srv.port()) + "/chunked");
    auto ex2 = co_await client->open("POST", curl, {}, std::nullopt);
    co_await ex2->write(view("big "));
    co_await ex2->write(view("world"));
    co_await ex2->finish();
    auto head = co_await ex2->response();
    CHECK_EQ(head.status, 200);
    CHECK_EQ(str(co_await ex2->read_all(1 << 20)), std::string("hello big world"));
    ex2.reset();
    auto r = co_await client->request("POST", url, {}, view("again"), 5s);
    CHECK_EQ(r.text(), std::string("again"));
    CHECK_EQ(srv.accepts, 1);
    CHECK_EQ(srv.requests, 5);
    srv.acc.close();
  });
}

TEST_CASE(websocket_echo) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    MiniServer srv(ex);
    asio::co_spawn(ex, srv.run(), [](std::exception_ptr) {});
    auto client = std::make_shared<HttpClient>(ex, HttpClient::Options{});
    auto url = Url::parse("http://127.0.0.1:" + std::to_string(srv.port()) + "/ws");
    Headers h;
    h.add("Connection", "Upgrade");
    h.add("Upgrade", "websocket");
    h.add("Sec-WebSocket-Version", "13");
    auto key = ws_new_key();
    h.add("Sec-WebSocket-Key", key);
    auto x = co_await client->open("GET", url, h, 0);
    auto head = co_await x->response();
    REQUIRE(head.status == 101);
    CHECK_EQ(std::string(*head.headers.get("Sec-WebSocket-Accept")), ws_accept_key(key));
    WebSocket ws(x->take_connection(), WebSocket::Role::client, 1 << 20);
    for (std::size_t n : {std::size_t{0}, std::size_t{5}, std::size_t{200}, std::size_t{70000}}) {
      Bytes m(n);
      for (std::size_t i = 0; i < n; ++i) m[i] = static_cast<std::uint8_t>(i * 7);
      co_await ws.write_binary(m);
      auto got = co_await check::with_timeout(ws.read_message(), 5s);
      REQUIRE(got.has_value());
      CHECK(*got == m);
    }
    co_await ws.write_close();
    auto end = co_await check::with_timeout(ws.read_message(), 5s);
    CHECK(!end.has_value());
    srv.acc.close();
  });
}
