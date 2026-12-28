#include "websocket.hpp"

#include <cstring>

#include "base64.hpp"
#include "pollmux/error.hpp"
#include "random.hpp"
#include "sha1.hpp"

namespace pollmux::detail {

namespace {

constexpr std::uint8_t kOpContinuation = 0x0;
constexpr std::uint8_t kOpText = 0x1;
constexpr std::uint8_t kOpBinary = 0x2;
constexpr std::uint8_t kOpClose = 0x8;
constexpr std::uint8_t kOpPing = 0x9;
constexpr std::uint8_t kOpPong = 0xA;

void apply_mask(std::uint8_t* p, std::size_t n, const std::uint8_t key[4], std::size_t phase = 0) {
  for (std::size_t i = 0; i < n; ++i) p[i] ^= key[(i + phase) & 3];
}

asio::awaitable<void> read_exact(HttpConn& c, std::uint8_t* dst, std::size_t n) {
  while (n > 0) {
    std::size_t k = co_await c.read_some(std::span(dst, n));
    if (k == 0) throw Error(ErrorKind::closed, "websocket: connection closed inside a frame");
    dst += k;
    n -= k;
  }
}

}  // namespace

std::string ws_accept_key(std::string_view key) {
  std::string s(key);
  s += kWebSocketGuid;
  auto d = sha1(ByteView(reinterpret_cast<const std::uint8_t*>(s.data()), s.size()));
  return base64_encode(d);
}

std::string ws_new_key() {
  std::uint8_t b[16];
  random_bytes(b, sizeof b);
  return base64_encode(ByteView(b, sizeof b));
}

WebSocket::WebSocket(std::unique_ptr<HttpConn> conn, Role role, std::size_t max_message)
    : conn_(std::move(conn)), role_(role), max_message_(max_message), write_sig_(conn_->sock->get_executor()) {}

WebSocket::~WebSocket() { abort(); }

void WebSocket::abort() {
  if (conn_) conn_->sock->close();
}

asio::awaitable<std::optional<Bytes>> WebSocket::read_message() {
  Bytes msg;
  bool in_message = false;
  bool skipping = false;
  for (;;) {
    std::uint8_t h[2];
    std::size_t got = co_await conn_->read_some(std::span(h, 1));
    if (got == 0) {
      if (in_message) throw Error(ErrorKind::closed, "websocket: connection closed inside a message");
      co_return std::nullopt;
    }
    co_await read_exact(*conn_, h + 1, 1);
    bool fin = h[0] & 0x80;
    if (h[0] & 0x70) throw Error(ErrorKind::protocol, "websocket: reserved bits set");
    std::uint8_t op = h[0] & 0x0F;
    bool masked = h[1] & 0x80;
    if (masked != (role_ == Role::server))
      throw Error(ErrorKind::protocol, role_ == Role::server ? "websocket: unmasked client frame" : "websocket: masked server frame");
    std::uint64_t len = h[1] & 0x7F;
    if (len == 126) {
      std::uint8_t b[2];
      co_await read_exact(*conn_, b, 2);
      len = (std::uint64_t{b[0]} << 8) | b[1];
    } else if (len == 127) {
      std::uint8_t b[8];
      co_await read_exact(*conn_, b, 8);
      len = 0;
      for (auto x : b) len = (len << 8) | x;
      if (len >> 63) throw Error(ErrorKind::protocol, "websocket: frame length out of range");
    }
    std::uint8_t key[4] = {};
    if (masked) co_await read_exact(*conn_, key, 4);
    bool control = op & 0x8;
    if (control) {
      if (!fin || len > 125) throw Error(ErrorKind::protocol, "websocket: invalid control frame");
      std::uint8_t payload[125];
      co_await read_exact(*conn_, payload, static_cast<std::size_t>(len));
      if (masked) apply_mask(payload, static_cast<std::size_t>(len), key);
      if (op == kOpClose) {
        if (!close_sent_) {
          std::uint16_t code = len >= 2 ? static_cast<std::uint16_t>((payload[0] << 8) | payload[1]) : 1000;
          try {
            co_await write_close(code == 1005 || code == 1006 ? 1000 : code);
          } catch (const Error&) {
          }
        }
        co_return std::nullopt;
      }
      if (op == kOpPing) {
        co_await write_frame(kOpPong, ByteView(payload, static_cast<std::size_t>(len)));
        continue;
      }
      if (op == kOpPong) continue;
      throw Error(ErrorKind::protocol, "websocket: unknown control opcode");
    }
    if (op == kOpContinuation) {
      if (!in_message) throw Error(ErrorKind::protocol, "websocket: continuation without a message");
    } else if (op == kOpBinary || op == kOpText) {
      if (in_message) throw Error(ErrorKind::protocol, "websocket: new message inside a fragmented one");
      in_message = true;
      skipping = op == kOpText;
    } else {
      throw Error(ErrorKind::protocol, "websocket: unknown opcode");
    }
    if (!skipping && msg.size() + len > max_message_) {
      try {
        co_await write_close(1009);
      } catch (const Error&) {
      }
      throw Error(ErrorKind::frame_too_large, "websocket: message larger than " + std::to_string(max_message_) + " bytes");
    }
    std::size_t at = msg.size();
    if (skipping) {
      std::uint8_t scratch[4096];
      while (len > 0) {
        auto k = static_cast<std::size_t>(std::min<std::uint64_t>(len, sizeof scratch));
        co_await read_exact(*conn_, scratch, k);
        len -= k;
      }
    } else {
      msg.resize(at + static_cast<std::size_t>(len));
      co_await read_exact(*conn_, msg.data() + at, static_cast<std::size_t>(len));
      if (masked) apply_mask(msg.data() + at, static_cast<std::size_t>(len), key);
    }
    if (fin) {
      if (!skipping) co_return msg;
      msg.clear();
      in_message = false;
      skipping = false;
    }
  }
}

asio::awaitable<void> WebSocket::write_binary(ByteView data) { co_await write_frame(kOpBinary, data); }

asio::awaitable<void> WebSocket::write_close(std::uint16_t code) {
  if (close_sent_) co_return;
  close_sent_ = true;
  std::uint8_t p[2] = {static_cast<std::uint8_t>(code >> 8), static_cast<std::uint8_t>(code)};
  co_await write_frame(kOpClose, ByteView(p, 2));
}

asio::awaitable<void> WebSocket::write_frame(std::uint8_t opcode, ByteView payload) {
  if (!conn_) throw Error(ErrorKind::closed, "websocket closed");
  Bytes f;
  f.reserve(payload.size() + 14);
  f.push_back(static_cast<std::uint8_t>(0x80 | opcode));
  std::uint8_t mask_bit = role_ == Role::client ? 0x80 : 0;
  if (payload.size() < 126) {
    f.push_back(static_cast<std::uint8_t>(mask_bit | payload.size()));
  } else if (payload.size() <= 0xFFFF) {
    f.push_back(static_cast<std::uint8_t>(mask_bit | 126));
    f.push_back(static_cast<std::uint8_t>(payload.size() >> 8));
    f.push_back(static_cast<std::uint8_t>(payload.size()));
  } else {
    f.push_back(static_cast<std::uint8_t>(mask_bit | 127));
    for (int i = 7; i >= 0; --i) f.push_back(static_cast<std::uint8_t>(std::uint64_t{payload.size()} >> (8 * i)));
  }
  std::size_t at = f.size();
  if (role_ == Role::client) {
    std::uint8_t key[4];
    random_bytes(key, 4);
    f.insert(f.end(), key, key + 4);
    at = f.size();
    f.insert(f.end(), payload.begin(), payload.end());
    apply_mask(f.data() + at, payload.size(), key);
  } else {
    f.insert(f.end(), payload.begin(), payload.end());
  }
  while (writing_) co_await write_sig_.wait();
  writing_ = true;
  struct Release {
    WebSocket* ws;
    ~Release() {
      ws->writing_ = false;
      ws->write_sig_.notify();
    }
  } release{this};
  co_await conn_->sock->write_all(f);
}

}  // namespace pollmux::detail
