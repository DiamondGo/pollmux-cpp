#include "pollmux/stream.hpp"

#include "pollmux/error.hpp"

namespace pollmux {

asio::awaitable<void> read_exact(AsyncStream& s, std::span<std::uint8_t> buf) {
  while (!buf.empty()) {
    std::size_t n = co_await s.read(buf);
    if (n == 0) throw Error(ErrorKind::closed, "unexpected end of stream");
    buf = buf.subspan(n);
  }
}

asio::awaitable<Bytes> read_to_end(AsyncStream& s, std::size_t limit) {
  Bytes out;
  std::uint8_t chunk[16384];
  for (;;) {
    std::size_t n = co_await s.read(chunk);
    if (n == 0) co_return out;
    if (n > limit - out.size()) throw Error(ErrorKind::io, "stream longer than " + std::to_string(limit) + " bytes");
    out.insert(out.end(), chunk, chunk + n);
  }
}

}  // namespace pollmux
