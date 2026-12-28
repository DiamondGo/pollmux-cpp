#include "random.hpp"

#include <cerrno>
#include <cstdio>

#include "base64.hpp"
#include "pollmux/error.hpp"

#if defined(_WIN32)
#include <windows.h>
#include <bcrypt.h>
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__) || \
    defined(__DragonFly__)
#include <stdlib.h>
#define POLLMUX_ARC4RANDOM 1
#elif defined(__linux__) && __has_include(<sys/random.h>)
#include <sys/random.h>
#define POLLMUX_GETRANDOM 1
#endif

namespace pollmux::detail {

namespace {
[[maybe_unused]] void urandom(std::uint8_t* buf, std::size_t n) {
  std::FILE* f = std::fopen("/dev/urandom", "rb");
  if (!f) throw Error(ErrorKind::io, "cannot open /dev/urandom");
  std::size_t got = std::fread(buf, 1, n, f);
  std::fclose(f);
  if (got != n) throw Error(ErrorKind::io, "short read from /dev/urandom");
}
}  // namespace

void random_bytes(std::uint8_t* buf, std::size_t n) {
#if defined(_WIN32)
  if (BCryptGenRandom(nullptr, buf, static_cast<ULONG>(n), BCRYPT_USE_SYSTEM_PREFERRED_RNG) != 0)
    throw Error(ErrorKind::io, "BCryptGenRandom failed");
#elif defined(POLLMUX_ARC4RANDOM)
  arc4random_buf(buf, n);
#elif defined(POLLMUX_GETRANDOM)
  while (n > 0) {
    ssize_t r = getrandom(buf, n, 0);
    if (r < 0) {
      if (errno == EINTR) continue;
      urandom(buf, n);
      return;
    }
    buf += r;
    n -= static_cast<std::size_t>(r);
  }
#else
  urandom(buf, n);
#endif
}

std::string random_session_id() {
  std::uint8_t b[16];
  random_bytes(b, sizeof b);
  return hex_encode(ByteView(b, sizeof b));
}

}  // namespace pollmux::detail
