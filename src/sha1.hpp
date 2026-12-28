#pragma once

#include <array>
#include <cstdint>

#include "pollmux/protocol.hpp"

namespace pollmux::detail {

/// SHA-1 (FIPS 180-4), only for the WebSocket accept key.
std::array<std::uint8_t, 20> sha1(ByteView data);

}  // namespace pollmux::detail
