#pragma once

#include <optional>
#include <string>
#include <string_view>

#include "pollmux/protocol.hpp"

namespace pollmux::detail {

/// Standard alphabet with padding (RFC 4648 §4).
std::string base64_encode(ByteView data);
/// Strict: padding required, no whitespace.
std::optional<Bytes> base64_decode(std::string_view s);

std::string hex_encode(ByteView data);

}  // namespace pollmux::detail
