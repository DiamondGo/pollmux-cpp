#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace pollmux::detail {

/// Fills buf from the operating system's CSPRNG; throws Error on failure.
void random_bytes(std::uint8_t* buf, std::size_t n);

/// 16 random bytes in lowercase hex, as the reference server's session ids.
std::string random_session_id();

}  // namespace pollmux::detail
