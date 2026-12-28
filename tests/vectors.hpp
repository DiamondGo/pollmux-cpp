#pragma once

// Loading the pinned pollmux-spec vectors (spec/vectors).

#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>

#include "pollmux/json.hpp"
#include "pollmux/protocol.hpp"

namespace vectors {

inline pollmux::json::Value load(const std::string& name) {
  std::ifstream f(std::string(POLLMUX_VECTORS_DIR) + "/" + name, std::ios::binary);
  if (!f) throw std::runtime_error("cannot open vector file " + name);
  std::ostringstream ss;
  ss << f.rdbuf();
  auto v = pollmux::json::parse(ss.str());
  if (!v) throw std::runtime_error("invalid JSON in " + name);
  return std::move(*v);
}

inline pollmux::json::Array cases(const pollmux::json::Value& v, std::string_view key) {
  const pollmux::json::Value* c = v.find(key);
  if (!c || !c->as_array() || c->as_array()->empty()) throw std::runtime_error("no " + std::string(key) + " cases");
  return *c->as_array();
}

inline pollmux::Bytes unhex(std::string_view s) {
  if (s.size() % 2) throw std::runtime_error("odd hex length");
  auto nib = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    throw std::runtime_error("bad hex digit");
  };
  pollmux::Bytes out;
  for (std::size_t i = 0; i < s.size(); i += 2) out.push_back(static_cast<std::uint8_t>(nib(s[i]) << 4 | nib(s[i + 1])));
  return out;
}

inline pollmux::Bytes hex_field(const pollmux::json::Value& c, std::string_view key) { return unhex(c.str(key)); }

}  // namespace vectors
