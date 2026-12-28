#pragma once

// The HTTP/1.1 subset pollmux needs, shared by client and server: headers,
// URLs, message heads and body framing (RFC 9110, RFC 9112).

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "pollmux/protocol.hpp"

namespace pollmux::detail {

bool iequal(std::string_view a, std::string_view b);
std::string_view trim(std::string_view s);

/// Header fields in order; names compare case-insensitively.
class Headers {
 public:
  void add(std::string name, std::string value) { fields_.emplace_back(std::move(name), std::move(value)); }
  /// Replaces every field named name.
  void set(std::string_view name, std::string value);
  void remove(std::string_view name);
  /// The first value, if any.
  std::optional<std::string_view> get(std::string_view name) const;
  std::vector<std::string_view> get_all(std::string_view name) const;
  bool has(std::string_view name) const { return get(name).has_value(); }
  /// Whether a comma-separated header (Connection, Upgrade, ...) contains
  /// token, case-insensitively.
  bool has_token(std::string_view name, std::string_view token) const;
  const std::vector<std::pair<std::string, std::string>>& fields() const { return fields_; }

 private:
  std::vector<std::pair<std::string, std::string>> fields_;
};

struct Url {
  std::string scheme;  // "http" or "https"
  std::string host;    // without brackets for IPv6
  std::uint16_t port = 0;
  std::string target;  // path and query, at least "/"

  bool tls() const { return scheme == "https"; }
  /// host[:port] as the Host header carries it.
  std::string authority() const;
  /// Throws Error (invalid_argument).
  static Url parse(std::string_view s);
};

/// How a message body is delimited (RFC 9112 §6.3).
struct BodyFraming {
  enum Kind { none, length, chunked, until_close } kind = none;
  std::uint64_t size = 0;
};

struct ResponseHead {
  int status = 0;
  int minor_version = 1;
  std::string reason;
  Headers headers;
};

struct RequestHead {
  std::string method;
  std::string target;
  int minor_version = 1;
  Headers headers;
};

/// Parses a head that ends with an empty line; nullopt if malformed.
std::optional<ResponseHead> parse_response_head(std::string_view text);
std::optional<RequestHead> parse_request_head(std::string_view text);

/// Framing of a response to a request with this method; nullopt if invalid.
std::optional<BodyFraming> response_framing(const ResponseHead& h, std::string_view method);
/// Framing of a request body; nullopt if invalid.
std::optional<BodyFraming> request_framing(const RequestHead& h);

/// Whether the connection may carry another message after this one.
bool keep_alive(int minor_version, const Headers& h);

std::string serialize_head(std::string_view start_line, const Headers& h);

std::string_view reason_phrase(int status);

/// Incremental decoder of chunked transfer coding (RFC 9112 §7.1).
class ChunkedDecoder {
 public:
  /// Consumes from in; appends decoded bytes to out. Returns false on a
  /// syntax error.
  bool feed(ByteView& in, Bytes& out);
  bool done() const { return state_ == State::done; }

 private:
  enum class State { size, size_ext, size_lf, data, data_cr, data_lf, trailer, trailer_lf, trailer_line, done };
  State state_ = State::size;
  std::uint64_t remaining_ = 0;
  int size_digits_ = 0;
};

/// Encodes one chunk (empty data encodes nothing; use kLastChunk to end).
void append_chunk(Bytes& out, ByteView data);
inline constexpr std::string_view kLastChunk = "0\r\n\r\n";

}  // namespace pollmux::detail
