#include "http.hpp"

#include <algorithm>
#include <charconv>

#include "pollmux/error.hpp"

namespace pollmux::detail {

namespace {

char lower(char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c; }

bool is_tchar(char c) {
  if ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) return true;
  return std::string_view("!#$%&'*+-.^_`|~").find(c) != std::string_view::npos;
}

bool is_token(std::string_view s) { return !s.empty() && std::all_of(s.begin(), s.end(), is_tchar); }

std::optional<std::uint64_t> parse_u64(std::string_view s) {
  if (s.empty() || s.size() > 19) return std::nullopt;
  std::uint64_t v = 0;
  auto r = std::from_chars(s.data(), s.data() + s.size(), v);
  if (r.ec != std::errc() || r.ptr != s.data() + s.size()) return std::nullopt;
  return v;
}

/// Splits a head into lines (CRLF or LF); the last line must be empty.
std::optional<std::vector<std::string_view>> split_lines(std::string_view text) {
  std::vector<std::string_view> lines;
  while (!text.empty()) {
    auto nl = text.find('\n');
    if (nl == std::string_view::npos) return std::nullopt;
    std::string_view line = text.substr(0, nl);
    if (!line.empty() && line.back() == '\r') line.remove_suffix(1);
    text.remove_prefix(nl + 1);
    if (line.empty()) return text.empty() ? std::optional(lines) : std::nullopt;
    lines.push_back(line);
  }
  return std::nullopt;
}

bool parse_fields(const std::vector<std::string_view>& lines, Headers& h) {
  for (std::size_t i = 1; i < lines.size(); ++i) {
    std::string_view l = lines[i];
    auto colon = l.find(':');
    if (colon == std::string_view::npos) return false;
    std::string_view name = l.substr(0, colon);
    if (!is_token(name)) return false;
    std::string_view value = trim(l.substr(colon + 1));
    for (char c : value)
      if ((static_cast<unsigned char>(c) < 0x20 && c != '\t') || c == 0x7f) return false;
    h.add(std::string(name), std::string(value));
  }
  return true;
}

bool parse_version(std::string_view v, int& minor) {
  if (v == "HTTP/1.1") {
    minor = 1;
    return true;
  }
  if (v == "HTTP/1.0") {
    minor = 0;
    return true;
  }
  return false;
}

std::optional<BodyFraming> content_length(const Headers& h) {
  auto values = h.get_all("Content-Length");
  if (values.empty()) return BodyFraming{};
  std::optional<std::uint64_t> len;
  for (auto v : values) {
    // A list like "5, 5" is allowed if every member agrees.
    while (!v.empty()) {
      auto comma = v.find(',');
      auto item = trim(v.substr(0, comma));
      auto n = parse_u64(item);
      if (!n || (len && *len != *n)) return std::nullopt;
      len = n;
      if (comma == std::string_view::npos) break;
      v.remove_prefix(comma + 1);
    }
  }
  if (!len) return std::nullopt;
  return BodyFraming{BodyFraming::length, *len};
}

std::string_view last_coding(const Headers& h) {
  std::string_view last;
  for (auto v : h.get_all("Transfer-Encoding")) {
    while (!v.empty()) {
      auto comma = v.find(',');
      auto item = trim(v.substr(0, comma));
      if (!item.empty()) last = item;
      if (comma == std::string_view::npos) break;
      v.remove_prefix(comma + 1);
    }
  }
  return last;
}

}  // namespace

bool iequal(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) return false;
  for (std::size_t i = 0; i < a.size(); ++i)
    if (lower(a[i]) != lower(b[i])) return false;
  return true;
}

std::string_view trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
  return s;
}


std::string Url::authority() const {
  std::string h = host.find(':') != std::string::npos ? "[" + host + "]" : host;
  if ((tls() && port == 443) || (!tls() && port == 80)) return h;
  return h + ":" + std::to_string(port);
}

Url Url::parse(std::string_view s) {
  auto bad = [&](const char* why) { return Error(ErrorKind::invalid_argument, "invalid URL " + std::string(s) + ": " + why); };
  Url u;
  auto sep = s.find("://");
  if (sep == std::string_view::npos) throw bad("no scheme");
  for (char c : s.substr(0, sep)) u.scheme += lower(c);
  if (u.scheme != "http" && u.scheme != "https") throw bad("scheme must be http or https");
  std::string_view rest = s.substr(sep + 3);
  auto slash = rest.find_first_of("/?#");
  std::string_view auth = rest.substr(0, slash);
  std::string_view tail = slash == std::string_view::npos ? std::string_view() : rest.substr(slash);
  if (auto hash = tail.find('#'); hash != std::string_view::npos) tail = tail.substr(0, hash);
  if (auto at = auth.rfind('@'); at != std::string_view::npos) auth = auth.substr(at + 1);
  std::string_view port;
  if (!auth.empty() && auth.front() == '[') {
    auto close = auth.find(']');
    if (close == std::string_view::npos) throw bad("unterminated IPv6 address");
    u.host = std::string(auth.substr(1, close - 1));
    std::string_view after = auth.substr(close + 1);
    if (!after.empty()) {
      if (after.front() != ':') throw bad("junk after IPv6 address");
      port = after.substr(1);
    }
  } else {
    auto colon = auth.rfind(':');
    u.host = std::string(auth.substr(0, colon));
    if (colon != std::string_view::npos) port = auth.substr(colon + 1);
  }
  if (u.host.empty()) throw bad("no host");
  u.port = u.tls() ? 443 : 80;
  if (!port.empty()) {
    auto p = parse_u64(port);
    if (!p || *p == 0 || *p > 65535) throw bad("bad port");
    u.port = static_cast<std::uint16_t>(*p);
  }
  u.target = tail.empty() ? "/" : std::string(tail);
  if (u.target.front() == '?') u.target = "/" + u.target;
  return u;
}

std::optional<ResponseHead> parse_response_head(std::string_view text) {
  auto lines = split_lines(text);
  if (!lines || lines->empty()) return std::nullopt;
  std::string_view sl = (*lines)[0];
  ResponseHead h;
  auto sp = sl.find(' ');
  if (sp == std::string_view::npos || !parse_version(sl.substr(0, sp), h.minor_version)) return std::nullopt;
  std::string_view rest = sl.substr(sp + 1);
  if (rest.size() < 3) return std::nullopt;
  int status = 0;
  for (int i = 0; i < 3; ++i) {
    if (rest[i] < '0' || rest[i] > '9') return std::nullopt;
    status = status * 10 + (rest[i] - '0');
  }
  if (status < 100 || (rest.size() > 3 && rest[3] != ' ')) return std::nullopt;
  h.status = status;
  if (rest.size() > 4) h.reason = std::string(rest.substr(4));
  if (!parse_fields(*lines, h.headers)) return std::nullopt;
  return h;
}

std::optional<RequestHead> parse_request_head(std::string_view text) {
  auto lines = split_lines(text);
  if (!lines || lines->empty()) return std::nullopt;
  std::string_view sl = (*lines)[0];
  auto a = sl.find(' ');
  auto b = sl.rfind(' ');
  if (a == std::string_view::npos || a == b) return std::nullopt;
  RequestHead h;
  h.method = std::string(sl.substr(0, a));
  h.target = std::string(sl.substr(a + 1, b - a - 1));
  if (!is_token(h.method) || h.target.empty() || h.target.find(' ') != std::string::npos) return std::nullopt;
  if (!parse_version(sl.substr(b + 1), h.minor_version)) return std::nullopt;
  if (!parse_fields(*lines, h.headers)) return std::nullopt;
  return h;
}

std::optional<BodyFraming> response_framing(const ResponseHead& h, std::string_view method) {
  if (method == "HEAD" || (h.status >= 100 && h.status < 200) || h.status == 204 || h.status == 304)
    return BodyFraming{};
  if (h.headers.has("Transfer-Encoding")) {
    if (iequal(last_coding(h.headers), "chunked")) return BodyFraming{BodyFraming::chunked, 0};
    return BodyFraming{BodyFraming::until_close, 0};
  }
  auto cl = content_length(h.headers);
  if (!cl) return std::nullopt;
  if (cl->kind == BodyFraming::length) return cl;
  return BodyFraming{BodyFraming::until_close, 0};
}

std::optional<BodyFraming> request_framing(const RequestHead& h) {
  if (h.headers.has("Transfer-Encoding")) {
    if (h.minor_version == 1 && iequal(last_coding(h.headers), "chunked")) return BodyFraming{BodyFraming::chunked, 0};
    return std::nullopt;
  }
  return content_length(h.headers);
}

bool keep_alive(int minor_version, const Headers& h) {
  if (h.has_token("Connection", "close")) return false;
  if (minor_version == 0) return h.has_token("Connection", "keep-alive");
  return true;
}

std::string serialize_head(std::string_view start_line, const Headers& h) {
  std::string s(start_line);
  s += "\r\n";
  for (auto& [k, v] : h.fields()) {
    s += k;
    s += ": ";
    s += v;
    s += "\r\n";
  }
  s += "\r\n";
  return s;
}

std::string_view reason_phrase(int status) {
  switch (status) {
    case 101: return "Switching Protocols";
    case 200: return "OK";
    case 204: return "No Content";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 408: return "Request Timeout";
    case 409: return "Conflict";
    case 410: return "Gone";
    case 413: return "Request Entity Too Large";
    case 426: return "Upgrade Required";
    case 429: return "Too Many Requests";
    case 431: return "Request Header Fields Too Large";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 502: return "Bad Gateway";
    case 503: return "Service Unavailable";
    default: return "";
  }
}

bool ChunkedDecoder::feed(ByteView& in, Bytes& out) {
  while (!in.empty() && state_ != State::done) {
    char c = static_cast<char>(in.front());
    switch (state_) {
      case State::size: {
        int d = (c >= '0' && c <= '9')   ? c - '0'
                : (c >= 'a' && c <= 'f') ? c - 'a' + 10
                : (c >= 'A' && c <= 'F') ? c - 'A' + 10
                                         : -1;
        if (d >= 0) {
          if (++size_digits_ > 16) return false;
          remaining_ = remaining_ * 16 + static_cast<std::uint64_t>(d);
          in = in.subspan(1);
          continue;
        }
        if (size_digits_ == 0) return false;
        if (c == ';' || c == ' ' || c == '\t') {
          state_ = State::size_ext;
        } else if (c == '\r') {
          state_ = State::size_lf;
        } else if (c == '\n') {
          state_ = remaining_ ? State::data : State::trailer;
        } else {
          return false;
        }
        in = in.subspan(1);
        continue;
      }
      case State::size_ext:
        if (c == '\r') state_ = State::size_lf;
        if (c == '\n') state_ = remaining_ ? State::data : State::trailer;
        in = in.subspan(1);
        continue;
      case State::size_lf:
        if (c != '\n') return false;
        state_ = remaining_ ? State::data : State::trailer;
        in = in.subspan(1);
        continue;
      case State::data: {
        auto n = static_cast<std::size_t>(std::min<std::uint64_t>(remaining_, in.size()));
        out.insert(out.end(), in.begin(), in.begin() + static_cast<std::ptrdiff_t>(n));
        in = in.subspan(n);
        remaining_ -= n;
        if (remaining_ == 0) state_ = State::data_cr;
        continue;
      }
      case State::data_cr:
        if (c == '\r') {
          state_ = State::data_lf;
        } else if (c == '\n') {
          state_ = State::size;
          size_digits_ = 0;
        } else {
          return false;
        }
        in = in.subspan(1);
        continue;
      case State::data_lf:
        if (c != '\n') return false;
        state_ = State::size;
        size_digits_ = 0;
        in = in.subspan(1);
        continue;
      case State::trailer:
        if (c == '\r') {
          state_ = State::trailer_lf;
        } else if (c == '\n') {
          state_ = State::done;
        } else {
          state_ = State::trailer_line;
        }
        in = in.subspan(1);
        continue;
      case State::trailer_lf:
        if (c != '\n') return false;
        state_ = State::done;
        in = in.subspan(1);
        continue;
      case State::trailer_line:
        if (c == '\n') state_ = State::trailer;
        in = in.subspan(1);
        continue;
      case State::done:
        break;
    }
  }
  return true;
}

void append_chunk(Bytes& out, ByteView data) {
  if (data.empty()) return;
  char hex[20];
  auto r = std::to_chars(hex, hex + sizeof hex, data.size(), 16);
  out.insert(out.end(), hex, r.ptr);
  out.push_back('\r');
  out.push_back('\n');
  out.insert(out.end(), data.begin(), data.end());
  out.push_back('\r');
  out.push_back('\n');
}

}  // namespace pollmux::detail

namespace pollmux {

using detail::iequal;
using detail::trim;

void Headers::set(std::string_view name, std::string value) {
  remove(name);
  add(std::string(name), std::move(value));
}

void Headers::remove(std::string_view name) {
  std::erase_if(fields_, [&](const auto& f) { return iequal(f.first, name); });
}

std::optional<std::string_view> Headers::get(std::string_view name) const {
  for (auto& f : fields_)
    if (iequal(f.first, name)) return std::string_view(f.second);
  return std::nullopt;
}

std::vector<std::string_view> Headers::get_all(std::string_view name) const {
  std::vector<std::string_view> out;
  for (auto& f : fields_)
    if (iequal(f.first, name)) out.emplace_back(f.second);
  return out;
}

bool Headers::has_token(std::string_view name, std::string_view token) const {
  for (auto v : get_all(name)) {
    while (!v.empty()) {
      auto comma = v.find(',');
      if (iequal(trim(v.substr(0, comma)), token)) return true;
      if (comma == std::string_view::npos) break;
      v.remove_prefix(comma + 1);
    }
  }
  return false;
}

}  // namespace pollmux
