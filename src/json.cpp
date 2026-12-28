#include "pollmux/json.hpp"

#include <charconv>
#include <cmath>
#include <limits>
#include <locale>
#include <sstream>

namespace pollmux::json {

void Value::set_unsigned(std::uint64_t u) {
  if (u <= static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()))
    v_ = static_cast<std::int64_t>(u);
  else
    v_ = u;
}

bool Value::is_number() const {
  return std::holds_alternative<std::int64_t>(v_) || std::holds_alternative<std::uint64_t>(v_) ||
         std::holds_alternative<double>(v_);
}

bool Value::is_integer() const {
  return std::holds_alternative<std::int64_t>(v_) || std::holds_alternative<std::uint64_t>(v_);
}

std::optional<bool> Value::as_bool() const {
  if (auto* b = std::get_if<bool>(&v_)) return *b;
  return std::nullopt;
}

std::optional<std::int64_t> Value::as_int64() const {
  if (auto* i = std::get_if<std::int64_t>(&v_)) return *i;
  return std::nullopt;
}

std::optional<std::uint64_t> Value::as_uint64() const {
  if (auto* i = std::get_if<std::int64_t>(&v_)) {
    if (*i >= 0) return static_cast<std::uint64_t>(*i);
    return std::nullopt;
  }
  if (auto* u = std::get_if<std::uint64_t>(&v_)) return *u;
  return std::nullopt;
}

std::optional<double> Value::as_double() const {
  if (auto* d = std::get_if<double>(&v_)) return *d;
  if (auto* i = std::get_if<std::int64_t>(&v_)) return static_cast<double>(*i);
  if (auto* u = std::get_if<std::uint64_t>(&v_)) return static_cast<double>(*u);
  return std::nullopt;
}

const Value* Value::find(std::string_view key) const {
  const Object* o = as_object();
  if (!o) return nullptr;
  for (auto it = o->rbegin(); it != o->rend(); ++it)
    if (it->first == key) return &it->second;
  return nullptr;
}

Value& Value::set(std::string key, Value v) {
  if (is_null()) v_ = Object{};
  Object& o = std::get<Object>(v_);
  for (auto& [k, existing] : o)
    if (k == key) return existing = std::move(v);
  o.emplace_back(std::move(key), std::move(v));
  return o.back().second;
}

std::string Value::str(std::string_view key) const {
  const Value* v = find(key);
  const std::string* s = v ? v->as_string() : nullptr;
  return s ? *s : std::string();
}

bool Value::flag(std::string_view key) const {
  const Value* v = find(key);
  return v && v->as_bool().value_or(false);
}

std::uint64_t Value::u64(std::string_view key) const {
  const Value* v = find(key);
  return v ? v->as_uint64().value_or(0) : 0;
}

bool operator==(const Value& a, const Value& b) {
  if (a.is_number() && b.is_number()) {
    if (a.is_integer() && b.is_integer()) {
      auto ai = a.as_int64(), bi = b.as_int64();
      if (ai && bi) return *ai == *bi;
      auto au = a.as_uint64(), bu = b.as_uint64();
      return au && bu && *au == *bu;
    }
    return a.as_double() == b.as_double();
  }
  return a.v_ == b.v_;
}

std::string quote(std::string_view s) {
  static const char* hex = "0123456789abcdef";
  std::string out;
  out.reserve(s.size() + 2);
  out += '"';
  for (unsigned char c : s) {
    switch (c) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (c < 0x20) {
          out += "\\u00";
          out += hex[c >> 4];
          out += hex[c & 15];
        } else {
          out += static_cast<char>(c);
        }
    }
  }
  out += '"';
  return out;
}

namespace {

void dump_to(const Value& v, std::string& out);

void dump_double(double d, std::string& out) {
  if (!std::isfinite(d)) {
    out += "null";
    return;
  }
  std::ostringstream os;
  os.imbue(std::locale::classic());
  os.precision(17);
  os << d;
  out += os.str();
}

void dump_to(const Value& v, std::string& out) {
  if (v.is_null()) {
    out += "null";
  } else if (auto b = v.as_bool()) {
    out += *b ? "true" : "false";
  } else if (auto i = v.as_int64()) {
    out += std::to_string(*i);
  } else if (auto u = v.as_uint64()) {
    out += std::to_string(*u);
  } else if (auto d = v.as_double()) {
    dump_double(*d, out);
  } else if (auto* s = v.as_string()) {
    out += quote(*s);
  } else if (auto* a = v.as_array()) {
    out += '[';
    for (std::size_t n = 0; n < a->size(); ++n) {
      if (n) out += ',';
      dump_to((*a)[n], out);
    }
    out += ']';
  } else if (auto* o = v.as_object()) {
    out += '{';
    bool first = true;
    for (auto& [k, m] : *o) {
      if (!first) out += ',';
      first = false;
      out += quote(k);
      out += ':';
      dump_to(m, out);
    }
    out += '}';
  }
}

constexpr int kMaxDepth = 512;

class Parser {
 public:
  explicit Parser(std::string_view t) : t_(t) {}

  std::optional<Value> document() {
    skip_ws();
    auto v = value(0);
    if (!v) return std::nullopt;
    skip_ws();
    if (p_ != t_.size()) return std::nullopt;
    return v;
  }

  std::optional<Value> first() {
    skip_ws();
    if (p_ == t_.size()) return Value();
    return value(0);
  }

 private:
  std::string_view t_;
  std::size_t p_ = 0;

  void skip_ws() {
    while (p_ < t_.size() && (t_[p_] == ' ' || t_[p_] == '\t' || t_[p_] == '\n' || t_[p_] == '\r')) ++p_;
  }

  bool literal(std::string_view word) {
    if (t_.substr(p_, word.size()) != word) return false;
    p_ += word.size();
    return true;
  }

  std::optional<Value> value(int depth) {
    if (depth > kMaxDepth || p_ >= t_.size()) return std::nullopt;
    switch (t_[p_]) {
      case '{': return object(depth);
      case '[': return array(depth);
      case '"': {
        auto s = string();
        if (!s) return std::nullopt;
        return Value(std::move(*s));
      }
      case 't': if (literal("true")) return Value(true); return std::nullopt;
      case 'f': if (literal("false")) return Value(false); return std::nullopt;
      case 'n': if (literal("null")) return Value(nullptr); return std::nullopt;
      default: return number();
    }
  }

  std::optional<Value> object(int depth) {
    ++p_;
    Object o;
    skip_ws();
    if (p_ < t_.size() && t_[p_] == '}') {
      ++p_;
      return Value(std::move(o));
    }
    for (;;) {
      skip_ws();
      if (p_ >= t_.size() || t_[p_] != '"') return std::nullopt;
      auto k = string();
      if (!k) return std::nullopt;
      skip_ws();
      if (p_ >= t_.size() || t_[p_] != ':') return std::nullopt;
      ++p_;
      skip_ws();
      auto v = value(depth + 1);
      if (!v) return std::nullopt;
      o.emplace_back(std::move(*k), std::move(*v));
      skip_ws();
      if (p_ >= t_.size()) return std::nullopt;
      if (t_[p_] == ',') {
        ++p_;
        continue;
      }
      if (t_[p_] == '}') {
        ++p_;
        return Value(std::move(o));
      }
      return std::nullopt;
    }
  }

  std::optional<Value> array(int depth) {
    ++p_;
    Array a;
    skip_ws();
    if (p_ < t_.size() && t_[p_] == ']') {
      ++p_;
      return Value(std::move(a));
    }
    for (;;) {
      skip_ws();
      auto v = value(depth + 1);
      if (!v) return std::nullopt;
      a.push_back(std::move(*v));
      skip_ws();
      if (p_ >= t_.size()) return std::nullopt;
      if (t_[p_] == ',') {
        ++p_;
        continue;
      }
      if (t_[p_] == ']') {
        ++p_;
        return Value(std::move(a));
      }
      return std::nullopt;
    }
  }

  static void put_utf8(std::string& out, std::uint32_t cp) {
    if (cp < 0x80) {
      out += static_cast<char>(cp);
    } else if (cp < 0x800) {
      out += static_cast<char>(0xC0 | (cp >> 6));
      out += static_cast<char>(0x80 | (cp & 0x3F));
    } else if (cp < 0x10000) {
      out += static_cast<char>(0xE0 | (cp >> 12));
      out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
      out += static_cast<char>(0x80 | (cp & 0x3F));
    } else {
      out += static_cast<char>(0xF0 | (cp >> 18));
      out += static_cast<char>(0x80 | ((cp >> 12) & 0x3F));
      out += static_cast<char>(0x80 | ((cp >> 6) & 0x3F));
      out += static_cast<char>(0x80 | (cp & 0x3F));
    }
  }

  std::optional<std::uint32_t> hex4() {
    if (p_ + 4 > t_.size()) return std::nullopt;
    std::uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
      char c = t_[p_++];
      v <<= 4;
      if (c >= '0' && c <= '9') v |= c - '0';
      else if (c >= 'a' && c <= 'f') v |= c - 'a' + 10;
      else if (c >= 'A' && c <= 'F') v |= c - 'A' + 10;
      else return std::nullopt;
    }
    return v;
  }

  std::optional<std::string> string() {
    ++p_;
    std::string out;
    while (p_ < t_.size()) {
      unsigned char c = static_cast<unsigned char>(t_[p_++]);
      if (c == '"') return out;
      if (c < 0x20) return std::nullopt;
      if (c != '\\') {
        out += static_cast<char>(c);
        continue;
      }
      if (p_ >= t_.size()) return std::nullopt;
      switch (t_[p_++]) {
        case '"': out += '"'; break;
        case '\\': out += '\\'; break;
        case '/': out += '/'; break;
        case 'b': out += '\b'; break;
        case 'f': out += '\f'; break;
        case 'n': out += '\n'; break;
        case 'r': out += '\r'; break;
        case 't': out += '\t'; break;
        case 'u': {
          auto cp = hex4();
          if (!cp) return std::nullopt;
          if (*cp >= 0xD800 && *cp < 0xDC00) {
            // A high surrogate; without its low half it becomes U+FFFD.
            if (t_.substr(p_, 2) == "\\u") {
              std::size_t save = p_;
              p_ += 2;
              auto lo = hex4();
              if (!lo) return std::nullopt;
              if (*lo >= 0xDC00 && *lo < 0xE000) {
                put_utf8(out, 0x10000 + ((*cp - 0xD800) << 10) + (*lo - 0xDC00));
                break;
              }
              p_ = save;
            }
            put_utf8(out, 0xFFFD);
          } else if (*cp >= 0xDC00 && *cp < 0xE000) {
            put_utf8(out, 0xFFFD);
          } else {
            put_utf8(out, *cp);
          }
          break;
        }
        default: return std::nullopt;
      }
    }
    return std::nullopt;
  }

  std::optional<Value> number() {
    std::size_t start = p_;
    bool neg = false;
    if (p_ < t_.size() && t_[p_] == '-') {
      neg = true;
      ++p_;
    }
    if (p_ >= t_.size()) return std::nullopt;
    if (t_[p_] == '0') {
      ++p_;
    } else if (t_[p_] >= '1' && t_[p_] <= '9') {
      while (p_ < t_.size() && t_[p_] >= '0' && t_[p_] <= '9') ++p_;
    } else {
      return std::nullopt;
    }
    bool integral = true;
    if (p_ < t_.size() && t_[p_] == '.') {
      integral = false;
      ++p_;
      std::size_t d = p_;
      while (p_ < t_.size() && t_[p_] >= '0' && t_[p_] <= '9') ++p_;
      if (p_ == d) return std::nullopt;
    }
    if (p_ < t_.size() && (t_[p_] == 'e' || t_[p_] == 'E')) {
      integral = false;
      ++p_;
      if (p_ < t_.size() && (t_[p_] == '+' || t_[p_] == '-')) ++p_;
      std::size_t d = p_;
      while (p_ < t_.size() && t_[p_] >= '0' && t_[p_] <= '9') ++p_;
      if (p_ == d) return std::nullopt;
    }
    std::string_view text = t_.substr(start, p_ - start);
    if (integral) {
      if (neg) {
        std::int64_t i = 0;
        auto r = std::from_chars(text.data(), text.data() + text.size(), i);
        if (r.ec == std::errc() && r.ptr == text.data() + text.size()) return Value(i);
      } else {
        std::uint64_t u = 0;
        auto r = std::from_chars(text.data(), text.data() + text.size(), u);
        if (r.ec == std::errc() && r.ptr == text.data() + text.size()) return Value(u);
      }
    }
    std::istringstream is{std::string(text)};
    is.imbue(std::locale::classic());
    double d = 0;
    is >> d;
    if (is.fail()) return std::nullopt;
    return Value(d);
  }
};

}  // namespace

std::string Value::dump() const {
  std::string out;
  dump_to(*this, out);
  return out;
}

std::optional<Value> parse(std::string_view text) { return Parser(text).document(); }

std::optional<Value> parse_first(std::string_view text) { return Parser(text).first(); }

}  // namespace pollmux::json
