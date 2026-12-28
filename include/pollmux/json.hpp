#pragma once

// A small JSON value, parser and serializer: enough for the protocol's
// documents and the test vectors. Objects keep insertion order.

#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace pollmux::json {

class Value;
using Array = std::vector<Value>;
using Object = std::vector<std::pair<std::string, Value>>;

class Value {
 public:
  Value() = default;
  Value(std::nullptr_t) {}
  template <typename B, std::enable_if_t<std::is_same_v<B, bool>, int> = 0>
  Value(B b) : v_(b) {}
  template <typename I, std::enable_if_t<std::is_integral_v<I> && !std::is_same_v<I, bool>, int> = 0>
  Value(I i) {
    if constexpr (std::is_signed_v<I>)
      v_ = static_cast<std::int64_t>(i);
    else
      set_unsigned(static_cast<std::uint64_t>(i));
  }
  Value(double d) : v_(d) {}
  Value(const char* s) : v_(std::string(s)) {}
  Value(std::string s) : v_(std::move(s)) {}
  Value(std::string_view s) : v_(std::string(s)) {}
  Value(Array a) : v_(std::move(a)) {}
  Value(Object o) : v_(std::move(o)) {}

  bool is_null() const { return v_.index() == 0; }
  bool is_bool() const { return std::holds_alternative<bool>(v_); }
  bool is_number() const;
  /// A number without fraction or exponent in the source (or built as one).
  bool is_integer() const;
  bool is_string() const { return std::holds_alternative<std::string>(v_); }
  bool is_array() const { return std::holds_alternative<Array>(v_); }
  bool is_object() const { return std::holds_alternative<Object>(v_); }

  std::optional<bool> as_bool() const;
  /// The value as int64 if it is an integer within range.
  std::optional<std::int64_t> as_int64() const;
  /// The value as uint64 if it is a non-negative integer within range.
  std::optional<std::uint64_t> as_uint64() const;
  std::optional<double> as_double() const;
  const std::string* as_string() const { return std::get_if<std::string>(&v_); }
  const Array* as_array() const { return std::get_if<Array>(&v_); }
  Array* as_array() { return std::get_if<Array>(&v_); }
  const Object* as_object() const { return std::get_if<Object>(&v_); }
  Object* as_object() { return std::get_if<Object>(&v_); }

  /// The member named key of an object; nullptr if absent or not an object.
  /// With duplicate keys the last one wins, as in Go's encoding/json.
  const Value* find(std::string_view key) const;
  /// Sets (or adds) a member; the value becomes an object if it is null.
  Value& set(std::string key, Value v);

  std::string str(std::string_view key) const;
  bool flag(std::string_view key) const;
  std::uint64_t u64(std::string_view key) const;

  /// Compact serialization.
  std::string dump() const;

  friend bool operator==(const Value& a, const Value& b);

 private:
  void set_unsigned(std::uint64_t u);
  std::variant<std::nullptr_t, bool, std::int64_t, std::uint64_t, double, std::string, Array, Object> v_;
};

/// Parses a complete document; nullopt if it is not valid JSON (RFC 8259).
std::optional<Value> parse(std::string_view text);

/// Parses the first value of text and ignores what follows, as Go's
/// json.Decoder does: null for blank text, nullopt if the value is invalid.
std::optional<Value> parse_first(std::string_view text);

/// Escapes s as a JSON string literal, quotes included.
std::string quote(std::string_view s);

}  // namespace pollmux::json
