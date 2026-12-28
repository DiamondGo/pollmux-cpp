#pragma once

// HTTP header fields, as servers hand them to application hooks.

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace pollmux {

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

}  // namespace pollmux
