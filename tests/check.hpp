#pragma once

// A minimal test harness: TEST_CASE registers a function, CHECK* record
// failures and keep going, REQUIRE* stop the case. Run with an optional
// substring filter: `pollmux_tests frame`.

#include <cstdio>
#include <exception>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include <asio/co_spawn.hpp>
#include <asio/io_context.hpp>

#include "pollmux/error.hpp"
#include "pollmux/protocol.hpp"

namespace check {

struct Case {
  const char* name;
  void (*fn)();
};

inline std::vector<Case>& registry() {
  static std::vector<Case> r;
  return r;
}

inline int failures = 0;

struct Reg {
  Reg(const char* n, void (*f)()) { registry().push_back({n, f}); }
};

struct Abort {};

inline void fail(const char* file, int line, const std::string& msg) {
  ++failures;
  std::fprintf(stderr, "%s:%d: %s\n", file, line, msg.c_str());
}

inline std::string hex(pollmux::ByteView b) {
  static constexpr char k[] = "0123456789abcdef";
  std::string s;
  for (auto c : b) {
    s += k[c >> 4];
    s += k[c & 15];
  }
  return s;
}

template <typename T>
std::string show(const T& v) {
  if constexpr (std::is_same_v<T, pollmux::Bytes>) {
    return "[" + hex(v) + "]";
  } else if constexpr (std::is_same_v<T, std::uint8_t> || std::is_same_v<T, bool>) {
    return std::to_string(static_cast<int>(v));
  } else if constexpr (requires(std::ostream& os) { os << v; }) {
    std::ostringstream os;
    os << v;
    return os.str();
  } else {
    return "<value>";
  }
}

/// Runs a coroutine to completion on a fresh io_context.
template <typename F>
void run_async(F f) {
  asio::io_context io;
  std::exception_ptr ep;
  asio::co_spawn(io, f(io.get_executor()), [&](std::exception_ptr e) { ep = e; });
  io.run();
  if (ep) std::rethrow_exception(ep);
}

inline int run(int argc, char** argv) {
  std::string_view filter = argc > 1 ? argv[1] : "";
  int ran = 0;
  for (auto& c : registry()) {
    if (!filter.empty() && std::string_view(c.name).find(filter) == std::string_view::npos) continue;
    ++ran;
    int before = failures;
    try {
      c.fn();
    } catch (const Abort&) {
    } catch (const std::exception& e) {
      fail(c.name, 0, std::string("uncaught exception: ") + e.what());
    } catch (...) {
      fail(c.name, 0, "uncaught non-standard exception");
    }
    std::fprintf(stderr, "%s %s\n", failures == before ? "ok  " : "FAIL", c.name);
  }
  std::fprintf(stderr, "%d cases, %d failures\n", ran, failures);
  return failures == 0 && ran > 0 ? 0 : 1;
}

}  // namespace check

#define TEST_CASE(name)                                  \
  static void name();                                    \
  static const ::check::Reg name##_reg_(#name, &name);   \
  static void name()

#define CHECK_MSG(cond, ctx)                                                                    \
  do {                                                                                          \
    if (!(cond)) ::check::fail(__FILE__, __LINE__, std::string("CHECK(" #cond ") ") + (ctx));   \
  } while (0)

#define CHECK(cond) CHECK_MSG(cond, "")

#define CHECK_EQ_MSG(a, b, ctx)                                                                   \
  do {                                                                                            \
    const auto a_ = (a);                                                                          \
    const auto b_ = (b);                                                                          \
    if (!(a_ == b_))                                                                              \
      ::check::fail(__FILE__, __LINE__,                                                           \
                    std::string("CHECK_EQ(" #a ", " #b ") ") + (ctx) + ": " + ::check::show(a_) + \
                        " != " + ::check::show(b_));                                              \
  } while (0)

#define CHECK_EQ(a, b) CHECK_EQ_MSG(a, b, "")

#define REQUIRE(cond)                                              \
  do {                                                             \
    if (!(cond)) {                                                 \
      ::check::fail(__FILE__, __LINE__, "REQUIRE(" #cond ")");     \
      throw ::check::Abort{};                                      \
    }                                                              \
  } while (0)

#define CHECK_THROWS_KIND(expr, k)                                                                         \
  do {                                                                                                     \
    try {                                                                                                  \
      (void)(expr);                                                                                        \
      ::check::fail(__FILE__, __LINE__, "expected " #expr " to throw");                                   \
    } catch (const ::pollmux::Error& e_) {                                                                 \
      if (e_.kind() != (k)) ::check::fail(__FILE__, __LINE__, std::string("wrong error kind: ") + e_.what()); \
    }                                                                                                      \
  } while (0)
