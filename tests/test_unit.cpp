#include <chrono>
#include <set>
#include <string>

#include "../src/base64.hpp"
#include "../src/pipe.hpp"
#include "../src/random.hpp"
#include "../src/reliable.hpp"
#include "../src/sha1.hpp"
#include "check.hpp"
#include "pollmux/json.hpp"
#include "pollmux/protocol.hpp"

using namespace pollmux;
using namespace std::chrono_literals;

namespace {

Bytes bytes(std::string_view s) { return Bytes(s.begin(), s.end()); }

}  // namespace

TEST_CASE(json_round_trip) {
  auto v = json::parse(R"({"a":1,"b":[true,false,null],"c":"x\u00e9\ud83d\ude00\n","d":-2.5,"e":18446744073709551615})");
  REQUIRE(v.has_value());
  CHECK_EQ(v->u64("a"), 1u);
  CHECK_EQ(*v->find("c")->as_string(), std::string("x\xc3\xa9\xf0\x9f\x98\x80\n"));
  CHECK_EQ(v->u64("e"), UINT64_MAX);
  CHECK_EQ(*v->find("d")->as_double(), -2.5);
  auto again = json::parse(v->dump());
  REQUIRE(again.has_value());
  CHECK(*again == *v);
}

TEST_CASE(json_rejects_invalid) {
  for (const char* bad : {"", "{", "[1,]", "{\"a\":}", "01", "1.", "\"\x01\"", "{} x", "nul", "[1 2]", "\"\\x\""})
    CHECK_MSG(!json::parse(bad).has_value(), bad);
  CHECK(!json::parse(std::string(600, '[') + std::string(600, ']')).has_value());
}

TEST_CASE(json_parse_first) {
  CHECK(json::parse_first("  ")->is_null());
  CHECK(json::parse_first("{\"a\":1} trailing")->is_object());
  CHECK(!json::parse_first("{").has_value());
}

TEST_CASE(json_integers) {
  json::Value big(std::uint64_t{1} << 63);
  CHECK(!big.as_int64().has_value());
  CHECK_EQ(*big.as_uint64(), std::uint64_t{1} << 63);
  json::Value neg(-1);
  CHECK(!neg.as_uint64().has_value());
  CHECK(!json::parse("1.5")->as_int64().has_value());
  CHECK(!json::parse("1e3")->as_uint64().has_value());
  json::Value sz(std::size_t{7});
  CHECK_EQ(sz.dump(), std::string("7"));
}

TEST_CASE(base64_rfc4648) {
  const char* in[] = {"", "f", "fo", "foo", "foob", "fooba", "foobar"};
  const char* out[] = {"", "Zg==", "Zm8=", "Zm9v", "Zm9vYg==", "Zm9vYmE=", "Zm9vYmFy"};
  for (int i = 0; i < 7; ++i) {
    CHECK_EQ(detail::base64_encode(bytes(in[i])), std::string(out[i]));
    CHECK_EQ(*detail::base64_decode(out[i]), bytes(in[i]));
  }
  CHECK(!detail::base64_decode("Zm9").has_value());
  CHECK(!detail::base64_decode("Zm9!").has_value());
}

TEST_CASE(sha1_known_answers) {
  CHECK_EQ(detail::hex_encode(detail::sha1(bytes("abc"))), std::string("a9993e364706816aba3e25717850c26c9cd0d89d"));
  CHECK_EQ(detail::hex_encode(detail::sha1({})), std::string("da39a3ee5e6b4b0d3255bfef95601890afd80709"));
  CHECK_EQ(detail::hex_encode(detail::sha1(bytes("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"))),
           std::string("84983e441c3bd26ebaae4aa1f95129e5e54670f1"));
  Bytes million(1000000, 'a');
  CHECK_EQ(detail::hex_encode(detail::sha1(million)), std::string("34aa973cd4c4daa4f61eeb2bdbad27316534016f"));
  // RFC 6455 §1.3
  auto accept = detail::sha1(bytes("dGhlIHNhbXBsZSBub25jZQ==258EAFA5-E914-47DA-95CA-C5AB0DC85B11"));
  CHECK_EQ(detail::base64_encode(accept), std::string("s3pPLMBiTxaQ9kYGzzhZRbK+xOo="));
}

TEST_CASE(random_session_ids) {
  std::set<std::string> seen;
  for (int i = 0; i < 100; ++i) {
    std::string id = detail::random_session_id();
    CHECK_EQ(id.size(), 32u);
    CHECK_EQ(id.find_first_not_of("0123456789abcdef"), std::string::npos);
    seen.insert(id);
  }
  CHECK_EQ(seen.size(), 100u);
}

TEST_CASE(byte_queue) {
  detail::ByteQueue q;
  q.push(bytes("hello"));
  q.push(bytes(" world"));
  CHECK_EQ(q.take(3), bytes("hel"));
  CHECK_EQ(q.peek(1, 3), bytes("o w"));
  q.drop(2);
  CHECK_EQ(q.take(100), bytes(" world"));
  CHECK(q.empty());
}

TEST_CASE(connect_request_parse) {
  auto r = ConnectRequest::parse(R"({"Protocol_Version":1,"prefer_resume":true,"PREFER_RESUME":false} junk)");
  REQUIRE(r.has_value());
  CHECK_EQ(r->protocol_version, 1);
  CHECK(!r->prefer_resume);
  CHECK_EQ(ConnectRequest::parse("")->protocol_version, 0);
  CHECK_EQ(ConnectRequest::parse("null")->protocol_version, 0);
  CHECK(!ConnectRequest::parse("[]").has_value());
  CHECK(!ConnectRequest::parse(R"({"prefer_resume":1})").has_value());
  CHECK(!ConnectRequest::parse(R"({"meta":{"a":1}})").has_value());
  CHECK_EQ(ConnectRequest::parse(R"({"poll_interval_ms":-5})")->poll_interval_ms, 0u);
  CHECK_EQ(ConnectRequest::parse(R"({"meta":{"a":null}})")->meta.at("a"), std::string());
}

TEST_CASE(resume_request_parse) {
  CHECK_EQ(ResumeRequest::parse("")->recv_offset, 0u);
  auto r = ResumeRequest::parse(R"({"protocol_version":1,"recv_offset":7})");
  REQUIRE(r.has_value());
  CHECK_EQ(r->protocol_version, 1);
  CHECK_EQ(r->recv_offset, 7u);
  CHECK(!ResumeRequest::parse("{").has_value());
  CHECK(!ResumeRequest::parse(R"({"protocol_version":1,"recv_offset":-1})").has_value());
  CHECK(!ResumeRequest::parse(R"({"protocol_version":1,"recv_offset":1.5})").has_value());
}

TEST_CASE(offset_headers) {
  using V = std::vector<std::string_view>;
  CHECK(!parse_offset_header(V{}).has_value());
  CHECK_EQ(*parse_offset_header(V{"42"}), 42u);
  for (auto bad : {"+1", "-1", "", "1.0", "18446744073709551616", " 1"}) CHECK_MSG(!parse_offset_header(V{bad}), bad);
  CHECK(!parse_offset_header(V{"1", "1"}).has_value());
}

TEST_CASE(pipe_interrupt_and_coalesce) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    detail::Pipe p(ex);
    p.interrupt();
    CHECK(co_await p.wait_available(10, 1s, 2ms) == detail::Wait::interrupted);
    CHECK(co_await p.wait_available(10, 20ms, 2ms) == detail::Wait::timeout);
    p.write(bytes("abc"));
    p.interrupt();
    CHECK(co_await p.wait_available(10, 1s, 2ms) == detail::Wait::interrupted);
    CHECK(co_await p.wait_available(10, 1s, 2ms) == detail::Wait::ready);
    CHECK_EQ(p.take(2), bytes("ab"));
    p.close();
    CHECK(co_await p.read_available(10, 1s, 0ms) == std::optional<Bytes>(bytes("c")));
    CHECK(co_await p.read_available(10, 1s, 0ms) == std::nullopt);
    CHECK(!p.write(bytes("x")));
  });
}

TEST_CASE(pipe_wakes_reader) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto p = std::make_shared<detail::Pipe>(ex);
    asio::steady_timer t(ex, 10ms);
    t.async_wait([p](std::error_code) { p->write(bytes("late")); });
    auto start = detail::Clock::now();
    CHECK_EQ(co_await p->read(100), bytes("late"));
    CHECK(detail::Clock::now() - start < 1s);
  });
}

namespace {
constexpr auto T = 50ms;
std::unique_ptr<detail::Reliable> pair(asio::any_io_executor ex) {
  return std::make_unique<detail::Reliable>(std::make_shared<detail::Pipe>(ex), std::make_shared<detail::Pipe>(ex), 100);
}
bool is_data(const detail::Next& n, std::uint64_t off, std::string_view s) {
  return n.kind == detail::Next::data && n.offset == off && n.bytes == bytes(s);
}
}  // namespace

TEST_CASE(reliable_replay_ack_and_resume) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto r = pair(ex);
    r->out->write(bytes("hello world"));
    CHECK(is_data(co_await r->next_out(5, T, T), 0, "hello"));
    CHECK(is_data(co_await r->next_out(100, T, T), 5, " world"));
    CHECK((co_await r->next_out(100, T, T)).kind == detail::Next::timeout);
    CHECK(r->ack(3) == detail::RelError::ok);
    CHECK_EQ(r->unacked(), 8u);
    CHECK(!r->resume_out(2));
    CHECK(r->resume_out(6));
    CHECK(is_data(co_await r->next_out(100, T, T), 6, "world"));
    r->rewind_to_acked();
    CHECK(is_data(co_await r->next_out(2, T, T), 6, "wo"));
    CHECK(r->ack(12) == detail::RelError::bad_ack);
    CHECK(r->is_broken());
    CHECK(!r->resume_out(11));
  });
}

TEST_CASE(reliable_receive_dedup_gap_and_acks) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto r = pair(ex);
    CHECK(r->recv_in(0, bytes("abc")) == detail::RelError::ok);
    CHECK(r->recv_in(1, bytes("bcde")) == detail::RelError::ok);
    CHECK(r->recv_in(0, bytes("ab")) == detail::RelError::ok);
    CHECK_EQ(r->inp->take(100), bytes("abcde"));
    CHECK(r->take_ack() == std::optional<std::uint64_t>(5));
    CHECK(r->take_ack() == std::nullopt);
    r->reset_ack();
    CHECK(r->take_ack() == std::optional<std::uint64_t>(5));
    CHECK(r->recv_in(9, bytes("x")) == detail::RelError::gap);
    CHECK(r->is_broken());
    co_return;
  });
}

TEST_CASE(reliable_overflow_breaks_and_kick_stops_sender) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto r = pair(ex);
    r->out->write(Bytes(150, 7));
    auto n = co_await r->next_out(200, T, T);
    CHECK(n.kind == detail::Next::data && n.offset == 0);
    CHECK(r->is_broken());
    CHECK_EQ(r->unacked(), 0u);
    detail::Attachment att(ex);
    att.kick();
    r->out->write(bytes("z"));
    CHECK((co_await r->next_out(10, T, T, &att)).kind == detail::Next::kicked);
    CHECK_EQ(r->out->take(10), bytes("z"));
  });
}

TEST_CASE(reliable_kick_wakes_waiting_sender) {
  check::run_async([](asio::any_io_executor ex) -> asio::awaitable<void> {
    auto r = pair(ex);
    auto att = std::make_shared<detail::Attachment>(ex);
    asio::steady_timer t(ex, 10ms);
    t.async_wait([att](std::error_code) { att->kick(); });
    auto start = detail::Clock::now();
    CHECK((co_await r->next_out(10, 5s, T, att.get())).kind == detail::Next::kicked);
    CHECK(detail::Clock::now() - start < 1s);
  });
}
