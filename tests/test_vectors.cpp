// The pinned pollmux-spec vectors (spec/vectors) against this implementation.

#include "../src/reliable.hpp"
#include "check.hpp"
#include "pollmux/error.hpp"
#include "pollmux/protocol.hpp"
#include "vectors.hpp"

using namespace pollmux;
using vectors::cases;
using vectors::hex_field;

namespace {

Frame as_frame(const json::Value& c) {
  return Frame{static_cast<std::uint8_t>(c.u64("type")), hex_field(c, "data_hex"), c.u64("offset")};
}

}  // namespace

TEST_CASE(frame_encode) {
  for (auto& c : cases(vectors::load("frames.json"), "encode")) {
    CHECK_EQ_MSG(check::hex(encode_frame(as_frame(c))), c.str("hex"), c.str("name"));
  }
}

TEST_CASE(frame_decode) {
  for (auto& c : cases(vectors::load("frames.json"), "decode")) {
    FrameDecoder dec(c.u64("max_payload"));
    std::vector<Frame> frames;
    std::string end;
    for (std::uint8_t b : hex_field(c, "hex")) {
      try {
        for (auto& f : dec.feed(ByteView(&b, 1))) {
          frames.push_back(f);
          if (f.kind == kFrameEnd || f.kind == kFrameGone) end = "eof";
        }
      } catch (const Error& e) {
        CHECK_EQ_MSG(e.kind(), ErrorKind::frame_too_large, c.str("name") + ": " + e.what());
        end = "too_large";
      }
      if (!end.empty()) break;
    }
    if (end.empty()) end = dec.at_boundary() ? "eof" : "truncated";
    std::vector<Frame> want;
    for (auto& f : *c.find("frames")->as_array()) want.push_back(as_frame(f));
    CHECK_MSG(frames == want, c.str("name"));
    CHECK_EQ_MSG(end, c.str("end"), c.str("name"));
  }
}

TEST_CASE(control_frames_must_be_empty) {
  for (std::uint8_t kind : {kFrameHeartbeat, kFrameEnd, kFrameGone}) {
    FrameDecoder dec(1 << 20);
    const std::uint8_t body[] = {kind, 0, 0, 0, 1, 0};
    CHECK_THROWS_KIND(dec.feed(body), ErrorKind::frame_too_large);
  }
}

TEST_CASE(ws_messages) {
  for (auto& c : cases(vectors::load("ws_messages.json"), "cases")) {
    Bytes msg = hex_field(c, "hex");
    if (!c.flag("valid")) {
      CHECK_THROWS_KIND(decode_ws_message(msg), ErrorKind::protocol);
      continue;
    }
    Frame f = decode_ws_message(msg);
    CHECK_MSG(f == as_frame(c), c.str("name"));
    CHECK_EQ_MSG(encode_ws_message(f), msg, c.str("name"));
  }
}

// Every response the reference server produces passes client validation.
TEST_CASE(connect_responses_are_accepted) {
  int n = 0;
  for (auto& c : cases(vectors::load("connect.json"), "cases")) {
    const json::Value& resp = *c.find("response");
    if (resp.u64("status") != 200) continue;
    ++n;
    json::Value obj = json::Object{};
    for (auto& [k, v] : *resp.as_object())
      if (k != "status") obj.set(k, v);
    obj.set("protocol_version", 1);
    obj.set("session_id", "0123456789abcdef0123456789abcdef");
    ConnectResponse cr = ConnectResponse::from_json(obj);
    try {
      cr.validate();
    } catch (const Error& e) {
      check::fail(__FILE__, __LINE__, c.str("name") + ": " + e.what());
    }
    CHECK_EQ_MSG(cr.poll_mode, resp.str("poll_mode"), c.str("name"));
    Meta want;
    if (const json::Value* m = resp.find("meta"))
      for (auto& [k, v] : *m->as_object()) want[k] = *v.as_string();
    CHECK_MSG(cr.meta == want, c.str("name"));
  }
  CHECK(n > 0);
}

// Every request body the reference server answers without 400 parses.
TEST_CASE(connect_requests_parse) {
  for (auto& c : cases(vectors::load("connect.json"), "cases")) {
    if (c.find("response")->u64("status") == 400) continue;
    CHECK_MSG(ConnectRequest::parse(c.str("request_body")).has_value(), c.str("name"));
  }
}

TEST_CASE(reliable_recv) {
  for (auto& c : cases(vectors::load("reliable.json"), "recv")) {
    Bytes data = hex_field(c, "data_hex");
    auto r = detail::check_recv(c.u64("recv_offset"), c.u64("off"), data.size());
    std::string result = r.result == detail::RecvResult::deliver     ? "deliver"
                         : r.result == detail::RecvResult::duplicate ? "duplicate"
                                                                     : "gap";
    CHECK_EQ_MSG(result, c.str("result"), c.str("name"));
    if (r.result != detail::RecvResult::deliver) continue;
    Bytes delivered(data.begin() + static_cast<std::ptrdiff_t>(r.skip), data.end());
    CHECK_EQ_MSG(delivered, hex_field(c, "delivered_hex"), c.str("name"));
    CHECK_EQ_MSG(c.u64("recv_offset") + delivered.size(), c.u64("new_recv_offset"), c.str("name"));
  }
}

TEST_CASE(reliable_ack) {
  for (auto& c : cases(vectors::load("reliable.json"), "ack")) {
    auto r = detail::check_ack(c.u64("acked_offset"), c.u64("send_offset"), c.u64("ack"));
    std::string result = r == detail::AckResult::advance ? "advance" : r == detail::AckResult::ignore ? "ignore" : "bad_ack";
    CHECK_EQ_MSG(result, c.str("result"), c.str("name"));
    if (r == detail::AckResult::advance) CHECK_EQ_MSG(c.u64("ack"), c.u64("new_acked_offset"), c.str("name"));
    if (r == detail::AckResult::ignore) CHECK_EQ_MSG(c.u64("acked_offset"), c.u64("new_acked_offset"), c.str("name"));
  }
}

TEST_CASE(reliable_resume_range) {
  for (auto& c : cases(vectors::load("reliable.json"), "resume_range")) {
    CHECK_EQ_MSG(detail::check_resume(c.u64("acked_offset"), c.u64("send_offset"), c.u64("peer_recv")), c.flag("accept"),
                 c.str("name"));
  }
}

TEST_CASE(reliable_offset_header) {
  for (auto& c : cases(vectors::load("reliable.json"), "offset_header")) {
    std::vector<std::string> owned;
    for (auto& v : *c.find("values")->as_array()) owned.push_back(*v.as_string());
    std::vector<std::string_view> values(owned.begin(), owned.end());
    auto got = parse_offset_header(values);
    CHECK_EQ_MSG(got.has_value(), c.flag("valid"), c.str("name"));
    if (got && c.find("value")) CHECK_EQ_MSG(*got, c.u64("value"), c.str("name"));
  }
}

TEST_CASE(reliable_resume_messages) {
  for (auto& c : cases(vectors::load("reliable.json"), "resume_messages")) {
    const json::Value& want = *c.find("json");
    if (c.str("kind") == "resume_request") {
      auto r = ResumeRequest::parse(want.dump());
      REQUIRE(r.has_value());
      CHECK_EQ_MSG(r->protocol_version, static_cast<std::int64_t>(want.u64("protocol_version")), c.str("name"));
      CHECK_EQ_MSG(*json::parse(r->to_json()) == want, true, c.str("name"));
    } else {
      ResumeResponse r = ResumeResponse::from_json(want);
      CHECK_EQ_MSG(*json::parse(r.to_json()) == want, true, c.str("name"));
    }
  }
}
