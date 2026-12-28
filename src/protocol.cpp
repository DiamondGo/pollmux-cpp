#include "pollmux/protocol.hpp"

#include <algorithm>

#include "pollmux/error.hpp"

namespace pollmux {

namespace {

void put_u32(Bytes& out, std::uint32_t v) {
  for (int s = 24; s >= 0; s -= 8) out.push_back(static_cast<std::uint8_t>(v >> s));
}

void put_u64(Bytes& out, std::uint64_t v) {
  for (int s = 56; s >= 0; s -= 8) out.push_back(static_cast<std::uint8_t>(v >> s));
}

std::uint32_t get_u32(const std::uint8_t* p) {
  return (std::uint32_t(p[0]) << 24) | (std::uint32_t(p[1]) << 16) | (std::uint32_t(p[2]) << 8) | p[3];
}

std::uint64_t get_u64(const std::uint8_t* p) {
  std::uint64_t v = 0;
  for (int i = 0; i < 8; ++i) v = (v << 8) | p[i];
  return v;
}

bool has_offset(std::uint8_t kind) { return kind == kFrameAck || kind == kFrameSeqData; }

std::uint64_t payload_bound(std::uint8_t kind, std::uint64_t max_payload) {
  switch (kind) {
    case kFrameHeartbeat:
    case kFrameEnd:
    case kFrameGone: return 0;
    case kFrameAck: return kOffsetLen;
    case kFrameSeqData: return max_payload + kOffsetLen;
    default: return max_payload;
  }
}

Frame parse_payload(std::uint8_t kind, ByteView payload) {
  if (!has_offset(kind)) return Frame::of(kind, payload);
  if (payload.size() < kOffsetLen)
    throw Error(ErrorKind::protocol, "frame type " + std::to_string(kind) + " shorter than its offset");
  std::uint64_t off = get_u64(payload.data());
  if (kind == kFrameAck) {
    if (payload.size() != kOffsetLen) throw Error(ErrorKind::protocol, "ack frame payload must be 8 bytes");
    return Frame::ack(off);
  }
  return Frame::seq_data(off, payload.subspan(kOffsetLen));
}

bool is_ws_type(std::uint8_t kind) {
  return kind == kFrameData || kind == kFrameHeartbeat || kind == kFrameAck || kind == kFrameSeqData;
}

bool iequals(std::string_view a, std::string_view b) {
  return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin(), [](char x, char y) {
           auto lower = [](char c) { return c >= 'A' && c <= 'Z' ? static_cast<char>(c + 32) : c; };
           return lower(x) == lower(y);
         });
}

}  // namespace

void append_frame(Bytes& out, std::uint8_t kind, std::uint64_t offset, ByteView data) {
  std::size_t len = data.size() + (has_offset(kind) ? kOffsetLen : 0);
  out.reserve(out.size() + kFrameHeaderLen + len);
  out.push_back(kind);
  put_u32(out, static_cast<std::uint32_t>(len));
  if (has_offset(kind)) put_u64(out, offset);
  out.insert(out.end(), data.begin(), data.end());
}

Bytes encode_frame(const Frame& f) {
  Bytes out;
  append_frame(out, f.kind, f.offset, f.kind == kFrameAck ? ByteView{} : ByteView(f.data));
  return out;
}

std::vector<Frame> FrameDecoder::feed(ByteView data) {
  buf_.insert(buf_.end(), data.begin(), data.end());
  std::vector<Frame> frames;
  std::size_t pos = 0;
  try {
    while (buf_.size() - pos >= kFrameHeaderLen) {
      std::uint8_t kind = buf_[pos];
      std::uint32_t n = get_u32(&buf_[pos + 1]);
      if (n > payload_bound(kind, max_payload_)) {
        throw Error(ErrorKind::frame_too_large,
                    "frame type " + std::to_string(kind) + " length " + std::to_string(n) + " exceeds its bound");
      }
      std::size_t end = pos + kFrameHeaderLen + n;
      if (buf_.size() < end) break;
      frames.push_back(parse_payload(kind, ByteView(buf_).subspan(pos + kFrameHeaderLen, n)));
      pos = end;
    }
  } catch (...) {
    buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(pos));
    throw;
  }
  buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(pos));
  return frames;
}

Bytes encode_ws_message(const Frame& f) {
  if (!is_ws_type(f.kind))
    throw Error(ErrorKind::protocol, "frame type " + std::to_string(f.kind) + " is not used on WebSocket");
  Bytes out;
  out.push_back(f.kind);
  if (has_offset(f.kind)) put_u64(out, f.offset);
  if (f.kind != kFrameAck) out.insert(out.end(), f.data.begin(), f.data.end());
  return out;
}

Frame decode_ws_message(ByteView msg) {
  if (msg.empty()) throw Error(ErrorKind::protocol, "empty WebSocket message");
  if (!is_ws_type(msg[0]))
    throw Error(ErrorKind::protocol, "WebSocket message type " + std::to_string(msg[0]) + " not allowed");
  return parse_payload(msg[0], msg.subspan(1));
}

Limits Limits::from_json(const json::Value& v) {
  Limits l;
  l.max_send_bytes = v.u64("max_send_bytes");
  l.poll_timeout_ms = v.u64("poll_timeout_ms");
  l.session_timeout_ms = v.u64("session_timeout_ms");
  l.poll_buffer_bytes = v.u64("poll_buffer_bytes");
  l.heartbeat_interval_ms = v.u64("heartbeat_interval_ms");
  l.stream_max_duration_ms = v.u64("stream_max_duration_ms");
  l.resume_grace_ms = v.u64("resume_grace_ms");
  return l;
}

json::Value Limits::to_json() const {
  json::Value v;
  v.set("max_send_bytes", max_send_bytes);
  v.set("poll_timeout_ms", poll_timeout_ms);
  v.set("session_timeout_ms", session_timeout_ms);
  v.set("poll_buffer_bytes", poll_buffer_bytes);
  if (heartbeat_interval_ms) v.set("heartbeat_interval_ms", heartbeat_interval_ms);
  if (stream_max_duration_ms) v.set("stream_max_duration_ms", stream_max_duration_ms);
  if (resume_grace_ms) v.set("resume_grace_ms", resume_grace_ms);
  return v;
}

std::string ConnectRequest::to_json() const {
  json::Value v;
  v.set("protocol_version", protocol_version);
  if (!meta.empty()) {
    json::Value m = json::Object{};
    for (auto& [k, val] : meta) m.set(k, val);
    v.set("meta", std::move(m));
  }
  if (prefer_stream_mode) v.set("prefer_stream_mode", true);
  if (prefer_stream_upload) v.set("prefer_stream_upload", true);
  if (prefer_websocket) v.set("prefer_websocket", true);
  if (prefer_resume) v.set("prefer_resume", true);
  if (batch_resume) v.set("batch_resume", true);
  if (poll_interval_ms) v.set("poll_interval_ms", poll_interval_ms);
  return v.dump();
}

std::optional<ConnectRequest> ConnectRequest::parse(std::string_view body) {
  ConnectRequest r;
  r.protocol_version = 0;
  auto doc = json::parse_first(body);
  if (!doc) return std::nullopt;
  if (doc->is_null()) return r;
  const json::Object* o = doc->as_object();
  if (!o) return std::nullopt;
  // Go's encoding/json: keys match case-insensitively, the last one wins,
  // null leaves a field alone, and a mistyped value is an error.
  for (auto& [key, v] : *o) {
    if (v.is_null()) continue;
    auto boolean = [&](bool& field) {
      auto b = v.as_bool();
      if (!b) return false;
      field = *b;
      return true;
    };
    bool ok = true;
    if (iequals(key, "protocol_version")) {
      auto i = v.as_int64();
      ok = i.has_value();
      if (ok) r.protocol_version = *i;
    } else if (iequals(key, "meta")) {
      const json::Object* m = v.as_object();
      ok = m != nullptr;
      if (ok) {
        r.meta.clear();
        for (auto& [mk, mv] : *m) {
          if (mv.is_null()) {
            r.meta[mk] = "";
            continue;
          }
          const std::string* s = mv.as_string();
          if (!s) return std::nullopt;
          r.meta[mk] = *s;
        }
      }
    } else if (iequals(key, "prefer_stream_mode")) {
      ok = boolean(r.prefer_stream_mode);
    } else if (iequals(key, "prefer_stream_upload")) {
      ok = boolean(r.prefer_stream_upload);
    } else if (iequals(key, "prefer_websocket")) {
      ok = boolean(r.prefer_websocket);
    } else if (iequals(key, "prefer_resume")) {
      ok = boolean(r.prefer_resume);
    } else if (iequals(key, "batch_resume")) {
      ok = boolean(r.batch_resume);
    } else if (iequals(key, "poll_interval_ms")) {
      auto i = v.as_int64();
      ok = i.has_value();
      if (ok) r.poll_interval_ms = *i > 0 ? static_cast<std::uint64_t>(*i) : 0;
    }
    if (!ok) return std::nullopt;
  }
  return r;
}

ConnectResponse ConnectResponse::from_json(const json::Value& v) {
  if (!v.is_object()) throw Error(ErrorKind::protocol, "connect response is not a JSON object");
  ConnectResponse r;
  r.session_id = v.str("session_id");
  if (const json::Value* l = v.find("limits")) r.limits = Limits::from_json(*l);
  if (const json::Value* p = v.find("protocol_version")) r.protocol_version = p->as_int64().value_or(0);
  if (const json::Value* m = v.find("meta"); m && m->as_object()) {
    for (auto& [k, val] : *m->as_object()) r.meta[k] = val.as_string() ? *val.as_string() : val.dump();
  }
  r.poll_mode = v.str("poll_mode") == kPollModeStream ? std::string(kPollModeStream) : std::string(kPollModeBatch);
  r.upload_stream_mode = v.str("upload_stream_mode");
  r.transport = v.str("transport");
  r.resumable = v.flag("resumable");
  r.batch_resume = v.flag("batch_resume");
  return r;
}

std::string ConnectResponse::to_json() const {
  json::Value v;
  v.set("protocol_version", protocol_version);
  v.set("session_id", session_id);
  v.set("limits", limits.to_json());
  if (!meta.empty()) {
    json::Value m = json::Object{};
    for (auto& [k, val] : meta) m.set(k, val);
    v.set("meta", std::move(m));
  }
  if (!poll_mode.empty()) v.set("poll_mode", poll_mode);
  if (!upload_stream_mode.empty()) v.set("upload_stream_mode", upload_stream_mode);
  if (!transport.empty()) v.set("transport", transport);
  if (resumable) v.set("resumable", true);
  if (batch_resume) v.set("batch_resume", true);
  return v.dump();
}

void ConnectResponse::validate() const {
  if (session_id.empty()) throw Error(ErrorKind::protocol, "connect response has no session_id");
  if (protocol_version != 0 && protocol_version != kProtocolVersion)
    throw Error(ErrorKind::protocol_version, "server speaks protocol_version " + std::to_string(protocol_version));
  const Limits& l = limits;
  if (l.max_send_bytes == 0 || l.poll_timeout_ms == 0 || l.session_timeout_ms == 0)
    throw Error(ErrorKind::protocol, "invalid limits " + l.to_json().dump());
  if (websocket()) {
    if (l.heartbeat_interval_ms == 0)
      throw Error(ErrorKind::protocol, "websocket transport without heartbeat_interval_ms");
  } else if ((stream_download() || stream_upload()) && (l.heartbeat_interval_ms == 0 || l.stream_max_duration_ms == 0)) {
    throw Error(ErrorKind::protocol, "streamed direction without heartbeat/stream limits");
  }
  if (resumable) {
    if (l.resume_grace_ms == 0) throw Error(ErrorKind::protocol, "resumable session without resume_grace_ms");
    if (!websocket() && !(batch_resume || (stream_download() && stream_upload())))
      throw Error(ErrorKind::protocol, "resumable session over transports this client cannot resume");
  }
}

std::string ResumeRequest::to_json() const {
  json::Value v;
  v.set("protocol_version", protocol_version);
  v.set("recv_offset", recv_offset);
  return v.dump();
}

std::optional<ResumeRequest> ResumeRequest::parse(std::string_view body) {
  ResumeRequest r;
  r.protocol_version = 0;
  auto doc = json::parse_first(body);
  if (!doc) return std::nullopt;
  if (doc->is_null()) return r;
  const json::Object* o = doc->as_object();
  if (!o) return std::nullopt;
  for (auto& [key, v] : *o) {
    if (v.is_null()) continue;
    if (iequals(key, "protocol_version")) {
      auto i = v.as_int64();
      if (!i) return std::nullopt;
      r.protocol_version = *i;
    } else if (iequals(key, "recv_offset")) {
      auto u = v.as_uint64();
      if (!u) return std::nullopt;
      r.recv_offset = *u;
    }
  }
  return r;
}

std::string ResumeResponse::to_json() const {
  json::Value v;
  v.set("resumed", resumed);
  v.set("recv_offset", recv_offset);
  return v.dump();
}

ResumeResponse ResumeResponse::from_json(const json::Value& v) {
  const json::Value* resumed = v.find("resumed");
  if (!resumed || resumed->as_bool() != true) throw Error(ErrorKind::protocol, "resume response is not resumed");
  const json::Value* off = v.find("recv_offset");
  auto u = off ? off->as_uint64() : std::nullopt;
  if (!u) throw Error(ErrorKind::protocol, "resume response without recv_offset");
  ResumeResponse r;
  r.recv_offset = *u;
  return r;
}

std::optional<std::uint64_t> parse_offset_header(const std::vector<std::string_view>& values) {
  if (values.size() != 1) return std::nullopt;
  std::string_view s = values[0];
  if (s.empty()) return std::nullopt;
  std::uint64_t n = 0;
  for (char c : s) {
    if (c < '0' || c > '9') return std::nullopt;
    auto d = static_cast<std::uint64_t>(c - '0');
    if (n > (UINT64_MAX - d) / 10) return std::nullopt;
    n = n * 10 + d;
  }
  return n;
}

std::string error_body(std::string_view msg) {
  json::Value v;
  v.set("error", std::string(msg));
  return v.dump() + "\n";
}

}  // namespace pollmux
