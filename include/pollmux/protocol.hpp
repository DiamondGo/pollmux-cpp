#pragma once

// Wire-level definitions of the pollmux protocol (pollmux-spec PROTOCOL.md).

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "pollmux/json.hpp"

namespace pollmux {

using Bytes = std::vector<std::uint8_t>;
using ByteView = std::span<const std::uint8_t>;
using Meta = std::map<std::string, std::string>;

inline constexpr std::int64_t kProtocolVersion = 1;

inline constexpr std::string_view kHeaderSendOnly = "X-Send-Only";
inline constexpr std::string_view kHeaderReceiveOnly = "X-Receive-Only";
inline constexpr std::string_view kHeaderSendStream = "X-Send-Stream";
inline constexpr std::string_view kHeaderSendStreamProbe = "X-Send-Stream-Probe";
inline constexpr std::string_view kHeaderLocalHealth = "X-Local-Health";
inline constexpr std::string_view kHeaderSendOffset = "X-Send-Offset";
inline constexpr std::string_view kHeaderRecvOffset = "X-Recv-Offset";

inline constexpr std::string_view kPollModeBatch = "batch";
inline constexpr std::string_view kPollModeStream = "stream";
inline constexpr std::string_view kTransportWebSocket = "websocket";

inline constexpr std::uint64_t kDefaultPollBufferBytes = 256 << 10;

inline constexpr std::uint8_t kFrameData = 0x01;
inline constexpr std::uint8_t kFrameHeartbeat = 0x02;
inline constexpr std::uint8_t kFrameEnd = 0x03;
inline constexpr std::uint8_t kFrameGone = 0x04;
inline constexpr std::uint8_t kFrameAck = 0x05;
inline constexpr std::uint8_t kFrameSeqData = 0x06;

inline constexpr std::size_t kFrameHeaderLen = 5;
inline constexpr std::size_t kOffsetLen = 8;

/// A stream frame (§10) or WebSocket message (§13.2). offset is meaningful
/// for Ack and SeqData only.
struct Frame {
  std::uint8_t kind = 0;
  Bytes data;
  std::uint64_t offset = 0;

  static Frame of(std::uint8_t kind, ByteView data = {}) { return Frame{kind, Bytes(data.begin(), data.end()), 0}; }
  static Frame ack(std::uint64_t off) { return Frame{kFrameAck, {}, off}; }
  static Frame seq_data(std::uint64_t off, ByteView data) {
    return Frame{kFrameSeqData, Bytes(data.begin(), data.end()), off};
  }

  friend bool operator==(const Frame&, const Frame&) = default;
};

/// Encodes a stream frame (§10): type u8, length u32 BE, payload.
Bytes encode_frame(const Frame& f);
/// Appends the encoding of a frame to out.
void append_frame(Bytes& out, std::uint8_t kind, std::uint64_t offset, ByteView data);

/// Incremental decoder for a streamed body of frames. Lengths are checked
/// against max_payload as soon as a header is complete, before the payload
/// is buffered.
class FrameDecoder {
 public:
  explicit FrameDecoder(std::uint64_t max_payload) : max_payload_(max_payload) {}

  /// Appends data and returns the frames it completes. Throws Error
  /// (frame_too_large or protocol) on an invalid frame.
  std::vector<Frame> feed(ByteView data);
  /// Whether the bytes fed so far end exactly at a frame boundary.
  bool at_boundary() const { return buf_.empty(); }

 private:
  std::uint64_t max_payload_;
  Bytes buf_;
};

/// Encodes a binary WebSocket message (§13.2): type byte, then payload.
Bytes encode_ws_message(const Frame& f);
/// Decodes a binary WebSocket message; throws Error (protocol) if invalid.
Frame decode_ws_message(ByteView msg);

/// The server's limits (§7.1). Missing fields are zero.
struct Limits {
  std::uint64_t max_send_bytes = 0;
  std::uint64_t poll_timeout_ms = 0;
  std::uint64_t session_timeout_ms = 0;
  std::uint64_t poll_buffer_bytes = 0;
  std::uint64_t heartbeat_interval_ms = 0;
  std::uint64_t stream_max_duration_ms = 0;
  std::uint64_t resume_grace_ms = 0;

  static Limits from_json(const json::Value& v);
  json::Value to_json() const;
  friend bool operator==(const Limits&, const Limits&) = default;
};

/// The body of POST {prefix}/connect (§5.1).
struct ConnectRequest {
  std::int64_t protocol_version = kProtocolVersion;
  Meta meta;
  bool prefer_stream_mode = false;
  bool prefer_stream_upload = false;
  bool prefer_websocket = false;
  bool prefer_resume = false;
  bool batch_resume = false;
  std::uint64_t poll_interval_ms = 0;

  /// JSON in the reference client's field order, false/zero/empty omitted.
  std::string to_json() const;
  /// Parses a request body as the reference server does. nullopt for
  /// malformed JSON or mistyped fields (400); an empty body reads as {}.
  static std::optional<ConnectRequest> parse(std::string_view body);
};

/// A 200 response to POST {prefix}/connect (§5.3).
struct ConnectResponse {
  std::string session_id;
  Limits limits;
  std::int64_t protocol_version = 0;
  Meta meta;
  std::string poll_mode{kPollModeBatch};
  std::string upload_stream_mode;
  std::string transport;
  bool resumable = false;
  bool batch_resume = false;

  /// Throws Error (protocol) if v is not an object.
  static ConnectResponse from_json(const json::Value& v);
  std::string to_json() const;

  bool websocket() const { return transport == kTransportWebSocket; }
  bool stream_download() const { return !websocket() && poll_mode == kPollModeStream; }
  bool stream_upload() const { return !websocket() && upload_stream_mode == kPollModeStream; }
  std::uint64_t poll_buffer_bytes() const {
    return limits.poll_buffer_bytes ? limits.poll_buffer_bytes : kDefaultPollBufferBytes;
  }

  /// Client validation of a 200 connect response (§5.4, §7.2); throws Error.
  void validate() const;
};

/// The body of POST {prefix}/resume/{id} (§14.5).
struct ResumeRequest {
  std::int64_t protocol_version = kProtocolVersion;
  std::uint64_t recv_offset = 0;

  std::string to_json() const;
  /// As the reference server parses it: nullopt for malformed JSON or
  /// mistyped fields; an empty body reads as zeros.
  static std::optional<ResumeRequest> parse(std::string_view body);
};

/// A 200 response to a resume request (§14.5).
struct ResumeResponse {
  bool resumed = true;
  std::uint64_t recv_offset = 0;

  std::string to_json() const;
  /// Throws Error (protocol) unless resumed is true and recv_offset is an
  /// unsigned integer.
  static ResumeResponse from_json(const json::Value& v);
};

/// An X-Send-Offset / X-Recv-Offset value (§14.7): exactly one header made
/// of decimal digits that fits in 64 bits.
std::optional<std::uint64_t> parse_offset_header(const std::vector<std::string_view>& values);

/// A non-2xx body generated by pollmux: {"error": msg}.
std::string error_body(std::string_view msg);

}  // namespace pollmux
