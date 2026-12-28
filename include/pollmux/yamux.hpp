#pragma once

// yamux, compatible with hashicorp/yamux v0.1.2 as pollmux runs it.
//
// Implements the wire format of hashicorp/yamux's spec.md within the
// constraints of pollmux-spec YAMUX_PROFILE.md: both opening and accepting
// streams, 256 KiB fixed windows returned at half, half-close, RST, Ping
// replies (never Pings of its own) and GoAway.
//
// A Session and its Streams must be used from coroutines on the
// transport's executor.

#include <array>
#include <concepts>
#include <cstdint>
#include <memory>
#include <utility>

#include "pollmux/stream.hpp"

namespace pollmux::yamux {

inline constexpr std::uint8_t kVersion = 0;

inline constexpr std::uint8_t kTypeData = 0x0;
inline constexpr std::uint8_t kTypeWindowUpdate = 0x1;
inline constexpr std::uint8_t kTypePing = 0x2;
inline constexpr std::uint8_t kTypeGoAway = 0x3;

inline constexpr std::uint16_t kFlagSyn = 0x1;
inline constexpr std::uint16_t kFlagAck = 0x2;
inline constexpr std::uint16_t kFlagFin = 0x4;
inline constexpr std::uint16_t kFlagRst = 0x8;

inline constexpr std::uint32_t kGoAwayNormal = 0;
inline constexpr std::uint32_t kGoAwayProtocolError = 1;
inline constexpr std::uint32_t kGoAwayInternalError = 2;

inline constexpr std::size_t kHeaderLen = 12;
inline constexpr std::uint32_t kWindow = 256u << 10;
inline constexpr std::size_t kAcceptBacklog = 256;
inline constexpr std::size_t kMaxDataFrame = 64u << 10;

std::array<std::uint8_t, kHeaderLen> encode_header(std::uint8_t type, std::uint16_t flags, std::uint32_t stream_id,
                                                   std::uint32_t length);

namespace detail {
struct Core;
}

/// One yamux stream. close() is a half-close (FIN); reading continues until
/// the peer's FIN. Destroying a stream before close() resets it (RST);
/// destroying it after close() lets the peer finish, discarding what it
/// still sends.
class Stream final : public AsyncStream {
 public:
  Stream(Stream&& other) noexcept;
  Stream& operator=(Stream&& other) noexcept;
  ~Stream() override;

  std::uint32_t id() const { return id_; }

  asio::any_io_executor get_executor() const override;
  /// Throws Error (reset) once the stream is reset.
  asio::awaitable<std::size_t> read(std::span<std::uint8_t> buf) override;
  asio::awaitable<void> write(ByteView data) override;
  asio::awaitable<void> close() override;
  /// Aborts the stream in both directions (RST).
  void reset();

 private:
  friend struct detail::Core;
  friend class Session;
  Stream(std::shared_ptr<detail::Core> core, std::uint32_t id) : core_(std::move(core)), id_(id) {}
  void release();

  std::shared_ptr<detail::Core> core_;
  std::uint32_t id_ = 0;
};

/// A yamux session over a byte transport. A client session opens odd stream
/// IDs (the yamux client), a server session even ones; either may both open
/// and accept. Copies share the session; it closes when the last copy is
/// destroyed.
class Session {
 public:
  Session(std::shared_ptr<AsyncStream> io, bool client);

  /// The session for the end that opens streams (yamux client).
  static Session client(std::shared_ptr<AsyncStream> io) { return Session(std::move(io), true); }
  /// The session for the end that accepts streams (yamux server).
  static Session server(std::shared_ptr<AsyncStream> io) { return Session(std::move(io), false); }
  template <std::derived_from<AsyncStream> T>
  static Session client(T io) {
    return client(std::make_shared<T>(std::move(io)));
  }
  template <std::derived_from<AsyncStream> T>
  static Session server(T io) {
    return server(std::make_shared<T>(std::move(io)));
  }

  /// Throws Error (closed) if the session is closed or the peer sent GoAway.
  Stream open_stream();
  /// The next stream the peer opened; throws Error (closed) once the
  /// session has ended and no accepted stream is left.
  asio::awaitable<Stream> accept_stream();
  /// Tells the peer to open no more streams (GoAway normal).
  void go_away();
  /// Ends the session by shutting down the transport (no GoAway,
  /// YAMUX_PROFILE.md §2.6.1), after writing what is already queued.
  asio::awaitable<void> close();
  bool is_closed() const;
  /// Waits until the session has ended, for any reason.
  asio::awaitable<void> closed();

  asio::any_io_executor get_executor() const;

 private:
  struct Handle;
  std::shared_ptr<Handle> h_;
};

}  // namespace pollmux::yamux
