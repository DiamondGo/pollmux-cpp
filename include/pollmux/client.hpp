#pragma once

// The client side of a pollmux session (PROTOCOL.md §5–§15).

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>

#include "pollmux/protocol.hpp"
#include "pollmux/stream.hpp"

namespace pollmux {

using Duration = std::chrono::steady_clock::duration;

inline constexpr std::string_view kDefaultPathPrefix = "/tunnel";
inline constexpr Duration kDefaultCoalesceWindow = std::chrono::milliseconds(2);
inline constexpr Duration kDefaultPollGrace = std::chrono::seconds(10);
inline constexpr Duration kDefaultSendTimeout = std::chrono::seconds(15);
inline constexpr Duration kDefaultDialTimeout = std::chrono::seconds(10);
inline constexpr Duration kDefaultDeleteTimeout = std::chrono::seconds(5);
inline constexpr Duration kDefaultUploadProbeTimeout = std::chrono::seconds(15);
inline constexpr std::uint64_t kDefaultMaxSendChunk = 512 << 10;
inline constexpr std::size_t kDefaultMaxReplayBytes = 16u << 20;

/// Whether to stream uploads when the server offers it (§12).
enum class UploadPreference {
  /// Probe the path once at connect time (§12.4) and stream only if it passes.
  automatic,
  /// Stream without probing.
  stream,
  /// Never stream uploads.
  batch,
};

/// "" or "auto", "stream", "batch"; nullopt otherwise.
std::optional<UploadPreference> parse_upload_preference(std::string_view s);

/// How a session ended.
enum class Ended {
  /// This side closed it (or destroyed the Conn).
  closed,
  /// For any other reason: the server closed it, or the transport failed
  /// and the session could not be resumed. Callers that reconnect should
  /// back off (§19).
  failed,
};

namespace detail {
struct ConnShared;
struct ConnStatusState;
}  // namespace detail

/// Watches whether and how a Conn's session has ended. Take one before
/// handing the Conn to something that owns it, such as a yamux session.
/// Use it on the Conn's executor.
class ConnStatus {
 public:
  std::optional<Ended> ended() const;
  bool transport_failed() const { return ended() == Ended::failed; }
  asio::awaitable<Ended> wait() const;

 private:
  friend class Conn;
  explicit ConnStatus(std::shared_ptr<detail::ConnStatusState> s) : s_(std::move(s)) {}
  std::shared_ptr<detail::ConnStatusState> s_;
};

class Conn;

/// Dials a pollmux server and returns a Conn.
///
/// The server's limits override anything here that would be more
/// aggressive than the server allows (§7).
class Connector {
 public:
  explicit Connector(std::string base_url) : base_url_(std::move(base_url)) {}

  Connector& path_prefix(std::string prefix);
  /// Sent as `Authorization: Bearer <token>` on every request.
  Connector& auth_token(std::string token);
  /// Adds an entry to the connect request's meta (§5.1).
  Connector& meta(std::string key, std::string value);
  /// Asks for streamed download (§11); the server decides.
  Connector& prefer_stream(bool prefer);
  /// Whether to ask for streamed upload (§12), and whether to probe first.
  Connector& upload_stream_preference(UploadPreference p);
  /// Bounds the UploadPreference::automatic probe; zero means the default.
  Connector& upload_probe_timeout(Duration d);
  /// Asks to attach over one WebSocket (§13) instead of HTTP requests.
  Connector& prefer_websocket(bool prefer);
  /// Asks for a resumable session (§14).
  Connector& prefer_resume(bool prefer);
  /// Unacknowledged bytes a resumable connection retains for replay.
  Connector& max_replay_bytes(std::size_t n);
  /// Pause between batch download polls that returned no data.
  Connector& poll_interval(Duration d);
  /// Added to the server's poll timeout or heartbeat interval before a
  /// silent download is considered dead; zero means the default.
  Connector& poll_grace(Duration d);
  /// Bounds connect, batch uploads and the resume handshake.
  Connector& send_timeout(Duration d);
  /// Bounds connection setup and the WebSocket dial.
  Connector& dial_timeout(Duration d);
  /// How long to wait for more bytes before sending an upload (§9.2).
  Connector& coalesce_window(Duration d);
  /// Caps upload requests below the server's max_send_bytes.
  Connector& max_send_chunk(std::uint64_t n);
  Connector& danger_accept_invalid_certs(bool accept);
  /// Also trusts the certificates in this PEM file (a private CA), besides
  /// the system roots.
  Connector& ca_file(std::string path);
  /// Reported as X-Local-Health on download requests (§9.1).
  Connector& local_health(std::function<bool()> f);

  /// Connects on the calling coroutine's executor; the Conn and everything
  /// it runs stay on that executor. Throws Error.
  asio::awaitable<Conn> connect() const;

 private:
  friend struct detail::ConnShared;
  friend class Conn;

  std::string url(std::string_view path) const;

  std::string base_url_;
  std::string path_prefix_{kDefaultPathPrefix};
  std::optional<std::string> auth_token_;
  Meta meta_;
  bool prefer_stream_ = false;
  UploadPreference upload_preference_ = UploadPreference::automatic;
  Duration upload_probe_timeout_ = kDefaultUploadProbeTimeout;
  bool prefer_websocket_ = false;
  bool prefer_resume_ = false;
  std::size_t max_replay_bytes_ = kDefaultMaxReplayBytes;
  Duration poll_interval_ = Duration::zero();
  Duration poll_grace_ = kDefaultPollGrace;
  Duration send_timeout_ = kDefaultSendTimeout;
  Duration dial_timeout_ = kDefaultDialTimeout;
  Duration coalesce_window_ = kDefaultCoalesceWindow;
  std::uint64_t max_send_chunk_ = 0;
  bool accept_invalid_certs_ = false;
  std::string ca_file_;
  std::function<bool()> local_health_;
};

/// A pollmux session seen from the client: an ordered byte stream.
///
/// Reads return 0 once the session has ended. pollmux has no half-close,
/// so close() ends the whole session (after flushing what was written) and
/// DELETEs it (§15.1). Destroying a Conn does the same in the background.
/// A resumable session's reads and writes simply wait out a resume.
class Conn final : public AsyncStream {
 public:
  Conn(Conn&&) noexcept;
  Conn& operator=(Conn&&) noexcept;
  ~Conn() override;

  const std::string& session_id() const;
  const Limits& limits() const;
  const Meta& meta() const;
  /// The server's connect response, with what was negotiated.
  const ConnectResponse& response() const;
  /// Whether uploads are streamed: negotiated, and the probe (if any) passed.
  bool upload_streamed() const;
  /// Whether the session negotiated resume.
  bool resumable() const;
  /// "websocket", or the download and upload modes, e.g. "stream/batch".
  std::string transport() const;
  ConnStatus status() const;
  bool is_closed() const;

  asio::any_io_executor get_executor() const override;
  asio::awaitable<std::size_t> read(std::span<std::uint8_t> buf) override;
  asio::awaitable<void> write(ByteView data) override;
  /// Ends the session: flushes, stops the transport and DELETEs it.
  asio::awaitable<void> close() override;

 private:
  friend class Connector;
  explicit Conn(std::shared_ptr<detail::ConnShared> s) : s_(std::move(s)) {}
  std::shared_ptr<detail::ConnShared> s_;
};

}  // namespace pollmux
