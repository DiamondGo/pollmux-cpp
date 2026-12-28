#pragma once

// The server side of pollmux (conformance levels L0–L4): batch polls (§9),
// streamed download (§11) and upload with its probe (§12) — one switch,
// PollMode::stream, offers both streamed directions — WebSocket attachment
// (§13) and resumable sessions (§14), batch directions included.
//
// Each session reaches the application as a ServerSession, an AsyncStream,
// so a yamux::Session runs on it as on a client Conn.

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <asio/any_io_executor.hpp>
#include <asio/awaitable.hpp>
#include <asio/ip/tcp.hpp>

#include "pollmux/headers.hpp"
#include "pollmux/protocol.hpp"
#include "pollmux/stream.hpp"

namespace pollmux {

using Duration = std::chrono::steady_clock::duration;

inline constexpr Duration kDefaultPollTimeout = std::chrono::seconds(30);
inline constexpr Duration kDefaultSessionTimeout = std::chrono::seconds(60);
inline constexpr Duration kDefaultSweepInterval = std::chrono::seconds(5);
inline constexpr std::size_t kDefaultServerPollBufferBytes = 256 << 10;
inline constexpr std::size_t kDefaultMaxSendBytes = 1 << 20;
inline constexpr Duration kDefaultHeartbeatInterval = std::chrono::seconds(10);
inline constexpr Duration kDefaultStreamMaxDuration = std::chrono::seconds(45);
inline constexpr Duration kDefaultServerCoalesceWindow = std::chrono::milliseconds(2);
inline constexpr Duration kDefaultResumeGrace = std::chrono::seconds(30);
inline constexpr Duration kMaxResumeGrace = std::chrono::seconds(300);
inline constexpr std::size_t kDefaultMaxDetachedResumable = 1024;

/// Which download modes the server offers. stream offers streamed download
/// and streamed upload; the client still has to ask for each.
enum class PollMode { batch, stream };

/// Server limits, handed to clients at connect time (§7).
struct ServerConfig {
  PollMode poll_mode = PollMode::batch;
  Duration poll_timeout = kDefaultPollTimeout;
  Duration session_timeout = kDefaultSessionTimeout;
  Duration sweep_interval = kDefaultSweepInterval;
  Duration coalesce_window = kDefaultServerCoalesceWindow;
  std::size_t poll_buffer_bytes = kDefaultServerPollBufferBytes;
  std::size_t max_send_bytes = kDefaultMaxSendBytes;
  Duration heartbeat_interval = kDefaultHeartbeatInterval;
  Duration stream_max_duration = kDefaultStreamMaxDuration;
  /// Offer WebSocket attachment (§13) to clients that ask.
  bool enable_websocket = false;
  /// Offer resumable sessions (§14) to clients that ask.
  bool enable_resume = false;
  /// How long a detached resumable session waits to be resumed; at most
  /// kMaxResumeGrace.
  Duration resume_grace = kDefaultResumeGrace;
  /// Unacknowledged bytes each direction retains for replay; beyond it the
  /// session stops being resumable. 0 means the default (16 MiB).
  std::size_t max_replay_bytes = 0;
  /// How many resumable sessions may wait detached at once; the sweeper
  /// evicts the longest-detached beyond it. 0 disables the cap.
  std::size_t max_detached_resumable = kDefaultMaxDetachedResumable;
  /// Logs one warning when either direction of a session buffers this many
  /// bytes. 0 disables it.
  std::size_t high_water_warn = 0;

  /// Throws Error (invalid_argument) for settings no runtime behaviour can
  /// make work.
  void check() const;
};

/// An authenticate rejection, answered with this status.
class StatusError : public std::runtime_error {
 public:
  StatusError(int status, const std::string& message) : std::runtime_error(message), status_(status) {}
  int status() const noexcept { return status_; }

 private:
  int status_;
};

/// Why the server ended a session.
enum class DisconnectReason { client_delete, evicted, server_close, protocol_violation };

class Server;

namespace detail {
struct SessionInner;
struct ServerInner;
}  // namespace detail

/// A handle on a session for the server and the application: identity,
/// state, and closing it. Cheap to copy. Use it on the server's executor.
class SessionHandle {
 public:
  const std::string& id() const;
  /// The client's meta merged with what authenticate returned.
  const Meta& meta() const;
  bool stream_download() const;
  bool stream_upload() const;
  /// Whether the session attaches over WebSocket.
  bool websocket() const;
  /// Whether the session negotiated resume and can still be resumed.
  bool resumable() const;
  /// When a detached resumable session's grace runs out; nullopt unless the
  /// session is resumable and has nothing attached.
  std::optional<std::chrono::steady_clock::time_point> resume_deadline() const;
  /// How many polls and transports are attached now.
  std::uint32_t poll_in_flight() const;
  /// The most bytes each direction ever buffered: (to server, to client).
  std::pair<std::size_t, std::size_t> hi_water() const;
  bool is_closed() const;
  /// Ends the session: parked and later polls answer 410 until the sweeper
  /// forgets it. No on_disconnect.
  void close() const;
  /// Resolves once the session has ended.
  asio::awaitable<void> closed() const;

  friend bool operator==(const SessionHandle& a, const SessionHandle& b) { return a.s_ == b.s_; }

 private:
  friend struct detail::ServerInner;
  friend class ServerSession;
  friend class Server;
  explicit SessionHandle(std::shared_ptr<detail::SessionInner> s) : s_(std::move(s)) {}
  std::shared_ptr<detail::SessionInner> s_;
};

/// One session seen from the application: an ordered byte stream. Reads
/// return 0 once the session has ended; close() or destroying it ends the
/// session after what was written has been queued for the client.
class ServerSession final : public AsyncStream {
 public:
  ServerSession(ServerSession&&) noexcept = default;
  ServerSession& operator=(ServerSession&&) noexcept;
  ~ServerSession() override;

  const std::string& id() const { return handle_.id(); }
  const Meta& meta() const { return handle_.meta(); }
  SessionHandle handle() const { return handle_; }

  asio::any_io_executor get_executor() const override;
  asio::awaitable<std::size_t> read(std::span<std::uint8_t> buf) override;
  asio::awaitable<void> write(ByteView data) override;
  asio::awaitable<void> close() override;

 private:
  friend struct detail::ServerInner;
  ServerSession(SessionHandle h, asio::any_io_executor ex) : handle_(std::move(h)), ex_(std::move(ex)) {}
  SessionHandle handle_;
  asio::any_io_executor ex_;
  bool live_ = true;
};

/// The application behind the server. Only on_connect is required. Hooks
/// run on the server's executor.
class Application {
 public:
  virtual ~Application() = default;

  /// Vets a connect. Throw StatusError to reject it with that status; the
  /// meta returned is merged over the client's, and wins.
  virtual asio::awaitable<Meta> authenticate(const Headers& headers, const ConnectRequest& request);

  /// Takes a new session. Runs after the session is registered and before
  /// the connect response is written, so a first poll racing it still
  /// finds the session. Throwing aborts the connect with 500.
  virtual asio::awaitable<void> on_connect(ServerSession session) = 0;

  /// Runs on every poll before any wait; must not block.
  virtual void on_poll(const SessionHandle& session, const Headers& headers);

  /// Runs when a poll ends without its response having been delivered: the
  /// client or a proxy dropped the connection.
  virtual void on_poll_dropped(const SessionHandle& session);

  /// Runs once when the server ends a session (DELETE, eviction,
  /// close_session); not when the application closes it.
  virtual void on_disconnect(const SessionHandle& session, DisconnectReason reason);
};

/// The pollmux endpoints, an HTTP/1.1 server for them, and the session
/// store behind them. Cheap to copy; copies share everything.
class Server {
 public:
  /// Throws Error (invalid_argument) for an invalid config.
  Server(asio::any_io_executor ex, ServerConfig config, std::shared_ptr<Application> app);

  /// Serves the endpoints under prefix ("/tunnel"; "" for none) on a new
  /// listener and starts the sweeper. Returns the bound endpoint.
  asio::ip::tcp::endpoint listen(const asio::ip::tcp::endpoint& endpoint, std::string prefix = "/tunnel");
  /// Stops listening, closes every HTTP connection and stops the sweeper.
  /// Sessions stay; close_all() ends them.
  void stop();

  const ServerConfig& config() const;
  std::optional<SessionHandle> get(std::string_view id) const;
  std::vector<SessionHandle> sessions() const;
  /// Removes and closes s, reporting reason to on_disconnect. Returns
  /// whether this call ended it.
  bool close_session(const SessionHandle& s, DisconnectReason reason) const;
  /// close_session, but only while nothing is attached and the session is
  /// not a detached resumable one still inside its grace.
  bool close_if_idle(const SessionHandle& s, DisconnectReason reason) const;
  /// Closes every session (reason server_close).
  void close_all() const;
  /// Evicts idle and expired sessions (§15.3); the sweeper calls it every
  /// sweep_interval.
  void sweep() const;

 private:
  std::shared_ptr<detail::ServerInner> s_;
};

}  // namespace pollmux
