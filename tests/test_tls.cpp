// https and wss end to end: the client through a TLS-terminating proxy to
// the server, with certificates made on the fly.

#ifdef POLLMUX_HAS_TLS

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>

#include <asio/detached.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/ssl.hpp>
#include <asio/write.hpp>

#include <openssl/pem.h>
#include <openssl/x509v3.h>

#include "check.hpp"
#include "pollmux/client.hpp"
#include "pollmux/server.hpp"

using namespace pollmux;
using namespace std::chrono_literals;

namespace {

struct Cert {
  std::string cert_pem;
  std::string key_pem;
};

std::string bio_string(BIO* b) {
  char* data = nullptr;
  long n = BIO_get_mem_data(b, &data);
  return std::string(data, static_cast<std::size_t>(n));
}

/// A self-signed P-256 certificate for localhost and 127.0.0.1.
Cert make_cert(long serial) {
  EVP_PKEY* key = nullptr;
  EVP_PKEY_CTX* pc = EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr);
  REQUIRE(pc && EVP_PKEY_keygen_init(pc) > 0);
  REQUIRE(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(pc, NID_X9_62_prime256v1) > 0);
  REQUIRE(EVP_PKEY_keygen(pc, &key) > 0);
  EVP_PKEY_CTX_free(pc);

  X509* x = X509_new();
  X509_set_version(x, 2);
  ASN1_INTEGER_set(X509_get_serialNumber(x), serial);
  X509_gmtime_adj(X509_getm_notBefore(x), -3600);
  X509_gmtime_adj(X509_getm_notAfter(x), 86400);
  X509_set_pubkey(x, key);
  X509_NAME* name = X509_get_subject_name(x);
  X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
  X509_set_issuer_name(x, name);
  X509V3_CTX v3;
  X509V3_set_ctx_nodb(&v3);
  X509V3_set_ctx(&v3, x, x, nullptr, nullptr, 0);
  for (auto [nid, value] : {std::pair{NID_subject_alt_name, "DNS:localhost,IP:127.0.0.1"},
                            std::pair{NID_basic_constraints, "critical,CA:TRUE"}}) {
    X509_EXTENSION* ext = X509V3_EXT_conf_nid(nullptr, &v3, nid, value);
    REQUIRE(ext);
    X509_add_ext(x, ext, -1);
    X509_EXTENSION_free(ext);
  }
  REQUIRE(X509_sign(x, key, EVP_sha256()) > 0);

  Cert c;
  BIO* b = BIO_new(BIO_s_mem());
  PEM_write_bio_X509(b, x);
  c.cert_pem = bio_string(b);
  BIO_free(b);
  b = BIO_new(BIO_s_mem());
  PEM_write_bio_PrivateKey(b, key, nullptr, nullptr, 0, nullptr, nullptr);
  c.key_pem = bio_string(b);
  BIO_free(b);
  X509_free(x);
  EVP_PKEY_free(key);
  return c;
}

/// Terminates TLS with cert and forwards the plaintext to a backend port.
class TlsProxy {
 public:
  TlsProxy(asio::any_io_executor ex, const Cert& cert, std::uint16_t backend)
      : ctx_(asio::ssl::context::tls_server), acc_(ex, {asio::ip::make_address("127.0.0.1"), 0}), backend_(backend) {
    ctx_.use_certificate_chain(asio::buffer(cert.cert_pem));
    ctx_.use_private_key(asio::buffer(cert.key_pem), asio::ssl::context::pem);
  }

  std::uint16_t port() const { return acc_.local_endpoint().port(); }

  asio::awaitable<void> run() {
    for (;;) {
      auto tls = std::make_shared<asio::ssl::stream<asio::ip::tcp::socket>>(
          co_await acc_.async_accept(asio::use_awaitable), ctx_);
      asio::co_spawn(acc_.get_executor(), serve(tls, backend_), asio::detached);
    }
  }

  void stop() {
    std::error_code ec;
    acc_.close(ec);
  }

 private:
  using Tls = asio::ssl::stream<asio::ip::tcp::socket>;

  static asio::awaitable<void> serve(std::shared_ptr<Tls> tls, std::uint16_t backend) {
    try {
      co_await tls->async_handshake(asio::ssl::stream_base::server, asio::use_awaitable);
      auto up = std::make_shared<asio::ip::tcp::socket>(tls->get_executor());
      co_await up->async_connect({asio::ip::make_address("127.0.0.1"), backend}, asio::use_awaitable);
      asio::co_spawn(tls->get_executor(), up_pump(tls, up), asio::detached);
      std::vector<std::uint8_t> buf(16 << 10);
      for (;;) {
        std::size_t n = co_await up->async_read_some(asio::buffer(buf), asio::use_awaitable);
        co_await asio::async_write(*tls, asio::buffer(buf.data(), n), asio::use_awaitable);
      }
    } catch (const std::exception&) {
    }
    std::error_code ec;
    tls->lowest_layer().close(ec);
  }

  static asio::awaitable<void> up_pump(std::shared_ptr<Tls> tls, std::shared_ptr<asio::ip::tcp::socket> up) {
    std::vector<std::uint8_t> buf(16 << 10);
    try {
      for (;;) {
        std::size_t n = co_await tls->async_read_some(asio::buffer(buf), asio::use_awaitable);
        co_await asio::async_write(*up, asio::buffer(buf.data(), n), asio::use_awaitable);
      }
    } catch (const std::exception&) {
    }
    std::error_code ec;
    up->close(ec);
  }

  asio::ssl::context ctx_;
  asio::ip::tcp::acceptor acc_;
  std::uint16_t backend_;
};

asio::awaitable<void> echo(ServerSession s) {
  std::vector<std::uint8_t> buf(32 << 10);
  try {
    for (;;) {
      std::size_t n = co_await s.read(buf);
      if (n == 0) break;
      co_await s.write(ByteView(buf.data(), n));
    }
  } catch (const Error&) {
  }
}

class EchoApp final : public Application {
 public:
  asio::awaitable<void> on_connect(ServerSession s) override {
    auto ex = s.get_executor();
    asio::co_spawn(ex, echo(std::move(s)), asio::detached);
    co_return;
  }
};

asio::awaitable<void> round_trip(Connector c, std::size_t n) {
  auto conn = co_await c.connect();
  Bytes data(n);
  for (std::size_t i = 0; i < n; ++i) data[i] = static_cast<std::uint8_t>(i * 7 + (i >> 8));
  check::Tasks writer;
  writer.spawn(conn.get_executor(), [](Conn& c, const Bytes& d) -> asio::awaitable<void> { co_await c.write(d); }(conn, data));
  Bytes got(n);
  co_await check::with_timeout(read_exact(conn, got), 30s);
  CHECK(got == data);
  co_await writer.join(10s);
  co_await conn.close();
}

void set_env(const char* name, const std::string& value) {
#ifdef _WIN32
  _putenv_s(name, value.c_str());
#else
  setenv(name, value.c_str(), 1);
#endif
}

}  // namespace

TEST_CASE(tls_end_to_end) {
  Cert trusted = make_cert(1);
  Cert untrusted = make_cert(2);
  // The verifying context reads the default paths once, on first use.
  auto ca = std::filesystem::temp_directory_path() / ("pollmux-test-ca-" + std::to_string(std::rand()) + ".pem");
  std::ofstream(ca, std::ios::binary) << trusted.cert_pem;
  set_env("SSL_CERT_FILE", ca.string());

  check::run_async([&](asio::any_io_executor ex) -> asio::awaitable<void> {
    ServerConfig cfg;
    cfg.poll_mode = PollMode::stream;
    cfg.enable_websocket = true;
    cfg.enable_resume = true;
    Server server(ex, cfg, std::make_shared<EchoApp>());
    auto backend = server.listen({asio::ip::make_address("127.0.0.1"), 0}).port();
    TlsProxy good(ex, trusted, backend), bad(ex, untrusted, backend);
    asio::co_spawn(ex, good.run(), asio::detached);
    asio::co_spawn(ex, bad.run(), asio::detached);
    std::string good_url = "https://localhost:" + std::to_string(good.port());
    std::string good_ip_url = "https://127.0.0.1:" + std::to_string(good.port());
    std::string bad_url = "https://localhost:" + std::to_string(bad.port());

    struct Pref {
      const char* name;
      bool stream, websocket, resume;
    };
    for (auto p : {Pref{"batch", false, false, false}, Pref{"stream", true, false, false},
                   Pref{"wss", false, true, false}, Pref{"wss-resume", false, true, true}}) {
      Connector c(good_url);
      c.prefer_stream(p.stream).prefer_websocket(p.websocket).prefer_resume(p.resume);
      co_await round_trip(c, 300000);
      std::fprintf(stderr, "  verified %s ok\n", p.name);
    }
    co_await round_trip(Connector(good_ip_url), 1000);

    bool refused = false;
    try {
      co_await Connector(bad_url).connect();
    } catch (const Error& e) {
      refused = e.kind() == ErrorKind::connect;
    }
    CHECK(refused);
    Connector lax(bad_url);
    lax.danger_accept_invalid_certs(true).prefer_websocket(true);
    co_await round_trip(lax, 1000);

    good.stop();
    bad.stop();
    server.stop();
  });
  std::error_code ec;
  std::filesystem::remove(ca, ec);
}

#endif
