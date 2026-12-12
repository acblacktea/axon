#include "axon/net/ws_connection.h"

#include <cerrno>
#include <cstring>

#include "axon/exchanges/common/json_padding.h"

namespace axon::net {

const char* to_string(WsConnectionState s) noexcept {
  switch (s) {
    case WsConnectionState::kIdle:
      return "idle";
    case WsConnectionState::kTcpConnecting:
      return "tcp-connecting";
    case WsConnectionState::kTlsHandshaking:
      return "tls-handshaking";
    case WsConnectionState::kWsHandshaking:
      return "ws-handshaking";
    case WsConnectionState::kOpen:
      return "open";
    case WsConnectionState::kClosing:
      return "closing";
    case WsConnectionState::kClosed:
      return "closed";
    case WsConnectionState::kFailed:
      return "failed";
  }
  return "?";
}

void WsConnection::connect(const WsConnectionConfig& config,
                           const TlsContext* tls) {
  config_ = config;
  tls_ctx_ = tls;
  last_error_.clear();
  stats_ = {};
  notified_open_ = false;
  peer_closed_ = false;

  if (config_.use_tls && tls_ctx_ == nullptr) {
    fail("use_tls is set but no TlsContext was supplied");
    return;
  }

  // The receive buffer carries simdjson's padding on top of its usable size,
  // so an exchange parser can work straight out of it without a copy.
  // The padding is a TAIL RESERVE, not extra capacity: socket reads never
  // write into it, so a message ending at the very last usable byte still has
  // kJsonParserPadding owned bytes after it.
  rx_ = ByteBuffer(config_.rx_buffer_bytes, kJsonParserPadding);
  tx_ = ByteBuffer(config_.tx_buffer_bytes);
  if (config_.use_tls) {
    cipher_rx_ = ByteBuffer(config_.rx_buffer_bytes);
    cipher_tx_ = ByteBuffer(config_.tx_buffer_bytes);
  }
  // Reassembled messages get the same padding guarantee as single frames.
  assembler_ = WsMessageAssembler(config_.max_message_bytes, kJsonParserPadding);

  WsHandshakeRequest request;
  // Host must carry the port when it is not the scheme default, or an exchange
  // behind a virtual host routes the request somewhere else.
  const bool default_port = (config_.use_tls && config_.port == 443) ||
                            (!config_.use_tls && config_.port == 80);
  request.host = default_port
                     ? config_.host
                     : config_.host + ":" + std::to_string(config_.port);
  request.target = config_.target;
  request.extra_headers = config_.extra_headers;
  handshake_ = ws_build_handshake(request);

  const IoResult connected = socket_.connect_to_host(config_.host, config_.port);
  if (connected.status == IoStatus::kError) {
    fail("tcp connect failed: " + std::string(std::strerror(connected.error)));
    return;
  }

  // Keepalive so a peer that vanishes without a FIN is noticed in seconds
  // rather than in the two hours the defaults would take.
  static_cast<void>(socket_.set_keep_alive(true));

  state_ = WsConnectionState::kTcpConnecting;
}

void WsConnection::fail(std::string what) {
  last_error_ = std::move(what);
  state_ = WsConnectionState::kFailed;
}

void WsConnection::abort() noexcept {
  socket_.close();
  tls_.reset();
  state_ = WsConnectionState::kClosed;
}

// ---------------------------------------------------------------------------
std::size_t WsConnection::unsent_bytes() const noexcept {
  return tx_.readable_size() + cipher_tx_.readable_size() +
         tls_.encrypted_pending_bytes();
}

bool WsConnection::queue_frame(WsOpcode opcode, const void* payload,
                               std::size_t len) {
  const std::size_t needed = ws_header_size(len, /*masked=*/true) + len;

  // Bound the WHOLE outbound backlog, not just tx_. With TLS on, flush_tx()
  // moves tx_ into OpenSSL's write BIO immediately, and that BIO is unbounded:
  // checking tx_ alone, a stalled socket would let orders pile up there
  // without limit, each one older than the last by the time it leaves. Control
  // frames are exempt -- they are tiny, and a pong refused for backpressure
  // gets the connection dropped by the exchange.
  if (!is_control_opcode(opcode) &&
      unsent_bytes() + needed > config_.tx_buffer_bytes) {
    ++stats_.send_backpressure_events;
    return false;
  }

  if (!tx_.ensure_writable(needed)) {
    // Backpressure, not an error: the caller decides whether to retry or drop.
    // Growing the buffer here would defer the problem and hide it.
    ++stats_.send_backpressure_events;
    return false;
  }

  const std::size_t written =
      ws_encode_frame(tx_.writable(), tx_.writable_size(), opcode, /*fin=*/true,
                      payload, len, ws_random_mask_key());
  if (written == 0) {
    ++stats_.send_backpressure_events;
    return false;
  }
  tx_.commit(written);
  return true;
}

// Every send flushes immediately rather than waiting for the next poll(). The
// engine loop polls every session in turn, so a frame left in tx_ waits for
// the rest of this iteration and every session ahead of it in the next -- a
// burst on another exchange's feed lands directly in this order's latency.
//
// The flush result is deliberately NOT the return value. Once the frame is
// queued some of it may already be in the kernel, so reporting false would
// tell the EMS "not sent" about an order the exchange may receive -- and a
// strategy's natural reaction to "not sent" is to send it again. A flush
// failure marks the connection failed; the next poll() reports it, and the
// order resolves through its timeout like any other lost reply.
bool WsConnection::send_text(std::string_view text) {
  if (state_ != WsConnectionState::kOpen) {
    return false;
  }
  if (!queue_frame(WsOpcode::kText, text.data(), text.size())) {
    return false;
  }
  ++stats_.messages_sent;
  static_cast<void>(flush_tx());
  return true;
}

bool WsConnection::send_binary(const void* data, std::size_t len) {
  if (state_ != WsConnectionState::kOpen) {
    return false;
  }
  if (!queue_frame(WsOpcode::kBinary, data, len)) {
    return false;
  }
  ++stats_.messages_sent;
  static_cast<void>(flush_tx());
  return true;
}

bool WsConnection::send_ping() {
  if (state_ != WsConnectionState::kOpen) {
    return false;
  }
  if (!queue_frame(WsOpcode::kPing, nullptr, 0)) {
    return false;
  }
  ++stats_.pings_sent;
  static_cast<void>(flush_tx());
  return true;
}

void WsConnection::close(WsCloseCode code, std::string_view reason) {
  if (state_ != WsConnectionState::kOpen) {
    return;
  }
  std::byte payload[kMaxControlPayload];
  const std::size_t n =
      ws_build_close_payload(payload, sizeof(payload), code, reason);
  if (!queue_frame(WsOpcode::kClose, payload, n)) {
    // No room for even a control frame: tx_ is full of data the socket is not
    // taking. Waiting in kClosing for it to drain could take forever, so give
    // up on the orderly close.
    fail("could not queue close frame: send buffer full");
    return;
  }
  state_ = WsConnectionState::kClosing;
  static_cast<void>(pump_io());
}

// ---------------------------------------------------------------------------
// The pump. Plaintext <-> TLS <-> ciphertext <-> socket, all non-blocking.
// ---------------------------------------------------------------------------
bool WsConnection::flush_tx() {
  if (!config_.use_tls) {
    while (!tx_.empty()) {
      const IoResult w = socket_.write(tx_.readable(), tx_.readable_size());
      if (w.status == IoStatus::kWouldBlock) {
        return true;
      }
      if (w.status != IoStatus::kOk) {
        fail(w.status == IoStatus::kClosed
                 ? "peer closed while writing"
                 : "socket write failed: " + std::string(std::strerror(w.error)));
        return false;
      }
      tx_.consume(w.bytes);
      stats_.bytes_sent += w.bytes;
    }
    return true;
  }

  // Plaintext -> TLS. A partial SSL_write is normal; the rest stays queued.
  while (!tx_.empty()) {
    const IoResult w = tls_.write_plaintext(tx_.readable(), tx_.readable_size());
    if (w.status == IoStatus::kWouldBlock) {
      break;
    }
    if (w.status != IoStatus::kOk) {
      fail("tls write failed: " + tls_.last_error());
      return false;
    }
    tx_.consume(w.bytes);
  }

  // TLS -> ciphertext staging.
  for (;;) {
    if (cipher_tx_.writable_size() == 0 && !cipher_tx_.ensure_writable(1)) {
      break;
    }
    const IoResult t =
        tls_.take_encrypted(cipher_tx_.writable(), cipher_tx_.writable_size());
    if (t.status != IoStatus::kOk) {
      break;
    }
    cipher_tx_.commit(t.bytes);
  }

  // Ciphertext -> socket.
  while (!cipher_tx_.empty()) {
    const IoResult w =
        socket_.write(cipher_tx_.readable(), cipher_tx_.readable_size());
    if (w.status == IoStatus::kWouldBlock) {
      return true;
    }
    if (w.status != IoStatus::kOk) {
      fail(w.status == IoStatus::kClosed
               ? "peer closed while writing"
               : "socket write failed: " + std::string(std::strerror(w.error)));
      return false;
    }
    cipher_tx_.consume(w.bytes);
    stats_.bytes_sent += w.bytes;
  }
  return true;
}

bool WsConnection::fill_rx() {
  // A FULL rx_ IS NOT AN ERROR HERE. It usually holds complete frames that
  // simply have not been dispatched yet -- a burst larger than the free space.
  // Stop reading and let the decoder drain it; the rest waits in the kernel
  // (or inside TLS) for the next poll. Only the decoder can tell "full of
  // undispatched frames" from "one frame bigger than the buffer", so that
  // failure is raised there (see rx_is_wedged()).
  if (!config_.use_tls) {
    for (;;) {
      if (!rx_room()) {
        return true;
      }
      const IoResult r = socket_.read(rx_.writable(), rx_.writable_size());
      if (r.status == IoStatus::kWouldBlock) {
        return true;
      }
      if (r.status == IoStatus::kClosed) {
        return note_peer_closed();
      }
      if (r.status != IoStatus::kOk) {
        fail("socket read failed: " + std::string(std::strerror(r.error)));
        return false;
      }
      rx_.commit(r.bytes);
      stats_.bytes_received += r.bytes;
    }
  }

  // Socket -> ciphertext staging -> TLS. Skipped while rx_ has no room: TLS's
  // read BIO is unbounded, so pulling from the socket now would only move the
  // backlog out of the kernel, where it pushes back on the sender, into
  // memory, where it does not.
  bool peer_closed = false;
  for (;;) {
    if (!rx_room() || !cipher_rx_.ensure_writable(4096)) {
      break;
    }
    const IoResult r =
        socket_.read(cipher_rx_.writable(), cipher_rx_.writable_size());
    if (r.status == IoStatus::kWouldBlock) {
      break;
    }
    if (r.status == IoStatus::kClosed) {
      peer_closed = true;
      break;
    }
    if (r.status != IoStatus::kOk) {
      fail("socket read failed: " + std::string(std::strerror(r.error)));
      return false;
    }
    cipher_rx_.commit(r.bytes);
    stats_.bytes_received += r.bytes;
  }

  while (!cipher_rx_.empty()) {
    const IoResult f =
        tls_.feed_encrypted(cipher_rx_.readable(), cipher_rx_.readable_size());
    if (f.status != IoStatus::kOk) {
      break;
    }
    cipher_rx_.consume(f.bytes);
  }

  // TLS -> plaintext. Only meaningful once the handshake is done; before that
  // SSL_read would drive the handshake itself, which handshake() already does.
  if (tls_.established()) {
    for (;;) {
      if (!rx_room()) {
        break;
      }
      const IoResult p = tls_.read_plaintext(rx_.writable(), rx_.writable_size());
      if (p.status == IoStatus::kWouldBlock) {
        break;
      }
      if (p.status == IoStatus::kClosed) {
        peer_closed = true;
        break;
      }
      if (p.status != IoStatus::kOk) {
        fail("tls read failed: " + tls_.last_error());
        return false;
      }
      rx_.commit(p.bytes);
    }
  }

  if (peer_closed) {
    return note_peer_closed();
  }
  return true;
}

// The peer sent FIN. Bytes already in rx_ still get dispatched -- a close
// frame commonly arrives in the same read as the FIN -- so this fails now only
// if there is nothing left to deliver. Otherwise the decoder fails the
// connection once what remains is drained or proves incomplete (see
// drive_open / drive_ws_handshake): no more bytes are coming to finish it.
bool WsConnection::note_peer_closed() {
  peer_closed_ = true;
  if (rx_.empty()) {
    fail("peer closed the connection");
    return false;
  }
  return true;
}

bool WsConnection::rx_room() noexcept {
  // Compact only when the tail is short, so a steady stream of small reads
  // does not memmove on every call.
  static_cast<void>(rx_.ensure_writable(4096));
  return rx_.writable_size() > 0;
}

bool WsConnection::rx_is_wedged() const noexcept {
  // Every byte of the buffer is one frame still waiting for its end: no read
  // can ever complete it.
  return rx_.readable_size() == rx_.capacity();
}

bool WsConnection::pump_io() {
  if (!flush_tx()) {
    return false;
  }
  if (!fill_rx()) {
    return false;
  }
  // The handshake and any auto-pong may have produced more to send.
  return flush_tx();
}

}  // namespace axon::net
