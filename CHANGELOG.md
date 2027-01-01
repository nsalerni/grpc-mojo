# Changelog

## Unreleased

## 0.2.9 - 2027-01-01

- Response messages are gzip-compressed only when the client lists
  `gzip` in `grpc-accept-encoding`. A missing header means identity
  only. Comma-separated values are split, and spaces or tabs around
  each token are ignored, so `identity, gzip` still allows gzip.
  `compress_response` on a client that did not accept gzip sends the
  response uncompressed and omits `grpc-encoding`.
- A Compressed-Flag of 1 is gunzipped only when that call's
  `grpc-encoding` is `gzip`. Flag 1 with the header omitted or set to
  `identity` fails the call with INTERNAL
  (`compressed flag requires grpc-encoding: gzip`) instead of being
  decoded as gzip. The blocking `Server` reports that failure, a bad
  gzip body, and an invalid compressed flag as INTERNAL, matching
  `PollingServer`.
- Source checkouts and the package test use mojo-net 0.2.9, mojo-http2
  0.2.10, mojo-tls 0.3.5, and protomojo 0.4.5. Conda lower bounds stay
  mojo-net and mojo-http2 `>=0.2.7`, mojo-tls `>=0.3.3`, and protomojo
  `>=0.4.3`. `user-agent` is `grpc-mojo/0.2.9`.

## 0.2.8 - 2026-10-09

- Custom metadata on a Trailers-Only response is `trailing_metadata`.
  `GrpcChannel.finish` leaves `initial_metadata` empty when the only
  HEADERS block carries `grpc-status`. `ServerCall.finish` and
  `PollingServer` send `response_metadata` as initial headers before the
  status trailers when that metadata is set and headers have not gone out
  yet. Callers that read those error entries from `initial_metadata` now
  find them on `trailing_metadata`.
- `GrpcChannel` arms the call deadline before every step that can block
  reading, including `send_msg` and `unary_bytes` sends that wait for
  flow-control credit. Such a send now fails with `DEADLINE_EXCEEDED` on
  its own budget instead of a socket timeout left by another call, or
  blocking past its deadline. Typed calls restore their deadline before
  `send` as well as `recv` and `finish`.
- Any client call failure on a stream the server may still hold open
  (bad Compressed-Flag, gzip failure, undecodable message, oversized
  message, timeout) resets the stream with RST_STREAM(CANCEL) and clears
  the deadline, so the next call on the channel does not hit
  `MAX_CONCURRENT_STREAMS` behind it. `finish` half-closes a request
  stream the server ended first.
- Single-message sides of a call are enforced. The blocking `Server`
  waits for the client to half-close before running a unary,
  server-streaming, or health Check handler, and fails a call with a
  second request message as INTERNAL, as `PollingServer` already did.
  `unary_bytes` reports a second response message as INTERNAL and
  `ClientStreamingCall.finish` raises it, resetting the stream; before,
  the first message was returned and the rest dropped, or `finish`
  waited out the deadline on a stream the server kept open. The extra
  read restores `last_recv_compressed` when no second message arrives, so
  a unary caller still sees that the response was gzip-compressed.
- `decode_timeout` requires ASCII digits before the unit. A sign, spaces,
  or underscores no longer decode as a deadline. Leading zeros such as
  `05S` still decode.
- Source checkouts and the package test use mojo-net 0.2.8, mojo-http2
  0.2.10, mojo-tls 0.3.4, and protomojo 0.4.4. Conda lower bounds stay
  mojo-net and mojo-http2 `>=0.2.7`, mojo-tls `>=0.3.3`, and protomojo
  `>=0.4.3`. `user-agent` is `grpc-mojo/0.2.8`.

## 0.2.7 - 2026-09-21

- Add gzip (`grpc-encoding` / `grpc-accept-encoding`) via zlib in the
  stop-signal shim. Compressed messages decompress; responses compress
  when `ServerContext.compress_response` is set. Official interop cases
  `client_compressed_unary` and `server_compressed_unary` are included.
- Add gRPC server reflection (`grpc.reflection.v1` and `v1alpha`) with
  static `FileDescriptorProto` bytes from `protoc-gen-mojo`. Regenerated
  `echo_pb.mojo` includes `add_echo_pb_file_descriptor`.
- Harden `PollingServer` stop-signal handling and document that Unix
  listeners have no TLS path.
- Pin source and conda lower bounds to mojo-net 0.2.7, mojo-http2 0.2.9,
  mojo-tls 0.3.3, and protomojo 0.4.3. `user-agent` is `grpc-mojo/0.2.7`.

## 0.2.6 - 2026-09-05

- Added `PollingServer.unix(path, *, remove_existing=)` so the Poller
  server can bind a Unix domain socket. TLS over Unix is refused. An
  existing socket file is refused unless `remove_existing=True`, matching
  `Server.unix`. The package version and `user-agent` string are 0.2.3.
- Added `grpc.health.v1` Check on `Server` and `PollingServer` via
  `Health` and `add_health_service`. The empty service name is overall
  status (default SERVING). Unknown names return NOT_FOUND. Watch is not
  registered, so clients receive UNIMPLEMENTED. Version is 0.2.4.
- Added `PollingServer.request_stop()` and optional SIGTERM/SIGINT
  handlers that wake `Poller.wait` through `net.Wakeup`, send GOAWAY, and
  drain live streams on the event-loop thread. This is not a cross-thread
  API. Requires mojo-net 0.2.6 (`Wakeup`) and mojo-tls 0.3.2
  (`TLSStream.set_write_timeout`). Version is 0.2.5.
- Added `PollingServer` streaming (`register_server_streaming`,
  `register_client_streaming`, `register_bidi`, and `*_bytes`). Handlers
  switch the connection to blocking `ServerCall` I/O on the event-loop
  thread and stall other connections until they return. Version is 0.2.6.
- Regenerated `echo_pb.mojo` with `add_echo_polling_service`. Source
  `deps.json` pins mojo-net 0.2.6 (`Wakeup`), mojo-http2 0.2.8, mojo-tls
  0.3.2, and protomojo 0.4.2. Until those tags exist, the refs track the
  stacked release branches. Conda ranges require the same lower bounds.

- Marked shipped ROADMAP tracks (A3 robustness, A4 codegen, B1–B4
  verification) as done. Known-gap text no longer claims that
  `initial_window_size` is missing.
- Rewrote README, contributor, and packaging docs for the current
  five-repository layout.
- `Metadata.add` and `add_binary` take `StringSpan` for keys and ASCII
  values, matching host and method-path constructors. Entries are copied
  to owned `HeaderField` strings for storage.
- Pin source and package tests to protomojo v0.4.0. Generated enum fields
  are Equatable wrapper structs (`value`, `name()`, `from_name()`).
- Pin source and package tests to mojo-http2 v0.2.7.
  `GrpcChannel.connect` / `connect_unix` / `connect_tls`, `Server`, and
  `PollingServerConfig` accept `initial_window_size` (default 65,535)
  and advertise it as SETTINGS_INITIAL_WINDOW_SIZE.
- Added a published loopback comparison of grpc-mojo, grpcio, and tonic
  (unary 11B, unary 64KiB, bidi ping-pong ×20) with mean and p99. CI runs
  `pixi run bench-compare-smoke` after the compliance suite. Tonic is
  included when `cargo` and `protoc` are available.
  Do not git-diff the nanoseconds.
- `GrpcChannel.connect_tls`, `Server.tls`, and `PollingServer.tls` take
  `StringSpan` for SNI and filesystem paths, matching `connect` / `unix`.
  Values are copied to `String` at the TLS FFI boundary.

- Added typed streaming client call objects: `ServerStreamingCall`,
  `ClientStreamingCall`, and `BidiStreamingCall`. Generated service stubs
  return those handles (`EchoClient.split` / `join` / `chat`). The older
  `join_start` / `chat_start` names are gone; the lower-level
  `start_call` / `send_msg` / `recv_msg` / `finish` path remains.
  Typed call objects copy the channel deadline at start and restore it
  before `recv` / `finish`, so overlapping timed calls keep independent
  budgets. A zero restored deadline clears `SO_RCVTIMEO` so an untimed
  receive does not inherit an earlier call's socket timeout. `finish`
  arms the remaining timeout while waiting for trailers.
  `GrpcChannel.finish` and `cancel` clear a call deadline so the
  next call on the same channel is not bound by a leftover `SO_RCVTIMEO`.
- `PollingServer` poll timeouts use remaining time until the next keepalive
  PING instead of the full interval, stay gated on the HTTP/2 preface, and
  do not delay an expired idle or RPC deadline with a later PING timer.
  An unsent socket suffix or queued HTTP/2 output keeps writable interest
  instead of a zero timeout.
- `PollingServerConfig.keepalive_interval_ns` queues HTTP/2 keepalive PINGs
  from the Poller loop after an idle interval. 0 (the default) disables
  them. PINGs wait until the client connection preface is complete.
  Requires mojo-http2 v0.2.6 and mojo-net v0.2.4.
- Documented the blocking `Server` vs `PollingServer` contract: serial
  handlers, one thread, multi-process for load.
- Added `GrpcChannel.set_max_message_size` so clients cap serialized
  request and response payloads with the same 4 MiB default as `Server`
  and `PollingServer`. Oversized unary requests fail before headers are
  sent. Oversized streaming sends and responses reset the stream with
  RST_STREAM(CANCEL).
- Added `Server.set_max_message_size` so the blocking server admits
  request and response payloads with the same 4 MiB default as
  `PollingServer`. Oversized messages finish the call with
  `RESOURCE_EXHAUSTED`.
- Set the gRPC `user-agent` string to `grpc-mojo/0.2.2`.
- Updated the source and package dependencies to mojo-http2 v0.2.5 and
  mojo-tls v0.3.0. Authenticated handlers can inspect copied DNS, URI, email,
  and canonical IP subject alternative names through
  `ServerContext.peer_certificate`.
- Updated the source and package dependency to protomojo v0.3.0. The
  aggregated protobuf section now includes 1476 passing official proto3
  binary and JSON cases.
- Exposed each authenticated client's owned leaf certificate snapshot through
  `ServerContext` on blocking and polling servers.
- Added optional client CA verification to `PollingServer.tls` with bounded
  non-blocking handshakes and rejection before request dispatch.
- Added optional client CA verification to `Server.tls` for services that
  require a trusted client certificate before request dispatch.
- Added optional client certificate chain and private key file paths to
  `GrpcChannel.connect_tls` for services that require mutual TLS.
- Added blocking gRPC clients and servers over Unix domain sockets.
- Expanded the official grpcio interop matrix to cover all 12 cases in both
  roles over Unix sockets, alongside h2c and TLS.

## 0.2.2 - 2026-08-22

- Added an opt-in `PollingServer` for bounded concurrent unary h2c or TLS
  connection I/O over kqueue and epoll. TLS handshakes are non-blocking,
  strictly require `h2` ALPN, and have explicit admission, work, and time
  limits. Handlers remain serialized.
- Made `GrpcTransport` implement `ReadinessStream` for pollable partial TCP
  and TLS I/O, including exact TLS retry direction.

## 0.2.1 - 2026-08-22

- Published a generated official interoperability report and badge backed by
  48/48 grpcio cases across both roles and transports.
- Aligned source and installed-package checks with mojo-net v0.2.2,
  mojo-tls v0.2.1, and mojo-http2 v0.2.2.
- Kept isolated package extraction verification compatible with queued
  HTTP/2 client startup.

## 0.2.0 - 2026-08-20

- Added verified gRPC over TLS for clients and servers through `mojo-tls`.
- Require the `h2` ALPN token on every secure gRPC connection.
- Expanded the official grpcio interop matrix to 48/48 cases across both
  roles and both h2c and TLS transports.
- Added an installable compiled package with clean-prefix verification on
  macOS and Linux.

## 0.1.0 - 2026-08-19

Initial release.

- gRPC over HTTP/2 for Mojo 1.0: unary, server-streaming,
  client-streaming, and bidirectional calls, on both the client
  (`GrpcChannel`) and server (`Server`) side.
- Deadlines (`grpc-timeout`) enforced on both sides; cancellation;
  ASCII and binary (`-bin`) metadata; percent-coded status messages;
  the rich error model (`grpc-status-details-bin`).
- Verified against grpcio in both directions: the 12 canonical interop
  cases × 2 directions, plus a differential compliance suite spanning
  protobuf, HPACK, HTTP/2 (h2spec 146/146), sockets, and gRPC semantics.
- Built on [mojo-net](https://github.com/nsalerni/mojo-net),
  [protomojo](https://github.com/nsalerni/protomojo), and
  [mojo-http2](https://github.com/nsalerni/mojo-http2).
- Single-threaded by design until Mojo exposes threads; the server
  dispatch seam is ready for concurrency.
