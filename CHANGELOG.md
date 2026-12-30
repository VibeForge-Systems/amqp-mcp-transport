# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Two notes on the history below. Versions 1.1.0 and 1.1.1 were never tagged: their changes first
shipped in the v1.2.0 release. And releases before 1.3.0 made breaking changes in minor versions;
from 1.3.0 on, breaking changes wait for a major version.

## [Unreleased]

These changes need **1.6.0**: they add options and an error code, and they change defaults. Both
sides stay wire-compatible with 1.5.0, in either direction, and nothing exported is removed or
renamed.

**Defaults that change**
- The server works on at most 100 requests at once and answers more with a busy error. It had no
  limit. Raise `maxInFlightRequests` if your server normally has more in progress.
- Opening a connection gives up after 30 seconds without an answer from the broker. It waited as
  long as the operating system did. `connectTimeout: 0` restores that.
- The server refuses a request whose `replyTo` is not a broker-generated queue name (`amq.gen-*`) or
  the broker's direct reply-to. Every 1.x client of this package uses the first. For other clients,
  add their queues to `allowedReplyQueues`.
- The server publishes one small message to its exchange every 30 seconds, to check that it is still
  bound. `bindingCheckInterval: 0` turns that off.
- A client declares the exchange only when it does not exist. It always declared it.

### Added

- **`maxInFlightRequests`** (default 100) and **`maxRoutes`** (default 10,000) on the server
  transport and in `AmqpRuntimeConfig`. A request over either limit gets JSON-RPC error `-32010`
  (`SERVER_BUSY_ERROR_CODE`, `data.reason: "server-busy"`) and does not run. TRANSPORT_CONTRACT §6.
- **`connectTimeout`** on both transports and in `AmqpRuntimeConfig`.
- **`socketOptions`** on both transports and in `AmqpRuntimeConfig`: TLS options for a private CA or a
  client certificate, and `amqplib`'s other connection options.
- **`allowedReplyQueues`** and **`bindingCheckInterval`** on the server transport and in
  `AmqpRuntimeConfig`. TRANSPORT_CONTRACT §2 and §6.
- **`getAmqpErrorKind(error)`** tells an error about one message from a connection failure.
- **`onRecoveryChange`** on `AmqpServerRuntime`, called when recovery starts, retries, succeeds or
  gives up, and **`reconnectAttempts`** in the transport's status.
- **`redactAmqpUrl(text, knownUrl?)`**, which removes the credentials of AMQP URLs from a text.

### Changed

- **The server refuses messages it could not answer.** A request without both `replyTo` and
  `correlationId`, one whose id is not a finite number or a string of at most 256 characters, a
  JSON-RPC response, and anything else that is not a valid request or notification is dropped
  without requeue and reported through `onerror`. It no longer reaches the SDK. The SDK client
  never sends such messages. TRANSPORT_CONTRACT §2 and §6.
- **The client accepts only notifications from the server-notification namespace.** It drops
  requests and responses published there and reports them through `onerror`. TRANSPORT_CONTRACT §4.
- **The client accepts only answers to its own requests in progress** from its reply queue. It reports
  anything else through `onerror`. TRANSPORT_CONTRACT §2.
- **A cancellation must carry the request's `user_id`** when the request carried one.
  TRANSPORT_CONTRACT §2.
- **A client needs no configure permission on the exchange** once the server has declared it.
  SECURITY.md lists the permissions each side needs.
- **A server notification sent while not connected is dropped** and `send()` resolves, on the
  transport and on a recovering `AmqpServerRuntime`. The SDK's `sendToolListChanged()` and its
  siblings do not await that promise. A response still rejects.

### Fixed

- **A server whose exchange was deleted notices and binds again.** It stayed connected and received
  nothing.
- **Closing a transport while it connects, or running out of reconnect attempts, leaves no broker
  connection open.**
- **Routing entries are released** when a request is cancelled, when its response cannot be sent,
  and when the transport closes for good.
- **A refused message no longer appears as the connection's error** in `getStatus()`, and no error
  text quotes a received message.
- **No error, status field or log line contains the broker URL or its password,** including when the
  URL is invalid or a reserved character in its password is not percent-encoded. A refusal by the
  broker is passed on as it is, and can name the user.
- **The documentation no longer presents `prefetchCount` as a limit on work.** The server
  acknowledges a request before its handler finishes, which is unchanged.

## [1.5.0] - 2026-12-07

Two fixes. Cancellation now reaches the server: a 1.5.0 client and a 1.5.0 server are needed for
it; with either side older, a cancellation is ignored, as before. And the SDK client now performs
the `initialize` handshake: only the client needs 1.5.0 for that, because every 1.x server answers
`initialize`.

**Why a minor version.** Callers can see both fixes, and the handshake fix brings two changes
that can break a build or a startup sequence. From 1.3.0 on, such changes would normally wait for
a major version. 2.0.0 is reserved for MCP 2026-07-28, and the handshake is fixed in 1.x rather
than left as a documented limitation, so they ship here, named:
- TypeScript only: `AMQPClientTransport` no longer has a public `sessionId` (see Removed).
- `client.connect()` with no server bound now rejects, where it used to resolve (see Changed).

### Changed

- **`client.connect()` needs a server bound to the exchange.** It now sends `initialize`, which is
  a request, so with no server bound the broker returns it and `connect()` rejects at once with
  JSON-RPC error `-32000` (`data.reason: "no-route"`, `data.routingKey: "mcp.request.initialize"`).
  The SDK then closes the transport. Before, `connect()` resolved, and the first call failed
  instead. An application that connects before its server is up must retry.

### Removed

- **`AMQPClientTransport.sessionId`.** It was a client-local UUID that prefixed each request's
  `correlationId`, never an MCP session. A private per-instance UUID does that now, so
  correlation ids keep their form. TypeScript code that reads the property no longer compiles;
  JavaScript code reads `undefined`. `AMQPServerTransport.sessionId`, the server's
  endpoint-instance id, is unchanged.

### Fixed

- **The SDK client performs the `initialize` handshake.** The SDK's `Client.connect()` reads a set
  `transport.sessionId` as a reconnect and skips `initialize`, and `AMQPClientTransport` set one.
  So an SDK client over this transport never sent `initialize` or `notifications/initialized` and
  negotiated no protocol version; `getServerCapabilities()`, `getServerVersion()` and
  `getInstructions()` returned `undefined`; and `enforceStrictCapabilities: true` failed every call
  that needs a capability. Calls worked only because the server gates nothing on `initialize`
  (TRANSPORT_CONTRACT §3). The defect was in every release from 1.0.0. Now the client has no
  `sessionId`, and `connect()` runs the handshake. TRANSPORT_CONTRACT §3 states the client's side.
- **`notifications/cancelled` aborts the request it names.** The server transport rewrites every
  request's id to an internal one before the SDK sees it, and left the id inside a cancellation
  alone, so the SDK never found the handler to abort and the tool ran to completion.
  - The client now sets header `mcp-request-message-id` on a `notifications/cancelled` to the
    cancelled request's `correlationId`. It does so for any request it has sent and not yet had
    answered, even after `responseTimeout`, because the SDK's own timeout is longer.
  - The server matches the header, as an exact string, against the requests it has in flight, and
    hands the SDK the cancellation under that request's internal id. When both messages carry
    `user_id`, they must be equal.
  - A cancellation without the header, or naming no request in flight, is acked and dropped
    instead of passed on: a client's own id never identifies a request across clients, and a
    client that guessed an internal id could otherwise cancel another client's request.
  - The key is the one docs/BINDING.md §11 rule 5 defines for 2.0.0's legacy era (transport PR
    #46), so 1.5.0 clients' cancellations will also be matched by a 2.0.0 server.

## [1.4.2] - 2026-12-07

A fix to `AmqpServerRuntime`'s recovery. The client and server transports, the runtime's API and
the wire format are unchanged from 1.4.1.

### Fixed

- **`AmqpServerRuntime` reads `waiting` while a retry is pending, and its backoff grows from the
  first retry.** When a recovery attempt failed, closing the transport that had failed to attach
  scheduled the next retry itself, before the delay grew. The attempt's own status update then set
  the state back to `idle`. So `getStatus().recovery.state` read `idle` between attempts, though
  `nextRetryAt` was right, and the first two delays were both `recoveryRetryInterval`: with the
  defaults 30 s, 30 s, 45 s, 67.5 s instead of 30 s, 45 s, 67.5 s. Now only the closing of the
  transport the runtime adopted schedules recovery, and a status update that records an error keeps
  the state. After a failed `start()`, `lastError` is that failure's message, not the close's. The
  fault was present since 1.2.0.

## [1.4.1] - 2026-12-06

A documentation release. The library's code, its runtime dependencies and the wire format are
unchanged from 1.4.0. npm shows the README packed into the latest version, so this release is what
updates the package page on npmjs.com.

### Documentation

- README and `docs/getting-started.md`: the Install sections say the package is on npm with a
  provenance attestation, instead of saying npm publication is pending. The GitHub release tarball
  and its sha256 stay as the pinned alternative.
- README: MCP Open Discovery is no longer linked, because its repository is not public; a link
  there led readers to a 404.

### Release tooling

- A prerelease tag (`vX.Y.Z-rc.1`) now makes a GitHub prerelease, never the repository's latest release,
  and `publish-npm.yml` publishes a prerelease under the `next` dist-tag, so `latest` only ever names a
  release. Neither changes the package.
- `publish-npm.yml` can publish an existing GitHub release's tarball from main (`release: v1.3.0`), after
  checking it against the sha256 pinned for that tag in `.github/release-checksums.txt` on main, the release's
  own `.sha256`, and the name and version inside it. A release older than the
  current `latest` goes to `release-X.Y`, so `latest` never moves backwards, and a version already on npm
  is skipped.

## [1.4.0] - 2026-11-30

**Why a minor version.** Runtime behaviour and the wire format are unchanged, but two changes below
can break a build or a configuration, and from 1.3.0 on such changes would normally wait for a
major version. 2.0.0 is reserved for MCP 2026-07-28, so they ship here, named:
- TypeScript only: the exported `AMQPConnection` type now carries amqplib 2's `Channel`. Code that
  types a connection against `@types/amqplib` 0.10 needs amqplib 2's types or a cast. JavaScript
  callers are not affected.
- A connection URL with `heartbeat=0` now turns heartbeats off, where amqplib 0.10 took the
  broker's suggestion (see the amqplib entry below).

### Changed
- Node.js 22 or later is required (`engines.node`). Node 18 and 20 are past end-of-life.
- `amqplib` is now `^2.3.1`, up from `^0.10.4`. It carries the fix for GHSA-37f9-7m79-6866 (frame handling: a broker-sent `frameMax` below the protocol minimum could make `publish` loop until memory ran out, and incoming frame sizes went unchecked), which the 0.10.x line never received. The advisory is not public yet; amqplib's CHANGELOG for v2.3.0 describes the fix. amqplib 2 bundles its own type declarations, so `@types/amqplib` is no longer a dependency: the published declarations import types from `amqplib`, and those imports now resolve against amqplib itself. Type-checking these declarations (`skipLibCheck: false`) needs `@types/node`, as amqplib's own bundled declarations do.
  - The exported `AMQPConnection` type's `createChannel()` now returns amqplib 2's `Channel`. Code that types a connection against `@types/amqplib` 0.10 needs amqplib 2's types or a cast. An application that also depends on amqplib 0.10 installs two copies of amqplib until it moves to 2.
  - amqplib marks two changes as breaking since 0.10 (its CHANGELOG has the full list): Node.js 18 or later (this package already requires 22), and `heartbeat: 0`, which now turns heartbeats off instead of accepting the broker's suggested value. This library sets no `heartbeat` option; only a connection URL that itself carries `heartbeat=0` behaves differently.
  - amqplib 2.3.0 also closes a connection that receives a frame larger than `maxFrameSize` (64 MiB by default, or the negotiated `frameMax` if that is larger). The limit can be set as a query parameter on the connection URL.
- The binding is described as a VibeForge Systems proposal, not part of the MCP specification.
- The development toolchain moves to typescript-eslint 8, `@modelcontextprotocol/sdk` 1.32.2 with zod 4 for the tests, and `@types/node` 22 to match `engines.node`. The published package is unchanged by this, and the SDK peer range stays `>=1.17.1 <2`. CI now tests both ends of that range: the locked SDK in the main job, and 1.17.1 with zod 3 in a `peer-floor` job. Linting moves to ESLint 10 with a flat config (`eslint.config.mjs`), which replaces `eslintrc.json` and `.eslintignore` with the same rules and ignores, and the tests run on Jest 30.

## [1.3.0] - 2026-11-07

### Changed
- **The package is renamed `@vibeforge-systems/amqp-mcp-transport`,** and 1.3.0 is its first release on npm. Moving from `amqp-mcp-transport` changes the dependency name and import specifier only. The exports, the exchange and the routing keys are the same, and so is the wire format. The release tarball is now `vibeforge-systems-amqp-mcp-transport-<version>.tgz`.
- The client publishes requests `mandatory: true`. When no server queue is bound for a request's key, the broker returns it, and the call fails at once with JSON-RPC error `-32000` (`data.reason: "no-route"`, plus the exchange, routing key and broker reply). Before, the broker dropped the request and the call waited for the SDK's request timeout, 60 s by default. Only calls that could never have been answered behave differently. Client notifications are unchanged. See [TRANSPORT_CONTRACT.md](./docs/TRANSPORT_CONTRACT.md) §6.

### Added
- `@vibeforge-systems/amqp-mcp-transport/binding`: binding-core, the first piece of 2.0.0. It is the wire rules of [docs/BINDING.md](./docs/BINDING.md) as pure functions, with no amqplib, no SDK and no I/O. It covers routing keys and topology (§4), inbound classification against the §7.4 fate table, mirror checks (§8), deadlines (§7.1), cancellation affinity with the bounded pre-arrival record (§6.4), the outbound property builders and dead-letter copy (§5.2, §7.4), `authInfo` derivation (§9.2) and the redelivery policy (§7.2). Pins P2, P3, P7, P8 and the unit half of P11 are named tests, and each is mutation-verified. The 1.x exports and behaviour are unchanged.
- Both transports log a warning the first time a custom `routingKeyStrategy` returns a key outside its namespace, once per namespace. The broker drops such a message, and until now nothing said so. The message is still published, so a deployment that binds its own queues to custom keys keeps working.

### Documentation
- The README, `docs/getting-started.md`, `docs/api-reference.md`, `docs/troubleshooting.md`, `docs/README.md` and `CONTRIBUTING.md` are rewritten against the code. `docs/configuration.md` and `docs/examples.md` are folded into the first two. The API reference no longer lists error classes and a `TransportMetrics` type that the package never exported.
- New `SECURITY.md`, with the supported versions, private reporting and the security model, and `CODE_OF_CONDUCT.md`.
- The February 2026 audit, the re-architecture plan and the engine-B spike move to `docs/history/`, each with a banner saying it is a dated record.
- `NOTICE` names VibeForge Systems, Inc. as the copyright holder.
- `AmqpServerRuntime` and `AmqpServerFactory` gave the wrong reason for building a new server on every attach. The SDK refuses only a server that is still bound to a transport (from SDK 1.26); the runtime builds a new one so that no server carries state from an earlier connection.
- TRANSPORT_CONTRACT §6 now says how each side drops a bad message: the server nacks it without requeue, and the client acks and discards it.
- [docs/history/spike-phase2-2026-10-28](./docs/history/spike-phase2-2026-10-28/README.md): the engine-B spike for 2.0.0, against SDK 2.4.0 and RabbitMQ 4.4.0, with its scripts.
  - Engine B passed every gate:
    - R1: an 81-tool per-request factory plus `fetch` costs 0.46 ms at p50 and 6.0 ms at p99;
    - R2: `Mcp-Param-*` synthesis works;
    - R3: the SSE relay keeps order and terminality.
  - O-2 is resolved: RabbitMQ 4.4.0 silently drops a publish to a stale direct reply-to address. BINDING §7.3 and §14 now record this, and D-2 and D-3 in the plan carry the results.
- BINDING.md corrections found while building binding-core:
  - §7.4: the dead-letter copy carries the server's `user_id`, moves the client's to `x-mcp-original-user-id` and drops `expiration`. RabbitMQ would reject a copy that kept the client's `user_id`.
  - §7.1: the deadline is an upper bound, because RabbitMQ does not decrement `expiration` in the queue. A request without a usable `expiration` gets a default deadline.
  - §6.4 item 3: a fallback-keyed cancellation that names more than one exchange cancels none, and is never remembered.
  - §9.2: the vhost in `iss` is percent-encoded.
  - §5.2: a notification lacking `message_id` is still acted on.
- [docs/BINDING.md](./docs/BINDING.md): the draft binding specification for MCP 2026-07-28 over AMQP. It covers the 0-9.1 topology, the message mapping, mirror checking with its mismatch rule, the cancellation-affinity mechanism, delivery and dead-letter policy, the principal model, dual-era serving, and the mapping to OASIS AMQP 1.0 CSD01. Decision D-1 was ratified on 2026-10-28, so it is the design 2.0.0 is built against. It becomes normative when 2.0.0 implements it; 1.x behaviour is unchanged.

## [1.2.0] - 2026-10-22

Consolidates the AMQP transport that MCP Open Discovery runs in production into this package, which is now its canonical home. The normative wire behaviour is [docs/TRANSPORT_CONTRACT.md](./docs/TRANSPORT_CONTRACT.md).

### Security
- **Cross-client response leak fix** (first shipped in 1.1.1, below). The server keyed response routing by the client-chosen JSON-RPC id, so two concurrent clients that both sent `id: 1` could receive each other's responses. Request ids are now rewritten to a unique internal id before the SDK sees them, and the client's id is restored on the way out (ported from Open Discovery `7ba522f`).
- Clients no longer receive other clients' notifications. They bind only the server-notification namespace.

### Changed (wire)
- Notifications are split into `mcp.client-notification.*` (consumed by the server) and `mcp.server-notification.*` (consumed by clients), replacing the shared `mcp.notification.*`. Servers no longer consume their own notifications. **A 1.0/1.1 client and a 1.2 server still exchange requests and responses, but not notifications: upgrade both together.** MCP Open Discovery already uses the 1.2 wire format.
- The server transport rejects outbound requests. Previously they looped back into its own queue. The client transport rejects outbound responses. Previously they were published to an unbound routing key and dropped.

### Changed (API)
- `routingKeyStrategy` is now `(message, routingType) => string`, with `routingType` one of `request`, `client-notification` or `server-notification`. It was `(method, messageType)`.
- Default server `messageTTL` / `queueTTL` are now 1 h / 2 h, matching Open Discovery. The server no longer sets a default `prefetchCount`.
- `@modelcontextprotocol/sdk` moved to `peerDependencies` (`>=1.17.1 <2`).

### Added
- `AmqpServerRuntime` (alias `NativeAmqpRuntimeAdapter`). It owns the transport/server pair and recovers after the transport closes for good, attaching a fresh server from a factory each time with exponential backoff. It reports recovery state via `getStatus()`.
- A broker consumer cancel (`basic.cancel`) is treated as a connection failure on both transports, instead of leaving them silently "connected".
- Reconnect tears down the old connection first, at most one reconnect is scheduled at a time, and `onclose` fires exactly once.
- `ontransportclosed`, `getStatus()` and a `logger` option on the server transport. `AmqpServerTransport` / `AmqpClientTransport` are exported as aliases.
- Contract tests (`contract.test.ts`), ported from Open Discovery, and an end-to-end test through the real MCP SDK with two concurrent clients reusing request ids (`sdk-e2e.test.ts`).
- `docs/TRANSPORT_CONTRACT.md` and `docs/REARCHITECTURE_PLAN_2026-07-28.md` (now in `docs/history/`).

### Fixed (packaging)
- The build now emits `dist/index.js`, which `main` pointed at but which previously did not exist. The package also has an `exports` map, and a `prepare` script so `npm install github:VibeForge-Systems/amqp-mcp-transport#<ref>` builds on install.
- Examples build separately to `dist-examples/` (`npm run build:examples`).
- `npm run lint` works again: the ESLint config extended a non-existent config name.
- Removed the "fully compliant with 2025-11-25" and "bidirectional" claims. Servers cannot initiate requests over this transport.

## [1.1.1] - 2026-10-22

### Security
- **Fixed a cross-client response leak in `AMQPServerTransport`.** Response routing was keyed by the client-chosen JSON-RPC `id`. Every client numbers its requests from the same start, so when two clients had a request with the same id in flight, the second overwrote the first's `{replyTo, correlationId}` and a response could reach the wrong client. Request ids are now rewritten to a server-minted internal id before the SDK sees them, and the client's own id is restored on the response. The wire format is unchanged. Ported from MCP Open Discovery (`7ba522f`).
- Added a two-clients-same-id regression test, and an end-to-end test through the real MCP SDK with two concurrent clients (`sdk-e2e.test.ts`).

### Fixed (build/CI)
- `npm run build` now emits `dist/index.js` and `dist/index.d.ts`, which `main` and `types` point at. Before this, the build wrote them under `dist/src/`. Examples build separately to `dist-examples/` with `npm run build:examples`.
- `npm run lint` runs again. The ESLint config extended a config name that does not exist.

## [1.1.0] - 2026-02-16

### Fixed - MCP Specification Compliance

**All 28 audit findings have been successfully remediated** — The transport is now fully compliant with MCP specification 2025-11-25 and ready for production use.

#### Critical Fixes (Specification Compliance)

- **Wire Format Compliance (C1)**: Removed custom envelope wrapping. All messages now sent as raw JSON-RPC 2.0 with transport metadata in AMQP properties
- **SDK Contract Compliance (C2)**: Implemented proper handling of `TransportSendOptions.relatedRequestId` for response correlation
- **JSON-RPC Validation (C3)**: Invalid messages are now rejected instead of auto-fixed. Strict validation of `jsonrpc: "2.0"` field
- **Lifecycle Safety (C4)**: Added `closing` flag to prevent reconnection attempts after intentional `close()`
- **onclose Callback (C5)**: `onclose` now fires when max reconnection attempts are exhausted
- **SDK Callback Contract (C6)**: Removed custom getter/setter wrapper for `onmessage` - SDK now owns the callback directly

#### Critical Fixes (Reusability & Separation of Concerns)

- **Removed Application-Specific Logic (C7)**: Eliminated hardcoded tool categories (nmap, snmp, proxmox, etc.)
  - Default routing key format: `mcp.{messageType}.{method}` (e.g., `mcp.request.tools.list`)
  - Added optional `routingKeyStrategy` callback for custom routing implementations
  - Transport is now truly general-purpose and reusable across any MCP project

#### Major Fixes (Protocol & Lifecycle)

- **Single Message Format (M1)**: Removed dual-format detection. Only raw JSON-RPC accepted
- **Consolidated Consumption (M2)**: Single consumer per transport, eliminated duplicate message handling
- **Async Patterns (M3)**: Removed `await Promise.resolve()` anti-patterns
- **Response Routing (M4)**: Use `relatedRequestId` from SDK options for routing lookup
- **Memory Management (M5)**: Implemented TTL-based cleanup for routing info and pending requests
  - Automatic cleanup every 60 seconds prevents memory leaks in long-running sessions
- **Secure Session IDs (M6)**: Use `crypto.randomUUID()` for cryptographically secure session IDs
- **Content Type Headers (M7)**: All AMQP messages now include `contentType: 'application/json'`
- **Consistent Notification Routing (M8)**: Standardized notification routing key format
- **Shared Type Guards (M9)**: Consolidated JSON-RPC type detection in utilities

#### Moderate Fixes (Security & Robustness)

- **Message Size Validation (S1)**: Added configurable `maxMessageSize` (default 1 MB) to prevent memory exhaustion
- **JSON-RPC Schema Validation (S2)**: Strict validation of JSON-RPC 2.0 structure before processing
- **Configuration Factory (S3)**: Converted `DEFAULT_AMQP_CONFIG` to factory function to avoid stale environment reads
- **URL Scheme Validation (S4)**: Only `amqp://` and `amqps://` schemes accepted
- **Secure Defaults (S5)**: Updated examples to use `guest:guest` instead of hardcoded credentials

#### Minor Fixes (Code Quality & Maintenance)

- **Code Deduplication (T1-T3)**: Eliminated duplicate functions across transport files
  - `detectMessageType()`, `generateCorrelationId()`, and utilities consolidated in `amqp-utils.ts`
- **Modern JavaScript (T4)**: Replaced deprecated `String.prototype.substr()` with `.slice()`
- **Consistent Logging (T5)**: Removed emojis from log output for compatibility
- **Separation of Concerns (T6)**: Removed application-level `parseTransportMode()` logic
- **Test Coverage (T7)**: Added comprehensive integration tests for lifecycle and message flow
- **SDK Version (T8)**: Verified compatibility with current MCP SDK version

### Added

- `routingKeyStrategy` configuration option for custom routing key derivation
- `maxMessageSize` configuration option for message size validation
- TTL-based cleanup mechanism for routing information storage
- Comprehensive JSON-RPC 2.0 schema validation
- AMQP URL scheme validation (amqp:// and amqps:// only)
- Integration tests for bidirectional communication patterns

### Changed

- **Breaking**: Default routing key format changed from `mcp.request.{category}.{method}` to `mcp.{messageType}.{method}`
  - To maintain old behavior, provide a custom `routingKeyStrategy` function
- Session IDs now use `crypto.randomUUID()` instead of timestamp-based generation
- All AMQP messages include `contentType: 'application/json'` in properties
- `parseMessage()` utility now throws errors directly instead of returning success/error objects
- Routing info storage includes `timestamp` field for TTL-based cleanup

### Removed

- Custom `AMQPMessage` envelope type (messages sent as raw JSON-RPC 2.0)
- Hardcoded tool category mappings (nmap, snmp, proxmox, zabbix, etc.)
- Dual message format support (envelope vs direct)
- Application-specific `parseTransportMode()` utility
- Custom getter/setter wrapper for `onmessage` callback
- `getToolCategory()` utility function (replaced by configurable routing strategy)

### Documentation

- Added MCP specification 2025-11-25 compliance notes across all documentation
- Updated routing key examples to reflect new default format
- Added security best practices section in configuration guide
- Updated all code examples to use secure defaults (guest:guest credentials)
- Added wire format compliance notes throughout documentation
- Added examples of custom routing strategies for legacy compatibility

## [1.0.0] - 2025-09-15

First public release (curated history) — highlights:

- OD‑aligned AMQP MCP transport (client/server, routing, recovery, session management)
- Documentation overhaul (routing patterns, env mapping, Docker, examples, images)
- License switched to Apache‑2.0 and NOTICE added
- Cleanup of deprecated/bridge code and refined .gitignore
- Examples updated to new transport patterns

### Added

- Initial release of AMQP MCP Transport
- Enterprise-grade AMQP client transport (`AMQPClientTransport`)
- Enterprise-grade AMQP server transport (`AMQPServerTransport`)
- Comprehensive utility functions extracted from JavaScript implementations
- Full TypeScript support with strict type checking
- MCP SDK v1.0.0 compatibility
- Bidirectional pub/sub channels for distributed messaging
- Sophisticated correlation handling for async message routing
- Advanced error recovery and resilience patterns
- Session-based routing with load balancing support
- Performance monitoring and timeout management
- Tool category-based intelligent routing
- Comprehensive examples for client and server usage
- Docker Compose setup for local development
- Jest testing framework configuration
- ESLint configuration for code quality
- Comprehensive documentation and migration summary

### Features

- **Transport Interface Compliance**: Full implementation of MCP Transport interface
- **Protocol Agnostic**: Clean AMQP implementation (removed RabbitMQ branding)
- **Enterprise Patterns**: Advanced correlation, routing, and error recovery
- **Type Safety**: Complete TypeScript types with compile-time validation
- **Utility Functions**: Extracted enterprise-grade utilities from working implementations
- **Configuration Validation**: Comprehensive AMQP configuration validation
- **Health Checking**: Connection health monitoring and status reporting
- **Message Parsing**: Robust JSON message parsing with error handling
- **Structured Logging**: Enterprise-grade logging utilities for debugging

### Development

- TypeScript 5.4+ support
- Node.js 18+ compatibility
- ESLint configuration for code quality
- Jest testing framework setup
- Docker development environment
- Comprehensive build and development scripts

### Documentation

- Complete README with usage examples
- Migration summary documenting JavaScript to TypeScript transition
- Contributing guidelines
- Comprehensive inline documentation
- Example implementations

### Migration

- Successfully migrated from JavaScript implementations to TypeScript
- Extracted all essential functionality from legacy implementations
- Preserved enterprise patterns discovered through code analysis
- Clean separation of transport vs. application concerns
- Deprecated legacy files with preservation for reference

