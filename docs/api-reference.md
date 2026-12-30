# API reference

Everything `@vibeforge-systems/amqp-mcp-transport` exports, for 1.x. The wire behaviour behind it
is [TRANSPORT_CONTRACT.md](./TRANSPORT_CONTRACT.md). For a guided tour, read
[getting-started.md](./getting-started.md) first.

| Entry point | Contents |
| --- | --- |
| `@vibeforge-systems/amqp-mcp-transport` | The transports, `AmqpServerRuntime`, the utilities and their types |
| `@vibeforge-systems/amqp-mcp-transport/binding` | binding-core, the pure wire rules of the draft 2.x binding |

## AMQPClientTransport

```ts
new AMQPClientTransport(options: AMQPClientTransportOptions)
```

An MCP SDK `Transport` for a `Client`. `AmqpClientTransport` is the same class.

- **The constructor throws** if `amqpUrl`, `exchangeName` or `serverQueuePrefix` is missing.
- **`start()`** connects, looks up the exchange, and declares an exclusive reply queue and an exclusive
  notification queue bound to `mcp.server-notification.#`. `Client.connect()` calls it. It is
  idempotent and rejects if the broker is unreachable. It declares the exchange only when it does
  not exist, and rejects if the account may not.
- **`send(message)`** publishes a request under `mcp.request.<method>` with `replyTo`, a new
  `correlationId` and `mandatory: true`, or a notification under
  `mcp.client-notification.<method>`. It throws `Transport not connected` while disconnected, and
  throws for a JSON-RPC response, since servers send no requests over this transport.
- **Only notifications are accepted from the notification queue.** A request or response published
  there is dropped and reported through `onerror`. Server notifications are not authenticated.
- **Only answers to its own requests are accepted from the reply queue**: a response with the
  `correlationId` and id of a request in progress. Anything else is dropped and reported through
  `onerror`.
- **A request the broker returns unrouted fails at once.** The transport answers it with a
  JSON-RPC error for the request's own id: `code` `-32000`, and `data`
  `{ reason: "no-route", exchange, routingKey, replyCode, replyText }`. The SDK rejects the call
  with an `McpError` carrying that code and data.
- **`close()`** stops reconnecting, forgets pending requests, closes the channel and connection,
  and fires `onclose` once.
- **There is no `sessionId`** (removed in 1.5.0). `Client.connect()` reads a set `sessionId` as
  a reconnect and skips `initialize`, so the client has none, and the SDK runs the handshake. A
  private client-local UUID prefixes each request's `correlationId` instead. `connect()` sends
  `initialize`, so it needs a server bound to the exchange: with none, it rejects at once with the
  no-route error described above.
- **`onmessage`, `onerror`, `onclose`** are the SDK's callbacks.

Reconnecting gives the client a new reply queue, so a response to a request sent before the
reconnect never arrives.

## AMQPServerTransport

```ts
new AMQPServerTransport(options: AMQPServerTransportOptions)
```

An MCP SDK `Transport` for an `McpServer` or `Server`. `AmqpServerTransport` is the same class.

- **The constructor throws** if `amqpUrl`, `exchangeName` or `queuePrefix` is missing, or if
  `validateAmqpConfig` reports an error.
- **`start()`** connects and consumes from `${queuePrefix}.requests.<sessionId>`, an exclusive,
  auto-deleting, non-durable queue bound to `mcp.request.#` and `mcp.client-notification.#`.
  `server.connect()` calls it. It is idempotent and rejects if the broker is unreachable.
- **`send(message, options)`** answers a request on the requesting client's reply queue, or
  publishes a notification under `mcp.server-notification.<method>`. It throws for a request
  (§5 of the contract), for a response with no stored routing entry, and for a response while
  disconnected. A notification while disconnected is dropped, and the promise resolves.
- **Requests over `maxInFlightRequests` get a busy error**: `code` `-32010`
  (`SERVER_BUSY_ERROR_CODE`) and `data` `{ reason: "server-busy" }`. They did not run, so they are
  safe to retry. The `logger` gets one warning a minute at most while this happens.
- **It checks its own binding** every `bindingCheckInterval`. If the exchange was deleted, the
  transport reports itself disconnected and reconnects, which declares and binds it again.
- **It refuses** a message that is not a valid JSON-RPC request or notification, a request without
  both `replyTo` and `correlationId`, a `replyTo` that is not an allowed reply queue, and an id that is not a finite number or a string of at most
  256 characters. Each is dropped and reported through `onerror`.
- **`close()`** stops reconnecting, clears the routing store, closes the channel and connection,
  and fires `onclose` and `ontransportclosed` once.
- **`getStatus()`** returns an `AmqpTransportStatus`: `connected`, `exchange`, `queuePrefix`,
  `reconnectAttempts` (0 while connected) and the last connection error. A refused message is not one.
- **`sessionId`** is the endpoint-instance id that names the queue. It is not an MCP session.
- **`ontransportclosed(error?)`** fires once when the transport closes for good: on `close()`, or
  when reconnecting has run out of attempts. `AmqpServerRuntime` uses it.

Before the SDK sees a request, the transport replaces its id with a unique internal id, and it
restores the client's id on the response. A routing entry is dropped when its request is
cancelled, when sending its response fails, or after `messageTTL`.

## AmqpServerRuntime

```ts
new AmqpServerRuntime<TServer extends ConnectableServer>(options?: {
  logger?: TransportLogger;
  onRecoveryChange?: (status: AmqpRecoveryStatus) => void;
})
```

Owns one `AMQPServerTransport` and the server bound to it, and rebuilds both after the transport
closes for good. `NativeAmqpRuntimeAdapter` is the same class.

`onRecoveryChange` is called with the recovery status each time recovery starts waiting, makes an
attempt, succeeds (`idle`) or ends (`stopped`: `stop()` was called, or the retries ran out). An
exception it throws is logged and has no other effect.

| Method | Returns | Does |
| --- | --- | --- |
| `start(factory, config)` | `Promise<AmqpRuntimeStartResult>` | Attaches a transport and a server from `factory.create()`. Never throws: a broker failure, an invalid config or a throwing `create()` returns `{ started: false, error }` and schedules recovery, which retries even an invalid config. Returns `{ started: false }` without connecting when `config.enabled` is `false`. |
| `stop()` | `Promise<void>` | Cancels recovery, closes the transport and releases the server. |
| `getStatus()` | `AmqpTransportStatus` | The attached transport's status, or `{ enabled, connected: false }` while none is attached, plus `recovery`: `state` (`disabled`, `idle`, `waiting`, `attempting`, `stopped`), `retryCount`, `nextRetryAt`, `lastAttemptAt`, `lastError`. |
| `send(notification, options?)` | `Promise<void>` | Publishes a server notification through the current transport. While the runtime is recovering and has none, the notification is dropped. Throws before `start()` and after `stop()`. |

**`AmqpServerFactory<TServer>`** has `create(): Promise<TServer>`, called on every attach, and an
optional `release(server)`, called when that server's transport has gone. Return a new server
from every `create()`.

**`AmqpRuntimeConfig`** uses Open Discovery's field names:

| Field | Default | Maps to |
| --- | --- | --- |
| `enabled` | required | `false` makes `start()` a no-op |
| `url`, `exchange`, `queuePrefix` | required | `amqpUrl`, `exchangeName`, `queuePrefix` |
| `prefetch` | none | `prefetchCount` |
| `maxInFlightRequests`, `maxRoutes`, `allowedReplyQueues`, `bindingCheckInterval`, `connectTimeout`, `socketOptions`, `reconnectDelay`, `maxReconnectAttempts`, `messageTTL`, `queueTTL`, `maxMessageSize`, `routingKeyStrategy` | as the server transport | the transport option of the same name |
| `autoRecoveryEnabled` | `true` | `false` disables runtime recovery |
| `recoveryRetryInterval` | 30 000 ms | first delay after the transport closes |
| `recoveryBackoffMultiplier` | 1.5 | growth per failed attempt |
| `recoveryMaxRetryInterval` | 300 000 ms | cap on the delay |
| `recoveryMaxRetries` | -1 | -1 retries forever |
| `mode` | none | optional, and only `'amqp'`: accepted for Open Discovery compatibility |

## Options

`AMQPTransportOptions` are shared. `AMQPClientTransportOptions` and `AMQPServerTransportOptions`
extend them.

| Option | Client default | Server default | Meaning |
| --- | --- | --- | --- |
| `amqpUrl` | required | required | `amqp://` or `amqps://` URL, passed to `amqplib.connect()` unchanged |
| `exchangeName` | required | required | Prefix of the topic exchange `${exchangeName}.mcp.routing` |
| `serverQueuePrefix` | required | | Required, not used for routing in 1.x |
| `queuePrefix` | | required | Prefix of the server's queue name |
| `reconnectDelay` | 5 000 ms | 5 000 ms | Delay between reconnect attempts. The server requires at least 1 000. |
| `maxReconnectAttempts` | 10 | 10 | Attempts before the transport closes for good. The server requires at least 1. |
| `prefetchCount` | 10 | none (unlimited) | Unacknowledged deliveries per consumer. Not a limit on work: the server acknowledges a request before its handler finishes. |
| `maxInFlightRequests` | | 100 | Requests the server works on at once. More are answered with a busy error. |
| `maxRoutes` | | 10 000 | Cap on stored routing entries, for servers that raise `maxInFlightRequests`. Same answer. |
| `connectTimeout` | 30 000 ms | 30 000 ms | How long opening a connection may go without an answer from the broker. 0 waits indefinitely. |
| `socketOptions` | none | none | `AmqpSocketOptions`: Node's TLS options (`ca`, `cert`, `key`, `servername`, …) and `noDelay`, `keepAlive`, `keepAliveDelay`, `clientProperties`, `credentials`. Passed to `amqplib.connect()`. `connectTimeout` wins over a `timeout` here. |
| `allowedReplyQueues` | | `[]` | More `replyTo` names the server may answer on: exact names, or prefixes ending in `*`. `amq.gen-*` and direct reply-to are always allowed. |
| `bindingCheckInterval` | | 30 000 ms | How often the server checks that its queue is still bound. At least 1 000, or 0 for never. |
| `messageTTL` | 60 000 ms | 3 600 000 ms | `x-message-ttl` on the transport's queues. The server also drops unanswered routing entries after it. |
| `queueTTL` | 300 000 ms | 7 200 000 ms | `x-expires` on the transport's queues |
| `maxMessageSize` | 1 048 576 bytes | 1 048 576 bytes | Larger inbound messages are dropped and reported through `onerror` |
| `responseTimeout` | 30 000 ms | | Stops tracking an unanswered request and reports it through `onerror`. The SDK call fails on its own timeout. |
| `routingKeyStrategy` | default | default | `(message, routingType) => string`. Must keep each key inside its namespace. A key outside it is logged once per namespace. |
| `logger` | stderr | stderr | `TransportLogger`: `debug`, `info`, `warn`, `error`. The default prints warnings and errors. |

## Utilities

The routing helpers are what the transports themselves use.

| Export | Signature | Does |
| --- | --- | --- |
| `routingExchangeName` | `(exchangeName) => string` | `${exchangeName}.mcp.routing` |
| `ROUTING_PATTERNS` | `{ request, clientNotification, serverNotification }` | The three binding patterns |
| `defaultRoutingKeyStrategy` | `(message, routingType) => string` | `mcp.<routingType>.<method>`, with `/` as `.` |
| `getRoutingKey` | `(message, routingType, strategy?) => string` | Applies `strategy`, or the default |
| `normalizeMethodForRouting` | `(method) => string` | Replaces `/` with `.` |
| `parseMessage` | `(content: Buffer \| string) => ParseResult` | Parses and validates; never throws. Its error does not quote the content. |
| `validateJSONRPC` | `(obj: unknown) => JSONRPCMessage` | Throws unless `obj` has `jsonrpc: "2.0"` and either a string `method` or a `result` or `error`. It does not check `id`. |
| `detectMessageType` | `(message) => 'request' \| 'response' \| 'notification'` | Classifies a message |
| `isJSONRPCRequest`, `isJSONRPCNotification` | type guards | |
| `sanitizeJsonRpcMessage` | `(message) => JSONRPCMessage` | Copies a message, sets `jsonrpc: "2.0"` if missing and removes `_rabbitMQ*` keys |
| `validateAmqpConfig` | `(config) => string[]` | The server constructor's checks; empty when valid. It never quotes `amqpUrl`. |
| `redactAmqpUrl` | `(text, knownUrl?) => string` | Replaces the user name and password of every AMQP URL in `text` with `***`, unencoded reserved characters included |
| `getAmqpErrorKind` | `(error: unknown) => 'message' \| 'connection' \| undefined` | Whether an error from a transport concerns one message or the connection. `undefined` for an error that is not a transport's. |
| `SERVER_BUSY_ERROR_CODE` | `-32010` | The code of the server's busy error |
| `generateSessionId`, `generateCorrelationId` | `() => string`, `(sessionId) => string` | The ids the transports use |
| `createDefaultLogger` | `(scope) => TransportLogger` | The default stderr logger |
| `getDefaultConfig` | `() => DefaultAMQPConfig` | Reads `AMQP_URL`, `AMQP_QUEUE_PREFIX`, `AMQP_EXCHANGE` and other `AMQP_*` variables. Its keys are those variable names, not option names, and its defaults (exchange `mcp.notifications`, prefetch 1) are not the transports'. |
| `createLogEntry` | `(transport, sessionId, operation, data?) => LogEntry` | A timestamped log record |

**Kept for Open Discovery compatibility.** Prefer `getStatus()`.

- `testAmqpConnection(transport)` opens a channel on `transport.connection`, declares a
  `mcp.heartbeat` fanout exchange on the broker and publishes to it. TypeScript rejects passing
  either transport class, whose `connection` is private; from JavaScript it runs.
- `getAmqpStatus` reports `connected: true` for any non-null argument. It does not check a
  connection.

## Types

Besides the option and config types above, the package exports these for TypeScript:

| Type | What it is |
| --- | --- |
| `AmqpTransportStatus`, `AmqpRecoveryStatus`, `AmqpRecoveryState` | What `getStatus()` returns |
| `AmqpRuntimeConfig`, `AmqpRuntimeStartResult`, `AmqpServerFactory`, `AmqpServerRuntimeOptions` | `AmqpServerRuntime`'s inputs and result |
| `ConnectableServer` | Anything with `connect(transport)`: `McpServer` and `Server` |
| `RuntimeManagedTransport` | The part of a server transport the runtime uses |
| `AMQPConnection`, `ConnectionState` | The connection shape the transports need, and their connection state |
| `AmqpSocketOptions`, `AmqpErrorKind` | The `socketOptions` type, and the result of `getAmqpErrorKind` |
| `RoutingKeyStrategy`, `RoutingMessageType`, `TransportLogger` | The strategy, its namespaces, and the logger |
| `ParseResult`, `DefaultAMQPConfig`, `LogEntry`, `HealthCheckResult`, `AMQPStatus`, `AutoRecoveryConfig` | The utilities' results and inputs |
| `JSONRPCMessage`, `JSONRPCNotification`, `RequestId`, `MessageExtraInfo`, `Transport`, `TransportSendOptions` | Re-exported from the SDK |

## binding-core

`@vibeforge-systems/amqp-mcp-transport/binding` is the wire rules of the draft
[BINDING.md](./BINDING.md) as pure functions: no `amqplib`, no SDK, no I/O. A profile translates
its client library's message into an `InboundEnvelope`, asks binding-core what to do with it, and
performs the I/O itself. 1.x does not use it. The 2.0.0 serving engine will.

| Area | Main exports | BINDING |
| --- | --- | --- |
| Names and topology | `assertBindingNames`, `routingKeyFor`, `topologyNames`, `serverTopology`, `exchangeNames`, `eraOfExchange` | §2, §4 |
| Mirrors | `checkMirrors`, `expectedNameMirror`, the `HEADER_*` names | §5.2, §8 |
| Deadlines | `parseExpiration`, `requestDeadline`, `listenLifetimeMs` | §6.3, §7.1 |
| Inbound classification | `classifyInbound` | §6.1, §7.1, §7.4, §8 |
| Cancellation | `ExchangeRegistry` | §6.1, §6.4 |
| Outbound envelopes | `buildClientRequest`, `buildClientNotification`, `buildServerMessage`, `buildDeadLetter` | §4.2, §5.2, §7.4 |
| Principal | `authInfoFor` | §9.1, §9.2 |
| Redelivery | `redeliveryAction` | §7.2 |
| Errors | `errorResponse`, `HEADER_MISMATCH`, the dead-letter reasons | §7.4, §8 |

Each export's TSDoc states its rule. The binding is a draft, so these may change before 2.0.0.
