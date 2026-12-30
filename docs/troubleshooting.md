# Troubleshooting

The failures that happen with 1.x, what each one means, and what fixes it. Exchange and queue names
below assume `exchangeName: "mcp.examples"` and `queuePrefix: "mcp.example"`.

## The first check: the management UI

Most problems show up in RabbitMQ's management UI (<http://localhost:15672> with the bundled
compose file), or in `rabbitmqctl list_bindings`.

- **Exchanges** should list `mcp.examples.mcp.routing`, a durable topic exchange.
- **Its bindings** should include one queue named `mcp.example.requests.<uuid>`, bound twice: to
  `mcp.request.#` and to `mcp.client-notification.#`. That queue is the server. No such queue
  means no server is running on this exchange.
- **Each connected client** adds two server-named `amq.gen-…` queues: a reply queue, bound only
  to the default exchange like every queue, and a notification queue bound to
  `mcp.server-notification.#`.

## `connect()` rejects

The SDK calls `transport.start()`, so broker errors surface from `client.connect()` or
`server.connect()`.

| Error | Cause |
| --- | --- |
| `ECONNREFUSED` | Nothing listens at the host and port in `amqpUrl`. Check that the broker runs, and the port: 5672 for `amqp://`, usually 5671 for `amqps://`. |
| `connect ETIMEDOUT` | The host did not answer within `connectTimeout` (30 seconds by default), or something other than a broker accepted the connection. |
| `Invalid AMQP URL`, or `… has an '@' after its host` | Usually a reserved character such as `/`, `#`, `?` or `@` in the password. Percent-encode it. The error never quotes the URL. |
| `ACCESS_REFUSED` (403) | Wrong username or password. RabbitMQ's `guest` user can only connect from localhost. |
| `NOT_ALLOWED` (530) on vhost | The virtual host in the URL path does not exist, or the user has no permissions on it. |
| `PRECONDITION_FAILED` (406) on the exchange | Something else declared `mcp.examples.mcp.routing` with a different type or durability. Delete it, or pick another `exchangeName`. |
| `Exchange '…' does not exist, …` | A client's account may not declare the exchange, and no server has yet. Start the server first. |
| TLS errors such as `self-signed certificate` | The broker's certificate does not chain to a trusted CA. Pass the CA in `socketOptions.ca`. `certificate required` means the broker wants a client certificate: `socketOptions.cert` and `key`. A TLS handshake against a plain `amqp` port fails too. |
| `Invalid AMQP server transport configuration` | Thrown by the server constructor: a URL scheme other than `amqp:` or `amqps:`, `reconnectDelay` under 1000, `maxReconnectAttempts` or `prefetchCount` under 1, or an unusable `maxInFlightRequests`, `maxRoutes`, `allowedReplyQueues`, `bindingCheckInterval` or `connectTimeout`. Under `AmqpServerRuntime` it arrives in `start()`'s `result.error` instead, and recovery retries it forever. |

## Calls fail at once with `No MCP server is bound to exchange '…'`

The error is `MCP error -32000`, with `data.reason` `"no-route"`. From 1.5.0, `client.connect()`
fails this way too, because it sends `initialize` (`data.routingKey` is `mcp.request.initialize`).
No queue was bound for the request's routing key, so the broker returned the request. Either:

1. **No server is bound to the exchange.** The two sides use different `exchangeName` values, or
   the server is not running. `data.exchange` names the exchange the client used. Check the
   bindings above.
2. **A custom `routingKeyStrategy` left its namespace.** `data.routingKey` shows the key. A request
   key must start with `mcp.request.`. The transport also logs a warning the first time.

## Calls fail at once with `Server busy: too many requests in progress`

The error is `MCP error -32010`, with `data.reason` `"server-busy"`. The server already had
`maxInFlightRequests` requests in progress (100 by default), so it did not run this one. Retry it
after a delay. If it happens under normal load, raise `maxInFlightRequests`. A tool that never
finishes holds its place until the client cancels or `messageTTL` passes.

## Calls hang, then fail with `MCP error -32001: Request timed out`

The SDK gave up after its request timeout, 60 seconds unless you passed `timeout`. The request
reached a server, but no response came back:

1. **The server went away mid-request,** or its transport was rebuilt. In-flight requests are
   never answered. Retry.
2. **The tool is slower than the timeout.** Pass a larger `timeout` to the call. From 1.5.0, on
   both sides, the SDK's cancellation aborts the tool's `extra.signal`; a tool that ignores it
   still runs to completion.
3. **The server refused the request** because it was not valid JSON-RPC or lacked `replyTo` or
   `correlationId`, or because its `replyTo` is not an allowed reply queue. Its `onerror` says so.
   This package's client never sends one. For a client of your own that uses a named reply queue,
   add the name to the server's `allowedReplyQueues`.
4. **The response was dropped.** A response over the client's `maxMessageSize` is discarded. See
   below.

## `Request timeout after 30000ms` in `onerror`, but the call succeeds

The transport's `responseTimeout` (30 seconds by default) expired before the response arrived. It
only reports; the response is still delivered and the call still completes. `responseTimeout`
applies to every request on the transport, so set it above your longest per-call `timeout`.

## Every request is answered twice, or tools run twice

Two servers are bound to the same exchange. A topic exchange copies each request to every bound
queue, so both servers run it. The client takes the first response and reports the second
through `onerror` as `Dropped a message from the reply queue that answers no request in progress`. Give each server its own
`exchangeName`.

## `getServerCapabilities()` returns `undefined`

The client is older than 1.5.0. Before 1.5.0, `AMQPClientTransport` set a public `sessionId`, and
`Client.connect()` reads a set `sessionId` as a reconnect and skips `initialize`, so the client
never learned the server's capabilities, version or instructions. Calls still worked, because the
server gates nothing on `initialize`, but `enforceStrictCapabilities` failed every call that needs
a capability. Upgrade the client to 1.5.0, which has no `sessionId` and runs the handshake. The
server's version does not matter: every 1.x server answers `initialize`.

## `Server-initiated requests are not supported over the AMQP transport`

A tool handler asked the client for something: sampling (`createMessage`), elicitation
(`elicitInput`) or `roots/list`. Those are server-to-client requests, which 1.x does not carry.
The handler has to work without them.

## `Incoming message exceeds maxMessageSize`, or `Incoming notification exceeds…`

The receiving side dropped a message over `maxMessageSize`, 1 MiB by default. A server rejects it
without requeue. A client discards it, so the call then times out. Raise `maxMessageSize` on the
side that receives the large messages: the client for large tool results, the server for large
arguments.

## The server stops answering after a broker restart

The transport retries every `reconnectDelay` (5 seconds) up to `maxReconnectAttempts` (10), about
50 seconds in all. After that it closes for good. A client reports `Maximum reconnection attempts
exceeded` through `onerror`. A server reports nothing through `onerror`: it fires
`ontransportclosed` with the last connection error, and `getStatus().error` shows it.

A server on a bare transport stays down. Run it under `AmqpServerRuntime`, which keeps rebuilding
it, or raise `maxReconnectAttempts` to cover your longest outage. `getStatus().recovery` shows the
runtime's next retry.

## `AMQP broker cancelled the consumer on '…'`

The broker cancelled the transport's consumer, usually because its queue was deleted. The
transport treats this as a connection failure and reconnects. Requests in flight are not
answered.

## `The server is no longer bound to exchange '…'`

The exchange was deleted, or the server's bindings were removed, while the server was connected. The
transport treats this as a connection failure: it reconnects, declares the exchange and binds
again. Find out what deletes the exchange. If the exchange had topic permissions, RabbitMQ deleted
them with it, so set them again. Clients that were connected must reconnect to receive server
notifications again; their requests work without that.

## `Binding check disabled: this account may not publish …`

The server's account has topic permissions that do not allow `mcp.request.binding-check`. The server
works, but cannot notice a deleted exchange. Allow that key, or set `bindingCheckInterval: 0` to
stop the warning.

## A client receives notifications it did not cause

Expected in 1.x. Server notifications are broadcast: every client on the exchange receives every
`notifications/message`, progress notification and `list_changed`.

Progress can be misattributed. The SDK uses a request's id as its progress token, and every client
numbers its requests from 0, so a client with request 3 in flight also receives another client's
progress for token 3, and passes it to its own `onprogress`. The SDK reports progress for a token
it is not waiting on through `onerror`.

## `ERR_REQUIRE_ESM`

The package is ESM. Node 20.19 and later, or 22.12 and later, can `require()` it. On older Node,
use `import()`.

## Still stuck

Open an issue at <https://github.com/VibeForge-Systems/amqp-mcp-transport/issues> with the
transport options (without credentials), the error, the broker version, and the exchange's
bindings.
