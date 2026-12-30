# AMQP transport contract (v1.x)

- **Status:** Normative for 1.x of this package. The tests in
  `src/transports/__tests__/contract.test.ts` carry each clause by number.
- **Origin:** This is MCP Open Discovery's ratified AMQP extension-transport contract (its
  `docs/AMQP_SESSION_MODEL.md` §6, ratified 2026-08-19), with three changes:
  1. It adds the client-side rules that contract did not need, because Open Discovery ships no
     client.
  2. It makes the server transport *reject* outbound requests (§5) rather than relying on its
     callers never to send one.
  3. It records the wire changes from 1.0.0 (§7).
- **Scope:** The 2025-era MCP protocol, served through SDK v1. The move to the stateless MCP
  2026-07-28 protocol was planned in
  [the re-architecture plan](./history/REARCHITECTURE_PLAN_2026-07-28.md), which proposed
  superseding §1, §4 and §6 below. The draft 2.x binding is [BINDING.md](./BINDING.md). Until
  2.0.0 ships, this document is what the code does.

## Topology

All traffic uses one topic exchange, `${exchangeName}.mcp.routing` (durable). There are three
routing namespaces:

| Namespace | Published by | Consumed by |
|---|---|---|
| `mcp.request.<method>` | clients | the server endpoint |
| `mcp.client-notification.<method>` | clients | the server endpoint |
| `mcp.server-notification.<method>` | the server | every client |

`<method>` is the JSON-RPC method with `/` replaced by `.`. A custom `routingKeyStrategy` may
change the suffix, but it MUST keep each message inside its namespace's binding pattern.

Nothing enforces this. A key outside the pattern matches no queue, so the broker drops the
message, or returns it if it is a request (§6). Each transport logs a warning the first time its
strategy returns such a key for a namespace, and still publishes the message.

Responses never touch the exchange. They go straight to the requesting client's reply queue.

The server declares the exchange. A client only looks it up (from 1.6.0), so it needs no configure
permission on it. When the exchange does not exist yet, the client declares it with the same
arguments if its account may, and fails otherwise.

## 1. Endpoint, not session

The server exposes one AMQP endpoint per transport instance:

- an exclusive, auto-deleting request queue named `${queuePrefix}.requests.<instance-id>`;
- bound to `mcp.request.#` and `mcp.client-notification.#`, and to nothing else.

**Exactly one AMQP-enabled server may serve a given exchange.** A topic exchange copies each
message to every matching queue, so a second server would receive and answer every request too.

`sessionId` on the server transport is an endpoint-instance id. It names the queue and
namespaces internal request ids. It is never negotiated, and it never appears on the wire.

## 2. Per-request correlation

- **Every request MUST carry `replyTo` and `correlationId` message properties.** The response
  is sent to `replyTo` with the same `correlationId` and the client's own JSON-RPC id. The server
  refuses a request without both properties (from 1.6.0): it is dropped as §6 describes and does
  not run.
- **The server answers only on a reply queue** (from 1.6.0). It accepts a `replyTo` that is a
  broker-generated queue name (`amq.gen-*`, which is what the 1.x client uses) or the broker's
  direct reply-to (`amq.rabbitmq.reply-to.*`), and refuses a request with any other. The server
  option `allowedReplyQueues` adds names. A server's own request queue, any name that starts with
  `${queuePrefix}.requests.`, is refused whatever that option says.
- **A client accepts from its reply queue only the answer to a request it has in progress** (from
  1.6.0): a response with the request's `correlationId` and JSON-RPC id, once. It drops anything
  else and reports it through `onerror`. An answer that arrives after `responseTimeout` is still
  accepted.
- **A request's id is a finite number or a string of at most 256 characters** (from 1.6.0). The
  server refuses any other id.
- **The server never keys response routing by the client-chosen JSON-RPC id.** Every client
  numbers its requests from the same starting point, so two concurrent clients routinely send
  `id: 1`.
  - Before the SDK sees a request, the transport rewrites its id to a globally unique internal
    id.
  - It stores `{replyTo, correlationId, originalId}` under that internal id.
  - On the way out it restores `originalId`.
  - Each routing entry is consumed by exactly one response.
  - Keying by the raw id leaks one client's results to another. That was the
    `amqp-routing-store-id-collision` defect, live in this package through 1.1.0.
- **A cancellation names its request by that request's `correlationId`** (from 1.5.0).
  - A client sending `notifications/cancelled` sets header `mcp-request-message-id` to the
    `correlationId` of the request it cancels. The 1.x client does so for any request it has sent
    and not yet had answered, even past `responseTimeout`.
  - The server matches the header, as an exact string, against the requests it has in flight,
    and hands the SDK the cancellation with `params.requestId` set to that request's internal id,
    so the SDK aborts that handler's signal. It releases the request's routing entry, since the
    SDK sends no response for a cancelled request. When the request carried `user_id`,
    the cancellation must carry the same one (from 1.6.0). When only the cancellation carries it,
    it is not compared.
  - A cancellation without the header, or naming no request in flight, is acked and dropped.
    MCP lets a receiver ignore a cancellation, and a raw `params.requestId` never identifies a
    request across clients.
  - This is the key [BINDING.md](./BINDING.md) §11 rule 5 defines for the legacy era, so a 2.0.0
    server serving 1.x clients matches it the same way.

## 3. No protocol session

`initialize` is answered like any request but gates nothing. A request is served regardless of
any prior `initialize` on the endpoint.

All clients share one endpoint, so negotiated state (protocol version, client capabilities) is
last-writer-wins. Clients MUST NOT assume it persists between requests.

**The client performs the handshake** (from 1.5.0).
- `AMQPClientTransport` exposes no `sessionId`. The SDK's `Client.connect()` reads a set
  `sessionId` as a reconnect and skips `initialize`, so the client MUST NOT set one. A private
  per-instance UUID namespaces its `correlationId`s instead, and never names a session.
- `Client.connect()` therefore sends `initialize` under `mcp.request.initialize`, records the
  server's capabilities, version, instructions and protocol version, and then sends
  `notifications/initialized` under `mcp.client-notification.notifications.initialized`.
- `initialize` is a request, so it is published `mandatory` (§6). With no server bound, the
  broker returns it and `connect()` rejects at once with the no-route error, and the SDK closes
  the transport. The caller retries.
- Before 1.5.0 the client set a public `sessionId`, so `Client.connect()` sent nothing and
  resolved with no server bound. Because the server gates nothing on `initialize`, those clients
  are still served.

## 4. Notifications are broadcast

Server notifications publish under `mcp.server-notification.<method>` to every subscribed
client. This includes `*/list_changed`, `notifications/message` and progress. There is no
per-client addressing. A notification related to a request does not consume that request's
routing entry.

Clients bind only `mcp.server-notification.#`, so they never receive other clients'
notifications.

**A client accepts only notifications from that namespace** (from 1.6.0): a message with a string
`method` and without `id`, `result` or `error`. It drops anything else and reports it through
`onerror`. Server notifications are not authenticated in 1.x. A client cannot tell the server's
from one that another publisher with write permission on the exchange sent.

**While the server is not connected, a notification is dropped** (from 1.6.0): `send()` resolves
and publishes nothing. A response sent while not connected still rejects.

## 5. No server-initiated requests

Servers do not send JSON-RPC requests over this transport. Sampling and elicitation are
therefore unavailable.

- `AMQPServerTransport.send()` rejects a request instead of publishing it into the request
  namespace, which its own queue consumes.
- `AmqpServerRuntime.send()` accepts notifications only.
- `AMQPClientTransport.send()` rejects JSON-RPC responses, since nothing consumes them.

## 6. Delivery bounds

- **Dropped messages.** A message over `maxMessageSize` (default 1 MiB), one that is not JSON,
  and one that fails JSON-RPC validation is dropped, with no dead-letter exchange. The server
  nacks it without requeue. The client acks it and discards it. Both report it through `onerror`,
  in text that does not quote the message. It does not change the connection's reported state.
  - The server accepts only valid JSON-RPC requests and notifications (from 1.6.0). It drops
    responses, since it never sends a request (§5), and requests that §2 refuses.
- **Requests in progress** (from 1.6.0). The server works on at most `maxInFlightRequests` requests
  at once (default 100). It answers a request over the limit at once, at its `replyTo`, with a
  JSON-RPC error for the request's own id, and does not run it:
  - `code` is `-32010`;
  - `data` is `{ reason: "server-busy" }`.

  A request is in progress until it is answered or cancelled, until its response fails to be sent,
  or until `messageTTL` has passed. `maxRoutes` (default 10,000) caps the stored routing entries in
  the same way, whatever `maxInFlightRequests` allows.
- **Acknowledgement.** The server acks a request when it hands it to the SDK, before its handler
  finishes. A request whose server dies is therefore not redelivered, and `prefetchCount` does not
  limit how many requests run at once.
- **Unroutable requests.** The client publishes every request `mandatory: true`. When no queue
  is bound for a request's routing key, because no server is running or a custom strategy left
  the namespace, the broker returns it (`basic.return`, 312 `NO_ROUTE`). The client then fails
  that request at once with a JSON-RPC error for the request's own id:
  - `code` is `-32000`, the MCP SDK's `ErrorCode.ConnectionClosed`;
  - `data` is `{ reason: "no-route", exchange, routingKey, replyCode, replyText }`.

  The request's transport timer stops with it. Client notifications are not published
  `mandatory`; one that no server receives is dropped.
- **Lost binding** (from 1.6.0). Deleting the exchange removes the server's bindings and leaves its
  queue, consumer and connection in place. Every `bindingCheckInterval` (default 30 s, 0 turns it
  off) the server publishes one JSON-RPC notification, `notifications/binding-check`, `mandatory`
  under `mcp.request.binding-check`, and expects it on its own queue.
  - No client binds that namespace. The server consumes its own message without passing it on or
    counting it. Any other receiver ignores it, as a notification it does not know.
  - The binding is lost when the broker returns the message, when the exchange does not exist, or
    when two checks in a row do not arrive and nothing else does. That is a connection failure: the
    transport reports itself disconnected and recovers, which declares and binds again.
  - An account that may not publish that key turns the check off, with one logged warning.
- **TTLs.** The endpoint queue declares `x-message-ttl` (default 1 h) and `x-expires`
  (default 2 h).
- **Recovery.**
  - *In-transport reconnect* keeps the same instance id and queue name. It tears down the old
    connection first.
  - *Runtime recovery* (`AmqpServerRuntime`), after the transport has closed for good, attaches
    a new transport and a new server from the factory. In-flight requests are never answered;
    clients own timeout and retry.
- **Consumer cancel.** A broker-side consumer cancel (`basic.cancel`, e.g. the queue was deleted)
  is treated as a connection failure. The transport reports itself disconnected and recovers.
  It does not stay silently "connected" while nothing can arrive.

## 7. Wire changes from 1.0.0

The 1.0.0 package used a single `mcp.notification.*` namespace that both sides published to and
bound. This had three effects:

- servers consumed their own notifications;
- every client received every other client's notifications;
- server-initiated requests looped back into the server's own queue.

1.2.0 adopts Open Discovery's namespaces above. A 1.0.0 client and a 1.2.0 server still exchange
requests and responses, but **not notifications**. Upgrade both sides together. Open
Discovery already speaks the 1.2.0 wire format.
