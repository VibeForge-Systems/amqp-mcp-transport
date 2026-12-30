# Getting started

This guide takes an MCP server and client from nothing to talking through RabbitMQ, then covers
what a deployment needs: names, recovery, timeouts, TLS and logging. It describes 1.x, which serves
the 2025-era protocol through `@modelcontextprotocol/sdk` v1. Every option and default is in
[api-reference.md](./api-reference.md).

## Prerequisites

- Node 22 or later.
- `@modelcontextprotocol/sdk` 1.17.1 or later, below 2. It is a peer dependency, so your
  application installs it.
- RabbitMQ. The examples run against 3.12 and 4.4. Other AMQP 0-9.1 brokers are untested.
- `zod`, for the server example's input schema: `npm install zod`.
- `@types/node`, if your project type-checks its dependencies' declarations
  (`skipLibCheck: false`). amqplib's bundled declarations need it, and so do this package's.

The snippets use top-level `await`, so run them as ES modules.

## Install

```bash
npm install @vibeforge-systems/amqp-mcp-transport @modelcontextprotocol/sdk
```

The package is on npm with a provenance attestation. To pin an artifact instead of the registry,
install the tarball attached to a GitHub release:

```bash
npm install https://github.com/VibeForge-Systems/amqp-mcp-transport/releases/download/v1.5.0/vibeforge-systems-amqp-mcp-transport-1.5.0.tgz @modelcontextprotocol/sdk
```

To track unreleased work, install `main` from GitHub instead:

```bash
npm install github:VibeForge-Systems/amqp-mcp-transport
```

The `prepare` script builds it on install. The package is ESM.
CommonJS code on Node 20.19 or later, or 22.12 or later, can `require()` it.

## Start a broker

The repository's `docker-compose.yml` runs RabbitMQ 3.12 with the management UI:

```bash
docker compose up -d
export AMQP_URL=amqp://admin:admin123@localhost:5672
```

The management UI is at <http://localhost:15672>. The compose login is a placeholder: change
`RABBITMQ_DEFAULT_USER` and `RABBITMQ_DEFAULT_PASS` before the broker is reachable from a network
you do not control.

## Server

```ts
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { AMQPServerTransport } from "@vibeforge-systems/amqp-mcp-transport";
import { z } from "zod";

const server = new McpServer({ name: "echo-server", version: "1.0.0" });
server.registerTool(
  "echo",
  { description: "Echo the input back", inputSchema: { text: z.string() } },
  async ({ text }) => ({ content: [{ type: "text", text }] }),
);

const transport = new AMQPServerTransport({
  amqpUrl: process.env.AMQP_URL!,
  exchangeName: "mcp.examples",
  queuePrefix: "mcp.example",
});

await server.connect(transport); // the SDK calls transport.start(); do not call it yourself
```

`server.connect()` rejects if the broker is unreachable. The low-level `Server` class from
`@modelcontextprotocol/sdk/server/index.js` works the same way; `examples/server.ts` uses it.

## Client

```ts
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { AMQPClientTransport } from "@vibeforge-systems/amqp-mcp-transport";

const transport = new AMQPClientTransport({
  amqpUrl: process.env.AMQP_URL!,
  exchangeName: "mcp.examples",   // must match the server's
  serverQueuePrefix: "mcp.example",
});

const client = new Client({ name: "echo-client", version: "1.0.0" });
await client.connect(transport);

const result = await client.callTool({ name: "echo", arguments: { text: "hello" } });
await client.close();
```

`Client.connect()` sends `initialize`, then `notifications/initialized`, so
`getServerCapabilities()`, `getServerVersion()` and `getInstructions()` return what the server
declared. Because `initialize` is a request, `connect()` needs a server bound to the exchange. With
none, it rejects at once with JSON-RPC error `-32000` (`data.reason: "no-route"`), and the SDK
closes the transport. Start the server first, or retry with a new `Client` and transport. Before
1.5.0, `connect()` skipped the handshake and succeeded with no server bound.

## Names

| Option | Side | What it does |
| --- | --- | --- |
| `exchangeName` | both | Both sides use the topic exchange `${exchangeName}.mcp.routing`. Client and server find each other through it alone. |
| `queuePrefix` | server | The server consumes from `${queuePrefix}.requests.<uuid>`, a new exclusive queue per transport. |
| `serverQueuePrefix` | client | Required, but 1.x does not route by it. |

Give each server its own `exchangeName`. Every server bound to an exchange receives every request
on it, so two servers on one exchange would both answer.

## Keep a server up

The transport reconnects by itself: by default every 5 seconds, up to 10 times, keeping its queue
name. After that it closes for good. `AmqpServerRuntime` takes over from there. It builds a new
transport and a new server from your factory, and retries with exponential backoff until it
connects.

```ts
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { AmqpServerRuntime } from "@vibeforge-systems/amqp-mcp-transport";

function buildServer(): McpServer {
  const server = new McpServer({ name: "echo-server", version: "1.0.0" });
  // register tools, resources and prompts here
  return server;
}

const runtime = new AmqpServerRuntime<McpServer>();

const result = await runtime.start(
  {
    create: async () => buildServer(),         // called on every attach
    release: (server) => {},                   // optional: that server's transport has gone
  },
  {
    enabled: true,
    url: process.env.AMQP_URL!,
    exchange: "mcp.examples",
    queuePrefix: "mcp.example",
    recoveryRetryInterval: 30_000,             // these four are the defaults
    recoveryBackoffMultiplier: 1.5,
    recoveryMaxRetryInterval: 300_000,
    recoveryMaxRetries: -1,                    // -1 retries forever
  },
);
```

- **`start()` does not throw.** A broker failure, an invalid config or a `create()` that throws
  comes back as `{ started: false, error }`, and recovery keeps retrying in the background unless
  `autoRecoveryEnabled` is `false`. It retries an invalid config too, which never succeeds, so
  check `result.error`.
- **Build a new server in `create()`.** The runtime calls it on every attach and binds whatever it
  returns. A fresh server carries no state from an earlier connection.
- **`getStatus()` is what a health endpoint needs.** It reports `connected` and the recovery
  loop's retry count, next retry time and last error. While a transport is attached, it also
  reports the exchange, the queue prefix and the transport's last error.
- **`onRecoveryChange` tells you when that changes**, so an outage can be logged as it starts and
  ends: `new AmqpServerRuntime({ onRecoveryChange: (recovery) => log.warn(recovery, "AMQP") })`.
- **`stop()` cancels recovery and closes the transport.** Call it on shutdown.
- **`send()` publishes a server notification** through whichever transport is current, such as
  `notifications/tools/list_changed`. It accepts notifications only.

A request in flight when the transport is rebuilt is never answered. Clients own timeout and
retry.

## Limits on work

The server works on at most `maxInFlightRequests` requests at once, 100 by default. It answers any
more at once with JSON-RPC error `-32010` and `data.reason: "server-busy"`. Those did not run, so a
client can retry them. Set the limit to what your tools can bear:

```ts
new AMQPServerTransport({ /* … */ maxInFlightRequests: 10 });
```

- **`prefetchCount` is not this limit.** It bounds unacknowledged deliveries, and the server
  acknowledges a request before its handler finishes.
- **A cancelled request stops counting at once.** The SDK does not tell the transport when a
  cancelled handler ends, so a tool that ignores `extra.signal` can keep running outside the limit.
  Have expensive tools honour the signal, or limit them yourself.

## Timeouts

`connectTimeout` (default 30 seconds) bounds how long opening a connection waits for an answer from
the broker.

A request that no server is bound for fails at once with JSON-RPC error `-32000` and
`data.reason: "no-route"`, because the broker returns it. A request that reaches a server but gets
no answer fails on the SDK's request timeout: 60 seconds by default. Set it per call:

```ts
await client.callTool({ name: "echo", arguments: { text: "hi" } }, undefined, { timeout: 10_000 });
```

The transport's `responseTimeout` (default 30 seconds) is separate. When it expires, the transport
stops tracking the request and reports it through `onerror`, but the call itself still waits for
the SDK timeout. A response that arrives after `responseTimeout` is still delivered.

When the SDK gives up on a call, or you abort it, the SDK sends `notifications/cancelled`. From
1.5.0 the client names the request by its `correlationId` (header `mcp-request-message-id`), and the
server aborts that request's handler signal and sends no response for it. A tool stops early only
if it watches `extra.signal`. Both sides need 1.5.0: an older server ignores the cancellation, and an
older client sends none it can match.

## TLS, virtual hosts and heartbeats

The transport passes `amqpUrl` to `amqplib.connect()` unchanged:

```text
amqps://user:password@broker.example.com:5671/my-vhost?heartbeat=30
```

- **`amqps://`** connects with TLS and verifies the broker against Node's default CA bundle.
- **`socketOptions`** takes Node's TLS options, for a private CA or a client certificate:

  ```ts
  import { readFileSync } from "node:fs";

  const socketOptions = {
    ca: readFileSync("/etc/mcp/ca.pem"),          // instead of Node's CA bundle
    cert: readFileSync("/etc/mcp/client.pem"),    // these two only if the broker asks for one
    key: readFileSync("/etc/mcp/client-key.pem"),
  };
  new AMQPServerTransport({ /* … */ amqpUrl: "amqps://…", socketOptions });
  ```

  Both transports and `AmqpRuntimeConfig` accept it. TLS options have no effect on an `amqp://`
  URL, which stays unencrypted. The client certificate does not replace the login unless the broker is
  set up for that.
- **The path is the virtual host.** Percent-encode it: `/` as the vhost is `%2F`.
- **`heartbeat`**, `frameMax` and `channelMax` are query parameters. Without `heartbeat`, the
  broker's value applies.

Percent-encode any reserved characters in the username or password.

## Logging

Both transports and the runtime accept a `logger` with `debug`, `info`, `warn` and `error`
methods. The default writes warnings and errors to stderr and drops the rest. The runtime passes
its logger to each transport it builds.

```ts
const transport = new AMQPServerTransport({
  amqpUrl: process.env.AMQP_URL!,
  exchangeName: "mcp.examples",
  queuePrefix: "mcp.example",
  logger: {                                   // log is your application's logger
    debug: (msg, ctx) => log.debug(ctx, msg),
    info: (msg, ctx) => log.info(ctx, msg),
    warn: (msg, ctx) => log.warn(ctx, msg),
    error: (msg, ctx) => log.error(ctx, msg),
  },
});
```

The logger receives the transports' warnings, such as a failed teardown or a routing key outside
its namespace. Errors do not go to it.
Connection failures, consumer cancels, dropped messages and response timeouts go only to the
transport's `onerror`. With no `onerror` set, nothing reports them.

`getAmqpErrorKind(error)` tells the two sorts apart: `'connection'` when the connection failed or
could not be opened, `'message'` when one message was refused, dropped or not answered in time. A
client can cause any number of the second sort, so limit how often you log them separately, or they
can hide an outage:

```ts
server.server.onerror = (error) => {
  if (getAmqpErrorKind(error) === "message") messageErrors.warn(error);  // rate-limited
  else log.error({ error }, "AMQP transport error");
};
```

On `connect()`, the SDK keeps any `onerror` you set on the transport and forwards every error to
the `onerror` of your `Client` or `Server` as well, so set either one:

```ts
server.server.onerror = (error) => log.error({ error }, "AMQP transport error"); // McpServer
client.onerror = (error) => log.error({ error }, "AMQP transport error");
```

## Custom routing keys

`routingKeyStrategy` replaces the default `mcp.<namespace>.<method>` key:

```ts
routingKeyStrategy: (message, routingType) => {
  const method = "method" in message ? message.method.replace(/\//g, ".") : "unknown";
  return `mcp.${routingType}.myapp.${method}`;
},
```

Each key must stay inside its namespace: `mcp.request.#`, `mcp.client-notification.#` or
`mcp.server-notification.#`, as `routingType` says. A key outside those patterns matches no queue.
The broker returns such a request, which then fails with `no-route`, and drops such a
notification. Each transport logs a warning the first time its strategy leaves a namespace, and
still publishes the message.

## Run the examples

From a clone of the repository, with the broker above running:

```bash
npm run example:server       # terminal 1
npm run example:client       # terminal 2
```

Both read `AMQP_URL` and `AMQP_EXCHANGE` (default `mcp.examples`). Without `AMQP_URL` they use
`amqp://guest:guest@localhost:5672`, which the compose broker refuses, so export `AMQP_URL` in
both terminals. The client lists the server's tools, resources and prompts, calls a tool and reads
a resource.
