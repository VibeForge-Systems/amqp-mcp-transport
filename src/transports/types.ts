/**
 * AMQP Transport Types for Model Context Protocol
 *
 * This module provides type definitions for AMQP-based MCP transports,
 * compatible with the official MCP SDK transport interface.
 */

import type { ConnectionOptions as TlsConnectionOptions } from "node:tls";
// Import MCP SDK types to ensure compatibility
import type { Transport, TransportSendOptions } from "@modelcontextprotocol/sdk/shared/transport.js";
import type { JSONRPCMessage, JSONRPCNotification, MessageExtraInfo, RequestId } from "@modelcontextprotocol/sdk/types.js";

// Re-export for convenience
export type {
    JSONRPCMessage,
    JSONRPCNotification,
    MessageExtraInfo,
    RequestId
};
export type { Transport, TransportSendOptions };

/**
 * The three routing namespaces on the `${exchangeName}.mcp.routing` topic
 * exchange.  The server consumes `request` and `client-notification`; clients
 * consume `server-notification`.  Keeping server- and client-originated
 * notifications in separate namespaces is what stops either side from
 * consuming its own outbound notifications.
 */
export type RoutingMessageType = 'request' | 'client-notification' | 'server-notification';

/**
 * Callback to derive an AMQP routing key for an outbound request or
 * notification.  The default strategy uses `mcp.{routingType}.{method}`
 * (with `/` replaced by `.`).  Projects that need category-based routing
 * (e.g. `mcp.request.nmap.nmap_scan`) can supply their own function.  A
 * custom strategy MUST keep requests and client notifications inside the
 * patterns the server binds (`mcp.request.#`, `mcp.client-notification.#`),
 * and server notifications inside `mcp.server-notification.#`.  Nothing
 * enforces this: the broker drops a message whose key no queue binds.  Each
 * transport logs a warning the first time a strategy returns a key outside a
 * namespace.
 */
export type RoutingKeyStrategy = (message: JSONRPCMessage, routingType: RoutingMessageType) => string;

/**
 * Minimal structured logger.  Defaults to writing warnings and errors to
 * stderr; pass your own to route transport diagnostics into an application
 * logger.
 */
export interface TransportLogger {
    debug(message: string, context?: unknown): void;
    info(message: string, context?: unknown): void;
    warn(message: string, context?: unknown): void;
    error(message: string, context?: unknown): void;
}

/**
 * Options for the broker socket, passed to `amqplib.connect()` unchanged: Node's TLS options for an
 * `amqps://` URL (`ca`, `cert`, `key`, `passphrase`, `pfx`, `servername`, …), and amqplib's own.
 * The host, port and login come from `amqpUrl`.
 */
export interface AmqpSocketOptions extends TlsConnectionOptions {
    noDelay?: boolean | undefined;
    keepAlive?: boolean | undefined;
    keepAliveDelay?: number | undefined;
    /** Extra client properties, such as `connection_name`, shown by the broker's management UI. */
    clientProperties?: Record<string, unknown> | undefined;
    /** Replaces the login in the URL, e.g. amqplib's `credentials.external()` for client certificates. */
    credentials?: { mechanism: string; response(): Buffer } | undefined;
}

/**
 * Base configuration options for AMQP transport
 */
export interface AMQPTransportOptions {
    /** AMQP broker connection URL (e.g., "amqp://localhost:5672") */
    amqpUrl: string;

    /** Exchange name prefix; the routing exchange is `${exchangeName}.mcp.routing` */
    exchangeName: string;

    /** Delay between reconnection attempts in milliseconds */
    reconnectDelay?: number | undefined;

    /** Maximum number of reconnection attempts */
    maxReconnectAttempts?: number | undefined;

    /**
     * Unacknowledged deliveries the broker may have outstanding to this side.  It does not limit
     * work: the server acknowledges a request when it hands it over, before its handler finishes.
     * {@link AMQPServerTransportOptions.maxInFlightRequests} limits work.
     */
    prefetchCount?: number | undefined;

    /**
     * Milliseconds without an answer from the broker before opening a connection is given up
     * (default 30 000).  0 waits as long as the operating system does.
     */
    connectTimeout?: number | undefined;

    /** TLS and socket options for the broker connection */
    socketOptions?: AmqpSocketOptions | undefined;

    /** Message time-to-live in milliseconds */
    messageTTL?: number | undefined;

    /** Queue time-to-live in milliseconds */
    queueTTL?: number | undefined;

    /**
     * Optional callback to derive AMQP routing keys.
     * Defaults to `mcp.{routingType}.{method}` (with `/` → `.`).
     */
    routingKeyStrategy?: RoutingKeyStrategy | undefined;

    /** Maximum incoming message size in bytes (default 1 048 576 = 1 MiB) */
    maxMessageSize?: number | undefined;

    /** Structured logger for transport diagnostics */
    logger?: TransportLogger | undefined;
}

/**
 * Configuration options for AMQP server transport
 */
export interface AMQPServerTransportOptions extends AMQPTransportOptions {
    /** Prefix for server queues */
    queuePrefix: string;

    /**
     * Requests the server works on at once (default 100).  A request over the limit is answered
     * at once with a JSON-RPC error, `SERVER_BUSY_ERROR_CODE`, and does not run.  A request counts
     * until it is answered or cancelled, or until `messageTTL` has passed.
     */
    maxInFlightRequests?: number | undefined;

    /**
     * Reply routes the server holds in memory (default 10 000), a backstop for deployments that
     * raise `maxInFlightRequests`.  A request over it is answered in the same way.
     */
    maxRoutes?: number | undefined;

    /**
     * Queues, besides broker-generated names and the broker's direct reply-to, that a request may
     * name as its `replyTo`: exact names, or prefixes ending in `*`.  The server sends responses
     * there under its own broker account.  It never sends one to a server's request queue.
     */
    allowedReplyQueues?: readonly string[] | undefined;

    /**
     * How often, in milliseconds, the server checks that its queue is still bound to the routing
     * exchange (default 30 000, at least 1 000).  0 turns the check off.
     */
    bindingCheckInterval?: number | undefined;
}

/**
 * Configuration options for AMQP client transport
 */
export interface AMQPClientTransportOptions extends AMQPTransportOptions {
    /** Prefix for target server queues */
    serverQueuePrefix: string;

    /** Timeout for responses in milliseconds */
    responseTimeout?: number | undefined;
}

/**
 * Connection state for AMQP transport
 */
export interface ConnectionState {
    connected: boolean;
    reconnectAttempts: number;
    lastError?: Error | undefined;
}

/** State of the server runtime's background recovery loop. */
export type AmqpRecoveryState = 'disabled' | 'idle' | 'waiting' | 'attempting' | 'stopped';

export interface AmqpRecoveryStatus {
    enabled: boolean;
    state: AmqpRecoveryState;
    retryCount: number;
    maxRetries?: number | undefined;
    retryIntervalMs?: number | undefined;
    maxRetryIntervalMs?: number | undefined;
    backoffMultiplier?: number | undefined;
    nextRetryAt?: string | undefined;
    lastAttemptAt?: string | undefined;
    lastError?: string | undefined;
}

/** Health snapshot of an AMQP server transport or runtime. */
export interface AmqpTransportStatus {
    enabled: boolean;
    connected: boolean;
    exchange?: string | undefined;
    queuePrefix?: string | undefined;
    error?: string | undefined;
    /** Reconnect attempts by the transport itself since it was last connected. */
    reconnectAttempts?: number | undefined;
    recovery?: AmqpRecoveryStatus | undefined;
}

/**
 * Anything that can be bound to a transport.  `McpServer` and the low-level
 * `Server` from the MCP SDK both satisfy this.
 */
export interface ConnectableServer {
    connect(transport: Transport): Promise<void>;
}

/**
 * Supplies a server per transport attach.
 *
 * The runtime asks for a fresh instance on every (re)attach, so no server
 * carries state from an earlier connection.  `release` lets the owner stop
 * tracking an instance once its transport has gone.
 */
export interface AmqpServerFactory<TServer extends ConnectableServer = ConnectableServer> {
    create(): Promise<TServer>;
    release?(server: TServer): void;
}

/**
 * Configuration for {@link AmqpServerRuntime}.  Field names match Open
 * Discovery's `AmqpTransportConfig` so its config objects pass through
 * unchanged.
 */
export interface AmqpRuntimeConfig {
    enabled: boolean;
    mode?: 'amqp' | undefined;
    url: string;
    exchange: string;
    queuePrefix: string;
    /** Unacknowledged deliveries.  It does not limit work; `maxInFlightRequests` does. */
    prefetch?: number | undefined;
    maxInFlightRequests?: number | undefined;
    maxRoutes?: number | undefined;
    connectTimeout?: number | undefined;
    socketOptions?: AmqpSocketOptions | undefined;
    allowedReplyQueues?: readonly string[] | undefined;
    bindingCheckInterval?: number | undefined;
    reconnectDelay?: number | undefined;
    maxReconnectAttempts?: number | undefined;
    messageTTL?: number | undefined;
    queueTTL?: number | undefined;
    maxMessageSize?: number | undefined;
    routingKeyStrategy?: RoutingKeyStrategy | undefined;
    autoRecoveryEnabled?: boolean | undefined;
    recoveryRetryInterval?: number | undefined;
    recoveryMaxRetries?: number | undefined;
    recoveryBackoffMultiplier?: number | undefined;
    recoveryMaxRetryInterval?: number | undefined;
}

/** Result of {@link AmqpServerRuntime.start}. */
export interface AmqpRuntimeStartResult {
    mode: 'amqp';
    started: boolean;
    details?: string | undefined;
    error?: string | undefined;
}
