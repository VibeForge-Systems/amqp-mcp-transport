/**
 * AMQP Transport Utilities for Model Context Protocol
 *
 * Shared helpers used by both the client and server AMQP transports.
 * This module is intentionally free of application-specific logic so that
 * the transport library can be adopted by any MCP project.
 */

import { randomUUID } from 'node:crypto';
import { MIN_BINDING_CHECK_INTERVAL } from "./binding-check.js";
import { allowedReplyQueuesProblem } from "./reply-queue.js";
import { brokerUrlProblem, INVALID_CONNECT_TIMEOUT, isValidConnectTimeout } from "./broker-url.js";
import type { JSONRPCMessage, RoutingKeyStrategy, RoutingMessageType, TransportLogger } from "./types.js";

export { redactAmqpUrl } from "./broker-url.js";

// ─── JSON-RPC type guards ───────────────────────────────────────────────────

/**
 * Returns true when the message is a JSON-RPC 2.0 request (has `id` + `method`).
 */
export function isJSONRPCRequest(msg: JSONRPCMessage): msg is JSONRPCMessage & { id: string | number; method: string } {
    return 'method' in msg && 'id' in msg && msg.id !== undefined && msg.id !== null;
}

/**
 * Returns true when the message is a JSON-RPC 2.0 notification (`method` but no `id`).
 */
export function isJSONRPCNotification(msg: JSONRPCMessage): msg is JSONRPCMessage & { method: string } {
    return 'method' in msg && (!('id' in msg) || msg.id === undefined || msg.id === null);
}

// ─── Message type detection ─────────────────────────────────────────────────

/**
 * Classify a JSON-RPC message as request, response, or notification.
 * Throws if the message cannot be classified.
 */
export function detectMessageType(message: JSONRPCMessage): 'request' | 'response' | 'notification' {
    const hasId = 'id' in message && message.id !== undefined && message.id !== null;

    if (hasId && ('result' in message || 'error' in message)) {
        return 'response';
    }
    if (hasId && 'method' in message) {
        return 'request';
    }
    if ('method' in message && !hasId) {
        return 'notification';
    }

    // Not quoted: the text reaches logs, and a message can carry tool arguments or results.
    throw new Error('Cannot determine message type: not a JSON-RPC request, response or notification');
}

// ─── Message validation ─────────────────────────────────────────────────────

/**
 * Validates that a parsed object conforms to the minimal JSON-RPC 2.0 shape.
 * Returns the typed message on success, or throws on failure.
 */
export function validateJSONRPC(obj: unknown): JSONRPCMessage {
    if (typeof obj !== 'object' || obj === null) {
        throw new Error('Message is not an object');
    }
    const rec = obj as Record<string, unknown>;
    if (rec.jsonrpc !== '2.0') {
        // The value is the sender's, of any size, so it is not quoted.
        throw new Error('Invalid or missing jsonrpc field: expected "2.0"');
    }
    // A valid JSON-RPC message must have either `method` (request/notification) or `id` + (`result`|`error`) (response)
    const hasMethod = typeof rec.method === 'string';
    const hasResult = 'result' in rec;
    const hasError = 'error' in rec;
    if (!hasMethod && !hasResult && !hasError) {
        throw new Error('Message must contain "method" (request/notification) or "result"/"error" (response)');
    }
    return obj as JSONRPCMessage;
}

/**
 * Return a shallow copy of an outbound message with `jsonrpc: "2.0"` set and
 * any broker-injected `_rabbitMQ*` keys removed.
 */
export function sanitizeJsonRpcMessage(message: JSONRPCMessage): JSONRPCMessage {
    const clean: Record<string, unknown> = { ...message };
    if (!clean.jsonrpc) {
        clean.jsonrpc = '2.0';
    }
    for (const key of Object.keys(clean)) {
        if (key.startsWith('_rabbitMQ')) {
            delete clean[key];
        }
    }
    return clean as JSONRPCMessage;
}

// ─── Message parsing ────────────────────────────────────────────────────────

export interface ParseResult {
    success: boolean;
    message: JSONRPCMessage | null;
    error: Error | null;
}

/**
 * Safely parse a raw buffer/string into a validated JSON-RPC message.  No error
 * it returns quotes the content, as `JSON.parse`'s own would.
 */
export function parseMessage(content: Buffer | string): ParseResult {
    try {
        const parsed: unknown = JSON.parse(content.toString());
        const message = validateJSONRPC(parsed);
        return { success: true, message, error: null };
    } catch (err) {
        const error = err instanceof SyntaxError ? new Error('Message is not valid JSON') : err as Error;
        return { success: false, message: null, error };
    }
}

// ─── Routing keys ───────────────────────────────────────────────────────────

/**
 * The header that says which request a `notifications/cancelled` cancels. On the 1.x wire it
 * holds the cancelled request's `correlationId`, which every 1.x request carries and which is
 * unguessable by another client. The name and the rule are BINDING §11 rule 5's (2.0.0's legacy
 * era), so a 2.0.0 server serving 1.x clients matches it the same way.
 */
export const CANCELLED_REQUEST_HEADER = 'mcp-request-message-id';

/** Binding patterns for each routing namespace. */
export const ROUTING_PATTERNS = {
    request: 'mcp.request.#',
    clientNotification: 'mcp.client-notification.#',
    serverNotification: 'mcp.server-notification.#',
} as const;

/** Name of the topic exchange both sides publish to. */
export function routingExchangeName(exchangeName: string): string {
    return `${exchangeName}.mcp.routing`;
}

/**
 * JSON-RPC error code of the server transport's answer to a request it has no room for.  The
 * error's `data.reason` is `'server-busy'`.  The request did not run, so it is safe to retry.
 */
export const SERVER_BUSY_ERROR_CODE = -32010;

export function normalizeMethodForRouting(method: string): string {
    return method.replace(/\//g, '.');
}

/**
 * Default routing key strategy: `mcp.{routingType}.{method}` with `/` → `.`
 */
export function defaultRoutingKeyStrategy(message: JSONRPCMessage, routingType: RoutingMessageType): string {
    const method = ('method' in message && typeof message.method === 'string')
        ? normalizeMethodForRouting(message.method)
        : 'unknown';
    return `mcp.${routingType}.${method}`;
}

/**
 * Derive the AMQP routing key for a message, using the configured strategy
 * or falling back to the default.
 */
export function getRoutingKey(
    message: JSONRPCMessage,
    routingType: RoutingMessageType,
    strategy?: RoutingKeyStrategy
): string {
    const fn = strategy ?? defaultRoutingKeyStrategy;
    return fn(message, routingType);
}

// ─── Identifiers ────────────────────────────────────────────────────────────

/**
 * Generate an endpoint-instance id.  It names the server's exclusive queue
 * and namespaces internal request ids; it never appears on the wire and is
 * not an MCP session.
 */
export function generateSessionId(): string {
    return randomUUID();
}

/**
 * Generate a unique correlation ID for request/response pairing.
 */
export function generateCorrelationId(sessionId: string): string {
    return `${sessionId}-${Date.now()}-${Math.random().toString(36).slice(2, 11)}`;
}

// ─── Logging ────────────────────────────────────────────────────────────────

/**
 * Default logger: warnings and errors go to stderr, debug/info are dropped.
 */
export function createDefaultLogger(scope: string): TransportLogger {
    const write = (level: string, message: string, context?: unknown) => {
        const suffix = context === undefined ? '' : ` ${JSON.stringify(context)}`;
        process.stderr.write(`[${new Date().toISOString()}] [${level}] [${scope}] ${message}${suffix}\n`);
    };
    return {
        debug: () => undefined,
        info: () => undefined,
        warn: (message, context) => write('WARN', message, context),
        error: (message, context) => write('ERROR', message, context),
    };
}

// ─── Configuration validation ───────────────────────────────────────────────

function isPositiveInteger(value: number): boolean {
    return Number.isInteger(value) && value >= 1;
}

/**
 * Validate an AMQP configuration object.  Returns an array of human-readable
 * error strings (empty when valid).
 */
export function validateAmqpConfig(config: {
    amqpUrl: string;
    queuePrefix: string;
    exchangeName: string;
    reconnectDelay?: number | undefined;
    maxReconnectAttempts?: number | undefined;
    prefetchCount?: number | undefined;
    connectTimeout?: number | undefined;
    maxInFlightRequests?: number | undefined;
    maxRoutes?: number | undefined;
    allowedReplyQueues?: readonly string[] | undefined;
    bindingCheckInterval?: number | undefined;
}): string[] {
    const errors: string[] = [];

    const urlProblem = brokerUrlProblem(config.amqpUrl);
    if (urlProblem) {
        errors.push(urlProblem);
    }

    if (!config.queuePrefix || config.queuePrefix.trim() === '') {
        errors.push('Queue prefix cannot be empty');
    }

    if (!config.exchangeName || config.exchangeName.trim() === '') {
        errors.push('Exchange name cannot be empty');
    }

    if (config.reconnectDelay !== undefined && config.reconnectDelay < 1000) {
        errors.push('Reconnect delay must be at least 1000ms');
    }

    if (config.maxReconnectAttempts !== undefined && config.maxReconnectAttempts < 1) {
        errors.push('Max reconnect attempts must be at least 1');
    }

    if (config.prefetchCount !== undefined && config.prefetchCount < 1) {
        errors.push('Prefetch count must be at least 1');
    }

    if (!isValidConnectTimeout(config.connectTimeout)) {
        errors.push(INVALID_CONNECT_TIMEOUT);
    }

    if (config.maxInFlightRequests !== undefined && !isPositiveInteger(config.maxInFlightRequests)) {
        errors.push('Max in-flight requests must be an integer of at least 1');
    }

    if (config.maxRoutes !== undefined && !isPositiveInteger(config.maxRoutes)) {
        errors.push('Max routes must be an integer of at least 1');
    }

    const replyQueuesProblem = allowedReplyQueuesProblem(config.allowedReplyQueues);
    if (replyQueuesProblem) {
        errors.push(replyQueuesProblem);
    }

    const checkInterval = config.bindingCheckInterval;
    if (checkInterval !== undefined && checkInterval !== 0
        && !(isValidConnectTimeout(checkInterval) && checkInterval >= MIN_BINDING_CHECK_INTERVAL)) {
        errors.push(`Binding check interval must be 0 (off) or an integer of at least ${MIN_BINDING_CHECK_INTERVAL} ms`);
    }

    return errors;
}

// ─── Default configuration factory ──────────────────────────────────────────

export interface DefaultAMQPConfig {
    AMQP_URL: string;
    AMQP_QUEUE_PREFIX: string;
    AMQP_EXCHANGE: string;
    AMQP_RECONNECT_DELAY: number;
    AMQP_MAX_RECONNECT_ATTEMPTS: number;
    AMQP_PREFETCH_COUNT: number;
    AMQP_MESSAGE_TTL: number;
    AMQP_QUEUE_TTL: number;
}

/**
 * Build an AMQP configuration from environment variables.
 * Call this at runtime rather than import-time so consuming applications
 * can set env vars before the config is read.
 */
export function getDefaultConfig(): DefaultAMQPConfig {
    return {
        AMQP_URL: process.env.AMQP_URL || 'amqp://localhost:5672',
        AMQP_QUEUE_PREFIX: process.env.AMQP_QUEUE_PREFIX || 'mcp',
        AMQP_EXCHANGE: process.env.AMQP_EXCHANGE || 'mcp.notifications',
        AMQP_RECONNECT_DELAY: parseInt(process.env.AMQP_RECONNECT_DELAY || '5000', 10),
        AMQP_MAX_RECONNECT_ATTEMPTS: parseInt(process.env.AMQP_MAX_RECONNECT_ATTEMPTS || '10', 10),
        AMQP_PREFETCH_COUNT: parseInt(process.env.AMQP_PREFETCH_COUNT || '1', 10),
        AMQP_MESSAGE_TTL: parseInt(process.env.AMQP_MESSAGE_TTL || '3600000', 10),
        AMQP_QUEUE_TTL: parseInt(process.env.AMQP_QUEUE_TTL || '7200000', 10),
    };
}

// ─── Structured logging ─────────────────────────────────────────────────────

export interface LogEntry {
    timestamp: string;
    transport: string;
    sessionId: string;
    operation: string;
    [key: string]: unknown;
}

export function createLogEntry(
    transport: string,
    sessionId: string,
    operation: string,
    data: Record<string, unknown> = {}
): LogEntry {
    return { timestamp: new Date().toISOString(), transport, sessionId, operation, ...data };
}

// ─── Health checking ────────────────────────────────────────────────────────

interface AmqpChannel {
    assertExchange(exchange: string, type: string, options: object): Promise<unknown>;
    publish(exchange: string, routingKey: string, content: Buffer): boolean;
    close(): Promise<void>;
}
interface AmqpConnection {
    createChannel(): Promise<AmqpChannel>;
}
interface AmqpTransport {
    connection?: AmqpConnection;
}

export interface HealthCheckResult {
    healthy: boolean;
    reason?: string;
    timestamp: string;
}

export async function testAmqpConnection(transport: AmqpTransport): Promise<HealthCheckResult> {
    if (!transport?.connection) {
        return { healthy: false, reason: 'No transport or connection available', timestamp: new Date().toISOString() };
    }
    try {
        const ch = await transport.connection.createChannel();
        await ch.assertExchange('mcp.heartbeat', 'fanout', { durable: false });
        ch.publish('mcp.heartbeat', '', Buffer.from(JSON.stringify({
            type: 'heartbeat',
            timestamp: new Date().toISOString(),
            source: 'mcp-amqp-transport'
        })));
        await ch.close();
        return { healthy: true, timestamp: new Date().toISOString() };
    } catch (error) {
        return { healthy: false, reason: (error as Error).message, timestamp: new Date().toISOString() };
    }
}

export interface AMQPStatus {
    connected: boolean;
    transport: boolean;
    autoRecovery: boolean;
    timestamp: string;
    recovery?: { enabled: boolean; status: string; retryCount?: number; lastAttempt?: string; stopped?: boolean };
}

export interface AutoRecoveryConfig {
    enabled: boolean;
    status?: string;
    retryCount?: number;
    lastAttempt?: string;
    stopped?: boolean;
}

export function getAmqpStatus(transport: AmqpTransport, autoRecoveryConfig?: AutoRecoveryConfig): AMQPStatus {
    const status: AMQPStatus = {
        connected: !!transport,
        transport: !!transport,
        autoRecovery: !!(autoRecoveryConfig?.enabled),
        timestamp: new Date().toISOString()
    };
    if (autoRecoveryConfig) {
        status.recovery = {
            enabled: autoRecoveryConfig.enabled,
            status: autoRecoveryConfig.status ?? 'standby',
            ...(autoRecoveryConfig.retryCount !== undefined && { retryCount: autoRecoveryConfig.retryCount }),
            ...(autoRecoveryConfig.lastAttempt !== undefined && { lastAttempt: autoRecoveryConfig.lastAttempt }),
            ...(autoRecoveryConfig.stopped !== undefined && { stopped: autoRecoveryConfig.stopped }),
        };
    } else {
        status.recovery = { enabled: false, status: 'disabled' };
    }
    return status;
}
