/**
 * AMQP Server Transport for Model Context Protocol
 *
 * Implements the MCP Transport interface over AMQP.  Incoming requests and
 * client notifications are consumed from one exclusive queue bound to the
 * `${exchangeName}.mcp.routing` topic exchange; each response is routed
 * directly to the requesting client's reply queue using the `replyTo` /
 * `correlationId` pair that arrived with the request.
 *
 * The normative behaviour is docs/TRANSPORT_CONTRACT.md.  The load-bearing
 * points:
 *  - Wire format is pure JSON-RPC 2.0; the client's own JSON-RPC id is what
 *    goes back on the wire.
 *  - Inside the process each request's id is rewritten to a globally unique
 *    internal id before the SDK sees it, so two clients that both use `id: 1`
 *    can never receive each other's responses.
 *  - Server notifications publish under `mcp.server-notification.*`, a
 *    namespace this server's own queue does not bind (no self-loopback).
 *  - Servers never initiate requests over this transport.
 *  - The process holds one route per request in progress, and only for a
 *    message the SDK will answer.  A request over the limit is answered with
 *    a busy error and does not run.
 *  - A broker-side consumer cancel is treated as a connection failure, and
 *    so is a binding that has disappeared.
 */

import type { Channel, ConsumeMessage } from 'amqplib';
import {
    CancelledNotificationSchema,
    isJSONRPCNotification as isSdkNotification,
    isJSONRPCRequest as isSdkRequest,
} from "@modelcontextprotocol/sdk/types.js";
import type {
    AMQPServerTransportOptions,
    AmqpTransportStatus,
    ConnectionState,
    JSONRPCMessage,
    MessageExtraInfo,
    RequestId,
    Transport,
    TransportLogger,
    TransportSendOptions,
} from "./types.js";
import {
    CANCELLED_REQUEST_HEADER,
    ROUTING_PATTERNS,
    SERVER_BUSY_ERROR_CODE,
    createDefaultLogger,
    detectMessageType,
    generateSessionId,
    parseMessage,
    routingExchangeName,
    sanitizeJsonRpcMessage,
    validateAmqpConfig,
} from "./amqp-utils.js";
import { BindingCheck, DEFAULT_BINDING_CHECK_INTERVAL } from "./binding-check.js";
import { openConnection, safeError, type AmqpConnectFn } from "./connection.js";
import { markError } from "./errors.js";
import { createReplyQueuePolicy } from "./reply-queue.js";
import { createRoutingKeyResolver, type RoutingKeyResolver } from "./routing-key.js";

// Minimal connection interface to align with amqplib Promise API
export interface AMQPConnection {
    createChannel(): Promise<Channel>;
    on(event: 'error', listener: (err: Error) => void): void;
    on(event: 'close', listener: () => void): void;
    close(): Promise<void>;
}

// Routing information stored per incoming request, keyed by internal id
interface RoutingInfo {
    correlationId: string;
    replyTo: string;
    timestamp: number;     // for TTL-based cleanup
    originalId: RequestId; // the client's own JSON-RPC id, restored on the way out
    userId?: string;       // the broker-validated user_id, when the request carried one
}

const DEFAULT_MESSAGE_TTL = 3_600_000;
const DEFAULT_QUEUE_TTL = 7_200_000;
const DEFAULT_MAX_MESSAGE_SIZE = 1_048_576;
const DEFAULT_MAX_IN_FLIGHT_REQUESTS = 100;
const DEFAULT_MAX_ROUTES = 10_000;
// The longest string a client may use as a JSON-RPC id. It is held until the request is answered.
const MAX_REQUEST_ID_LENGTH = 256;
const BUSY_LOG_INTERVAL = 60_000;

/**
 * AMQP Server Transport for Model Context Protocol
 */
export class AMQPServerTransport implements Transport {
    private connection: AMQPConnection | null = null;
    private channel: Channel | null = null;

    // Routing store keyed by a globally-unique INTERNAL id (not the client-chosen JSON-RPC id,
    // which is only unique per client and collides across concurrent clients). Each entry also
    // remembers the client's originalId so the outbound response id can be rewritten back.
    private readonly routingInfoStore = new Map<RequestId, RoutingInfo>();
    private internalIdSeq = 0;
    private cleanupTimer: ReturnType<typeof setInterval> | null = null;
    private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    private readonly maxMessageSize: number;
    private readonly maxPending: number;
    private busyRefusals = 0;
    private busyLoggedAt = -Infinity;
    private readonly logger: TransportLogger;
    private readonly routingKeyFor: RoutingKeyResolver;
    private readonly mayReplyTo: (replyTo: string) => boolean;
    private bindingCheck: BindingCheck | null = null;
    private closing = false;
    private closeNotified = false;
    // True while connect() is intentionally tearing down the previous connection so the OLD
    // connection's 'close'/'error' listeners do not trigger a spurious reconnect storm.
    private reconnecting = false;
    private readonly connectionState: ConnectionState = { connected: false, reconnectAttempts: 0 };
    private _protocolVersion?: string;

    /**
     * Endpoint-instance id.  It names this server's exclusive queue and
     * namespaces internal request ids; it never appears on the wire and is
     * not an MCP session.
     */
    readonly sessionId: string;

    // Transport interface callbacks — the SDK owns these directly
    onclose?: () => void;
    onerror?: (error: Error) => void;
    onmessage?: (message: JSONRPCMessage, extra?: MessageExtraInfo) => void;

    /**
     * Fires once when the transport has closed for good (explicit close, or
     * reconnection exhausted), with the last error if there was one.
     * {@link AmqpServerRuntime} uses it to drive background recovery.
     */
    ontransportclosed?: (error?: Error) => void;

    /** @internal Injectable connect function for testing. */
    _connectFn?: AmqpConnectFn;

    constructor(private readonly options: AMQPServerTransportOptions) {
        for (const field of ['amqpUrl', 'queuePrefix', 'exchangeName'] as const) {
            if (!options[field]) {
                throw new Error(`${field} is required`);
            }
        }
        const errors = validateAmqpConfig(options);
        if (errors.length) {
            throw new Error(`Invalid AMQP server transport configuration: ${errors.join(', ')}`);
        }
        this.maxMessageSize = options.maxMessageSize ?? DEFAULT_MAX_MESSAGE_SIZE;
        // Every route is a request in progress, so one count is compared with the lower limit.
        this.maxPending = Math.min(
            options.maxInFlightRequests ?? DEFAULT_MAX_IN_FLIGHT_REQUESTS,
            options.maxRoutes ?? DEFAULT_MAX_ROUTES,
        );
        this.logger = options.logger ?? createDefaultLogger('AMQP_SERVER_TRANSPORT');
        this.routingKeyFor = createRoutingKeyResolver(options.routingKeyStrategy, this.logger);
        this.mayReplyTo = createReplyQueuePolicy(options.queuePrefix, options.allowedReplyQueues);
        this.sessionId = generateSessionId();
    }

    setProtocolVersion(version: string): void {
        this._protocolVersion = version;
    }

    get protocolVersion(): string | undefined {
        return this._protocolVersion;
    }

    getStatus(): AmqpTransportStatus {
        return {
            enabled: true,
            connected: this.connectionState.connected,
            exchange: this.options.exchangeName,
            queuePrefix: this.options.queuePrefix,
            error: this.connectionState.lastError?.message,
            reconnectAttempts: this.connectionState.reconnectAttempts,
        };
    }

    /**
     * Start the transport — idempotent as required by MCP SDK.
     */
    async start(): Promise<void> {
        if (this.connectionState.connected) {
            return;
        }

        this.closing = false;
        this.closeNotified = false;
        try {
            await this.connect();
            if (this.closing) {
                await this.dropConnection();
                throw new Error('Transport closed while connecting');
            }
            this.connectionState.connected = true;
            this.connectionState.reconnectAttempts = 0;
            this.connectionState.lastError = undefined;
            this.startRoutingCleanup();
        } catch (error) {
            const resolved = markError(safeError(error, this.options.amqpUrl), 'connection');
            this.connectionState.lastError = resolved;
            this.onerror?.(resolved);
            throw resolved;
        }
    }

    /**
     * Send a JSON-RPC message.
     *
     * Responses go to the requesting client's reply queue, looked up by
     * `options.relatedRequestId` (falling back to `message.id`).
     * Notifications are published under `mcp.server-notification.*`.
     * Requests are rejected: servers do not initiate requests over this
     * transport, and the request namespace is the one this server consumes.
     *
     * While not connected, a notification is dropped and the promise resolves: it could reach
     * no client, and the SDK sends `list_changed` without awaiting it, so a rejection would
     * surface as an unhandled one.  A response still rejects, because a client is owed it.
     */
    async send(message: JSONRPCMessage, options?: TransportSendOptions): Promise<void> {
        const cleanMessage = sanitizeJsonRpcMessage(message);
        const messageType = detectMessageType(cleanMessage);

        if (!this.connectionState.connected || !this.channel) {
            if (messageType === 'notification') {
                this.logDroppedNotification(cleanMessage);
                return;
            }
            if (messageType === 'response') {
                // The handler has finished and nothing sends its response again.
                this.routingInfoStore.delete(this.responseLookupId(cleanMessage, options));
            }
            throw new Error('Transport not connected');
        }

        if (messageType === 'response') {
            this.handleResponseMessage(cleanMessage, options);
            return;
        }

        if (messageType === 'request') {
            const method = 'method' in cleanMessage ? cleanMessage.method : 'unknown';
            throw new Error(
                `Server-initiated requests are not supported over the AMQP transport (method '${method}'). ` +
                `See docs/TRANSPORT_CONTRACT.md §5.`
            );
        }

        const exchangeName = routingExchangeName(this.options.exchangeName);
        const routingKey = this.routingKeyFor(cleanMessage, 'server-notification');
        const content = Buffer.from(JSON.stringify(cleanMessage));

        try {
            this.channel.publish(exchangeName, routingKey, content, {
                persistent: false,
                timestamp: Date.now(),
                contentType: 'application/json',
            });
        } catch {
            // amqplib throws when the channel is already closed, which can be known here before
            // the 'close' event has marked the transport disconnected.
            this.logDroppedNotification(cleanMessage);
        }
    }

    private logDroppedNotification(message: JSONRPCMessage): void {
        this.logger.debug('Dropped a server notification: the transport is not connected', {
            method: 'method' in message ? message.method : undefined,
        });
    }

    /**
     * Close the transport.
     */
    async close(): Promise<void> {
        this.closing = true;
        this.connectionState.connected = false;

        if (this.reconnectTimer) {
            clearTimeout(this.reconnectTimer);
            this.reconnectTimer = null;
        }

        this.forgetRoutes();

        try {
            await this.teardownConnection();
        } finally {
            this.notifyClosed();
        }
    }

    private forgetRoutes(): void {
        if (this.cleanupTimer) {
            clearInterval(this.cleanupTimer);
            this.cleanupTimer = null;
        }
        this.routingInfoStore.clear();
    }

    // ── Private: connection setup ───────────────────────────────────────────

    // Best-effort close of the current channel + connection, swallowing errors (a dead broker
    // rejects close()), then null both fields. Shared by close() and connect() so there is one
    // teardown code path. Does NOT call notifyClosed() or set closing — callers own that.
    private async teardownConnection(): Promise<void> {
        this.bindingCheck?.stop();
        this.bindingCheck = null;
        const channel = this.channel;
        const connection = this.connection;
        this.channel = null;
        this.connection = null;
        if (channel) {
            try {
                await channel.close();
            } catch (error) {
                this.logger.warn('Error closing AMQP channel during teardown', {
                    error: safeError(error, this.options.amqpUrl).message,
                });
            }
        }
        if (connection) {
            try {
                await connection.close();
            } catch (error) {
                this.logger.warn('Error closing AMQP connection during teardown', {
                    error: safeError(error, this.options.amqpUrl).message,
                });
            }
        }
    }

    /** Tear down the connection without its own close and error events starting a reconnect. */
    private async dropConnection(): Promise<void> {
        this.reconnecting = true;
        try {
            await this.teardownConnection();
        } finally {
            this.reconnecting = false;
        }
    }

    private async connect(): Promise<void> {
        // Close any pre-existing connection/channel before opening a new one so a reconnect does
        // not leak the old connection (and its half-open socket) and so the broker releases the
        // old exclusive queue before the new assertQueue runs. The reconnecting flag suppresses
        // the old connection's close/error handlers from scheduling a spurious reconnect.
        if (this.connection || this.channel) {
            await this.dropConnection();
        }

        this.connection = await openConnection(this.options, this._connectFn);
        this.connection.on('error', (error) => this.handleConnectionError(safeError(error, this.options.amqpUrl)));
        this.connection.on('close', () => this.handleConnectionClosed());

        this.channel = await this.connection.createChannel();
        this.channel.on('error', (error: unknown) =>
            this.handleConnectionError(safeError(error, this.options.amqpUrl)),
        );
        if (this.options.prefetchCount) {
            await this.channel.prefetch(this.options.prefetchCount);
        }

        await this.setupInfrastructure();

        this.bindingCheck = new BindingCheck(
            this.connection,
            routingExchangeName(this.options.exchangeName),
            this.options.bindingCheckInterval ?? DEFAULT_BINDING_CHECK_INTERVAL,
            this.logger,
            (error) => this.handleConnectionError(error),
        );
        this.bindingCheck.start();
    }

    private async setupInfrastructure(): Promise<void> {
        if (!this.channel) {
            throw new Error('AMQP channel not established');
        }

        const exchangeName = routingExchangeName(this.options.exchangeName);
        await this.channel.assertExchange(exchangeName, 'topic', { durable: true });

        const queueName = `${this.options.queuePrefix}.requests.${this.sessionId}`;
        await this.channel.assertQueue(queueName, {
            durable: false,
            exclusive: true,
            autoDelete: true,
            arguments: {
                'x-message-ttl': this.options.messageTTL ?? DEFAULT_MESSAGE_TTL,
                'x-expires': this.options.queueTTL ?? DEFAULT_QUEUE_TTL,
            },
        });

        await this.channel.bindQueue(queueName, exchangeName, ROUTING_PATTERNS.request);
        // Bind to client-originated notifications only. Do NOT bind to the server's own outbound
        // notification namespace (mcp.server-notification.#), or the server would consume its own
        // notifications (self-loopback).
        await this.channel.bindQueue(queueName, exchangeName, ROUTING_PATTERNS.clientNotification);
        await this.channel.consume(
            queueName,
            (message: ConsumeMessage | null) => {
                // A NULL message is not "nothing to do" — it is amqplib telling us the BROKER
                // cancelled our consumer (basic.cancel), which it sends when the queue is deleted
                // or an operator policy removes it. A cancel closes NEITHER the channel nor the
                // connection, so neither 'error' nor 'close' fires; without this branch the
                // transport would keep reporting connected while no request can arrive.
                if (!message) {
                    this.handleConsumerCancelled(queueName);
                    return;
                }
                this.handleIncomingMessage(message);
            },
            { noAck: false },
        );
    }

    /**
     * The broker took our consumer away while leaving the connection up.
     *
     * Routed into the SAME path a connection failure takes: the transport is
     * equally unable to serve requests either way, so it reports itself
     * equally unable and attempts the same recovery.
     */
    private handleConsumerCancelled(queueName: string): void {
        if (this.closing || this.reconnecting) {
            return;
        }
        this.handleConnectionError(
            new Error(
                `AMQP broker cancelled the consumer on '${queueName}'. The connection is still open, but no ` +
                `request can reach this server until the consumer is re-established. This usually means the ` +
                `queue was deleted or removed by an operator policy.`,
            ),
        );
    }

    // ── Private: incoming message handling ───────────────────────────────────

    private handleIncomingMessage(message: ConsumeMessage): void {
        const channel = this.channel;
        if (!channel) {
            return;
        }

        if (this.bindingCheck?.consume(message)) {
            this.ackDelivery(channel, message);
            return;
        }

        let internalId: string | undefined;
        try {
            if (message.content.byteLength > this.maxMessageSize) {
                throw new Error(`Incoming message exceeds maxMessageSize (${message.content.byteLength} bytes)`);
            }

            const { message: jsonRpcMessage, error } = parseMessage(message.content);
            if (!jsonRpcMessage) {
                throw error;
            }

            if ('id' in jsonRpcMessage) {
                const routing = this.routingFor(jsonRpcMessage, message);
                // Rewrite the client-chosen id to a globally-unique internal id BEFORE handing the
                // message to the server, so two clients that both use id=1 do not collide in the
                // routing store. The response path rewrites the id back to the client's original.
                internalId = `amqp-${this.sessionId}-${++this.internalIdSeq}`;
                (jsonRpcMessage as { id: RequestId }).id = internalId;
                // The SDK answers only what its own schema accepts. A route stored for anything
                // else would never be consumed.
                if (!isSdkRequest(jsonRpcMessage)) {
                    throw new Error('Refused a message with an id that is not a valid JSON-RPC request');
                }
                if (this.routingInfoStore.size >= this.maxPending) {
                    this.refuseBusy(channel, routing);
                    this.ackDelivery(channel, message);
                    return;
                }
                this.routingInfoStore.set(internalId, routing);
            } else {
                if (!isSdkNotification(jsonRpcMessage)) {
                    throw new Error('Refused a message without an id that is not a valid JSON-RPC notification');
                }
                if (jsonRpcMessage.method === 'notifications/cancelled' && !this.resolveCancellation(jsonRpcMessage, message)) {
                    this.ackDelivery(channel, message);
                    return;
                }
            }

            this.onmessage?.(jsonRpcMessage);
            this.ackDelivery(channel, message);
        } catch (error) {
            // One message was refused; the connection is as healthy as before, so this never
            // touches connectionState.lastError.
            if (internalId !== undefined) {
                this.routingInfoStore.delete(internalId);
            }
            try { channel.nack(message, false, false); } catch { /* best-effort */ }
            this.onerror?.(markError(error, 'message'));
        }
    }

    // Best-effort: amqplib throws when the channel has closed, which is the connection's failure and
    // must not undo a request the SDK has already accepted.
    private ackDelivery(channel: Channel, message: ConsumeMessage): void {
        try { channel.ack(message); } catch { /* the broker has already dropped the delivery */ }
    }

    /** Where the response to a request goes.  Throws for a request that could not be answered. */
    private routingFor(request: JSONRPCMessage & { id?: unknown }, message: ConsumeMessage): RoutingInfo {
        const id = request.id;
        const validId = typeof id === 'string' ? id.length <= MAX_REQUEST_ID_LENGTH : Number.isFinite(id);
        if (!validId) {
            throw new Error(
                `Refused a message whose id is not a finite number or a string of at most ${MAX_REQUEST_ID_LENGTH} characters`,
            );
        }
        const { correlationId, replyTo, userId } =
            message.properties as { correlationId?: unknown; replyTo?: unknown; userId?: unknown };
        if (typeof correlationId !== 'string' || !correlationId || typeof replyTo !== 'string' || !replyTo) {
            throw new Error('Refused a request without both replyTo and correlationId: it could not be answered');
        }
        if (!this.mayReplyTo(replyTo)) {
            throw new Error('Refused a request whose replyTo is not an allowed reply queue');
        }
        return {
            correlationId,
            replyTo,
            timestamp: Date.now(),
            originalId: id as RequestId,
            ...(typeof userId === 'string' ? { userId } : {}),
        };
    }

    /** Answer a request there is no room for.  It never reaches the SDK, so it did not run. */
    private refuseBusy(channel: Channel, routing: RoutingInfo): void {
        this.reply(channel, routing, {
            jsonrpc: '2.0',
            id: routing.originalId,
            error: {
                code: SERVER_BUSY_ERROR_CODE,
                message: 'Server busy: too many requests in progress. The request did not run; retry later.',
                data: { reason: 'server-busy' },
            },
        });
        this.busyRefusals += 1;
        const now = Date.now();
        if (now - this.busyLoggedAt >= BUSY_LOG_INTERVAL) {
            this.logger.warn('Answered requests with a busy error: the in-flight request limit is reached', {
                limit: this.maxPending,
                refused: this.busyRefusals,
            });
            this.busyLoggedAt = now;
            this.busyRefusals = 0;
        }
    }

    private reply(channel: Channel, routing: RoutingInfo, message: JSONRPCMessage): void {
        channel.sendToQueue(routing.replyTo, Buffer.from(JSON.stringify(message)), {
            correlationId: routing.correlationId,
            contentType: 'application/json',
            persistent: false,
        });
    }

    /**
     * Point a `notifications/cancelled` at the request it cancels and release that request's
     * route.  False to drop the cancellation.
     *
     * The SDK finds the handler to abort by `params.requestId`, and the handler was keyed by the
     * internal id, so the client's own id never matches.  The SDK sends no response for a
     * cancelled request, so nothing else would ever consume the route.
     */
    private resolveCancellation(notification: JSONRPCMessage, message: ConsumeMessage): boolean {
        const requestId = this.cancelledRequestOf(message);
        if (requestId === undefined) {
            return false;
        }
        const cancellation = notification as { params?: Record<string, unknown> };
        cancellation.params = { ...cancellation.params, requestId };
        if (!CancelledNotificationSchema.safeParse(notification).success) {
            // The SDK would ignore it and still answer the request.
            throw new Error('Refused an invalid notifications/cancelled');
        }
        this.routingInfoStore.delete(requestId);
        return true;
    }

    /**
     * The internal id of the request a `notifications/cancelled` cancels, or undefined to drop it.
     *
     * TRANSPORT_CONTRACT §2, and BINDING §11 rule 5 for 2.0.0's legacy era: the cancellation names
     * its request by header `mcp-request-message-id`, holding the request's `correlationId`,
     * compared as an exact string with the requests in flight. When the request carried `user_id`,
     * the cancellation must carry the same one. A cancellation without the header, or matching nothing, is dropped: a
     * raw `params.requestId` never identifies a request across clients (every client numbers
     * from 0), and MCP lets a receiver ignore a cancellation. Passing it through unchanged would
     * also let a client that learned this server's internal id scheme cancel another's request.
     */
    private cancelledRequestOf(message: ConsumeMessage): RequestId | undefined {
        const header: unknown = message.properties.headers?.[CANCELLED_REQUEST_HEADER];
        const key = typeof header === 'string' ? header : Buffer.isBuffer(header) ? header.toString('utf8') : undefined;
        if (!key) {
            return undefined;
        }
        const userId = typeof message.properties.userId === 'string' ? message.properties.userId : undefined;
        for (const [internalId, routing] of this.routingInfoStore) {
            if (routing.correlationId !== key) {
                continue;
            }
            // Another principal may have used the same correlationId, so keep looking.
            if (routing.userId === undefined || routing.userId === userId) {
                return internalId;
            }
        }
        return undefined;
    }

    // ── Private: outgoing message handling ───────────────────────────────────

    private handleResponseMessage(message: JSONRPCMessage, options?: TransportSendOptions): void {
        if (!this.channel) {
            throw new Error('AMQP channel not established');
        }

        // The server echoes back the (internal) id it received on onmessage, via relatedRequestId
        // or message.id. Look up routing by that internal id, then rewrite the outbound response's
        // id back to the client's original id so the client sees the id IT sent.
        const lookupId = this.responseLookupId(message, options);
        const routingInfo = this.routingInfoStore.get(lookupId);
        if (!routingInfo) {
            throw new Error(`No routing info for related request ${lookupId}`);
        }
        this.routingInfoStore.delete(lookupId);

        this.reply(this.channel, routingInfo, { ...message, id: routingInfo.originalId } as JSONRPCMessage);
    }

    // A message classified as a response has an id.
    private responseLookupId(message: JSONRPCMessage, options?: TransportSendOptions): RequestId {
        return options?.relatedRequestId ?? (message as { id: RequestId }).id;
    }

    // ── Private: recovery ───────────────────────────────────────────────────

    private handleConnectionError(error: Error): void {
        // Ignore errors from the old connection while we are intentionally tearing it down.
        if (this.reconnecting) {
            return;
        }
        markError(error, 'connection');
        this.bindingCheck?.stop();
        this.connectionState.connected = false;
        this.connectionState.lastError = error;
        this.onerror?.(error);
        if (!this.closing) {
            this.scheduleReconnect();
        }
    }

    private handleConnectionClosed(): void {
        // Ignore the close event fired by our own intentional teardown during reconnect.
        if (this.reconnecting) {
            return;
        }
        this.connectionState.connected = false;
        if (!this.closing) {
            this.scheduleReconnect();
        }
    }

    private scheduleReconnect(): void {
        const maxReconnectAttempts = this.options.maxReconnectAttempts ?? 10;
        const reconnectDelay = this.options.reconnectDelay ?? 5000;
        if (this.closing || this.reconnectTimer) {
            return;
        }
        if (this.connectionState.reconnectAttempts >= maxReconnectAttempts) {
            this.connectionState.lastError ??= new Error('Maximum reconnection attempts exceeded');
            this.forgetRoutes();
            // The last attempt may have connected and then failed to set up its queue.
            void this.dropConnection();
            this.notifyClosed();
            return;
        }

        this.connectionState.reconnectAttempts += 1;
        this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null;
            if (this.closing) {
                return;
            }
            void this.connect()
                .then(async () => {
                    if (this.closing) {
                        // close() ran while this was connecting and could not see the connection.
                        await this.dropConnection();
                        return;
                    }
                    this.connectionState.connected = true;
                    this.connectionState.reconnectAttempts = 0;
                    this.connectionState.lastError = undefined;
                })
                .catch((error: unknown) => {
                    this.connectionState.lastError = safeError(error, this.options.amqpUrl);
                    this.scheduleReconnect();
                });
        }, reconnectDelay);
        this.reconnectTimer.unref?.();
    }

    // ── Private: routing info TTL cleanup ───────────────────────────────────

    private startRoutingCleanup(): void {
        if (this.cleanupTimer) {
            clearInterval(this.cleanupTimer);
        }
        const ttl = this.options.messageTTL ?? DEFAULT_MESSAGE_TTL;
        this.cleanupTimer = setInterval(() => {
            const cutoff = Date.now() - ttl;
            for (const [requestId, routingInfo] of this.routingInfoStore.entries()) {
                if (routingInfo.timestamp < cutoff) {
                    this.routingInfoStore.delete(requestId);
                }
            }
        }, 60_000);
        this.cleanupTimer.unref?.();
    }

    private notifyClosed(): void {
        if (this.closeNotified) {
            return;
        }
        this.closeNotified = true;
        this.ontransportclosed?.(this.connectionState.lastError);
        this.onclose?.();
    }
}

/** Alias matching Open Discovery's class name. */
export { AMQPServerTransport as AmqpServerTransport };
