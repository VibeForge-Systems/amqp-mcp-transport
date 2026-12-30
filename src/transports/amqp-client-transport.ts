/**
 * AMQP Client Transport for Model Context Protocol
 *
 * Implements the MCP Transport interface over AMQP, sending raw JSON-RPC 2.0
 * messages as the message body with transport metadata carried in AMQP
 * message properties (correlationId, replyTo, contentType).
 *
 * Wire behaviour (normative text: docs/TRANSPORT_CONTRACT.md):
 *  - Requests publish under `mcp.request.<method>` with `replyTo` set to this
 *    client's exclusive reply queue and a fresh `correlationId`.
 *  - Requests publish `mandatory: true`.  When no server queue is bound for a
 *    request's key, the broker returns it, and the request fails at once with
 *    a no-route JSON-RPC error instead of waiting for the SDK's timeout.
 *  - Client notifications publish under `mcp.client-notification.<method>`.
 *  - Server notifications are received from `mcp.server-notification.#`.
 *  - Clients never send JSON-RPC responses: servers do not initiate requests
 *    over this transport.
 *  - The transport exposes no `sessionId`.  The SDK's `Client.connect()` reads
 *    a set `sessionId` as a reconnect and skips `initialize`; without one it
 *    runs the handshake.
 *  - Reconnection is suppressed after intentional close(), and a broker-side
 *    consumer cancel is treated as a connection failure.
 */

import type { Channel, ConsumeMessage } from 'amqplib';
import type {
    AMQPClientTransportOptions,
    ConnectionState,
    JSONRPCMessage,
    MessageExtraInfo,
    RequestId,
    Transport,
    TransportLogger,
    TransportSendOptions,
} from "./types.js";
import type { AMQPConnection } from "./amqp-server-transport.js";
import {
    ROUTING_PATTERNS,
    CANCELLED_REQUEST_HEADER,
    createDefaultLogger,
    detectMessageType,
    generateCorrelationId,
    generateSessionId,
    isJSONRPCRequest,
    parseMessage,
    routingExchangeName,
} from "./amqp-utils.js";
import { INVALID_CONNECT_TIMEOUT, isValidConnectTimeout } from "./broker-url.js";
import { openConnection, safeError, type AmqpConnectFn } from "./connection.js";
import { markError } from "./errors.js";
import { createRoutingKeyResolver, type RoutingKeyResolver } from "./routing-key.js";

/**
 * JSON-RPC error code for a request the broker returned unrouted.  It is the
 * MCP SDK's `ErrorCode.ConnectionClosed`, which callers already treat as "the
 * server could not be reached".  The error's `data.reason` is `'no-route'`.
 */
const NO_ROUTE_ERROR_CODE = -32000;
// AMQP reply codes, which amqplib puts on the errors it rejects with.
const ACCESS_REFUSED = 403;
const NOT_FOUND = 404;
// How many sent-but-unanswered requests the client remembers, to key their cancellations.
const MAX_UNANSWERED_REQUESTS = 10_000;

// Request tracking
interface PendingRequest {
    id: RequestId;
    startTime: number;
    method: string | undefined;
    timeout: ReturnType<typeof setTimeout>;
    correlationId: string;
}

/** The parts of an amqplib `return` event the client reads. */
interface ReturnedMessage {
    properties?: { correlationId?: unknown };
    fields?: { replyCode?: unknown; replyText?: unknown; exchange?: unknown; routingKey?: unknown };
}

/**
 * AMQP Client Transport for Model Context Protocol
 */
export class AMQPClientTransport implements Transport {
    private connection: AMQPConnection | null = null;
    private channel: Channel | null = null;
    private responseQueue: string | null = null;

    private readonly connectionState: ConnectionState = { connected: false, reconnectAttempts: 0 };
    private readonly logger: TransportLogger;
    private readonly routingKeyFor: RoutingKeyResolver;
    private closing = false;
    private closeNotified = false;
    // True while connect() is intentionally tearing down the previous connection, so the old
    // connection's close/error listeners do not schedule a spurious reconnect.
    private reconnecting = false;
    private reconnectTimer: ReturnType<typeof setTimeout> | null = null;

    /**
     * Client-local id that namespaces correlation ids; it is not an MCP session.  Private, and not
     * named `sessionId`: the SDK's `Client.connect()` skips `initialize` when the transport has a
     * `sessionId`, which it reads as a reconnect.
     */
    private readonly instanceId: string;

    // Correlation tracking
    private pendingRequests = new Map<string, PendingRequest>();
    // JSON-RPC id -> correlationId of each request sent and not yet answered. Kept past
    // responseTimeout, because the SDK's own timeout (60 s by default) is longer than the
    // transport's (30 s), and the cancellation it then sends must still name its request.
    // Bounded: the oldest entry goes first.
    private unansweredRequests = new Map<RequestId, string>();

    private _protocolVersion?: string;

    // Transport interface callbacks
    onclose?: () => void;
    onerror?: (error: Error) => void;
    onmessage?: (message: JSONRPCMessage, extra?: MessageExtraInfo) => void;

    /**
     * Injectable connect function for testing. When set, `start()` uses this
     * instead of importing amqplib.  The signature matches `amqplib.connect()`.
     * @internal
     */
    _connectFn?: AmqpConnectFn;

    constructor(private options: AMQPClientTransportOptions) {
        this.validateOptions();

        this.options = {
            reconnectDelay: 5000,
            maxReconnectAttempts: 10,
            responseTimeout: 30000,
            prefetchCount: 10,
            messageTTL: 60000,
            queueTTL: 300000,
            maxMessageSize: 1_048_576,
            ...options
        };
        this.logger = options.logger ?? createDefaultLogger('AMQP_CLIENT_TRANSPORT');
        this.routingKeyFor = createRoutingKeyResolver(this.options.routingKeyStrategy, this.logger);
        this.instanceId = generateSessionId();
    }

    private validateOptions(): void {
        if (!this.options.amqpUrl) {
            throw new Error('amqpUrl is required');
        }
        if (!this.options.serverQueuePrefix) {
            throw new Error('serverQueuePrefix is required');
        }
        if (!this.options.exchangeName) {
            throw new Error('exchangeName is required');
        }
        if (!isValidConnectTimeout(this.options.connectTimeout)) {
            throw new Error(INVALID_CONNECT_TIMEOUT);
        }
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
     * The raw JSON-RPC message is sent as the AMQP body.  Transport metadata
     * (correlationId, replyTo) is carried in AMQP message properties.
     */
    async send(message: JSONRPCMessage, _options?: TransportSendOptions): Promise<void> {
        if (!this.connectionState.connected || !this.channel) {
            throw new Error('Transport not connected');
        }

        const messageType = detectMessageType(message);
        const exchangeName = routingExchangeName(this.options.exchangeName);
        const messageBuffer = Buffer.from(JSON.stringify(message));

        switch (messageType) {
            case 'request':
                this.sendRequest(message, messageBuffer, exchangeName);
                break;
            case 'notification':
                this.sendNotification(message, messageBuffer, exchangeName);
                break;
            case 'response':
                // Nothing on the server side consumes client responses: servers do not initiate
                // requests over this transport. Failing loudly beats publishing into a void.
                throw new Error(
                    'Client responses are not supported over the AMQP transport: servers do not initiate ' +
                    'requests. See docs/TRANSPORT_CONTRACT.md §5.'
                );
        }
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

        for (const [, pending] of this.pendingRequests) {
            clearTimeout(pending.timeout);
        }
        this.pendingRequests.clear();
        this.unansweredRequests.clear();

        try {
            await this.teardownConnection();
        } finally {
            this.notifyClosed();
        }
    }

    setProtocolVersion(version: string): void {
        this._protocolVersion = version;
    }

    get protocolVersion(): string | undefined {
        return this._protocolVersion;
    }

    // ── Private: connection setup ───────────────────────────────────────────

    private async teardownConnection(): Promise<void> {
        const channel = this.channel;
        const connection = this.connection;
        this.channel = null;
        this.connection = null;
        this.responseQueue = null;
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
        // Tear down any previous connection first so a reconnect does not leak it.
        if (this.connection || this.channel) {
            await this.dropConnection();
        }

        this.connection = await openConnection(this.options, this._connectFn);
        this.connection.on('error', (error) => this.handleConnectionError(safeError(error, this.options.amqpUrl)));
        this.connection.on('close', () => this.handleConnectionClosed());

        this.channel = await this.openChannelOnExchange(this.connection);
        this.channel.on('error', (error: unknown) =>
            this.handleConnectionError(safeError(error, this.options.amqpUrl)),
        );
        // Requests publish mandatory; the broker hands back any it cannot route.
        this.channel.on('return', (message: ReturnedMessage) => this.handleReturnedRequest(message));
        if (this.options.prefetchCount) {
            await this.channel.prefetch(this.options.prefetchCount);
        }

        await this.setupInfrastructure();
    }

    private async setupInfrastructure(): Promise<void> {
        if (!this.channel) throw new Error('AMQP channel not established');

        // Exclusive response queue
        const responseQueueResult = await this.channel.assertQueue('', {
            exclusive: true,
            autoDelete: true,
            arguments: {
                'x-message-ttl': this.options.messageTTL,
                'x-expires': this.options.queueTTL
            }
        });
        const responseQueue = responseQueueResult.queue;
        this.responseQueue = responseQueue;

        await this.channel.consume(responseQueue, (msg: ConsumeMessage | null) => {
            if (!msg) {
                this.handleConsumerCancelled(responseQueue);
                return;
            }
            this.handleResponse(msg);
            this.safeAck(msg);
        }, { noAck: false });

        await this.subscribeToNotifications(routingExchangeName(this.options.exchangeName));
    }

    /**
     * A channel, once the routing exchange is known to exist.
     *
     * The server declares the exchange, and looking it up needs no permission on it, so a client
     * account needs none to configure it.  Only when it is missing does the client try to declare
     * it, which lets a client that has the permission start before its server.
     */
    private async openChannelOnExchange(connection: AMQPConnection): Promise<Channel> {
        const exchangeName = routingExchangeName(this.options.exchangeName);
        const channel = await connection.createChannel();
        // The broker closes the channel on a failed lookup. The rejection below reports it.
        const ignore = () => undefined;
        channel.on('error', ignore);
        try {
            await channel.checkExchange(exchangeName);
            return channel;
        } catch (error) {
            if ((error as { code?: unknown }).code !== NOT_FOUND) {
                throw error;
            }
        }

        const declaring = await connection.createChannel();
        declaring.on('error', ignore);
        try {
            await declaring.assertExchange(exchangeName, 'topic', { durable: true });
            return declaring;
        } catch (error) {
            if ((error as { code?: unknown }).code !== ACCESS_REFUSED) {
                throw error;
            }
            throw Object.assign(
                new Error(
                    `Exchange '${exchangeName}' does not exist, and this account may not declare it. ` +
                    'Start the server, which declares it, first.',
                ),
                { code: NOT_FOUND },
            );
        }
    }

    // ── Private: message sending ────────────────────────────────────────────

    private sendRequest(message: JSONRPCMessage, messageBuffer: Buffer, exchangeName: string): void {
        if (!isJSONRPCRequest(message)) {
            throw new Error('Invalid request message format');
        }
        if (!this.responseQueue) {
            throw new Error('Response queue not available');
        }
        if (!this.channel) throw new Error('AMQP channel not established');

        const correlationId = generateCorrelationId(this.instanceId);
        const routingKey = this.routingKeyFor(message, 'request');

        this.setupRequestTimeout(correlationId, message.id, message.method);
        this.unansweredRequests.delete(message.id);
        this.unansweredRequests.set(message.id, correlationId);
        if (this.unansweredRequests.size > MAX_UNANSWERED_REQUESTS) {
            this.unansweredRequests.delete(this.unansweredRequests.keys().next().value!);
        }

        this.channel.publish(exchangeName, routingKey, messageBuffer, {
            correlationId,
            replyTo: this.responseQueue,
            contentType: 'application/json',
            timestamp: Date.now(),
            persistent: false,
            mandatory: true,
        });
    }

    private sendNotification(message: JSONRPCMessage, messageBuffer: Buffer, exchangeName: string): void {
        if (!this.channel) throw new Error('AMQP channel not established');

        const routingKey = this.routingKeyFor(message, 'client-notification');
        const cancelled = this.cancelledCorrelationId(message);

        this.channel.publish(exchangeName, routingKey, messageBuffer, {
            contentType: 'application/json',
            persistent: false,
            timestamp: Date.now(),
            ...(cancelled !== undefined ? { headers: { [CANCELLED_REQUEST_HEADER]: cancelled } } : {}),
        });
    }

    /**
     * For a `notifications/cancelled`, the correlationId of the request it cancels, which the
     * server matches it by (TRANSPORT_CONTRACT §2). Undefined for a request already answered, or
     * never sent by this client: the server then drops the cancellation, as MCP allows.
     */
    private cancelledCorrelationId(message: JSONRPCMessage): string | undefined {
        if ((message as { method?: unknown }).method !== 'notifications/cancelled') {
            return undefined;
        }
        const requestId = (message as { params?: { requestId?: unknown } }).params?.requestId;
        if (typeof requestId !== 'string' && typeof requestId !== 'number') {
            return undefined;
        }
        return this.unansweredRequests.get(requestId);
    }

    // ── Private: message receiving ──────────────────────────────────────────

    private handleResponse(msg: ConsumeMessage): void {
        try {
            if (msg.content.length > (this.options.maxMessageSize ?? 1_048_576)) {
                this.onerror?.(markError(new Error(`Incoming message exceeds maxMessageSize (${msg.content.length} bytes)`), 'message'));
                return;
            }

            const { message: response, error } = parseMessage(msg.content);
            if (!response) throw error;
            // Deliver only the answer to a request this client sent and has not had answered. The
            // correlationId and the id must both name it. A late answer, after responseTimeout,
            // still counts: the SDK waits longer than the transport does.
            const correlationId: unknown = msg.properties?.correlationId;
            const id = (response as { id?: unknown }).id as RequestId;
            const isResponse = !('method' in response) && ('result' in response || 'error' in response);
            if (!isResponse || typeof correlationId !== 'string' || this.unansweredRequests.get(id) !== correlationId) {
                throw new Error('Dropped a message from the reply queue that answers no request in progress');
            }
            this.unansweredRequests.delete(id);
            const pending = this.pendingRequests.get(correlationId);
            if (pending) {
                clearTimeout(pending.timeout);
                this.pendingRequests.delete(correlationId);
            }

            this.onmessage?.(response);
        } catch (error) {
            this.onerror?.(markError(error, 'message'));
        }
    }

    private async subscribeToNotifications(exchangeName: string): Promise<void> {
        if (!this.channel) return;

        const notificationQueue = await this.channel.assertQueue('', {
            exclusive: true,
            autoDelete: true,
            arguments: {
                'x-message-ttl': this.options.messageTTL,
                'x-expires': this.options.queueTTL
            }
        });
        const queueName = notificationQueue.queue;

        // Server-originated notifications only; other clients' notifications live in the
        // client-notification namespace and must not reach this client.
        await this.channel.bindQueue(queueName, exchangeName, ROUTING_PATTERNS.serverNotification);

        await this.channel.consume(queueName, (msg: ConsumeMessage | null) => {
            if (!msg) {
                this.handleConsumerCancelled(queueName);
                return;
            }
            try {
                if (msg.content.length > (this.options.maxMessageSize ?? 1_048_576)) {
                    this.onerror?.(markError(new Error(`Incoming notification exceeds maxMessageSize (${msg.content.length} bytes)`), 'message'));
                } else {
                    // Only notifications belong here: responses arrive on the reply queue, and
                    // servers send no requests over this transport (TRANSPORT_CONTRACT §4, §5).
                    const { message: notification, error } = parseMessage(msg.content);
                    if (!notification) throw error;
                    if ('id' in notification || 'result' in notification || 'error' in notification) {
                        throw new Error('Dropped a message from the server-notification namespace that is not a notification');
                    }
                    this.onmessage?.(notification);
                }
            } catch (error) {
                this.onerror?.(markError(error, 'message'));
            }
            this.safeAck(msg);
        }, { noAck: false });
    }

    // ── Private: timeout & correlation ───────────────────────────────────────

    /**
     * The broker returned a mandatory publish it could not route.
     *
     * Only requests publish mandatory, so a returned message is a request no
     * server queue received.  Nothing will ever answer it, so the request
     * fails now: the SDK receives a JSON-RPC error for the request's own id,
     * just as if a server had answered with one.
     */
    private handleReturnedRequest(message: ReturnedMessage): void {
        const correlationId =
            typeof message.properties?.correlationId === 'string' ? message.properties.correlationId : undefined;
        const pending = correlationId === undefined ? undefined : this.pendingRequests.get(correlationId);
        if (!correlationId || !pending) {
            return;
        }
        clearTimeout(pending.timeout);
        this.pendingRequests.delete(correlationId);
        this.unansweredRequests.delete(pending.id);

        const fields = message.fields ?? {};
        const exchange = typeof fields.exchange === 'string' ? fields.exchange : undefined;
        const routingKey = typeof fields.routingKey === 'string' ? fields.routingKey : undefined;
        const replyCode = typeof fields.replyCode === 'number' ? fields.replyCode : undefined;
        const replyText = typeof fields.replyText === 'string' ? fields.replyText : undefined;
        const reply = [replyCode, replyText].filter((part) => part !== undefined).join(' ');

        this.onmessage?.({
            jsonrpc: '2.0',
            id: pending.id,
            error: {
                code: NO_ROUTE_ERROR_CODE,
                message:
                    `No MCP server is bound to exchange '${exchange ?? 'unknown'}' for routing key ` +
                    `'${routingKey ?? 'unknown'}'. The broker returned the request${reply ? ` (${reply})` : ''}.`,
                data: { reason: 'no-route', exchange, routingKey, replyCode, replyText },
            },
        } as JSONRPCMessage);
    }

    private setupRequestTimeout(correlationId: string, id: RequestId, method?: string): void {
        const timeoutMs = this.options.responseTimeout!;
        const timeout = setTimeout(() => {
            if (this.pendingRequests.has(correlationId)) {
                this.pendingRequests.delete(correlationId);
                this.onerror?.(markError(new Error(`Request timeout after ${timeoutMs}ms for ${method ?? 'unknown'}`), 'message'));
            }
        }, timeoutMs);
        timeout.unref?.();

        this.pendingRequests.set(correlationId, {
            id,
            startTime: Date.now(),
            method,
            timeout,
            correlationId
        });
    }

    private safeAck(msg: ConsumeMessage): void {
        if (this.channel) {
            try { this.channel.ack(msg); } catch { /* delivery tag may be stale */ }
        }
    }

    // ── Private: recovery ───────────────────────────────────────────────────

    private handleConsumerCancelled(queueName: string): void {
        if (this.closing || this.reconnecting) {
            return;
        }
        this.handleConnectionError(
            new Error(
                `AMQP broker cancelled the consumer on '${queueName}'. The connection is still open, but no ` +
                `response or notification can reach this client until the consumer is re-established.`,
            ),
        );
    }

    private handleConnectionError(error: Error): void {
        if (this.reconnecting) {
            return;
        }
        markError(error, 'connection');
        this.connectionState.connected = false;
        this.connectionState.lastError = error;
        this.onerror?.(error);
        if (!this.closing) {
            this.scheduleReconnect();
        }
    }

    private handleConnectionClosed(): void {
        if (this.reconnecting) {
            return;
        }
        this.connectionState.connected = false;
        if (!this.closing) {
            this.scheduleReconnect();
        }
    }

    private scheduleReconnect(): void {
        const maxAttempts = this.options.maxReconnectAttempts ?? 10;
        if (this.closing || this.reconnectTimer) {
            return;
        }
        if (this.connectionState.reconnectAttempts >= maxAttempts) {
            const error = markError(new Error('Maximum reconnection attempts exceeded'), 'connection');
            this.connectionState.lastError = error;
            // The last attempt may have connected and then failed to set up its queues.
            void this.dropConnection();
            this.onerror?.(error);
            this.notifyClosed();
            return;
        }

        this.connectionState.reconnectAttempts++;
        const delay = this.options.reconnectDelay ?? 5000;

        this.reconnectTimer = setTimeout(() => {
            this.reconnectTimer = null;
            if (this.closing) return;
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
        }, delay);
        this.reconnectTimer.unref?.();
    }

    private notifyClosed(): void {
        if (this.closeNotified) {
            return;
        }
        this.closeNotified = true;
        this.onclose?.();
    }
}

/** Alias in the casing Open Discovery uses. */
export { AMQPClientTransport as AmqpClientTransport };
