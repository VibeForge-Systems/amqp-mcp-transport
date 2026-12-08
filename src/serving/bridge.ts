/**
 * The AMQP side of serveAmqp: one server instance's exchanges, from consume to acknowledgement
 * (BINDING §6.1, §6.3, §6.4, §7). It is engine-neutral: a {@link ServingEngine} serves each
 * admitted request, and the bridge moves what the engine emits to the request's reply address.
 *
 * Per request delivery:
 * 1. binding-core classifies it (§7.4, §8). A rejection is answered when addressable and the
 *    table gives a response, then dead-lettered: copy to `{ns}.mcp.dlx` with `x-mcp-reject-reason`,
 *    wait for the confirm, ack the original.
 * 2. An exchange record `{principal, messageId, replyTo, deadline, redelivered, abort}` is
 *    registered (§6.1 item 3). A cancellation that arrived first drops the request (§6.4 item 5).
 * 3. A redelivered `tools/call` for a tool that is neither `readOnlyHint` nor `idempotentHint` is
 *    refused with -32603 `redelivered-non-idempotent` and acked, never re-run (§7.2 item 3).
 * 4. The engine serves it. Each message it emits is published to `reply_to` with
 *    `correlation_id = message_id`, one after another on the instance's confirm channel, so
 *    emission order is wire order (I2, I3, I8).
 * 5. The delivery is acked once the terminal response is publisher-confirmed (§7.2 item 2). A
 *    listen delivery is acked once its acknowledgement notification is confirmed (§6.3 item 2).
 *
 * Every abort goes through the exchange's AbortController, and the engine stops at once:
 * - a matched cancellation (§6.4 item 4): no response, ack;
 * - the deadline (§7.1 item 2): no response, ack;
 * - a 312 return for one of its replies (§7.3 item 2): no further sends, ack;
 * - a DrainTimeoutError from the confirm channel (§7.3 item 4): no further sends, ack;
 * - connection loss: nothing can be sent or acked; the broker redelivers under §7.2;
 * - a listen stream's lifetime, or shutdown: the stream ends with notifications/cancelled and the
 *   complete result (§6.3 item 4); an unfinished request is returned to the queue on shutdown.
 */

import { EventEmitter } from 'node:events';
import {
    authInfoFor,
    buildDeadLetter,
    buildServerMessage,
    classifyInbound,
    ExchangeRegistry,
    HEADER_TRACEPARENT,
    HEADER_TRACESTATE,
    headerString,
    listenLifetimeMs,
    LOG_LEVEL_META_KEY,
    redeliveredNonIdempotentResponse,
    redeliveryAction,
    type AmqpAuthInfo,
    type AuthInfoOptions,
    type BindingNames,
    type ClassifyOptions,
    type DeadLetterReason,
    type DispatchNotification,
    type DispatchRequest,
    type JsonRpcId,
    type OutboundEnvelope,
    type Rejection,
} from '../binding/index.js';
import {
    DrainTimeoutError,
    PublishNackedError,
    type AmqpServerProfileEvents,
    type InboundDelivery,
    type ReturnedMessage,
    type ServerProfileHandlers,
} from '../profile/amqp091/index.js';
import { syntheticMessage, type EngineMessage, type ServingEngine } from './engine.js';

/** What the bridge needs from a server profile. The 0-9.1 profile's AmqpServerProfile is the real one. */
export interface ServerProfilePort {
    readonly principal: string;
    readonly instance: string;
    start(handlers: ServerProfileHandlers): Promise<void>;
    publish(envelope: OutboundEnvelope): Promise<void>;
    stopConsuming(): Promise<void>;
    close(): Promise<void>;
    on<K extends keyof AmqpServerProfileEvents>(event: K, listener: (...args: AmqpServerProfileEvents[K]) => void): unknown;
}

/** Why an exchange was aborted. */
export type AbortReason =
    /** A matching notifications/cancelled from the request's own principal (§6.4). */
    | 'cancelled'
    /** The request deadline passed (§7.1 item 2). */
    | 'expired'
    /** A reply was returned 312: the reply address is gone (§7.3 item 2). */
    | 'returned'
    /** A reply waited for `drain` longer than the drain timeout (§7.3 item 4). */
    | 'drain-timeout'
    /** The broker nacked a reply. */
    | 'nacked'
    /** The connection that received the request is gone; the broker redelivers it. */
    | 'lost'
    /** A listen stream reached its lifetime bound (§6.3 item 3). */
    | 'lifetime'
    /** The instance is shutting down. */
    | 'shutdown';

/** The error an exchange's signal is aborted with. */
export class ExchangeAbortedError extends Error {
    override readonly name = 'ExchangeAbortedError';
    constructor(readonly reason: AbortReason) {
        super(`The exchange was aborted: ${reason}`);
    }
}

/** BINDING §10 item 2 outcomes. */
export type ExchangeOutcome = 'complete' | 'input_required' | 'task' | 'error' | 'cancelled' | 'expired' | 'returned' | 'dead-lettered';

/** One structured event per exchange (BINDING §10 item 2). It never carries a body (§10 item 3). */
export interface ExchangeEvent {
    messageId: string | undefined;
    correlationId: string | undefined;
    svc: string;
    method: string | undefined;
    name: string | undefined;
    era: 'modern';
    outcome: ExchangeOutcome;
    /** Why the exchange was aborted, when it was. */
    abortReason?: AbortReason;
    /** For `dead-lettered`. */
    rejectReason?: DeadLetterReason;
    /** From the request's `timestamp` property, when it has one. */
    queueWaitMs?: number;
    serviceMs: number;
}

/** A request handed to the engine. */
export interface DispatchEvent {
    messageId: string;
    method: string;
    name: string | undefined;
    principal: string;
    redelivered: boolean;
}

/** What happened to a client cancellation (§6.4 item 3). */
export interface CancellationEvent {
    principal: string;
    targetMessageId: string | undefined;
    result: 'matched' | 'recorded' | 'ambiguous' | 'unmatched';
}

export interface BridgeEvents {
    dispatch: [event: DispatchEvent];
    exchange: [event: ExchangeEvent];
    cancellation: [event: CancellationEvent];
    /** Something failed that no exchange can report: the engine, a dead letter, the connection. */
    error: [error: Error];
}

export interface BridgeConfig {
    names: BindingNames;
    authInfo: AuthInfoOptions;
    maxMessageSize: number;
    minUsefulMs?: number;
    defaultRequestMs?: number;
    maxRequestMs?: number;
    /** Listen lifetime bound (§6.3 item 3). */
    maxListenMs: number;
    /** How long close() lets in-flight requests finish before returning them to the queue. */
    shutdownGraceMs: number;
    /** The pre-arrival cancellation record (§6.4 item 5). */
    cancellations: { ttlMs: number; maxEntries: number };
}

interface Exchange {
    readonly principal: string;
    readonly messageId: string;
    readonly replyTo: string;
    readonly requestId: JsonRpcId;
    readonly method: string;
    readonly name: string | undefined;
    readonly listen: boolean;
    readonly delivery: InboundDelivery;
    readonly authInfo: AmqpAuthInfo;
    readonly abort: AbortController;
    readonly trace: Record<string, string>;
    readonly consumedAt: number;
    readonly queueWaitMs: number | undefined;
    reason: AbortReason | undefined;
    returned: boolean;
    acked: boolean;
    finished: Promise<void>;
}

/** Rejects when `signal` aborts first; `promise` keeps running and its outcome is ignored. */
function unlessAborted<T>(promise: Promise<T>, signal: AbortSignal): Promise<T> {
    if (signal.aborted) {
        promise.catch(() => undefined);
        return Promise.reject(signal.reason);
    }
    return new Promise<T>((resolve, reject) => {
        const onAbort = () => reject(signal.reason);
        signal.addEventListener('abort', onAbort, { once: true });
        promise.then(
            (value) => {
                signal.removeEventListener('abort', onAbort);
                resolve(value);
            },
            (err: unknown) => {
                signal.removeEventListener('abort', onAbort);
                reject(err);
            },
        );
    });
}

function outcomeOf(terminal: EngineMessage | undefined, reason: AbortReason | undefined): ExchangeOutcome {
    switch (reason) {
        case 'cancelled': return 'cancelled';
        case 'expired': return 'expired';
        case 'returned': return 'returned';
        case 'lifetime': return 'complete';
        case undefined: break;
        default: return 'error';
    }
    if (terminal === undefined || 'error' in terminal.message) return 'error';
    const result = terminal.message['result'] as Record<string, unknown> | undefined;
    const resultType = result?.['resultType'];
    return resultType === 'input_required' ? 'input_required' : resultType === 'task' ? 'task' : 'complete';
}

function hasLogLevel(params: Record<string, unknown> | undefined): boolean {
    const meta = params?.['_meta'];
    return meta !== null && typeof meta === 'object' && typeof (meta as Record<string, unknown>)[LOG_LEVEL_META_KEY] === 'string';
}

export class AmqpBridge extends EventEmitter<BridgeEvents> {
    private readonly registry: ExchangeRegistry<Exchange>;
    private readonly live = new Set<Exchange>();
    /** By `message_id`, to find the exchange a returned reply belonged to. */
    private readonly byMessageId = new Map<string, Set<Exchange>>();
    private closing: Promise<void> | undefined;

    constructor(
        private readonly profile: ServerProfilePort,
        private readonly engine: ServingEngine,
        private readonly config: BridgeConfig,
    ) {
        super();
        this.registry = new ExchangeRegistry<Exchange>({
            pendingTtlMs: config.cancellations.ttlMs,
            maxPending: config.cancellations.maxEntries,
        });
    }

    get instance(): string {
        return this.profile.instance;
    }

    get principal(): string {
        return this.profile.principal;
    }

    /** Exchanges in flight, listen streams included. */
    get inFlight(): number {
        return this.live.size;
    }

    async start(): Promise<void> {
        this.profile.on('returned', (msg) => this.onReturned(msg));
        this.profile.on('lost', (_err, generation) => this.onLost(generation));
        this.profile.on('fatal', (err) => {
            for (const x of this.live) this.abortExchange(x, 'lost');
            this.report(err);
        });
        await this.profile.start({
            request: (delivery) => {
                void this.onRequest(delivery);
            },
            control: (delivery) => {
                void this.onControl(delivery);
            },
        });
    }

    /** Stop taking requests; in-flight exchanges and cancellations carry on. */
    async stopConsuming(): Promise<void> {
        await this.profile.stopConsuming();
    }

    /**
     * Graceful shutdown: stop consuming, end every listen stream (§6.3 item 4), let in-flight
     * requests finish within the grace period, return the rest to the queue, then close.
     */
    close(): Promise<void> {
        this.closing ??= this.shutdown();
        return this.closing;
    }

    private async shutdown(): Promise<void> {
        await this.profile.stopConsuming().catch((err: unknown) => this.report(err));
        for (const x of this.live) if (x.listen) this.abortExchange(x, 'shutdown');
        await this.settled(this.config.shutdownGraceMs);
        for (const x of this.live) this.abortExchange(x, 'shutdown');
        await this.settled(this.config.shutdownGraceMs);
        await this.engine.close().catch((err: unknown) => this.report(err));
        await this.profile.close();
    }

    /** Waits until no exchange is live, or `ms` passes. */
    private async settled(ms: number): Promise<void> {
        let timer: ReturnType<typeof setTimeout> | undefined;
        const timeout = new Promise<void>((resolve) => {
            timer = setTimeout(resolve, ms);
            timer.unref?.();
        });
        await Promise.race([Promise.all([...this.live].map((x) => x.finished)), timeout]);
        clearTimeout(timer);
    }

    // ─── consume ────────────────────────────────────────────────────────────

    private classifyOptions(consumedAt: number): ClassifyOptions {
        const c = this.config;
        return {
            svc: c.names.svc,
            consumedAt,
            maxMessageSize: c.maxMessageSize,
            ...(c.minUsefulMs !== undefined && { minUsefulMs: c.minUsefulMs }),
            ...(c.defaultRequestMs !== undefined && { defaultRequestMs: c.defaultRequestMs }),
            ...(c.maxRequestMs !== undefined && { maxRequestMs: c.maxRequestMs }),
        };
    }

    private async onRequest(delivery: InboundDelivery): Promise<void> {
        if (this.closing !== undefined) {
            // Delivered after the consumer was cancelled: another instance takes it.
            delivery.requeue();
            return;
        }
        let settledHere = false;
        try {
            const consumedAt = Date.now();
            const decision = classifyInbound(delivery.envelope, this.classifyOptions(consumedAt));
            switch (decision.kind) {
                case 'reject':
                    settledHere = true;
                    await this.deadLetter(delivery, decision, consumedAt);
                    return;
                case 'notification':
                    // Cannot pass the routing-key mirror on the request queue; handled anyway.
                    settledHere = true;
                    this.onNotification(decision);
                    delivery.ack();
                    return;
                case 'request':
                    settledHere = true;
                    await this.admit(delivery, decision, consumedAt);
                    return;
            }
        } catch (err) {
            this.report(err);
            // A bug, not a message fault: give the delivery back. The delivery limit bounds retries.
            if (!settledHere) delivery.requeue();
        }
    }

    private async onControl(delivery: InboundDelivery): Promise<void> {
        try {
            const consumedAt = Date.now();
            const decision = classifyInbound(delivery.envelope, this.classifyOptions(consumedAt));
            if (decision.kind === 'reject') await this.deadLetter(delivery, decision, consumedAt);
            else if (decision.kind === 'notification') this.onNotification(decision);
            // A request cannot pass the routing-key mirror on the control queue.
        } catch (err) {
            this.report(err);
        }
    }

    /**
     * Client notifications (§6.4). Only cancellations are acted on: a modern-era notification
     * fans out to every instance (§4.1 rule 5) and belongs to no exchange, so nothing else is
     * dispatched. Control deliveries are acked on receipt by the profile (§7.2 item 5).
     */
    private onNotification(n: DispatchNotification): void {
        if (n.method !== 'notifications/cancelled') return;
        const match = this.registry.matchCancellation({
            principal: n.principal,
            targetMessageId: n.targetMessageId,
            requestId: n.message.params?.['requestId'],
        });
        if (match.kind === 'matched') this.abortExchange(match.record, 'cancelled');
        this.emit('cancellation', { principal: n.principal, targetMessageId: n.targetMessageId, result: match.kind });
    }

    // ─── dead-lettering (§7.4) ──────────────────────────────────────────────

    private async deadLetter(delivery: InboundDelivery, r: Rejection, consumedAt: number): Promise<void> {
        const principal = this.profile.principal;
        if (r.reply !== undefined) {
            const reply = buildServerMessage(JSON.stringify(r.reply.response), {
                principal,
                requestMessageId: r.reply.correlationId,
                replyTo: r.reply.replyTo,
            });
            // The error response is best effort; the dead letter is the evidence that must not be lost.
            await this.profile.publish(reply).catch((err: unknown) => this.report(err));
        }
        try {
            await this.profile.publish(buildDeadLetter(delivery.envelope, { names: this.config.names, reason: r.reason, principal }));
        } catch (err) {
            this.report(err);
            delivery.requeue(); // not confirmed: give it back; the broker's delivery limit bounds retries
            return;
        }
        delivery.ack();
        const p = delivery.envelope.properties;
        this.emit('exchange', {
            messageId: p.messageId,
            correlationId: r.reply?.correlationId,
            svc: this.config.names.svc,
            method: headerString(delivery.envelope.headers, 'mcp-method') ?? undefined,
            name: undefined,
            era: 'modern',
            outcome: 'dead-lettered',
            rejectReason: r.reason,
            serviceMs: Date.now() - consumedAt,
        });
    }

    // ─── exchanges ──────────────────────────────────────────────────────────

    private async admit(delivery: InboundDelivery, d: DispatchRequest, consumedAt: number): Promise<void> {
        const headers = delivery.envelope.headers;
        const trace: Record<string, string> = {};
        for (const name of [HEADER_TRACEPARENT, HEADER_TRACESTATE]) {
            const value = headerString(headers, name);
            if (typeof value === 'string') trace[name] = value;
        }
        const timestamp = delivery.envelope.properties.timestamp;
        let finish: () => void = () => undefined;
        const x: Exchange = {
            principal: d.principal,
            messageId: d.messageId,
            replyTo: d.replyTo,
            requestId: d.message.id,
            method: d.method,
            name: d.name,
            listen: d.method === 'subscriptions/listen',
            delivery,
            authInfo: authInfoFor(d.principal, this.config.authInfo),
            abort: new AbortController(),
            trace,
            consumedAt,
            queueWaitMs: timestamp === undefined ? undefined : Math.max(0, consumedAt - timestamp * 1000),
            reason: undefined,
            returned: false,
            acked: false,
            finished: new Promise<void>((resolve) => {
                finish = resolve;
            }),
        };

        const registered = this.registry.register({ principal: d.principal, messageId: d.messageId, requestId: d.message.id }, x);
        if (registered !== 'registered') {
            // 'cancelled': its client gave up before it arrived (§6.4 item 5). 'duplicate': the same
            // (principal, message_id) is already in flight here, and that exchange will answer it.
            delivery.ack();
            this.exchangeEvent(x, undefined, registered === 'cancelled' ? 'cancelled' : undefined);
            finish();
            return;
        }
        this.track(x);
        try {
            if (d.redelivered && d.method === 'tools/call' && await this.refuseRedelivery(x, d)) return;
            if (x.listen) await this.serveListen(x, d);
            else await this.serveRequest(x, d);
        } finally {
            this.untrack(x);
            finish();
        }
    }

    /**
     * §7.2 item 3: a redelivered `tools/call` re-executes only for a tool annotated
     * `readOnlyHint: true` or `idempotentHint: true`, as `tools/list` reports it to this principal.
     * Anything else, including an unknown tool, is refused and acked. Returns true when refused.
     */
    private async refuseRedelivery(x: Exchange, d: DispatchRequest): Promise<boolean> {
        const annotations = x.name === undefined ? undefined : await this.engine.toolAnnotations(x.name, {
            authInfo: x.authInfo,
            meta: d.message.params?.['_meta'] as Record<string, unknown> | undefined,
            signal: x.abort.signal,
        });
        if (x.reason !== undefined) {
            this.settle(x, undefined);
            return true;
        }
        if (redeliveryAction(d.method, annotations) === 're-execute') return false;
        const refusal = syntheticMessage(redeliveredNonIdempotentResponse(x.requestId) as unknown as Record<string, unknown>, x.requestId);
        await this.send(x, refusal);
        this.settle(x, refusal);
        return true;
    }

    private engineRequest(x: Exchange, d: DispatchRequest) {
        this.emit('dispatch', { messageId: x.messageId, method: x.method, name: x.name, principal: x.principal, redelivered: d.redelivered });
        return this.engine.serve({ message: d.message, body: d.body, authInfo: x.authInfo, signal: x.abort.signal });
    }

    private async serveRequest(x: Exchange, d: DispatchRequest): Promise<void> {
        const timer = setTimeout(() => this.abortExchange(x, 'expired'), Math.max(0, d.deadline.deadlineAt - Date.now()));
        const logAllowed = hasLogLevel(d.message.params);
        let terminal: EngineMessage | undefined;
        try {
            for await (const m of this.engineRequest(x, d)) {
                if (x.reason !== undefined) break;
                if (!this.relayable(m, logAllowed)) continue;
                if (await this.send(x, m) !== 'sent') break;
                if (m.terminal) {
                    terminal = m;
                    break;
                }
            }
        } catch (err) {
            this.report(err);
        } finally {
            clearTimeout(timer);
        }
        if (terminal === undefined && x.reason === undefined) terminal = await this.answerFailure(x);
        this.settle(x, terminal);
    }

    /**
     * A listen stream (§6.3). The acknowledgement goes first (the SDK's listen router sends it),
     * and the delivery is acked once that is confirmed. The stream ends on its lifetime, on
     * shutdown, on a client cancellation, on a 312 return or on connection loss.
     */
    private async serveListen(x: Exchange, d: DispatchRequest): Promise<void> {
        const lifetime = listenLifetimeMs(x.delivery.envelope.properties.expiration, this.config.maxListenMs);
        const timer = setTimeout(() => this.abortExchange(x, 'lifetime'), lifetime);
        let terminal: EngineMessage | undefined;
        let first = true;
        try {
            for await (const m of this.engineRequest(x, d)) {
                if (x.reason !== undefined) break;
                if (!this.relayable(m, true)) continue;
                if (await this.send(x, m) !== 'sent') break;
                if (first) {
                    first = false;
                    // §6.3 item 2: acked at acknowledgement time, not at stream end.
                    x.acked = x.delivery.ack();
                }
                if (m.terminal) {
                    terminal = m;
                    break;
                }
            }
        } catch (err) {
            this.report(err);
        } finally {
            clearTimeout(timer);
        }
        if (x.reason === 'lifetime' || x.reason === 'shutdown') {
            // §6.3 item 4: notifications/cancelled for the listen request, then the complete
            // result, then nothing. The SDK wrote nothing after the abort.
            const cancelled = syntheticMessage({
                jsonrpc: '2.0',
                method: 'notifications/cancelled',
                params: {
                    requestId: x.requestId,
                    reason: x.reason === 'lifetime' ? 'The listen stream reached its lifetime bound' : 'The server is shutting down',
                },
            }, x.requestId);
            const complete = syntheticMessage({
                jsonrpc: '2.0',
                id: x.requestId,
                result: { resultType: 'complete', _meta: { 'io.modelcontextprotocol/subscriptionId': x.requestId } },
            }, x.requestId);
            if (await this.sendTeardown(x, cancelled) === 'sent') await this.sendTeardown(x, complete);
            terminal = complete;
        } else if (terminal === undefined && x.reason === undefined) {
            terminal = await this.answerFailure(x);
        }
        this.settle(x, terminal);
    }

    /**
     * BINDING §6.1 rules the bridge enforces whatever the engine emits: no JSON-RPC request to a
     * client (S2; input comes by MRTR), and no notifications/message for a request whose `_meta`
     * lacks a logLevel.
     */
    private relayable(m: EngineMessage, logAllowed: boolean): boolean {
        const method = m.message['method'];
        if (typeof method === 'string' && 'id' in m.message) {
            this.report(new Error(`The serving engine sent a '${method}' request to a client; it was not relayed (BINDING §6.1)`));
            return false;
        }
        return logAllowed || method !== 'notifications/message';
    }

    /** The engine ended without a response and nothing aborted the exchange: answer -32603. */
    private async answerFailure(x: Exchange): Promise<EngineMessage | undefined> {
        const failure = syntheticMessage({
            jsonrpc: '2.0',
            id: x.requestId,
            error: { code: -32603, message: 'Internal error: the serving engine produced no response' },
        }, x.requestId);
        return await this.send(x, failure) === 'sent' ? failure : undefined;
    }

    /**
     * Acknowledge or give back the delivery once the exchange is over, and report it.
     * - Lost: the generation is gone; the broker has already requeued it.
     * - Shutdown: unfinished, so it goes back to the queue for another instance (a listen
     *   delivery was acked at acknowledgement time and is unaffected).
     * - Everything else ends here: the terminal response was confirmed, or the exchange was
     *   cancelled, expired, returned or stalled, and re-running it would not help its client.
     */
    private settle(x: Exchange, terminal: EngineMessage | undefined): void {
        if (!x.acked && x.reason !== 'lost') {
            if (x.reason === 'shutdown' && terminal === undefined) x.delivery.requeue();
            else x.acked = x.delivery.ack();
        }
        this.exchangeEvent(x, terminal, x.reason);
    }

    private exchangeEvent(x: Exchange, terminal: EngineMessage | undefined, reason: AbortReason | undefined): void {
        this.emit('exchange', {
            messageId: x.messageId,
            correlationId: x.messageId,
            svc: this.config.names.svc,
            method: x.method,
            name: x.name,
            era: 'modern',
            outcome: outcomeOf(terminal, reason),
            ...(reason !== undefined && { abortReason: reason }),
            ...(x.queueWaitMs !== undefined && { queueWaitMs: x.queueWaitMs }),
            serviceMs: Date.now() - x.consumedAt,
        });
    }

    // ─── publishing ─────────────────────────────────────────────────────────

    private envelopeFor(x: Exchange, m: EngineMessage): OutboundEnvelope {
        return buildServerMessage(m.bytes, {
            principal: this.profile.principal,
            requestMessageId: x.messageId,
            replyTo: x.replyTo,
            trace: x.trace,
        });
    }

    /**
     * Publish one engine message for a live exchange and wait for its confirm. Messages of one
     * exchange are published one at a time, so nothing follows a message that failed: a
     * DrainTimeoutError or a nack aborts the exchange, and a wait for a confirm ends as soon as
     * the exchange is aborted for any other reason.
     */
    private async send(x: Exchange, m: EngineMessage): Promise<'sent' | 'stopped'> {
        if (x.reason !== undefined) return 'stopped';
        try {
            await unlessAborted(this.profile.publish(this.envelopeFor(x, m)), x.abort.signal);
        } catch (err) {
            if (x.reason === undefined) this.abortExchange(x, this.reasonFor(err));
            return 'stopped';
        }
        return x.returned || x.reason !== undefined ? 'stopped' : 'sent';
    }

    /** Publish a teardown message of an already-aborted listen stream (§6.3 item 4). */
    private async sendTeardown(x: Exchange, m: EngineMessage): Promise<'sent' | 'stopped'> {
        if (x.returned) return 'stopped';
        try {
            await this.profile.publish(this.envelopeFor(x, m));
        } catch (err) {
            this.report(err);
            return 'stopped';
        }
        return x.returned ? 'stopped' : 'sent';
    }

    private reasonFor(err: unknown): AbortReason {
        if (err instanceof DrainTimeoutError) return 'drain-timeout';
        if (err instanceof PublishNackedError) return 'nacked';
        return 'lost';
    }

    // ─── aborts ─────────────────────────────────────────────────────────────

    private abortExchange(x: Exchange, reason: AbortReason): void {
        if (x.reason !== undefined) return;
        x.reason = reason;
        x.abort.abort(new ExchangeAbortedError(reason));
    }

    /** §7.3 item 2: a 312 return names the request by `correlation_id` and the address by routing key. */
    private onReturned(msg: ReturnedMessage): void {
        if (msg.correlationId === undefined) return; // a dead letter or an event, not a reply
        for (const x of this.byMessageId.get(msg.correlationId) ?? []) {
            if (x.replyTo !== msg.routingKey) continue;
            x.returned = true;
            this.abortExchange(x, 'returned');
        }
    }

    /** The generation's deliveries are back with the broker: its exchanges can neither reply nor ack. */
    private onLost(generation: number): void {
        for (const x of this.live) {
            if (x.delivery.generation !== generation) continue;
            this.abortExchange(x, 'lost');
            // Free the key now: the broker's redelivery of this request must not look like a duplicate.
            if (this.registry.get(x.principal, x.messageId) === x) this.registry.release(x.principal, x.messageId);
        }
    }

    private track(x: Exchange): void {
        this.live.add(x);
        let set = this.byMessageId.get(x.messageId);
        if (set === undefined) {
            set = new Set();
            this.byMessageId.set(x.messageId, set);
        }
        set.add(x);
    }

    private untrack(x: Exchange): void {
        this.live.delete(x);
        const set = this.byMessageId.get(x.messageId);
        set?.delete(x);
        if (set?.size === 0) this.byMessageId.delete(x.messageId);
        if (this.registry.get(x.principal, x.messageId) === x) this.registry.release(x.principal, x.messageId);
    }

    private report(err: unknown): void {
        const error = err instanceof Error ? err : new Error(String(err));
        if (this.listenerCount('error') > 0) this.emit('error', error);
    }
}
