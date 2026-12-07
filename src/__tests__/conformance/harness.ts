/**
 * The conformance harness: how a pin is declared, what a pin needs from the chain, the server
 * fixture the broker-level pins drive, and a raw client that speaks the binding on the wire.
 *
 * PENDING PINS. A pin whose subject is not built yet is still written out in full, so its
 * assertions are type-checked now and define what "done" means for the link that builds it.
 * Until then it is registered as a Jest `todo` that names what it waits for, which shows up in
 * every test run's summary. It is never counted as a pass. The link that builds a capability
 * adds it to {@link BUILT} in the same pull request, and every pin waiting only on it starts
 * running, and has to pass, from then on.
 */

import { randomUUID } from 'node:crypto';
import amqp, { type ChannelModel, type ConfirmChannel, type ConsumeMessage } from 'amqplib';
import {
    buildClientNotification,
    buildClientRequest,
    type BindingNames,
    type JsonRpcNotification,
    type JsonRpcRequest,
    type OutboundEnvelope,
} from '../../binding/index.js';
import { asBuffer, toPublishOptions } from '../../profile/amqp091/envelope.js';
import { brokerUrl, brokerUser } from '../support/broker.js';
import { pinById, type PinId } from './pins.js';

// ─── what the chain has built ───────────────────────────────────────────────

/** A link of the v2 chain that some pins need (Ballast parent 01M5JK8MEPHFETE7014DM9X7ZX). */
export type Capability =
    /** serveAmqp on engine B (01M61HW44RQ1RVTTWJWQW5GN9A), with the fixture below implemented. */
    | 'serveAmqp'
    /** AmqpServerEventBus (01M61HW6GQ7TFCD2E4R5TGNTHW). */
    | 'eventBus'
    /** A shared requestState key across a pool (01M61HW7ZFS3NKPHRD8SXCZVP8). */
    | 'mrtrPool'
    /** The legacy era for 2025-11-25 clients (01M61HW9E67HSNFCXG36QFG0QK). */
    | 'legacyEra';

/** The capabilities built so far. Each link adds its own, in the pull request that builds it. */
export const BUILT: ReadonlySet<Capability> = new Set<Capability>([]);

/**
 * Declare one test of a pin. It runs when everything in `needs` is built; until then it is a
 * `todo` naming what is missing. The title carries the pin id and its BINDING §13.3 clauses.
 */
export function pin(
    id: PinId,
    title: string,
    needs: readonly Capability[],
    body: () => Promise<void> | void,
    timeoutMs?: number,
): void {
    const name = `${id} [${pinById(id).clauses.join(', ')}] ${title}`;
    const missing = needs.filter((n) => !BUILT.has(n));
    if (missing.length === 0) it(name, async () => { await body(); }, timeoutMs);
    else it.todo(`${name} (pending: needs ${missing.join(', ')})`);
}

// ─── the server fixture ─────────────────────────────────────────────────────

/**
 * The tools every fixture instance serves. The broker-level pins rely on these names and
 * behaviours; the serveAmqp link implements them in the fixture server.
 */
export const FIXTURE_TOOLS = {
    /** readOnlyHint. Answers with its `arguments`, serialised, as text. */
    echo: 'echo',
    /** No hints, so not idempotent. Records one side effect per execution in the dispatch log. */
    touch: 'touch',
    /** Not idempotent. Waits `arguments.ms`, then answers. */
    slow: 'slow',
    /** readOnlyHint. Waits `arguments.ms`, then answers. */
    slowReadOnly: 'slow_readonly',
    /**
     * readOnlyHint. Sends notifications/progress (when the request has a progressToken) and a
     * notifications/message log line (which the SDK suppresses without a logLevel), then answers.
     */
    progress: 'progress',
    /** readOnlyHint. MRTR: answers input_required with a minted requestState; the retry is answered with what it was asked. */
    ask: 'ask',
} as const;

export interface InstanceOptions {
    names: BindingNames;
    /**
     * The pool's requestState HMAC key, at least 32 bytes as hex. Each instance mints its own
     * random key when absent, which is the non-conformant setup P10 proves wrong.
     */
    requestStateKey?: string;
    legacy?: 'serve' | 'reject';
    maxListenMs?: number;
}

export interface Dispatch {
    messageId: string;
    method: string;
    tool: string | undefined;
}

/** One server instance, in its own process, so the pool pins can kill it. */
export interface InstanceHandle {
    /** `{instance}` of BINDING §2. */
    readonly instance: string;
    /** Every request this instance dispatched to its engine, and every side effect a tool recorded. */
    dispatched(): Promise<Dispatch[]>;
    /** Stop consuming requests; in-flight ones finish. */
    stopConsuming(): Promise<void>;
    /** Make this instance's application report a change through its event bus (BINDING §6.5). */
    changed(kind: 'tools_list_changed' | 'prompts_list_changed' | 'resources_list_changed'): Promise<void>;
    /** Graceful stop. */
    stop(): Promise<void>;
    /** SIGKILL: the broker sees the connection drop and requeues unacked requests. */
    kill(): Promise<void>;
}

export class NotYetBuilt extends Error {
    override readonly name = 'NotYetBuilt';
    constructor(capability: Capability) {
        super(`The ${capability} link is not built yet; pins that need it are pending`);
    }
}

/**
 * Start one fixture server instance. The serveAmqp link implements this: a child process that
 * runs `serveAmqp` with the {@link FIXTURE_TOOLS} and reports its dispatches back.
 */
export async function startInstance(_options: InstanceOptions): Promise<InstanceHandle> {
    throw new NotYetBuilt('serveAmqp');
}

// ─── a raw client on the wire ───────────────────────────────────────────────

export const MODERN = '2026-07-28';

/** `params` with the per-request `_meta` envelope a 2026-07-28 client sends. */
export function modernParams(params: Record<string, unknown> = {}, meta: Record<string, unknown> = {}): Record<string, unknown> {
    return {
        ...params,
        _meta: {
            'io.modelcontextprotocol/protocolVersion': MODERN,
            'io.modelcontextprotocol/clientInfo': { name: 'conformance', version: '0.0.0' },
            'io.modelcontextprotocol/clientCapabilities': {},
            ...meta,
        },
    };
}

export function toolCall(id: number | string, name: string, args: Record<string, unknown> = {}, meta: Record<string, unknown> = {}): JsonRpcRequest {
    return { jsonrpc: '2.0', id, method: 'tools/call', params: modernParams({ name, arguments: args }, meta) };
}

export interface Received {
    correlationId: string | undefined;
    messageId: string | undefined;
    userId: string | undefined;
    headers: Record<string, unknown>;
    raw: Buffer;
    /** The parsed body. */
    body: Record<string, unknown>;
}

/**
 * A client that speaks the binding with nothing but amqplib and binding-core's builders: what a
 * third-party implementation would put on the wire. The pins use it, rather than this package's
 * own client transport, so they test the server against the binding and not against our client.
 */
export class WireClient {
    private readonly inboxes = new Map<string, Received[]>();

    private constructor(
        readonly conn: ChannelModel,
        readonly ch: ConfirmChannel,
        readonly names: BindingNames,
        readonly principal: string,
    ) {}

    static async open(names: BindingNames): Promise<WireClient> {
        const conn = await amqp.connect(brokerUrl());
        const ch = await conn.createConfirmChannel();
        ch.on('error', () => undefined);
        return new WireClient(conn, ch, names, brokerUser());
    }

    /** A named, exclusive, auto-delete reply queue, consumed in no-ack mode; everything it receives is kept. */
    async replyQueue(name = `${this.names.ns}.reply.${randomUUID()}`): Promise<string> {
        await this.ch.assertQueue(name, { exclusive: true, autoDelete: true });
        const inbox = this.inboxes.get(name) ?? [];
        this.inboxes.set(name, inbox);
        await this.ch.consume(name, (msg: ConsumeMessage | null) => {
            if (msg) inbox.push(toReceived(msg));
        }, { noAck: true });
        return name;
    }

    received(queue: string): Received[] {
        return this.inboxes.get(queue) ?? [];
    }

    async waitFor(queue: string, predicate: (r: Received) => boolean, timeoutMs = 10_000): Promise<Received> {
        const end = Date.now() + timeoutMs;
        while (Date.now() < end) {
            const hit = this.received(queue).find(predicate);
            if (hit) return hit;
            await new Promise((r) => setTimeout(r, 20));
        }
        throw new Error(`nothing matching arrived on ${queue} within ${timeoutMs} ms`);
    }

    /** Publish a request the way §5.2 says; returns its `message_id`. */
    async request(replyTo: string, message: JsonRpcRequest, deadlineMs = 30_000): Promise<string> {
        const envelope = buildClientRequest(message, { names: this.names, principal: this.principal, replyTo, deadlineMs });
        await this.publish(envelope);
        return envelope.properties.messageId as string;
    }

    /** Publish a client notification; `targetMessageId` for notifications/cancelled. */
    async notify(message: JsonRpcNotification, targetMessageId?: string): Promise<void> {
        await this.publish(buildClientNotification(message, {
            names: this.names,
            principal: this.principal,
            ...(targetMessageId !== undefined && { targetMessageId }),
        }));
    }

    /** Publish any envelope, including invalid ones, as built by the test. */
    async publish(envelope: OutboundEnvelope): Promise<void> {
        this.ch.publish(envelope.exchange, envelope.routingKey, asBuffer(envelope.body), toPublishOptions(envelope));
        await this.ch.waitForConfirms();
    }

    async close(): Promise<void> {
        await this.conn.close().catch(() => undefined);
    }
}

function toReceived(msg: ConsumeMessage): Received {
    let body: Record<string, unknown> = {};
    try {
        body = JSON.parse(msg.content.toString('utf8')) as Record<string, unknown>;
    } catch {
        // left empty; `raw` still has the bytes
    }
    return {
        correlationId: typeof msg.properties.correlationId === 'string' ? msg.properties.correlationId : undefined,
        messageId: typeof msg.properties.messageId === 'string' ? msg.properties.messageId : undefined,
        userId: typeof msg.properties.userId === 'string' ? msg.properties.userId : undefined,
        headers: (msg.properties.headers ?? {}) as Record<string, unknown>,
        raw: msg.content,
        body,
    };
}

export const isResponse = (r: Received): boolean => 'result' in r.body || 'error' in r.body;
export const settle = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
