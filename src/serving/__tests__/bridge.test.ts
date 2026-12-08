/**
 * The AMQP bridge with a fake profile (no broker): what it publishes, in what order, when it
 * acks, and how each abort path reaches the exchange's AbortController. Engine B serves the
 * fixture tools in process, except where a scripted engine pins down one behaviour.
 *
 * The same behaviours run against a real RabbitMQ 4.x in serve-amqp.int.test.ts and in the
 * conformance pins.
 */

import { EventEmitter } from 'node:events';
import { InMemoryServerEventBus } from '@modelcontextprotocol/server';
import {
    buildClientNotification,
    buildClientRequest,
    ORIGINAL_USER_ID_HEADER,
    REJECT_REASON_HEADER,
    type BindingNames,
    type InboundEnvelope,
    type JsonRpcRequest,
    type OutboundEnvelope,
} from '../../binding/index.js';
import {
    ConfirmPublisher,
    DrainTimeoutError,
    type AmqpServerProfileEvents,
    type ConfirmChannelLike,
    type InboundDelivery,
    type QueueRole,
    type ServerProfileHandlers,
} from '../../profile/amqp091/index.js';
import { fixtureFactory } from '../../__tests__/conformance/fixture-tools.js';
import { modernParams, toolCall } from '../../__tests__/conformance/harness.js';
import { AmqpBridge, ExchangeAbortedError, type BridgeConfig, type DispatchEvent, type ExchangeEvent, type ServerProfilePort } from '../bridge.js';
import { EngineB } from '../engine-b.js';
import { syntheticMessage, type EngineMessage, type EngineRequest, type ServingEngine } from '../engine.js';

const NAMES: BindingNames = { ns: 'unit', svc: 'svc' };
const decoder = new TextDecoder();

// ─── fakes ──────────────────────────────────────────────────────────────────

interface FakeDelivery extends InboundDelivery {
    acks: number;
    requeues: number;
}

class FakeProfile extends EventEmitter<AmqpServerProfileEvents> implements ServerProfilePort {
    readonly principal = 'server-principal';
    readonly instance = 'instance-1';
    readonly published: OutboundEnvelope[] = [];
    /** Decides how each publish settles; default: confirmed on the next tick. */
    publishImpl: (envelope: OutboundEnvelope) => Promise<void> = () => new Promise((r) => setImmediate(r));
    stoppedConsuming = false;
    closed = false;
    private handlers: ServerProfileHandlers | undefined;

    async start(handlers: ServerProfileHandlers): Promise<void> {
        this.handlers = handlers;
    }

    publish(envelope: OutboundEnvelope): Promise<void> {
        this.published.push(envelope);
        return this.publishImpl(envelope);
    }

    async stopConsuming(): Promise<void> {
        this.stoppedConsuming = true;
    }

    async close(): Promise<void> {
        this.closed = true;
    }

    deliver(envelope: InboundEnvelope, role: QueueRole = 'requests', generation = 1): FakeDelivery {
        const d: FakeDelivery = {
            role,
            envelope,
            generation,
            acks: 0,
            requeues: 0,
            ack: () => {
                d.acks++;
                return true;
            },
            requeue: () => {
                d.requeues++;
                return true;
            },
        };
        if (role === 'requests') this.handlers?.request(d);
        else this.handlers?.control?.(d);
        return d;
    }

    /** The bodies published to one reply address, parsed. */
    repliesTo(replyTo: string): Array<Record<string, unknown>> {
        return this.published.filter((e) => e.exchange === '' && e.routingKey === replyTo).map((e) => JSON.parse(decoder.decode(e.body)) as Record<string, unknown>);
    }
}

/** An engine whose output a test scripts per request. */
class ScriptedEngine implements ServingEngine {
    readonly requests: EngineRequest[] = [];
    constructor(private readonly script: (request: EngineRequest) => AsyncIterable<EngineMessage>) {}
    serve(request: EngineRequest): AsyncIterable<EngineMessage> {
        this.requests.push(request);
        return this.script(request);
    }
    async toolAnnotations(): Promise<undefined> {
        return undefined;
    }
    async close(): Promise<void> {}
}

function untilAborted(signal: AbortSignal): Promise<void> {
    return new Promise((resolve) => {
        if (signal.aborted) resolve();
        else signal.addEventListener('abort', () => resolve(), { once: true });
    });
}

const progress = (id: JsonRpcRequest['id'], n: number) => syntheticMessage({ jsonrpc: '2.0', method: 'notifications/progress', params: { progressToken: 't', progress: n } }, id);
const log = (id: JsonRpcRequest['id']) => syntheticMessage({ jsonrpc: '2.0', method: 'notifications/message', params: { level: 'info', data: 'secret log line' } }, id);
const result = (id: JsonRpcRequest['id']) => syntheticMessage({ jsonrpc: '2.0', id, result: { content: [] } }, id);

// ─── envelopes ──────────────────────────────────────────────────────────────

function inbound(out: OutboundEnvelope, redelivered = false): InboundEnvelope {
    return { exchange: out.exchange, routingKey: out.routingKey, body: out.body, properties: out.properties, headers: out.headers, redelivered };
}

function request(message: JsonRpcRequest, options: { principal?: string; replyTo?: string; deadlineMs?: number; redelivered?: boolean } = {}): InboundEnvelope {
    return inbound(buildClientRequest(message, {
        names: NAMES,
        principal: options.principal ?? 'alice',
        replyTo: options.replyTo ?? 'reply-a',
        deadlineMs: options.deadlineMs ?? 30_000,
    }), options.redelivered);
}

function cancellation(requestId: JsonRpcRequest['id'], targetMessageId: string, principal = 'alice'): InboundEnvelope {
    return inbound(buildClientNotification(
        { jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId } },
        { names: NAMES, principal, targetMessageId },
    ));
}

const listenRequest = (id = 'L'): JsonRpcRequest => ({ jsonrpc: '2.0', id, method: 'subscriptions/listen', params: modernParams({ notifications: { toolsListChanged: true } }) });

// ─── setup ──────────────────────────────────────────────────────────────────

const CONFIG: BridgeConfig = {
    names: NAMES,
    authInfo: { brokerIdentity: 'unit-broker', vhost: '/' },
    maxMessageSize: 1024 * 1024,
    maxListenMs: 60_000,
    shutdownGraceMs: 2_000,
    cancellations: { ttlMs: 60_000, maxEntries: 100 },
};

async function until(check: () => boolean, timeoutMs = 5_000): Promise<void> {
    const end = Date.now() + timeoutMs;
    while (!check()) {
        if (Date.now() > end) throw new Error('condition not met in time');
        await new Promise((r) => setTimeout(r, 5));
    }
}

interface Rig {
    profile: FakeProfile;
    bridge: AmqpBridge;
    exchanges: ExchangeEvent[];
    dispatches: DispatchEvent[];
    aborted: string[];
    bus: InMemoryServerEventBus;
}

async function rig(options: { engine?: ServingEngine; config?: Partial<BridgeConfig>; profile?: FakeProfile } = {}): Promise<Rig> {
    const profile = options.profile ?? new FakeProfile();
    const aborted: string[] = [];
    const bus = new InMemoryServerEventBus();
    const engine = options.engine ?? new EngineB({
        factory: fixtureFactory({ onAborted: (tool) => aborted.push(tool) }),
        bus,
        maxMessageSize: CONFIG.maxMessageSize,
    });
    const bridge = new AmqpBridge(profile, engine, { ...CONFIG, ...options.config });
    const exchanges: ExchangeEvent[] = [];
    const dispatches: DispatchEvent[] = [];
    bridge.on('exchange', (e) => exchanges.push(e));
    bridge.on('dispatch', (e) => dispatches.push(e));
    await bridge.start();
    return { profile, bridge, exchanges, dispatches, aborted, bus };
}

// ─── tests ──────────────────────────────────────────────────────────────────

describe('the AMQP bridge (fake profile)', () => {
    it('publishes the response to reply_to through the default exchange, correlated by message_id, then acks once it is confirmed', async () => {
        const r = await rig();
        let confirm: () => void = () => undefined;
        r.profile.publishImpl = () => new Promise((resolve) => {
            confirm = resolve;
        });
        const env = request(toolCall(1, 'echo', { who: 'alice' }) as JsonRpcRequest);
        const d = r.profile.deliver(env);
        await until(() => r.profile.published.length === 1);
        const reply = r.profile.published[0]!;
        expect(reply).toMatchObject({ exchange: '', routingKey: 'reply-a', mandatory: true });
        expect(reply.properties).toMatchObject({ correlationId: env.properties.messageId, userId: 'server-principal' });
        expect(JSON.parse(decoder.decode(reply.body))).toMatchObject({ id: 1, result: { content: [{ text: '{"who":"alice"}' }] } });
        await new Promise((res) => setTimeout(res, 20));
        expect(d.acks).toBe(0); // not before the confirm (§7.2 item 2)
        confirm();
        await until(() => d.acks === 1);
        expect(r.exchanges).toEqual([expect.objectContaining({ messageId: env.properties.messageId, outcome: 'complete', method: 'tools/call', name: 'echo' })]);
        await r.bridge.close();
    });

    it('two clients, both id 1: each response goes only to its own reply address, correlated to its own request (P1)', async () => {
        const r = await rig();
        const a = request(toolCall(1, 'echo', { who: 'client-a' }) as JsonRpcRequest, { principal: 'alice', replyTo: 'reply-a' });
        const b = request(toolCall(1, 'echo', { who: 'client-b' }) as JsonRpcRequest, { principal: 'bob', replyTo: 'reply-b' });
        const [da, db] = [r.profile.deliver(a), r.profile.deliver(b)];
        await until(() => da.acks === 1 && db.acks === 1);
        const toA = r.profile.published.filter((e) => e.routingKey === 'reply-a');
        const toB = r.profile.published.filter((e) => e.routingKey === 'reply-b');
        expect(toA).toHaveLength(1);
        expect(toB).toHaveLength(1);
        expect(toA[0]!.properties.correlationId).toBe(a.properties.messageId);
        expect(toB[0]!.properties.correlationId).toBe(b.properties.messageId);
        expect(decoder.decode(toA[0]!.body)).toContain('client-a');
        expect(decoder.decode(toB[0]!.body)).toContain('client-b');
        await r.bridge.close();
    });

    it('relays progress and log messages in emission order, one publish at a time, all to the request\'s reply address (P4)', async () => {
        const engine = new ScriptedEngine(async function* ({ message }) {
            yield progress(message.id, 1);
            yield log(message.id);
            yield progress(message.id, 2);
            yield result(message.id);
        });
        const r = await rig({ engine });
        let inFlight = 0;
        let maxInFlight = 0;
        r.profile.publishImpl = async () => {
            maxInFlight = Math.max(maxInFlight, ++inFlight);
            await new Promise((res) => setTimeout(res, 5));
            inFlight--;
        };
        const d = r.profile.deliver(request(toolCall(1, 'x', {}, { 'io.modelcontextprotocol/logLevel': 'info' }) as JsonRpcRequest));
        await until(() => d.acks === 1);
        expect(r.profile.repliesTo('reply-a').map((m) => m['method'] ?? 'response'))
            .toEqual(['notifications/progress', 'notifications/message', 'notifications/progress', 'response']);
        expect(maxInFlight).toBe(1);
        await r.bridge.close();
    });

    it('never publishes notifications/message for a request without a logLevel, whatever the engine emits (BINDING §6.1, P4)', async () => {
        const engine = new ScriptedEngine(async function* ({ message }) {
            yield progress(message.id, 1);
            yield log(message.id);
            yield result(message.id);
        });
        const r = await rig({ engine });
        const d = r.profile.deliver(request(toolCall(1, 'x') as JsonRpcRequest));
        await until(() => d.acks === 1);
        expect(r.profile.repliesTo('reply-a').map((m) => m['method'] ?? 'response')).toEqual(['notifications/progress', 'response']);
        await r.bridge.close();
    });

    it('never relays a JSON-RPC request to a client, whatever the engine emits (BINDING §6.1, S2)', async () => {
        const engine = new ScriptedEngine(async function* ({ message }) {
            yield syntheticMessage({ jsonrpc: '2.0', id: 'srv-1', method: 'sampling/createMessage', params: {} }, message.id);
            yield result(message.id);
        });
        const r = await rig({ engine });
        r.bridge.on('error', () => undefined);
        const d = r.profile.deliver(request(toolCall(1, 'x') as JsonRpcRequest));
        await until(() => d.acks === 1);
        expect(r.profile.repliesTo('reply-a')).toEqual([{ jsonrpc: '2.0', id: 1, result: { content: [] } }]);
        await r.bridge.close();
    });

    describe('aborts reach the exchange\'s AbortController', () => {
        it('a matched cancellation (same principal, mcp-request-message-id) aborts it: no response, then ack', async () => {
            const r = await rig();
            const env = request(toolCall(9, 'slow', { ms: 10_000 }) as JsonRpcRequest);
            const d = r.profile.deliver(env);
            await until(() => r.dispatches.length === 1);
            r.profile.deliver(cancellation(9, env.properties.messageId!, 'mallory'), 'control'); // another principal: ignored
            await new Promise((res) => setTimeout(res, 50));
            expect(r.aborted).toEqual([]);
            r.profile.deliver(cancellation(9, env.properties.messageId!), 'control');
            await until(() => d.acks === 1);
            expect(r.aborted).toEqual(['slow']);
            expect(r.profile.repliesTo('reply-a')).toEqual([]);
            expect(r.exchanges.at(-1)).toMatchObject({ outcome: 'cancelled', abortReason: 'cancelled' });
            await r.bridge.close();
        });

        it('a cancellation that arrives first drops the request when it comes: acked, never dispatched (§6.4 item 5)', async () => {
            const r = await rig();
            const env = request(toolCall(9, 'touch') as JsonRpcRequest);
            r.profile.deliver(cancellation(9, env.properties.messageId!), 'control');
            const d = r.profile.deliver(env);
            await until(() => d.acks === 1);
            expect(r.dispatches).toEqual([]);
            expect(r.profile.published).toEqual([]);
            await r.bridge.close();
        });

        it('the deadline aborts it: no response, then ack', async () => {
            const r = await rig();
            const d = r.profile.deliver(request(toolCall(2, 'slow', { ms: 10_000 }) as JsonRpcRequest, { deadlineMs: 400 }));
            const started = Date.now();
            await until(() => d.acks === 1);
            expect(Date.now() - started).toBeGreaterThanOrEqual(350);
            expect(r.aborted).toEqual(['slow']);
            expect(r.profile.repliesTo('reply-a')).toEqual([]);
            expect(r.exchanges.at(-1)).toMatchObject({ outcome: 'expired', abortReason: 'expired' });
            await r.bridge.close();
        });

        it('a 312 return of one of its replies aborts it: nothing more is published, then ack (§7.3 item 2)', async () => {
            let signal: AbortSignal | undefined;
            const engine = new ScriptedEngine(async function* (req) {
                signal = req.signal;
                yield progress(req.message.id, 1);
                yield progress(req.message.id, 2);
                await untilAborted(req.signal);
            });
            const r = await rig({ engine });
            r.profile.publishImpl = async (e) => {
                // The address is gone: RabbitMQ sends basic.return before it confirms.
                r.profile.emit('returned', { replyCode: 312, replyText: 'NO_ROUTE', exchange: '', routingKey: e.routingKey, correlationId: e.properties.correlationId, messageId: e.properties.messageId });
            };
            const d = r.profile.deliver(request(toolCall(3, 'x') as JsonRpcRequest));
            await until(() => d.acks === 1);
            expect(signal?.aborted).toBe(true);
            expect(signal?.reason).toBeInstanceOf(ExchangeAbortedError);
            expect((signal?.reason as ExchangeAbortedError).reason).toBe('returned');
            expect(r.profile.published).toHaveLength(1);
            await r.bridge.close();
        });

        it('a return for another address with the same correlation_id aborts nothing', async () => {
            const r = await rig();
            const env = request(toolCall(3, 'slow', { ms: 300 }) as JsonRpcRequest);
            const d = r.profile.deliver(env);
            await until(() => r.dispatches.length === 1);
            r.profile.emit('returned', { replyCode: 312, replyText: 'NO_ROUTE', exchange: '', routingKey: 'someone-else', correlationId: env.properties.messageId, messageId: 'x' });
            await until(() => d.acks === 1);
            expect(r.aborted).toEqual([]);
            expect(r.profile.repliesTo('reply-a')).toHaveLength(1);
            await r.bridge.close();
        });

        // Criterion 7 at the unit level: the profile's own ConfirmPublisher, over a channel that
        // reports a full buffer and never drains.
        it('a DrainTimeoutError from the ConfirmPublisher aborts it: nothing more is published, then ack (§7.3 item 4)', async () => {
            const written: string[] = [];
            const channel: ConfirmChannelLike = {
                publish: (_x, _k, content, _o, callback) => {
                    written.push(content.toString());
                    setImmediate(() => callback(null)); // confirmed
                    return false; // ...but the socket buffer is full, and it never drains
                },
                once: () => undefined,
                removeListener: () => undefined,
            };
            const publisher = new ConfirmPublisher(channel, 200);
            let signal: AbortSignal | undefined;
            const engine = new ScriptedEngine(async function* (req) {
                signal = req.signal;
                yield progress(req.message.id, 1);
                yield progress(req.message.id, 2);
                yield result(req.message.id);
            });
            const profile = new FakeProfile();
            profile.publishImpl = (e) => publisher.publish(e);
            const r = await rig({ engine, profile });
            const d = r.profile.deliver(request(toolCall(4, 'x') as JsonRpcRequest));
            await until(() => d.acks === 1);
            expect(signal?.aborted).toBe(true);
            expect((signal?.reason as ExchangeAbortedError).reason).toBe('drain-timeout');
            expect(written).toHaveLength(1); // progress 1 was written; progress 2 waited, timed out, and was not
            expect(r.exchanges.at(-1)).toMatchObject({ outcome: 'error', abortReason: 'drain-timeout' });
            await r.bridge.close();
        });

        it('connection loss aborts the generation\'s exchanges, which are neither answered nor acked', async () => {
            const r = await rig();
            const d = r.profile.deliver(request(toolCall(5, 'slow', { ms: 10_000 }) as JsonRpcRequest), 'requests', 1);
            await until(() => r.dispatches.length === 1);
            await new Promise((res) => setTimeout(res, 100)); // the tool is running
            r.profile.emit('lost', new Error('gone'), 1);
            await until(() => r.exchanges.length === 1 && r.aborted.length === 1);
            expect(r.aborted).toEqual(['slow']);
            expect(r.exchanges[0]).toMatchObject({ outcome: 'error', abortReason: 'lost' });
            expect(d.acks).toBe(0);
            expect(d.requeues).toBe(0);
            expect(r.profile.published).toEqual([]);
            await r.bridge.close();
        });
    });

    describe('dead-lettering (§7.4)', () => {
        it('an unaddressable request is copied to the DLX with x-mcp-reject-reason, then acked once that is confirmed; no response', async () => {
            const r = await rig();
            const env = request(toolCall(1, 'touch') as JsonRpcRequest);
            delete env.properties.replyTo;
            const d = r.profile.deliver(env);
            await until(() => d.acks === 1);
            expect(r.profile.published).toHaveLength(1);
            const dead = r.profile.published[0]!;
            expect(dead).toMatchObject({ exchange: 'unit.mcp.dlx', routingKey: 'dead.svc.unaddressable' });
            expect(dead.headers).toMatchObject({ [REJECT_REASON_HEADER]: 'unaddressable', [ORIGINAL_USER_ID_HEADER]: 'alice' });
            expect(dead.properties).toMatchObject({ messageId: env.properties.messageId, userId: 'server-principal' });
            expect(dead.properties.expiration).toBeUndefined();
            expect(dead.body).toBe(env.body);
            expect(r.dispatches).toEqual([]);
            expect(r.exchanges).toEqual([expect.objectContaining({ outcome: 'dead-lettered', rejectReason: 'unaddressable' })]);
            await r.bridge.close();
        });

        it('a mirror mismatch is answered -32020 at reply_to and dead-lettered; never dispatched', async () => {
            const r = await rig();
            const env = request(toolCall(1, 'touch') as JsonRpcRequest);
            const forged: InboundEnvelope = { ...env, headers: { ...env.headers, 'mcp-name': 'echo' } };
            const d = r.profile.deliver(forged);
            await until(() => d.acks === 1);
            expect(r.profile.repliesTo('reply-a')).toEqual([expect.objectContaining({ id: 1, error: expect.objectContaining({ code: -32020 }) })]);
            expect(r.profile.published[1]!.headers[REJECT_REASON_HEADER]).toBe('mirror-mismatch');
            expect(r.dispatches).toEqual([]);
            await r.bridge.close();
        });

        it('a request with less than minUsefulMs left is dead-lettered as deadline-exceeded, unanswered', async () => {
            const r = await rig();
            const d = r.profile.deliver(request(toolCall(1, 'touch') as JsonRpcRequest, { deadlineMs: 100 }));
            await until(() => d.acks === 1);
            expect(r.profile.published.map((e) => e.headers[REJECT_REASON_HEADER])).toEqual(['deadline-exceeded']);
            await r.bridge.close();
        });

        it('a dead letter that is not confirmed is not acked: the delivery goes back to the queue', async () => {
            const r = await rig();
            r.profile.publishImpl = async () => {
                throw new Error('nacked');
            };
            const env = request(toolCall(1, 'touch') as JsonRpcRequest);
            delete env.properties.replyTo;
            const d = r.profile.deliver(env);
            await until(() => d.requeues === 1);
            expect(d.acks).toBe(0);
            await r.bridge.close();
        });
    });

    describe('redelivery (§7.2 item 3)', () => {
        it('a redelivered tools/call of a tool with no idempotency hint is refused -32603 and acked, never run', async () => {
            const r = await rig();
            const d = r.profile.deliver(request(toolCall(6, 'touch') as JsonRpcRequest, { redelivered: true }));
            await until(() => d.acks === 1);
            expect(r.dispatches).toEqual([]);
            expect(r.profile.repliesTo('reply-a')).toEqual([{
                jsonrpc: '2.0',
                id: 6,
                error: { code: -32603, message: 'Request was redelivered; the tool is not idempotent', data: { reason: 'redelivered-non-idempotent' } },
            }]);
            await r.bridge.close();
        });

        it('a redelivered readOnlyHint call is run again', async () => {
            const r = await rig();
            const d = r.profile.deliver(request(toolCall(6, 'echo', { again: true }) as JsonRpcRequest, { redelivered: true }));
            await until(() => d.acks === 1);
            expect(r.dispatches).toEqual([expect.objectContaining({ name: 'echo', redelivered: true })]);
            expect(r.profile.repliesTo('reply-a')[0]).toMatchObject({ id: 6, result: {} });
            await r.bridge.close();
        });

        it('a redelivered call of an unknown tool is refused', async () => {
            const r = await rig();
            const d = r.profile.deliver(request(toolCall(6, 'no-such-tool') as JsonRpcRequest, { redelivered: true }));
            await until(() => d.acks === 1);
            expect(r.profile.repliesTo('reply-a')[0]).toMatchObject({ error: { code: -32603, data: { reason: 'redelivered-non-idempotent' } } });
            await r.bridge.close();
        });

        it('a redelivered request other than tools/call is run again', async () => {
            const r = await rig();
            const d = r.profile.deliver(request({ jsonrpc: '2.0', id: 8, method: 'tools/list', params: modernParams() }, { redelivered: true }));
            await until(() => d.acks === 1);
            expect(r.profile.repliesTo('reply-a')[0]).toHaveProperty('result.tools');
            await r.bridge.close();
        });
    });

    describe('listen (§6.3)', () => {
        it('acks the delivery once the acknowledgement is confirmed, not at stream end', async () => {
            const r = await rig();
            let confirm: () => void = () => undefined;
            r.profile.publishImpl = () => new Promise((resolve) => {
                confirm = resolve;
            });
            const d = r.profile.deliver(request(listenRequest()));
            await until(() => r.profile.published.length === 1);
            expect(r.profile.repliesTo('reply-a')[0]).toMatchObject({ method: 'notifications/subscriptions/acknowledged' });
            await new Promise((res) => setTimeout(res, 20));
            expect(d.acks).toBe(0);
            confirm();
            await until(() => d.acks === 1);
            r.profile.publishImpl = async () => undefined;
            await r.bridge.close();
        });

        it('relays change events from the bus, stamped, to the listen request\'s reply address', async () => {
            const r = await rig();
            const env = request(listenRequest());
            const d = r.profile.deliver(env);
            await until(() => d.acks === 1);
            r.bus.publish({ kind: 'tools_list_changed' });
            await until(() => r.profile.published.length === 2);
            expect(r.profile.repliesTo('reply-a')[1]).toMatchObject({ method: 'notifications/tools/list_changed', params: { _meta: { 'io.modelcontextprotocol/subscriptionId': 'L' } } });
            expect(r.profile.published.every((e) => e.properties.correlationId === env.properties.messageId)).toBe(true);
            await r.bridge.close();
        });

        it('the lifetime bound ends the stream: notifications/cancelled, then the complete result, then nothing', async () => {
            const r = await rig({ config: { maxListenMs: 300 } });
            const d = r.profile.deliver(request(listenRequest()));
            await until(() => r.exchanges.length === 1, 3_000);
            expect(d.acks).toBe(1);
            r.bus.publish({ kind: 'tools_list_changed' }); // after the end: must not be relayed
            await new Promise((res) => setTimeout(res, 50));
            expect(r.profile.repliesTo('reply-a')).toEqual([
                expect.objectContaining({ method: 'notifications/subscriptions/acknowledged' }),
                { jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 'L', reason: 'The listen stream reached its lifetime bound' } },
                { jsonrpc: '2.0', id: 'L', result: { resultType: 'complete', _meta: { 'io.modelcontextprotocol/subscriptionId': 'L' } } },
            ]);
            expect(r.exchanges[0]).toMatchObject({ outcome: 'complete', abortReason: 'lifetime' });
            await r.bridge.close();
        });

        it('a client\'s expiration shortens the lifetime', async () => {
            const r = await rig({ config: { maxListenMs: 60_000 } });
            r.profile.deliver(request(listenRequest(), { deadlineMs: 300 }));
            await until(() => r.exchanges.length === 1, 3_000);
            expect(r.profile.repliesTo('reply-a').at(-1)).toMatchObject({ result: { resultType: 'complete' } });
            await r.bridge.close();
        });

        it('a client cancellation stops the stream with no result', async () => {
            const r = await rig();
            const env = request(listenRequest());
            const d = r.profile.deliver(env);
            await until(() => d.acks === 1);
            r.profile.deliver(cancellation('L', env.properties.messageId!), 'control');
            await until(() => r.exchanges.length === 1);
            r.bus.publish({ kind: 'tools_list_changed' });
            await new Promise((res) => setTimeout(res, 50));
            expect(r.profile.repliesTo('reply-a').map((m) => m['method'] ?? 'response')).toEqual(['notifications/subscriptions/acknowledged']);
            expect(r.exchanges[0]).toMatchObject({ outcome: 'cancelled' });
            await r.bridge.close();
        });

        it('a 312 return ends the stream with no further sends: no teardown to a vanished address', async () => {
            const r = await rig();
            const env = request(listenRequest());
            const d = r.profile.deliver(env);
            await until(() => d.acks === 1);
            r.profile.publishImpl = async (e) => {
                r.profile.emit('returned', { replyCode: 312, replyText: 'NO_ROUTE', exchange: '', routingKey: e.routingKey, correlationId: e.properties.correlationId, messageId: e.properties.messageId });
            };
            r.bus.publish({ kind: 'tools_list_changed' });
            await until(() => r.exchanges.length === 1);
            r.bus.publish({ kind: 'tools_list_changed' });
            await new Promise((res) => setTimeout(res, 50));
            expect(r.profile.repliesTo('reply-a').map((m) => m['method'])).toEqual(['notifications/subscriptions/acknowledged', 'notifications/tools/list_changed']);
            expect(r.exchanges[0]).toMatchObject({ outcome: 'returned' });
            await r.bridge.close();
        });
    });

    describe('shutdown', () => {
        it('ends listen streams with cancelled and complete, and returns unfinished requests to the queue', async () => {
            const r = await rig({ config: { shutdownGraceMs: 200 } });
            const listen = r.profile.deliver(request(listenRequest(), { replyTo: 'reply-l' }));
            await until(() => listen.acks === 1);
            const slow = r.profile.deliver(request(toolCall(1, 'slow', { ms: 10_000 }) as JsonRpcRequest));
            await until(() => r.dispatches.length === 2);
            await r.bridge.close();
            expect(r.profile.stoppedConsuming).toBe(true);
            expect(r.profile.closed).toBe(true);
            expect(r.profile.repliesTo('reply-l').map((m) => m['method'] ?? 'response')).toEqual(['notifications/subscriptions/acknowledged', 'notifications/cancelled', 'response']);
            expect(slow.requeues).toBe(1);
            expect(slow.acks).toBe(0);
            expect(r.profile.repliesTo('reply-a')).toEqual([]);
        });
    });

    it('answers -32603 when the engine ends without a response it was not asked to stop', async () => {
        const engine = new ScriptedEngine(async function* () {
            // nothing
        });
        const r = await rig({ engine });
        const d = r.profile.deliver(request(toolCall(1, 'x') as JsonRpcRequest));
        await until(() => d.acks === 1);
        expect(r.profile.repliesTo('reply-a')).toEqual([expect.objectContaining({ id: 1, error: expect.objectContaining({ code: -32603 }) })]);
        await r.bridge.close();
    });

    it('hands the engine the delivered body octets and an authInfo derived from user_id alone (I1, §9.2)', async () => {
        const engine = new ScriptedEngine(async function* ({ message }) {
            yield result(message.id);
        });
        const r = await rig({ engine });
        const env = request(toolCall(1, 'x') as JsonRpcRequest, { principal: 'carol' });
        const d = r.profile.deliver(env);
        await until(() => d.acks === 1);
        expect(engine.requests[0]!.body).toBe(env.body);
        expect(engine.requests[0]!.authInfo).toEqual({
            token: '[redacted]',
            clientId: 'carol',
            scopes: [],
            extra: { sub: 'carol', iss: 'amqp://unit-broker/%2F', transport: 'amqp' },
        });
        await r.bridge.close();
    });

    it('rejects a DrainTimeoutError as an instance of the profile\'s class', () => {
        expect(new DrainTimeoutError(1)).toBeInstanceOf(DrainTimeoutError); // the import the bridge relies on
    });
});
