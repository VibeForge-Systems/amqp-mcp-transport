/**
 * The server side of the AMQP 0-9.1 profile: what one server instance needs from the broker.
 *
 * - **Topology (BINDING §4.1).** Every object binding-core's `serverTopology` lists, declared with
 *   exactly those arguments, on every (re)connect. A declaration refused with PRECONDITION_FAILED
 *   fails `start()` with {@link TopologyMismatchError}, or ends recovery with `fatal` (S1).
 * - **Consumers.** The request queue with manual acks and a prefetch equal to the instance's
 *   concurrency (§7.2 item 1). The control and event queues are consumed in no-ack mode: client
 *   notifications are acked on receipt (§7.2 item 5), and change events need no ack.
 * - **Publishing (§7.3).** One confirm channel per instance, so all messages for one request leave
 *   on one channel in order (I8). Every publish is mandatory, and a `basic.return` surfaces as a
 *   typed `returned` event carrying the request's `message_id` as `correlationId`. Backpressure
 *   follows §7.3 item 4 ({@link ConfirmPublisher}).
 * - **Recovery (§5.7 of the plan).** When the connection or a channel is lost, unacked deliveries
 *   go back to the broker, which redelivers them under the §7.2 policy. The profile reconnects,
 *   re-declares the topology (the exclusive queues died with the old connection) and re-creates
 *   its consumers. The serving layer hears `lost` and aborts that generation's exchanges.
 *
 * The profile moves envelopes. It never decides what a message means: that is binding-core's job,
 * and the serving layer's.
 */

import { EventEmitter } from 'node:events';
import { randomUUID } from 'node:crypto';
import type { Channel, ConfirmChannel, ConsumeMessage } from 'amqplib';
import {
    serverTopology,
    topologyNames,
    type BindingNames,
    type InboundEnvelope,
    type OutboundEnvelope,
    type Topology,
} from '../../binding/index.js';
import {
    ManagedConnection,
    type ConnectFn,
    type ConnectionState,
    type RecoveryPolicy,
    type RetryInfo,
    type Session,
    type SetupContext,
} from './connection.js';
import { toInboundEnvelope, toReturnedMessage, type ReturnedMessage } from './envelope.js';
import { amqpReplyCode, ConnectionLostError, PRECONDITION_FAILED, TopologyMismatchError } from './errors.js';
import { ConfirmPublisher } from './publisher.js';

export const DEFAULT_PREFETCH = 8;
export const DEFAULT_MAX_QUEUED_REQUESTS = 10_000;
export const DEFAULT_DEAD_LETTER_MAX_LENGTH = 10_000;
/** Seven days: long enough for an operator to look, short enough to stay bounded (I5). */
export const DEFAULT_DEAD_LETTER_TTL_MS = 7 * 24 * 60 * 60 * 1000;
export const DEFAULT_DRAIN_TIMEOUT_MS = 10_000;

export interface AmqpServerProfileOptions {
    /** `amqp://` or `amqps://` URL of the broker. */
    url: string;
    /** `{ns}` and `{svc}` (BINDING §2). */
    names: BindingNames;
    /** `{instance}`: unique per process start. Default: a random UUID. */
    instance?: string;
    /** The connection's user, which every publish carries as `user_id` (§9.1). Default: the URL's user. */
    principal?: string;
    /** Requests in flight at once: the request consumer's `basic.qos` prefetch. */
    prefetch?: number;
    maxQueuedRequests?: number;
    deadLetterMaxLength?: number;
    deadLetterTtlMs?: number;
    /** Bind the legacy-era keys (BINDING §11). Default `'reject'`: the legacy era is opt-in here. */
    legacy?: 'serve' | 'reject';
    /** How long a publish may wait for `drain` (§7.3 item 4). */
    drainTimeoutMs?: number;
    recovery?: Partial<RecoveryPolicy>;
    /** amqplib socket options, for example `{ heartbeat: 30 }` or TLS settings. */
    socketOptions?: Record<string, unknown>;
    /** Replaces `amqplib.connect`; tests use it to route the connection through a proxy. */
    connect?: ConnectFn;
}

/** Which §4.1 queue a delivery came from. */
export type QueueRole = 'requests' | 'control' | 'events';

export interface InboundDelivery {
    role: QueueRole;
    envelope: InboundEnvelope;
    /** The connection generation that received it. */
    generation: number;
    /**
     * Ack the delivery (§7.2 item 2). Returns false when the delivery's generation is gone: the
     * broker has requeued it already, and it will be redelivered with `redelivered = true`.
     */
    ack(): boolean;
    /** Return the delivery to the queue for another consumer. False when its generation is gone. */
    requeue(): boolean;
}

export interface ServerProfileHandlers {
    request(delivery: InboundDelivery): void;
    control?(delivery: InboundDelivery): void;
    event?(delivery: InboundDelivery): void;
}

export interface AmqpServerProfileEvents {
    /** A mandatory publish came back (§7.3 item 2). The publish itself is still confirmed. */
    returned: [message: ReturnedMessage];
    /** The connection or a channel was lost; the generation's exchanges are void. */
    lost: [err: Error, generation: number];
    /** Reconnected, topology re-declared, consumers re-created. */
    recovered: [generation: number];
    retry: [info: RetryInfo];
    /** Recovery stopped for good, for example on a topology mismatch. */
    fatal: [err: Error];
    blocked: [reason: string];
    unblocked: [];
    /** A handler threw. The delivery stays unsettled; the handler's owner decides its fate. */
    'handler-error': [err: unknown, delivery: InboundDelivery];
}

class ServerSession implements Session {
    disposed = false;
    readonly consumerTags = new Map<QueueRole, string>();

    constructor(
        readonly generation: number,
        readonly consumeChannel: Channel,
        readonly publishChannel: ConfirmChannel,
        readonly publisher: ConfirmPublisher,
    ) {}

    dispose(reason: Error): void {
        if (this.disposed) return;
        this.disposed = true;
        this.publisher.fail(reason);
    }
}

function principalOf(url: string): string {
    try {
        const user = new URL(url).username;
        return user ? decodeURIComponent(user) : 'guest';
    } catch {
        return 'guest';
    }
}

export class AmqpServerProfile extends EventEmitter<AmqpServerProfileEvents> {
    readonly instance: string;
    readonly principal: string;
    readonly names: ReturnType<typeof topologyNames>;
    readonly topology: Topology;
    private readonly prefetch: number;
    private readonly drainTimeoutMs: number;
    private readonly connection: ManagedConnection<ServerSession>;
    private handlers: ServerProfileHandlers | undefined;
    private consumingRequests = true;

    constructor(options: AmqpServerProfileOptions) {
        super();
        this.instance = options.instance ?? randomUUID();
        this.principal = options.principal ?? principalOf(options.url);
        this.prefetch = options.prefetch ?? DEFAULT_PREFETCH;
        if (!Number.isSafeInteger(this.prefetch) || this.prefetch < 1) {
            throw new Error(`Invalid prefetch ${String(options.prefetch)}: must be a positive integer`);
        }
        this.drainTimeoutMs = options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;
        this.topology = serverTopology({
            ...options.names,
            instance: this.instance,
            maxQueuedRequests: options.maxQueuedRequests ?? DEFAULT_MAX_QUEUED_REQUESTS,
            deadLetterMaxLength: options.deadLetterMaxLength ?? DEFAULT_DEAD_LETTER_MAX_LENGTH,
            deadLetterTtlMs: options.deadLetterTtlMs ?? DEFAULT_DEAD_LETTER_TTL_MS,
            legacy: options.legacy ?? 'reject',
        });
        this.names = topologyNames(options.names, this.instance);
        this.connection = new ManagedConnection<ServerSession>({
            url: options.url,
            ...(options.socketOptions !== undefined && { socketOptions: options.socketOptions }),
            ...(options.connect !== undefined && { connect: options.connect }),
            ...(options.recovery !== undefined && { recovery: options.recovery }),
            setup: (ctx) => this.setup(ctx),
            isFatal: (err) => err instanceof TopologyMismatchError,
        });
        this.connection.on('lost', (err, generation) => this.emit('lost', err, generation));
        this.connection.on('recovered', (_session, generation) => this.emit('recovered', generation));
        this.connection.on('retry', (info) => this.emit('retry', info));
        this.connection.on('fatal', (err) => this.emit('fatal', err));
        this.connection.on('blocked', (reason) => this.emit('blocked', reason));
        this.connection.on('unblocked', () => this.emit('unblocked'));
    }

    get state(): ConnectionState {
        return this.connection.state;
    }

    get generation(): number {
        return this.connection.generation;
    }

    /** True while publishes are held back waiting for the reply channel to drain (§7.3 item 4). */
    get waitingForDrain(): boolean {
        return this.connection.session?.publisher.waitingForDrain ?? false;
    }

    /**
     * Connect, declare the topology and start consuming. Rejects, without retrying, if any of that
     * fails; a {@link TopologyMismatchError} means another pool member disagrees on topology.
     */
    async start(handlers: ServerProfileHandlers): Promise<void> {
        this.handlers = handlers;
        await this.connection.start();
    }

    /**
     * Publish on the instance's confirm channel. Resolves when the broker confirms. Rejects with
     * `ConnectionLostError` when there is no connection, and with the publisher's errors otherwise.
     */
    publish(envelope: OutboundEnvelope): Promise<void> {
        const session = this.connection.session;
        if (!session) return Promise.reject(new ConnectionLostError(`Not connected (state ${this.connection.state})`));
        return session.publisher.publish(envelope);
    }

    /**
     * Stop taking new requests: cancel the request consumer, now and after any recovery. Control
     * and event consumers keep running, so in-flight requests still hear cancellations.
     */
    async stopConsuming(): Promise<void> {
        this.consumingRequests = false;
        const session = this.connection.session;
        const tag = session?.consumerTags.get('requests');
        if (!session || tag === undefined) return;
        session.consumerTags.delete('requests');
        await session.consumeChannel.cancel(tag).catch(() => undefined);
    }

    async close(): Promise<void> {
        await this.connection.close();
    }

    private async declare(channel: Channel): Promise<void> {
        const { exchanges, queues, bindings } = this.topology;
        let object = '';
        try {
            for (const exchange of exchanges) {
                object = exchange.name;
                await channel.assertExchange(exchange.name, exchange.type, { durable: exchange.durable });
            }
            for (const queue of queues) {
                object = queue.name;
                await channel.assertQueue(queue.name, {
                    durable: queue.durable,
                    exclusive: queue.exclusive,
                    autoDelete: queue.autoDelete,
                    arguments: queue.arguments,
                });
            }
            for (const binding of bindings) {
                object = `${binding.exchange} -> ${binding.queue} (${binding.pattern})`;
                await channel.bindQueue(binding.queue, binding.exchange, binding.pattern);
            }
        } catch (err) {
            if (amqpReplyCode(err) === PRECONDITION_FAILED) {
                throw new TopologyMismatchError(object, err instanceof Error ? err.message : String(err), { cause: err });
            }
            throw err;
        }
    }

    private async setup(ctx: SetupContext): Promise<ServerSession> {
        const { model, generation, lost } = ctx;
        const consumeChannel = await model.createChannel();
        watchChannel(consumeChannel, 'consume', lost);
        await this.declare(consumeChannel);
        await consumeChannel.prefetch(this.prefetch);

        const publishChannel = await model.createConfirmChannel();
        watchChannel(publishChannel, 'publish', lost);
        publishChannel.on('return', (msg) => this.emit('returned', toReturnedMessage(msg)));
        const session = new ServerSession(generation, consumeChannel, publishChannel,
            new ConfirmPublisher(publishChannel, this.drainTimeoutMs));
        const ownClose = () => {
            session.disposed = true;
        };
        consumeChannel.once('close', ownClose);

        const consume = async (role: QueueRole, queue: string, noAck: boolean) => {
            const reply = await consumeChannel.consume(queue, (msg) => {
                if (msg === null) {
                    // The broker cancelled the consumer (the queue was deleted, for example).
                    lost(new ConnectionLostError(`The broker cancelled the ${role} consumer on '${queue}'`));
                    return;
                }
                this.dispatch(role, session, msg, noAck);
            }, { noAck });
            session.consumerTags.set(role, reply.consumerTag);
        };
        await consume('control', this.names.controlQueue, true);
        await consume('events', this.names.eventQueue, true);
        if (this.consumingRequests) await consume('requests', this.names.requestQueue, false);
        return session;
    }

    private dispatch(role: QueueRole, session: ServerSession, msg: ConsumeMessage, noAck: boolean): void {
        const live = () => !session.disposed && this.connection.generation === session.generation;
        const settle = (requeue: boolean | undefined): boolean => {
            if (noAck || !live()) return false;
            try {
                if (requeue === undefined) session.consumeChannel.ack(msg);
                else session.consumeChannel.nack(msg, false, requeue);
                return true;
            } catch {
                return false; // the channel closed under us; the broker requeues
            }
        };
        const delivery: InboundDelivery = {
            role,
            envelope: toInboundEnvelope(msg),
            generation: session.generation,
            ack: () => settle(undefined),
            requeue: () => settle(true),
        };
        const handler = role === 'requests' ? this.handlers?.request
            : role === 'control' ? this.handlers?.control
                : this.handlers?.event;
        try {
            handler?.call(this.handlers, delivery);
        } catch (err) {
            // Never let a handler's exception reach amqplib, which would close the consume channel.
            this.emit('handler-error', err, delivery);
        }
    }
}

/** A channel that closes when nobody asked it to breaks the generation: report it for recovery. */
function watchChannel(channel: Channel, label: string, lost: (err: Error) => void): void {
    let lastError: Error | undefined;
    channel.on('error', (err: Error) => {
        lastError = err;
    });
    channel.on('close', () => {
        lost(new ConnectionLostError(`The ${label} channel closed${lastError ? `: ${lastError.message}` : ''}`,
            lastError ? { cause: lastError } : undefined));
    });
}
