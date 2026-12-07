/**
 * One amqplib connection, kept up: the connection half of the AMQP 0-9.1 profile.
 *
 * `start()` makes exactly one attempt: connect, then run `setup`. A failure rejects, and nothing
 * retries. A deployment error such as a topology mismatch must stop an instance from starting
 * (BINDING §4.1 rule 1), and a caller that wants start-up retries owns that policy.
 *
 * After a successful start, losing the connection (or a channel, which `setup`'s session reports
 * through `lost`) starts recovery: reconnect with exponential backoff and jitter, and run `setup`
 * again, which re-declares the topology, including the exclusive queues that died with the
 * connection, and re-creates channels and consumers. An error that `isFatal` accepts ends
 * recovery with `fatal`, and the connection stays down.
 *
 * Each successful setup is a new generation. Work tied to a generation (an unacked delivery, a
 * pending confirm) is void once a later generation exists: the broker has already requeued those
 * deliveries and failed those confirms.
 *
 * amqplib 2.x has its own recovery (`connect(url, { recovery })`), but it treats every failed
 * setup as retryable. That would turn PRECONDITION_FAILED into an endless reconnect loop, which
 * is why the loop lives here.
 */

import { EventEmitter } from 'node:events';
import amqp, { type ChannelModel } from 'amqplib';
import { ConnectionLostError } from './errors.js';

export type ConnectFn = (url: string, socketOptions?: Record<string, unknown>) => Promise<ChannelModel>;

export interface RecoveryPolicy {
    /** Delay before the first reconnect attempt, ms. */
    initialDelayMs: number;
    /** Upper bound on the delay between attempts, ms. */
    maxDelayMs: number;
    /** Multiplier applied to the delay after each failed attempt. */
    factor: number;
    /** Random spread applied to each delay, 0..1 (0.2 = ±20%). */
    jitter: number;
    /** Reconnect attempts before giving up with `fatal`. */
    maxAttempts: number;
}

export const DEFAULT_RECOVERY: RecoveryPolicy = {
    initialDelayMs: 100,
    maxDelayMs: 30_000,
    factor: 2,
    jitter: 0.2,
    maxAttempts: Infinity,
};

export type ConnectionState = 'idle' | 'starting' | 'ready' | 'recovering' | 'closing' | 'closed' | 'failed';

/** What `setup` hands back: the session for one generation. */
export interface Session {
    /** Release the session's resources; called when its connection is gone or closing. */
    dispose(reason: Error): void;
}

export interface SetupContext {
    model: ChannelModel;
    generation: number;
    /** Report that this generation is broken (for example, a channel closed): start recovery. */
    lost(err: Error): void;
}

export interface ManagedConnectionOptions<S extends Session> {
    url: string;
    socketOptions?: Record<string, unknown>;
    connect?: ConnectFn;
    recovery?: Partial<RecoveryPolicy>;
    setup(ctx: SetupContext): Promise<S>;
    /** An error after which retrying cannot help. Default: none. */
    isFatal?(err: unknown): boolean;
    /**
     * How long `close()` waits for the broker to answer connection.close, ms. A peer that stopped
     * reading never answers; after this, `close()` returns and heartbeats reap the socket.
     */
    closeTimeoutMs?: number;
}

export const DEFAULT_CLOSE_TIMEOUT_MS = 5_000;

export interface RetryInfo {
    attempt: number;
    delayMs: number;
    error: unknown;
}

export interface ManagedConnectionEvents<S> {
    /** The generation's connection or a channel is gone; recovery starts. */
    lost: [err: Error, generation: number];
    /** A reconnect attempt failed; another is scheduled. */
    retry: [info: RetryInfo];
    /** Recovery succeeded: a new generation is ready. */
    recovered: [session: S, generation: number];
    /** Recovery gave up; the connection stays down. */
    fatal: [err: Error];
    /** RabbitMQ blocked the connection (a resource alarm). */
    blocked: [reason: string];
    unblocked: [];
}

export class ManagedConnection<S extends Session> extends EventEmitter<ManagedConnectionEvents<S>> {
    private stateValue: ConnectionState = 'idle';
    private model: ChannelModel | undefined;
    private sessionValue: S | undefined;
    private generationValue = 0;
    private retryTimer: ReturnType<typeof setTimeout> | undefined;
    private readonly policy: RecoveryPolicy;
    private readonly connectFn: ConnectFn;

    constructor(private readonly options: ManagedConnectionOptions<S>) {
        super();
        this.policy = { ...DEFAULT_RECOVERY, ...options.recovery };
        this.connectFn = options.connect ?? ((url, socketOptions) => amqp.connect(url, socketOptions));
    }

    get state(): ConnectionState {
        return this.stateValue;
    }

    get generation(): number {
        return this.generationValue;
    }

    /** The current generation's session, while `state` is `ready`. */
    get session(): S | undefined {
        return this.stateValue === 'ready' ? this.sessionValue : undefined;
    }

    async start(): Promise<S> {
        if (this.stateValue !== 'idle') throw new Error(`start() called in state ${this.stateValue}`);
        this.stateValue = 'starting';
        try {
            const session = await this.attempt();
            this.stateValue = 'ready';
            return session;
        } catch (err) {
            this.stateValue = 'failed';
            throw err;
        }
    }

    /** Close for good: no recovery, and every session resource is released. */
    async close(): Promise<void> {
        if (this.stateValue === 'closed' || this.stateValue === 'closing') return;
        this.stateValue = 'closing';
        if (this.retryTimer !== undefined) clearTimeout(this.retryTimer);
        const model = this.model;
        this.teardown(new ConnectionLostError('The connection was closed by its owner'));
        if (model) {
            let timer: ReturnType<typeof setTimeout> | undefined;
            const timeout = new Promise<void>((resolve) => {
                timer = setTimeout(resolve, this.options.closeTimeoutMs ?? DEFAULT_CLOSE_TIMEOUT_MS);
                timer.unref?.();
            });
            await Promise.race([model.close().catch(() => undefined), timeout]);
            clearTimeout(timer);
        }
        this.stateValue = 'closed';
    }

    /** Connect and set up one generation. On failure the half-made connection is closed. */
    private async attempt(): Promise<S> {
        const model = await this.connectFn(this.options.url, this.options.socketOptions);
        const generation = this.generationValue + 1;
        let session: S | undefined;
        let lostDuringSetup: Error | undefined;
        const onLoss = (err?: Error) => {
            const reason = err ?? new ConnectionLostError('The broker closed the connection');
            if (session === undefined) lostDuringSetup = reason;
            else this.onLost(reason, generation);
        };
        model.on('close', (err?: Error) => onLoss(err));
        model.on('error', () => {
            // amqplib emits `close` after `error`; the close handler does the work. Listening here
            // keeps an `error` from becoming an uncaught exception.
        });
        model.on('blocked', (reason: string) => this.emit('blocked', reason));
        model.on('unblocked', () => this.emit('unblocked'));
        try {
            session = await this.options.setup({ model, generation, lost: (err) => onLoss(err) });
        } catch (err) {
            await model.close().catch(() => undefined);
            throw err;
        }
        if (lostDuringSetup) {
            session.dispose(lostDuringSetup);
            await model.close().catch(() => undefined);
            throw lostDuringSetup;
        }
        this.model = model;
        this.sessionValue = session;
        this.generationValue = generation;
        return session;
    }

    private teardown(reason: Error): void {
        const session = this.sessionValue;
        this.sessionValue = undefined;
        this.model = undefined;
        session?.dispose(reason);
    }

    private onLost(err: Error, generation: number): void {
        if (generation !== this.generationValue) return; // a stale generation's echo
        if (this.stateValue !== 'ready') return; // closing, or already recovering
        const model = this.model;
        this.teardown(err);
        model?.close().catch(() => undefined);
        this.stateValue = 'recovering';
        this.emit('lost', err, generation);
        this.scheduleRetry(1, err);
    }

    private delayFor(attempt: number): number {
        const { initialDelayMs, maxDelayMs, factor, jitter } = this.policy;
        const base = Math.min(maxDelayMs, initialDelayMs * factor ** (attempt - 1));
        const spread = base * jitter * (Math.random() * 2 - 1);
        return Math.max(0, Math.round(base + spread));
    }

    private scheduleRetry(attempt: number, error: unknown): void {
        if (attempt > this.policy.maxAttempts) {
            this.giveUp(new ConnectionLostError(`Recovery gave up after ${this.policy.maxAttempts} attempts`, { cause: error }));
            return;
        }
        const delayMs = this.delayFor(attempt);
        if (attempt > 1) this.emit('retry', { attempt: attempt - 1, delayMs, error });
        this.retryTimer = setTimeout(() => {
            this.retryTimer = undefined;
            void this.recover(attempt);
        }, delayMs);
    }

    private async recover(attempt: number): Promise<void> {
        if (this.stateValue !== 'recovering') return;
        try {
            const session = await this.attempt();
            if (this.stateValue !== 'recovering') {
                // close() ran while the attempt was in flight: release what it just made.
                const model = this.model;
                this.teardown(new ConnectionLostError('The connection was closed by its owner'));
                await model?.close().catch(() => undefined);
                return;
            }
            this.stateValue = 'ready';
            this.emit('recovered', session, this.generationValue);
        } catch (err) {
            if (this.stateValue !== 'recovering') return;
            if (this.options.isFatal?.(err)) {
                this.giveUp(err instanceof Error ? err : new Error(String(err)));
                return;
            }
            this.scheduleRetry(attempt + 1, err);
        }
    }

    private giveUp(err: Error): void {
        this.stateValue = 'failed';
        this.emit('fatal', err);
    }
}
