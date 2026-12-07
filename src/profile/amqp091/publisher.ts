/**
 * The confirm-channel publisher (BINDING §7.3): every server message, change event and dead letter
 * an instance sends goes through one of these.
 *
 * - **Mandatory, confirmed.** Every publish sets `mandatory: true` on a channel in confirm mode, and
 *   its promise settles on the broker's ack (resolve) or nack (reject).
 * - **One channel, in order (I8).** Messages are written strictly in the order `publish` was called,
 *   so every message about one request leaves in emission order.
 * - **Backpressure (§7.3 item 4).** When amqplib's `publish` returns false, nothing more is written
 *   until the channel emits `drain`. A message that waits longer than `drainTimeoutMs` is not
 *   written: its promise rejects with {@link DrainTimeoutError}, and the caller aborts that message's
 *   exchange. Messages behind it keep their place and their own deadline.
 */

import type { Options } from 'amqplib';
import type { OutboundEnvelope } from '../../binding/index.js';
import { asBuffer, toPublishOptions } from './envelope.js';
import { ConnectionLostError, DrainTimeoutError, PublishNackedError } from './errors.js';

/** The part of an amqplib `ConfirmChannel` the publisher uses; tests substitute a fake. */
export interface ConfirmChannelLike {
    publish(
        exchange: string,
        routingKey: string,
        content: Buffer,
        options: Options.Publish,
        callback: (err: unknown) => void,
    ): boolean;
    once(event: 'drain', listener: () => void): unknown;
    removeListener(event: 'drain', listener: () => void): unknown;
}

interface Pending {
    envelope: OutboundEnvelope;
    resolve: () => void;
    reject: (err: Error) => void;
    timer: ReturnType<typeof setTimeout> | undefined;
    settled: boolean;
}

export class ConfirmPublisher {
    private readonly queue: Pending[] = [];
    private writable = true;
    private failed: Error | undefined;
    private readonly onDrain = () => {
        this.writable = true;
        this.flush();
    };

    constructor(
        private readonly channel: ConfirmChannelLike,
        private readonly drainTimeoutMs: number,
    ) {
        if (!Number.isFinite(drainTimeoutMs) || drainTimeoutMs <= 0) {
            throw new Error(`Invalid drainTimeoutMs ${drainTimeoutMs}: must be a positive number`);
        }
    }

    /** True while publishes are held back waiting for `drain`. */
    get waitingForDrain(): boolean {
        return !this.writable;
    }

    /** Messages accepted by `publish` but not yet written to the channel. */
    get queued(): number {
        return this.queue.filter((p) => !p.settled).length;
    }

    publish(envelope: OutboundEnvelope): Promise<void> {
        if (this.failed) return Promise.reject(this.failed);
        return new Promise<void>((resolve, reject) => {
            const pending: Pending = { envelope, resolve, reject, timer: undefined, settled: false };
            this.queue.push(pending);
            if (!this.writable) this.arm(pending);
            this.flush();
        });
    }

    /**
     * The channel is gone: every message not yet written fails with `reason`, and so does every
     * later publish. Messages already written are settled by amqplib, which fails their confirm
     * callbacks when the channel closes.
     */
    fail(reason: Error = new ConnectionLostError()): void {
        if (this.failed) return;
        this.failed = reason;
        this.channel.removeListener('drain', this.onDrain);
        for (const pending of this.queue.splice(0)) this.settle(pending, reason);
    }

    private arm(pending: Pending): void {
        if (pending.timer !== undefined || pending.settled) return;
        pending.timer = setTimeout(() => this.settle(pending, new DrainTimeoutError(this.drainTimeoutMs)), this.drainTimeoutMs);
        pending.timer.unref?.();
    }

    private settle(pending: Pending, err?: Error): void {
        if (pending.settled) return;
        pending.settled = true;
        if (pending.timer !== undefined) clearTimeout(pending.timer);
        if (err) pending.reject(err);
        else pending.resolve();
    }

    private flush(): void {
        while (this.writable && this.queue.length > 0) {
            const pending = this.queue.shift() as Pending;
            if (pending.settled) continue; // timed out while waiting for drain
            if (pending.timer !== undefined) clearTimeout(pending.timer);
            pending.timer = undefined;
            this.write(pending);
        }
    }

    private write(pending: Pending): void {
        const { envelope } = pending;
        let writable: boolean;
        try {
            writable = this.channel.publish(
                envelope.exchange,
                envelope.routingKey,
                asBuffer(envelope.body),
                toPublishOptions(envelope),
                (err) => {
                    if (!err) return this.settle(pending);
                    const nacked = err instanceof Error && err.message === 'message nacked';
                    this.settle(pending, nacked
                        ? new PublishNackedError(envelope.exchange, envelope.routingKey)
                        : new ConnectionLostError(undefined, { cause: err }));
                },
            );
        } catch (err) {
            // amqplib throws synchronously on a closed channel.
            this.settle(pending, new ConnectionLostError('The publish channel is closed', { cause: err }));
            return;
        }
        if (!writable) {
            this.writable = false;
            this.channel.once('drain', this.onDrain);
            for (const waiting of this.queue) this.arm(waiting);
        }
    }
}
