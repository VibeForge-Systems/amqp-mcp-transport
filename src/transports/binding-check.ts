/**
 * Detects that the server's queue is no longer bound to the routing exchange.  Internal.
 *
 * Deleting an exchange removes its bindings and tells nobody: the queue, its consumer and the
 * connection all survive, and no request arrives.  So the server periodically publishes a small
 * `mandatory` message to the exchange under a request key and expects it back on its own queue.
 *
 * - Clients bind only server notifications, so none receives it.
 * - The transport recognises its own message and handles it here: it reaches neither `onmessage`
 *   nor `onerror`, and no limit counts it.
 * - It is a valid JSON-RPC notification that means nothing, so any other server that receives it,
 *   of any version, ignores it.
 * - It uses a channel of its own, so a refusal by the broker cannot close the transport's.
 */

import type { Channel, ConsumeMessage } from 'amqplib';
import { randomUUID } from 'node:crypto';
import type { TransportLogger } from "./types.js";

export const DEFAULT_BINDING_CHECK_INTERVAL = 30_000;
export const MIN_BINDING_CHECK_INTERVAL = 1_000;

const ROUTING_KEY = 'mcp.request.binding-check';
const BODY = Buffer.from(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/binding-check' }));
const NOT_FOUND = 404;
const ACCESS_REFUSED = 403;
// Unanswered checks in a row, with nothing else delivered, before the binding counts as lost. One
// is not enough: after a long synchronous tool call, timers run before the socket is read.
const MAX_SILENT_CHECKS = 2;

interface ConnectionLike {
    createChannel(): Promise<Channel>;
}

export class BindingCheck {
    private timer: ReturnType<typeof setInterval> | null = null;
    private channel: Channel | null = null;
    /** Checks not yet answered, oldest first.  Kept after stop(), so a late answer is still recognised. */
    private readonly outstanding = new Set<string>();
    private silentChecks = 0;
    private blocked = false;

    constructor(
        private readonly connection: ConnectionLike,
        private readonly exchange: string,
        private readonly interval: number,
        private readonly logger: TransportLogger,
        private readonly onLost: (error: Error) => void,
    ) {
        // Under a resource alarm RabbitMQ stops reading from publishers, so silence means nothing.
        const events = connection as unknown as { on(event: string, listener: () => void): void };
        events.on('blocked', () => { this.blocked = true; });
        events.on('unblocked', () => { this.blocked = false; this.silentChecks = 0; });
    }

    start(): void {
        if (this.interval === 0) {
            return;
        }
        this.timer = setInterval(() => { void this.check(); }, this.interval);
        this.timer.unref?.();
    }

    /** Stops for good.  Closing the connection closes the channel. */
    stop(): void {
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = null;
        }
    }

    /** Note a delivery on the server's queue.  True when it is one of these checks, now answered. */
    consume(message: ConsumeMessage): boolean {
        // Any delivery shows that the queue is served, and a check may be waiting behind others.
        this.silentChecks = 0;
        const id: unknown = message.properties.messageId;
        if (typeof id !== 'string' || !this.outstanding.has(id)) {
            return false;
        }
        // The queue is in order, so an older check still unanswered has expired.
        for (const older of this.outstanding) {
            this.outstanding.delete(older);
            if (older === id) {
                break;
            }
        }
        return true;
    }

    private async check(): Promise<void> {
        if (this.blocked) {
            return;
        }
        if (this.outstanding.size > 0 && ++this.silentChecks >= MAX_SILENT_CHECKS) {
            this.lost('its queue no longer receives what is published there');
            return;
        }
        try {
            this.channel ??= await this.openChannel();
            if (!this.timer) {
                return; // stopped while the channel was opening
            }
            const id = randomUUID();
            this.outstanding.add(id);
            this.channel.publish(this.exchange, ROUTING_KEY, BODY, {
                messageId: id,
                mandatory: true,
                persistent: false,
                contentType: 'application/json',
                expiration: String(this.interval),
            });
        } catch {
            // The channel or the connection has closed. Its own event says why.
            this.channel = null;
        }
    }

    private async openChannel(): Promise<Channel> {
        const channel = await this.connection.createChannel();
        // Nothing else is published on this channel.
        channel.on('return', () => this.lost('the broker found no queue bound to it'));
        channel.on('error', (error: { code?: unknown }) => {
            this.channel = null;
            if (!this.timer) {
                return;
            }
            if (error.code === NOT_FOUND) {
                this.lost('the exchange does not exist');
            } else if (error.code === ACCESS_REFUSED) {
                this.stop();
                this.logger.warn(
                    `Binding check disabled: this account may not publish '${ROUTING_KEY}' to '${this.exchange}'. ` +
                    'The server cannot detect that the exchange was deleted.',
                );
            }
        });
        channel.on('close', () => { this.channel = null; });
        return channel;
    }

    private lost(why: string): void {
        if (!this.timer) {
            return;
        }
        this.stop();
        this.onLost(new Error(
            `The server is no longer bound to exchange '${this.exchange}': ${why}. The connection is still open, but ` +
            'no request can reach this server until it is bound again.',
        ));
    }
}
