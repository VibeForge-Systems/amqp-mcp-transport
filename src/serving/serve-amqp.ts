/**
 * serveAmqp(factory, options): serve an MCP server factory over AMQP 0-9.1 (BINDING §4–§10), on
 * engine B.
 *
 * PRE-RELEASE and internal: the package entry does not export it yet (see src/index.ts). The
 * conformance suite drives it through src/__tests__/conformance/fixture-server.ts.
 */

import { InMemoryServerEventBus, type McpServerFactory, type ServerEventBus } from '@modelcontextprotocol/server';
import {
    DEFAULT_MAX_LISTEN_MS,
    DEFAULT_MAX_MESSAGE_SIZE,
    type BindingNames,
} from '../binding/index.js';
import { AmqpServerProfile, type AmqpServerProfileOptions } from '../profile/amqp091/index.js';
import { AmqpBridge, type BridgeEvents } from './bridge.js';
import { EngineB } from './engine-b.js';
import type { ServingEngine } from './engine.js';

/** How long close() lets in-flight requests finish before returning them to the queue. */
export const DEFAULT_SHUTDOWN_GRACE_MS = 10_000;
/** How long a cancellation that matched nothing is remembered (§6.4 item 5), absent `maxRequestMs`. */
export const DEFAULT_CANCELLATION_MEMORY_MS = 900_000;
export const DEFAULT_MAX_REMEMBERED_CANCELLATIONS = 10_000;

export interface ServeAmqpOptions extends Omit<AmqpServerProfileOptions, 'legacy' | 'names'> {
    /** `{ns}` and `{svc}` (BINDING §2). */
    names: BindingNames;
    /**
     * Names the broker in `authInfo.extra.iss` (§9.2), for example its cluster name. Default: the
     * URL's host.
     */
    brokerIdentity?: string;
    /** The virtual host, for `authInfo.extra.iss`. Default: the URL's, or `/`. */
    vhost?: string;
    /** Server-side mapping from principal to `authInfo.scopes` (§9.2); `[]` when unmapped. */
    scopesFor?: (principal: string) => readonly string[] | undefined;
    /** Body size bound (§7.4); the engine's HTTP body bound is set to the same value. Default 1 MiB. */
    maxMessageSize?: number;
    /** §7.1 item 3. Default 250 ms. */
    minUsefulMs?: number;
    /** Deadline for a request without a usable `expiration` (§7.1 item 2). Default 60 s. */
    defaultRequestMs?: number;
    /** Upper bound on any request deadline (§7.1 item 2). */
    maxRequestMs?: number;
    /** Listen lifetime bound (§6.3 item 3). Default 15 minutes. */
    maxListenMs?: number;
    /** Open listen streams at once on this instance. Default 1024 (the SDK's). */
    maxSubscriptions?: number;
    /**
     * Where change events come from, for listen streams (§6.5). Default: an in-process bus, which
     * reaches only this instance's streams.
     */
    bus?: ServerEventBus;
    /** How long close() lets in-flight requests finish. Default 10 s. */
    shutdownGraceMs?: number;
    /** The pre-arrival cancellation record (§6.4 item 5). */
    cancellationMemory?: { ttlMs?: number; maxEntries?: number };
    /** Errors no exchange can report: the engine's, a dead letter's, the connection's. */
    onError?: (error: Error) => void;
}

/** A running server instance. */
export interface AmqpServer {
    /** `{instance}` (BINDING §2). */
    readonly instance: string;
    /** The instance's own broker principal: every message it publishes carries it as `user_id`. */
    readonly principal: string;
    /** The change-event bus listen streams read (§6.5). Publish list and resource changes here. */
    readonly bus: ServerEventBus;
    /** Exchanges in flight, listen streams included. */
    readonly inFlight: number;
    on<K extends keyof BridgeEvents>(event: K, listener: (...args: BridgeEvents[K]) => void): unknown;
    off<K extends keyof BridgeEvents>(event: K, listener: (...args: BridgeEvents[K]) => void): unknown;
    /** Stop taking requests; in-flight exchanges and cancellations carry on. */
    stopConsuming(): Promise<void>;
    /** Graceful shutdown: end listen streams, finish or return in-flight requests, disconnect. */
    close(): Promise<void>;
}

function vhostOf(url: string): string {
    try {
        const path = new URL(url).pathname;
        return path === '' || path === '/' ? '/' : decodeURIComponent(path.slice(1));
    } catch {
        return '/';
    }
}

function hostOf(url: string): string {
    try {
        return new URL(url).host;
    } catch {
        return 'unknown';
    }
}

/**
 * Connects, declares the BINDING §4.1 topology (failing on a mismatch, S1), and starts serving.
 * The factory runs once per request (hoist schema construction out of it: spike R1).
 */
export async function serveAmqp(factory: McpServerFactory, options: ServeAmqpOptions): Promise<AmqpServer> {
    return startBridge(factory, options);
}

/** serveAmqp with a replaceable engine: the ServingEngine seam (D-2), for tests. */
export async function startBridge(
    factory: McpServerFactory,
    options: ServeAmqpOptions,
    makeEngine?: (bus: ServerEventBus, maxMessageSize: number) => ServingEngine,
): Promise<AmqpServer> {
    const {
        names, brokerIdentity, vhost, scopesFor, maxMessageSize = DEFAULT_MAX_MESSAGE_SIZE, minUsefulMs, defaultRequestMs,
        maxRequestMs, maxListenMs = DEFAULT_MAX_LISTEN_MS, maxSubscriptions, bus = new InMemoryServerEventBus(), shutdownGraceMs,
        cancellationMemory, onError, ...profileOptions
    } = options;
    const profile = new AmqpServerProfile({ ...profileOptions, names, legacy: 'reject' });
    const engine = makeEngine?.(bus, maxMessageSize) ?? new EngineB({
        factory,
        bus,
        maxMessageSize,
        ...(maxSubscriptions !== undefined && { maxSubscriptions }),
        ...(onError !== undefined && { onerror: onError }),
    });
    const bridge = new AmqpBridge(profile, engine, {
        names,
        authInfo: {
            brokerIdentity: brokerIdentity ?? hostOf(options.url),
            vhost: vhost ?? vhostOf(options.url),
            ...(scopesFor !== undefined && { scopesFor }),
        },
        maxMessageSize,
        ...(minUsefulMs !== undefined && { minUsefulMs }),
        ...(defaultRequestMs !== undefined && { defaultRequestMs }),
        ...(maxRequestMs !== undefined && { maxRequestMs }),
        maxListenMs,
        shutdownGraceMs: shutdownGraceMs ?? DEFAULT_SHUTDOWN_GRACE_MS,
        cancellations: {
            ttlMs: cancellationMemory?.ttlMs ?? maxRequestMs ?? DEFAULT_CANCELLATION_MEMORY_MS,
            maxEntries: cancellationMemory?.maxEntries ?? DEFAULT_MAX_REMEMBERED_CANCELLATIONS,
        },
    });
    if (onError !== undefined) bridge.on('error', onError);
    try {
        await bridge.start();
    } catch (err) {
        await engine.close().catch(() => undefined);
        await profile.close().catch(() => undefined);
        throw err;
    }
    return {
        get instance() {
            return bridge.instance;
        },
        get principal() {
            return bridge.principal;
        },
        bus,
        get inFlight() {
            return bridge.inFlight;
        },
        on: (event, listener) => bridge.on(event, listener as never),
        off: (event, listener) => bridge.off(event, listener as never),
        stopConsuming: () => bridge.stopConsuming(),
        close: () => bridge.close(),
    };
}
