/**
 * The serving-engine seam (plan decision D-2).
 *
 * The bridge (serve-amqp.ts) owns everything AMQP: classification, exchange records, deadlines,
 * cancellation, returns, backpressure, acknowledgement and dead-lettering. A serving engine owns
 * MCP: it takes one classified request and produces the messages the server sends about it.
 *
 * Engine B (engine-b.ts) is the Phase 2 engine, a bridge to the SDK's `createMcpHandler`. Engine C,
 * a native serving entry, replaces it once the SDK exposes a transport-neutral per-request entry
 * (plan Phase 6). Nothing outside src/serving depends on which engine runs.
 */

import type { AmqpAuthInfo, JsonRpcRequest, ToolAnnotationHints } from '../binding/index.js';

/** One message the engine emitted for an exchange. */
export interface EngineMessage {
    /** The octets to publish, exactly as the engine produced them (BINDING §5.1 item 4). */
    bytes: Uint8Array;
    /** The same message, parsed, for the bridge to inspect. The bridge never re-serialises it. */
    message: Record<string, unknown>;
    /** A JSON-RPC response to the exchange's request: the engine emits nothing after it. */
    terminal: boolean;
}

/** One request, classified and admitted by the bridge, for the engine to serve. */
export interface EngineRequest {
    message: JsonRpcRequest;
    /** The delivered body octets (I1); the engine parses these, not a re-serialisation. */
    body: Uint8Array;
    /** Derived from the broker-validated principal only (BINDING §9.2). */
    authInfo: AmqpAuthInfo;
    /**
     * The exchange's abort signal. Once it fires the engine emits nothing further, and stops the
     * request's handler (its `ctx.mcpReq.signal` fires).
     */
    signal: AbortSignal;
}

/** The context a tool-annotation lookup runs in: the same principal and envelope as the request. */
export interface AnnotationLookup {
    authInfo: AmqpAuthInfo;
    /** The request's `params._meta`, whose per-request envelope keys the lookup reuses. */
    meta: Record<string, unknown> | undefined;
    signal?: AbortSignal;
}

export interface ServingEngine {
    /**
     * Serve one request. Yields every message the engine emits for it, in emission order; the
     * terminal response, when the engine produces one, is the last. Ending without a terminal
     * response means the exchange was aborted, or the engine failed.
     *
     * A `subscriptions/listen` request yields the acknowledgement first and then the stream's
     * notifications, until its signal is aborted.
     */
    serve(request: EngineRequest): AsyncIterable<EngineMessage>;
    /**
     * The annotations of a tool as `tools/list` reports them to this principal, for the
     * redelivery policy (BINDING §7.2 item 3). `undefined` when the tool is not listed or the list
     * could not be read; the policy then refuses.
     */
    toolAnnotations(name: string, lookup: AnnotationLookup): Promise<ToolAnnotationHints | undefined>;
    /** Release the engine. Open exchanges should have been ended by the bridge first. */
    close(): Promise<void>;
}

const encoder = new TextEncoder();

/**
 * An engine message from a parsed JSON value. Returns `undefined` when the text is not a JSON
 * object, which no conforming engine emits.
 */
export function engineMessage(bytes: Uint8Array, requestId: JsonRpcRequest['id']): EngineMessage | undefined {
    let message: unknown;
    try {
        message = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
    } catch {
        return undefined;
    }
    if (message === null || typeof message !== 'object' || Array.isArray(message)) return undefined;
    const m = message as Record<string, unknown>;
    const isResponse = !('method' in m) && ('result' in m || 'error' in m);
    return { bytes, message: m, terminal: isResponse && m['id'] === requestId };
}

/** An engine message built by the bridge or engine itself (not by the SDK), such as a synthesised error. */
export function syntheticMessage(message: Record<string, unknown>, requestId: JsonRpcRequest['id']): EngineMessage {
    return engineMessage(encoder.encode(JSON.stringify(message)), requestId) as EngineMessage;
}
