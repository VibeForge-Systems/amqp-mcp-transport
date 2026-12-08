/**
 * Engine B: each AMQP request becomes an in-process web `Request` to the SDK's
 * `createMcpHandler(factory).fetch()`, and the JSON or SSE response is read back message by message
 * (plan §5.2 option B; the Phase 2 spike's findings R1–R3).
 *
 * What it absorbs from SDK 2.1–2.4 (decision 01M99A7FYR1MG2FKSRY1KCB7VR):
 * - a fresh server per request: the application's factory runs once per exchange, so a server
 *   never serves two connections (2.3.0 #2918);
 * - `MCP-Protocol-Version` on every modern request, `Mcp-Method` always, and `Mcp-Name` on
 *   `tools/call`, `prompts/get`, `resources/read` and `tasks/*` (2.1.0 #2590, #2613);
 * - `Mcp-Param-*` for tools that declare `x-mcp-header`, synthesised by wrapping the factory
 *   (spike approach (a)), because the handler checks them after `factory()` and before dispatch;
 * - `maxRequestBodySize` set from the binding's `maxMessageSize`, so the HTTP rung never refuses a
 *   body the AMQP rung admitted (2.1.0 #2698).
 *
 * The handler is created with `legacy: 'reject'` (the legacy era is served from
 * `{ns}.mcp.routing`, never by the SDK's HTTP fallback) and `keepAliveMs: 0` (no comment frames).
 */

import {
    CLIENT_CAPABILITIES_META_KEY,
    CLIENT_INFO_META_KEY,
    createMcpHandler,
    McpServer,
    PROTOCOL_VERSION_META_KEY,
    type McpHttpHandler,
    type McpRequestContext,
    type McpServerFactory,
    type ServerEventBus,
} from '@modelcontextprotocol/server';
import type { JsonRpcRequest, ToolAnnotationHints } from '../binding/index.js';
import { engineMessage, syntheticMessage, type AnnotationLookup, type EngineMessage, type EngineRequest, type ServingEngine } from './engine.js';
import { mcpNameValue, mcpParamHeaders, sentinelEncode } from './http-headers.js';
import { sseData } from './sse.js';

/** The synthesised requests' URL. `.invalid` is reserved (RFC 2606): nothing ever resolves it. */
const ENDPOINT = 'http://amqp.invalid/mcp';
const ACCEPT = 'application/json, text/event-stream';
const encoder = new TextEncoder();
/** Upper bound on `tools/list` pages read for one annotation lookup. */
const MAX_LIST_PAGES = 100;

export interface EngineBOptions {
    /** The application's per-request server factory (hoist schema construction out of it: spike R1). */
    factory: McpServerFactory;
    /** Where `subscriptions/listen` streams take their change events (BINDING §6.5). */
    bus?: ServerEventBus;
    /** The binding's `maxMessageSize`: the HTTP rung's body bound is set to the same value. */
    maxMessageSize: number;
    /** Open listen streams at once, per instance (the SDK default is 1024). */
    maxSubscriptions?: number;
    onerror?: (error: Error) => void;
}

/** The request body, parsed, keyed by the synthesised Request: what the factory wrapper reads. */
type Pending = WeakMap<Request, JsonRpcRequest>;

function headerSafe(value: string): boolean {
    // A Headers value must be a ByteString without CR, LF or NUL.
    return /^[\x20-\x7e\x80-\xff\t]*$/.test(value);
}

export class EngineB implements ServingEngine {
    readonly handler: McpHttpHandler;
    private readonly pending: Pending = new WeakMap();

    constructor(private readonly options: EngineBOptions) {
        this.handler = createMcpHandler((ctx) => this.build(ctx), {
            legacy: 'reject',
            keepAliveMs: 0,
            responseMode: 'auto',
            maxRequestBodySize: options.maxMessageSize,
            ...(options.bus !== undefined && { bus: options.bus }),
            ...(options.maxSubscriptions !== undefined && { maxSubscriptions: options.maxSubscriptions }),
            ...(options.onerror !== undefined && { onerror: options.onerror }),
        });
    }

    /**
     * The factory wrapper (spike approach (a)). It builds the application's server, then sets the
     * `Mcp-Param-*` headers a `tools/call` needs from that same instance's input schema. The
     * handler reads them right after this returns. `toolInputSchemaJson` is marked `@internal` in
     * the SDK, so a contract test (engine-b.test.ts) fails loudly if its name or timing changes.
     */
    private async build(ctx: McpRequestContext) {
        const product = await this.options.factory(ctx);
        const message = ctx.requestInfo === undefined ? undefined : this.pending.get(ctx.requestInfo);
        if (message?.method === 'tools/call' && product instanceof McpServer && ctx.requestInfo !== undefined) {
            const name = message.params?.['name'];
            const schema = typeof name === 'string' ? product.toolInputSchemaJson(name) : undefined;
            if (schema !== undefined) {
                for (const [header, value] of mcpParamHeaders(schema, message.params?.['arguments'])) {
                    try {
                        ctx.requestInfo.headers.set(header, value);
                    } catch {
                        // Not a valid header name: the SDK rejects such a tool definition itself.
                    }
                }
            }
        }
        return product;
    }

    /**
     * The web Request for one AMQP request: the delivered body octets, and the standard headers
     * derived from it. Throws a TypeError when a value cannot be carried in an HTTP header.
     */
    private toWebRequest(message: JsonRpcRequest, body: Uint8Array, signal: AbortSignal | undefined): Request {
        const headers = new Headers({ 'content-type': 'application/json', accept: ACCEPT });
        const version = (message.params?.['_meta'] as Record<string, unknown> | undefined)?.[PROTOCOL_VERSION_META_KEY];
        for (const [name, value] of [['mcp-method', message.method], ['mcp-protocol-version', version]] as const) {
            if (typeof value !== 'string') continue;
            if (!headerSafe(value)) throw new TypeError(`${name} value cannot be carried in an HTTP header`);
            headers.set(name, value);
        }
        const nameValue = mcpNameValue(message.method, message.params);
        if (nameValue !== undefined) headers.set('mcp-name', sentinelEncode(nameValue));
        const request = new Request(ENDPOINT, {
            method: 'POST',
            headers,
            body: body as unknown as BodyInit,
            ...(signal !== undefined && { signal }),
        });
        this.pending.set(request, message);
        return request;
    }

    async *serve(request: EngineRequest): AsyncGenerator<EngineMessage> {
        const { message } = request;
        let web: Request;
        try {
            web = this.toWebRequest(message, request.body, request.signal);
        } catch (err) {
            this.report(err);
            yield invalidRequest(message.id, 'a value of this request cannot be carried to the serving engine');
            return;
        }
        let response: Response;
        try {
            response = await this.handler.fetch(web, { authInfo: request.authInfo });
        } catch (err) {
            this.report(err); // the handler is closed, or failed outside any exchange
            return;
        }
        yield* this.read(response, message.id);
    }

    /** The messages of one handler response: one JSON body, or each SSE event's data, in order. */
    private async *read(response: Response, requestId: JsonRpcRequest['id']): AsyncGenerator<EngineMessage> {
        const body = response.body;
        if (body === null) return;
        const type = (response.headers.get('content-type') ?? '').toLowerCase();
        if (type.startsWith('text/event-stream')) {
            for await (const data of sseData(body)) {
                const m = engineMessage(encoder.encode(data), requestId);
                if (m === undefined) {
                    this.report(new Error('The serving engine emitted an SSE event that is not a JSON object'));
                    continue;
                }
                yield m;
                if (m.terminal) return;
            }
            return;
        }
        const bytes = new Uint8Array(await response.arrayBuffer());
        if (bytes.byteLength === 0) return; // 202, or 499 after an abort
        const m = engineMessage(bytes, requestId);
        if (m === undefined) {
            this.report(new Error(`The serving engine answered HTTP ${response.status} with a body that is not a JSON object`));
            return;
        }
        yield m;
    }

    async toolAnnotations(name: string, lookup: AnnotationLookup): Promise<ToolAnnotationHints | undefined> {
        const meta = lookup.meta ?? {};
        const envelope: Record<string, unknown> = {};
        for (const key of [PROTOCOL_VERSION_META_KEY, CLIENT_INFO_META_KEY, CLIENT_CAPABILITIES_META_KEY]) {
            if (key in meta) envelope[key] = meta[key];
        }
        let cursor: unknown;
        for (let page = 0; page < MAX_LIST_PAGES; page++) {
            const message: JsonRpcRequest = {
                jsonrpc: '2.0',
                id: `amqp-annotations-${page}`,
                method: 'tools/list',
                params: { ...(typeof cursor === 'string' && { cursor }), _meta: envelope },
            };
            let result: Record<string, unknown> | undefined;
            try {
                const response = await this.handler.fetch(
                    this.toWebRequest(message, encoder.encode(JSON.stringify(message)), lookup.signal),
                    { authInfo: lookup.authInfo },
                );
                const parsed = (await response.json()) as Record<string, unknown>;
                result = parsed['result'] as Record<string, unknown> | undefined;
            } catch (err) {
                this.report(err);
                return undefined;
            }
            if (result === undefined || !Array.isArray(result['tools'])) return undefined;
            const tool = (result['tools'] as Array<Record<string, unknown>>).find((t) => t['name'] === name);
            if (tool !== undefined) {
                const annotations = tool['annotations'];
                return annotations !== null && typeof annotations === 'object' ? annotations as ToolAnnotationHints : {};
            }
            cursor = result['nextCursor'];
            if (typeof cursor !== 'string' || cursor.length === 0) return undefined;
        }
        return undefined;
    }

    async close(): Promise<void> {
        await this.handler.close();
    }

    private report(err: unknown): void {
        try {
            this.options.onerror?.(err instanceof Error ? err : new Error(String(err)));
        } catch {
            // reporting only
        }
    }
}

function invalidRequest(id: JsonRpcRequest['id'], why: string): EngineMessage {
    return syntheticMessage({ jsonrpc: '2.0', id, error: { code: -32600, message: `Invalid Request: ${why}` } }, id);
}
