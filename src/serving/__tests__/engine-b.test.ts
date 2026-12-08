/**
 * Engine B against the real SDK 2.4 `createMcpHandler`, in process (no broker): the request it
 * synthesises, the JSON and SSE relay (spike R3), `Mcp-Param-*` synthesis (spike R2, approach (a)),
 * aborts, listen streams and the tool-annotation lookup.
 */

import { fromJsonSchema, InMemoryServerEventBus, McpServer, type McpServerFactory } from '@modelcontextprotocol/server';
import { z } from 'zod';
import { authInfoFor, type JsonRpcRequest } from '../../binding/index.js';
import { fixtureFactory } from '../../__tests__/conformance/fixture-tools.js';
import { modernParams, toolCall } from '../../__tests__/conformance/harness.js';
import { EngineB } from '../engine-b.js';
import type { EngineMessage } from '../engine.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const authInfo = authInfoFor('alice', { brokerIdentity: 'test-broker', vhost: '/' });

function engine(factory: McpServerFactory = fixtureFactory(), bus = new InMemoryServerEventBus()): EngineB {
    return new EngineB({ factory, bus, maxMessageSize: 1024 * 1024 });
}

async function collect(e: EngineB, message: JsonRpcRequest, signal = new AbortController().signal): Promise<EngineMessage[]> {
    const out: EngineMessage[] = [];
    for await (const m of e.serve({ message, body: encoder.encode(JSON.stringify(message)), authInfo, signal })) out.push(m);
    return out;
}

const methodOf = (m: EngineMessage) => m.message['method'] ?? (m.terminal ? 'response' : 'other');

describe('engine B (createMcpHandler, in process)', () => {
    it('serves a tools/call as one terminal JSON response, its bytes exactly what the handler wrote', async () => {
        const e = engine();
        const out = await collect(e, toolCall(7, 'echo', { who: 'alice' }) as JsonRpcRequest);
        expect(out).toHaveLength(1);
        expect(out[0]!.terminal).toBe(true);
        expect(out[0]!.message).toMatchObject({ jsonrpc: '2.0', id: 7, result: { content: [{ type: 'text', text: '{"who":"alice"}' }] } });
        expect(JSON.parse(decoder.decode(out[0]!.bytes))).toEqual(out[0]!.message);
        await e.close();
    });

    it('relays an SSE response message by message in emission order, the response last (R3)', async () => {
        const e = engine();
        const out = await collect(e, toolCall(1, 'progress', {}, { progressToken: 'p', 'io.modelcontextprotocol/logLevel': 'debug' }) as JsonRpcRequest);
        expect(out.map(methodOf)).toEqual([
            'notifications/progress', 'notifications/message',
            'notifications/progress', 'notifications/message',
            'notifications/progress', 'notifications/message',
            'response',
        ]);
        expect(out.filter((m) => m.terminal)).toHaveLength(1);
        expect(out.map((m) => (m.message['params'] as { progress?: number } | undefined)?.progress).filter(Boolean)).toEqual([1, 2, 3]);
        await e.close();
    });

    it('emits no notifications/message for a request without a logLevel (the SDK\'s gate, P4)', async () => {
        const e = engine();
        const out = await collect(e, toolCall(1, 'progress', {}, { progressToken: 'p' }) as JsonRpcRequest);
        expect(out.map(methodOf)).toEqual(['notifications/progress', 'notifications/progress', 'notifications/progress', 'response']);
        await e.close();
    });

    // The SDK checks Mcp-Param-* after factory() and before dispatch, using McpServer's @internal
    // toolInputSchemaJson. This is the contract test the spike asked for: it fails if the method
    // is renamed, or if the check moves to before the factory runs.
    describe('Mcp-Param-* synthesis (spike R2, approach (a))', () => {
        // x-mcp-header is a 2026-07-28 schema extension the JSON Schema typings do not know.
        const headerSchema = fromJsonSchema({
            type: 'object',
            properties: {
                region: { type: 'string', 'x-mcp-header': 'Region' },
                count: { type: 'integer', 'x-mcp-header': 'Count' },
                flag: { type: 'boolean', 'x-mcp-header': 'Flag' },
                nested: { type: 'object', properties: { zone: { type: 'string', 'x-mcp-header': 'Zone' } } },
            },
        } as Parameters<typeof fromJsonSchema>[0]);
        const factory: McpServerFactory = () => {
            const s = new McpServer({ name: 'hdr', version: '0' });
            s.registerTool('hdr', { inputSchema: headerSchema }, async (args) => ({ content: [{ type: 'text', text: JSON.stringify(args) }] }));
            return s;
        };

        it('McpServer still has toolInputSchemaJson(name), returning the tool\'s JSON input schema', () => {
            const s = factory({ era: 'modern' }) as McpServer;
            expect(typeof s.toolInputSchemaJson).toBe('function');
            expect(s.toolInputSchemaJson('hdr')).toMatchObject({ properties: { region: { 'x-mcp-header': 'Region' } } });
            expect(s.toolInputSchemaJson('nope')).toBeUndefined();
        });

        it('serves a call to a tool that declares x-mcp-header, with non-ASCII, integer, boolean and nested values', async () => {
            const e = engine(factory);
            const args = { region: ' eu-west/ü ', count: 42, flag: false, nested: { zone: '=?base64?x?=' } };
            const [reply] = await collect(e, toolCall(3, 'hdr', args) as JsonRpcRequest);
            expect(reply!.message).not.toHaveProperty('error');
            expect(JSON.parse((reply!.message['result'] as { content: Array<{ text: string }> }).content[0]!.text)).toEqual(args);
            await e.close();
        });
    });

    it('carries a non-ASCII Mcp-Name (prompts/get) through the sentinel encoding', async () => {
        const factory: McpServerFactory = () => {
            const s = new McpServer({ name: 'p', version: '0' });
            s.registerPrompt('grüße', { argsSchema: z.object({}) }, () => ({ messages: [{ role: 'user', content: { type: 'text', text: 'hallo' } }] }));
            return s;
        };
        const e = engine(factory);
        const [reply] = await collect(e, { jsonrpc: '2.0', id: 1, method: 'prompts/get', params: modernParams({ name: 'grüße', arguments: {} }) });
        expect(reply!.message).toHaveProperty('result.messages');
        await e.close();
    });

    it('an aborted exchange ends without a response, and the tool\'s own signal fires', async () => {
        const aborted: string[] = [];
        const e = engine(fixtureFactory({ onAborted: (tool) => aborted.push(tool) }));
        const ac = new AbortController();
        setTimeout(() => ac.abort(new Error('cancelled')), 150);
        const started = Date.now();
        const out = await collect(e, toolCall(1, 'slow', { ms: 5_000 }) as JsonRpcRequest, ac.signal);
        expect(out).toEqual([]);
        expect(Date.now() - started).toBeLessThan(2_000);
        expect(aborted).toEqual(['slow']);
        await e.close();
    });

    it('listen: the acknowledgement first, then stamped change events from the bus; an abort ends it with nothing more', async () => {
        const bus = new InMemoryServerEventBus();
        const e = engine(fixtureFactory(), bus);
        const ac = new AbortController();
        const out: EngineMessage[] = [];
        const listen: JsonRpcRequest = { jsonrpc: '2.0', id: 'L', method: 'subscriptions/listen', params: modernParams({ notifications: { toolsListChanged: true } }) };
        const done = (async () => {
            for await (const m of e.serve({ message: listen, body: encoder.encode(JSON.stringify(listen)), authInfo, signal: ac.signal })) {
                out.push(m);
                if (out.length === 1) {
                    bus.publish({ kind: 'prompts_list_changed' }); // not opted into: filtered
                    bus.publish({ kind: 'tools_list_changed' });
                }
                if (out.length === 2) ac.abort(new Error('lifetime'));
            }
        })();
        await done;
        expect(out.map(methodOf)).toEqual(['notifications/subscriptions/acknowledged', 'notifications/tools/list_changed']);
        expect(out[1]!.message).toMatchObject({ params: { _meta: { 'io.modelcontextprotocol/subscriptionId': 'L' } } });
        await e.close();
    });

    it('looks up a tool\'s annotations through tools/list, as the principal sees them', async () => {
        const e = engine();
        const meta = (modernParams() as { _meta: Record<string, unknown> })._meta;
        await expect(e.toolAnnotations('echo', { authInfo, meta })).resolves.toEqual({ readOnlyHint: true });
        await expect(e.toolAnnotations('touch', { authInfo, meta })).resolves.toEqual({});
        await expect(e.toolAnnotations('no-such-tool', { authInfo, meta })).resolves.toBeUndefined();
        await expect(e.toolAnnotations('echo', { authInfo, meta: undefined })).resolves.toBeUndefined(); // no envelope: refused
        await e.close();
    });

    it('answers -32600 when a method cannot be carried in an HTTP header', async () => {
        const e = engine();
        const out = await collect(e, { jsonrpc: '2.0', id: 4, method: 'tools/list\n', params: modernParams() });
        expect(out).toHaveLength(1);
        expect(out[0]!.message).toMatchObject({ id: 4, error: { code: -32600 } });
        await e.close();
    });
});
