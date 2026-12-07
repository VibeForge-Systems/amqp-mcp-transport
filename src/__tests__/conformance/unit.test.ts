/**
 * Conformance pins at the unit level: binding-core, no broker (plan §8, BINDING §13.3).
 *
 * These run today. The broker-level cases of P1, P4 and P11 are in broker.int.test.ts, and
 * P5, P6, P9 and P10 are in pool.pool.test.ts.
 */

import {
    buildClientRequest,
    buildServerMessage,
    classifyInbound,
    ExchangeRegistry,
    HEADER_MISMATCH,
    type InboundEnvelope,
    type JsonRpcRequest,
} from '../../binding/index.js';
import { envelope, NAMES, NOW, OPTIONS, toolCall } from '../../binding/__tests__/helpers.js';
import { pin } from './harness.js';

const decoder = new TextDecoder();

function registry() {
    return new ExchangeRegistry<string>({ pendingTtlMs: 60_000, maxPending: 100, now: () => NOW });
}

describe('conformance pins, unit level', () => {
    pin('P1', 'two clients, both id 1: exchanges keyed by (principal, message_id) never collide, and each reply targets its own reply address', [], () => {
        const exchanges = registry();
        const clients = [
            { principal: 'alice', messageId: 'm-a', replyTo: 'amq.rabbitmq.reply-to.A' },
            { principal: 'alice', messageId: 'm-a2', replyTo: 'amq.rabbitmq.reply-to.A2' }, // same broker user, another client
            { principal: 'bob', messageId: 'm-b', replyTo: 'amq.rabbitmq.reply-to.B' },
        ];
        for (const c of clients) {
            expect(exchanges.register({ principal: c.principal, messageId: c.messageId, requestId: 1 }, c.replyTo)).toBe('registered');
        }
        expect(exchanges.size).toBe(3);
        for (const c of clients) {
            expect(exchanges.get(c.principal, c.messageId)).toBe(c.replyTo);
            const reply = buildServerMessage('{"jsonrpc":"2.0","id":1,"result":{}}', {
                principal: 'server', requestMessageId: c.messageId, replyTo: exchanges.get(c.principal, c.messageId)!,
            });
            expect(reply.exchange).toBe('');
            expect(reply.routingKey).toBe(c.replyTo);
            expect(reply.properties.correlationId).toBe(c.messageId);
        }
    });

    pin('P2', 'the body is carried octet for octet, and no id appears that the client did not send', [], () => {
        // A client serialises exactly its message: the id on the wire is the id it chose.
        for (const id of [0, 1, -7, 2 ** 53 - 1, '', 'x-1', '🙂']) {
            const message: JsonRpcRequest = toolCall('ping', id) as JsonRpcRequest;
            const out = buildClientRequest(message, { names: NAMES, principal: 'alice', replyTo: 'r', deadlineMs: 1000 });
            expect(decoder.decode(out.body)).toBe(JSON.stringify(message));
            expect(JSON.parse(decoder.decode(out.body)).id).toBe(id);
        }
        // A server hands the engine the delivered octets, not a re-serialisation, however unusual
        // the JSON: whitespace, key order and escapes survive.
        const odd = '{ "params":{"name":"ping","arguments":{"s":"\\u00e9"},"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}},\n "method":"tools/call", "id":1 ,"jsonrpc":"2.0"}';
        const raw = new TextEncoder().encode(odd);
        const decision = classifyInbound(envelope(JSON.parse(odd), { raw }), OPTIONS);
        expect(decision.kind).toBe('request');
        if (decision.kind !== 'request') return;
        expect(decision.body).toEqual(raw);
        expect(decoder.decode(decision.body)).toBe(odd);
        // And the engine's reply is published byte for byte.
        const reply = new TextEncoder().encode('{"id":1,  "jsonrpc":"2.0","result":{"k":"\\u00e9"}}');
        expect(buildServerMessage(reply, { principal: 's', requestMessageId: 'm', replyTo: 'r' }).body).toBe(reply);
    });

    pin('P3', 'correlation_id is the request\'s message_id byte for byte, and no server message can be built without it', [], () => {
        for (const messageId of ['msg-1', '5f0c8c2e-8f1d-4f6e-9a39-6d7b8b8f0f11', ' padded ', 'ünïcødé 🙂', 'a'.repeat(255)]) {
            const out = buildServerMessage('{}', { principal: 's', requestMessageId: messageId, replyTo: 'r' });
            expect(out.properties.correlationId).toBe(messageId);
        }
        expect(() => buildServerMessage('{}', { principal: 's', requestMessageId: '', replyTo: 'r' })).toThrow(/correlation_id/);
        expect(() => buildServerMessage('{}', { principal: 's', requestMessageId: undefined as unknown as string, replyTo: 'r' })).toThrow();
    });

    pin('P4', 'progress, log and response messages for a request all go to its reply address, through the default exchange; there is no broadcast path', [], () => {
        const bodies = [
            '{"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":1,"progress":1}}',
            '{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","data":"x"}}',
            '{"jsonrpc":"2.0","id":1,"result":{}}',
        ];
        for (const body of bodies) {
            const out = buildServerMessage(body, { principal: 's', requestMessageId: 'm-r', replyTo: 'amq.gen-r' });
            expect(out.exchange).toBe('');
            expect(out.routingKey).toBe('amq.gen-r');
            expect(out.properties.correlationId).toBe('m-r');
        }
        expect(() => buildServerMessage(bodies[0]!, { principal: 's', requestMessageId: 'm-r', replyTo: '' })).toThrow(/reply_to/);
    });

    pin('P7', 'a cancellation from principal A never aborts principal B\'s exchange with the same body id', [], () => {
        const exchanges = registry();
        exchanges.register({ principal: 'alice', messageId: 'm-a', requestId: 1 }, 'alice-exchange');
        exchanges.register({ principal: 'bob', messageId: 'm-b', requestId: 1 }, 'bob-exchange');

        // Header path, wrong principal: Bob names Alice's message id.
        expect(exchanges.matchCancellation({ principal: 'bob', targetMessageId: 'm-a', requestId: 1 }))
            .not.toMatchObject({ kind: 'matched', record: 'alice-exchange' });
        // Fallback path, wrong principal: Bob's id 1 never reaches Alice.
        const bobFallback = exchanges.matchCancellation({ principal: 'bob', targetMessageId: undefined, requestId: 1 });
        expect(bobFallback).toMatchObject({ kind: 'matched', record: 'bob-exchange', via: 'request-id' });
        expect(exchanges.get('alice', 'm-a')).toBe('alice-exchange');
    });

    pin('P7', 'the mcp-request-message-id path hits; the body-id fallback hits for the same principal only, and never when ambiguous', [], () => {
        const exchanges = registry();
        exchanges.register({ principal: 'alice', messageId: 'm-1', requestId: 1 }, 'first');
        expect(exchanges.matchCancellation({ principal: 'alice', targetMessageId: 'm-1', requestId: 99 }))
            .toMatchObject({ kind: 'matched', record: 'first', via: 'message-id' });
        expect(exchanges.matchCancellation({ principal: 'alice', targetMessageId: undefined, requestId: 1 }))
            .toMatchObject({ kind: 'matched', record: 'first', via: 'request-id' });
        expect(exchanges.matchCancellation({ principal: 'carol', targetMessageId: undefined, requestId: 1 }))
            .toEqual({ kind: 'unmatched' });
        // Two exchanges of one principal share body id 1: the fallback cancels neither.
        exchanges.register({ principal: 'alice', messageId: 'm-2', requestId: 1 }, 'second');
        expect(exchanges.matchCancellation({ principal: 'alice', targetMessageId: undefined, requestId: 1 }))
            .toEqual({ kind: 'ambiguous', count: 2 });
    });

    const mismatches: Array<[string, InboundEnvelope]> = [
        ['the routing key', envelope(toolCall('nmap_scan'), { routingKey: 'req.od.tools.call.ping' })],
        ['mcp-method', envelope(toolCall('ping'), { headers: { 'mcp-method': 'tools/list' } })],
        ['mcp-name', envelope(toolCall('ping'), { headers: { 'mcp-name': 'nmap_scan' } })],
        ['a missing mcp-name', envelope(toolCall('ping'), { omitHeaders: ['mcp-name'] })],
        ['mcp-protocol-version', envelope(toolCall('ping'), { headers: { 'mcp-protocol-version': '2025-11-25' } })],
    ];
    for (const [field, inbound] of mismatches) {
        pin('P8', `a mismatch on ${field} is answered -32020, dead-lettered, and never dispatched`, [], () => {
            const decision = classifyInbound(inbound, OPTIONS);
            expect(decision.kind).toBe('reject');
            if (decision.kind !== 'reject') return;
            expect(decision.reason).toBe('mirror-mismatch');
            expect(decision.fate).toBe('dead-letter');
            expect(decision.reply?.response.error.code).toBe(HEADER_MISMATCH);
            expect(decision.reply?.correlationId).toBe(inbound.properties.messageId);
        });
    }

    pin('P11', 'a request consumed with less than minUsefulMs left is dead-lettered as deadline-exceeded, unanswered and undispatched', [], () => {
        const decision = classifyInbound(envelope(toolCall('ping'), { properties: { expiration: '100' } }), OPTIONS);
        expect(decision).toMatchObject({ kind: 'reject', reason: 'deadline-exceeded', fate: 'dead-letter', reply: undefined });
    });

    pin('P11', 'an unaddressable request (no reply_to) is dead-lettered as unaddressable, unanswered and undispatched', [], () => {
        const decision = classifyInbound(envelope(toolCall('ping'), { omit: ['replyTo'] }), OPTIONS);
        expect(decision).toMatchObject({ kind: 'reject', reason: 'unaddressable', fate: 'dead-letter', reply: undefined });
    });
});
