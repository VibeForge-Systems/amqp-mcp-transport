/**
 * Translation between amqplib's message shapes and binding-core's profile-neutral envelopes.
 *
 * Nothing here interprets a message: binding-core decides what an envelope means. These functions
 * only move fields across, and they never copy or re-encode a body (BINDING I1, §5.1 item 4).
 */

import type { ConsumeMessage, Message, Options } from 'amqplib';
import type { EnvelopeProperties, HeaderValue, InboundEnvelope, OutboundEnvelope } from '../../binding/index.js';

function optionalString(value: unknown): string | undefined {
    return typeof value === 'string' ? value : undefined;
}

/** The properties binding-core reads, from amqplib's decoded basic properties. */
export function toEnvelopeProperties(props: Message['properties']): EnvelopeProperties {
    const out: EnvelopeProperties = {};
    const strings = ['messageId', 'replyTo', 'correlationId', 'userId', 'contentType', 'contentEncoding', 'appId'] as const;
    for (const key of strings) {
        const value = optionalString(props[key]);
        if (value !== undefined) out[key] = value;
    }
    // amqplib hands `expiration` back as the string the publisher set.
    if (props.expiration !== undefined && props.expiration !== null) out.expiration = String(props.expiration);
    if (typeof props.timestamp === 'number') out.timestamp = props.timestamp;
    if (props.deliveryMode === 1 || props.deliveryMode === 2) out.deliveryMode = props.deliveryMode;
    return out;
}

/** A consumed message as binding-core's {@link InboundEnvelope}. The body is the delivered buffer. */
export function toInboundEnvelope(msg: ConsumeMessage): InboundEnvelope {
    return {
        exchange: msg.fields.exchange,
        routingKey: msg.fields.routingKey,
        body: msg.content,
        properties: toEnvelopeProperties(msg.properties),
        headers: (msg.properties.headers ?? {}) as Record<string, HeaderValue>,
        redelivered: msg.fields.redelivered,
    };
}

/** A view of `bytes` as a Buffer, sharing its memory: publishing never copies a body. */
export function asBuffer(bytes: Uint8Array): Buffer {
    return Buffer.isBuffer(bytes) ? bytes : Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

/**
 * amqplib publish options for an outbound envelope. `mandatory` is always true: the envelope type
 * only admits `true`, and this sets it regardless (BINDING §5.2, §7.3).
 */
export function toPublishOptions(envelope: OutboundEnvelope): Options.Publish {
    const p = envelope.properties;
    const options: Options.Publish = { mandatory: true, headers: encodeHeaders(envelope.headers) };
    if (p.messageId !== undefined) options.messageId = p.messageId;
    if (p.replyTo !== undefined) options.replyTo = p.replyTo;
    if (p.correlationId !== undefined) options.correlationId = p.correlationId;
    if (p.userId !== undefined) options.userId = p.userId;
    if (p.expiration !== undefined) options.expiration = p.expiration;
    if (p.timestamp !== undefined) options.timestamp = p.timestamp;
    if (p.contentType !== undefined) options.contentType = p.contentType;
    if (p.contentEncoding !== undefined) options.contentEncoding = p.contentEncoding;
    if (p.deliveryMode !== undefined) options.deliveryMode = p.deliveryMode;
    if (p.appId !== undefined) options.appId = p.appId;
    return options;
}

/** Header values as amqplib encodes them: bytes become Buffers (field type 'x'); the rest pass through. */
function encodeHeaders(headers: Record<string, HeaderValue>): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const [name, value] of Object.entries(headers)) {
        if (value === undefined) continue;
        out[name] = value instanceof Uint8Array ? asBuffer(value) : value;
    }
    return out;
}

/**
 * A `basic.return`, typed (BINDING §7.3 item 2). The serving layer finds the exchange to abort by
 * `correlationId`, which is the request's `message_id` on every server message.
 */
export interface ReturnedMessage {
    /** 312 (`NO_ROUTE`) when the reply address is gone; RabbitMQ sends no other code for a mandatory publish. */
    replyCode: number;
    replyText: string;
    exchange: string;
    routingKey: string;
    correlationId: string | undefined;
    messageId: string | undefined;
}

export function toReturnedMessage(msg: Message): ReturnedMessage {
    const fields = msg.fields as Message['fields'] & { replyCode?: unknown; replyText?: unknown };
    return {
        replyCode: typeof fields.replyCode === 'number' ? fields.replyCode : 0,
        replyText: typeof fields.replyText === 'string' ? fields.replyText : '',
        exchange: fields.exchange,
        routingKey: fields.routingKey,
        correlationId: optionalString(msg.properties.correlationId),
        messageId: optionalString(msg.properties.messageId),
    };
}
