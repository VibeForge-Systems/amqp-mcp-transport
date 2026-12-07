/**
 * Errors the AMQP 0-9.1 profile raises. Each one names the binding rule it enforces, so a caller
 * can act on the class rather than parse a message.
 */

/** AMQP 0-9.1 reply code 406: a declaration's arguments differ from the existing object's. */
export const PRECONDITION_FAILED = 406;
/** AMQP 0-9.1 reply code 405: an exclusive queue is held by another connection. */
export const RESOURCE_LOCKED = 405;
/** AMQP 0-9.1 reply code 312: a mandatory publish could not be routed (BINDING §7.3). */
export const NO_ROUTE = 312;

/**
 * BINDING §4.1 rule 1: a declaration failed with PRECONDITION_FAILED, so this instance and the
 * broker (another pool member, or an operator) disagree on topology. The instance fails to start,
 * or stops recovering, rather than run with a different queue shape.
 */
export class TopologyMismatchError extends Error {
    override readonly name = 'TopologyMismatchError';
    constructor(
        /** The exchange or queue whose declaration was refused. */
        readonly object: string,
        readonly brokerMessage: string,
        options?: ErrorOptions,
    ) {
        super(`Topology mismatch on '${object}': the broker refused its BINDING §4.1 declaration (${brokerMessage}). `
            + 'Another pool member or an operator declared it with different arguments; this instance will not '
            + 'run with a different queue shape.', options);
    }
}

/**
 * BINDING §7.3 item 4: a publish waited for `drain` longer than the drain timeout. The caller
 * aborts the exchange the message belonged to. The message itself was not written.
 */
export class DrainTimeoutError extends Error {
    override readonly name = 'DrainTimeoutError';
    constructor(readonly timeoutMs: number) {
        super(`The reply channel did not drain within ${timeoutMs} ms; the message was not published`);
    }
}

/** The broker nacked a publish on the confirm channel: it did not take responsibility for it. */
export class PublishNackedError extends Error {
    override readonly name = 'PublishNackedError';
    constructor(readonly exchange: string, readonly routingKey: string) {
        super(`The broker nacked a publish to exchange '${exchange}' with key '${routingKey}'`);
    }
}

/**
 * The connection or channel went away before the broker confirmed a publish, or the profile was
 * not connected when asked to publish. Whether the broker routed the message is unknown.
 */
export class ConnectionLostError extends Error {
    override readonly name = 'ConnectionLostError';
    constructor(message = 'The AMQP connection was lost before the publish was confirmed', options?: ErrorOptions) {
        super(message, options);
    }
}

/** The AMQP reply code carried by an amqplib error, when there is one. */
export function amqpReplyCode(err: unknown): number | undefined {
    if (typeof err !== 'object' || err === null) return undefined;
    const code = (err as { code?: unknown }).code;
    return typeof code === 'number' ? code : undefined;
}
