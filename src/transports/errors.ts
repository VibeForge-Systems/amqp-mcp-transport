/**
 * Telling the errors a transport reports apart.
 *
 * Both transports report through one `onerror`, and the SDK forwards the same `Error` object to
 * the `onerror` of its `Client` or `Server`, along with errors of its own. The kind is a property
 * on that object rather than a class, so a driver error keeps its identity, `code` and stack.
 */

/**
 * - `connection`: the link to the broker failed, or the transport can no longer send or receive on
 *   it.  The text comes from the broker, the driver or this package, never from a message.
 * - `message`: one message or request was refused, dropped or not answered in time.  The
 *   connection is unaffected.  Any publisher can cause these, at any rate.
 */
export type AmqpErrorKind = 'connection' | 'message';

const KIND = 'amqpErrorKind';

/** The kind of an error a transport reported, or undefined for an error from elsewhere. */
export function getAmqpErrorKind(error: unknown): AmqpErrorKind | undefined {
    const kind = (error as { [KIND]?: unknown } | null | undefined)?.[KIND];
    return kind === 'connection' || kind === 'message' ? kind : undefined;
}

/** `error` as an `Error` marked with `kind`.  Not enumerable, so loggers print what they did before. */
export function markError(error: unknown, kind: AmqpErrorKind): Error {
    const resolved = error instanceof Error ? error : new Error(String(error));
    if (Object.isExtensible(resolved)) {
        Object.defineProperty(resolved, KIND, { value: kind, configurable: true, writable: true, enumerable: false });
    }
    return resolved;
}
