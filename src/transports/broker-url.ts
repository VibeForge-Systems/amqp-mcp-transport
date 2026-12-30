/**
 * Checking, and keeping secret, the settings of the broker connection.  Internal, except
 * {@link redactAmqpUrl}, which the package index exports through amqp-utils.
 */

/**
 * What is wrong with a broker URL, or undefined.  The text never quotes the URL or any part of
 * it: a password with an unencoded reserved character is the usual reason one is rejected, and
 * without a scheme the "scheme" is the user name.
 */
export function brokerUrlProblem(amqpUrl: string): string | undefined {
    let url: URL;
    try {
        url = new URL(amqpUrl);
    } catch {
        return 'Invalid AMQP URL (percent-encode reserved characters in the user name and password)';
    }
    return ['amqp:', 'amqps:'].includes(url.protocol)
        ? undefined
        : 'Invalid AMQP URL scheme (expected amqp:// or amqps://)';
}

/**
 * True when an `@` follows the host.  The usual cause is a password holding an unencoded `/`, `?`
 * or `#`: the parser then reads the user name as the host and part of the password as the port,
 * and a socket error would quote both.
 */
export function mayMisreadCredentials(amqpUrl: string): boolean {
    const url = new URL(amqpUrl);
    return `${url.pathname}${url.search}${url.hash}`.includes('@');
}

/**
 * Replace the user name and password of every `amqp://` and `amqps://` URL in `text` with `***`,
 * leaving the scheme, host and path: `amqp://***@broker:5672/vhost`.  It also handles a password
 * whose reserved characters are not percent-encoded, which a URL parser misreads.  Pass the
 * configured URL as `knownUrl` to have it redacted even when it contains white space.
 */
export function redactAmqpUrl(text: string, knownUrl?: string): string {
    const known = knownUrl ? text.split(knownUrl).join(redactUserinfo(knownUrl)) : text;
    // Working word by word keeps this linear in the length of `text`.
    return known.split(/(\s)/).map((word) => (/amqps?:\/\//i.test(word) ? redactUserinfo(word) : word)).join('');
}

// Everything between the first scheme and the last '@'.  Without an '@' there is no userinfo.
function redactUserinfo(url: string): string {
    const at = url.lastIndexOf('@');
    const scheme = /amqps?:\/\//i.exec(url);
    const start = scheme ? scheme.index + scheme[0].length : 0;
    return at < start ? url : `${url.slice(0, start)}***${url.slice(at)}`;
}

export const INVALID_CONNECT_TIMEOUT = 'Connect timeout must be an integer from 0 (no timeout) to 2147483647 ms';

/** A socket timeout Node accepts: a 32-bit integer number of milliseconds, 0 for none. */
export function isValidConnectTimeout(value: number | undefined): boolean {
    return value === undefined || (Number.isInteger(value) && value >= 0 && value <= 2_147_483_647);
}
