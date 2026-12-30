/**
 * Which queues the server transport sends responses to.  Internal.
 *
 * The server publishes a response under its own broker account to the queue a request names, so
 * the name must be one a client can only have by owning it.
 */

/**
 * Names only the broker hands out: a server-named queue, which 1.x clients use, and RabbitMQ's
 * direct reply-to.  RabbitMQ refuses to let a client declare a name beginning with `amq.`.
 */
const BROKER_GENERATED = ['amq.gen-*', 'amq.rabbitmq.reply-to.*'];

/** What is wrong with an `allowedReplyQueues` option, or undefined. */
export function allowedReplyQueuesProblem(patterns: readonly string[] | undefined): string | undefined {
    const valid = patterns === undefined || (Array.isArray(patterns)
        && patterns.every((p: unknown) => typeof p === 'string' && p !== '' && !p.slice(0, -1).includes('*')));
    return valid ? undefined : 'Allowed reply queues must be queue names, or prefixes ending in *';
}

/** A test for `replyTo`.  No pattern can allow a queue that a server with `queuePrefix` consumes. */
export function createReplyQueuePolicy(
    queuePrefix: string,
    allowed: readonly string[] = [],
): (replyTo: string) => boolean {
    const serverQueues = `${queuePrefix}.requests.`;
    const patterns = [...BROKER_GENERATED, ...allowed];
    return (replyTo) => !replyTo.startsWith(serverQueues) && patterns.some((pattern) =>
        pattern.endsWith('*') ? replyTo.startsWith(pattern.slice(0, -1)) : replyTo === pattern);
}
