/**
 * An incremental `text/event-stream` reader for engine B's relay (spike finding R3): the
 * response body of a modern exchange that emitted related messages, or of a listen stream.
 *
 * It yields each event's `data`, in order, as soon as the event's terminating blank line
 * arrives, so a progress notification is relayed while the tool is still running. Comment
 * frames (keep-alives) and events without data are skipped. Field parsing follows the WHATWG
 * event-stream rules that matter here: lines end in LF, CRLF or CR; one space after the colon is
 * dropped; several `data` lines join with LF.
 */

/** The `data` of one event block, or `undefined` when it has none (a comment, or `event:` alone). */
function eventData(block: string): string | undefined {
    const data: string[] = [];
    for (const line of block.split('\n')) {
        if (line.startsWith(':')) continue;
        const colon = line.indexOf(':');
        const field = colon === -1 ? line : line.slice(0, colon);
        if (field !== 'data') continue;
        let value = colon === -1 ? '' : line.slice(colon + 1);
        if (value.startsWith(' ')) value = value.slice(1);
        data.push(value);
    }
    return data.length === 0 ? undefined : data.join('\n');
}

/**
 * Reads an event stream to its end, yielding each event's data. Stopping the iteration early
 * cancels the stream, which is how the bridge tells the engine it has stopped reading.
 */
export async function* sseData(stream: ReadableStream<Uint8Array>): AsyncGenerator<string> {
    const reader = stream.getReader();
    const decoder = new TextDecoder('utf-8');
    let pending = '';
    let finished = false;
    try {
        for (;;) {
            const { done, value } = await reader.read();
            let text = pending + (done ? decoder.decode() : decoder.decode(value, { stream: true }));
            // A trailing CR may be the first half of a CRLF: it waits for the next chunk.
            let held = '';
            if (!done && text.endsWith('\r')) {
                held = '\r';
                text = text.slice(0, -1);
            }
            const blocks = text.replace(/\r\n?/g, '\n').split('\n\n');
            pending = (blocks.pop() ?? '') + held;
            for (const block of blocks) {
                const data = eventData(block);
                if (data !== undefined) yield data;
            }
            if (done) {
                finished = true;
                // A stream that ends without a final blank line still delivers its last event.
                const data = pending.length > 0 ? eventData(pending) : undefined;
                if (data !== undefined) yield data;
                return;
            }
        }
    } finally {
        if (!finished) await reader.cancel().catch(() => undefined);
        reader.releaseLock();
    }
}
