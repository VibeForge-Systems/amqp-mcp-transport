/**
 * The event-stream reader engine B relays through: events in order, whatever the chunking.
 */

import { sseData } from '../sse.js';

const encoder = new TextEncoder();

function stream(chunks: string[], onCancel?: () => void): ReadableStream<Uint8Array> {
    let i = 0;
    return new ReadableStream<Uint8Array>({
        pull(controller) {
            if (i < chunks.length) controller.enqueue(encoder.encode(chunks[i++]));
            else controller.close();
        },
        cancel() {
            onCancel?.();
        },
    });
}

async function all(s: ReadableStream<Uint8Array>): Promise<string[]> {
    const out: string[] = [];
    for await (const data of sseData(s)) out.push(data);
    return out;
}

describe('sseData', () => {
    it('yields each event\'s data in order, as the SDK frames it, and skips comment frames', async () => {
        const text = 'event: message\ndata: {"a":1}\n\n: keepalive\n\nevent: message\ndata: {"b":2}\n\n';
        await expect(all(stream([text]))).resolves.toEqual(['{"a":1}', '{"b":2}']);
    });

    it('is indifferent to chunk boundaries, including inside a multi-byte character and a CRLF', async () => {
        const text = 'data: {"s":"ü€"}\r\n\r\ndata: {"t":2}\r\n\r\n';
        const bytes = encoder.encode(text);
        // Split at every byte: the worst case for a decoder and a line splitter.
        const s = new ReadableStream<Uint8Array>({
            start(controller) {
                for (const b of bytes) controller.enqueue(new Uint8Array([b]));
                controller.close();
            },
        });
        await expect(all(s)).resolves.toEqual(['{"s":"ü€"}', '{"t":2}']);
    });

    it('joins several data lines with LF, accepts CR line ends, and keeps a final event with no blank line after it', async () => {
        await expect(all(stream(['data: a\rdata:b\r\r', 'data: last']))).resolves.toEqual(['a\nb', 'last']);
    });

    it('cancels the stream when the reader stops early', async () => {
        let cancelled = false;
        const s = stream(['data: 1\n\n', 'data: 2\n\n', 'data: 3\n\n'], () => {
            cancelled = true;
        });
        for await (const data of sseData(s)) {
            expect(data).toBe('1');
            break;
        }
        expect(cancelled).toBe(true);
    });
});
