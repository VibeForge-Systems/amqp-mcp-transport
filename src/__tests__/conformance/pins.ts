/**
 * The conformance pins P1–P12: plan §8, carried by the BINDING §13.3 clauses.
 *
 * Each pin is one named test, or a few, at each level it lists:
 *   unit         *.test.ts in this directory, against binding-core (no broker)
 *   integration  *.int.test.ts, one server instance on a real RabbitMQ 4.x
 *   pool         *.pool.test.ts, two server instances on one broker: the merge bar's
 *                two-instance check (P5, P6, P9 and P10 need it; P1 has a pool case too)
 *
 * catalogue.test.ts checks this table against docs/BINDING.md §13.3 and checks that every pin
 * has a test at every level it lists, so neither can drift without failing.
 */

export type PinId = 'P1' | 'P2' | 'P3' | 'P4' | 'P5' | 'P6' | 'P7' | 'P8' | 'P9' | 'P10' | 'P11' | 'P12';
export type PinLevel = 'unit' | 'integration' | 'pool';

export interface Pin {
    id: PinId;
    /** The invariant, as plan §8 states it. */
    invariant: string;
    /** The BINDING §13 clauses (or section) that carry it, as §13.3's table lists them. */
    clauses: readonly string[];
    levels: readonly PinLevel[];
}

export const PINS: readonly Pin[] = [
    {
        id: 'P1',
        invariant: 'Two clients, concurrent tools/call with id: 1, on one instance and across two instances; each receives exactly one response at its own reply address',
        clauses: ['S2'],
        levels: ['unit', 'integration', 'pool'],
    },
    {
        id: 'P2',
        invariant: 'The body is byte-identical end to end; no id appears on the wire that the client did not send (I1)',
        clauses: ['C1'],
        levels: ['unit'],
    },
    {
        id: 'P3',
        invariant: 'correlation_id equals the request message_id exactly; no response is published without it (I2)',
        clauses: ['S2'],
        levels: ['unit'],
    },
    {
        id: 'P4',
        invariant: 'Progress and log messages for request R reach only R\'s reply address; no log message without logLevel (I3)',
        clauses: ['S2'],
        levels: ['unit', 'integration'],
    },
    {
        id: 'P5',
        invariant: 'Two instances on one {svc}: each request is answered exactly once',
        clauses: ['S1'],
        levels: ['pool'],
    },
    {
        id: 'P6',
        invariant: 'Listen: the acknowledgement is first; a change event published on instance S2 reaches a stream held by S1; a returned reply ends the stream; maxListenMs ends it with complete (I8)',
        clauses: ['S5', 'S6'],
        levels: ['pool'],
    },
    {
        id: 'P7',
        invariant: 'A cancel from principal A never aborts principal B\'s exchange with the same body id; the mcp-request-message-id path hits; the body-id fallback hits for the same principal only',
        clauses: ['S4'],
        levels: ['unit'],
    },
    {
        id: 'P8',
        invariant: 'A header/body mismatch on any mirrored field is answered -32020 and dead-lettered, never dispatched (I6)',
        clauses: ['S3'],
        levels: ['unit'],
    },
    {
        id: 'P9',
        invariant: 'A redelivered non-idempotent tools/call is refused; a redelivered readOnlyHint call re-executes',
        clauses: ['S7'],
        levels: ['pool'],
    },
    {
        id: 'P10',
        invariant: 'An MRTR retry served by a different instance verifies requestState; a per-instance key fails this test',
        clauses: ['S8'],
        levels: ['pool'],
    },
    {
        id: 'P11',
        invariant: 'A request past its deadline is not dispatched; an unaddressable invalid message is dead-lettered with a reason',
        clauses: ['S7'],
        levels: ['unit', 'integration'],
    },
    {
        id: 'P12',
        invariant: 'Legacy era: a v1 client (correlationId on request, initialize first) passes a smoke flow unchanged',
        clauses: ['§11'],
        levels: ['integration'],
    },
];

export function pinById(id: PinId): Pin {
    const pin = PINS.find((p) => p.id === id);
    if (!pin) throw new Error(`Unknown pin ${id}`);
    return pin;
}
