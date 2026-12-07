/**
 * The pin catalogue against its sources, by structure rather than prose:
 * - pins.ts maps each pin to exactly the clauses docs/BINDING.md §13.3 lists for it;
 * - every pin has a `pin('Pn', …)` test at every level it declares, and at no other.
 */

import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { PINS, type PinLevel } from './pins.js';

const ROOT = process.cwd();
const DIR = join(ROOT, 'src', '__tests__', 'conformance');

/** BINDING §13.3 as `{ P1: ['S2'], … }`, read from the table rows `| clause(s) | pins |`. */
function bindingTable(): Map<string, Set<string>> {
    const doc = readFileSync(join(ROOT, 'docs', 'BINDING.md'), 'utf8');
    const start = doc.indexOf('### 13.3 Test pins');
    const end = doc.indexOf('\n## 14.', start);
    expect(start).toBeGreaterThan(-1);
    const table = new Map<string, Set<string>>();
    for (const line of doc.slice(start, end).split('\n')) {
        const m = /^\|\s*([^|]+?)\s*\|\s*(P\d+(?:\s*,\s*P\d+)*)\s*\|\s*$/.exec(line);
        if (!m) continue;
        const clauses = m[1]!.split(',').map((c) => c.trim());
        for (const p of m[2]!.split(',').map((x) => x.trim())) {
            const set = table.get(p) ?? new Set<string>();
            clauses.forEach((c) => set.add(c));
            table.set(p, set);
        }
    }
    return table;
}

function levelOf(file: string): PinLevel | undefined {
    if (file.endsWith('.pool.test.ts')) return 'pool';
    if (file.endsWith('.int.test.ts')) return 'integration';
    if (file.endsWith('.test.ts')) return 'unit';
    return undefined;
}

/** Which levels each pin has a `pin('Pn', …)` call at, across the conformance test files. */
function declaredTests(): Map<string, Set<PinLevel>> {
    const found = new Map<string, Set<PinLevel>>();
    for (const file of readdirSync(DIR)) {
        const level = levelOf(file);
        if (!level) continue;
        const source = readFileSync(join(DIR, file), 'utf8');
        for (const m of source.matchAll(/\bpin\(\s*'(P\d+)'/g)) {
            const set = found.get(m[1]!) ?? new Set<PinLevel>();
            set.add(level);
            found.set(m[1]!, set);
        }
    }
    return found;
}

describe('conformance pin catalogue', () => {
    it('lists P1 to P12, each once', () => {
        expect(PINS.map((p) => p.id)).toEqual(['P1', 'P2', 'P3', 'P4', 'P5', 'P6', 'P7', 'P8', 'P9', 'P10', 'P11', 'P12']);
    });

    it('maps each pin to exactly the clauses BINDING §13.3 lists for it', () => {
        const table = bindingTable();
        expect([...table.keys()].sort()).toEqual(PINS.map((p) => p.id).sort());
        for (const pin of PINS) {
            expect({ pin: pin.id, clauses: [...pin.clauses].sort() })
                .toEqual({ pin: pin.id, clauses: [...(table.get(pin.id) ?? [])].sort() });
        }
    });

    it('has a test for every pin at every level the pin declares, and at no other', () => {
        const tests = declaredTests();
        for (const pin of PINS) {
            expect({ pin: pin.id, levels: [...(tests.get(pin.id) ?? [])].sort() })
                .toEqual({ pin: pin.id, levels: [...pin.levels].sort() });
        }
    });

    it('puts P5, P6, P9 and P10 in the two-instance check', () => {
        for (const id of ['P5', 'P6', 'P9', 'P10']) {
            expect(PINS.find((p) => p.id === id)?.levels).toContain('pool');
        }
    });
});
