/**
 * A Node module-customisation hook that runs this repository's TypeScript sources directly, so a
 * test can start a child process (a conformance server instance) without a build step.
 *
 * - resolve: a relative `./x.js` import that does not exist on disk resolves to `./x.ts`, the
 *   convention the sources follow for NodeNext-style imports.
 * - load: a `.ts` file is transpiled with the repository's own TypeScript (transpileModule: no
 *   type check; `npm run typecheck` does that) to an ES module.
 *
 * Registered by ts-register.mjs: `node --import ./src/__tests__/support/ts-register.mjs file.ts`.
 * Test support only: it is never built or published.
 */

import { existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';

export async function resolve(specifier, context, nextResolve) {
    if ((specifier.startsWith('./') || specifier.startsWith('../')) && specifier.endsWith('.js') && context.parentURL?.startsWith('file:')) {
        const asJs = new URL(specifier, context.parentURL);
        if (!existsSync(fileURLToPath(asJs))) {
            const asTs = new URL(specifier.slice(0, -3) + '.ts', context.parentURL);
            if (existsSync(fileURLToPath(asTs))) return { url: asTs.href, shortCircuit: true };
        }
    }
    return nextResolve(specifier, context);
}

export async function load(url, context, nextLoad) {
    if (url.startsWith('file:') && url.endsWith('.ts')) {
        const source = readFileSync(fileURLToPath(url), 'utf8');
        const { outputText } = ts.transpileModule(source, {
            fileName: fileURLToPath(url),
            compilerOptions: {
                module: ts.ModuleKind.ESNext,
                target: ts.ScriptTarget.ES2022,
                sourceMap: false,
                inlineSourceMap: true,
                inlineSources: true,
            },
        });
        return { format: 'module', source: outputText, shortCircuit: true };
    }
    return nextLoad(url, context);
}
