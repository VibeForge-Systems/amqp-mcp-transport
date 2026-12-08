/**
 * The HTTP request headers engine B must synthesise so that `createMcpHandler` serves an AMQP
 * exchange (spike finding R2; the SDK 2.1 changes recorded in decision 01M99A7FYR1MG2FKSRY1KCB7VR).
 *
 * These are Streamable HTTP binding rules, not this binding's (BINDING §5.2 defines no
 * `Mcp-Param-*` equivalent, and a server MUST NOT require one over AMQP). The bridge derives every
 * value from the body, which binding-core has already checked against the AMQP mirrors, so the
 * engine's own header checks always pass for a message the bridge dispatches.
 */

/** The `=?base64?…?=` sentinel: it carries any UTF-8 string and survives header-value trimming. */
const SENTINEL_PREFIX = '=?base64?';
const SENTINEL_SUFFIX = '?=';

/**
 * A header value that the SDK decodes back to `value` exactly. Always sentinel-encoded: a raw
 * value could hold non-Latin-1 characters (a `Headers` error), leading or trailing whitespace
 * (trimmed by the SDK as HTTP optional whitespace), or text that itself looks like a sentinel.
 */
export function sentinelEncode(value: string): string {
    return `${SENTINEL_PREFIX}${Buffer.from(value, 'utf8').toString('base64')}${SENTINEL_SUFFIX}`;
}

/**
 * The body field `Mcp-Name` mirrors, per method: SEP-2243's standard request headers, plus the
 * `tasks/*` rows SDK 2.1.0 added (SEP-2663). Off-table methods carry no `Mcp-Name`.
 */
const MCP_NAME_SOURCE: Readonly<Record<string, 'name' | 'uri' | 'taskId'>> = {
    'tools/call': 'name',
    'prompts/get': 'name',
    'resources/read': 'uri',
    'tasks/get': 'taskId',
    'tasks/update': 'taskId',
    'tasks/cancel': 'taskId',
};

/** The `Mcp-Name` value a request's body implies, or `undefined` when it implies none. */
export function mcpNameValue(method: string, params: Record<string, unknown> | undefined): string | undefined {
    const field = Object.hasOwn(MCP_NAME_SOURCE, method) ? MCP_NAME_SOURCE[method] : undefined;
    if (field === undefined) return undefined;
    const value = params?.[field];
    return typeof value === 'string' ? value : undefined;
}

/** One `x-mcp-header` declaration: the argument path it mirrors and the header suffix. */
export interface XMcpHeaderDeclaration {
    path: string[];
    header: string;
}

/**
 * The `x-mcp-header` declarations of a tool's JSON input schema, along the `properties`-only
 * chain the spec permits. A declaration anywhere else makes the tool invalid, and the SDK
 * rejects that tool itself; nothing is synthesised for it here.
 */
export function xMcpHeaderDeclarations(schema: unknown, path: string[] = [], out: XMcpHeaderDeclaration[] = []): XMcpHeaderDeclaration[] {
    if (schema === null || typeof schema !== 'object') return out;
    const properties = (schema as Record<string, unknown>)['properties'];
    if (properties === null || typeof properties !== 'object') return out;
    for (const [key, child] of Object.entries(properties as Record<string, unknown>)) {
        if (child === null || typeof child !== 'object') continue;
        const header = (child as Record<string, unknown>)['x-mcp-header'];
        if (typeof header === 'string' && header.length > 0) out.push({ path: [...path, key], header });
        xMcpHeaderDeclarations(child, [...path, key], out);
    }
    return out;
}

/**
 * An argument value as an `Mcp-Param-*` header carries it: strings as they are, booleans as
 * `true`/`false`, finite numbers in decimal. Anything else (absent, null, an object, an unsafe
 * integer) gets no header, which is also what the SDK expects for such a value.
 */
export function paramValueString(value: unknown): string | undefined {
    if (typeof value === 'string') return value;
    if (typeof value === 'boolean') return value ? 'true' : 'false';
    if (typeof value === 'number') {
        if (!Number.isFinite(value)) return undefined;
        if (Number.isInteger(value) && !Number.isSafeInteger(value)) return undefined;
        return String(value);
    }
    return undefined;
}

function valueAt(root: unknown, path: readonly string[]): unknown {
    let node = root;
    for (const key of path) {
        if (node === null || typeof node !== 'object') return undefined;
        node = (node as Record<string, unknown>)[key];
    }
    return node;
}

/**
 * The `Mcp-Param-{Name}` headers for one `tools/call`, from the tool's own input schema and the
 * call's arguments (approach (a) of the spike: the schema comes from the very server instance
 * that will serve the call, so it is never stale).
 */
export function mcpParamHeaders(inputSchema: unknown, args: unknown): Array<[name: string, value: string]> {
    const headers: Array<[string, string]> = [];
    for (const { path, header } of xMcpHeaderDeclarations(inputSchema)) {
        const value = paramValueString(valueAt(args, path));
        if (value !== undefined) headers.push([`Mcp-Param-${header}`, sentinelEncode(value)]);
    }
    return headers;
}
