export interface ObzivConfig {
    apiKey?: string;
    baseUrl?: string;
    serviceName?: string;
    environment?: string;
    batchSize?: number;
    flushIntervalMs?: number;
    /** Automatically wrap global fetch & capture uncaught errors (default: true). */
    autoInstrument?: boolean;
    /** Automatically trace outbound external fetch() calls (default: true when autoInstrument is true). */
    captureExternalHttp?: boolean;
    /** Automatically capture uncaught exceptions & unhandled rejections in Node (default: true). */
    captureErrors?: boolean;
    /** Skip non-error DB spans faster than this threshold in ms (default: 0). */
    dbMinDurationMs?: number;
}
export interface SpanPayload {
    span_id: string;
    parent_span_id?: string;
    name: string;
    kind: string;
    start_time: string;
    end_time?: string;
    duration_ms?: number;
    status_code: 'OK' | 'ERROR';
    error_message?: string;
    model?: string;
    provider?: string;
    prompt_tokens?: number;
    completion_tokens?: number;
    total_tokens?: number;
    cost_usd?: number;
    vector_db?: string;
    query_text?: string;
    retrieved_docs_count?: number;
    file_path?: string;
    line_number?: number;
    function_name?: string;
    attributes?: Record<string, any>;
    input_payload?: any;
    output_payload?: any;
}
export declare class ObzivClient {
    private config;
    private queue;
    private flushTimer;
    private pendingRequests;
    private lastIngestErrorAt;
    private reportIngestError;
    constructor(config: ObzivConfig);
    private trackRequest;
    getBaseUrl(): string;
    getDbMinDurationMs(): number;
    recordSpan(traceId: string, span: SpanPayload): void;
    flush(): Promise<void>;
    recordLog(entry: {
        level: 'DEBUG' | 'INFO' | 'WARN' | 'ERROR' | 'FATAL' | string;
        message: string;
        logger?: string;
        traceId?: string;
        spanId?: string;
        filePath?: string;
        lineNumber?: number;
        functionName?: string;
        attributes?: Record<string, any>;
    }): Promise<void>;
    recordMetric(point: {
        name: string;
        value: number;
        unit?: string;
        type?: 'gauge' | 'counter' | 'histogram';
        attributes?: Record<string, any>;
    }): Promise<void>;
}
export declare function getActiveTraceContext(): {
    traceId: string;
    spanId: string;
} | undefined;
export declare function enterTraceContext(traceId: string, spanId: string): void;
export declare function runWithTraceContext<T>(traceId: string, spanId: string, fn: () => T): T;
export declare function init(config?: ObzivConfig): ObzivClient;
export declare function getClient(): ObzivClient | null;
export declare function flush(): Promise<void>;
export declare function observe<T extends (...args: any[]) => any>(fn: T, options?: {
    name?: string;
    kind?: string;
    model?: string;
    provider?: string;
}): T;
/**
 * Wrap OpenAI client in Node.js / TypeScript.
 */
export declare function wrapOpenAI<T extends {
    chat?: {
        completions?: {
            create: Function;
        };
    };
}>(client: T): T;
/**
 * Wrap Anthropic client in Node.js / TypeScript.
 */
export declare function wrapAnthropic<T extends {
    messages?: {
        create: Function;
    };
}>(client: T): T;
/**
 * LangChain.js callback handler creator.
 */
export declare function createLangChainCallback(traceId?: string): {
    handleLLMStart: (llm: any, _prompts: string[], runId: string, _parentRunId?: string) => void;
    handleLLMEnd: (output: any, runId: string) => void;
    handleLLMError: (err: any, runId: string) => void;
};
export interface ExpressMiddlewareOptions {
    serviceName?: string;
    environment?: string;
    ignorePaths?: string[];
    /** Capture sanitized JSON/text HTTP request and response payloads (default: true). */
    capturePayloads?: boolean;
}
export declare function sanitizePayload(value: any, maxChars?: number, seen?: WeakSet<object>, depth?: number): any;
/**
 * Express & Connect HTTP middleware for zero-configuration request tracing.
 */
export declare function obzivMiddleware(options?: ExpressMiddlewareOptions): (req: any, res: any, next: any) => any;
export declare const obzivExpressMiddleware: typeof obzivMiddleware;
/**
 * Express error-handling middleware: register AFTER your routes so unhandled
 * route errors attach stack traces & file/line metadata to the active HTTP span.
 */
export declare function obzivExpressErrorHandler(): (err: any, req: any, _res: any, next: any) => any;
/**
 * Fastify plugin for zero-configuration HTTP request tracing with AsyncLocalStorage propagation.
 */
export declare function obzivFastify(fastify: any, options: any, done: Function): void;
/**
 * Next.js App Router and Pages Router Route Handler wrapper with full trace context propagation.
 */
export declare function withObziv<T extends (...args: any[]) => any>(handler: T, options?: ExpressMiddlewareOptions): T;
/**
 * Koa middleware for request tracing with AsyncLocalStorage trace propagation.
 */
export declare function obzivKoa(options?: ExpressMiddlewareOptions): (ctx: any, next: () => Promise<any>) => Promise<any>;
/**
 * Hono middleware for request tracing on Edge, Cloudflare, Node, Deno, Bun with trace propagation.
 */
export declare function obzivHono(options?: ExpressMiddlewareOptions): (c: any, next: () => Promise<void>) => Promise<void>;
/**
 * NestJS Middleware integration (supports Express and Fastify adapters).
 */
export declare class ObzivNestMiddleware {
    private middleware;
    constructor(options?: ExpressMiddlewareOptions);
    use(req: any, res: any, next: () => void): void;
}
/**
 * Top-level structured log and custom metric helpers.
 */
export declare function recordLog(level: string, message: string, attributes?: Record<string, any>, traceId?: string): Promise<void>;
export declare function recordMetric(name: string, value: number, options?: {
    unit?: string;
    type?: 'gauge' | 'counter' | 'histogram';
    attributes?: Record<string, any>;
}): Promise<void>;
export declare function createObzivLogger(loggerName?: string): {
    debug: (message: string, attributes?: Record<string, any>, traceId?: string) => Promise<void> | undefined;
    info: (message: string, attributes?: Record<string, any>, traceId?: string) => Promise<void> | undefined;
    warn: (message: string, attributes?: Record<string, any>, traceId?: string) => Promise<void> | undefined;
    error: (message: string, attributes?: Record<string, any>, traceId?: string) => Promise<void> | undefined;
};
/**
 * Wraps a Google Gemini client (`@google/genai` or `@google/generative-ai`)
 * to automatically trace LLM calls, embeddings, and token usage.
 */
export declare function wrapGemini<T extends Record<string, any>>(client: T): T;
/**
 * Wraps Vercel AI SDK (`ai`) generation functions (`generateText`, `generateObject`, `streamText`)
 * to record LLM latency, provider/model metadata, token usage, and failures.
 */
export declare function wrapVercelAI<T extends (...args: any[]) => Promise<any>>(aiFn: T, defaultName?: string): T;
/**
 * Next.js App Router `instrumentation.ts` helper for `register()` and `onRequestError()`.
 */
export declare function registerNextInstrumentation(config: ObzivConfig): {
    client: ObzivClient;
    onRequestError: (err: {
        message?: string;
        digest?: string;
        stack?: string;
    }, request: {
        path?: string;
        method?: string;
        headers?: Record<string, string | string[] | undefined>;
    }, context: {
        routerKind?: string;
        routePath?: string;
        routeType?: string;
    }) => Promise<void>;
};
/**
 * Capture an arbitrary runtime or React ErrorBoundary exception with source metadata.
 */
export declare function captureException(error: unknown, context?: Record<string, any>): void;
/**
 * Browser / React RUM & Error Tracking initializer.
 * Automatically captures uncaught window errors, unhandled promise rejections, and page load latency.
 */
export declare function initBrowser(config: ObzivConfig): ObzivClient;
/**
 * Automatically wrap `globalThis.fetch` so every outbound external API call emits
 * a rich `external` span with status code, latency, error details, and X-Trace-ID propagation.
 */
export declare function instrumentFetch(): boolean;
/**
 * Wrap any standalone cron job, queue consumer (BullMQ/Agenda), or CLI script in a
 * parent Worker trace so all nested DB queries, fetch() calls, and LLM calls group cleanly.
 */
export declare function observeJob<T>(name: string, fn: () => Promise<T> | T, attributes?: Record<string, any>): Promise<T>;
/**
 * Universal helper to trace any database, cache, or vector query (Drizzle, Knex, TypeORM, Kysely, custom).
 */
export declare function traceDbQuery<T>(dbSystem: string, statementOrOperation: string, fn: () => Promise<T> | T, opts?: {
    table?: string;
    operation?: string;
    dbName?: string;
    orm?: string;
    attributes?: Record<string, any>;
}): Promise<T>;
/**
 * Universal helper to trace any custom outbound external service/gRPC/RPC call.
 */
export declare function traceExternalCall<T>(method: string, url: string, fn: () => Promise<T> | T, attributes?: Record<string, any>): Promise<T>;
/**
 * 1-line Prisma ORM instrumentation (supports both Prisma v5+ `$extends` and v4 `$use`).
 */
export declare function instrumentPrisma<T extends Record<string, any>>(prisma: T): T;
/**
 * 1-line `pg` (node-postgres) Pool or Client instrumentation.
 */
export declare function instrumentPg<T extends {
    query: Function;
}>(pgClientOrPool: T): T;
/**
 * 1-line `mysql2` Promise Pool or Connection instrumentation.
 */
export declare function instrumentMysql<T extends {
    query?: Function;
    execute?: Function;
}>(mysqlClient: T): T;
/**
 * 1-line Mongoose (MongoDB) instrumentation via global schema plugin.
 */
export declare function instrumentMongoose<T extends {
    plugin?: Function;
}>(mongoose: T): T;
/**
 * 1-line Redis (`ioredis` or `node-redis`) instrumentation.
 */
export declare function instrumentRedis<T extends Record<string, any>>(redisClient: T): T;
