"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.ObzivNestMiddleware = exports.obzivExpressMiddleware = exports.ObzivClient = void 0;
exports.getActiveTraceContext = getActiveTraceContext;
exports.enterTraceContext = enterTraceContext;
exports.runWithTraceContext = runWithTraceContext;
exports.init = init;
exports.getClient = getClient;
exports.flush = flush;
exports.observe = observe;
exports.wrapOpenAI = wrapOpenAI;
exports.wrapAnthropic = wrapAnthropic;
exports.createLangChainCallback = createLangChainCallback;
exports.sanitizePayload = sanitizePayload;
exports.obzivMiddleware = obzivMiddleware;
exports.obzivExpressErrorHandler = obzivExpressErrorHandler;
exports.obzivFastify = obzivFastify;
exports.withObziv = withObziv;
exports.obzivKoa = obzivKoa;
exports.obzivHono = obzivHono;
exports.recordLog = recordLog;
exports.recordMetric = recordMetric;
exports.createObzivLogger = createObzivLogger;
exports.wrapGemini = wrapGemini;
exports.wrapVercelAI = wrapVercelAI;
exports.registerNextInstrumentation = registerNextInstrumentation;
exports.captureException = captureException;
exports.initBrowser = initBrowser;
exports.instrumentFetch = instrumentFetch;
exports.observeJob = observeJob;
exports.traceDbQuery = traceDbQuery;
exports.traceExternalCall = traceExternalCall;
exports.instrumentPrisma = instrumentPrisma;
exports.instrumentPg = instrumentPg;
exports.instrumentMysql = instrumentMysql;
exports.instrumentMongoose = instrumentMongoose;
exports.instrumentRedis = instrumentRedis;
const CODE_CONTEXT_FILE_CACHE = new Map();
const CODE_CONTEXT_SECRET_RE = /(obz_live_[A-Za-z0-9_\-]{12,}|sk-[A-Za-z0-9_\-]{16,}|gh[pousr]_[A-Za-z0-9]{16,}|Bearer\s+[A-Za-z0-9._~+/=-]{12,})/gi;
function extractLocalCodeContext(filePath, lineNumber, radius = 5) {
    if (!filePath || !lineNumber || lineNumber < 1)
        return null;
    if (typeof window !== 'undefined' || typeof process === 'undefined')
        return null;
    try {
        const norm = String(filePath).replace(/\\/g, '/');
        if (norm.includes('node_modules') ||
            norm.includes('node:internal') ||
            norm.startsWith('node:') ||
            norm.includes('/obziv-sdk-js/')) {
            return null;
        }
        const getBuiltin = typeof process.getBuiltinModule === 'function'
            ? process.getBuiltinModule.bind(process)
            : undefined;
        const req = typeof require === 'function'
            ? require
            : typeof globalThis.require === 'function'
                ? globalThis.require
                : undefined;
        const fs = getBuiltin ? getBuiltin('node:fs') : req ? req('fs') : null;
        const pathMod = getBuiltin ? getBuiltin('node:path') : req ? req('path') : null;
        if (!fs || typeof fs.readFileSync !== 'function')
            return null;
        let resolved = filePath;
        if (pathMod && typeof pathMod.isAbsolute === 'function' && !pathMod.isAbsolute(resolved)) {
            const cwd = typeof process.cwd === 'function' ? process.cwd() : '';
            resolved = cwd ? pathMod.resolve(cwd, resolved) : resolved;
        }
        let allLines = CODE_CONTEXT_FILE_CACHE.get(resolved);
        if (allLines === undefined) {
            if (CODE_CONTEXT_FILE_CACHE.size >= 120) {
                const firstKey = CODE_CONTEXT_FILE_CACHE.keys().next().value;
                if (firstKey)
                    CODE_CONTEXT_FILE_CACHE.delete(firstKey);
            }
            try {
                const raw = fs.readFileSync(resolved, 'utf8');
                allLines = String(raw).split(/\r?\n/);
            }
            catch {
                allLines = null;
            }
            CODE_CONTEXT_FILE_CACHE.set(resolved, allLines);
        }
        if (!allLines || lineNumber > allLines.length)
            return null;
        const startLine = Math.max(1, lineNumber - radius);
        const endLine = Math.min(allLines.length, lineNumber + radius);
        const lines = [];
        for (let ln = startLine; ln <= endLine; ln++) {
            let text = allLines[ln - 1] ?? '';
            if (text.length > 240)
                text = text.slice(0, 240) + '…';
            text = text.replace(CODE_CONTEXT_SECRET_RE, '***REDACTED***');
            lines.push({ line_number: ln, content: text, is_target: ln === lineNumber });
        }
        return { start_line: startLine, end_line: endLine, target_line: lineNumber, lines };
    }
    catch {
        return null;
    }
}
class ObzivClient {
    config;
    queue = [];
    flushTimer = null;
    pendingRequests = new Set();
    lastIngestErrorAt = 0;
    reportIngestError(status, rawBody) {
        const now = Date.now();
        if (now - this.lastIngestErrorAt < 60_000)
            return;
        this.lastIngestErrorAt = now;
        let detail = (rawBody || '').trim();
        try {
            const parsed = JSON.parse(detail);
            if (parsed && typeof parsed.message === 'string' && parsed.message) {
                detail = parsed.message;
            }
        }
        catch {
            // Non-JSON response body
        }
        const msg = detail ? detail.slice(0, 320) : `HTTP ${status}`;
        if (typeof console !== 'undefined' && typeof console.error === 'function') {
            console.error(`[Obziv] Telemetry rejected (HTTP ${status}): ${msg}`);
        }
    }
    constructor(config) {
        const env = typeof process !== 'undefined' && process?.env ? process.env : {};
        const envIngestUrl = env.OBZIV_INGEST_URL || undefined;
        const envApiKey = env.OBZIV_API_KEY || '';
        const envServiceName = env.OBZIV_SERVICE_NAME || 'default-service';
        const envEnvironment = env.OBZIV_ENVIRONMENT || 'production';
        this.config = {
            apiKey: envApiKey,
            baseUrl: envIngestUrl || 'https://ingest.obziv.com',
            serviceName: envServiceName,
            environment: envEnvironment,
            batchSize: 20,
            flushIntervalMs: 2000,
            ...config,
        };
        if (!this.config.apiKey) {
            this.config.apiKey = envApiKey;
        }
        if (!this.config.baseUrl) {
            this.config.baseUrl = envIngestUrl || 'https://ingest.obziv.com';
        }
        if (typeof window === 'undefined' && typeof process !== 'undefined') {
            process.on('beforeExit', () => {
                void this.flush();
            });
        }
    }
    trackRequest(promise) {
        this.pendingRequests.add(promise);
        promise.finally(() => {
            this.pendingRequests.delete(promise);
        });
        return promise;
    }
    getBaseUrl() {
        return (this.config.baseUrl || '').replace(/\/$/, '');
    }
    getDbMinDurationMs() {
        return Number(this.config.dbMinDurationMs || 0);
    }
    recordSpan(traceId, span) {
        if (span.file_path && span.line_number && (!span.attributes || !span.attributes['code.context'])) {
            const ctx = extractLocalCodeContext(span.file_path, span.line_number);
            if (ctx) {
                span.attributes = { ...(span.attributes || {}), 'code.context': ctx };
            }
        }
        if (this.queue.length >= 5000) {
            this.queue.shift();
        }
        this.queue.push({ traceId, span });
        if (this.queue.length >= (this.config.batchSize || 20)) {
            this.flush();
        }
        else if (!this.flushTimer) {
            this.flushTimer = setTimeout(() => this.flush(), this.config.flushIntervalMs || 2000);
            if (typeof this.flushTimer?.unref === 'function') {
                this.flushTimer.unref();
            }
        }
    }
    async flush() {
        if (this.flushTimer) {
            clearTimeout(this.flushTimer);
            this.flushTimer = null;
        }
        if (this.queue.length > 0) {
            const batches = {};
            const items = [...this.queue];
            this.queue = [];
            items.forEach(({ traceId, span }) => {
                if (!batches[traceId])
                    batches[traceId] = [];
                batches[traceId].push(span);
            });
            const headers = {
                'Content-Type': 'application/json',
                Authorization: `Bearer ${this.config.apiKey || ''}`,
                'X-API-Key': this.config.apiKey || '',
            };
            for (const [traceId, spans] of Object.entries(batches)) {
                const primarySpan = spans.find((s) => s.kind === 'http' && !s.parent_span_id) ||
                    spans.find((s) => !s.parent_span_id) ||
                    spans.find((s) => s.kind === 'http') ||
                    spans[0];
                const payload = {
                    trace_id: traceId,
                    name: primarySpan?.name || 'trace',
                    service_name: this.config.serviceName,
                    environment: this.config.environment,
                    spans,
                };
                try {
                    const resp = await fetch(`${(this.config.baseUrl || '').replace(/\/$/, '')}/api/v1/telemetry/ingest`, {
                        method: 'POST',
                        headers,
                        body: JSON.stringify(payload),
                    });
                    if (resp && !resp.ok) {
                        const errText = await resp.text().catch(() => '');
                        this.reportIngestError(resp.status, errText);
                    }
                }
                catch {
                    // Handled cleanly in background telemetry sender
                }
            }
        }
        if (this.pendingRequests.size > 0) {
            await Promise.allSettled([...this.pendingRequests]);
        }
    }
    async recordLog(entry) {
        if (!this.config.apiKey)
            return;
        const headers = {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${this.config.apiKey}`,
            'X-API-Key': this.config.apiKey,
        };
        const activeCtx = getActiveTraceContext();
        const payload = {
            service_name: this.config.serviceName,
            environment: this.config.environment,
            logs: [
                {
                    timestamp: new Date().toISOString(),
                    level: (entry.level || 'INFO').toUpperCase(),
                    message: entry.message,
                    logger: entry.logger,
                    trace_id: entry.traceId || activeCtx?.traceId,
                    span_id: entry.spanId || activeCtx?.spanId,
                    file_path: entry.filePath,
                    line_number: entry.lineNumber,
                    function_name: entry.functionName,
                    attributes: entry.attributes || {},
                },
            ],
        };
        const reqPromise = (async () => {
            try {
                const resp = await fetch(`${(this.config.baseUrl || '').replace(/\/$/, '')}/api/v1/telemetry/logs`, {
                    method: 'POST',
                    headers,
                    body: JSON.stringify(payload),
                });
                if (resp && !resp.ok) {
                    const errText = await resp.text().catch(() => '');
                    this.reportIngestError(resp.status, errText);
                }
            }
            catch {
                // Non-blocking background log delivery
            }
        })();
        return this.trackRequest(reqPromise);
    }
    async recordMetric(point) {
        if (!this.config.apiKey || !point.name)
            return;
        const headers = {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${this.config.apiKey}`,
            'X-API-Key': this.config.apiKey,
        };
        const payload = {
            service_name: this.config.serviceName,
            environment: this.config.environment,
            metrics: [
                {
                    timestamp: new Date().toISOString(),
                    name: point.name,
                    value: point.value,
                    unit: point.unit || '',
                    type: point.type || 'gauge',
                    attributes: point.attributes || {},
                },
            ],
        };
        const reqPromise = (async () => {
            try {
                const resp = await fetch(`${(this.config.baseUrl || '').replace(/\/$/, '')}/api/v1/telemetry/metrics`, {
                    method: 'POST',
                    headers,
                    body: JSON.stringify(payload),
                });
                if (resp && !resp.ok) {
                    const errText = await resp.text().catch(() => '');
                    this.reportIngestError(resp.status, errText);
                }
            }
            catch {
                // Non-blocking background metric delivery
            }
        })();
        return this.trackRequest(reqPromise);
    }
}
exports.ObzivClient = ObzivClient;
let globalClient = null;
let traceContextStorage = null;
let fallbackTraceContext = undefined;
let fetchInstrumented = false;
let nodeErrorsInstrumented = false;
function ensureAsyncLocalStorage() {
    if (traceContextStorage)
        return traceContextStorage;
    try {
        const getBuiltin = (typeof process !== 'undefined' && process.getBuiltinModule)
            ? process.getBuiltinModule.bind(process)
            : undefined;
        if (getBuiltin) {
            const asyncHooks = getBuiltin('node:async_hooks');
            if (asyncHooks?.AsyncLocalStorage) {
                traceContextStorage = new asyncHooks.AsyncLocalStorage();
                return traceContextStorage;
            }
        }
        const req = typeof require === 'function'
            ? require
            : typeof globalThis.require === 'function'
                ? globalThis.require
                : undefined;
        if (req) {
            const asyncHooks = req('async_hooks');
            if (asyncHooks?.AsyncLocalStorage) {
                traceContextStorage = new asyncHooks.AsyncLocalStorage();
            }
        }
    }
    catch {
        // Edge / browser runtimes fall back cleanly
    }
    return traceContextStorage;
}
function getActiveTraceContext() {
    const als = ensureAsyncLocalStorage();
    return als ? als.getStore() : fallbackTraceContext;
}
function enterTraceContext(traceId, spanId) {
    const als = ensureAsyncLocalStorage();
    if (als && typeof als.enterWith === 'function') {
        als.enterWith({ traceId, spanId });
    }
    else {
        fallbackTraceContext = { traceId, spanId };
    }
}
function runWithTraceContext(traceId, spanId, fn) {
    const als = ensureAsyncLocalStorage();
    if (als) {
        return als.run({ traceId, spanId }, fn);
    }
    const prev = fallbackTraceContext;
    fallbackTraceContext = { traceId, spanId };
    try {
        return fn();
    }
    finally {
        fallbackTraceContext = prev;
    }
}
function init(config = {}) {
    globalClient = new ObzivClient(config);
    const auto = config.autoInstrument !== false;
    if (auto && config.captureExternalHttp !== false) {
        instrumentFetch();
    }
    if (auto && config.captureErrors !== false && typeof window === 'undefined' && typeof process !== 'undefined' && !nodeErrorsInstrumented) {
        nodeErrorsInstrumented = true;
        process.on('unhandledRejection', (reason) => {
            captureException(reason instanceof Error ? reason : new Error(String(reason)), { 'error.mechanism': 'unhandledRejection' });
        });
    }
    return globalClient;
}
function getClient() {
    return globalClient;
}
function flush() {
    return globalClient ? globalClient.flush() : Promise.resolve();
}
function extractStackLocation(err) {
    const stack = typeof err?.stack === 'string' ? err.stack : '';
    const cwd = typeof process !== 'undefined' && typeof process.cwd === 'function' ? process.cwd().replace(/\\/g, '/').replace(/\/$/, '') : '';
    for (const rawLine of stack.split('\n').slice(1)) {
        const line = rawLine.trim();
        if (!line ||
            line.includes('node_modules') ||
            line.includes('node:internal') ||
            line.includes('node:') ||
            line.includes('<anonymous>') ||
            line.includes('eval at ') ||
            line.includes('/obziv-sdk-js/') ||
            line.includes('/obziv/dist/') ||
            line.includes('/obziv/src/')) {
            continue;
        }
        const namedMatch = line.match(/^at\s+(?:async\s+)?([^\s(]+)\s+\((.+):(\d+):\d+\)$/);
        const bareMatch = line.match(/^at\s+(.+):(\d+):\d+$/);
        const fnName = namedMatch ? namedMatch[1] : undefined;
        let filePath = namedMatch ? namedMatch[2] : bareMatch ? bareMatch[1] : undefined;
        const lineNum = namedMatch ? Number(namedMatch[3]) : bareMatch ? Number(bareMatch[2]) : undefined;
        if (filePath && lineNum) {
            filePath = filePath.replace(/^file:\/\//, '').replace(/\\/g, '/');
            if (cwd && filePath.startsWith(cwd + '/')) {
                filePath = filePath.slice(cwd.length + 1);
            }
            return { file_path: filePath, line_number: lineNum, ...(fnName ? { function_name: fnName } : {}) };
        }
    }
    return {};
}
function observe(fn, options) {
    const wrapped = (async (...args) => {
        const start = Date.now();
        const activeCtx = getActiveTraceContext();
        const traceId = activeCtx?.traceId || `tr_${Math.random().toString(36).substring(2, 12)}`;
        const spanId = `sp_${Math.random().toString(36).substring(2, 10)}`;
        const fnName = options?.name || fn.name || 'anonymous';
        return await runWithTraceContext(traceId, spanId, async () => {
            try {
                const result = await fn(...args);
                const duration = Date.now() - start;
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    parent_span_id: activeCtx?.spanId,
                    name: fnName,
                    kind: options?.kind || 'internal',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'OK',
                    function_name: fnName,
                    model: options?.model,
                    provider: options?.provider,
                });
                return result;
            }
            catch (err) {
                const duration = Date.now() - start;
                const loc = extractStackLocation(err);
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    parent_span_id: activeCtx?.spanId,
                    name: fnName,
                    kind: options?.kind || 'internal',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'ERROR',
                    error_message: err?.message || String(err),
                    function_name: fnName,
                    ...loc,
                });
                throw err;
            }
        });
    });
    return wrapped;
}
/**
 * Wrap OpenAI client in Node.js / TypeScript.
 */
function wrapOpenAI(client) {
    if (client?.chat?.completions?.create) {
        const originalCreate = client.chat.completions.create.bind(client.chat.completions);
        client.chat.completions.create = async (...args) => {
            const params = args[0] || {};
            const model = params.model || 'unknown-model';
            const start = Date.now();
            const loc = extractStackLocation(new Error());
            const activeCtx = getActiveTraceContext();
            const traceId = activeCtx?.traceId || `trc_ai_${Math.random().toString(36).substring(2, 10)}`;
            const spanId = `spn_ai_${Math.random().toString(36).substring(2, 8)}`;
            try {
                const response = await originalCreate(...args);
                const duration = Date.now() - start;
                const usage = response?.usage;
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    parent_span_id: activeCtx?.spanId,
                    name: `openai.chat.completions (${model})`,
                    kind: 'llm',
                    provider: 'openai',
                    model,
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'OK',
                    ...loc,
                    prompt_tokens: usage?.prompt_tokens,
                    completion_tokens: usage?.completion_tokens,
                    total_tokens: usage?.total_tokens,
                });
                return response;
            }
            catch (err) {
                const duration = Date.now() - start;
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    parent_span_id: activeCtx?.spanId,
                    name: `openai.chat.completions (${model})`,
                    kind: 'llm',
                    provider: 'openai',
                    model,
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'ERROR',
                    error_message: err?.message || String(err),
                    ...loc,
                });
                throw err;
            }
        };
    }
    return client;
}
/**
 * Wrap Anthropic client in Node.js / TypeScript.
 */
function wrapAnthropic(client) {
    if (client?.messages?.create) {
        const originalCreate = client.messages.create.bind(client.messages);
        client.messages.create = async (...args) => {
            const params = args[0] || {};
            const model = params.model || 'claude-3-5-sonnet';
            const start = Date.now();
            const loc = extractStackLocation(new Error());
            const activeCtx = getActiveTraceContext();
            const traceId = activeCtx?.traceId || `trc_ant_${Math.random().toString(36).substring(2, 10)}`;
            const spanId = `spn_ant_${Math.random().toString(36).substring(2, 8)}`;
            try {
                const response = await originalCreate(...args);
                const duration = Date.now() - start;
                const usage = response?.usage;
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    parent_span_id: activeCtx?.spanId,
                    name: `anthropic.messages.create (${model})`,
                    kind: 'llm',
                    provider: 'anthropic',
                    model,
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'OK',
                    ...loc,
                    prompt_tokens: usage?.input_tokens,
                    completion_tokens: usage?.output_tokens,
                    total_tokens: (usage?.input_tokens || 0) + (usage?.output_tokens || 0),
                });
                return response;
            }
            catch (err) {
                const duration = Date.now() - start;
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    parent_span_id: activeCtx?.spanId,
                    name: `anthropic.messages.create (${model})`,
                    kind: 'llm',
                    provider: 'anthropic',
                    model,
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'ERROR',
                    error_message: err?.message || String(err),
                    ...loc,
                });
                throw err;
            }
        };
    }
    return client;
}
/**
 * LangChain.js callback handler creator.
 */
function createLangChainCallback(traceId) {
    const initialCtx = getActiveTraceContext();
    const activeTraceId = traceId || initialCtx?.traceId || `trc_lcjs_${Math.random().toString(36).substring(2, 10)}`;
    const activeSpans = new Map();
    return {
        handleLLMStart: (llm, _prompts, runId, _parentRunId) => {
            const ctx = getActiveTraceContext();
            const spanId = `spn_${runId.substring(0, 8)}`;
            activeSpans.set(runId, {
                spanId,
                parentSpanId: ctx?.spanId || initialCtx?.spanId,
                name: `llm / ${llm?.id || 'model'}`,
                kind: 'llm',
                startTime: Date.now(),
            });
        },
        handleLLMEnd: (output, runId) => {
            const spanInfo = activeSpans.get(runId);
            if (!spanInfo)
                return;
            activeSpans.delete(runId);
            const usage = output?.llmOutput?.tokenUsage;
            globalClient?.recordSpan(activeTraceId, {
                span_id: spanInfo.spanId,
                parent_span_id: spanInfo.parentSpanId,
                name: spanInfo.name,
                kind: spanInfo.kind,
                start_time: new Date(spanInfo.startTime).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: Date.now() - spanInfo.startTime,
                status_code: 'OK',
                prompt_tokens: usage?.promptTokens,
                completion_tokens: usage?.completionTokens,
                total_tokens: usage?.totalTokens,
            });
        },
        handleLLMError: (err, runId) => {
            const spanInfo = activeSpans.get(runId);
            if (!spanInfo)
                return;
            activeSpans.delete(runId);
            globalClient?.recordSpan(activeTraceId, {
                span_id: spanInfo.spanId,
                parent_span_id: spanInfo.parentSpanId,
                name: spanInfo.name,
                kind: spanInfo.kind,
                start_time: new Date(spanInfo.startTime).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: Date.now() - spanInfo.startTime,
                status_code: 'ERROR',
                error_message: err?.message || String(err),
            });
        },
    };
}
const SENSITIVE_PAYLOAD_KEYS = [
    'authorization', 'api_key', 'apikey', 'token', 'secret', 'password', 'passwd', 'pwd',
    'x-api-key', 'cookie', 'set-cookie', 'credit_card', 'card_number', 'cvv', 'ssn',
    'private_key', 'jwt', 'session', 'bearer', 'pin',
];
const MAX_PAYLOAD_CAPTURE_BYTES = 8192;
const SENSITIVE_TEXT_JSON_RE = /("[^"]*(?:password|passwd|pwd|secret|token|api_?key|authorization|cookie|credit_?card|card_?number|cvv|ssn|private_?key|jwt|session|bearer)[^"]*"\s*:\s*)("[^"\\]*(?:\\.[^"\\]*)*"|[^,}\]\s]+)/gi;
const SENSITIVE_TEXT_KV_RE = /\b([a-z0-9_.-]*(?:password|passwd|pwd|secret|token|api_?key|authorization|cookie|credit_?card|card_?number|cvv|ssn|private_?key|jwt|session|bearer)[a-z0-9_.-]*\s*[:=]\s*)([^\s&;,"']+)/gi;
const SENSITIVE_BEARER_RE = /\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi;
function redactSensitiveText(text) {
    return text
        .replace(SENSITIVE_TEXT_JSON_RE, '$1"***REDACTED***"')
        .replace(SENSITIVE_TEXT_KV_RE, '$1***REDACTED***')
        .replace(SENSITIVE_BEARER_RE, 'Bearer ***REDACTED***');
}
function isCapturableContentType(contentType) {
    if (!contentType)
        return false;
    const raw = Array.isArray(contentType) ? contentType[0] : String(contentType);
    const ct = raw.split(';', 1)[0].trim().toLowerCase();
    if (ct === 'application/json' ||
        ct === 'application/problem+json' ||
        ct === 'application/vnd.api+json' ||
        ct === 'application/x-www-form-urlencoded' ||
        ct === 'application/graphql' ||
        ct === 'text/plain') {
        return true;
    }
    return ct.endsWith('+json');
}
function sanitizePayload(value, maxChars = 2000, seen = new WeakSet(), depth = 0) {
    if (value === null || value === undefined)
        return undefined;
    if (depth > 8)
        return '[MaxDepth]';
    if (typeof Buffer !== 'undefined' && Buffer.isBuffer(value)) {
        value = value.subarray(0, MAX_PAYLOAD_CAPTURE_BYTES).toString('utf8');
    }
    else if (value instanceof Uint8Array) {
        value = new TextDecoder('utf-8', { fatal: false }).decode(value.subarray(0, MAX_PAYLOAD_CAPTURE_BYTES));
    }
    if (typeof value === 'string') {
        const trimmed = value.trim();
        if (!trimmed)
            return undefined;
        try {
            const parsed = JSON.parse(trimmed);
            return sanitizePayload(parsed, maxChars, seen, depth + 1);
        }
        catch {
            if (!trimmed.startsWith('{') && !trimmed.startsWith('[') && trimmed.includes('=')) {
                try {
                    const params = new URLSearchParams(trimmed);
                    const formObj = {};
                    let count = 0;
                    params.forEach((v, k) => {
                        if (count++ >= 50)
                            return;
                        const kl = k.toLowerCase();
                        formObj[k] = SENSITIVE_PAYLOAD_KEYS.some((sk) => kl.includes(sk)) ? '***REDACTED***' : v;
                    });
                    if (count > 0)
                        return formObj;
                }
                catch {
                    // fall through to regex redaction
                }
            }
            const safeStr = redactSensitiveText(trimmed);
            return safeStr.length > maxChars ? `${safeStr.slice(0, maxChars)}...(truncated)` : safeStr;
        }
    }
    if (typeof value === 'object') {
        if (seen.has(value))
            return '[Circular]';
        seen.add(value);
    }
    if (Array.isArray(value)) {
        return value.slice(0, 20).map((item) => sanitizePayload(item, maxChars, seen, depth + 1));
    }
    if (typeof value === 'object') {
        const cleaned = {};
        for (const [k, v] of Object.entries(value)) {
            const kl = k.toLowerCase();
            if (SENSITIVE_PAYLOAD_KEYS.some((sk) => kl.includes(sk))) {
                cleaned[k] = '***REDACTED***';
            }
            else {
                cleaned[k] = sanitizePayload(v, maxChars, seen, depth + 1);
            }
        }
        try {
            const serialized = JSON.stringify(cleaned);
            if (serialized.length > maxChars) {
                return { _truncated: true, preview: redactSensitiveText(serialized.slice(0, maxChars)) };
            }
        }
        catch {
            return { _truncated: true };
        }
        return cleaned;
    }
    return value;
}
const DEFAULT_IGNORE_PATHS = [
    '/health',
    '/health/',
    '/healthz',
    '/healthz/',
    '/ready',
    '/ready/',
    '/livez',
    '/livez/',
    '/metrics',
    '/metrics/',
];
function shouldIgnoreHttpPath(rawPath, ignorePaths) {
    const pathOnly = String(rawPath || '/').split('?')[0];
    if (pathOnly.startsWith('/_next/static/') || pathOnly.startsWith('/static/')) {
        return true;
    }
    const list = ignorePaths && ignorePaths.length > 0 ? ignorePaths : DEFAULT_IGNORE_PATHS;
    return list.includes(pathOnly);
}
function isPrivateIp(rawIp) {
    const ip = rawIp.trim().replace(/^::ffff:/i, '');
    if (!ip)
        return true;
    if (ip === '127.0.0.1' || ip === '::1' || ip === 'localhost')
        return true;
    if (ip.startsWith('10.') || ip.startsWith('192.168.') || ip.startsWith('169.254.'))
        return true;
    if (/^172\.(1[6-9]|2\d|3[0-1])\./.test(ip))
        return true;
    if (/^(fc|fd|fe80):/i.test(ip))
        return true;
    return false;
}
function extractErrorFrame(err) {
    if (!(err instanceof Error) || !err.stack)
        return {};
    const lines = err.stack.split('\n').slice(1);
    for (const line of lines) {
        if (line.includes('node_modules') || line.includes('node:internal'))
            continue;
        const match = line.match(/at\s+(?:(.+?)\s+\()?(.+?):(\d+):(\d+)\)?$/);
        if (match) {
            return {
                function_name: match[1]?.trim() || undefined,
                file_path: match[2]?.trim() || undefined,
                line_number: Number(match[3]) || undefined,
            };
        }
    }
    return {};
}
function headersToObject(headers) {
    if (!headers)
        return {};
    if (typeof headers.forEach === 'function' && typeof headers.get === 'function') {
        const out = {};
        headers.forEach((v, k) => {
            out[String(k).toLowerCase()] = String(v);
        });
        return out;
    }
    return headers;
}
function getNodeResourceMetrics() {
    const metrics = {};
    if (typeof process !== 'undefined' && typeof process.memoryUsage === 'function') {
        try {
            const mem = process.memoryUsage();
            if (mem && typeof mem.rss === 'number') {
                metrics['process.memory.rss_mb'] = Math.round((mem.rss / (1024 * 1024)) * 100) / 100;
            }
            if (typeof process.cpuUsage === 'function' && typeof process.uptime === 'function') {
                const cpu = process.cpuUsage();
                const uptimeSec = process.uptime();
                if (uptimeSec > 0 && cpu) {
                    const totalCpuSec = ((cpu.user || 0) + (cpu.system || 0)) / 1_000_000;
                    metrics['system.cpu.pct'] = Math.min(100, Math.round((totalCpuSec / uptimeSec) * 1000) / 10);
                }
            }
        }
        catch {
            // Ignore in edge runtimes without process metrics
        }
    }
    return metrics;
}
function extractHttpTelemetryAttributes(headers, fallbackIp) {
    const normalized = headersToObject(headers);
    const getHeader = (key) => {
        const val = normalized?.[key] ?? normalized?.[key.toLowerCase()];
        return Array.isArray(val) ? val[0] : val;
    };
    const candidates = [];
    for (const h of ['cf-connecting-ip', 'true-client-ip']) {
        const v = getHeader(h);
        if (v)
            candidates.push(String(v).trim());
    }
    const xff = getHeader('x-forwarded-for');
    if (xff) {
        for (const part of String(xff).split(',')) {
            if (part.trim())
                candidates.push(part.trim());
        }
    }
    const realIp = getHeader('x-real-ip');
    if (realIp)
        candidates.push(String(realIp).trim());
    if (fallbackIp)
        candidates.push(String(fallbackIp).trim());
    const clientIp = candidates.find((ip) => !isPrivateIp(ip)) || candidates[0];
    return {
        'http.user_agent': getHeader('user-agent'),
        'http.client_ip': clientIp,
        'http.referer': getHeader('referer'),
        'http.country': getHeader('cf-ipcountry') || getHeader('x-country-code') || getHeader('x-vercel-ip-country'),
        'http.city': getHeader('cf-ipcity') || getHeader('x-vercel-ip-city'),
        'process.component': 'api',
        ...getNodeResourceMetrics(),
    };
}
/**
 * Express & Connect HTTP middleware for zero-configuration request tracing.
 */
function obzivMiddleware(options) {
    return (req, res, next) => {
        const rawPath = req.originalUrl || req.path || req.url || '/';
        if (shouldIgnoreHttpPath(rawPath, options?.ignorePaths)) {
            return next();
        }
        const start = Date.now();
        const traceId = req.headers?.['x-trace-id'] ||
            req.headers?.['x-request-id'] ||
            `trc_${Math.random().toString(36).substring(2, 14)}`;
        const spanId = `spn_root_${Math.random().toString(36).substring(2, 10)}`;
        req.obzivTraceId = traceId;
        req.obzivSpanId = spanId;
        if (res.setHeader) {
            res.setHeader('X-Trace-ID', traceId);
        }
        const resolveProtocol = () => {
            const fwd = req.headers?.['x-forwarded-protocol'] || req.headers?.['x-http-version'];
            if (fwd)
                return String(Array.isArray(fwd) ? fwd[0] : fwd).slice(0, 20);
            const via = String(req.headers?.['via'] || '').toLowerCase();
            if (via.startsWith('3.') || via.includes('h3'))
                return 'HTTP/3';
            if (via.startsWith('2.') || via.includes('h2'))
                return 'HTTP/2';
            return req.httpVersion ? `HTTP/${req.httpVersion}` : 'HTTP/1.1';
        };
        const capturePayloads = options?.capturePayloads !== false;
        let capturedRespBody = undefined;
        if (capturePayloads) {
            if (typeof res.json === 'function') {
                const origJson = res.json.bind(res);
                res.json = (body) => {
                    if (capturedRespBody === undefined)
                        capturedRespBody = body;
                    return origJson(body);
                };
            }
            if (typeof res.send === 'function') {
                const origSend = res.send.bind(res);
                res.send = (body) => {
                    if (capturedRespBody === undefined) {
                        const ct = res.getHeader ? res.getHeader('content-type') : undefined;
                        if (!ct || isCapturableContentType(ct) || (typeof body === 'object' && body !== null && !(typeof Buffer !== 'undefined' && Buffer.isBuffer(body)))) {
                            capturedRespBody = body;
                        }
                    }
                    return origSend(body);
                };
            }
        }
        res.on('finish', () => {
            const duration = Date.now() - start;
            const statusCode = res.statusCode || 200;
            const clHeader = res.getHeader ? res.getHeader('content-length') : undefined;
            const respBytes = clHeader ? Number(clHeader) || 0 : 0;
            const routePath = req.route?.path
                ? `${req.baseUrl || ''}${req.route.path}`
                : req.path || String(rawPath).split('?')[0] || '/';
            const attrs = {
                'http.method': req.method,
                'http.path': req.path || String(rawPath).split('?')[0],
                'http.route': routePath,
                'http.status_code': statusCode,
                'http.protocol': resolveProtocol(),
                'process.component': 'api',
                ...extractHttpTelemetryAttributes(req.headers || {}, req.ip || req.socket?.remoteAddress),
            };
            if (respBytes > 0) {
                attrs['http.response_bytes'] = respBytes;
            }
            const errObj = req._obzivError;
            const frame = errObj ? extractErrorFrame(errObj) : {};
            let safeIn = undefined;
            let safeOut = undefined;
            if (capturePayloads) {
                const methodUpper = String(req.method || 'GET').toUpperCase();
                if (!['GET', 'HEAD', 'OPTIONS', 'TRACE'].includes(methodUpper) && req.body !== undefined) {
                    const reqCt = req.headers?.['content-type'];
                    if (!reqCt || isCapturableContentType(reqCt)) {
                        safeIn = sanitizePayload(req.body);
                    }
                }
                if (capturedRespBody !== undefined) {
                    const respCt = res.getHeader ? res.getHeader('content-type') : undefined;
                    if (!respCt || isCapturableContentType(respCt)) {
                        safeOut = sanitizePayload(capturedRespBody);
                    }
                }
            }
            globalClient?.recordSpan(traceId, {
                span_id: spanId,
                name: `${req.method} ${routePath}`,
                kind: 'http',
                start_time: new Date(start).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: duration,
                status_code: errObj || statusCode >= 500 ? 'ERROR' : 'OK',
                error_message: errObj ? (errObj.message || String(errObj)) : (statusCode >= 500 ? `HTTP ${statusCode} on ${req.method} ${routePath}` : undefined),
                ...frame,
                attributes: attrs,
                ...(safeIn !== undefined ? { input_payload: safeIn } : {}),
                ...(safeOut !== undefined ? { output_payload: safeOut } : {}),
            });
        });
        runWithTraceContext(traceId, spanId, () => next());
    };
}
exports.obzivExpressMiddleware = obzivMiddleware;
/**
 * Express error-handling middleware: register AFTER your routes so unhandled
 * route errors attach stack traces & file/line metadata to the active HTTP span.
 */
function obzivExpressErrorHandler() {
    return (err, req, _res, next) => {
        if (req) {
            req._obzivError = err;
        }
        return next(err);
    };
}
/**
 * Fastify plugin for zero-configuration HTTP request tracing with AsyncLocalStorage propagation.
 */
function obzivFastify(fastify, options, done) {
    const ignorePaths = options?.ignorePaths;
    const capturePayloads = options?.capturePayloads !== false;
    fastify.addHook('onRequest', (request, reply, next) => {
        if (shouldIgnoreHttpPath(request.url || '/', ignorePaths)) {
            request._obzivSkipped = true;
            return next();
        }
        request.obzivStart = Date.now();
        request.obzivTraceId =
            request.headers?.['x-trace-id'] ||
                request.headers?.['x-request-id'] ||
                `trc_${Math.random().toString(36).substring(2, 14)}`;
        request.obzivSpanId = `spn_root_${Math.random().toString(36).substring(2, 10)}`;
        if (reply.header) {
            reply.header('X-Trace-ID', request.obzivTraceId);
        }
        enterTraceContext(request.obzivTraceId, request.obzivSpanId);
        return runWithTraceContext(request.obzivTraceId, request.obzivSpanId, () => next());
    });
    if (capturePayloads) {
        fastify.addHook('onSend', (request, reply, payload, next) => {
            if (!request._obzivSkipped && payload !== undefined) {
                const ct = reply.getHeader ? reply.getHeader('content-type') : undefined;
                if (!ct || isCapturableContentType(ct)) {
                    request._obzivRespBody = payload;
                }
            }
            next(null, payload);
        });
    }
    fastify.addHook('onError', (request, _reply, error, next) => {
        request._obzivError = error;
        next();
    });
    fastify.addHook('onResponse', (request, reply, next) => {
        if (request._obzivSkipped)
            return next();
        const duration = Date.now() - (request.obzivStart || Date.now());
        const statusCode = reply.statusCode || 200;
        const routePath = request.routerPath || request.routeOptions?.url || String(request.url || '/').split('?')[0];
        const errObj = request._obzivError;
        const frame = errObj ? extractErrorFrame(errObj) : {};
        let safeIn = undefined;
        let safeOut = undefined;
        if (capturePayloads) {
            const m = String(request.method || 'GET').toUpperCase();
            if (!['GET', 'HEAD', 'OPTIONS', 'TRACE'].includes(m) && request.body !== undefined) {
                const reqCt = request.headers?.['content-type'];
                if (!reqCt || isCapturableContentType(reqCt)) {
                    safeIn = sanitizePayload(request.body);
                }
            }
            if (request._obzivRespBody !== undefined) {
                safeOut = sanitizePayload(request._obzivRespBody);
            }
        }
        globalClient?.recordSpan(request.obzivTraceId, {
            span_id: request.obzivSpanId,
            name: `${request.method} ${routePath}`,
            kind: 'http',
            start_time: new Date(request.obzivStart || Date.now()).toISOString(),
            end_time: new Date().toISOString(),
            duration_ms: duration,
            status_code: errObj || statusCode >= 500 ? 'ERROR' : 'OK',
            error_message: errObj ? (errObj.message || String(errObj)) : (statusCode >= 500 ? `HTTP ${statusCode} on ${request.method} ${routePath}` : undefined),
            ...frame,
            attributes: {
                'http.method': request.method,
                'http.path': String(request.url || '/').split('?')[0],
                'http.route': routePath,
                'http.status_code': statusCode,
                framework: 'fastify',
                ...extractHttpTelemetryAttributes(request.headers || {}, request.ip),
            },
            ...(safeIn !== undefined ? { input_payload: safeIn } : {}),
            ...(safeOut !== undefined ? { output_payload: safeOut } : {}),
        });
        next();
    });
    done();
}
obzivFastify[Symbol.for('skip-override')] = true;
/**
 * Next.js App Router and Pages Router Route Handler wrapper with full trace context propagation.
 */
function withObziv(handler, options) {
    return (async (...args) => {
        const req = args[0];
        const method = req?.method || 'GET';
        const rawUrl = req?.nextUrl?.pathname || req?.url || '/';
        let pathOnly = '/';
        try {
            pathOnly = rawUrl.startsWith('http') ? new URL(rawUrl).pathname : String(rawUrl).split('?')[0];
        }
        catch {
            pathOnly = String(rawUrl).split('?')[0];
        }
        if (shouldIgnoreHttpPath(pathOnly, options?.ignorePaths)) {
            return await handler(...args);
        }
        const start = Date.now();
        const traceId = req?.headers?.get?.('x-trace-id') ||
            req?.headers?.['x-trace-id'] ||
            req?.headers?.get?.('x-request-id') ||
            req?.headers?.['x-request-id'] ||
            `trc_next_${Math.random().toString(36).substring(2, 12)}`;
        const spanId = `spn_root_${Math.random().toString(36).substring(2, 10)}`;
        const telemetryAttrs = extractHttpTelemetryAttributes(req?.headers || {}, req?.ip);
        const capturePayloads = options?.capturePayloads !== false;
        let safeIn = undefined;
        if (capturePayloads && !['GET', 'HEAD', 'OPTIONS', 'TRACE'].includes(String(method).toUpperCase())) {
            const reqCt = req?.headers?.get?.('content-type') || req?.headers?.['content-type'];
            if (isCapturableContentType(reqCt)) {
                try {
                    if (typeof req?.clone === 'function') {
                        const rawText = await req.clone().text();
                        safeIn = sanitizePayload(rawText.slice(0, MAX_PAYLOAD_CAPTURE_BYTES));
                    }
                    else if (req?.body !== undefined && typeof req.body !== 'function') {
                        safeIn = sanitizePayload(req.body);
                    }
                }
                catch {
                    // Ignore non-clonable request streams
                }
            }
        }
        return await runWithTraceContext(traceId, spanId, async () => {
            try {
                const response = await handler(...args);
                const duration = Date.now() - start;
                const status = response?.status || 200;
                if (response?.headers?.set) {
                    response.headers.set('X-Trace-ID', traceId);
                }
                let safeOut = undefined;
                if (capturePayloads && response) {
                    const respCt = response?.headers?.get?.('content-type') || response?.headers?.['content-type'];
                    if (isCapturableContentType(respCt) && typeof response.clone === 'function') {
                        try {
                            const rawOut = await response.clone().text();
                            safeOut = sanitizePayload(rawOut.slice(0, MAX_PAYLOAD_CAPTURE_BYTES));
                        }
                        catch {
                            // Ignore streamed responses
                        }
                    }
                }
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    name: `${method} ${pathOnly}`,
                    kind: 'http',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: status >= 500 ? 'ERROR' : 'OK',
                    error_message: status >= 500 ? `HTTP ${status} on ${method} ${pathOnly}` : undefined,
                    attributes: {
                        'http.method': method,
                        'http.path': pathOnly,
                        'http.route': pathOnly,
                        'http.status_code': status,
                        framework: 'nextjs',
                        ...telemetryAttrs,
                    },
                    ...(safeIn !== undefined ? { input_payload: safeIn } : {}),
                    ...(safeOut !== undefined ? { output_payload: safeOut } : {}),
                });
                return response;
            }
            catch (err) {
                const duration = Date.now() - start;
                const frame = extractErrorFrame(err);
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    name: `${method} ${pathOnly}`,
                    kind: 'http',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'ERROR',
                    error_message: err?.message || String(err),
                    ...frame,
                    attributes: {
                        'http.method': method,
                        'http.path': pathOnly,
                        'http.route': pathOnly,
                        'http.status_code': 500,
                        framework: 'nextjs',
                        ...telemetryAttrs,
                    },
                    ...(safeIn !== undefined ? { input_payload: safeIn } : {}),
                });
                throw err;
            }
        });
    });
}
/**
 * Koa middleware for request tracing with AsyncLocalStorage trace propagation.
 */
function obzivKoa(options) {
    return async (ctx, next) => {
        if (shouldIgnoreHttpPath(ctx.path || '/', options?.ignorePaths)) {
            return await next();
        }
        const start = Date.now();
        const traceId = ctx.get('x-trace-id') ||
            ctx.get('x-request-id') ||
            `trc_koa_${Math.random().toString(36).substring(2, 12)}`;
        const spanId = `spn_root_${Math.random().toString(36).substring(2, 10)}`;
        ctx.set('X-Trace-ID', traceId);
        ctx.state = ctx.state || {};
        ctx.state.obzivTraceId = traceId;
        ctx.state.obzivSpanId = spanId;
        const capturePayloads = options?.capturePayloads !== false;
        await runWithTraceContext(traceId, spanId, async () => {
            try {
                await next();
                const duration = Date.now() - start;
                const status = ctx.status || 200;
                let safeIn = undefined;
                let safeOut = undefined;
                if (capturePayloads) {
                    const m = String(ctx.method || 'GET').toUpperCase();
                    if (!['GET', 'HEAD', 'OPTIONS', 'TRACE'].includes(m) && ctx.request?.body !== undefined) {
                        const reqCt = ctx.headers?.['content-type'];
                        if (!reqCt || isCapturableContentType(reqCt)) {
                            safeIn = sanitizePayload(ctx.request.body);
                        }
                    }
                    if (ctx.body !== undefined) {
                        const respCt = ctx.response?.type || ctx.type;
                        if (!respCt || isCapturableContentType(respCt)) {
                            safeOut = sanitizePayload(ctx.body);
                        }
                    }
                }
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    name: `${ctx.method} ${ctx._matchedRoute || ctx.path}`,
                    kind: 'http',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: status >= 500 ? 'ERROR' : 'OK',
                    error_message: status >= 500 ? `HTTP ${status} on ${ctx.method} ${ctx.path}` : undefined,
                    attributes: {
                        'http.method': ctx.method,
                        'http.path': ctx.path,
                        'http.route': ctx._matchedRoute || ctx.path,
                        'http.status_code': status,
                        framework: 'koa',
                        ...extractHttpTelemetryAttributes(ctx.headers || {}, ctx.ip),
                    },
                    ...(safeIn !== undefined ? { input_payload: safeIn } : {}),
                    ...(safeOut !== undefined ? { output_payload: safeOut } : {}),
                });
            }
            catch (err) {
                const duration = Date.now() - start;
                const frame = extractErrorFrame(err);
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    name: `${ctx.method} ${ctx._matchedRoute || ctx.path}`,
                    kind: 'http',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'ERROR',
                    error_message: err?.message || String(err),
                    ...frame,
                    attributes: {
                        'http.method': ctx.method,
                        'http.path': ctx.path,
                        'http.route': ctx._matchedRoute || ctx.path,
                        'http.status_code': ctx.status || 500,
                        framework: 'koa',
                        ...extractHttpTelemetryAttributes(ctx.headers || {}, ctx.ip),
                    },
                });
                throw err;
            }
        });
    };
}
/**
 * Hono middleware for request tracing on Edge, Cloudflare, Node, Deno, Bun with trace propagation.
 */
function obzivHono(options) {
    return async (c, next) => {
        if (shouldIgnoreHttpPath(c.req.path || '/', options?.ignorePaths)) {
            return await next();
        }
        const start = Date.now();
        const traceId = c.req.header('x-trace-id') ||
            c.req.header('x-request-id') ||
            `trc_hono_${Math.random().toString(36).substring(2, 12)}`;
        const spanId = `spn_root_${Math.random().toString(36).substring(2, 10)}`;
        c.header('X-Trace-ID', traceId);
        c.set('obzivTraceId', traceId);
        c.set('obzivSpanId', spanId);
        const reqHeaders = c.req.raw?.headers || (typeof c.req.header === 'function' ? c.req.header() : {});
        const telemetryAttrs = extractHttpTelemetryAttributes(reqHeaders);
        const capturePayloads = options?.capturePayloads !== false;
        let safeIn = undefined;
        if (capturePayloads && !['GET', 'HEAD', 'OPTIONS', 'TRACE'].includes(String(c.req.method || 'GET').toUpperCase())) {
            const reqCt = typeof c.req.header === 'function' ? c.req.header('content-type') : undefined;
            if (isCapturableContentType(reqCt) && typeof c.req.raw?.clone === 'function') {
                try {
                    const rawIn = await c.req.raw.clone().text();
                    safeIn = sanitizePayload(rawIn.slice(0, MAX_PAYLOAD_CAPTURE_BYTES));
                }
                catch {
                    // Ignore non-clonable request streams
                }
            }
        }
        await runWithTraceContext(traceId, spanId, async () => {
            try {
                await next();
                const duration = Date.now() - start;
                const status = c.res?.status || 200;
                const honoErr = c.error;
                const errFrame = honoErr ? extractErrorFrame(honoErr) : {};
                let safeOut = undefined;
                if (capturePayloads && c.res && typeof c.res.clone === 'function') {
                    const respCt = c.res.headers?.get?.('content-type');
                    if (isCapturableContentType(respCt)) {
                        try {
                            const rawOut = await c.res.clone().text();
                            safeOut = sanitizePayload(rawOut.slice(0, MAX_PAYLOAD_CAPTURE_BYTES));
                        }
                        catch {
                            // Ignore streamed responses
                        }
                    }
                }
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    name: `${c.req.method} ${c.req.routePath || c.req.path}`,
                    kind: 'http',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: honoErr || status >= 500 ? 'ERROR' : 'OK',
                    error_message: honoErr
                        ? honoErr.message || String(honoErr)
                        : status >= 500
                            ? `HTTP ${status} on ${c.req.method} ${c.req.path}`
                            : undefined,
                    ...errFrame,
                    attributes: {
                        'http.method': c.req.method,
                        'http.path': c.req.path,
                        'http.route': c.req.routePath || c.req.path,
                        'http.status_code': status,
                        framework: 'hono',
                        ...telemetryAttrs,
                    },
                    ...(safeIn !== undefined ? { input_payload: safeIn } : {}),
                    ...(safeOut !== undefined ? { output_payload: safeOut } : {}),
                });
            }
            catch (err) {
                const duration = Date.now() - start;
                const frame = extractErrorFrame(err);
                globalClient?.recordSpan(traceId, {
                    span_id: spanId,
                    name: `${c.req.method} ${c.req.routePath || c.req.path}`,
                    kind: 'http',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: duration,
                    status_code: 'ERROR',
                    error_message: err?.message || String(err),
                    ...frame,
                    attributes: {
                        'http.method': c.req.method,
                        'http.path': c.req.path,
                        'http.route': c.req.routePath || c.req.path,
                        'http.status_code': 500,
                        framework: 'hono',
                        ...telemetryAttrs,
                    },
                });
                throw err;
            }
        });
    };
}
/**
 * NestJS Middleware integration (supports Express and Fastify adapters).
 */
class ObzivNestMiddleware {
    middleware;
    constructor(options) {
        this.middleware = obzivMiddleware(options);
    }
    use(req, res, next) {
        this.middleware(req, res, next);
    }
}
exports.ObzivNestMiddleware = ObzivNestMiddleware;
/**
 * Top-level structured log and custom metric helpers.
 */
function recordLog(level, message, attributes, traceId) {
    return globalClient ? globalClient.recordLog({ level, message, attributes, traceId }) : Promise.resolve();
}
function recordMetric(name, value, options) {
    return globalClient
        ? globalClient.recordMetric({
            name,
            value,
            unit: options?.unit,
            type: options?.type,
            attributes: options?.attributes,
        })
        : Promise.resolve();
}
function createObzivLogger(loggerName = 'app') {
    return {
        debug: (message, attributes, traceId) => globalClient?.recordLog({ level: 'DEBUG', message, logger: loggerName, attributes, traceId }),
        info: (message, attributes, traceId) => globalClient?.recordLog({ level: 'INFO', message, logger: loggerName, attributes, traceId }),
        warn: (message, attributes, traceId) => globalClient?.recordLog({ level: 'WARN', message, logger: loggerName, attributes, traceId }),
        error: (message, attributes, traceId) => globalClient?.recordLog({ level: 'ERROR', message, logger: loggerName, attributes, traceId }),
    };
}
/**
 * Wraps a Google Gemini client (`@google/genai` or `@google/generative-ai`)
 * to automatically trace LLM calls, embeddings, and token usage.
 */
function wrapGemini(client) {
    const emitGemini = (name, kind, model, start, res, err) => {
        const usage = res?.usageMetadata || res?.response?.usageMetadata;
        const promptTokens = Number(usage?.promptTokenCount || 0);
        const completionTokens = Number(usage?.candidatesTokenCount || 0);
        const totalTokens = Number(usage?.totalTokenCount || promptTokens + completionTokens);
        const activeCtx = getActiveTraceContext();
        const traceId = activeCtx?.traceId || `tr_gem_${Math.random().toString(36).substring(2, 12)}`;
        const spanId = `sp_gem_${Math.random().toString(36).substring(2, 10)}`;
        globalClient?.recordSpan(traceId, {
            span_id: spanId,
            parent_span_id: activeCtx?.spanId,
            name,
            kind,
            start_time: new Date(start).toISOString(),
            end_time: new Date().toISOString(),
            duration_ms: Date.now() - start,
            status_code: err ? 'ERROR' : 'OK',
            error_message: err ? err?.message || String(err) : undefined,
            provider: 'google',
            model,
            prompt_tokens: promptTokens,
            completion_tokens: completionTokens,
            total_tokens: totalTokens,
            attributes: { 'gen_ai.system': 'google', 'gen_ai.request.model': model },
        });
    };
    if (client?.models?.generateContent) {
        const orig = client.models.generateContent.bind(client.models);
        client.models.generateContent = async (params, ...rest) => {
            const start = Date.now();
            const model = params?.model || 'gemini';
            try {
                const res = await orig(params, ...rest);
                emitGemini('google.genai.generateContent', 'llm', model, start, res);
                return res;
            }
            catch (err) {
                emitGemini('google.genai.generateContent', 'llm', model, start, undefined, err);
                throw err;
            }
        };
    }
    if (client?.models?.embedContent) {
        const origEmbed = client.models.embedContent.bind(client.models);
        client.models.embedContent = async (params, ...rest) => {
            const start = Date.now();
            const model = params?.model || 'text-embedding-004';
            try {
                const res = await origEmbed(params, ...rest);
                emitGemini('google.genai.embedContent', 'embedding', model, start, res);
                return res;
            }
            catch (err) {
                emitGemini('google.genai.embedContent', 'embedding', model, start, undefined, err);
                throw err;
            }
        };
    }
    if (typeof client?.generateContent === 'function' && !client?.models) {
        const origLegacy = client.generateContent.bind(client);
        const model = client?.model || 'gemini';
        client.generateContent = async (...args) => {
            const start = Date.now();
            try {
                const res = await origLegacy(...args);
                emitGemini('google.gemini.generateContent', 'llm', model, start, res);
                return res;
            }
            catch (err) {
                emitGemini('google.gemini.generateContent', 'llm', model, start, undefined, err);
                throw err;
            }
        };
    }
    return client;
}
/**
 * Wraps Vercel AI SDK (`ai`) generation functions (`generateText`, `generateObject`, `streamText`)
 * to record LLM latency, provider/model metadata, token usage, and failures.
 */
function wrapVercelAI(aiFn, defaultName = 'vercel.ai.generate') {
    const wrapped = async (...args) => {
        const start = Date.now();
        const opts = args[0] || {};
        const modelId = typeof opts?.model === 'string'
            ? opts.model
            : opts?.model?.modelId || opts?.model?.id || 'unknown-model';
        const provider = opts?.model?.provider || 'vercel-ai';
        const activeCtx = getActiveTraceContext();
        const traceId = activeCtx?.traceId || `tr_vai_${Math.random().toString(36).substring(2, 12)}`;
        const spanId = `sp_vai_${Math.random().toString(36).substring(2, 10)}`;
        try {
            const result = await aiFn(...args);
            const usage = result?.usage || {};
            const promptTokens = Number(usage.promptTokens || usage.inputTokens || 0);
            const completionTokens = Number(usage.completionTokens || usage.outputTokens || 0);
            const totalTokens = Number(usage.totalTokens || promptTokens + completionTokens);
            globalClient?.recordSpan(traceId, {
                span_id: spanId,
                parent_span_id: activeCtx?.spanId,
                name: defaultName,
                kind: 'llm',
                start_time: new Date(start).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: Date.now() - start,
                status_code: 'OK',
                provider,
                model: modelId,
                prompt_tokens: promptTokens,
                completion_tokens: completionTokens,
                total_tokens: totalTokens,
                attributes: { 'gen_ai.system': provider, 'gen_ai.request.model': modelId, sdk: 'vercel-ai' },
            });
            return result;
        }
        catch (err) {
            globalClient?.recordSpan(traceId, {
                span_id: spanId,
                parent_span_id: activeCtx?.spanId,
                name: defaultName,
                kind: 'llm',
                start_time: new Date(start).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: Date.now() - start,
                status_code: 'ERROR',
                error_message: err?.message || String(err),
                provider,
                model: modelId,
                attributes: { 'gen_ai.system': provider, 'gen_ai.request.model': modelId, sdk: 'vercel-ai' },
            });
            throw err;
        }
    };
    return wrapped;
}
/**
 * Next.js App Router `instrumentation.ts` helper for `register()` and `onRequestError()`.
 */
function registerNextInstrumentation(config) {
    const client = init(config);
    const onRequestError = async (err, request, context) => {
        const traceHeader = request?.headers?.['x-trace-id'] || request?.headers?.['x-request-id'];
        const traceId = Array.isArray(traceHeader)
            ? traceHeader[0]
            : traceHeader || `tr_next_${Math.random().toString(36).substring(2, 12)}`;
        const now = new Date().toISOString();
        client.recordSpan(traceId, {
            span_id: `sp_next_${Math.random().toString(36).substring(2, 10)}`,
            name: `${request?.method || 'GET'} ${context?.routePath || request?.path || '/'}`,
            kind: 'http',
            start_time: now,
            end_time: now,
            duration_ms: 0,
            status_code: 'ERROR',
            error_message: err?.message || 'Next.js unhandled request error',
            attributes: {
                'http.method': request?.method || 'GET',
                'http.path': request?.path || '/',
                'http.route': context?.routePath || request?.path || '/',
                'nextjs.router_kind': context?.routerKind,
                'nextjs.route_type': context?.routeType,
                'nextjs.digest': err?.digest,
                framework: 'nextjs-app-router',
            },
        });
        await client.flush();
    };
    return { client, onRequestError };
}
/**
 * Capture an arbitrary runtime or React ErrorBoundary exception with source metadata.
 */
function captureException(error, context) {
    const errObj = error instanceof Error ? error : new Error(String(error));
    const activeCtx = getActiveTraceContext();
    const traceId = activeCtx?.traceId || `tr_err_${Math.random().toString(36).substring(2, 12)}`;
    const frame = extractErrorFrame(errObj);
    const now = new Date().toISOString();
    globalClient?.recordSpan(traceId, {
        span_id: `sp_err_${Math.random().toString(36).substring(2, 10)}`,
        parent_span_id: activeCtx?.spanId,
        name: errObj.name || 'Error',
        kind: 'internal',
        start_time: now,
        end_time: now,
        duration_ms: 0,
        status_code: 'ERROR',
        error_message: errObj.message,
        ...frame,
        attributes: {
            'exception.type': errObj.name,
            'exception.stacktrace': errObj.stack,
            ...(context || {}),
        },
    });
}
/**
 * Browser / React RUM & Error Tracking initializer.
 * Automatically captures uncaught window errors, unhandled promise rejections, and page load latency.
 */
function initBrowser(config) {
    const client = init(config);
    const g = typeof globalThis !== 'undefined' ? globalThis : undefined;
    if (g && typeof g.addEventListener === 'function') {
        g.addEventListener('error', (event) => {
            const safeBrowserUrl = g.location?.href ? sanitizeExternalUrl(g.location.href).cleanUrl : undefined;
            captureException(event?.error || new Error(event?.message || 'Uncaught window error'), {
                'browser.url': safeBrowserUrl,
                'code.filepath': event?.filename,
                'code.lineno': event?.lineno,
                'telemetry.source': 'browser',
            });
        });
        g.addEventListener('unhandledrejection', (event) => {
            const safeBrowserUrl = g.location?.href ? sanitizeExternalUrl(g.location.href).cleanUrl : undefined;
            captureException(event?.reason || new Error('Unhandled promise rejection'), {
                'browser.url': safeBrowserUrl,
                'telemetry.source': 'browser',
            });
        });
        g.addEventListener('load', () => {
            try {
                const nav = g.performance?.getEntriesByType?.('navigation')?.[0];
                if (nav && typeof nav.loadEventEnd === 'number' && nav.loadEventEnd > 0) {
                    client.recordMetric({
                        name: 'browser.page_load_ms',
                        value: Math.round(nav.loadEventEnd),
                        unit: 'ms',
                        type: 'histogram',
                        attributes: { 'browser.path': g.location?.pathname || '/' },
                    });
                }
            }
            catch {
                // Ignore unsupported Performance API environments
            }
        });
    }
    return client;
}
// ─────────────────────────────────────────────────────────────────────────────
// Zero-Config External HTTP, Database, ORM & Cache Instrumentation
// ─────────────────────────────────────────────────────────────────────────────
const SENSITIVE_QUERY_KEYS = ['key', 'token', 'secret', 'auth', 'password', 'apikey', 'api_key', 'sig'];
function sanitizeExternalUrl(rawUrl) {
    try {
        const parsed = new URL(rawUrl);
        parsed.username = '';
        parsed.password = '';
        parsed.hash = '';
        parsed.searchParams.forEach((val, k) => {
            if (val && SENSITIVE_QUERY_KEYS.some((s) => k.toLowerCase().includes(s))) {
                parsed.searchParams.set(k, '[REDACTED]');
            }
        });
        return {
            cleanUrl: parsed.toString().slice(0, 500),
            host: parsed.host,
            path: parsed.pathname || '/',
        };
    }
    catch {
        return { cleanUrl: String(rawUrl || '').slice(0, 500), host: '', path: '/' };
    }
}
function isObzivIngestUrl(rawUrl) {
    const u = String(rawUrl || '').toLowerCase();
    const base = (globalClient?.getBaseUrl() || '').toLowerCase();
    if (base && u.startsWith(base))
        return true;
    if (u.includes('/api/v1/telemetry/') || u.includes('/v1/traces') || u.includes('/v1/logs')) {
        return !base || u.includes(base);
    }
    return false;
}
function parseSqlSummary(sql) {
    const collapsed = String(sql || '').trim().replace(/\s+/g, ' ');
    const first = (collapsed.split(' ')[0] || 'QUERY').toUpperCase().replace(/[^A-Z]/g, '') || 'QUERY';
    const match = collapsed.match(/\b(?:FROM|INTO|UPDATE|JOIN|TABLE)\s+(?:ONLY\s+)?["`[\]]?([a-zA-Z0-9_.]+)["`[\]]?/i);
    return {
        operation: first,
        table: match?.[1],
        statement: collapsed.slice(0, 500),
    };
}
/**
 * Automatically wrap `globalThis.fetch` so every outbound external API call emits
 * a rich `external` span with status code, latency, error details, and X-Trace-ID propagation.
 */
function instrumentFetch() {
    const g = typeof globalThis !== 'undefined' ? globalThis : undefined;
    if (!g || typeof g.fetch !== 'function' || fetchInstrumented)
        return fetchInstrumented;
    const origFetch = g.fetch.bind(g);
    fetchInstrumented = true;
    g.fetch = async (input, initObj) => {
        const rawUrl = typeof input === 'string' ? input : input?.url ? String(input.url) : String(input || '');
        if (isObzivIngestUrl(rawUrl)) {
            return origFetch(input, initObj);
        }
        const method = String(initObj?.method || input?.method || 'GET').toUpperCase();
        const { cleanUrl, host, path } = sanitizeExternalUrl(rawUrl);
        const activeCtx = getActiveTraceContext();
        const traceId = activeCtx?.traceId || `tr_ext_${Math.random().toString(36).substring(2, 12)}`;
        const spanId = `sp_ext_${Math.random().toString(36).substring(2, 10)}`;
        let nextInit = initObj;
        if (activeCtx?.traceId) {
            try {
                const hdrs = new Headers(initObj?.headers || (input instanceof Request ? input.headers : undefined));
                if (!hdrs.has('x-trace-id')) {
                    hdrs.set('x-trace-id', activeCtx.traceId);
                }
                nextInit = { ...(initObj || {}), headers: hdrs };
            }
            catch {
                // Ignore immutable header edge cases
            }
        }
        const start = Date.now();
        const loc = extractStackLocation(new Error());
        try {
            const resp = await origFetch(input, nextInit);
            const duration = Date.now() - start;
            const statusCode = Number(resp?.status || 200);
            const isErr = statusCode >= 400;
            if (!activeCtx?.traceId && !isErr) {
                return resp;
            }
            const cl = resp?.headers?.get?.('content-length');
            const respBytes = cl ? Number(cl) || 0 : 0;
            let errMsg;
            if (isErr) {
                let snippet = '';
                try {
                    const cloned = resp.clone();
                    snippet = (await cloned.text()).trim().slice(0, 320);
                }
                catch {
                    // Stream not cloneable
                }
                errMsg = `HTTP ${statusCode} from ${host}${path}${snippet ? ` — ${snippet}` : ''}`;
            }
            const attrs = {
                'http.method': method,
                'http.url': cleanUrl,
                'http.host': host,
                'http.path': path,
                'http.status_code': statusCode,
                'http.client': 'fetch',
                'process.component': 'external',
            };
            if (respBytes > 0)
                attrs['http.response_bytes'] = respBytes;
            globalClient?.recordSpan(traceId, {
                span_id: spanId,
                parent_span_id: activeCtx?.spanId,
                name: host ? `${method} ${host}${path}` : `${method} ${path}`,
                kind: 'external',
                start_time: new Date(start).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: duration,
                status_code: statusCode >= 400 ? 'ERROR' : 'OK',
                error_message: errMsg,
                ...loc,
                attributes: attrs,
            });
            return resp;
        }
        catch (err) {
            const duration = Date.now() - start;
            const errTraceId = activeCtx?.traceId || traceId;
            globalClient?.recordSpan(errTraceId, {
                span_id: spanId,
                parent_span_id: activeCtx?.spanId,
                name: host ? `${method} ${host}${path}` : `${method} ${path}`,
                kind: 'external',
                start_time: new Date(start).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: duration,
                status_code: 'ERROR',
                error_message: `${err?.name || 'Error'}: ${err?.message || String(err)}`,
                ...loc,
                attributes: {
                    'http.method': method,
                    'http.url': cleanUrl,
                    'http.host': host,
                    'http.path': path,
                    'http.client': 'fetch',
                    'process.component': 'external',
                },
            });
            throw err;
        }
    };
    return true;
}
/**
 * Wrap any standalone cron job, queue consumer (BullMQ/Agenda), or CLI script in a
 * parent Worker trace so all nested DB queries, fetch() calls, and LLM calls group cleanly.
 */
async function observeJob(name, fn, attributes) {
    const traceId = `tr_job_${Math.random().toString(36).substring(2, 12)}`;
    const spanId = `sp_job_${Math.random().toString(36).substring(2, 10)}`;
    const start = Date.now();
    const callerLoc = extractStackLocation(new Error());
    const als = ensureAsyncLocalStorage();
    const runWithCtx = async () => {
        let status = 'OK';
        let errMsg;
        let frame = callerLoc;
        try {
            return await fn();
        }
        catch (err) {
            status = 'ERROR';
            errMsg = `${err?.name || 'Error'}: ${err?.message || String(err)}`;
            frame = extractErrorFrame(err);
            throw err;
        }
        finally {
            globalClient?.recordSpan(traceId, {
                span_id: spanId,
                name: name.startsWith('JOB ') || name.startsWith('CRON ') ? name : `JOB ${name}`,
                kind: 'worker',
                start_time: new Date(start).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: Date.now() - start,
                status_code: status,
                error_message: errMsg,
                ...frame,
                attributes: {
                    'process.component': 'worker',
                    ...(attributes || {}),
                },
            });
        }
    };
    if (als) {
        return await als.run({ traceId, spanId }, runWithCtx);
    }
    const prev = fallbackTraceContext;
    fallbackTraceContext = { traceId, spanId };
    try {
        return await runWithCtx();
    }
    finally {
        fallbackTraceContext = prev;
    }
}
/**
 * Universal helper to trace any database, cache, or vector query (Drizzle, Knex, TypeORM, Kysely, custom).
 */
async function traceDbQuery(dbSystem, statementOrOperation, fn, opts) {
    const parsed = parseSqlSummary(statementOrOperation);
    const op = (opts?.operation || parsed.operation).toUpperCase();
    const table = opts?.table || parsed.table;
    const activeCtx = getActiveTraceContext();
    const traceId = activeCtx?.traceId || `tr_db_${Math.random().toString(36).substring(2, 12)}`;
    const spanId = `sp_db_${Math.random().toString(36).substring(2, 10)}`;
    const start = Date.now();
    const loc = extractStackLocation(new Error());
    try {
        const result = await fn();
        const duration = Date.now() - start;
        if (duration >= (globalClient?.getDbMinDurationMs() || 0)) {
            globalClient?.recordSpan(traceId, {
                span_id: spanId,
                parent_span_id: activeCtx?.spanId,
                name: table ? `${op} ${table}` : `${dbSystem.toUpperCase()} ${op}`,
                kind: 'db',
                start_time: new Date(start).toISOString(),
                end_time: new Date().toISOString(),
                duration_ms: duration,
                status_code: 'OK',
                file_path: loc.file_path,
                line_number: loc.line_number,
                function_name: loc.function_name,
                attributes: {
                    'db.system': dbSystem,
                    'db.operation': op,
                    ...(table ? { 'db.sql.table': table } : {}),
                    ...(parsed.statement ? { 'db.statement': parsed.statement } : {}),
                    ...(opts?.dbName ? { 'db.name': opts.dbName } : {}),
                    ...(opts?.orm ? { 'db.orm': opts.orm } : {}),
                    'process.component': 'db',
                    ...(opts?.attributes || {}),
                },
            });
        }
        return result;
    }
    catch (err) {
        const duration = Date.now() - start;
        globalClient?.recordSpan(traceId, {
            span_id: spanId,
            parent_span_id: activeCtx?.spanId,
            name: table ? `${op} ${table}` : `${dbSystem.toUpperCase()} ${op}`,
            kind: 'db',
            start_time: new Date(start).toISOString(),
            end_time: new Date().toISOString(),
            duration_ms: duration,
            status_code: 'ERROR',
            error_message: `${err?.name || 'Error'}: ${err?.message || String(err)}`,
            file_path: loc.file_path,
            line_number: loc.line_number,
            function_name: loc.function_name,
            attributes: {
                'db.system': dbSystem,
                'db.operation': op,
                ...(table ? { 'db.sql.table': table } : {}),
                ...(parsed.statement ? { 'db.statement': parsed.statement } : {}),
                ...(opts?.orm ? { 'db.orm': opts.orm } : {}),
                'process.component': 'db',
                ...(opts?.attributes || {}),
            },
        });
        throw err;
    }
}
/**
 * Universal helper to trace any custom outbound external service/gRPC/RPC call.
 */
async function traceExternalCall(method, url, fn, attributes) {
    const { cleanUrl, host, path } = sanitizeExternalUrl(url);
    const activeCtx = getActiveTraceContext();
    const traceId = activeCtx?.traceId || `tr_ext_${Math.random().toString(36).substring(2, 12)}`;
    const spanId = `sp_ext_${Math.random().toString(36).substring(2, 10)}`;
    const start = Date.now();
    const loc = extractStackLocation(new Error());
    try {
        const res = await fn();
        globalClient?.recordSpan(traceId, {
            span_id: spanId,
            parent_span_id: activeCtx?.spanId,
            name: host ? `${method.toUpperCase()} ${host}${path}` : `${method.toUpperCase()} ${path}`,
            kind: 'external',
            start_time: new Date(start).toISOString(),
            end_time: new Date().toISOString(),
            duration_ms: Date.now() - start,
            status_code: 'OK',
            ...loc,
            attributes: {
                'http.method': method.toUpperCase(),
                'http.url': cleanUrl,
                'http.host': host,
                'http.path': path,
                'process.component': 'external',
                ...(attributes || {}),
            },
        });
        return res;
    }
    catch (err) {
        globalClient?.recordSpan(traceId, {
            span_id: spanId,
            parent_span_id: activeCtx?.spanId,
            name: host ? `${method.toUpperCase()} ${host}${path}` : `${method.toUpperCase()} ${path}`,
            kind: 'external',
            start_time: new Date(start).toISOString(),
            end_time: new Date().toISOString(),
            duration_ms: Date.now() - start,
            status_code: 'ERROR',
            error_message: `${err?.name || 'Error'}: ${err?.message || String(err)}`,
            ...loc,
            attributes: {
                'http.method': method.toUpperCase(),
                'http.url': cleanUrl,
                'http.host': host,
                'http.path': path,
                'process.component': 'external',
                ...(attributes || {}),
            },
        });
        throw err;
    }
}
/**
 * 1-line Prisma ORM instrumentation (supports both Prisma v5+ `$extends` and v4 `$use`).
 */
function instrumentPrisma(prisma) {
    if (!prisma)
        return prisma;
    if (typeof prisma.$extends === 'function') {
        return prisma.$extends({
            name: 'obziv-prisma',
            query: {
                $allModels: {
                    async $allOperations({ model, operation, args, query }) {
                        return traceDbQuery('prisma', `${operation} ${model || ''}`, () => query(args), {
                            operation: String(operation || 'QUERY').toUpperCase(),
                            table: model ? String(model) : undefined,
                            orm: 'prisma',
                        });
                    },
                },
            },
        });
    }
    if (typeof prisma.$use === 'function') {
        prisma.$use(async (params, next) => traceDbQuery('prisma', `${params?.action || 'query'} ${params?.model || ''}`, () => next(params), {
            operation: String(params?.action || 'QUERY').toUpperCase(),
            table: params?.model ? String(params.model) : undefined,
            orm: 'prisma',
        }));
    }
    return prisma;
}
/**
 * 1-line `pg` (node-postgres) Pool or Client instrumentation.
 */
function instrumentPg(pgClientOrPool) {
    if (!pgClientOrPool || typeof pgClientOrPool.query !== 'function')
        return pgClientOrPool;
    const origQuery = pgClientOrPool.query.bind(pgClientOrPool);
    pgClientOrPool.query = function (configOrText, ...rest) {
        const sqlText = typeof configOrText === 'string' ? configOrText : String(configOrText?.text || 'QUERY');
        const lastArg = rest.length > 0 ? rest[rest.length - 1] : undefined;
        if (typeof lastArg === 'function') {
            return origQuery(configOrText, ...rest);
        }
        return traceDbQuery('postgresql', sqlText, () => origQuery(configOrText, ...rest));
    };
    return pgClientOrPool;
}
/**
 * 1-line `mysql2` Promise Pool or Connection instrumentation.
 */
function instrumentMysql(mysqlClient) {
    if (!mysqlClient)
        return mysqlClient;
    for (const method of ['query', 'execute']) {
        const orig = mysqlClient[method];
        if (typeof orig !== 'function')
            continue;
        const bound = orig.bind(mysqlClient);
        mysqlClient[method] = function (sqlOrOpts, ...rest) {
            const sqlText = typeof sqlOrOpts === 'string' ? sqlOrOpts : String(sqlOrOpts?.sql || 'QUERY');
            return traceDbQuery('mysql', sqlText, () => bound(sqlOrOpts, ...rest));
        };
    }
    return mysqlClient;
}
/**
 * 1-line Mongoose (MongoDB) instrumentation via global schema plugin.
 */
function instrumentMongoose(mongoose) {
    if (!mongoose || typeof mongoose.plugin !== 'function')
        return mongoose;
    const ops = ['find', 'findOne', 'findOneAndUpdate', 'findOneAndDelete', 'updateOne', 'updateMany', 'deleteOne', 'deleteMany', 'countDocuments', 'aggregate'];
    mongoose.plugin((schema) => {
        for (const op of ops) {
            schema.pre(op, function () {
                this._obzivStart = Date.now();
            });
            schema.post(op, function () {
                const start = this._obzivStart;
                if (!start)
                    return;
                const coll = this.mongooseCollection?.name || this.model?.modelName || 'collection';
                const activeCtx = getActiveTraceContext();
                const traceId = activeCtx?.traceId || `tr_db_${Math.random().toString(36).substring(2, 12)}`;
                globalClient?.recordSpan(traceId, {
                    span_id: `sp_db_${Math.random().toString(36).substring(2, 10)}`,
                    parent_span_id: activeCtx?.spanId,
                    name: `${op.toUpperCase()} ${coll}`,
                    kind: 'db',
                    start_time: new Date(start).toISOString(),
                    end_time: new Date().toISOString(),
                    duration_ms: Date.now() - start,
                    status_code: 'OK',
                    attributes: {
                        'db.system': 'mongodb',
                        'db.operation': op.toUpperCase(),
                        'db.sql.table': coll,
                        'db.orm': 'mongoose',
                        'process.component': 'db',
                    },
                });
            });
        }
    });
    return mongoose;
}
/**
 * 1-line Redis (`ioredis` or `node-redis`) instrumentation.
 */
function instrumentRedis(redisClient) {
    if (!redisClient)
        return redisClient;
    const origSend = typeof redisClient.sendCommand === 'function' ? redisClient.sendCommand.bind(redisClient) : null;
    if (origSend) {
        redisClient.sendCommand = function (commandOrArgs, ...rest) {
            const cmdName = Array.isArray(commandOrArgs)
                ? String(commandOrArgs[0] || 'CMD').toUpperCase()
                : String(commandOrArgs?.name || 'CMD').toUpperCase();
            return traceDbQuery('redis', cmdName, () => origSend(commandOrArgs, ...rest), { operation: cmdName });
        };
    }
    return redisClient;
}
