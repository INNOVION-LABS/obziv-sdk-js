import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import {
  init,
  getActiveTraceContext,
  obzivMiddleware,
  obzivExpressErrorHandler,
  ObzivNestMiddleware,
  obzivFastify,
  withObziv,
  obzivKoa,
  obzivHono,
  observe,
  observeJob,
  traceDbQuery,
  instrumentPg,
  instrumentRedis,
  wrapOpenAI,
} from '../dist/index.js';

function createCapturedClient() {
  const spans = [];
  const client = init({
    apiKey: 'obz_test_js_key',
    serviceName: 'test-node-api',
    environment: 'staging',
    autoInstrumentFetch: false,
  });
  client.recordSpan = (traceId, span) => {
    spans.push({ traceId, ...span });
  };
  return { client, spans };
}

test('Express & NestJS middleware propagate trace context, ignore /health, prefer public IP, and capture errors', async () => {
  const { spans } = createCapturedClient();
  const mw = obzivMiddleware();
  const errMw = obzivExpressErrorHandler();

  // 1. /health ignored
  let nextCalled = false;
  mw({ method: 'GET', path: '/health', headers: {} }, {}, () => {
    nextCalled = true;
  });
  assert.equal(nextCalled, true);
  assert.equal(spans.length, 0);

  // 2. Real request with child PG query + error
  const res = new EventEmitter();
  res.statusCode = 500;
  res.headers = {};
  res.setHeader = (k, v) => {
    res.headers[k] = v;
  };
  res.getHeader = (k) => res.headers[k];

  const req = {
    method: 'POST',
    path: '/v1/orders',
    headers: {
      'x-real-ip': '10.0.1.5',
      'x-forwarded-for': '10.0.1.2, 159.195.42.80',
      'user-agent': 'obziv-test-agent',
    },
    socket: { remoteAddress: '127.0.0.1' },
  };

  let innerCtx;
  mw(req, res, () => {
    innerCtx = getActiveTraceContext();
    errMw(new Error('DB connection lost'), req, res, () => {});
    res.emit('finish');
  });

  assert.ok(innerCtx?.traceId);
  assert.equal(res.headers['X-Trace-ID'], innerCtx.traceId);
  assert.equal(spans.length, 1);
  assert.equal(spans[0].status_code, 'ERROR');
  assert.equal(spans[0].attributes['http.client_ip'], '159.195.42.80');
  assert.match(spans[0].error_message, /DB connection lost/);

  // 3. NestJS wrapper delegates cleanly
  const nest = new ObzivNestMiddleware();
  const res2 = new EventEmitter();
  res2.statusCode = 200;
  res2.setHeader = () => {};
  nest.use({ method: 'GET', path: '/v1/users', headers: {} }, res2, () => {
    res2.emit('finish');
  });
  assert.equal(spans.length, 2);
  assert.equal(spans[1].status_code, 'OK');
});

test('Next.js withObziv propagates trace context to child DB spans and extracts headers', async () => {
  const { spans } = createCapturedClient();
  const fakePg = instrumentPg({
    async query(sql) {
      return { rows: [{ id: 1 }], sql };
    },
  });

  const handler = withObziv(async (req) => {
    await fakePg.query('SELECT * FROM orders WHERE id = $1', [1]);
    return { status: 200, headers: new Map() };
  });

  const resp = await handler({
    method: 'GET',
    url: 'https://app.example.com/api/orders?page=1',
    headers: new Headers({ 'cf-connecting-ip': '8.8.8.8', 'user-agent': 'next-test' }),
  });

  assert.equal(resp.status, 200);
  const httpSpan = spans.find((s) => s.kind === 'http');
  const dbSpan = spans.find((s) => s.kind === 'db');
  assert.ok(httpSpan && dbSpan);
  assert.equal(dbSpan.traceId, httpSpan.traceId);
  assert.equal(dbSpan.parent_span_id, httpSpan.span_id);
  assert.equal(httpSpan.attributes['http.client_ip'], '8.8.8.8');
  assert.equal(httpSpan.attributes['http.path'], '/api/orders');
});

test('Koa, Hono, and Fastify propagate trace context and record HTTP spans', async () => {
  const { spans } = createCapturedClient();

  // Koa
  const koaMw = obzivKoa();
  let koaCtxTrace;
  await koaMw(
    {
      method: 'GET',
      path: '/koa/items',
      status: 200,
      headers: { 'x-forwarded-for': '8.8.4.4' },
      get: (h) => (h === 'x-trace-id' ? 'trc_koa_custom' : ''),
      set: () => {},
    },
    async () => {
      koaCtxTrace = getActiveTraceContext()?.traceId;
    }
  );
  assert.equal(koaCtxTrace, 'trc_koa_custom');

  // Hono
  const honoMw = obzivHono();
  let honoCtxTrace;
  await honoMw(
    {
      req: {
        method: 'POST',
        path: '/hono/chat',
        header: (k) => (k === 'x-trace-id' ? 'trc_hono_custom' : undefined),
        raw: { headers: new Headers({ 'cf-connecting-ip': '1.1.1.1' }) },
      },
      res: { status: 201 },
      header: () => {},
      set: () => {},
    },
    async () => {
      honoCtxTrace = getActiveTraceContext()?.traceId;
    }
  );
  assert.equal(honoCtxTrace, 'trc_hono_custom');

  // Fastify
  const hooks = {};
  obzivFastify(
    {
      addHook(name, fn) {
        hooks[name] = fn;
      },
    },
    {},
    () => {}
  );
  const fReq = { method: 'GET', url: '/fastify/ping', headers: {}, ip: '8.8.8.8' };
  const fReply = { statusCode: 200, header: () => {} };
  let fastifyTrace;
  hooks.onRequest(fReq, fReply, () => {
    fastifyTrace = getActiveTraceContext()?.traceId;
  });
  hooks.onResponse(fReq, fReply, () => {});
  assert.ok(fastifyTrace);
  assert.equal(spans.filter((s) => s.kind === 'http').length, 3);
});

test('wrapOpenAI and instrumentRedis emit spans with token/command metadata', async () => {
  const { spans } = createCapturedClient();
  const openai = wrapOpenAI({
    chat: {
      completions: {
        async create(params) {
          return {
            model: params.model,
            usage: { prompt_tokens: 30, completion_tokens: 20, total_tokens: 50 },
          };
        },
      },
    },
  });
  await openai.chat.completions.create({ model: 'gpt-4o', messages: [] });
  const llm = spans.find((s) => s.kind === 'llm');
  assert.ok(llm);
  assert.equal(llm.total_tokens, 50);

  const redis = instrumentRedis({
    async get(key) {
      return `val:${key}`;
    },
  });
  const val = await redis.get('session:1');
  assert.equal(val, 'val:session:1');
});

test('Express middleware captures and redacts JSON input and output payloads', async () => {
  const { spans } = createCapturedClient();
  const mw = obzivMiddleware();

  const res = new EventEmitter();
  res.statusCode = 201;
  res.headers = { 'content-type': 'application/json' };
  res.setHeader = (k, v) => {
    res.headers[k.toLowerCase()] = v;
  };
  res.getHeader = (k) => res.headers[k.toLowerCase()];
  res.json = (body) => body;

  const req = {
    method: 'POST',
    path: '/v1/login',
    headers: { 'content-type': 'application/json' },
    body: { email: 'ada@obziv.com', password: 'supersecretpassword' },
  };

  mw(req, res, () => {
    res.json({ ok: true, access_token: 'tok_live_123' });
    res.emit('finish');
  });

  assert.equal(spans.length, 1);
  assert.deepEqual(spans[0].input_payload, { email: 'ada@obziv.com', password: '***REDACTED***' });
  assert.deepEqual(spans[0].output_payload, { ok: true, access_token: '***REDACTED***' });
});

test('AsyncLocalStorage isolates concurrent jobs and nests observe/db/llm spans under parent trace', async () => {
  const { spans } = createCapturedClient();
  const computeScore = observe(
    async (id) => {
      await traceDbQuery('sqlite', 'SELECT * FROM invoices WHERE id = ?', async () => {
        await new Promise((r) => setTimeout(r, 15));
        return [{ id }];
      });
      return id * 2;
    },
    { name: 'billing.compute_score' }
  );

  const [r1, r2] = await Promise.all([
    observeJob('CRON sync_batch_a', async () => {
      await new Promise((r) => setTimeout(r, 10));
      return computeScore(1);
    }),
    observeJob('CRON sync_batch_b', async () => {
      return computeScore(2);
    }),
  ]);

  assert.equal(r1, 2);
  assert.equal(r2, 4);

  const workerSpans = spans.filter((s) => s.kind === 'worker');
  assert.equal(workerSpans.length, 2);
  assert.notEqual(workerSpans[0].traceId, workerSpans[1].traceId);

  for (const w of workerSpans) {
    const childObserve = spans.find((s) => s.name === 'billing.compute_score' && s.traceId === w.traceId);
    const childDb = spans.find((s) => s.kind === 'db' && s.traceId === w.traceId);
    assert.ok(childObserve, 'observe span should attach to parent worker trace');
    assert.equal(childObserve.parent_span_id, w.span_id);
    assert.ok(childDb, 'db span should attach to parent worker trace');
    assert.equal(childDb.parent_span_id, childObserve.span_id);
  }
  assert.equal(obzivFastify[Symbol.for('skip-override')], true);
});
