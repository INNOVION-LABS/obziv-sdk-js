<p align="center">
  <a href="https://obziv.com">
    <img src="https://raw.githubusercontent.com/INNOVION-LABS/obziv-sdk-js/main/.github/assets/banner.svg" alt="Obziv JavaScript / TypeScript SDK" width="100%" />
  </a>
</p>

<p align="center">
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-js/releases"><img src="https://img.shields.io/github/v/release/INNOVION-LABS/obziv-sdk-js?style=flat-square&color=D8CBB3&labelColor=1E1E1C" alt="Release" /></a>
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-js/actions/workflows/publish.yml"><img src="https://img.shields.io/github/actions/workflow/status/INNOVION-LABS/obziv-sdk-js/publish.yml?style=flat-square&label=CI&labelColor=1E1E1C" alt="CI" /></a>
  <a href="https://docs.obziv.com/sdks/nodejs"><img src="https://img.shields.io/badge/docs-docs.obziv.com-D8CBB3?style=flat-square&labelColor=1E1E1C" alt="Docs" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-48C78E?style=flat-square&labelColor=1E1E1C" alt="MIT License" /></a>
</p>

Official zero-dependency TypeScript and Node.js SDK for [Obziv](https://obziv.com): distributed tracing, Express / Fastify / Next.js / NestJS / Hono / Koa middleware, automatic outbound `fetch` and database instrumentation, LLM telemetry (OpenAI, Anthropic, Gemini, Vercel AI SDK, LangChain), structured logs, and source-correlated error tracking.

## Features

- **Distributed Tracing & W3C `traceparent`**: Automatic end-to-end trace propagation across HTTP servers, outbound requests, and background workers.
- **Exact Source Attribution**: Captures caller `file_path:line_number` and local source context (`+/-5` lines) on database, HTTP, and error spans so issues jump straight to the offending line.
- **Automatic PII & Secret Redaction**: Strips passwords, API keys, bearer tokens, cookies, and sensitive query parameters before leaving your service.
- **Non-Blocking Async Batching**: Bounded in-memory queue with background flushing and graceful shutdown so telemetry never slows down user requests.
- **Zero-Config Production Defaults**: Defaults to `https://ingest.obziv.com` and reads `OBZIV_API_KEY`, `OBZIV_SERVICE_NAME`, and `OBZIV_ENVIRONMENT` from environment variables.

## Prerequisites: Get Your API Key

Before installing, you need an Obziv project API key (`OBZIV_API_KEY`):

1. Create a free account at [obziv.com/register](https://obziv.com/register) (or sign in at [obziv.com/login](https://obziv.com/login)).
2. Create a project inside your workspace.
3. Open **Project -> API Keys & Ingestion** and generate an API key (`obz_live_...`).
4. Set `OBZIV_API_KEY` in your environment before starting your app.

## Installation

```bash
# npm
npm install obziv

# Or install directly from GitHub v0.1.2 release
npm install github:INNOVION-LABS/obziv-sdk-js#v0.1.2
```

## Quickstart (Express / Node.js)

```ts
import express from "express";
import { ObzivClient, obzivExpressMiddleware } from "obziv";

const obziv = new ObzivClient({
  apiKey: process.env.OBZIV_API_KEY,
  serviceName: "checkout-api",
  environment: process.env.OBZIV_ENVIRONMENT || "production",
});

const app = express();
app.use(express.json());
app.use(obzivExpressMiddleware(obziv));

app.get("/orders/:id", async (req, res) => {
  const order = await obziv.traceDb("postgresql", "SELECT * FROM orders WHERE id = $1", async () => {
    return { id: req.params.id, status: "paid" };
  });
  res.json(order);
});
```

## Next.js, Fastify, Hono, Koa & NestJS

```ts
// Next.js App Router
import { withObziv } from "obziv";
export const GET = withObziv(obziv, async (req) => Response.json({ ok: true }));

// Fastify
import { obzivFastifyPlugin } from "obziv";
fastify.register(obzivFastifyPlugin, { client: obziv });

// Hono
import { obzivHonoMiddleware } from "obziv";
app.use("*", obzivHonoMiddleware(obziv));
```

## LLM & Database Instrumentation

```ts
import OpenAI from "openai";
import { wrapOpenAI, instrumentPg, instrumentRedis } from "obziv";

const openai = wrapOpenAI(new OpenAI(), obziv);
instrumentPg(pool, obziv);
instrumentRedis(redisClient, obziv);
```

## Configuration

| Environment Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `OBZIV_API_KEY` | Yes | - | Project API key (`obz_live_...`) from your Obziv dashboard |
| `OBZIV_SERVICE_NAME` | No | App default | Logical service name displayed in Obziv |
| `OBZIV_ENVIRONMENT` | No | `production` | Environment name (`production`, `staging`, `development`) |
| `OBZIV_INGEST_URL` | No | `https://ingest.obziv.com` | Collector endpoint URL |

## Documentation & Support

- Full SDK reference: [docs.obziv.com/sdks/nodejs](https://docs.obziv.com/sdks/nodejs)
- Issues & feature requests: [GitHub Issues](https://github.com/INNOVION-LABS/obziv-sdk-js/issues)
- Security disclosures: `security@obziv.com`

## License

MIT License. See [LICENSE](LICENSE) for details.
