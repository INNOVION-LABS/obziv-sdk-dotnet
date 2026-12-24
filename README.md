<p align="center">
  <a href="https://obziv.com">
    <img src="https://raw.githubusercontent.com/INNOVION-LABS/obziv-sdk-dotnet/main/.github/assets/banner.svg" alt="Obziv .NET SDK" width="100%" />
  </a>
</p>

<p align="center">
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-dotnet/releases"><img src="https://img.shields.io/github/v/release/INNOVION-LABS/obziv-sdk-dotnet?style=flat-square&color=D8CBB3&labelColor=1E1E1C" alt="Release" /></a>
  <a href="https://github.com/INNOVION-LABS/obziv-sdk-dotnet/actions/workflows/publish.yml"><img src="https://img.shields.io/github/actions/workflow/status/INNOVION-LABS/obziv-sdk-dotnet/publish.yml?style=flat-square&label=CI&labelColor=1E1E1C" alt="CI" /></a>
  <a href="https://docs.obziv.com/sdks/dotnet"><img src="https://img.shields.io/badge/docs-docs.obziv.com-D8CBB3?style=flat-square&labelColor=1E1E1C" alt="Docs" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-48C78E?style=flat-square&labelColor=1E1E1C" alt="MIT License" /></a>
</p>

Official zero-dependency .NET 8 SDK for [Obziv](https://obziv.com): ASP.NET Core request tracing, Entity Framework Core & SQL spans, outbound HTTP calls, background worker spans, structured logs, metrics, and compile-time `[CallerFilePath]` / `[CallerLineNumber]` source attribution.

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
# NuGet
dotnet add package Obziv --version 0.1.1

# Or reference the v0.1.1 source directly
git clone --branch v0.1.1 https://github.com/INNOVION-LABS/obziv-sdk-dotnet.git
```

## Quickstart (ASP.NET Core)

```csharp
using Obziv;

var obziv = ObzivClient.Init(new ObzivOptions(
    ApiKey: Environment.GetEnvironmentVariable("OBZIV_API_KEY"),
    ServiceName: "orders-dotnet",
    Environment: Environment.GetEnvironmentVariable("OBZIV_ENVIRONMENT") ?? "production"
));

// Trace a database operation (automatically captures caller file & line number)
var orders = await obziv.TraceDbAsync("postgresql", "SELECT * FROM orders WHERE active = true", async () =>
{
    return await db.Orders.Where(o => o.Active).ToListAsync();
});

// Trace outbound HTTP & background workers
await obziv.TraceExternalAsync("POST", "https://api.stripe.com/v1/charges", async () =>
{
    return await httpClient.PostAsJsonAsync("/v1/charges", payload);
});

await obziv.RecordMetricAsync("checkout.latency", 42.5, "ms", "histogram");
await obziv.FlushAsync();
```

## Configuration

| Environment Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `OBZIV_API_KEY` | Yes | - | Project API key (`obz_live_...`) from your Obziv dashboard |
| `OBZIV_SERVICE_NAME` | No | App default | Logical service name displayed in Obziv |
| `OBZIV_ENVIRONMENT` | No | `production` | Environment name (`production`, `staging`, `development`) |
| `OBZIV_INGEST_URL` | No | `https://ingest.obziv.com` | Collector endpoint URL |

## Documentation & Support

- Full SDK reference: [docs.obziv.com/sdks/dotnet](https://docs.obziv.com/sdks/dotnet)
- Issues & feature requests: [GitHub Issues](https://github.com/INNOVION-LABS/obziv-sdk-dotnet/issues)
- Security disclosures: `security@obziv.com`

## License

MIT License. See [LICENSE](LICENSE) for details.
