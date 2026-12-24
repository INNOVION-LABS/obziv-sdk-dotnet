using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Json;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;

namespace Obziv;

public sealed record ObzivOptions(
    string? ApiKey = null,
    string? IngestUrl = null,
    string? ServiceName = null,
    string? Environment = null,
    IReadOnlyCollection<string>? IgnorePaths = null,
    bool BackgroundFlush = true
);

public sealed class ObzivSpan
{
    [JsonPropertyName("trace_id")] public string TraceId { get; set; } = "";
    [JsonPropertyName("span_id")] public string SpanId { get; set; } = "";
    [JsonPropertyName("parent_span_id"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ParentSpanId { get; set; }
    [JsonPropertyName("name")] public string Name { get; set; } = "";
    [JsonPropertyName("kind")] public string Kind { get; set; } = "internal";
    [JsonPropertyName("start_time")] public string StartTime { get; set; } = "";
    [JsonPropertyName("end_time")] public string EndTime { get; set; } = "";
    [JsonPropertyName("duration_ms")] public double DurationMs { get; set; }
    [JsonPropertyName("status_code")] public string StatusCode { get; set; } = "OK";
    [JsonPropertyName("error_message"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ErrorMessage { get; set; }
    [JsonPropertyName("file_path"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? FilePath { get; set; }
    [JsonPropertyName("line_number"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? LineNumber { get; set; }
    [JsonPropertyName("function_name"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? FunctionName { get; set; }
    [JsonPropertyName("attributes")] public Dictionary<string, object?> Attributes { get; set; } = new();
    [JsonPropertyName("input_payload"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public object? InputPayload { get; set; }
    [JsonPropertyName("output_payload"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public object? OutputPayload { get; set; }
}

/// <summary>
/// Zero-dependency .NET 8 SDK for Obziv observability, ASP.NET Core tracing, background jobs, and DB/AI monitoring.
/// </summary>
public sealed class ObzivClient : IDisposable
{
    public const string Version = "0.1.1";
    public const string DefaultIngestUrl = "https://ingest.obziv.com";

    private static readonly HashSet<string> DefaultIgnorePaths = new(StringComparer.OrdinalIgnoreCase)
    {
        "/health", "/health/", "/healthz", "/healthz/",
        "/ready", "/ready/", "/livez", "/livez/",
        "/metrics", "/metrics/"
    };

    private static readonly string[] SensitiveKeys =
    {
        "authorization", "api_key", "apikey", "token", "secret", "password", "passwd", "pwd",
        "x-api-key", "cookie", "set-cookie", "credit_card", "card_number", "cvv", "ssn",
        "private_key", "jwt", "session", "bearer", "pin"
    };

    private static readonly Regex SensitiveJsonRe = new(
        @"(""[^""]*(?:password|passwd|pwd|secret|token|api_?key|authorization|cookie|credit_?card|card_?number|cvv|ssn|private_?key|jwt|session|bearer)[^""]*""\s*:\s*)(""[^""\\]*(?:\\.[^""\\]*)*""|[^,}\]\s]+)",
        RegexOptions.IgnoreCase | RegexOptions.Compiled
    );

    private static readonly Regex SensitiveKvRe = new(
        @"\b([a-z0-9_.-]*(?:password|passwd|pwd|secret|token|api_?key|authorization|cookie|credit_?card|card_?number|cvv|ssn|private_?key|jwt|session|bearer)[a-z0-9_.-]*\s*[:=]\s*)([^\s&;,""'`]+)",
        RegexOptions.IgnoreCase | RegexOptions.Compiled
    );

    private static readonly Regex SensitiveBearerRe = new(
        @"\bBearer\s+[A-Za-z0-9._~+/=-]{8,}",
        RegexOptions.IgnoreCase | RegexOptions.Compiled
    );

    private static readonly AsyncLocal<(string TraceId, string SpanId)?> ActiveContext = new();
    public static ObzivClient? Instance { get; private set; }

    private readonly string _apiKey;
    private readonly string _ingestUrl;
    private readonly string _serviceName;
    private readonly string _environment;
    private readonly HashSet<string> _ignorePaths;
    private readonly HttpClient _http;
    private readonly ConcurrentDictionary<string, ConcurrentQueue<ObzivSpan>> _buffer = new();
    private readonly Timer? _flusher;
    private int _bufferedCount;
    private long _lastIngestErrorUnix;

    public ObzivClient(ObzivOptions? options = null, HttpClient? httpClient = null)
    {
        _apiKey = (options?.ApiKey ?? System.Environment.GetEnvironmentVariable("OBZIV_API_KEY") ?? "").Trim();
        var url = options?.IngestUrl ?? System.Environment.GetEnvironmentVariable("OBZIV_INGEST_URL") ?? DefaultIngestUrl;
        _ingestUrl = url.TrimEnd('/');
        _serviceName = options?.ServiceName ?? System.Environment.GetEnvironmentVariable("OBZIV_SERVICE_NAME") ?? "dotnet-service";
        _environment = options?.Environment ?? System.Environment.GetEnvironmentVariable("OBZIV_ENVIRONMENT") ?? "production";
        _ignorePaths = options?.IgnorePaths is not null
            ? new HashSet<string>(options.IgnorePaths, StringComparer.OrdinalIgnoreCase)
            : DefaultIgnorePaths;
        _http = httpClient ?? new HttpClient { Timeout = TimeSpan.FromSeconds(4) };

        var bgFlush = options?.BackgroundFlush ?? true;
        if (bgFlush && !string.IsNullOrEmpty(_apiKey))
        {
            _flusher = new Timer(_ => _ = FlushAsync(), null, TimeSpan.FromMilliseconds(1500), TimeSpan.FromMilliseconds(1500));
        }
    }

    public static ObzivClient Init(ObzivOptions? options = null)
    {
        Instance = new ObzivClient(options);
        AppDomain.CurrentDomain.ProcessExit += (_, _) => Instance?.FlushAsync().GetAwaiter().GetResult();
        return Instance;
    }

    public static (string TraceId, string SpanId)? CurrentTrace => ActiveContext.Value;

    public static bool IsSensitiveKey(string key)
    {
        var kl = key.ToLowerInvariant();
        return SensitiveKeys.Any(sk => kl.Contains(sk, StringComparison.Ordinal));
    }

    public static string RedactText(string text)
    {
        if (string.IsNullOrEmpty(text)) return "";
        var outStr = SensitiveJsonRe.Replace(text, "$1\"***REDACTED***\"");
        outStr = SensitiveKvRe.Replace(outStr, "$1***REDACTED***");
        outStr = SensitiveBearerRe.Replace(outStr, "Bearer ***REDACTED***");
        return outStr;
    }

    public static string SanitizeQueryString(string? rawQuery)
    {
        if (string.IsNullOrWhiteSpace(rawQuery)) return "";
        var q = rawQuery.StartsWith('?') ? rawQuery[1..] : rawQuery;
        var parts = q.Split('&', StringSplitOptions.RemoveEmptyEntries);
        var cleaned = new List<string>(parts.Length);
        foreach (var part in parts)
        {
            var eq = part.IndexOf('=');
            if (eq < 0)
            {
                cleaned.Add(part);
                continue;
            }
            var rawKey = part[..eq];
            var decodedKey = Uri.UnescapeDataString(rawKey);
            cleaned.Add(IsSensitiveKey(decodedKey) ? $"{rawKey}=***REDACTED***" : part);
        }
        return string.Join('&', cleaned);
    }

    public static string SanitizeUrl(string? rawUrl)
    {
        if (string.IsNullOrWhiteSpace(rawUrl)) return "";
        if (!Uri.TryCreate(rawUrl.Trim(), UriKind.Absolute, out var uri))
        {
            return RedactText(rawUrl);
        }
        var portPart = uri.IsDefaultPort ? "" : $":{uri.Port}";
        var qs = SanitizeQueryString(uri.Query);
        return $"{uri.Scheme}://{uri.Host}{portPart}{uri.AbsolutePath}{(qs.Length > 0 ? "?" + qs : "")}";
    }

    private static string? ExtractJsonError(object? raw)
    {
        if (raw is null) return null;
        if (raw is string s && !string.IsNullOrWhiteSpace(s))
        {
            try
            {
                using var doc = JsonDocument.Parse(s);
                if (doc.RootElement.ValueKind == JsonValueKind.Object)
                {
                    foreach (var k in new[] { "error", "message", "detail" })
                    {
                        if (doc.RootElement.TryGetProperty(k, out var prop) && prop.ValueKind == JsonValueKind.String)
                        {
                            var msg = prop.GetString()?.Trim();
                            if (!string.IsNullOrEmpty(msg)) return msg.Length > 400 ? msg[..400] : msg;
                        }
                    }
                }
            }
            catch { }
        }
        return null;
    }

    public static object? SanitizePayload(object? value, int maxChars = 2000)
    {
        if (value is null) return null;
        if (value is string s)
        {
            var trimmed = s.Trim();
            if (trimmed.Length == 0) return null;
            try
            {
                using var doc = JsonDocument.Parse(trimmed);
                return SanitizeJsonElement(doc.RootElement);
            }
            catch
            {
                var redacted = RedactText(trimmed);
                return redacted.Length > maxChars ? redacted[..maxChars] + "...(truncated)" : redacted;
            }
        }
        if (value is IDictionary<string, object?> dict)
        {
            var cleaned = new Dictionary<string, object?>();
            foreach (var kv in dict)
            {
                cleaned[kv.Key] = IsSensitiveKey(kv.Key)
                    ? "***REDACTED***"
                    : SanitizePayload(kv.Value, maxChars);
            }
            return cleaned;
        }
        try
        {
            var elem = JsonSerializer.SerializeToElement(value);
            return SanitizeJsonElement(elem);
        }
        catch
        {
            return null;
        }
    }

    private static object? SanitizeJsonElement(JsonElement el)
    {
        if (el.ValueKind == JsonValueKind.Object)
        {
            var obj = new Dictionary<string, object?>();
            foreach (var p in el.EnumerateObject())
            {
                obj[p.Name] = IsSensitiveKey(p.Name)
                    ? "***REDACTED***"
                    : SanitizeJsonElement(p.Value);
            }
            return obj;
        }
        return el.ValueKind switch
        {
            JsonValueKind.Array => el.EnumerateArray().Take(20).Select(SanitizeJsonElement).ToList(),
            JsonValueKind.String => el.GetString(),
            JsonValueKind.Number => el.TryGetInt64(out var l) ? l : el.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            _ => null
        };
    }

    public void RecordSpan(ObzivSpan span)
    {
        if (string.IsNullOrEmpty(_apiKey)) return;
        if (Interlocked.CompareExchange(ref _bufferedCount, 0, 0) >= 5000) return;
        if (string.IsNullOrEmpty(span.TraceId))
        {
            span.TraceId = ActiveContext.Value?.TraceId ?? $"trc_net_{Guid.NewGuid():N}"[..20];
        }
        var q = _buffer.GetOrAdd(span.TraceId, _ => new ConcurrentQueue<ObzivSpan>());
        q.Enqueue(span);
        if (Interlocked.Increment(ref _bufferedCount) >= 50)
        {
            _ = FlushAsync();
        }
    }

    private static string? NormalizeSourcePath(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw)) return null;
        var norm = raw.Replace('\\', '/');
        var cwd = Environment.CurrentDirectory.Replace('\\', '/').TrimEnd('/');
        if (!string.IsNullOrEmpty(cwd) && norm.StartsWith(cwd + "/", StringComparison.OrdinalIgnoreCase))
        {
            return norm[(cwd.Length + 1)..];
        }
        return norm;
    }

    public async Task<T> TraceSpanAsync<T>(
        string name,
        string kind,
        Func<Task<T>> action,
        Dictionary<string, object?>? attributes = null,
        [CallerFilePath] string? callerFile = null,
        [CallerLineNumber] int callerLine = 0,
        [CallerMemberName] string? callerMember = null)
    {
        var prev = ActiveContext.Value;
        var traceId = prev?.TraceId ?? $"trc_net_{Guid.NewGuid():N}"[..20];
        var spanId = $"spn_{Guid.NewGuid():N}"[..16];
        ActiveContext.Value = (traceId, spanId);
        var startUtc = DateTimeOffset.UtcNow;
        var sw = Stopwatch.StartNew();
        Exception? err = null;
        try
        {
            return await action();
        }
        catch (Exception ex)
        {
            err = ex;
            throw;
        }
        finally
        {
            sw.Stop();
            ActiveContext.Value = prev;
            var (errFile, errLine) = ExtractLocation(err);
            RecordSpan(new ObzivSpan
            {
                TraceId = traceId,
                SpanId = spanId,
                ParentSpanId = prev?.SpanId,
                Name = name,
                Kind = kind,
                StartTime = UtcIso(startUtc),
                EndTime = UtcIso(DateTimeOffset.UtcNow),
                DurationMs = Math.Round(sw.Elapsed.TotalMilliseconds, 2),
                StatusCode = err is not null ? "ERROR" : "OK",
                ErrorMessage = err is not null ? $"{err.GetType().Name}: {err.Message}" : null,
                FilePath = errFile ?? NormalizeSourcePath(callerFile),
                LineNumber = errLine ?? (callerLine > 0 ? callerLine : null),
                FunctionName = callerMember,
                Attributes = attributes is not null ? new Dictionary<string, object?>(attributes) : new()
            });
        }
    }

    public async Task<T> ObserveJobAsync<T>(
        string name,
        Func<Task<T>> action,
        Dictionary<string, object?>? attributes = null,
        [CallerFilePath] string? callerFile = null,
        [CallerLineNumber] int callerLine = 0,
        [CallerMemberName] string? callerMember = null)
    {
        var spanName = (name.StartsWith("JOB ", StringComparison.Ordinal) || name.StartsWith("CRON ", StringComparison.Ordinal))
            ? name : $"JOB {name}";
        var prev = ActiveContext.Value;
        var traceId = $"trc_job_{Guid.NewGuid():N}"[..20];
        var spanId = $"spn_job_{Guid.NewGuid():N}"[..20];
        ActiveContext.Value = (traceId, spanId);
        var startUtc = DateTimeOffset.UtcNow;
        var sw = Stopwatch.StartNew();
        Exception? err = null;
        try
        {
            return await action();
        }
        catch (Exception ex)
        {
            err = ex;
            throw;
        }
        finally
        {
            sw.Stop();
            ActiveContext.Value = prev;
            var attrs = new Dictionary<string, object?> { ["process.component"] = "worker" };
            if (attributes is not null)
            {
                foreach (var kv in attributes) attrs[kv.Key] = kv.Value;
            }
            var (errFile, errLine) = ExtractLocation(err);
            RecordSpan(new ObzivSpan
            {
                TraceId = traceId,
                SpanId = spanId,
                Name = spanName,
                Kind = "worker",
                StartTime = UtcIso(startUtc),
                EndTime = UtcIso(DateTimeOffset.UtcNow),
                DurationMs = Math.Round(sw.Elapsed.TotalMilliseconds, 2),
                StatusCode = err is not null ? "ERROR" : "OK",
                ErrorMessage = err is not null ? $"{err.GetType().Name}: {err.Message}" : null,
                FilePath = errFile ?? NormalizeSourcePath(callerFile),
                LineNumber = errLine ?? (callerLine > 0 ? callerLine : null),
                FunctionName = callerMember,
                Attributes = attrs
            });
        }
    }

    public Task<T> TraceExternalAsync<T>(
        string method,
        string url,
        Func<Task<T>> action,
        [CallerFilePath] string? callerFile = null,
        [CallerLineNumber] int callerLine = 0,
        [CallerMemberName] string? callerMember = null)
    {
        var cleanUrl = SanitizeUrl(url);
        var host = "";
        var path = "/";
        if (Uri.TryCreate(cleanUrl, UriKind.Absolute, out var uri))
        {
            host = uri.Host;
            path = string.IsNullOrEmpty(uri.AbsolutePath) ? "/" : uri.AbsolutePath;
        }
        var upper = method.ToUpperInvariant();
        var name = string.IsNullOrEmpty(host) ? $"{upper} {path}" : $"{upper} {host}{path}";
        return TraceSpanAsync(name, "external", action, new Dictionary<string, object?>
        {
            ["http.method"] = upper,
            ["http.url"] = cleanUrl,
            ["http.host"] = host,
            ["http.path"] = path,
            ["process.component"] = "external"
        }, callerFile, callerLine, callerMember);
    }

    public void CaptureException(Exception ex, Dictionary<string, object?>? attributes = null)
    {
        var now = UtcIso(DateTimeOffset.UtcNow);
        var ctx = ActiveContext.Value;
        var attrs = new Dictionary<string, object?> { ["error.type"] = ex.GetType().FullName ?? ex.GetType().Name };
        if (attributes is not null)
        {
            foreach (var kv in attributes) attrs[kv.Key] = kv.Value;
        }
        var (file, line) = ExtractLocation(ex);
        RecordSpan(new ObzivSpan
        {
            TraceId = ctx?.TraceId ?? $"trc_err_{Guid.NewGuid():N}"[..20],
            SpanId = $"spn_err_{Guid.NewGuid():N}"[..20],
            ParentSpanId = ctx?.SpanId,
            Name = $"exception: {ex.GetType().Name}",
            Kind = "internal",
            StartTime = now,
            EndTime = now,
            DurationMs = 0.0,
            StatusCode = "ERROR",
            ErrorMessage = $"{ex.GetType().Name}: {ex.Message}",
            FilePath = file,
            LineNumber = line,
            Attributes = attrs
        });
    }

    public async Task<int> TraceHttpRequestAsync(
        string method,
        string path,
        IDictionary<string, string> headers,
        string? remoteIp,
        Func<Task<int>> next,
        object? requestPayload = null,
        Func<object?>? responsePayloadProvider = null)
    {
        var split = (path ?? "/").Split('?', 2);
        var pathOnly = split[0];
        var rawQuery = split.Length > 1 ? split[1] : "";
        if (pathOnly.StartsWith("/static/", StringComparison.OrdinalIgnoreCase) || _ignorePaths.Contains(pathOnly))
        {
            return await next();
        }

        var lower = headers.ToDictionary(kv => kv.Key.ToLowerInvariant(), kv => kv.Value);
        lower.TryGetValue("x-trace-id", out var tid);
        if (string.IsNullOrWhiteSpace(tid)) lower.TryGetValue("x-request-id", out tid);
        var traceId = string.IsNullOrWhiteSpace(tid) ? $"trc_net_{Guid.NewGuid():N}"[..20] : tid.Trim();
        var spanId = $"spn_root_{Guid.NewGuid():N}"[..21];

        var prev = ActiveContext.Value;
        ActiveContext.Value = (traceId, spanId);
        var startUtc = DateTimeOffset.UtcNow;
        var sw = Stopwatch.StartNew();
        var status = 500;
        Exception? err = null;

        try
        {
            status = await next();
            return status;
        }
        catch (Exception ex)
        {
            err = ex;
            throw;
        }
        finally
        {
            sw.Stop();
            ActiveContext.Value = prev;
            object? rawResp = null;
            if (responsePayloadProvider is not null)
            {
                try { rawResp = responsePayloadProvider(); } catch { }
            }
            string? errMsg = null;
            if (err is not null)
            {
                errMsg = $"{err.GetType().Name}: {err.Message}";
            }
            else if (status >= 500)
            {
                errMsg = ExtractJsonError(rawResp) ?? $"HTTP {status} on {method.ToUpperInvariant()} {pathOnly}";
            }
            var attrs = new Dictionary<string, object?>
            {
                ["http.method"] = method.ToUpperInvariant(),
                ["http.path"] = pathOnly,
                ["http.route"] = pathOnly,
                ["http.status_code"] = status,
                ["http.client_ip"] = ExtractClientIp(lower, remoteIp),
                ["http.user_agent"] = lower.TryGetValue("user-agent", out var ua) ? ua : null,
                ["http.referer"] = lower.TryGetValue("referer", out var referer) ? SanitizeUrl(referer) : null,
                ["process.component"] = "api"
            };
            var safeQs = SanitizeQueryString(rawQuery);
            if (!string.IsNullOrEmpty(safeQs))
            {
                attrs["http.query_string"] = safeQs;
            }
            var (file, line) = ExtractLocation(err);
            RecordSpan(new ObzivSpan
            {
                TraceId = traceId,
                SpanId = spanId,
                Name = $"{method.ToUpperInvariant()} {pathOnly}",
                Kind = "http",
                StartTime = UtcIso(startUtc),
                EndTime = UtcIso(DateTimeOffset.UtcNow),
                DurationMs = Math.Round(sw.Elapsed.TotalMilliseconds, 2),
                StatusCode = (err is not null || status >= 500) ? "ERROR" : "OK",
                ErrorMessage = errMsg,
                FilePath = file,
                LineNumber = line,
                Attributes = attrs,
                InputPayload = SanitizePayload(requestPayload),
                OutputPayload = SanitizePayload(rawResp)
            });
        }
    }

    public async Task<T> TraceDbAsync<T>(
        string dbSystem,
        string sql,
        Func<Task<T>> query,
        [CallerFilePath] string? callerFile = null,
        [CallerLineNumber] int callerLine = 0,
        [CallerMemberName] string? callerMember = null)
    {
        var startUtc = DateTimeOffset.UtcNow;
        var sw = Stopwatch.StartNew();
        Exception? err = null;
        try
        {
            return await query();
        }
        catch (Exception ex)
        {
            err = ex;
            throw;
        }
        finally
        {
            sw.Stop();
            var ctx = ActiveContext.Value;
            if (ctx is not null || err is not null)
            {
                var op = (sql ?? "").Trim().Split(' ', StringSplitOptions.RemoveEmptyEntries).FirstOrDefault()?.ToUpperInvariant() ?? "QUERY";
                var (errFile, errLine) = ExtractLocation(err);
                RecordSpan(new ObzivSpan
                {
                    TraceId = ctx?.TraceId ?? $"trc_db_{Guid.NewGuid():N}"[..19],
                    SpanId = $"spn_db_{Guid.NewGuid():N}"[..19],
                    ParentSpanId = ctx?.SpanId,
                    Name = op,
                    Kind = "db",
                    StartTime = UtcIso(startUtc),
                    EndTime = UtcIso(DateTimeOffset.UtcNow),
                    DurationMs = Math.Round(sw.Elapsed.TotalMilliseconds, 2),
                    StatusCode = err is not null ? "ERROR" : "OK",
                    ErrorMessage = err is not null ? $"{err.GetType().Name}: {err.Message}" : null,
                    FilePath = errFile ?? NormalizeSourcePath(callerFile),
                    LineNumber = errLine ?? (callerLine > 0 ? callerLine : null),
                    FunctionName = callerMember,
                    Attributes = new Dictionary<string, object?>
                    {
                        ["db.system"] = dbSystem,
                        ["db.operation"] = op,
                        ["db.statement"] = sql is not null && sql.Length > 500 ? sql[..500] : sql,
                        ["process.component"] = "db"
                    }
                });
            }
        }
    }

    public Task RecordMetricAsync(string name, double value, string unit = "", string type = "gauge", Dictionary<string, object?>? attributes = null, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(_apiKey)) return Task.CompletedTask;
        return PostJsonAsync("/api/v1/telemetry/metrics", new
        {
            service_name = _serviceName,
            environment = _environment,
            metrics = new[]
            {
                new
                {
                    name,
                    value,
                    unit,
                    type,
                    timestamp = UtcIso(DateTimeOffset.UtcNow),
                    attributes = attributes ?? new Dictionary<string, object?>()
                }
            }
        }, ct);
    }

    public Task RecordLogAsync(string level, string message, Dictionary<string, object?>? attributes = null, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(_apiKey)) return Task.CompletedTask;
        var ctx = ActiveContext.Value;
        return PostJsonAsync("/api/v1/telemetry/logs", new
        {
            service_name = _serviceName,
            environment = _environment,
            logs = new[]
            {
                new
                {
                    level = level.ToUpperInvariant(),
                    message,
                    timestamp = UtcIso(DateTimeOffset.UtcNow),
                    trace_id = ctx?.TraceId,
                    span_id = ctx?.SpanId,
                    attributes = attributes ?? new Dictionary<string, object?>()
                }
            }
        }, ct);
    }

    public async Task FlushAsync(CancellationToken ct = default)
    {
        foreach (var tid in _buffer.Keys.ToList())
        {
            if (!_buffer.TryRemove(tid, out var queue)) continue;
            var spans = queue.ToList();
            if (spans.Count == 0) continue;
            if (Interlocked.Add(ref _bufferedCount, -spans.Count) < 0)
            {
                Interlocked.Exchange(ref _bufferedCount, 0);
            }
            var root = spans.FirstOrDefault(s => s.ParentSpanId is null) ?? spans[0];
            await PostJsonAsync("/api/v1/telemetry/ingest", new
            {
                trace_id = tid,
                name = root.Name,
                service_name = _serviceName,
                environment = _environment,
                spans
            }, ct);
        }
    }

    private async Task PostJsonAsync(string path, object payload, CancellationToken ct)
    {
        using var req = new HttpRequestMessage(HttpMethod.Post, $"{_ingestUrl}{path}");
        req.Headers.Add("X-API-Key", _apiKey);
        req.Headers.TryAddWithoutValidation("User-Agent", $"obziv-sdk-dotnet/{Version}");
        req.Content = JsonContent.Create(payload);
        try
        {
            using var resp = await _http.SendAsync(req, ct);
            if ((int)resp.StatusCode >= 400)
            {
                var now = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
                var prev = Interlocked.Read(ref _lastIngestErrorUnix);
                if (now - prev >= 60 && Interlocked.CompareExchange(ref _lastIngestErrorUnix, now, prev) == prev)
                {
                    var body = (await resp.Content.ReadAsStringAsync(ct)).Trim();
                    var detail = ExtractJsonError(body) ?? body;
                    if (detail.Length > 320) detail = detail[..320];
                    Console.Error.WriteLine($"[Obziv] Telemetry rejected (HTTP {(int)resp.StatusCode}): {(string.IsNullOrEmpty(detail) ? resp.StatusCode.ToString() : detail)}");
                }
            }
        }
        catch { }
    }

    private static string UtcIso(DateTimeOffset dt) => dt.UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.ffffffZ");

    private static (string? File, int? Line) ExtractLocation(Exception? ex)
    {
        if (ex is null) return (null, null);
        var st = new StackTrace(ex, true);
        var frame = st.GetFrame(0);
        if (frame is null) return (null, null);
        var file = frame.GetFileName();
        var line = frame.GetFileLineNumber();
        return (string.IsNullOrWhiteSpace(file) ? null : file, line > 0 ? line : null);
    }

    public static string ExtractClientIp(IDictionary<string, string> lowerHeaders, string? remoteIp)
    {
        var candidates = new List<string>();
        foreach (var h in new[] { "cf-connecting-ip", "true-client-ip" })
        {
            if (lowerHeaders.TryGetValue(h, out var v) && !string.IsNullOrWhiteSpace(v))
                candidates.Add(v.Trim());
        }
        if (lowerHeaders.TryGetValue("x-forwarded-for", out var xff) && !string.IsNullOrWhiteSpace(xff))
        {
            candidates.AddRange(xff.Split(',').Select(p => p.Trim()).Where(p => p.Length > 0));
        }
        if (lowerHeaders.TryGetValue("x-real-ip", out var real) && !string.IsNullOrWhiteSpace(real))
            candidates.Add(real.Trim());
        if (!string.IsNullOrWhiteSpace(remoteIp))
            candidates.Add(remoteIp.Trim());

        return candidates.FirstOrDefault(ip => !IsPrivateIp(ip)) ?? candidates.FirstOrDefault() ?? "";
    }

    private static bool IsPrivateIp(string raw)
    {
        if (!IPAddress.TryParse(raw, out var ip)) return true;
        if (ip.IsIPv4MappedToIPv6) ip = ip.MapToIPv4();
        if (IPAddress.IsLoopback(ip) || IPAddress.Any.Equals(ip) || IPAddress.IPv6Any.Equals(ip)) return true;
        var b = ip.GetAddressBytes();
        if (b.Length == 4)
        {
            return b[0] == 10
                || (b[0] == 172 && b[1] >= 16 && b[1] <= 31)
                || (b[0] == 192 && b[1] == 168)
                || (b[0] == 169 && b[1] == 254);
        }
        if (b.Length == 16)
        {
            return (b[0] & 0xfe) == 0xfc || (b[0] == 0xfe && (b[1] & 0xc0) == 0x80);
        }
        return false;
    }

    public void Dispose()
    {
        _flusher?.Dispose();
        try { FlushAsync().GetAwaiter().GetResult(); } catch { }
        _http.Dispose();
    }
}
