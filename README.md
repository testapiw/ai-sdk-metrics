# ai-sdk-metrics

In-process metrics for Go with lock-free hot paths: counters, gauges and histograms
with labels, exposed for Prometheus (pull) and pushed as Influx line protocol over
UDP/unixgram. Standard library only.

```
go get github.com/testapiw/ai-sdk-metrics@latest
```

## Purpose

Count everything on the hot path at the cost of an atomic add, and pay for formatting
only when somebody reads. Write side and read side are separate (CQRS): requests only
increment; scrapes and pushes only read.

## How it works

```mermaid
flowchart LR
    subgraph write["write side (every request)"]
      W1["vec.With(route, method, code)"] --> L["copy-on-write map<br/>one atomic load, 0 alloc"]
      L --> S["series<br/>atomic counters / buckets"]
    end
    subgraph read["read side (rare)"]
      OC["OnCollect hooks<br/>(refresh gauges)"] --> E
      S --> E["sorted snapshot"]
      E --> P["WriteText / ServeHTTP<br/>Prometheus text 0.0.4"]
      E --> I["Pusher: Influx line protocol<br/>every N s → UDP / unixgram"]
    end
    P --> PR["Prometheus / VictoriaMetrics<br/>scrape /metrics"]
    I --> TG["Telegraf / VictoriaMetrics /<br/>InfluxDB UDP listener"]
```

## Why aggregate in process, not one UDP packet per event (StatsD style)

An atomic add costs ~5–100 ns; a `sendto` per event costs 1–5 µs and a context switch.
A service that handles 50 000 req/s would send 100 000+ packets/s just for two metrics.
Aggregating in memory and exporting the totals every 10 s (push) or on scrape (pull)
costs nothing on the request path, loses nothing when the collector restarts
(counters are cumulative), and keeps histograms exact.

- **Pull** (`/metrics`): the default; mount it on an internal listener.
- **Push** (`Pusher`): when the process cannot be scraped (batch jobs, NAT) or to feed
  an Influx-compatible store; packed into datagrams up to 1400 bytes (32 KiB local).

## Use

```go
reg := metrics.NewRegistry()
reqs := reg.CounterVec("http_requests_total", "HTTP requests.", "route", "method", "code")
dur  := reg.HistogramVec("http_request_duration_seconds", "Latency.", metrics.DurationBuckets, "route", "method")
up   := reg.Gauge("build_info", "Build.")
reg.GaugeFunc("queue_length", "Jobs waiting.", func() float64 { return float64(q.Len()) })
reg.OnCollect(func() { breaker.With("pay").Set(float64(client.CircuitState())) })

reqs.With(route, method, code).Inc()
dur.With(route, method).ObserveDuration(d)

internal.Handle("GET /metrics", reg)                      // pull
go (&metrics.Pusher{Registry: reg, Addr: "udp://127.0.0.1:8089"}).Run(ctx) // push
```

## Limits and safety

- Up to `MaxLabels` (6) labels; label values must have low cardinality (route patterns,
  not paths). After `DefaultMaxSeries` (2000) combinations per metric, new ones are
  counted in one series with all values `"_other"` — memory stays bounded.
- Misuse panics at registration (bad name, duplicate, unsorted buckets) or on a wrong
  number of label values — programming errors surface in tests.
- Histogram `_count` always equals the `+Inf` bucket.

## Performance (4-core laptop)

| | 1 core | 8 goroutines | allocs |
|---|---|---|---|
| `CounterVec.With(3 labels).Inc()` | 225 ns | 98 ns | 0 |
| `HistogramVec.With(2 labels).Observe()` | 232 ns | 117 ns | 0 |

Keep the `Counter` returned by `With` when labels are fixed: then `Inc` is one atomic add.

## For AI agents

Skill: [`skills/metrics/SKILL.md`](skills/metrics/SKILL.md).

License: MIT.
