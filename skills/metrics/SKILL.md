---
name: metrics
description: Add or change metrics in a Go service with github.com/testapiw/ai-sdk-metrics — counters, gauges, histograms with labels, /metrics for Prometheus, push over UDP. Use when instrumenting code, adding a metric, exposing /metrics or choosing labels and buckets.
---

# metrics — instrumenting Go code

Module `github.com/testapiw/ai-sdk-metrics`, package `metrics`. Standard library only.

## Rules

1. One `*metrics.Registry` per process, created in `main` and passed down (or a field
   of the component). Register every metric once at start-up, never per request.
2. Names: `snake_case`, unit suffix, counters end in `_total`
   (`orders_paid_total`, `build_duration_seconds`, `queue_length`).
3. Labels: low cardinality only — route patterns, methods, status codes, service names,
   enum values. Never ids, paths with ids, emails, user input. Max 6 labels.
4. Durations in seconds (`ObserveDuration(d)`); sizes in bytes; money is not a metric label.
5. State kept elsewhere (pool sizes, breaker states, queue lengths): `GaugeFunc`,
   `CounterFunc`, or update gauges in `reg.OnCollect(func(){…})` — not on the hot path.
6. Expose `/metrics` on an internal listener (`127.0.0.1:9100`), not on the public port.

## Recipes

```go
reg := metrics.NewRegistry()

// counter with labels; With is lock-free and allocation-free
paid := reg.CounterVec("orders_paid_total", "Paid orders.", "provider")
paid.With("stripe").Inc()

// fixed labels: resolve once, then Inc is a single atomic add
stripe := paid.With("stripe")
stripe.Add(3)

// latency
lat := reg.HistogramVec("provider_call_seconds", "Provider latency.", nil, "provider") // nil → DurationBuckets
start := time.Now(); /* call */ lat.With("stripe").ObserveDuration(time.Since(start))

// custom buckets: strictly ascending upper bounds
size := reg.Histogram("upload_bytes", "Upload size.", []float64{1e4, 1e5, 1e6, 1e7})

// gauge
inflight := reg.Gauge("jobs_running", "Jobs running.")
inflight.Add(1); defer inflight.Add(-1)

// pull
internalMux.Handle("GET /metrics", reg)
// push (Influx line protocol, VictoriaMetrics: -influxListenAddr=:8089 -influxSkipSingleField)
go (&metrics.Pusher{Registry: reg, Addr: "udp://127.0.0.1:8089", Interval: 10 * time.Second}).Run(ctx)
```

HTTP server RED metrics with `github.com/testapiw/ai-sdk-http/httpx`:

```go
reqs := reg.CounterVec("http_requests_total", "HTTP requests.", "route", "method", "code")
dur := reg.HistogramVec("http_request_duration_seconds", "HTTP latency.", nil, "route", "method")
httpx.Stack(httpx.Options{Observe: func(route, method string, status int, d time.Duration) {
    reqs.With(route, method, httpx.Code(status)).Inc()
    dur.With(route, method).ObserveDuration(d)
}}, mux)
```

## Testing

Read back with `counter.Value()`, `gauge.Value()`, or `reg.WriteText(&buf)` and
`strings.Contains(buf.String(), `name{label="v"} 1`)`.

## Do not

- Do not send one UDP packet per event (StatsD style); do not add locks around metrics.
- Do not build label values with `fmt.Sprint`/`strconv.Itoa` on hot paths
  (use `httpx.Code(status)` for status codes).
- Do not create a Registry per request or per component instance.
