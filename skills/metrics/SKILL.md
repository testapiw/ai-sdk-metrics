---
name: metrics
description: Add or change metrics in a Go service with github.com/testapiw/ai-sdk-metrics — counters, gauges, histograms with labels, standard HTTP/outbound/queue/job observers, /metrics for Prometheus/VictoriaMetrics, Grafana dashboard, push over UDP. Use when instrumenting code, adding a metric, exposing /metrics, wiring Grafana or choosing labels and buckets.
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

Standard observers — always use these for HTTP, external APIs, queue and jobs, so the
Grafana dashboard (`grafana/service-overview.json`) works unchanged:

```go
httpx.Stack(httpx.Options{Observe: metrics.NewHTTPServer(reg).Observe}, mux)

out := metrics.NewOutbound(reg)                         // one per process
pay, _ := httpc.New(httpc.Config{Service: "stripe", Observer: out /* … */})
out.Circuit("stripe", pay.CircuitState)

q.Consume(ctx, queue.Subscription{Group: "mailer", Observer: metrics.NewQueue(reg) /* … */}, h)
s := scheduler.New(scheduler.Config{Observer: metrics.NewJobs(reg)})
```

Create each standard observer once per registry (names are registered once).

## Grafana

Grafana reads from a store: Prometheus or VictoriaMetrics scraping `/metrics` (or receiving
the Influx push), or Grafana Alloy → Grafana Cloud. Import `grafana/service-overview.json`
from the module directory (`go list -m -f '{{.Dir}}' github.com/testapiw/ai-sdk-metrics`).
When you add a business metric worth a panel, add the panel to the service's own dashboard,
not to the shared one.

## Testing

Read back with `counter.Value()`, `gauge.Value()`, or `reg.WriteText(&buf)` and
`strings.Contains(buf.String(), `name{label="v"} 1`)`.

## Do not

- Do not send one UDP packet per event (StatsD style); do not add locks around metrics.
- Do not build label values with `fmt.Sprint`/`strconv.Itoa` on hot paths
  (use `httpx.Code(status)` for status codes).
- Do not create a Registry per request or per component instance.
