package metrics

import (
	"strconv"
	"sync"
	"time"
)

// Standard instrumentation with the metric names used by the Grafana dashboard
// (grafana/service-overview.json). Each type matches the observer of another
// ai-sdk module by method signature, without importing it.

// HTTPServer records http_requests_total{route,method,code} and
// http_request_duration_seconds{route,method}. Use h.Observe as httpx.Options.Observe.
type HTTPServer struct {
	reqs CounterVec
	dur  HistogramVec
}

func NewHTTPServer(r *Registry) *HTTPServer {
	return &HTTPServer{
		reqs: r.CounterVec("http_requests_total", "HTTP requests by route, method and status code.", "route", "method", "code"),
		dur:  r.HistogramVec("http_request_duration_seconds", "HTTP request duration.", DurationBuckets, "route", "method"),
	}
}

func (h *HTTPServer) Observe(route, method string, status int, d time.Duration) {
	h.reqs.With(route, method, statusCode(status)).Inc()
	h.dur.With(route, method).ObserveDuration(d)
}

var statusCodes = func() (t [600]string) {
	for i := 100; i < len(t); i++ {
		t[i] = strconv.Itoa(i)
	}
	return
}()

func statusCode(s int) string {
	if s >= 100 && s < len(statusCodes) {
		return statusCodes[s]
	}
	return strconv.Itoa(s)
}

// OutboundBuckets suit calls to external APIs (10 ms … 30 s).
var OutboundBuckets = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// Outbound implements httpc.Observer: outbound_requests_total{service,method,route,code},
// outbound_request_duration_seconds{service,method,route}, outbound_retries_total{service},
// outbound_circuit_state{service} (via Circuit).
type Outbound struct {
	calls   CounterVec
	dur     HistogramVec
	retries CounterVec
	state   GaugeVec
	mu      sync.Mutex
	probes  map[string]func() int
}

func NewOutbound(r *Registry) *Outbound {
	o := &Outbound{
		calls:   r.CounterVec("outbound_requests_total", "Attempts to call external services by result.", "service", "method", "route", "code"),
		dur:     r.HistogramVec("outbound_request_duration_seconds", "Duration of one attempt to call an external service.", OutboundBuckets, "service", "method", "route"),
		retries: r.CounterVec("outbound_retries_total", "Retries of calls to external services.", "service"),
		state:   r.GaugeVec("outbound_circuit_state", "Circuit breaker state: 0 closed, 1 open, 2 half-open.", "service"),
		probes:  map[string]func() int{},
	}
	r.OnCollect(o.collect)
	return o
}

func (o *Outbound) Attempt(service, method, route, code string, d time.Duration) {
	o.calls.With(service, method, route, code).Inc()
	if code != "circuit_open" {
		o.dur.With(service, method, route).ObserveDuration(d)
	}
}

func (o *Outbound) Retry(service string) { o.retries.With(service).Inc() }

// Circuit reports state() (e.g. httpc.Client.CircuitState) as outbound_circuit_state{service}.
func (o *Outbound) Circuit(service string, state func() int) {
	o.mu.Lock()
	o.probes[service] = state
	o.mu.Unlock()
}

func (o *Outbound) collect() {
	o.mu.Lock()
	defer o.mu.Unlock()
	for s, f := range o.probes {
		o.state.With(s).Set(float64(f()))
	}
}

// Queue implements queue.Observer: queue_messages_total{group,subject,outcome},
// queue_handle_duration_seconds{group}.
type Queue struct {
	msgs CounterVec
	dur  HistogramVec
}

func NewQueue(r *Registry) *Queue {
	return &Queue{
		msgs: r.CounterVec("queue_messages_total", "Queue deliveries by group, subject and outcome (ack, retry, dead, drop).", "group", "subject", "outcome"),
		dur:  r.HistogramVec("queue_handle_duration_seconds", "Queue handler duration.", OutboundBuckets, "group"),
	}
}

func (q *Queue) Handled(group, subject, outcome string, d time.Duration) {
	q.msgs.With(group, subject, outcome).Inc()
	q.dur.With(group).ObserveDuration(d)
}

// Jobs implements scheduler.Observer: jobs_total{job,outcome}, job_duration_seconds{job}.
type Jobs struct {
	runs CounterVec
	dur  HistogramVec
}

func NewJobs(r *Registry) *Jobs {
	return &Jobs{
		runs: r.CounterVec("jobs_total", "Scheduled job runs by outcome.", "job", "outcome"),
		dur:  r.HistogramVec("job_duration_seconds", "Scheduled job duration.", []float64{0.1, 0.5, 1, 5, 15, 60, 300, 900, 3600}, "job"),
	}
}

func (j *Jobs) JobRun(name, outcome string, d time.Duration) {
	j.runs.With(name, outcome).Inc()
	if outcome != "skipped_overlap" && outcome != "skipped_lock" {
		j.dur.With(name).ObserveDuration(d)
	}
}
