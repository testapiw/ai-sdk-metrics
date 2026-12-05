package metrics

import (
	"bytes"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestStandardObservers(t *testing.T) {
	r := NewRegistry()
	NewHTTPServer(r).Observe("GET /x", "GET", 503, time.Millisecond)
	o := NewOutbound(r)
	o.Attempt("pay", "POST", "/charge", "502", time.Second)
	o.Attempt("pay", "POST", "/charge", "circuit_open", 0)
	o.Retry("pay")
	o.Circuit("pay", func() int { return 1 })
	NewQueue(r).Handled("mailer", "orders.paid", "ack", 3*time.Millisecond)
	j := NewJobs(r)
	j.JobRun("cleanup", "ok", time.Second)
	j.JobRun("cleanup", "skipped_lock", 0)
	var b bytes.Buffer
	_ = r.WriteText(&b)
	for _, want := range []string{
		`http_requests_total{route="GET /x",method="GET",code="503"} 1`,
		`http_request_duration_seconds_count{route="GET /x",method="GET"} 1`,
		`outbound_requests_total{service="pay",method="POST",route="/charge",code="circuit_open"} 1`,
		`outbound_request_duration_seconds_count{service="pay",method="POST",route="/charge"} 1`,
		`outbound_retries_total{service="pay"} 1`,
		`outbound_circuit_state{service="pay"} 1`,
		`queue_messages_total{group="mailer",subject="orders.paid",outcome="ack"} 1`,
		`jobs_total{job="cleanup",outcome="skipped_lock"} 1`,
		`job_duration_seconds_count{job="cleanup"} 1`,
	} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("missing %q", want)
		}
	}
}

// Every metric the Grafana dashboard queries must be produced by the standard observers
// (or by the documented telemetry counters), so the dashboard never shows "No data" by naming.
func TestDashboardUsesKnownMetrics(t *testing.T) {
	raw, err := os.ReadFile("grafana/service-overview.json")
	if err != nil {
		t.Fatal(err)
	}
	var d struct {
		Panels []struct{ Targets []struct{ Expr string } }
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatal(err)
	}
	r := NewRegistry()
	NewHTTPServer(r)
	NewOutbound(r)
	NewQueue(r)
	NewJobs(r)
	r.CounterFunc("log_records_dropped_total", "", func() float64 { return 0 })
	r.CounterFunc("alerts_sent_total", "", func() float64 { return 0 })
	r.CounterFunc("alerts_failed_total", "", func() float64 { return 0 })
	known := map[string]bool{}
	for _, f := range r.families() {
		known[f.name] = true
		if f.kind == kindHistogram {
			known[f.name+"_bucket"] = true
		}
	}
	name := regexp.MustCompile(`\b([a-z_]+_(?:total|seconds_bucket|state))\b`)
	n := 0
	for _, p := range d.Panels {
		for _, tg := range p.Targets {
			for _, m := range name.FindAllStringSubmatch(tg.Expr, -1) {
				n++
				if !known[m[1]] {
					t.Errorf("dashboard queries unknown metric %s", m[1])
				}
			}
		}
	}
	if n < 15 {
		t.Fatalf("only %d metric references found", n)
	}
}
