// Package metrics: in-process metrics with lock-free hot paths.
// Write side (Inc/Add/Set/Observe): atomic operations, no locks, no allocations;
// labelled series are found in a copy-on-write map (one atomic load).
// Read side: Registry.WriteText (Prometheus text 0.0.4, pull via ServeHTTP) and
// Pusher (Influx line protocol over UDP/unixgram on an interval).
// Standard library only.
package metrics

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// MaxLabels is the largest number of labels of one metric.
const MaxLabels = 6

// DefaultMaxSeries caps label combinations per metric; extra combinations are
// counted in one series whose label values are all "_other".
const DefaultMaxSeries = 2000

// Overflow is the label value of the overflow series.
const Overflow = "_other"

type kind uint8

const (
	kindCounter kind = iota
	kindGauge
	kindHistogram
)

func (k kind) String() string {
	switch k {
	case kindCounter:
		return "counter"
	case kindGauge:
		return "gauge"
	}
	return "histogram"
}

// Registry holds metric families. Registration takes a lock; use is lock-free.
type Registry struct {
	mu      sync.Mutex
	fams    map[string]*family
	collect []func()
}

// OnCollect registers f to run before every read (WriteText, AppendInflux):
// refresh gauges from state kept elsewhere (breaker states, queue stats).
func (r *Registry) OnCollect(f func()) {
	r.mu.Lock()
	r.collect = append(r.collect, f)
	r.mu.Unlock()
}

func NewRegistry() *Registry { return &Registry{fams: map[string]*family{}} }

type labelKey [MaxLabels]string

type family struct {
	name, help string
	kind       kind
	labels     []string
	buckets    []float64
	maxSeries  int
	gaugeFn    func() float64
	series     atomic.Pointer[map[labelKey]*series]
	mu         sync.Mutex
}

type series struct {
	vals  labelKey
	n     atomic.Uint64 // counter value; gauge float bits
	sumF  atomic.Uint64 // histogram sum (float bits)
	count []atomic.Uint64
}

func (r *Registry) add(name, help string, k kind, labels []string, buckets []float64) *family {
	if !validName(name) {
		panic(fmt.Sprintf("metrics: invalid name %q: expected [a-zA-Z_:][a-zA-Z0-9_:]*", name))
	}
	if len(labels) > MaxLabels {
		panic(fmt.Sprintf("metrics: %s: %d labels, max %d", name, len(labels), MaxLabels))
	}
	for _, l := range labels {
		if !validName(l) || l == "le" {
			panic(fmt.Sprintf("metrics: %s: invalid label %q", name, l))
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.fams[name]; dup {
		panic("metrics: duplicate metric " + name)
	}
	f := &family{name: name, help: help, kind: k, labels: append([]string(nil), labels...),
		buckets: buckets, maxSeries: DefaultMaxSeries}
	m := map[labelKey]*series{}
	f.series.Store(&m)
	r.fams[name] = f
	return f
}

// get returns the series for vals; len(vals) must equal the label count.
func (f *family) get(vals []string) *series {
	if len(vals) != len(f.labels) {
		panic(fmt.Sprintf("metrics: %s: got %d label values, want %d", f.name, len(vals), len(f.labels)))
	}
	var k labelKey
	copy(k[:], vals)
	if s, ok := (*f.series.Load())[k]; ok {
		return s
	}
	return f.create(k)
}

func (f *family) create(k labelKey) *series {
	f.mu.Lock()
	defer f.mu.Unlock()
	old := *f.series.Load()
	if s, ok := old[k]; ok {
		return s
	}
	if len(old) >= f.maxSeries {
		for i := range f.labels {
			k[i] = Overflow
		}
		if s, ok := old[k]; ok {
			return s
		}
	}
	s := &series{vals: k}
	if f.kind == kindHistogram {
		s.count = make([]atomic.Uint64, len(f.buckets)+1)
	}
	m := make(map[labelKey]*series, len(old)+1)
	for kk, v := range old {
		m[kk] = v
	}
	m[k] = s
	f.series.Store(&m)
	return s
}

func (f *family) sorted() []*series {
	m := *f.series.Load()
	out := make([]*series, 0, len(m))
	for _, s := range m {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		for x := range f.labels {
			if out[i].vals[x] != out[j].vals[x] {
				return out[i].vals[x] < out[j].vals[x]
			}
		}
		return false
	})
	return out
}

func (r *Registry) families() []*family {
	r.mu.Lock()
	hooks := r.collect
	r.mu.Unlock()
	for _, f := range hooks {
		f()
	}
	r.mu.Lock()
	out := make([]*family, 0, len(r.fams))
	for _, f := range r.fams {
		out = append(out, f)
	}
	r.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

// Counter only goes up.
type Counter struct{ s *series }

func (c Counter) Inc()          { c.s.n.Add(1) }
func (c Counter) Add(n uint64)  { c.s.n.Add(n) }
func (c Counter) Value() uint64 { return c.s.n.Load() }

// Gauge holds a float64 that goes up and down.
type Gauge struct{ s *series }

func (g Gauge) Set(v float64) { g.s.n.Store(math.Float64bits(v)) }
func (g Gauge) Add(d float64) { addFloat(&g.s.n, d) }
func (g Gauge) Value() float64 {
	return math.Float64frombits(g.s.n.Load())
}

// Histogram counts observations in fixed buckets (upper bounds, inclusive).
type Histogram struct {
	s       *series
	buckets []float64
}

// Observe records v (linear bucket search: fastest for <= ~20 buckets).
func (h Histogram) Observe(v float64) {
	i := 0
	for i < len(h.buckets) && v > h.buckets[i] {
		i++
	}
	h.s.count[i].Add(1)
	addFloat(&h.s.sumF, v)
}

// ObserveDuration records d in seconds.
func (h Histogram) ObserveDuration(d time.Duration) { h.Observe(d.Seconds()) }

func addFloat(u *atomic.Uint64, d float64) {
	for {
		old := u.Load()
		if u.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+d)) {
			return
		}
	}
}

// CounterVec is a counter with labels. With returns the series; keep it when
// the label values are fixed to skip the lookup.
type CounterVec struct{ f *family }

func (v CounterVec) With(vals ...string) Counter { return Counter{v.f.get(vals)} }

type GaugeVec struct{ f *family }

func (v GaugeVec) With(vals ...string) Gauge { return Gauge{v.f.get(vals)} }

type HistogramVec struct{ f *family }

func (v HistogramVec) With(vals ...string) Histogram {
	return Histogram{v.f.get(vals), v.f.buckets}
}

func (r *Registry) Counter(name, help string) Counter {
	return Counter{r.add(name, help, kindCounter, nil, nil).get(nil)}
}

func (r *Registry) CounterVec(name, help string, labels ...string) CounterVec {
	return CounterVec{r.add(name, help, kindCounter, labels, nil)}
}

func (r *Registry) Gauge(name, help string) Gauge {
	return Gauge{r.add(name, help, kindGauge, nil, nil).get(nil)}
}

func (r *Registry) GaugeVec(name, help string, labels ...string) GaugeVec {
	return GaugeVec{r.add(name, help, kindGauge, labels, nil)}
}

// GaugeFunc reports f() at read time (queue lengths, breaker states, pool sizes).
func (r *Registry) GaugeFunc(name, help string, f func() float64) {
	r.add(name, help, kindGauge, nil, nil).gaugeFn = f
}

// CounterFunc reports f() at read time as a counter (counters kept elsewhere).
func (r *Registry) CounterFunc(name, help string, f func() float64) {
	r.add(name, help, kindCounter, nil, nil).gaugeFn = f
}

// Histogram with buckets sorted ascending (nil → DurationBuckets).
func (r *Registry) Histogram(name, help string, buckets []float64) Histogram {
	f := r.add(name, help, kindHistogram, nil, checkBuckets(name, buckets))
	return Histogram{f.get(nil), f.buckets}
}

func (r *Registry) HistogramVec(name, help string, buckets []float64, labels ...string) HistogramVec {
	return HistogramVec{r.add(name, help, kindHistogram, labels, checkBuckets(name, buckets))}
}

// DurationBuckets suit web request latency in seconds (0.5 ms … 10 s).
var DurationBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 10}

func checkBuckets(name string, b []float64) []float64 {
	if b == nil {
		b = DurationBuckets
	}
	for i := 1; i < len(b); i++ {
		if !(b[i] > b[i-1]) {
			panic("metrics: " + name + ": buckets must be strictly ascending")
		}
	}
	return append([]float64(nil), b...)
}

func validName(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '_' || c == ':' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || i > 0 && c >= '0' && c <= '9' {
			continue
		}
		return false
	}
	return true
}
