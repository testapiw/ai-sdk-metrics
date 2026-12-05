package metrics

import (
	"bytes"
	"context"
	"net"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTextExposition(t *testing.T) {
	r := NewRegistry()
	c := r.CounterVec("http_requests_total", "Requests.", "route", "code")
	c.With("/a", "200").Add(2)
	c.With("/a\"\n", "500").Inc()
	h := r.HistogramVec("lat_seconds", "Latency.", []float64{0.1, 1}, "route")
	h.With("/a").Observe(0.05)
	h.With("/a").Observe(0.5)
	h.With("/a").Observe(5)
	r.GaugeFunc("queue", "Queue.", func() float64 { return 7 })
	up := r.Gauge("up", "Up.")
	r.OnCollect(func() { up.Set(1) })
	w := httptest.NewRecorder()
	r.ServeHTTP(w, nil)
	want := `# HELP http_requests_total Requests.
# TYPE http_requests_total counter
http_requests_total{route="/a",code="200"} 2
http_requests_total{route="/a\"\n",code="500"} 1
# HELP lat_seconds Latency.
# TYPE lat_seconds histogram
lat_seconds_bucket{route="/a",le="0.1"} 1
lat_seconds_bucket{route="/a",le="1"} 2
lat_seconds_bucket{route="/a",le="+Inf"} 3
lat_seconds_sum{route="/a"} 5.55
lat_seconds_count{route="/a"} 3
# HELP queue Queue.
# TYPE queue gauge
queue 7
# HELP up Up.
# TYPE up gauge
up 1
`
	if got := w.Body.String(); got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatal(ct)
	}
}

func TestConcurrentAndOverflow(t *testing.T) {
	r := NewRegistry()
	c := r.CounterVec("c", "", "k")
	g := r.Gauge("g", "")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				c.With("x").Inc()
				g.Add(0.5)
			}
		}()
	}
	wg.Wait()
	if c.With("x").Value() != 8000 || g.Value() != 4000 {
		t.Fatal(c.With("x").Value(), g.Value())
	}
	c.f.maxSeries = 2
	c.With("y").Inc()
	c.With("z").Inc()
	c.With("w").Inc()
	if c.With(Overflow).Value() != 2 {
		t.Fatalf("overflow = %d", c.With(Overflow).Value())
	}
}

func TestPanicsOnMisuse(t *testing.T) {
	r := NewRegistry()
	mustPanic(t, func() { r.Counter("bad name", "") })
	r.Counter("ok", "")
	mustPanic(t, func() { r.Counter("ok", "") })
	mustPanic(t, func() { r.CounterVec("v", "", "a").With("1", "2") })
	mustPanic(t, func() { r.Histogram("h", "", []float64{1, 1}) })
}

func mustPanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	f()
}

func TestInfluxAndPusher(t *testing.T) {
	r := NewRegistry()
	r.CounterVec("hits", "", "path").With("a b,c").Add(3)
	r.Histogram("d", "", []float64{1}).Observe(0.5)
	got := string(r.AppendInflux(nil, time.Unix(1, 0)))
	want := "d_bucket,le=1 value=1 1000000000\nd_bucket,le=+Inf value=1 1000000000\nd_sum value=0.5 1000000000\nd_count value=1 1000000000\nhits,path=a\\ b\\,c value=3 1000000000\n"
	if got != want {
		t.Fatalf("got:\n%s\nwant:\n%s", got, want)
	}

	pc, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	ctx, cancel := context.WithCancel(context.Background())
	p := &Pusher{Registry: r, Addr: "udp://" + pc.LocalAddr().String(), Interval: time.Hour, MaxPacket: 64}
	done := make(chan error)
	go func() { done <- p.Run(ctx) }()
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var all bytes.Buffer
	buf := make([]byte, 4096)
	_ = pc.SetReadDeadline(time.Now().Add(2 * time.Second))
	for strings.Count(all.String(), "\n") < 5 {
		n, _, err := pc.ReadFrom(buf)
		if err != nil {
			t.Fatal(err)
		}
		if n > 64 || buf[n-1] != '\n' {
			t.Fatalf("bad packet %q", buf[:n])
		}
		all.Write(buf[:n])
	}
	if strings.Count(all.String(), "\n") != 5 {
		t.Fatalf("pushed %q", all.String())
	}
}

func BenchmarkCounterVecWith(b *testing.B) {
	c := NewRegistry().CounterVec("c", "", "route", "method", "code")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.With("/catalog/", "GET", "200").Inc()
		}
	})
}

func BenchmarkHistogramObserve(b *testing.B) {
	h := NewRegistry().HistogramVec("h", "", nil, "route", "method")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			h.With("/catalog/", "GET").Observe(0.003)
		}
	})
}
