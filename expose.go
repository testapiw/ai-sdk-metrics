package metrics

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"
)

// WriteText writes all metrics in the Prometheus text format 0.0.4, sorted.
func (r *Registry) WriteText(w io.Writer) error {
	_, err := w.Write(r.AppendText(make([]byte, 0, 16<<10)))
	return err
}

// AppendText appends the Prometheus text exposition to b.
func (r *Registry) AppendText(b []byte) []byte {
	for _, f := range r.families() {
		b = append(b, "# HELP "...)
		b = append(b, f.name...)
		b = append(b, ' ')
		b = appendHelp(b, f.help)
		b = append(b, "\n# TYPE "...)
		b = append(b, f.name...)
		b = append(b, ' ')
		b = append(b, f.kind.String()...)
		b = append(b, '\n')
		if f.gaugeFn != nil {
			b = append(b, f.name...)
			b = append(b, ' ')
			b = appendFloat(b, f.gaugeFn())
			b = append(b, '\n')
			continue
		}
		for _, s := range f.sorted() {
			switch f.kind {
			case kindCounter:
				b = appendSample(b, f.name, "", f.labels, &s.vals, "", "")
				b = strconv.AppendUint(b, s.n.Load(), 10)
				b = append(b, '\n')
			case kindGauge:
				b = appendSample(b, f.name, "", f.labels, &s.vals, "", "")
				b = appendFloat(b, math.Float64frombits(s.n.Load()))
				b = append(b, '\n')
			case kindHistogram:
				var cum uint64
				for i, le := range f.buckets {
					cum += s.count[i].Load()
					b = appendSample(b, f.name, "_bucket", f.labels, &s.vals, "le", strconv.FormatFloat(le, 'g', -1, 64))
					b = strconv.AppendUint(b, cum, 10)
					b = append(b, '\n')
				}
				cum += s.count[len(f.buckets)].Load()
				b = appendSample(b, f.name, "_bucket", f.labels, &s.vals, "le", "+Inf")
				b = strconv.AppendUint(b, cum, 10)
				b = append(b, '\n')
				b = appendSample(b, f.name, "_sum", f.labels, &s.vals, "", "")
				b = appendFloat(b, math.Float64frombits(s.sumF.Load()))
				b = append(b, '\n')
				b = appendSample(b, f.name, "_count", f.labels, &s.vals, "", "")
				b = strconv.AppendUint(b, cum, 10)
				b = append(b, '\n')
			}
		}
	}
	return b
}

func appendSample(b []byte, name, suffix string, labels []string, vals *labelKey, xk, xv string) []byte {
	b = append(b, name...)
	b = append(b, suffix...)
	if len(labels) > 0 || xk != "" {
		b = append(b, '{')
		for i, l := range labels {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, l...)
			b = append(b, '=', '"')
			b = appendLabelValue(b, vals[i])
			b = append(b, '"')
		}
		if xk != "" {
			if len(labels) > 0 {
				b = append(b, ',')
			}
			b = append(b, xk...)
			b = append(b, '=', '"')
			b = append(b, xv...)
			b = append(b, '"')
		}
		b = append(b, '}')
	}
	return append(b, ' ')
}

func appendLabelValue(b []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b = append(b, '\\', '\\')
		case '"':
			b = append(b, '\\', '"')
		case '\n':
			b = append(b, '\\', 'n')
		default:
			b = append(b, c)
		}
	}
	return b
}

func appendHelp(b []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b = append(b, '\\', '\\')
		case '\n':
			b = append(b, '\\', 'n')
		default:
			b = append(b, c)
		}
	}
	return b
}

func appendFloat(b []byte, f float64) []byte {
	switch {
	case math.IsNaN(f):
		return append(b, "NaN"...)
	case math.IsInf(f, 1):
		return append(b, "+Inf"...)
	case math.IsInf(f, -1):
		return append(b, "-Inf"...)
	}
	return strconv.AppendFloat(b, f, 'g', -1, 64)
}

// ServeHTTP serves the Prometheus text format (mount on an internal listener).
func (r *Registry) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = r.WriteText(w)
}

// AppendInflux appends all metrics in the Influx line protocol with timestamp ts:
// one line per series, field "value" (counters, gauges); histograms as
// <name>_bucket{le} value, <name>_sum value, <name>_count value — the same
// series names as Prometheus (VictoriaMetrics: -influxSkipSingleField).
func (r *Registry) AppendInflux(b []byte, ts time.Time) []byte {
	t := ts.UnixNano()
	for _, f := range r.families() {
		if f.gaugeFn != nil {
			b = appendLine(b, f.name, "", nil, nil, "", "", f.gaugeFn(), t)
			continue
		}
		for _, s := range f.sorted() {
			switch f.kind {
			case kindCounter:
				b = appendLine(b, f.name, "", f.labels, &s.vals, "", "", float64(s.n.Load()), t)
			case kindGauge:
				b = appendLine(b, f.name, "", f.labels, &s.vals, "", "", math.Float64frombits(s.n.Load()), t)
			case kindHistogram:
				var cum uint64
				for i, le := range f.buckets {
					cum += s.count[i].Load()
					b = appendLine(b, f.name, "_bucket", f.labels, &s.vals, "le", strconv.FormatFloat(le, 'g', -1, 64), float64(cum), t)
				}
				cum += s.count[len(f.buckets)].Load()
				b = appendLine(b, f.name, "_bucket", f.labels, &s.vals, "le", "+Inf", float64(cum), t)
				b = appendLine(b, f.name, "_sum", f.labels, &s.vals, "", "", math.Float64frombits(s.sumF.Load()), t)
				b = appendLine(b, f.name, "_count", f.labels, &s.vals, "", "", float64(cum), t)
			}
		}
	}
	return b
}

func appendLine(b []byte, name, suffix string, labels []string, vals *labelKey, xk, xv string, v float64, t int64) []byte {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return b
	}
	b = append(b, name...)
	b = append(b, suffix...)
	for i, l := range labels {
		if vals[i] == "" {
			continue
		}
		b = append(b, ',')
		b = append(b, l...)
		b = append(b, '=')
		b = appendTag(b, vals[i])
	}
	if xk != "" {
		b = append(b, ',')
		b = append(b, xk...)
		b = append(b, '=')
		b = appendTag(b, xv)
	}
	b = append(b, " value="...)
	b = strconv.AppendFloat(b, v, 'g', -1, 64)
	b = append(b, ' ')
	b = strconv.AppendInt(b, t, 10)
	return append(b, '\n')
}

func appendTag(b []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case ',', '=', ' ', '\\':
			b = append(b, '\\', c)
		case '\n':
			b = append(b, ' ')
		default:
			b = append(b, c)
		}
	}
	return b
}

// Pusher sends the registry in the Influx line protocol every Interval to a
// datagram address (Telegraf, VictoriaMetrics -influxListenAddr, InfluxDB UDP).
// Lines are packed into datagrams of at most MaxPacket bytes.
type Pusher struct {
	Registry  *Registry
	Addr      string        // udp://host:port | unixgram:///path
	Interval  time.Duration // default 10s
	MaxPacket int           // default 1400 (UDP), 32 KiB for loopback/unixgram
	errs      atomic.Uint64
}

// Run pushes until ctx is done, then pushes once more.
func (p *Pusher) Run(ctx context.Context) error {
	network, address, err := parseAddr(p.Addr)
	if err != nil {
		return err
	}
	conn, err := net.Dial(network, address)
	if err != nil {
		return fmt.Errorf("metrics: dial %s: %w", p.Addr, err)
	}
	defer conn.Close()
	iv := p.Interval
	if iv <= 0 {
		iv = 10 * time.Second
	}
	max := p.MaxPacket
	if max <= 0 {
		max = 1400
		if network == "unixgram" || loopback(address) {
			max = 32 << 10
		}
	}
	tk := time.NewTicker(iv)
	defer tk.Stop()
	var buf []byte
	for {
		select {
		case <-ctx.Done():
			p.push(conn, &buf, max)
			return nil
		case <-tk.C:
			p.push(conn, &buf, max)
		}
	}
}

// Errors returns the number of failed sends.
func (p *Pusher) Errors() uint64 { return p.errs.Load() }

func (p *Pusher) push(conn net.Conn, buf *[]byte, max int) {
	b := p.Registry.AppendInflux((*buf)[:0], time.Now())
	*buf = b
	for len(b) > 0 {
		n := len(b)
		if n > max {
			n = max
			for n > 0 && b[n-1] != '\n' {
				n--
			}
			if n == 0 {
				n = len(b)
				for i := 0; i < len(b); i++ {
					if b[i] == '\n' {
						n = i + 1
						break
					}
				}
			}
		}
		if _, err := conn.Write(b[:n]); err != nil {
			p.errs.Add(1)
		}
		b = b[n:]
	}
}

func parseAddr(addr string) (string, string, error) {
	u, err := url.Parse(addr)
	if err == nil {
		switch {
		case (u.Scheme == "udp" || u.Scheme == "udp4" || u.Scheme == "udp6") && u.Host != "":
			return u.Scheme, u.Host, nil
		case u.Scheme == "unixgram" && u.Path != "":
			return "unixgram", u.Path, nil
		}
	}
	return "", "", fmt.Errorf("metrics: address %q: expected udp://host:port or unixgram:///path", addr)
}

func loopback(hostport string) bool {
	host, _, err := net.SplitHostPort(hostport)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}
