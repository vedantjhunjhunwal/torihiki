// Package obs has a small Prometheus-compatible metrics registry (counters,
// histograms, gauges with labels) and the text exposition format.
package obs

import (
	"fmt"
	"io"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Registry holds metrics and writes them in Prometheus text format.
type Registry struct {
	mu      sync.Mutex
	metrics []writer
}

type writer interface{ write(io.Writer) }

func (r *Registry) add(w writer) {
	r.mu.Lock()
	r.metrics = append(r.metrics, w)
	r.mu.Unlock()
}

// WriteTo writes all metrics.
func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	ms := append([]writer(nil), r.metrics...)
	r.mu.Unlock()
	for _, m := range ms {
		m.write(w)
	}
}

func labelString(names, values []string) string {
	if len(names) == 0 {
		return ""
	}
	parts := make([]string, len(names))
	for i := range names {
		v := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(values[i])
		parts[i] = fmt.Sprintf(`%s="%s"`, names[i], v)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// CounterVec is a counter with labels.
type CounterVec struct {
	name, help string
	labels     []string
	mu         sync.RWMutex
	vals       map[string]*atomic.Uint64
	keys       map[string][]string
}

func (r *Registry) Counter(name, help string, labels ...string) *CounterVec {
	c := &CounterVec{name: name, help: help, labels: labels, vals: map[string]*atomic.Uint64{}, keys: map[string][]string{}}
	r.add(c)
	return c
}

// Inc adds 1 for the given label values.
func (c *CounterVec) Inc(values ...string) { c.Add(1, values...) }

func (c *CounterVec) Add(n uint64, values ...string) {
	k := strings.Join(values, "\x00")
	c.mu.RLock()
	v := c.vals[k]
	c.mu.RUnlock()
	if v == nil {
		c.mu.Lock()
		if v = c.vals[k]; v == nil {
			v = &atomic.Uint64{}
			c.vals[k] = v
			c.keys[k] = append([]string(nil), values...)
		}
		c.mu.Unlock()
	}
	v.Add(n)
}

func (c *CounterVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n", c.name, c.help, c.name)
	c.mu.RLock()
	defer c.mu.RUnlock()
	ks := make([]string, 0, len(c.vals))
	for k := range c.vals {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	for _, k := range ks {
		fmt.Fprintf(w, "%s%s %d\n", c.name, labelString(c.labels, c.keys[k]), c.vals[k].Load())
	}
}

// HistogramVec is a histogram with labels and fixed buckets (seconds).
type HistogramVec struct {
	name, help string
	labels     []string
	buckets    []float64
	mu         sync.Mutex
	series     map[string]*hist
}

type hist struct {
	values []string
	counts []uint64
	sum    float64
	n      uint64
}

// DefaultBuckets suit request latencies from 0.5 ms to 5 s.
var DefaultBuckets = []float64{.0005, .001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5}

func (r *Registry) Histogram(name, help string, buckets []float64, labels ...string) *HistogramVec {
	h := &HistogramVec{name: name, help: help, labels: labels, buckets: buckets, series: map[string]*hist{}}
	r.add(h)
	return h
}

// Observe records v (seconds).
func (h *HistogramVec) Observe(v float64, values ...string) {
	k := strings.Join(values, "\x00")
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.series[k]
	if s == nil {
		s = &hist{values: append([]string(nil), values...), counts: make([]uint64, len(h.buckets))}
		h.series[k] = s
	}
	for i, b := range h.buckets {
		if v <= b {
			s.counts[i]++
		}
	}
	s.sum += v
	s.n++
}

func (h *HistogramVec) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s histogram\n", h.name, h.help, h.name)
	h.mu.Lock()
	defer h.mu.Unlock()
	ks := make([]string, 0, len(h.series))
	for k := range h.series {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	for _, k := range ks {
		s := h.series[k]
		names := append(append([]string{}, h.labels...), "le")
		bucket := func(le string) string { return labelString(names, append(append([]string{}, s.values...), le)) }
		for i, b := range h.buckets {
			fmt.Fprintf(w, "%s_bucket%s %d\n", h.name, bucket(trimFloat(b)), s.counts[i])
		}
		fmt.Fprintf(w, "%s_bucket%s %d\n", h.name, bucket("+Inf"), s.n)
		fmt.Fprintf(w, "%s_sum%s %g\n%s_count%s %d\n", h.name, labelString(h.labels, s.values), s.sum, h.name, labelString(h.labels, s.values), s.n)
	}
}

func trimFloat(f float64) string {
	if f == math.Trunc(f) {
		return fmt.Sprintf("%.0f", f)
	}
	return fmt.Sprintf("%g", f)
}

// Gauge reports a value computed at scrape time.
type Gauge struct {
	name, help string
	fn         func() float64
}

func (r *Registry) GaugeFunc(name, help string, fn func() float64) {
	r.add(&Gauge{name, help, fn})
}

func (g *Gauge) write(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %g\n", g.name, g.help, g.name, g.name, g.fn())
}
