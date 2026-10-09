package load

import (
	"context"
	"fmt"
	"math/bits"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Phase is one stretch of offered load at a fixed rate.
type Phase struct {
	// Name labels the phase in reports.
	Name string
	// ID separates the phases' seeded key streams (Recipe.Pick).
	ID uint64
	// Rate is the offered requests per second per source.
	Rate int
	// Duration is the scheduled length. A Population phase ignores it:
	// it sends one request per active slot, in slot order, at Rate.
	Duration   time.Duration
	Population bool
	// Churn renews keys during the phase (Recipe.ChurnPerSource).
	Churn bool
	// Replaced is how many churn replacements happened before the
	// phase; it fixes every slot's key generation.
	Replaced int
}

// Requests returns the requests the phase schedules per source.
func (p Phase) Requests(r *Recipe) uint64 {
	if p.Population {
		return uint64(r.ActiveKeys) //nolint:gosec // G115: Validate bounds ActiveKeys to (0, 2^17]
	}
	return uint64(p.Duration / time.Second * time.Duration(p.Rate)) //nolint:gosec // G115: positive
}

// Length is the phase's scheduled length.
func (p Phase) Length(r *Recipe) time.Duration {
	return time.Duration(p.Requests(r)) * time.Second / time.Duration(p.Rate) //nolint:gosec // G115: small
}

// Result is what a phase achieved. Counts are summed over the sources.
type Result struct {
	Name string `json:"name"`
	// RatePerSource is the offered rate, Scheduled the requests the
	// schedule held, and ScheduledS its length.
	RatePerSource int     `json:"rate_per_source"`
	Scheduled     uint64  `json:"scheduled"`
	ScheduledS    float64 `json:"scheduled_s"`
	// Sent counts requests written, OK those answered 200, Other those
	// answered anything else, and Errors those without an answer.
	Sent   uint64 `json:"sent"`
	OK     uint64 `json:"ok"`
	Other  uint64 `json:"other_status"`
	Errors uint64 `json:"errors"`
	// ElapsedS runs from the phase's start to its last answer, and
	// OverrunS is how far that lies past the schedule's end.
	ElapsedS float64 `json:"elapsed_s"`
	OverrunS float64 `json:"overrun_s"`
	// AcceptedPerSecond is OK per second of the elapsed time, over all
	// sources; AchievedFraction is OK over Scheduled.
	AcceptedPerSecond float64 `json:"accepted_per_second"`
	AchievedFraction  float64 `json:"achieved_fraction"`
	// MaxLagMS is the latest any request was sent after its scheduled
	// time, and LateOver10ms how many were sent more than 10 ms late:
	// the generator falling behind its own schedule.
	MaxLagMS     float64 `json:"max_lag_ms"`
	LateOver10ms uint64  `json:"late_over_10ms"`
	// Latency is the HTTP round trip of the answered requests.
	Latency Percentiles `json:"latency_ms"`
	// Sources holds the per-source counts.
	Sources []SourceResult `json:"sources"`
	// Shortfall is set when the phase did not achieve the recipe's
	// MinAchieved within MaxOverrun, with the reason.
	Shortfall string `json:"shortfall,omitempty"`
}

// SourceResult is one source's share of a Result.
type SourceResult struct {
	Name   string `json:"name"`
	OK     uint64 `json:"ok"`
	Other  uint64 `json:"other_status"`
	Errors uint64 `json:"errors"`
}

// Percentiles summarizes a latency distribution in milliseconds.
type Percentiles struct {
	N   uint64  `json:"n"`
	P50 float64 `json:"p50"`
	P90 float64 `json:"p90"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

// Generator offers the recipe's load to one lab listener per source.
type Generator struct {
	recipe  *Recipe
	seed    uint64
	names   []string
	addrs   []string
	conns   [][]*Conn
	sent    atomic.Uint64
	ok      atomic.Uint64
	failed  atomic.Uint64
	closeMu sync.Mutex
}

// NewGenerator returns a generator for the sources' lab listener
// addresses, in Recipe.Sources order.
func NewGenerator(r *Recipe, seed uint64, addrs []string) (*Generator, error) {
	if len(addrs) != len(r.Sources) {
		return nil, fmt.Errorf("load: %d addresses for %d sources", len(addrs), len(r.Sources))
	}
	g := &Generator{recipe: r, seed: seed, names: r.Sources, addrs: addrs}
	for _, a := range addrs {
		cs := make([]*Conn, r.Connections)
		for i := range cs {
			cs[i] = Dial(a)
		}
		g.conns = append(g.conns, cs)
	}
	return g, nil
}

// Totals returns the requests sent, answered 200, and failed (any other
// status or no answer) so far, over every phase.
func (g *Generator) Totals() (sent, ok, failed uint64) {
	return g.sent.Load(), g.ok.Load(), g.failed.Load()
}

// Close closes every connection.
func (g *Generator) Close() {
	g.closeMu.Lock()
	defer g.closeMu.Unlock()
	for _, cs := range g.conns {
		for _, c := range cs {
			_ = c.Close()
		}
	}
}

// ClientHeader is the lab listener's synthetic client header (package
// lab, ClientHeader); repeated here to keep this package free of the lab.
const ClientHeader = "X-Lab-Client"

type workerStats struct {
	sent, ok, other, errors, late uint64
	maxLag                        time.Duration
	last                          time.Time
	hist                          histogram
}

// Run offers phase p and returns what it achieved. It never lowers the
// rate: a generator or system that cannot keep up shows as lag, overrun,
// and a shortfall. Cancelling ctx stops it early (the result then shows
// the shortfall).
func (g *Generator) Run(ctx context.Context, p Phase) Result {
	r := g.recipe
	n := p.Requests(r)
	introEvery := uint64(0)
	if p.Churn {
		introEvery = uint64(p.Rate / r.ChurnPerSource) //nolint:gosec // G115: Validate makes it positive
	}
	start := time.Now()
	stats := make([][]workerStats, len(g.addrs))
	var wg sync.WaitGroup
	for s := range g.addrs {
		stats[s] = make([]workerStats, len(g.conns[s]))
		var next atomic.Uint64
		for w, conn := range g.conns[s] {
			st := &stats[s][w]
			wg.Go(func() {
				timer := time.NewTimer(time.Hour)
				defer timer.Stop()
				for {
					i := next.Add(1) - 1
					if i >= n || ctx.Err() != nil {
						return
					}
					//nolint:gosec // G115: i < n <= rate × seconds, far below 2^63 ns
					due := start.Add(time.Duration(i * uint64(time.Second) / uint64(p.Rate)))
					if d := time.Until(due); d > 0 {
						timer.Reset(d)
						select {
						case <-timer.C:
						case <-ctx.Done():
							return
						}
					}
					if lag := time.Since(due); lag > st.maxLag {
						st.maxLag = lag
					}
					if time.Since(due) > 10*time.Millisecond {
						st.late++
					}
					client := g.client(p, s, i, introEvery)
					t0 := time.Now()
					st.sent++
					g.sent.Add(1)
					status, _, err := conn.Get(ctx, ClientHeader, client, nil)
					now := time.Now()
					switch {
					case err != nil:
						st.errors++
						g.failed.Add(1)
					case status == http.StatusOK:
						st.ok++
						g.ok.Add(1)
						st.hist.add(now.Sub(t0))
					default:
						st.other++
						g.failed.Add(1)
					}
					st.last = now
				}
			})
		}
	}
	wg.Wait()
	return g.result(p, n, start, stats)
}

// client returns the client address of request i of phase p for source s.
func (g *Generator) client(p Phase, s int, i, introEvery uint64) string {
	r := g.recipe
	if p.Population {
		return r.Client(s, int(i), r.Generation(int(i), p.Replaced)) //nolint:gosec // G115: i < ActiveKeys
	}
	replaced := p.Replaced
	if introEvery > 0 {
		j := int(i / introEvery) //nolint:gosec // G115: bounded by the phase's replacements
		if i%introEvery == 0 {
			slot := r.ChurnSlot(p.Replaced + j)
			return r.Client(s, slot, r.Generation(slot, p.Replaced+j+1))
		}
		replaced += j + 1
	}
	slot := r.Pick(g.seed, s, p.ID, i)
	return r.Client(s, slot, r.Generation(slot, replaced))
}

func (g *Generator) result(p Phase, n uint64, start time.Time, stats [][]workerStats) Result {
	r := g.recipe
	res := Result{
		Name: p.Name, RatePerSource: p.Rate, Scheduled: n * uint64(len(g.addrs)), ScheduledS: p.Length(r).Seconds(),
	}
	var hist histogram
	end := start
	for s, ws := range stats {
		sr := SourceResult{Name: g.names[s]}
		for i := range ws {
			w := &ws[i]
			sr.OK += w.ok
			sr.Other += w.other
			sr.Errors += w.errors
			res.Sent += w.sent
			res.LateOver10ms += w.late
			res.MaxLagMS = max(res.MaxLagMS, ms(w.maxLag))
			if w.last.After(end) {
				end = w.last
			}
			hist.merge(&w.hist)
		}
		res.OK += sr.OK
		res.Other += sr.Other
		res.Errors += sr.Errors
		res.Sources = append(res.Sources, sr)
	}
	elapsed := end.Sub(start)
	res.ElapsedS = elapsed.Seconds()
	res.OverrunS = (elapsed - p.Length(r)).Seconds()
	if elapsed > 0 {
		res.AcceptedPerSecond = float64(res.OK) / elapsed.Seconds()
	}
	if res.Scheduled > 0 {
		res.AchievedFraction = float64(res.OK) / float64(res.Scheduled)
	}
	res.Latency = hist.percentiles()
	switch {
	case res.AchievedFraction < r.MinAchieved:
		res.Shortfall = fmt.Sprintf("%d of %d scheduled requests answered 200 (%.4f < %.4f): %d errors, %d other",
			res.OK, res.Scheduled, res.AchievedFraction, r.MinAchieved, res.Errors, res.Other)
	case res.OverrunS > r.MaxOverrun.D().Seconds():
		res.Shortfall = fmt.Sprintf("last answer %.2fs after the schedule's end (max %v): the offered rate was not "+
			"sustained", res.OverrunS, r.MaxOverrun.D())
	}
	return res
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// histogram is a log-linear latency histogram in microseconds: exact
// below 128 µs, then 64 sub-buckets per power of two (under 1.6% error).
type histogram struct {
	n       uint64
	max     uint64
	buckets [128 + 40*64]uint64
}

func bucketOf(us uint64) int {
	if us < 128 {
		return int(us)
	}
	e := bits.Len64(us) - 7                 // us>>e in [64, 128)
	idx := 128 + (e-1)*64 + int(us>>e) - 64 //nolint:gosec // G115: us>>e < 128
	return min(idx, 128+40*64-1)
}

func bucketValue(idx int) uint64 {
	if idx < 128 {
		return uint64(idx) //nolint:gosec // G115: non-negative
	}
	e := (idx-128)/64 + 1
	return uint64(64+(idx-128)%64) << e
}

func (h *histogram) add(d time.Duration) {
	us := uint64(max(d.Microseconds(), 0))
	h.n++
	h.max = max(h.max, us)
	h.buckets[bucketOf(us)]++
}

func (h *histogram) merge(o *histogram) {
	h.n += o.n
	h.max = max(h.max, o.max)
	for i, v := range o.buckets {
		h.buckets[i] += v
	}
}

func (h *histogram) quantile(q float64) float64 {
	if h.n == 0 {
		return 0
	}
	rank := uint64(q * float64(h.n))
	if rank >= h.n {
		rank = h.n - 1
	}
	var seen uint64
	for i, v := range h.buckets {
		seen += v
		if seen > rank {
			return float64(bucketValue(i)) / 1000
		}
	}
	return float64(h.max) / 1000
}

func (h *histogram) percentiles() Percentiles {
	return Percentiles{
		N: h.n, P50: h.quantile(0.5), P90: h.quantile(0.9), P99: h.quantile(0.99), Max: float64(h.max) / 1000,
	}
}
