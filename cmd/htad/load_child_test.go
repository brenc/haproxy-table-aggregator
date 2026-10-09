package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/lab"
	"github.com/brenc/haproxy-table-aggregator/internal/load"
	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peersession"
	"github.com/brenc/haproxy-table-aggregator/internal/sources"
)

// The load qualification runs the daemon as a real process: this test
// binary in envLoadChild mode runs htad's runWith exactly as main does
// (same flags, signals, and shutdown), plus two observers that cost
// nothing per ordinary update:
//
//   - envLoadTrace names a JSONL file receiving, for every update of a
//     propagation sample key (load.IsSampleKey), when its session read
//     it, when the store applied it, and when the output store first
//     held a rate of at least 1 for the key (polled every millisecond):
//     the Go-side stages of a sample's end-to-end latency.
//   - envLoadProfile is a path prefix: SIGUSR1 starts a CPU profile at
//     <prefix><n>.pprof (n counting from 1), SIGUSR2 stops it.
const (
	envLoadChild   = "HTAD_TEST_LOAD_CHILD"
	envLoadTrace   = "HTAD_TEST_LOAD_TRACE"
	envLoadProfile = "HTAD_TEST_LOAD_PROFILE"
)

// traceLine is one line of the sample trace (times in Unix nanoseconds;
// Published is 0 if the output never held the key within traceTimeout).
type traceLine struct {
	Key       string `json:"key"`
	Source    string `json:"source"`
	Session   uint64 `json:"session"`
	Rx        int64  `json:"rx"`
	Applied   int64  `json:"applied"`
	Published int64  `json:"published"`

	key peermsg.Key
}

const traceTimeout = 10 * time.Second

// loadChildMain runs the daemon for the load qualification and returns
// its exit status.
func loadChildMain() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	defer stop()
	var h hooks
	if path := os.Getenv(envLoadTrace); path != "" {
		tr, err := newSampleTracer(path)
		if err != nil {
			fmt.Fprintln(os.Stderr, "htad load child:", err)
			return 1
		}
		defer tr.close()
		h.ready, h.applied = tr.ready, tr.applied
		go tr.run(ctx)
	}
	if prefix := os.Getenv(envLoadProfile); prefix != "" {
		go profileOnSignal(ctx, prefix)
	}
	if err := runWith(ctx, os.Args[1:], io.Discard, os.Stderr, h); err != nil {
		fmt.Fprintln(os.Stderr, "htad:", err)
		return 1
	}
	return 0
}

// profileOnSignal starts a CPU profile on SIGUSR1 and stops it on
// SIGUSR2 (or when ctx ends).
func profileOnSignal(ctx context.Context, prefix string) {
	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGUSR1, syscall.SIGUSR2)
	defer signal.Stop(sigs)
	var f *os.File
	n := 0
	stopProfile := func() {
		if f != nil {
			pprof.StopCPUProfile()
			_ = f.Close()
			f = nil
		}
	}
	defer stopProfile()
	for {
		select {
		case <-ctx.Done():
			return
		case s := <-sigs:
			switch {
			case s == syscall.SIGUSR1 && f == nil:
				n++
				var err error
				if f, err = os.Create(fmt.Sprintf("%s%d.pprof", prefix, n)); err != nil {
					fmt.Fprintln(os.Stderr, "htad load child: profile:", err)
					continue
				}
				if err = pprof.StartCPUProfile(f); err != nil {
					fmt.Fprintln(os.Stderr, "htad load child: profile:", err)
					_ = f.Close()
					f = nil
				}
			case s == syscall.SIGUSR2:
				stopProfile()
			}
		}
	}
}

// sampleTracer records the sample keys' Go-side stages.
type sampleTracer struct {
	f       *os.File
	mu      sync.Mutex
	w       *bufio.Writer
	d       atomic.Pointer[daemon]
	pending chan traceLine
	dropped atomic.Uint64
}

func newSampleTracer(path string) (*sampleTracer, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &sampleTracer{f: f, w: bufio.NewWriter(f), pending: make(chan traceLine, 4096)}, nil
}

func (tr *sampleTracer) ready(d *daemon) { tr.d.Store(d) }

func (tr *sampleTracer) applied(ev sources.Event, _ error) {
	u, ok := ev.Body.(peersession.EntryUpdated)
	if !ok || u.Table != lab.LabTable || !load.IsSampleKey(u.Update.Key) {
		return
	}
	l := traceLine{
		Key: u.Update.Key.String(), Source: ev.Source, Session: ev.Session, Rx: u.Update.Received.UnixNano(),
		Applied: time.Now().UnixNano(), key: u.Update.Key,
	}
	select {
	case tr.pending <- l:
	default:
		tr.dropped.Add(1)
	}
}

// run polls the output store for the pending keys every millisecond
// and writes each line once its key is published or traceTimeout passed.
func (tr *sampleTracer) run(ctx context.Context) {
	var wait []traceLine
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			for _, l := range wait {
				tr.write(l)
			}
			return
		case l := <-tr.pending:
			wait = append(wait, l)
		case <-tick.C:
			// The tick's own time is when it was due, possibly before
			// a pending line was even received.
			now := time.Now()
			d := tr.d.Load()
			if d == nil {
				continue
			}
			kept := wait[:0]
			for _, l := range wait {
				v, ok := d.out.Get(lab.OutputTable, l.key)
				switch {
				case ok && v[output.SlotRate] >= 1:
					l.Published = now.UnixNano()
					tr.write(l)
				case now.Sub(time.Unix(0, l.Applied)) > traceTimeout:
					tr.write(l)
				default:
					kept = append(kept, l)
				}
			}
			wait = kept
		}
	}
}

func (tr *sampleTracer) write(l traceLine) {
	b, err := json.Marshal(l)
	if err != nil {
		return
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	_, _ = tr.w.Write(append(b, '\n'))
	_ = tr.w.Flush()
}

func (tr *sampleTracer) close() {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if n := tr.dropped.Load(); n > 0 {
		_, _ = fmt.Fprintf(tr.w, "{\"dropped\":%d}\n", n)
	}
	_ = tr.w.Flush()
	_ = tr.f.Close()
}
