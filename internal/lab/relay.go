package lab

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"time"
)

// Direction is one way through a Relay.
type Direction int

const (
	// Up is from the side that connected to the relay to the target.
	Up Direction = iota
	// Down is from the target back to the side that connected.
	Down
)

func (d Direction) String() string {
	if d == Up {
		return "up"
	}
	return "down"
}

// Side is one of the two connections a Relay holds per link.
type Side int

const (
	// Dialer is the connection the relay accepted.
	Dialer Side = iota
	// Target is the connection the relay opened to its target.
	Target
)

// Fault is what a Relay does to the bytes of one direction. The zero
// Fault forwards everything at once.
type Fault struct {
	// Hold stops forwarding: the relay neither reads nor writes in this
	// direction, so the sender's socket buffers fill and its writes
	// eventually block, as on a path that stopped making progress. TCP
	// connections stay established. Bytes already read are delivered,
	// in order, once the hold ends.
	Hold bool
	// Drop reads and discards every byte: one-way loss behind an
	// established connection, which neither end can tell from silence.
	Drop bool
	// Delay forwards each chunk Delay after the relay read it, keeping
	// order: delayed delivery.
	Delay time.Duration
	// Fragment, when positive, writes each chunk in pieces of 1 to
	// Fragment bytes (sizes drawn from a generator seeded per link and
	// direction),
	// one write per piece, so the receiver sees messages split at
	// arbitrary byte boundaries. FragmentGap pauses between pieces.
	Fragment    int
	FragmentGap time.Duration
}

// RelayStats counts a Relay's work since it started.
type RelayStats struct {
	// Accepted counts connections accepted and linked to the target;
	// Refused those reset at once (Refuse, or the target unreachable).
	Accepted, Refused int
	// Open is the number of links currently up.
	Open int
	// Cut counts links reset by CutNextAfter.
	Cut int
	// Forwarded and Dropped count bytes per Direction.
	Forwarded, Dropped [2]int64
}

// Relay is a local TCP fault relay for failure experiments without root
// privileges: it accepts connections on a loopback port, opens one
// connection to its target for each (a link), and copies bytes both ways
// while applying the Fault set for each direction. A test points one
// side at Addr instead of the real address and switches faults while
// traffic flows: loss of progress (Hold), one-way loss (Drop), delayed
// delivery (Delay), fragmentation (Fragment), half-open connections
// (Abandon), resets (Reset, CutNextAfter), and refused connections
// (Refuse). Faults apply to every link, current and future.
type Relay struct {
	target string
	ln     net.Listener

	seed uint64

	mu      sync.Mutex
	changed *sync.Cond
	faults  [2]Fault
	refuse  bool
	cutNext [2]int64
	links   map[*relayLink]struct{}
	closed  bool
	stats   RelayStats
	wg      sync.WaitGroup
}

// StartRelay listens on an ephemeral 127.0.0.1 port and relays every
// connection to target. seed, with the link's position and direction,
// seeds the generator behind Fault.Fragment: the n-th link draws the
// same piece sizes in each direction on every run, although the chunks
// they split depend on how TCP delivered the bytes. Close stops it.
func StartRelay(target string, seed uint64) (*Relay, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("relay: %w", err)
	}
	r := &Relay{target: target, ln: ln, seed: seed, links: map[*relayLink]struct{}{}}
	r.changed = sync.NewCond(&r.mu)
	r.wg.Go(r.accept)
	return r, nil
}

// Addr is the relay's listening address (127.0.0.1:port).
func (r *Relay) Addr() string { return r.ln.Addr().String() }

// Target is the address every link connects to.
func (r *Relay) Target() string { return r.target }

// Set replaces the fault applied to dir.
func (r *Relay) Set(dir Direction, f Fault) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.faults[dir] = f
	r.changed.Broadcast()
}

// Clear removes every fault in both directions.
func (r *Relay) Clear() {
	r.Set(Up, Fault{})
	r.Set(Down, Fault{})
}

// Refuse makes the relay reset every connection it accepts from now on
// (on) or link them again (off). Current links are not affected.
func (r *Relay) Refuse(on bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.refuse = on
}

// CutNextAfter arranges for the next link accepted to be reset on both
// sides once n bytes have been forwarded in dir: an interrupted
// transfer at a known point. It applies to one link only.
func (r *Relay) CutNextAfter(dir Direction, n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cutNext[dir] = n
}

// Reset resets both sides of every current link (an RST, not a FIN).
func (r *Relay) Reset() {
	for _, k := range r.current() {
		k.reset()
	}
}

// Abandon makes every current link half-open: it resets the connection
// on side and keeps the other connection established but silent, as
// when one host vanishes without a FIN. The relay reads and discards
// whatever the remaining end sends until that end closes or the relay
// does.
func (r *Relay) Abandon(side Side) {
	for _, k := range r.current() {
		k.abandon(side)
	}
}

// Stats returns the relay's counters.
func (r *Relay) Stats() RelayStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.stats
	s.Open = len(r.links)
	return s
}

// Close stops accepting, closes every link, and waits for the relay's
// goroutines to finish.
func (r *Relay) Close() error {
	r.mu.Lock()
	r.closed = true
	r.changed.Broadcast()
	r.mu.Unlock()
	err := r.ln.Close()
	for _, k := range r.current() {
		k.close()
	}
	r.wg.Wait()
	if errors.Is(err, net.ErrClosed) {
		err = nil
	}
	return err
}

func (r *Relay) current() []*relayLink {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*relayLink, 0, len(r.links))
	for k := range r.links {
		out = append(out, k)
	}
	return out
}

func (r *Relay) accept() {
	for {
		c, err := r.ln.Accept()
		if err != nil {
			return
		}
		r.wg.Go(func() { r.serve(c) })
	}
}

func (r *Relay) serve(c net.Conn) {
	r.mu.Lock()
	refuse := r.refuse || r.closed
	r.mu.Unlock()
	if refuse {
		r.count(func(s *RelayStats) { s.Refused++ })
		resetConn(c)
		return
	}
	d := net.Dialer{Timeout: 5 * time.Second}
	t, err := d.DialContext(context.Background(), "tcp", r.target)
	if err != nil {
		r.count(func(s *RelayStats) { s.Refused++ })
		resetConn(c)
		return
	}
	k := &relayLink{r: r, conns: [2]net.Conn{c, t}, done: make(chan struct{})}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		k.close()
		return
	}
	k.cut, r.cutNext = r.cutNext, [2]int64{}
	for d := range k.rng {
		// Fragment sizes must be reproducible from the run's seed; they
		// shape test traffic and protect nothing.
		k.rng[d] = rand.New(rand.NewPCG(r.seed, uint64(r.stats.Accepted)<<1|uint64(d))) //nolint:gosec // G404: seeded on purpose
	}
	r.links[k] = struct{}{}
	r.stats.Accepted++
	r.mu.Unlock()
	var wg sync.WaitGroup
	wg.Go(func() { k.pump(Up) })
	wg.Go(func() { k.pump(Down) })
	wg.Wait()
	k.close()
	r.mu.Lock()
	delete(r.links, k)
	r.mu.Unlock()
}

func (r *Relay) count(f func(*RelayStats)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	f(&r.stats)
}

// relayLink is one accepted connection and its connection to the target.
type relayLink struct {
	r     *Relay
	conns [2]net.Conn // indexed by Side
	done  chan struct{}
	once  sync.Once
	// rng draws Fault.Fragment piece sizes, per Direction; each is used
	// only by that direction's writer.
	rng [2]*rand.Rand

	// Guarded by r.mu.
	cut       [2]int64 // bytes left before a cut, per Direction; 0 = none
	sent      [2]int64
	abandoned [2]bool // per Side
}

// src and dst give the connections dir reads from and writes to.
func (d Direction) src() Side { return Side(d) }
func (d Direction) dst() Side { return Side(1 - d) }

type relayChunk struct {
	b     []byte
	ready time.Time
}

func (k *relayLink) pump(dir Direction) {
	q := make(chan relayChunk, 64)
	var wg sync.WaitGroup
	wg.Go(func() { k.read(dir, q) })
	k.write(dir, q)
	wg.Wait()
}

// waitHeld blocks while dir is held, and reports false once the link or
// the relay is closed.
func (k *relayLink) waitHeld(dir Direction) bool {
	r := k.r
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.faults[dir].Hold && !r.closed && !k.isDone() {
		r.changed.Wait()
	}
	return !r.closed && !k.isDone()
}

func (k *relayLink) isDone() bool {
	select {
	case <-k.done:
		return true
	default:
		return false
	}
}

func (k *relayLink) read(dir Direction, q chan<- relayChunk) {
	defer close(q)
	src := k.conns[dir.src()]
	for {
		if !k.waitHeld(dir) {
			return
		}
		buf := make([]byte, 32<<10)
		n, err := src.Read(buf)
		if n > 0 {
			k.r.mu.Lock()
			f := k.r.faults[dir]
			discard := f.Drop || k.abandoned[dir.dst()]
			if discard {
				k.r.stats.Dropped[dir] += int64(n)
			}
			k.r.mu.Unlock()
			if !discard {
				select {
				case q <- relayChunk{b: buf[:n], ready: time.Now().Add(f.Delay)}:
				case <-k.done:
					return
				}
			}
		}
		if err != nil {
			k.r.mu.Lock()
			abandoned := k.abandoned[dir.src()]
			k.r.mu.Unlock()
			if !errors.Is(err, io.EOF) && !abandoned {
				// Pass a reset on as a reset.
				k.reset()
			}
			return
		}
	}
}

func (k *relayLink) write(dir Direction, q <-chan relayChunk) {
	dst := k.conns[dir.dst()]
	for c := range q {
		if wait := time.Until(c.ready); wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-k.done:
				t.Stop()
				return
			}
		}
		for b := c.b; len(b) > 0; {
			if !k.waitHeld(dir) {
				return
			}
			k.r.mu.Lock()
			f := k.r.faults[dir]
			gone := k.abandoned[dir.dst()]
			left := k.cut[dir] - k.sent[dir]
			k.r.mu.Unlock()
			if gone {
				k.r.count(func(s *RelayStats) { s.Dropped[dir] += int64(len(b)) })
				break
			}
			piece := len(b)
			if f.Fragment > 0 {
				piece = min(piece, 1+k.rng[dir].IntN(f.Fragment))
			}
			if k.cut[dir] > 0 {
				piece = int(min(int64(piece), left))
			}
			n, err := dst.Write(b[:piece])
			k.r.mu.Lock()
			k.sent[dir] += int64(n)
			k.r.stats.Forwarded[dir] += int64(n)
			cutNow := k.cut[dir] > 0 && k.sent[dir] >= k.cut[dir]
			if cutNow {
				k.r.stats.Cut++
			}
			k.r.mu.Unlock()
			if cutNow {
				k.reset()
				return
			}
			if err != nil {
				k.failed(dir.dst())
				break
			}
			b = b[n:]
			if f.FragmentGap > 0 && len(b) > 0 {
				time.Sleep(f.FragmentGap)
			}
		}
	}
	// The source ended (or was abandoned): pass its end on as a FIN
	// unless the destination was abandoned or the link is going away.
	k.r.mu.Lock()
	abandonedSrc, abandonedDst := k.abandoned[dir.src()], k.abandoned[dir.dst()]
	k.r.mu.Unlock()
	if abandonedSrc || abandonedDst {
		return
	}
	if cw, ok := dst.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

// failed handles a write error toward side: an abandoned side swallows
// the bytes; anything else ends the link.
func (k *relayLink) failed(side Side) {
	k.r.mu.Lock()
	abandoned := k.abandoned[side]
	k.r.mu.Unlock()
	if !abandoned {
		k.close()
	}
}

func (k *relayLink) abandon(side Side) {
	k.r.mu.Lock()
	k.abandoned[side] = true
	k.r.changed.Broadcast()
	k.r.mu.Unlock()
	resetConn(k.conns[side])
}

func (k *relayLink) reset() {
	k.once.Do(func() {
		close(k.done)
		for _, c := range k.conns {
			resetConn(c)
		}
		k.wake()
	})
}

func (k *relayLink) close() {
	k.once.Do(func() {
		close(k.done)
		for _, c := range k.conns {
			_ = c.Close()
		}
		k.wake()
	})
}

func (k *relayLink) wake() {
	k.r.mu.Lock()
	k.r.changed.Broadcast()
	k.r.mu.Unlock()
}

// resetConn closes c with an RST rather than a FIN.
func resetConn(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetLinger(0)
	}
	_ = c.Close()
}
