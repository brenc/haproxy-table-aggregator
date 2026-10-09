// Package lab runs a reproducible local HAProxy lab: isolated stock HAProxy
// processes on loopback, a counting HTTP responder, and runtime-socket
// inspection of each process's local stick tables.
//
// Every listener is a socket the harness opens itself and hands to HAProxy
// as an inherited descriptor (bind fd@N), so ports are never probed and
// released. The harness signals only processes it started, and on Linux a
// parent-death signal kills them even if the harness itself is killed.
package lab

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/output"
)

// DefaultNodes are the node names Start uses when Options.Nodes is empty.
var DefaultNodes = []string{"a", "b"}

// DefaultPeriod is the rate period used when Options.Period is zero.
const DefaultPeriod = 10 * time.Second

// HAProxy binds a stats socket first as "<path>.<pid>.tmp", which must fit
// in sun_path (108 bytes on Linux) with its NUL terminator, then renames it.
// PIDs on Linux have at most 7 digits (PID_MAX_LIMIT is 4194304), so the
// longest path that binds whatever PID HAProxy gets is 95 bytes.
const (
	sunPathLen    = 108
	maxPIDDigits  = 7
	maxSocketPath = sunPathLen - 1 - len(".") - maxPIDDigits - len(".tmp")
)

const (
	readyTimeout = 10 * time.Second
	stopTimeout  = 5 * time.Second
)

// Options configures Start.
type Options struct {
	// HAProxy is the path of the stock haproxy executable. Required.
	HAProxy string
	// Period is the http_req_rate period. Tables expire entries after
	// ExpiryFactor periods. Zero means DefaultPeriod.
	Period time.Duration
	// BaseDir holds the lab's temporary directory. Empty means
	// os.TempDir(). Socket paths must stay within HAProxy's limit.
	BaseDir string
	// Nodes names the HAProxy processes. Empty means DefaultNodes.
	Nodes []string
	// Aggregator, if non-nil, gives every node a peers section shared
	// only with the aggregator, attached to the three input tables and
	// the two output tables (OutputTable, MetaTable), and a probe
	// listener reading the output.
	Aggregator *Aggregator
	// Reloadable keeps every node's inherited listeners open so that
	// Node.Reload can hand them to a new process, and binds each node's
	// peers section on a Unix socket in the lab directory instead of a
	// TCP port: on a soft reload the old process connects to the local
	// peer's address to teach the new one, which an inherited descriptor
	// does not have. Node.PeersAddr is then empty, so the aggregator
	// cannot dial the nodes; they dial it.
	Reloadable bool
	// Restartable keeps every node's inherited listeners open, peers
	// bind included, so that Node.Restart can start a fresh process on
	// the same addresses after the old one is gone: a cold restart with
	// empty stick tables. It is implied by Reloadable.
	Restartable bool
	// MasterWorker runs every node in HAProxy's master-worker mode (-W,
	// with a master CLI at Node.MasterSocket), as a service manager
	// does, so that Node.Reload reloads it the stock way: SIGUSR2 to the
	// master, which re-executes itself, starts a new worker, and
	// soft-stops the old one. It implies Reloadable. Node.PID is then
	// the master's PID and Node.WorkerPID the current worker's.
	MasterWorker bool
	// NoSocketTransfer starts a master-worker node with "-x /dev/null",
	// the documented way to stop a reload's new worker from fetching
	// the listening sockets from the current one: it binds its own
	// (inherited descriptors and fresh Unix sockets) instead. A reload
	// then does not wait on the old worker, which can be stopped
	// (SIGSTOP) to hold back its handover.
	NoSocketTransfer bool
	// SidePeers gives every node a second, unrelated peers section
	// holding only the node itself (the stock way to keep a table
	// across reloads), with one table, SideTable, that the lab listener
	// also tracks. It is never shared with the aggregator; it exists to
	// expose effects one section's reload handover may have on another.
	// SideTable is declared before the other tables unless SideLast is
	// set: on a reload, stock HAProxy hands over only one peers section,
	// and the section whose table is declared first is the one measured
	// to survive (docs/plans/12-reload-continuity.md, U1).
	SidePeers bool
	// SideLast declares SideTable after every other table (SidePeers).
	SideLast bool
	// ShmStatsFile sets HAProxy's shm-stats-file directive (3.4 and
	// later; 3.2 rejects it) to a file in the lab directory. Besides
	// counters, it makes every process of a node, old and new workers
	// alike, read its rate clock from that shared mapping (see
	// src/stats-file.c).
	ShmStatsFile bool
	// LabTableSize, when positive, is the size of LabTable (default
	// 1k entries), so that a test can fill it and make HAProxy evict
	// its least recently used entries.
	LabTableSize int
	// Threads is every node's nbthread, 1 to MaxThreads. Zero means 1,
	// the default for every other lab test, which keeps their timing
	// and per-request ordering independent of thread scheduling.
	Threads int
	// TableExpire, when positive, is the expire of the input tables and
	// the aggregate output table instead of ExpiryFactor periods
	// (whole milliseconds; the load qualification's 10 minutes).
	TableExpire time.Duration
	// OutputTableSize, when positive, is the size of OutputTable
	// (default 1k entries).
	OutputTableSize int
	// DirectReturn makes the lab listener answer 200 itself once it
	// tracked the request, instead of forwarding it to the responder:
	// the load generator's requests then cost HAProxy and the
	// generator only, and the responder (which remembers every request
	// ID) is not in the measured path. The tracking and lookup rules
	// are unchanged; responses carry no request ID.
	DirectReturn bool
	// MaxConn is every node's global maxconn; zero means 256.
	MaxConn int
}

// MaxThreads bounds Options.Threads: enough to exercise HAProxy's
// multithreaded peers and stick-table paths on a small CI runner.
const MaxThreads = 16

// Aggregator describes the aggregator peer the lab nodes are configured
// with. Each node's own peer name is its node name.
type Aggregator struct {
	// Name is the aggregator's peer name.
	Name string
	// Addr is the address every node dials to reach the aggregator: a
	// loopback ip:port, since the lab stays on loopback.
	Addr string
	// NodeAddrs overrides Addr per node name. A loopback address nothing
	// listens on keeps a node from ever dialing the aggregator itself.
	NodeAddrs map[string]string
	// OutputFirst names nodes whose configuration declares the output
	// tables before the input tables. HAProxy numbers a peers section's
	// tables in configuration order, so those nodes announce different
	// table IDs than the others.
	OutputFirst []string
	// Limit, when positive, makes every node's lab listener enforce it
	// as the full per-proxy threshold of requests per period: locally
	// on the node's own http_req_rate always, and on the aggregate
	// output's rate while it is authoritative (see output package
	// documentation). Either can answer 429. Zero enforces nothing.
	Limit int
	// TLS, when non-nil, makes every node's aggregator peers section
	// use mutual TLS; without it the section is plaintext.
	TLS *PeerTLS
}

// PeerTLS is the mutual TLS configuration of the nodes' aggregator peers
// sections. The files are referenced, never copied, so a test can replace
// one and restart or reload a node to pick it up.
type PeerTLS struct {
	// AggIdentity is the DNS name each node requires in the aggregator's
	// certificate when it connects to the aggregator ("verifyhost").
	AggIdentity string
	// Nodes holds every node's files, by node name.
	Nodes map[string]NodeTLS
}

// NodeTLS is one node's mutual TLS files and identity.
type NodeTLS struct {
	// Cert is the PEM file holding the node's certificate and private
	// key (HAProxy's "crt").
	Cert string
	// CAFile is the PEM file of the CAs the node trusts (HAProxy's
	// "ca-file"): the aggregator's, and its own, which its old process
	// presents to the new one during a reload.
	CAFile string
	// Identity is the DNS name in the node's own certificate, checked
	// when its old process connects to the new one.
	Identity string
}

func (a *Aggregator) addr(node string) string {
	if v, ok := a.NodeAddrs[node]; ok {
		return v
	}
	return a.Addr
}

// Lab is a running set of independent HAProxy nodes sharing one responder.
// Nodes are not peered with each other or with anything else.
type Lab struct {
	// Dir is the lab's private temporary directory, removed by Close.
	Dir string
	// Period is the configured rate period.
	Period time.Duration
	// Responder is the shared origin server and traffic ground truth.
	Responder *Responder
	// Nodes are the running HAProxy processes in Options.Nodes order.
	Nodes []*Node
	// Record identifies the toolchain and binary used for this run.
	Record RunRecord

	traffic   trafficCounter
	closeOnce sync.Once
	closeErr  error
}

// Node is one owned HAProxy process.
type Node struct {
	// Name is the node's lab name, also sent upstream in NodeHeader.
	Name string
	// LabAddr is the isolated lab listener (127.0.0.1:port).
	LabAddr string
	// ProdAddr4 is the production-style listener on 127.0.0.1.
	ProdAddr4 string
	// ProxyAddr is the PROXY-protocol listener (127.0.0.1:port). Every
	// connection must start with a PROXY header; see ProxyClient.
	ProxyAddr string
	// ProdAddr6 is the production-style listener on [::1], or empty when
	// IPv6 loopback is unavailable on this host.
	ProdAddr6 string
	// PeersAddr is the node's peers bind (127.0.0.1:port) when the lab has
	// an aggregator and is not Reloadable, or empty.
	PeersAddr string
	// PeersPath is the node's peers bind (a Unix socket path) when the lab
	// has an aggregator and is Reloadable, or empty.
	PeersPath string
	// ProbeAddr is the output probe listener (127.0.0.1:port) when the lab
	// has an aggregator, or empty. See Client.Probe.
	ProbeAddr string
	// Listeners are the listener addresses of a custom node (see
	// StartCustom), in CustomOptions order. The lab listener fields above
	// are empty for a custom node.
	Listeners []string
	// Socket is the admin-level runtime API socket.
	Socket string
	// ConfigPath is the generated configuration file.
	ConfigPath string
	// LogPath receives HAProxy's stdout and stderr.
	LogPath string
	// MasterSocket is the master CLI socket of a master-worker node
	// (Options.MasterWorker), or empty.
	MasterSocket string

	cmd    *exec.Cmd
	exited chan struct{}
	proc   *process

	// For a master-worker node: the current worker's PID, and every
	// worker a reload replaced.
	worker      int
	pastWorkers []int
	noTransfer  bool

	// For Reload: the binary, the lab directory, the listeners kept
	// open, and the processes a reload replaced, which Close stops too.
	haproxy string
	dir     string
	files   []*os.File
	retired []*process
}

// process is one started HAProxy process.
type process struct {
	cmd     *exec.Cmd
	exited  chan struct{}
	waitErr error
}

// Start creates the lab directory, starts the responder, and starts one
// HAProxy process per node, waiting until each answers on its runtime
// socket. On error everything already started is torn down.
func Start(ctx context.Context, opts Options) (_ *Lab, err error) {
	if opts.HAProxy == "" {
		return nil, errors.New("lab: no haproxy executable given")
	}
	if opts.Period == 0 {
		opts.Period = DefaultPeriod
	}
	if opts.Period < time.Second || opts.Period%time.Millisecond != 0 {
		return nil, fmt.Errorf("lab: period %v must be whole milliseconds and at least 1s", opts.Period)
	}
	if opts.Threads < 0 || opts.Threads > MaxThreads {
		return nil, fmt.Errorf("lab: %d threads, want 0 to %d", opts.Threads, MaxThreads)
	}
	if opts.TableExpire < 0 || opts.TableExpire%time.Millisecond != 0 || opts.OutputTableSize < 0 ||
		opts.LabTableSize < 0 || opts.MaxConn < 0 {
		return nil, fmt.Errorf("lab: table expire %v, output size %d, lab size %d, maxconn %d: want whole "+
			"milliseconds and non-negative sizes", opts.TableExpire, opts.OutputTableSize, opts.LabTableSize, opts.MaxConn)
	}
	nodes := opts.Nodes
	if len(nodes) == 0 {
		nodes = DefaultNodes
	}
	if err = validateNodeNames(nodes); err != nil {
		return nil, err
	}
	if agg := opts.Aggregator; agg != nil {
		if err = validateAggregator(agg, nodes); err != nil {
			return nil, err
		}
	}
	record, err := NewRunRecord(ctx, opts.HAProxy, opts.Period)
	if err != nil {
		return nil, err
	}

	base := opts.BaseDir
	if base == "" {
		base = os.TempDir()
	}
	dir, err := os.MkdirTemp(base, "htalab-")
	if err != nil {
		return nil, fmt.Errorf("lab: %w", err)
	}
	l := &Lab{Dir: dir, Period: opts.Period, Record: record}
	defer func() {
		if err != nil {
			err = errors.Join(err, l.Close())
		}
	}()

	if l.Responder, err = StartResponder(); err != nil {
		return nil, err
	}
	reloadable := opts.Reloadable || opts.MasterWorker
	for _, name := range nodes {
		n, startErr := l.startNode(ctx, record.HAProxyPath, name, opts, reloadable,
			reloadable || opts.Restartable)
		if n != nil {
			l.Nodes = append(l.Nodes, n)
		}
		if startErr != nil {
			return nil, startErr
		}
	}
	l.registerTraffic()
	return l, nil
}

func validateNodeNames(names []string) error {
	for i, name := range names {
		if name == "" || strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789") != "" {
			return fmt.Errorf("lab: node name %q must be lowercase alphanumeric", name)
		}
		if slices.Contains(names[:i], name) {
			return fmt.Errorf("lab: duplicate node name %q", name)
		}
	}
	return nil
}

func validateAggregator(agg *Aggregator, nodes []string) error {
	if agg.Name == "" || strings.ContainsAny(agg.Name, " \t\r\n#") {
		return fmt.Errorf("lab: aggregator peer name %q is not a plain word", agg.Name)
	}
	if slices.Contains(nodes, agg.Name) {
		return fmt.Errorf("lab: aggregator peer name %q is also a node name", agg.Name)
	}
	if agg.Limit < 0 {
		return fmt.Errorf("lab: aggregator limit %d is negative", agg.Limit)
	}
	for _, name := range agg.OutputFirst {
		if !slices.Contains(nodes, name) {
			return fmt.Errorf("lab: aggregator OutputFirst names %q, which is not a node", name)
		}
	}
	if agg.TLS != nil {
		plain := func(s string) bool { return s != "" && !strings.ContainsAny(s, " \t\r\n#\\'\"") }
		if !plain(agg.TLS.AggIdentity) {
			return fmt.Errorf("lab: TLS aggregator identity %q is not a plain word", agg.TLS.AggIdentity)
		}
		for _, name := range nodes {
			nt, ok := agg.TLS.Nodes[name]
			if !ok || !plain(nt.Cert) || !plain(nt.CAFile) || !plain(nt.Identity) {
				return fmt.Errorf("lab: TLS files for node %s missing or not plain words: %+v", name, nt)
			}
		}
	}
	for _, name := range nodes {
		// The lab stays on loopback, plaintext or not.
		ap, err := netip.ParseAddrPort(agg.addr(name))
		if err != nil || !ap.Addr().IsLoopback() || ap.Addr().Zone() != "" || ap.Port() == 0 {
			return fmt.Errorf("lab: aggregator address %q for node %s must be a loopback ip:port", agg.addr(name), name)
		}
	}
	return nil
}

// Node returns the node with the given name, or nil.
func (l *Lab) Node(name string) *Node {
	for _, n := range l.Nodes {
		if n.Name == name {
			return n
		}
	}
	return nil
}

// Close stops every node (SIGTERM, then SIGKILL after a grace period),
// stops the responder, and removes the lab directory. It is safe to call
// more than once.
func (l *Lab) Close() error {
	l.closeOnce.Do(func() {
		l.unregisterTraffic()
		var errs []error
		for _, n := range l.Nodes {
			errs = append(errs, n.stop())
		}
		if l.Responder != nil {
			errs = append(errs, l.Responder.Close())
		}
		errs = append(errs, os.RemoveAll(l.Dir))
		l.closeErr = errors.Join(errs...)
	})
	return l.closeErr
}

type inheritedListener struct {
	addr string
	file *os.File
}

func listenInherited(ctx context.Context, network, address string) (inheritedListener, error) {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, network, address)
	if err != nil {
		return inheritedListener{}, err
	}
	defer func() { _ = ln.Close() }()
	tl, ok := ln.(*net.TCPListener)
	if !ok {
		return inheritedListener{}, fmt.Errorf("listen %s: unexpected listener %T", address, ln)
	}
	f, err := tl.File()
	if err != nil {
		return inheritedListener{}, fmt.Errorf("listen %s: %w", address, err)
	}
	return inheritedListener{addr: ln.Addr().String(), file: f}, nil
}

func (l *Lab) startNode(ctx context.Context, haproxy, name string, opts Options, reloadable, keep bool,
) (*Node, error) {
	agg := opts.Aggregator
	n := &Node{
		Name:       name,
		Socket:     filepath.Join(l.Dir, name+".sock"),
		ConfigPath: filepath.Join(l.Dir, name+".cfg"),
		LogPath:    filepath.Join(l.Dir, name+".log"),
		haproxy:    haproxy,
		dir:        l.Dir,
	}
	if opts.MasterWorker {
		n.MasterSocket = filepath.Join(l.Dir, name+".master")
		n.noTransfer = opts.NoSocketTransfer
	}
	shm := ""
	if opts.ShmStatsFile {
		shm = filepath.Join(l.Dir, name+".shm")
	}
	sideBind := ""
	if opts.SidePeers {
		sideBind = filepath.Join(l.Dir, name+".side")
	}
	for _, p := range []string{n.Socket, filepath.Join(l.Dir, name+".peers"), n.MasterSocket, sideBind} {
		if len(p) > maxSocketPath {
			return nil, fmt.Errorf("lab: socket path %s exceeds HAProxy's %d-byte limit; use a shorter BaseDir or TMPDIR",
				p, maxSocketPath)
		}
	}

	var files []*os.File
	defer func() {
		if keep {
			n.files = files
			return
		}
		for _, f := range files {
			_ = f.Close()
		}
	}()
	inherit := func(network, address string) (string, string, error) {
		il, err := listenInherited(ctx, network, address)
		if err != nil {
			return "", "", err
		}
		files = append(files, il.file)
		// ExtraFiles[i] becomes descriptor 3+i in the child.
		return il.addr, fmt.Sprintf("fd@%d", 2+len(files)), nil
	}

	labAddr, labBind, err := inherit("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("lab: node %s lab listener: %w", name, err)
	}
	prod4, prod4Bind, err := inherit("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("lab: node %s prod listener: %w", name, err)
	}
	proxyAddr, proxyBind, err := inherit("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("lab: node %s proxy listener: %w", name, err)
	}
	prodBinds := []string{prod4Bind}
	prod6, prod6Bind, err := inherit("tcp6", "[::1]:0")
	if err == nil {
		prodBinds = append(prodBinds, prod6Bind)
	} else {
		prod6 = ""
	}
	n.LabAddr, n.ProdAddr4, n.ProdAddr6, n.ProxyAddr = labAddr, prod4, prod6, proxyAddr
	var aggName, aggAddr, peersBind, probeBind, aggIdentity string
	var nodeTLS *NodeTLS
	outputFirst, limit := false, 0
	if agg != nil && reloadable {
		n.PeersPath = filepath.Join(l.Dir, name+".peers")
		peersBind = n.PeersPath
	} else if agg != nil {
		if n.PeersAddr, peersBind, err = inherit("tcp4", "127.0.0.1:0"); err != nil {
			return nil, fmt.Errorf("lab: node %s peers listener: %w", name, err)
		}
	}
	if agg != nil {
		if n.ProbeAddr, probeBind, err = inherit("tcp4", "127.0.0.1:0"); err != nil {
			return nil, fmt.Errorf("lab: node %s probe listener: %w", name, err)
		}
		aggName, aggAddr = agg.Name, agg.addr(name)
		outputFirst = slices.Contains(agg.OutputFirst, name)
		limit = agg.Limit
		if agg.TLS != nil {
			nt := agg.TLS.Nodes[name]
			nodeTLS, aggIdentity = &nt, agg.TLS.AggIdentity
		}
	}

	labSize, outSize := "1k", "1k"
	if opts.LabTableSize > 0 {
		labSize = strconv.Itoa(opts.LabTableSize)
	}
	if opts.OutputTableSize > 0 {
		outSize = strconv.Itoa(opts.OutputTableSize)
	}
	expire := ExpiryFactor * l.Period
	if opts.TableExpire > 0 {
		expire = opts.TableExpire
	}
	cfg, err := renderConfig(configParams{
		Node:         name,
		Socket:       n.Socket,
		LabBind:      labBind,
		ProdBinds:    prodBinds,
		ProxyBind:    proxyBind,
		Responder:    l.Responder.Addr(),
		PeriodMS:     millis(l.Period),
		ExpireMS:     millis(expire),
		LabSize:      labSize,
		OutSize:      outSize,
		Direct:       opts.DirectReturn,
		MaxConn:      opts.MaxConn,
		LabTable:     LabTable,
		ProdTable:    ProdTable,
		ProxyTable:   ProxyTable,
		ClientHdr:    ClientHeader,
		NodeHdr:      NodeHeader,
		ListenerHdr:  ListenerHeader,
		KeyHdr:       KeyHeader,
		LookupHdr:    LookupHeader,
		AggName:      aggName,
		AggAddr:      aggAddr,
		PeersBind:    peersBind,
		TLS:          nodeTLS,
		AggIdentity:  aggIdentity,
		OutputFirst:  outputFirst,
		ProbeBind:    probeBind,
		OutTable:     OutputTable,
		MetaTable:    MetaTable,
		MetaExpMS:    millis(MetaExpire),
		OutSlots:     OutputSlots,
		OutLimit:     OutputLimit,
		LeaseMS:      output.LeaseWindowMillis,
		ProbeHdrs:    probeHeaders(OutputTable, MetaTable),
		Limit:        limit,
		AuthHdr:      AuthorityHeader,
		DenyHdr:      DenyHeader,
		LocalRateHdr: LocalRateHeader,
		AggRateHdr:   AggRateHeader,
		PIDHdr:       PIDHeader,
		SideBind:     sideBind,
		SideLast:     opts.SideLast,
		SideTable:    SideTable,
		ShmStats:     shm,
		Threads:      opts.Threads,
	})
	if err != nil {
		return nil, err
	}
	if err := n.spawn(ctx, haproxy, l.Dir, cfg, files, n.masterArgs()...); err != nil {
		if n.cmd == nil {
			return nil, fmt.Errorf("lab: node %s: %w", name, err)
		}
		return n, fmt.Errorf("lab: node %s: %w", name, err)
	}
	return n, nil
}

// spawn writes cfg to n.ConfigPath, starts haproxy in the foreground with
// files as inherited descriptors 3, 4, ..., and waits until it answers on
// n.Socket. If the process started, n owns it even when spawn fails.
func (n *Node) spawn(ctx context.Context, haproxy, dir string, cfg []byte, files []*os.File, args ...string) error {
	if err := os.WriteFile(n.ConfigPath, cfg, 0o600); err != nil {
		return err
	}
	return n.start(ctx, haproxy, dir, files, os.O_TRUNC, args...)
}

// masterArgs returns the extra arguments that start a master-worker
// node's master with its CLI, or none.
func (n *Node) masterArgs() []string {
	if n.MasterSocket == "" {
		return nil
	}
	if n.noTransfer {
		return []string{"-W", "-S", n.MasterSocket, "-x", "/dev/null"}
	}
	return []string{"-W", "-S", n.MasterSocket}
}

// start starts haproxy on n.ConfigPath with extra arguments, makes it
// n's process, and waits until it answers on n.Socket. logFlag is
// os.O_TRUNC or os.O_APPEND for n.LogPath.
func (n *Node) start(ctx context.Context, haproxy, dir string, files []*os.File, logFlag int, args ...string) error {
	logFile, err := os.OpenFile(n.LogPath, os.O_CREATE|os.O_WRONLY|logFlag, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = logFile.Close() }()

	//nolint:noctx,gosec // G204: running the operator-chosen haproxy is the
	// point; its lifetime is owned by Close rather than a context.
	cmd := exec.Command(haproxy, append([]string{"-db", "-f", n.ConfigPath}, args...)...)
	cmd.Dir = dir
	cmd.Env = []string{}
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.ExtraFiles = files
	if err := startOwned(cmd); err != nil {
		return fmt.Errorf("start: %w", err)
	}
	p := &process{cmd: cmd, exited: make(chan struct{})}
	n.cmd, n.exited, n.proc = cmd, p.exited, p
	go func() {
		p.waitErr = cmd.Wait()
		close(p.exited)
	}()

	if err := n.waitReady(ctx); err != nil {
		return fmt.Errorf("%w\n%s", err, n.logTail())
	}
	return nil
}

// Reload soft-reloads a node of a Reloadable lab as an init system
// would. A master-worker node (Options.MasterWorker) gets SIGUSR2, the
// stock reload signal: its master re-executes itself and starts a new
// worker on the inherited listeners, then soft-stops the old worker.
// Otherwise Reload starts a new HAProxy process on the same
// configuration and listeners with -sf naming the current one. Either
// way the old process stops accepting and, as HAProxy does on every
// soft reload, connects to the new process's local peer to teach it
// every shared stick table, then exits once its connections end. Reload
// returns once the new process answers on the runtime socket; the old
// one keeps running until it finishes (Close stops it if it has not).
func (n *Node) Reload(ctx context.Context) error {
	if n.files == nil {
		return fmt.Errorf("lab: node %s is not reloadable", n.Name)
	}
	if n.Exited() {
		return fmt.Errorf("lab: node %s has exited", n.Name)
	}
	if n.MasterSocket != "" {
		n.pastWorkers = append(n.pastWorkers, n.worker)
		if err := n.cmd.Process.Signal(syscall.SIGUSR2); err != nil {
			return fmt.Errorf("lab: reload node %s: %w", n.Name, err)
		}
		if err := n.waitReady(ctx); err != nil {
			return fmt.Errorf("lab: reload node %s: %w\n%s", n.Name, err, n.logTail())
		}
		return nil
	}
	n.retired = append(n.retired, n.proc)
	if err := n.start(ctx, n.haproxy, n.dir, n.files, os.O_APPEND, "-sf", strconv.Itoa(n.PID())); err != nil {
		return fmt.Errorf("lab: reload node %s: %w", n.Name, err)
	}
	return nil
}

// Restart cold-restarts a node of a Restartable (or Reloadable) lab: it
// stops the current process, with SIGKILL if kill is set (a crash) or
// SIGTERM otherwise, waits for it to exit, and starts a new process on
// the same configuration and listeners with no -sf, so nothing hands
// its stick tables over: the new process starts empty. Connections
// queued on the listeners meanwhile reach the new process. Restart
// returns once the new process answers on the runtime socket.
func (n *Node) Restart(ctx context.Context, kill bool) error {
	if n.files == nil {
		return fmt.Errorf("lab: node %s is not restartable", n.Name)
	}
	for _, p := range append(n.retired, n.proc) {
		if p == nil {
			continue
		}
		select {
		case <-p.exited:
			continue
		default:
		}
		if kill {
			if err := p.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				return fmt.Errorf("lab: kill node %s: %w", n.Name, err)
			}
			<-p.exited
		} else if err := stopProcess(n.Name, p.cmd, p.exited); err != nil {
			return err
		}
	}
	n.retired, n.worker, n.pastWorkers = nil, 0, nil
	if err := n.start(ctx, n.haproxy, n.dir, n.files, os.O_APPEND, n.masterArgs()...); err != nil {
		return fmt.Errorf("lab: restart node %s: %w", n.Name, err)
	}
	return nil
}

func (n *Node) waitReady(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-n.exited:
			return fmt.Errorf("haproxy exited during startup: %w", n.proc.waitErr)
		case <-ctx.Done():
			return fmt.Errorf("haproxy not ready: %w", ctx.Err())
		case <-tick.C:
		}
		// After a reload the socket path may still reach the old
		// process for a moment: wait for this one's own PID, or for
		// a master-worker node, for a worker that is neither the
		// master nor one a reload replaced.
		// Bound each attempt: a stopped old process (SIGSTOP) still
		// accepts on the path until the new one replaces it, and would
		// otherwise hold this attempt for the whole startup timeout.
		attempt, cancelAttempt := context.WithTimeout(ctx, 500*time.Millisecond)
		reply, err := RuntimeCommand(attempt, n.Socket, "show info")
		cancelAttempt()
		if err != nil {
			continue
		}
		pid := infoPID(reply)
		if n.MasterSocket == "" {
			if pid == n.PID() {
				return nil
			}
			continue
		}
		if pid != 0 && pid != n.PID() && !slices.Contains(n.pastWorkers, pid) {
			n.worker = pid
			return nil
		}
	}
}

// infoPID returns the Pid line of a "show info" reply, or 0.
func infoPID(reply string) int {
	for line := range strings.Lines(reply) {
		if v, ok := strings.CutPrefix(strings.TrimSpace(line), "Pid: "); ok {
			pid, err := strconv.Atoi(v)
			if err == nil {
				return pid
			}
		}
	}
	return 0
}

func (n *Node) logTail() string {
	b, err := os.ReadFile(n.LogPath)
	if err != nil {
		return ""
	}
	const limit = 4096
	if len(b) > limit {
		b = b[len(b)-limit:]
	}
	return string(b)
}

// PID returns the ID of the HAProxy process the harness started, or 0
// if it was never started. For a master-worker node that is the master,
// which a reload re-executes in place, so it keeps its PID.
func (n *Node) PID() int {
	if n.cmd == nil || n.cmd.Process == nil {
		return 0
	}
	return n.cmd.Process.Pid
}

// WorkerPID returns the PID of the process serving traffic: the current
// worker of a master-worker node, as of the last start or reload, or
// PID otherwise.
func (n *Node) WorkerPID() int {
	if n.MasterSocket == "" {
		return n.PID()
	}
	return n.worker
}

// PastWorkers returns the PIDs of the workers reloads of a master-worker
// node replaced, oldest first. Some may still be draining.
func (n *Node) PastWorkers() []int {
	return slices.Clone(n.pastWorkers)
}

// Exited reports whether the process has exited.
func (n *Node) Exited() bool {
	select {
	case <-n.exited:
		return true
	default:
		return false
	}
}

// Runtime sends one runtime API command to this node.
func (n *Node) Runtime(ctx context.Context, command string) (string, error) {
	return RuntimeCommand(ctx, n.Socket, command)
}

// ShowTable dumps and parses one of this node's stick tables.
func (n *Node) ShowTable(ctx context.Context, table string) (Table, error) {
	reply, err := n.Runtime(ctx, "show table "+table)
	if err != nil {
		return Table{}, err
	}
	return ParseTable(reply)
}

// Addrs returns every listener address the node owns.
func (n *Node) Addrs() []string {
	var addrs []string
	for _, a := range []string{n.LabAddr, n.ProdAddr4, n.ProxyAddr, n.ProdAddr6, n.PeersAddr, n.PeersPath, n.ProbeAddr} {
		if a != "" {
			addrs = append(addrs, a)
		}
	}
	return append(addrs, n.Listeners...)
}

func (n *Node) stop() error {
	defer func() {
		for _, f := range n.files {
			_ = f.Close()
		}
		n.files = nil
	}()
	var errs []error
	for _, p := range n.retired {
		errs = append(errs, stopProcess(n.Name, p.cmd, p.exited))
	}
	if n.cmd != nil {
		errs = append(errs, stopProcess(n.Name, n.cmd, n.exited))
	}
	return errors.Join(errs...)
}

// stopProcess sends SIGTERM, then SIGKILL after a grace period, unless the
// process has exited.
func stopProcess(name string, cmd *exec.Cmd, exited <-chan struct{}) error {
	select {
	case <-exited:
		return nil
	default:
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-exited:
		return nil
	case <-time.After(stopTimeout):
	}
	if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("lab: kill node %s: %w", name, err)
	}
	<-exited
	return nil
}
