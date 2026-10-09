// Package config loads and validates the aggregator daemon's configuration:
// a strict JSON document naming the local peer identity, the peers
// transport, the optional listen address, the explicit source peers, the
// input tables, the output tables, and session timing. Nothing is
// discovered from the environment.
//
// # Transport
//
// Every peers session uses mutual TLS unless the configuration explicitly
// selects the isolated-lab plaintext mode; exactly one of the two must be
// configured, and there is no default.
//
// With "tls", the daemon presents cert_file/key_file, trusts the CA
// certificates in ca_file for source certificates, and binds each source
// to the one certificate identity (a DNS subjectAltName) given as its
// "identity"; the policy is documented in package peertls. Addresses may
// then be anywhere: listen is an IP literal (or empty host for every
// address) with a port, a source address an IP literal or a host name
// with a port. Relative file names are resolved against the directory of
// the configuration file. The files are read when the daemon starts, so a
// replaced certificate or key takes effect at the next restart.
//
//	{
//	  "local_peer": "agg",
//	  "tls": {
//	    "cert_file": "/etc/htad/tls/htad.crt",
//	    "key_file": "/etc/htad/tls/htad.key",
//	    "ca_file": "/etc/htad/tls/sources-ca.pem"
//	  },
//	  "listen": "192.0.2.10:10000",
//	  "sources": [
//	    {"name": "a", "identity": "a.peers.example"},
//	    {"name": "b", "identity": "b.peers.example", "address": "192.0.2.12:10002"}
//	  ],
//	  "tables": [{"name": "req_in", "period": "10s"}],
//	  "outputs": [
//	    {"name": "req_agg", "kind": "aggregate", "input": "req_in", "expire": "30s"},
//	    {"name": "req_meta", "kind": "metadata", "expire": "2s"}
//	  ]
//	}
//
// Plaintext is accepted only with the explicit isolated-lab switch
// "insecure_plaintext_loopback_lab", no "tls" block, no source identity,
// and every address a loopback IP literal: plaintext can never be enabled
// off loopback, by default or otherwise.
//
//	{
//	  "local_peer": "agg",
//	  "insecure_plaintext_loopback_lab": true,
//	  "listen": "127.0.0.1:10000",
//	  "sources": [
//	    {"name": "a"},
//	    {"name": "b", "address": "127.0.0.1:10001"}
//	  ],
//	  "tables": [{"name": "lab_in", "period": "10s"}],
//	  "outputs": [
//	    {"name": "lab_out", "kind": "aggregate", "input": "lab_in", "expire": "30s"},
//	    {"name": "lab_meta", "kind": "metadata", "expire": "2s"}
//	  ]
//	}
//
// # Tables
//
// Output tables are optional; their layout is fixed by package output.
// Each must match the source's own stick table of that name (gpt(4) and
// the same expire), no output name may be an input table name, a
// metadata table expires after at most output.MaxLease. An aggregate
// output names the input table whose aggregate rate it publishes; each
// input has at most one. Without a metadata table, which carries the
// lease, HAProxy never treats an aggregate as authoritative. request_resync
// may only be true (the default): a source becomes ready only after a
// complete resync.
//
// # Resource bounds
//
// Every in-memory structure has a configured or fixed bound, validated
// here before any listener opens; changing one needs a restart:
//
//   - max_source_entries (default 131072, at most 4194304): snapshot
//     entries per source; sources times max_source_entries at most
//     MaxTotalEntries. A new key beyond it is refused and degrades the
//     source (local fallback) until a later session's complete resync.
//   - max_published_keys (default 262144, at most 1048576): keys published
//     across the aggregate outputs. Beyond it no lease is granted until
//     every key that needs publishing fits again.
//   - event_queue (default 1024): queued session events; a full queue
//     ends the waiting session (see package sources).
//   - Fixed per session: the parser buffer (package peerwire limits) and
//     the output queue (peersession.HardBacklog); in total: 64
//     connections in handshake, from one IP address twice the configured
//     sources (at least 8; see package sources).
//
// # Diagnostics
//
// The optional "diagnostics" block opens an HTTP listener for liveness,
// readiness, status, and metrics (package diag). It is off unless
// configured, and its listen address must be a loopback IP literal with
// a port unless "allow_non_loopback" is true, which also permits an empty
// host (every address). It serves no table contents and no credentials,
// but source and table names and session state are operational
// information: expose it beyond the host only to a trusted network.
//
//	"diagnostics": {"listen": "127.0.0.1:9180"}
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/output"
	"github.com/brenc/haproxy-table-aggregator/internal/peermsg"
	"github.com/brenc/haproxy-table-aggregator/internal/peerwire"
)

// MaxFileSize bounds the configuration file.
const MaxFileSize = 1 << 20

// Bounds on list sizes. They keep a mistaken configuration from creating
// unbounded per-source or per-table state.
const (
	MaxSources = 64
	MaxTables  = 64
)

// Defaults applied to omitted settings.
const (
	// DefaultHeartbeat matches HAProxy's own heartbeat interval.
	DefaultHeartbeat        = 3 * time.Second
	DefaultIdleTimeout      = 10 * time.Second
	DefaultHandshakeTimeout = 5 * time.Second
	DefaultReconnectMin     = 100 * time.Millisecond
	DefaultReconnectMax     = 5 * time.Second
	DefaultEventQueue       = 1024
	DefaultEventTimeout     = time.Second
	DefaultMaxSessionTables = 32
	DefaultHealthTimeout    = 5 * time.Second
	DefaultMaxSourceEntries = 1 << 17
)

// Limits on source health and snapshot capacity. A source counts as
// healthy only while its last message is younger than the health timeout;
// HAProxy heartbeats every 3 seconds when idle, so a timeout below 4
// seconds would fail quiet but healthy sources, and above 8 seconds a
// silent source could not fall back within the 10-second target.
//
// MaxTotalEntries bounds every source's entry capacity together (sources
// times max_source_entries): phase 14 measured about 280 bytes of heap
// per stored entry, so the bound keeps a valid configuration's snapshots
// within a few GiB. Published keys are bounded separately
// (max_published_keys, output.MaxMaxKeys), because every session teaches
// them all at once.
const (
	MinHealthTimeout    = 4 * time.Second
	MaxHealthTimeout    = 8 * time.Second
	MaxMaxSourceEntries = 1 << 22
	MaxTotalEntries     = 1 << 23
)

// Limits on timing settings. HAProxy declares a peer dead when a whole
// 5-second reconnect window passes without a message from it, so the
// heartbeat interval must stay below that with margin. HAProxy itself
// heartbeats every 3 seconds when idle, so an idle timeout below 4 seconds
// would drop quiet but healthy sources.
const (
	MaxHeartbeat   = 4 * time.Second
	MinIdleTimeout = 4 * time.Second
	maxTiming      = time.Minute
	minTiming      = 10 * time.Millisecond
	maxEventQueue  = 1 << 20
)

// ErrInvalid is wrapped by every validation error.
var ErrInvalid = errors.New("config: invalid configuration")

// Config is a validated configuration. Durations are positive and every
// field is filled in, defaults included.
type Config struct {
	// InsecurePlaintextLoopbackLab records the explicit switch that
	// permits plaintext sessions on loopback; see CheckTransport. It is
	// set exactly when TLS is nil.
	InsecurePlaintextLoopbackLab bool
	// TLS is the mutual TLS configuration of every session, or nil for
	// the isolated loopback lab's plaintext.
	TLS *TLS
	// LocalPeer is this daemon's peer name: the name HAProxy configures
	// for it as a "server" in its peers section, and the name it sends in
	// its own hellos.
	LocalPeer string
	// Listen is the address accepting sessions that sources open, or
	// empty for none: a loopback IP literal in plaintext mode.
	Listen string
	// Sources are the configured source peers, in file order.
	Sources []Source
	// Tables are the input tables, in file order.
	Tables []Table
	// Outputs are the output tables, in file order, which is the order
	// sessions announce them in. Their names differ from every input
	// table's.
	Outputs []Output
	// Heartbeat is the longest the daemon stays silent on a session.
	Heartbeat time.Duration
	// IdleTimeout fails a session after this long without a complete
	// message from the source.
	IdleTimeout time.Duration
	// HandshakeTimeout bounds dialing plus the whole hello exchange.
	HandshakeTimeout time.Duration
	// ReconnectMin and ReconnectMax bound the jittered exponential
	// backoff between outbound connection attempts to one source.
	ReconnectMin time.Duration
	ReconnectMax time.Duration
	// EventQueue is the capacity of the application event queue.
	EventQueue int
	// EventTimeout is how long a session waits for room in a full event
	// queue before failing without acknowledging the update.
	EventTimeout time.Duration
	// MaxSessionTables bounds the table IDs one session may bind: every
	// table the source shares with this peer counts, input or not, so it
	// is at least the number of input and output tables.
	MaxSessionTables int
	// RequestResync makes each new session ask its source for a full
	// resynchronization. A source becomes ready only after a complete
	// one, so Validate refuses false; the field stays so a Config built
	// directly (in tests) can still exercise sessions without it.
	RequestResync bool
	// HealthTimeout is the source-health bound: a source is healthy only
	// while its session's last processed message was read less than this
	// long ago (see package snapshot).
	HealthTimeout time.Duration
	// MaxSourceEntries bounds the snapshot entries kept for one source,
	// across its input tables. A new key that would exceed it first
	// releases the source's entries that only an earlier session
	// delivered; if that is not enough, the update is refused and
	// degrades the source (see package snapshot).
	MaxSourceEntries int
	// MaxPublishedKeys bounds the keys published across every aggregate
	// output table (output.StoreOptions.MaxKeys). A key that needs
	// publishing beyond it withholds authority until every key fits
	// again (see package publish). Zero, in a Config built directly,
	// means output.DefaultMaxKeys.
	MaxPublishedKeys int
	// Diagnostics configures the diagnostics listener, or is nil for
	// none.
	Diagnostics *Diagnostics
}

// Diagnostics configures the diagnostics HTTP listener.
type Diagnostics struct {
	// Listen is the listener's address: a loopback IP literal and port,
	// unless AllowNonLoopback.
	Listen string
	// AllowNonLoopback permits any IP literal, or an empty host, in
	// Listen.
	AllowNonLoopback bool
}

// Source is one configured source peer. Its Name is both its logical
// source name and its HAProxy peer name (the "localpeer" of that HAProxy
// process), which it must present in its hello.
type Source struct {
	// Name is the source's peer name.
	Name string
	// Address is the source's peers bind (host:port) that the daemon
	// dials, or empty when the daemon only accepts sessions from it.
	Address string
	// Identity is, with TLS, the DNS name the source's certificate must
	// carry (see package peertls); empty in plaintext mode.
	Identity string
}

// TLS names the credential files of mutual TLS sessions. Paths are as
// Load resolved them.
type TLS struct {
	// CertFile is this daemon's PEM certificate, optionally followed by
	// intermediate CA certificates.
	CertFile string
	// KeyFile is the PEM private key of CertFile.
	KeyFile string
	// CAFile holds the PEM CA certificates that issue source
	// certificates.
	CAFile string
}

// Table is one input table, identified by its HAProxy table name.
type Table struct {
	// Name is the stick-table name.
	Name string
	// Period is the http_req_rate period the table must announce: whole
	// milliseconds from 1 ms to math.MaxInt32 ms.
	Period time.Duration
}

// Output is one output table the daemon publishes to every source.
type Output struct {
	// Name is the stick-table name.
	Name string
	// Kind fixes the slot layout (see package output).
	Kind output.Kind
	// Expire is the source table's configured expire, whole
	// milliseconds from 1ms to MaxExpire.
	Expire time.Duration
	// Input is, for an aggregate output, the configured input table
	// whose aggregate rate it publishes; empty for a metadata table.
	Input string
}

// MaxExpire is the largest output table expire: HAProxy stores table
// expiry as a signed 32-bit millisecond count.
const MaxExpire = time.Duration(peermsg.MaxRemaining) * time.Millisecond

// OutputTables returns the outputs as package output configures them.
func (c *Config) OutputTables() []output.Table {
	out := make([]output.Table, 0, len(c.Outputs))
	for _, o := range c.Outputs {
		//nolint:gosec // G115: Validate bounds Expire to MaxExpire, below 2^31 ms.
		out = append(out, output.Table{Name: o.Name, Kind: o.Kind, Expiry: peermsg.Millis(o.Expire.Milliseconds())})
	}
	return out
}

// Source returns the configured source with the given name.
func (c *Config) Source(name string) (Source, bool) {
	for _, s := range c.Sources {
		if s.Name == name {
			return s, true
		}
	}
	return Source{}, false
}

// Duration is a JSON duration written as a Go duration string ("3s").
type Duration time.Duration

// UnmarshalJSON parses a quoted Go duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string such as \"3s\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON writes d as a quoted Go duration string, the form
// UnmarshalJSON reads.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// File is the JSON document. Omitted optional fields take defaults.
type File struct {
	LocalPeer                    string       `json:"local_peer"`
	InsecurePlaintextLoopbackLab bool         `json:"insecure_plaintext_loopback_lab"`
	TLS                          *FileTLS     `json:"tls"`
	Listen                       string       `json:"listen"`
	Sources                      []FileSource `json:"sources"`
	Tables                       []FileTable  `json:"tables"`
	Outputs                      []FileOutput `json:"outputs"`
	Heartbeat                    *Duration    `json:"heartbeat"`
	IdleTimeout                  *Duration    `json:"idle_timeout"`
	HandshakeTimeout             *Duration    `json:"handshake_timeout"`
	ReconnectMin                 *Duration    `json:"reconnect_min"`
	ReconnectMax                 *Duration    `json:"reconnect_max"`
	EventQueue                   *int         `json:"event_queue"`
	EventTimeout                 *Duration    `json:"event_timeout"`
	MaxSessionTables             *int         `json:"max_session_tables"`
	RequestResync                *bool        `json:"request_resync"`
	HealthTimeout                *Duration    `json:"health_timeout"`
	MaxSourceEntries             *int         `json:"max_source_entries"`
	MaxPublishedKeys             *int         `json:"max_published_keys"`
	Diagnostics                  *FileDiag    `json:"diagnostics"`
}

// FileDiag is File.Diagnostics.
type FileDiag struct {
	Listen           string `json:"listen"`
	AllowNonLoopback bool   `json:"allow_non_loopback"`
}

// FileSource is one entry of File.Sources.
type FileSource struct {
	Name     string `json:"name"`
	Address  string `json:"address"`
	Identity string `json:"identity"`
}

// FileTLS is File.TLS.
type FileTLS struct {
	CertFile string `json:"cert_file"`
	KeyFile  string `json:"key_file"`
	CAFile   string `json:"ca_file"`
}

// FileTable is one entry of File.Tables.
type FileTable struct {
	Name   string    `json:"name"`
	Period *Duration `json:"period"`
}

// FileOutput is one entry of File.Outputs.
type FileOutput struct {
	Name   string    `json:"name"`
	Kind   string    `json:"kind"`
	Input  string    `json:"input"`
	Expire *Duration `json:"expire"`
}

// Load reads and validates the configuration file at path. Relative TLS
// file names are resolved against the file's directory; the TLS files
// themselves are not read here (see package peertls).
func Load(path string) (Config, error) {
	f, err := os.Open(path) //nolint:gosec // G304: the operator names the config file.
	if err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	defer func() { _ = f.Close() }()
	b, err := io.ReadAll(io.LimitReader(f, MaxFileSize+1))
	if err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	if len(b) > MaxFileSize {
		return Config{}, fmt.Errorf("%w: file exceeds %d bytes", ErrInvalid, MaxFileSize)
	}
	c, err := Parse(b)
	if err != nil {
		return Config{}, err
	}
	if c.TLS != nil {
		dir := filepath.Dir(path)
		for _, p := range []*string{&c.TLS.CertFile, &c.TLS.KeyFile, &c.TLS.CAFile} {
			if !filepath.IsAbs(*p) {
				*p = filepath.Join(dir, *p)
			}
		}
	}
	return c, nil
}

// Parse decodes and validates a JSON configuration. Unknown fields,
// duplicate keys, keys that differ from the documented names only in case
// (which encoding/json would accept), duplicate documents, and trailing
// data are errors.
func Parse(b []byte) (Config, error) {
	if err := checkKeys(json.NewDecoder(bytes.NewReader(b)), reflect.TypeFor[File](), ""); err != nil {
		return Config{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var f File
	if err := dec.Decode(&f); err != nil {
		return Config{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("%w: trailing data after the configuration object", ErrInvalid)
	}
	return f.Validate()
}

// checkKeys walks the next JSON value against type t and rejects object
// keys that are repeated or are not exactly a json tag of t. Syntax errors
// are returned: the walk cannot continue past one.
func checkKeys(dec *json.Decoder, t reflect.Type, path string) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch tok {
	case json.Delim('{'):
		fields := map[string]reflect.Type{}
		if t.Kind() == reflect.Struct {
			for f := range t.Fields() {
				name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
				fields[name] = f.Type
			}
		}
		seen := map[string]bool{}
		for dec.More() {
			kt, err := dec.Token()
			if err != nil {
				return err
			}
			key, _ := kt.(string)
			if seen[key] {
				return fmt.Errorf("duplicate key %q%s", key, path)
			}
			seen[key] = true
			ft, ok := fields[key]
			if !ok {
				return fmt.Errorf("unknown key %q%s", key, path)
			}
			if err := checkKeys(dec, ft, " in "+key); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	case json.Delim('['):
		elem := t
		if t.Kind() == reflect.Slice {
			elem = t.Elem()
		}
		for dec.More() {
			if err := checkKeys(dec, elem, path); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	}
	return nil
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

// Validate checks f and returns the configuration with defaults applied.
func (f File) Validate() (Config, error) {
	switch {
	case f.TLS != nil && f.InsecurePlaintextLoopbackLab:
		return Config{}, invalid("tls and insecure_plaintext_loopback_lab are mutually exclusive; " +
			"remove the plaintext switch to use mutual TLS")
	case f.TLS == nil && !f.InsecurePlaintextLoopbackLab:
		return Config{}, invalid("peers sessions need mutual TLS: configure tls (cert_file, key_file, ca_file) " +
			"and an identity per source; plaintext is only for an isolated loopback lab, with " +
			"insecure_plaintext_loopback_lab set to true")
	}
	if _, err := peerwire.ParsePeerNameLine([]byte(f.LocalPeer)); err != nil {
		return Config{}, invalid("local_peer: %v", err)
	}
	c := Config{LocalPeer: f.LocalPeer, InsecurePlaintextLoopbackLab: f.TLS == nil}
	if f.TLS != nil {
		t := TLS(*f.TLS)
		for _, v := range []struct{ name, path string }{
			{"cert_file", t.CertFile}, {"key_file", t.KeyFile}, {"ca_file", t.CAFile},
		} {
			if v.path == "" {
				return Config{}, invalid("tls.%s: required", v.name)
			}
		}
		c.TLS = &t
	}
	if f.Listen != "" {
		if err := c.checkAddr(f.Listen, true); err != nil {
			return Config{}, invalid("listen: %v", err)
		}
		c.Listen = f.Listen
	}
	if err := c.addSources(f.Sources); err != nil {
		return Config{}, err
	}
	if err := c.addTables(f.Tables); err != nil {
		return Config{}, err
	}
	if err := c.addOutputs(f.Outputs); err != nil {
		return Config{}, err
	}
	if err := c.setTiming(f); err != nil {
		return Config{}, err
	}
	if f.Diagnostics != nil {
		d := Diagnostics(*f.Diagnostics)
		if err := CheckDiagnosticsAddr(d.Listen, d.AllowNonLoopback); err != nil {
			return Config{}, invalid("diagnostics.listen: %v", err)
		}
		if d.Listen == c.Listen && !strings.HasSuffix(d.Listen, ":0") {
			return Config{}, invalid("diagnostics.listen: %q is also the peers listen address", d.Listen)
		}
		c.Diagnostics = &d
	}
	return c, nil
}

// CheckDiagnosticsAddr requires a diagnostics listen address: "ip:port"
// with a loopback IP literal or, with allowNonLoopback, any IP literal or
// an empty host. A port of 0 (an ephemeral port) is allowed.
func CheckDiagnosticsAddr(hostport string, allowNonLoopback bool) error {
	if hostport == "" {
		return errors.New("required")
	}
	host, portS, err := net.SplitHostPort(hostport)
	if err != nil {
		return err
	}
	if _, err = strconv.ParseUint(portS, 10, 16); err != nil {
		return fmt.Errorf("port %q: %w", portS, err)
	}
	const offLoopback = "set allow_non_loopback to serve diagnostics off loopback"
	if host == "" {
		if !allowNonLoopback {
			return fmt.Errorf("an empty host listens on every address; %s", offLoopback)
		}
		return nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("host %q must be an IP literal", host)
	}
	if !allowNonLoopback && (!ip.IsLoopback() || ip.Zone() != "") {
		return fmt.Errorf("%s is not a loopback address; %s", ip, offLoopback)
	}
	return nil
}

func (c *Config) addSources(sources []FileSource) error {
	if len(sources) == 0 || len(sources) > MaxSources {
		return invalid("sources: need 1 to %d sources, have %d", MaxSources, len(sources))
	}
	seen, ids := map[string]bool{}, map[string]string{}
	for i, s := range sources {
		if _, err := peerwire.ParsePeerNameLine([]byte(s.Name)); err != nil {
			return invalid("sources[%d].name: %v", i, err)
		}
		if s.Name == c.LocalPeer {
			return invalid("sources[%d].name: %q is local_peer", i, s.Name)
		}
		if seen[s.Name] {
			return invalid("sources[%d].name: duplicate source %q", i, s.Name)
		}
		seen[s.Name] = true
		if s.Address == "" {
			if c.Listen == "" {
				return invalid("sources[%d]: no address and no listen address, so no session could ever reach it", i)
			}
		} else if err := c.checkAddr(s.Address, false); err != nil {
			return invalid("sources[%d].address: %v", i, err)
		}
		switch {
		case c.TLS == nil && s.Identity != "":
			return invalid("sources[%d].identity: only meaningful with tls; plaintext sessions authenticate nothing", i)
		case c.TLS != nil && s.Identity == "":
			return invalid("sources[%d].identity: required with tls: the DNS name the source's certificate "+
				"must carry", i)
		case c.TLS != nil:
			if err := CheckIdentity(s.Identity); err != nil {
				return invalid("sources[%d].identity: %v", i, err)
			}
			if other, dup := ids[s.Identity]; dup {
				return invalid("sources[%d].identity: %q is already source %q's; each certificate identity "+
					"belongs to one source", i, s.Identity, other)
			}
			ids[s.Identity] = s.Name
		}
		c.Sources = append(c.Sources, Source(s))
	}
	return nil
}

func (c *Config) addTables(tables []FileTable) error {
	if len(tables) == 0 || len(tables) > MaxTables {
		return invalid("tables: need 1 to %d tables, have %d", MaxTables, len(tables))
	}
	seen := map[string]bool{}
	for i, t := range tables {
		if err := (peermsg.Definition{Name: t.Name, KeyType: peermsg.KeyTypeIPv6, Expiry: 1}).Validate(); err != nil {
			return invalid("tables[%d].name: %v", i, err)
		}
		if seen[t.Name] {
			return invalid("tables[%d].name: duplicate table %q", i, t.Name)
		}
		seen[t.Name] = true
		if t.Period == nil {
			return invalid("tables[%d].period: required", i)
		}
		p := time.Duration(*t.Period)
		// HAProxy evaluates the rest of a period as a signed 32-bit
		// millisecond count, so longer periods have no defined reading
		// (package rate).
		if p < time.Millisecond || p%time.Millisecond != 0 || p.Milliseconds() > math.MaxInt32 {
			return invalid("tables[%d].period: %v must be whole milliseconds from 1ms to %d ms", i, p, math.MaxInt32)
		}
		c.Tables = append(c.Tables, Table{Name: t.Name, Period: p})
	}
	return nil
}

func (c *Config) addOutputs(outputs []FileOutput) error {
	if len(outputs) > MaxTables {
		return invalid("outputs: at most %d output tables, have %d", MaxTables, len(outputs))
	}
	seen := map[string]bool{}
	inputs := map[string]bool{}
	for _, t := range c.Tables {
		seen[t.Name] = true
		inputs[t.Name] = true
	}
	fed := map[string]bool{}
	for i, o := range outputs {
		if err := (peermsg.Definition{Name: o.Name, KeyType: peermsg.KeyTypeIPv6, Expiry: 1}).Validate(); err != nil {
			return invalid("outputs[%d].name: %v", i, err)
		}
		if seen[o.Name] {
			return invalid("outputs[%d].name: %q is already an input or output table; the aggregator never "+
				"writes input tables", i, o.Name)
		}
		seen[o.Name] = true
		kind, err := output.ParseKind(o.Kind)
		if err != nil {
			return invalid("outputs[%d].kind: %v", i, err)
		}
		if o.Expire == nil {
			return invalid("outputs[%d].expire: required; it must equal the HAProxy table's expire", i)
		}
		e := time.Duration(*o.Expire)
		if e < time.Millisecond || e%time.Millisecond != 0 || e > MaxExpire {
			return invalid("outputs[%d].expire: %v must be whole milliseconds from 1ms to %v", i, e, MaxExpire)
		}
		if kind == output.KindMetadata && e > output.MaxLease {
			return invalid("outputs[%d].expire: a metadata table holds the lease marker, so it expires after at "+
				"most %v, not %v", i, output.MaxLease, e)
		}
		switch kind {
		case output.KindAggregate:
			if !inputs[o.Input] {
				return invalid("outputs[%d].input: %q is not a configured input table; an aggregate output "+
					"publishes one input table's aggregate rate", i, o.Input)
			}
			if fed[o.Input] {
				return invalid("outputs[%d].input: input table %q already has an aggregate output", i, o.Input)
			}
			fed[o.Input] = true
		case output.KindMetadata:
			if o.Input != "" {
				return invalid("outputs[%d].input: a metadata table summarizes no input table", i)
			}
		}
		c.Outputs = append(c.Outputs, Output{Name: o.Name, Kind: kind, Expire: e, Input: o.Input})
	}
	return nil
}

func durationOr(d *Duration, def time.Duration) time.Duration {
	if d == nil {
		return def
	}
	return time.Duration(*d)
}

func (c *Config) setTiming(f File) error {
	c.Heartbeat = durationOr(f.Heartbeat, DefaultHeartbeat)
	c.IdleTimeout = durationOr(f.IdleTimeout, DefaultIdleTimeout)
	c.HandshakeTimeout = durationOr(f.HandshakeTimeout, DefaultHandshakeTimeout)
	c.ReconnectMin = durationOr(f.ReconnectMin, DefaultReconnectMin)
	c.ReconnectMax = durationOr(f.ReconnectMax, DefaultReconnectMax)
	c.EventTimeout = durationOr(f.EventTimeout, DefaultEventTimeout)
	for _, d := range []struct {
		name string
		v    time.Duration
	}{
		{"heartbeat", c.Heartbeat},
		{"idle_timeout", c.IdleTimeout},
		{"handshake_timeout", c.HandshakeTimeout},
		{"reconnect_min", c.ReconnectMin},
		{"reconnect_max", c.ReconnectMax},
		{"event_timeout", c.EventTimeout},
	} {
		if d.v < minTiming || d.v > maxTiming {
			return invalid("%s: %v is outside %v..%v", d.name, d.v, minTiming, maxTiming)
		}
	}
	switch {
	case c.Heartbeat > MaxHeartbeat:
		return invalid("heartbeat: %v exceeds %v; HAProxy drops a peer silent for a whole 5s window", c.Heartbeat, MaxHeartbeat)
	case c.IdleTimeout < MinIdleTimeout:
		return invalid("idle_timeout: %v is below %v; HAProxy heartbeats only every 3s", c.IdleTimeout, MinIdleTimeout)
	case c.ReconnectMax < c.ReconnectMin:
		return invalid("reconnect_max %v is below reconnect_min %v", c.ReconnectMax, c.ReconnectMin)
	case c.EventTimeout >= c.Heartbeat:
		return invalid("event_timeout %v must be below heartbeat %v so a slow consumer cannot silence a session",
			c.EventTimeout, c.Heartbeat)
	}
	c.EventQueue = DefaultEventQueue
	if f.EventQueue != nil {
		c.EventQueue = *f.EventQueue
	}
	if c.EventQueue < 1 || c.EventQueue > maxEventQueue {
		return invalid("event_queue: %d is outside 1..%d", c.EventQueue, maxEventQueue)
	}
	c.MaxSessionTables = DefaultMaxSessionTables
	if f.MaxSessionTables != nil {
		c.MaxSessionTables = *f.MaxSessionTables
	}
	if c.MaxSessionTables < 1 || c.MaxSessionTables > peermsg.MaxTables {
		return invalid("max_session_tables: %d is outside 1..%d", c.MaxSessionTables, peermsg.MaxTables)
	}
	if n := len(c.Tables) + len(c.Outputs); c.MaxSessionTables < n {
		return invalid("max_session_tables %d is below the %d configured input and output tables; every table a "+
			"source shares in a session counts, input or not", c.MaxSessionTables, n)
	}
	c.HealthTimeout = durationOr(f.HealthTimeout, DefaultHealthTimeout)
	if c.HealthTimeout < MinHealthTimeout || c.HealthTimeout > MaxHealthTimeout {
		return invalid("health_timeout: %v is outside %v..%v; HAProxy heartbeats every 3s when idle, and a silent "+
			"source must fall back within 10s", c.HealthTimeout, MinHealthTimeout, MaxHealthTimeout)
	}
	c.MaxSourceEntries = DefaultMaxSourceEntries
	if f.MaxSourceEntries != nil {
		c.MaxSourceEntries = *f.MaxSourceEntries
	}
	if c.MaxSourceEntries < 1 || c.MaxSourceEntries > MaxMaxSourceEntries {
		return invalid("max_source_entries: %d is outside 1..%d", c.MaxSourceEntries, MaxMaxSourceEntries)
	}
	if total := len(c.Sources) * c.MaxSourceEntries; total > MaxTotalEntries {
		return invalid("max_source_entries: %d sources x %d entries = %d, more than the %d entries all sources may "+
			"hold together; lower max_source_entries", len(c.Sources), c.MaxSourceEntries, total, MaxTotalEntries)
	}
	c.MaxPublishedKeys = output.DefaultMaxKeys
	if f.MaxPublishedKeys != nil {
		c.MaxPublishedKeys = *f.MaxPublishedKeys
	}
	if c.MaxPublishedKeys < 1 || c.MaxPublishedKeys > output.MaxMaxKeys {
		return invalid("max_published_keys: %d is outside 1..%d; every session teaches every published key at "+
			"once", c.MaxPublishedKeys, output.MaxMaxKeys)
	}
	c.RequestResync = f.RequestResync == nil || *f.RequestResync
	if !c.RequestResync {
		return invalid("request_resync: must be true; a source becomes ready only after a complete resync, " +
			"and announces its output tables only when it teaches")
	}
	return nil
}

// CheckTransport re-checks, on a Config that may not have come from
// Validate, the transport rules every session depends on: with TLS, the
// plaintext switch is off and every source has its own non-empty
// identity; without it, CheckPlaintextGate holds. Errors wrap ErrInvalid.
func (c *Config) CheckTransport() error {
	if c.TLS == nil {
		return c.CheckPlaintextGate()
	}
	if c.InsecurePlaintextLoopbackLab {
		return invalid("TLS and InsecurePlaintextLoopbackLab are mutually exclusive")
	}
	ids := map[string]bool{}
	for i, s := range c.Sources {
		if err := CheckIdentity(s.Identity); err != nil {
			return invalid("sources[%d].identity: %v", i, err)
		}
		if ids[s.Identity] {
			return invalid("sources[%d].identity: %q repeated", i, s.Identity)
		}
		ids[s.Identity] = true
	}
	return nil
}

// CheckPlaintextGate re-checks the rule every plaintext session depends
// on: TLS is not configured, the explicit lab switch is set, and the
// listen address and every source address are loopback IP literals.
// Errors wrap ErrInvalid.
func (c *Config) CheckPlaintextGate() error {
	if c.TLS != nil {
		return invalid("plaintext peers sessions with TLS configured")
	}
	if !c.InsecurePlaintextLoopbackLab {
		return invalid("plaintext peers sessions need InsecurePlaintextLoopbackLab")
	}
	if c.Listen != "" {
		if err := CheckLoopbackAddr(c.Listen, true); err != nil {
			return invalid("listen: %v", err)
		}
	}
	for i, s := range c.Sources {
		if s.Address != "" {
			if err := CheckLoopbackAddr(s.Address, false); err != nil {
				return invalid("sources[%d].address: %v", i, err)
			}
		}
	}
	return nil
}

// CheckLoopbackAddr requires "ip:port" with a loopback IP literal. A port
// of 0 (an ephemeral port) is allowed only for a listen address.
func CheckLoopbackAddr(hostport string, listen bool) error {
	return checkLoopback(hostport, listen)
}

// checkAddr checks a listen or source address for the configured
// transport: loopback only in plaintext mode; with TLS, a listen address
// is an IP literal or empty host, a source address an IP literal or a
// host name. A port of 0 is allowed only for a listen address.
func (c *Config) checkAddr(hostport string, listen bool) error {
	if c.TLS == nil {
		return checkLoopback(hostport, listen)
	}
	host, portS, err := net.SplitHostPort(hostport)
	if err != nil {
		return err
	}
	port, err := strconv.ParseUint(portS, 10, 16)
	if err != nil {
		return fmt.Errorf("port %q: %w", portS, err)
	}
	if port == 0 && !listen {
		return errors.New("port 0")
	}
	if host == "" && listen {
		return nil
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return nil
	}
	if listen {
		return fmt.Errorf("host %q must be an IP literal or empty", host)
	}
	if err := checkHostname(host); err != nil {
		return fmt.Errorf("host %q: %w", host, err)
	}
	return nil
}

// CheckIdentity requires a source certificate identity: a lowercase DNS
// name without a wildcard or trailing dot that is not an IP address.
func CheckIdentity(id string) error {
	if id == "" {
		return errors.New("empty identity")
	}
	if _, err := netip.ParseAddr(id); err == nil {
		return fmt.Errorf("%q is an IP address; identities are DNS names", id)
	}
	if strings.ToLower(id) != id {
		return fmt.Errorf("%q must be lowercase", id)
	}
	return checkHostname(id)
}

func checkHostname(h string) error {
	if len(h) > 253 {
		return errors.New("longer than 253 bytes")
	}
	for label := range strings.SplitSeq(h, ".") {
		if label == "" || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return fmt.Errorf("%q is not a DNS name", h)
		}
		for _, r := range label {
			if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' {
				return fmt.Errorf("%q is not a DNS name", h)
			}
		}
	}
	return nil
}

func checkLoopback(hostport string, listen bool) error {
	host, portS, err := net.SplitHostPort(hostport)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		return fmt.Errorf("host %q must be an IP literal: %w", host, err)
	}
	if !ip.IsLoopback() || ip.Zone() != "" {
		return fmt.Errorf("%s is not a loopback address; plaintext sessions are limited to an isolated loopback lab", ip)
	}
	port, err := strconv.ParseUint(portS, 10, 16)
	if err != nil {
		return fmt.Errorf("port %q: %w", portS, err)
	}
	if port == 0 && !listen {
		return errors.New("port 0")
	}
	return nil
}
