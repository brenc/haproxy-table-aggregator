// Package peertls builds the mutual TLS configuration of peers sessions
// and binds certificate identities to configured source names.
//
// # Identity policy
//
// Every source is configured with exactly one identity: a DNS name its
// certificate must carry as a subjectAltName (the subject common name is
// never consulted; a wildcard name in a certificate matches as in HTTPS).
// No two sources share an identity. A certificate is accepted for a
// source only when all of the following hold:
//
//   - it chains to a CA in the configured CA file, is within its validity
//     period, and permits the role it is used in (TLS client for a
//     source that connects to this daemon, TLS server for one this daemon
//     dials);
//   - it matches that source's identity;
//   - it matches no other configured source's identity, so a certificate
//     naming two sources (directly or through a wildcard) is refused for
//     both rather than letting one stand in for the other.
//
// A source that connects to this daemon must present such a certificate
// (a connection whose certificate matches no single configured source is
// refused during the TLS handshake) and must then name, in its hello, the
// source its certificate identifies; any other name is refused with
// status 504 and no session of that other source is touched. When this
// daemon dials a source it sends the source's identity as the server name
// and accepts only that source's certificate. So possession of a
// certificate from a trusted CA is never enough to act as another
// configured source.
//
// Sessions use TLS 1.3 only (Go's fixed TLS 1.3 cipher suites), with
// session tickets disabled so that every connection performs a full
// handshake and full certificate verification. A session ends when this
// daemon's certificate or any certificate of the peer's verified chain
// reaches the end of its validity (SessionExpiry), so an expired
// certificate never keeps a session. Credentials are read once,
// by Load, when the daemon starts: replacing certificate files takes
// effect at the next daemon restart, which rebuilds every source from a
// full resync as any restart does.
//
// # HAProxy's side, and the scope of "both ends verified"
//
// Verification is name-bound on this daemon's side only. Stock HAProxy
// verifies the certificate chain of an accepted peers connection against
// its "ca-file", but it cannot bind a certificate name to the peer name
// in the hello: on HAProxy's accepting side, verification is scoped by
// which CAs it trusts, not by name. On outgoing connections HAProxy does
// check the aggregator's name, with "verifyhost".
//
// HAProxy should therefore trust, on its peers "bind", only the CA that
// issues the aggregator's certificate and the CA of its own certificate,
// and every source's certificate should come from a CA no other source's
// HAProxy trusts. Trusting its own CA is required: during a reload its
// old process connects to the new one through the same bind with its own
// certificate, and without that trust the new process starts with empty
// tables (measured on 3.4.6 and 3.2.25). The residual is
// self-impersonation: whoever holds a node's own private key (or can
// obtain a certificate from that node's CA) can connect to that node's
// bind, name itself "agg" in the hello, and write that node's output and
// lease tables. No other node trusts that CA, so the effect is confined to
// the node whose credentials are held, and that node's input is already
// in the holder's hands. A single CA shared by every source would extend
// the same impersonation to every node and is unsupported. See
// examples/two-node.
package peertls

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"slices"
	"time"
)

// MinVersion is the only TLS version peers sessions use.
const MinVersion = tls.VersionTLS13

// MaxCAFileSize bounds the CA file.
const MaxCAFileSize = 1 << 20

// ErrUnauthorized is wrapped by every refusal of a verified certificate
// that does not identify the expected source.
var ErrUnauthorized = errors.New("peertls: certificate not authorized")

// Source is one configured source and its certificate identity.
type Source struct {
	// Name is the source's peer name.
	Name string
	// Identity is the DNS name its certificate must carry.
	Identity string
}

// Options configures Load.
type Options struct {
	// CertFile and KeyFile are this daemon's PEM certificate (optionally
	// followed by intermediates) and private key.
	CertFile, KeyFile string
	// CAFile holds the PEM CA certificates that issue source
	// certificates. It must contain only CA certificates, as PEM blocks
	// separated by nothing but whitespace.
	CAFile string
	// Sources are the configured sources. Names and identities must be
	// unique and identities non-empty.
	Sources []Source
	// Server and Client are the roles this daemon's certificate must
	// permit: Server when it accepts sessions, Client when it dials.
	Server, Client bool
	// Now overrides the clock for the validity check of this daemon's
	// certificate; nil means time.Now.
	Now func() time.Time
}

// Peers holds the loaded credentials and the identity bindings.
type Peers struct {
	cert    tls.Certificate
	leaf    *x509.Certificate
	ownEnd  time.Time // earliest NotAfter of the leaf and its intermediates
	roots   *x509.CertPool
	sources []Source
}

// Load reads and checks the credentials. It fails when a file cannot be
// read or parsed, the key does not match the certificate, an entry of
// cert_file did not issue the one before it, this daemon's certificate
// or an intermediate in cert_file is outside its validity period, the
// certificate does not permit a required role, the CA file holds
// anything but CA certificates or a CA certificate outside its validity
// period, or a source binding is empty or repeated. Errors never contain
// key material.
func Load(opts Options) (*Peers, error) {
	if err := checkSources(opts.Sources); err != nil {
		return nil, err
	}
	cert, err := tls.LoadX509KeyPair(opts.CertFile, opts.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("peertls: certificate %s and key %s: %w", opts.CertFile, opts.KeyFile, err)
	}
	leaf := cert.Leaf
	if leaf == nil {
		if leaf, err = x509.ParseCertificate(cert.Certificate[0]); err != nil {
			return nil, fmt.Errorf("peertls: certificate %s: %w", opts.CertFile, err)
		}
	}
	now := time.Now
	if opts.Now != nil {
		now = opts.Now
	}
	ownEnd := leaf.NotAfter
	prev := leaf
	for i, der := range cert.Certificate {
		c := leaf
		if i > 0 {
			if c, err = x509.ParseCertificate(der); err != nil {
				return nil, fmt.Errorf("peertls: certificate %s, chain entry %d: %w", opts.CertFile, i, err)
			}
			// Each entry must have issued the one before it: a valid but
			// unrelated intermediate would start and then fail every
			// handshake. CheckSignatureFrom also requires a CA.
			if serr := prev.CheckSignatureFrom(c); serr != nil {
				return nil, fmt.Errorf("peertls: certificate %s: chain entry %d (%q) did not issue entry %d: %w",
					opts.CertFile, i, c.Subject.CommonName, i-1, serr)
			}
			prev = c
		}
		if verr := checkValidity(c, now()); verr != nil {
			return nil, fmt.Errorf("peertls: certificate %s, chain entry %d: %w", opts.CertFile, i, verr)
		}
		if c.NotAfter.Before(ownEnd) {
			ownEnd = c.NotAfter
		}
	}
	for _, role := range []struct {
		need bool
		eku  x509.ExtKeyUsage
		name string
	}{{opts.Server, x509.ExtKeyUsageServerAuth, "TLS server"}, {opts.Client, x509.ExtKeyUsageClientAuth, "TLS client"}} {
		if role.need && !permits(leaf, role.eku) {
			return nil, fmt.Errorf("peertls: certificate %s does not permit %s authentication (extended key usage)",
				opts.CertFile, role.name)
		}
	}
	roots, err := loadCAs(opts.CAFile, now())
	if err != nil {
		return nil, err
	}
	return &Peers{cert: cert, leaf: leaf, ownEnd: ownEnd, roots: roots, sources: slices.Clone(opts.Sources)}, nil
}

func checkValidity(c *x509.Certificate, t time.Time) error {
	if t.Before(c.NotBefore) || t.After(c.NotAfter) {
		return fmt.Errorf("%q is valid only from %s to %s", c.Subject.CommonName,
			c.NotBefore.UTC().Format(time.RFC3339), c.NotAfter.UTC().Format(time.RFC3339))
	}
	return nil
}

func checkSources(sources []Source) error {
	if len(sources) == 0 {
		return errors.New("peertls: no sources")
	}
	names, ids := map[string]bool{}, map[string]bool{}
	for _, s := range sources {
		if s.Name == "" || s.Identity == "" {
			return fmt.Errorf("peertls: source %q has no identity", s.Name)
		}
		if names[s.Name] || ids[s.Identity] {
			return fmt.Errorf("peertls: source %q or identity %q repeated", s.Name, s.Identity)
		}
		names[s.Name], ids[s.Identity] = true, true
	}
	return nil
}

// permits reports whether the certificate may be used for eku: it lists
// eku or "any", or it restricts no extended key usage at all.
func permits(c *x509.Certificate, eku x509.ExtKeyUsage) bool {
	return len(c.ExtKeyUsage) == 0 && len(c.UnknownExtKeyUsage) == 0 ||
		slices.Contains(c.ExtKeyUsage, eku) || slices.Contains(c.ExtKeyUsage, x509.ExtKeyUsageAny)
}

func loadCAs(path string, now time.Time) (*x509.CertPool, error) {
	b, err := readBounded(path, MaxCAFileSize)
	if err != nil {
		return nil, fmt.Errorf("peertls: CA file: %w", err)
	}
	pool := x509.NewCertPool()
	n := 0
	// Blocks may be separated only by whitespace: pem.Decode would skip
	// any other bytes before a block, hiding junk or a mangled block.
	for rest := b; ; {
		rest = bytes.TrimLeft(rest, " \t\r\n")
		if len(rest) == 0 {
			break
		}
		if !bytes.HasPrefix(rest, []byte("-----BEGIN ")) {
			return nil, fmt.Errorf("peertls: CA file %s: data that is not PEM", path)
		}
		before := rest
		var block *pem.Block
		// pem.Decode skips a mangled block by restarting at the next
		// BEGIN line, so the bytes it consumed must hold only this one.
		if block, rest = pem.Decode(rest); block == nil ||
			bytes.Count(before[:len(before)-len(rest)], []byte("-----BEGIN ")) != 1 {
			return nil, fmt.Errorf("peertls: CA file %s: malformed PEM block", path)
		}
		if block.Type != "CERTIFICATE" {
			// Never echo the block: it may be a private key.
			return nil, fmt.Errorf("peertls: CA file %s: holds a %q block; it must contain only CA certificates",
				path, block.Type)
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("peertls: CA file %s: %w", path, err)
		}
		if !c.IsCA || !c.BasicConstraintsValid {
			return nil, fmt.Errorf("peertls: CA file %s: certificate %q is not a CA certificate; trusting a "+
				"leaf directly is not supported", path, c.Subject.CommonName)
		}
		if err := checkValidity(c, now); err != nil {
			return nil, fmt.Errorf("peertls: CA file %s: %w", path, err)
		}
		pool.AddCert(c)
		n++
	}
	if n == 0 {
		return nil, fmt.Errorf("peertls: CA file %s holds no certificate", path)
	}
	return pool, nil
}

func readBounded(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // G304: the operator names the CA file.
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if st.Size() > limit {
		return nil, fmt.Errorf("%s exceeds %d bytes", path, limit)
	}
	b := make([]byte, st.Size())
	if _, err := f.ReadAt(b, 0); err != nil && st.Size() > 0 {
		return nil, err
	}
	return b, nil
}

// NotAfter is when this daemon's certificate chain stops being valid: the
// earliest expiry of its certificate and the intermediates in cert_file.
func (p *Peers) NotAfter() time.Time { return p.ownEnd }

// SessionExpiry is when a session over the verified connection cs must
// end: the earliest end of validity of this daemon's certificate chain
// (NotAfter) and of every certificate in the peer's verified chain. TLS
// verifies validity only during the handshake; ending the session then
// makes an expiring certificate take effect without waiting for a
// reconnect.
func (p *Peers) SessionExpiry(cs tls.ConnectionState) time.Time {
	end := p.ownEnd
	if len(cs.VerifiedChains) > 0 {
		for _, c := range cs.VerifiedChains[0] {
			if c.NotAfter.Before(end) {
				end = c.NotAfter
			}
		}
	}
	return end
}

// ServerConfig is the configuration for sessions sources open. It
// requires a client certificate that chains to the CA file and matches
// exactly one configured source; which one the hello must name is
// checked afterwards with Authorize.
func (p *Peers) ServerConfig() *tls.Config {
	return &tls.Config{
		MinVersion:             MinVersion,
		Certificates:           []tls.Certificate{p.cert},
		ClientAuth:             tls.RequireAndVerifyClientCert,
		ClientCAs:              p.roots,
		SessionTicketsDisabled: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			_, err := p.Identify(cs)
			return err
		},
	}
}

// ClientConfig is the configuration for dialing the named source: it
// presents this daemon's certificate and accepts only a server
// certificate that chains to the CA file and identifies that source.
func (p *Peers) ClientConfig(source string) (*tls.Config, error) {
	i := p.index(source)
	if i < 0 {
		return nil, fmt.Errorf("peertls: no source %q", source)
	}
	return &tls.Config{
		MinVersion:   MinVersion,
		Certificates: []tls.Certificate{p.cert},
		RootCAs:      p.roots,
		ServerName:   p.sources[i].Identity,
		VerifyConnection: func(cs tls.ConnectionState) error {
			return p.Authorize(cs, source)
		},
	}, nil
}

func (p *Peers) index(source string) int {
	return slices.IndexFunc(p.sources, func(s Source) bool { return s.Name == source })
}

// Identify returns the configured source that the verified peer
// certificate of cs identifies. It fails, wrapping ErrUnauthorized, when
// the connection has no verified chain or the certificate matches no
// source's identity or several.
func (p *Peers) Identify(cs tls.ConnectionState) (string, error) {
	if len(cs.VerifiedChains) == 0 || len(cs.PeerCertificates) == 0 {
		return "", fmt.Errorf("%w: no verified certificate", ErrUnauthorized)
	}
	leaf := cs.PeerCertificates[0]
	var match []string
	for _, s := range p.sources {
		if leaf.VerifyHostname(s.Identity) == nil {
			match = append(match, s.Name)
		}
	}
	switch len(match) {
	case 1:
		return match[0], nil
	case 0:
		return "", fmt.Errorf("%w: certificate names %s match no configured source identity", ErrUnauthorized,
			describe(leaf))
	default:
		return "", fmt.Errorf("%w: certificate names %s match the identities of sources %q; a certificate must "+
			"identify exactly one source", ErrUnauthorized, describe(leaf), match)
	}
}

// Authorize checks that the verified peer certificate of cs identifies
// exactly the named source. Errors wrap ErrUnauthorized.
func (p *Peers) Authorize(cs tls.ConnectionState, source string) error {
	got, err := p.Identify(cs)
	if err != nil {
		return err
	}
	if got != source {
		return fmt.Errorf("%w: certificate identifies source %q, not %q", ErrUnauthorized, got, source)
	}
	return nil
}

// describe lists at most a few of the certificate's DNS names, each
// quoted and truncated: they come from the peer.
func describe(c *x509.Certificate) string {
	const limit, maxLen = 4, 64
	names := make([]string, 0, limit)
	for _, n := range c.DNSNames[:min(len(c.DNSNames), limit)] {
		if len(n) > maxLen {
			n = n[:maxLen] + "..."
		}
		names = append(names, n)
	}
	more := ""
	if len(c.DNSNames) > limit {
		more = fmt.Sprintf(" and %d more", len(c.DNSNames)-limit)
	}
	return fmt.Sprintf("%q%s", names, more)
}
