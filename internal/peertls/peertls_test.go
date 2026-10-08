package peertls_test

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/brenc/haproxy-table-aggregator/internal/peertls"
	"github.com/brenc/haproxy-table-aggregator/internal/peertls/peertlstest"
)

func setup(t *testing.T) (*peertlstest.Set, peertls.Options) {
	t.Helper()
	set, err := peertlstest.NewLabSet(t.TempDir(), "agg", "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	var srcs []peertls.Source
	for _, name := range set.Sources() {
		srcs = append(srcs, peertls.Source{Name: name, Identity: set.Identities[name]})
	}
	return set, peertls.Options{
		CertFile: set.AggCert(), KeyFile: set.AggKey(), CAFile: set.SourcesCA(), Sources: srcs,
		Server: true, Client: true,
	}
}

// state is a connection state whose verified peer certificate is l.
func state(l *peertlstest.Leaf) tls.ConnectionState {
	return tls.ConnectionState{
		PeerCertificates: []*x509.Certificate{l.Cert},
		VerifiedChains:   [][]*x509.Certificate{{l.Cert}},
	}
}

// TestIdentify checks the binding of certificate names to sources: one
// source exactly, by subjectAltName only, never two.
func TestIdentify(t *testing.T) {
	set, opts := setup(t)
	p, err := peertls.Load(opts)
	if err != nil {
		t.Fatal(err)
	}
	ca := set.SourceCA["a"]
	issue := func(o peertlstest.LeafOptions, names ...string) *peertlstest.Leaf {
		l, ierr := ca.Issue(names, o)
		if ierr != nil {
			t.Fatal(ierr)
		}
		return l
	}
	a, b := set.Identities["a"], set.Identities["b"]
	cases := []struct {
		name string
		leaf *peertlstest.Leaf
		want string // "" for a refusal
	}{
		{"a", issue(peertlstest.LeafOptions{}, a), "a"},
		{"b", issue(peertlstest.LeafOptions{}, b), "b"},
		{"a with an unrelated name", issue(peertlstest.LeafOptions{}, "other.example", a), "a"},
		{"upper case name", issue(peertlstest.LeafOptions{}, strings.ToUpper(a)), "a"},
		{"no source", issue(peertlstest.LeafOptions{}, "c."+peertlstest.Domain), ""},
		{"common name only", issue(peertlstest.LeafOptions{CommonNameOnly: true}, a), ""},
		{"both names", issue(peertlstest.LeafOptions{}, a, b), ""},
		{"wildcard over both", issue(peertlstest.LeafOptions{}, "*."+peertlstest.Domain), ""},
		{"suffix of a", issue(peertlstest.LeafOptions{}, "x"+a), ""},
	}
	for _, c := range cases {
		got, ierr := p.Identify(state(c.leaf))
		switch {
		case c.want == "" && !errors.Is(ierr, peertls.ErrUnauthorized):
			t.Errorf("%s: identified %q, %v; want a refusal", c.name, got, ierr)
		case c.want != "" && (ierr != nil || got != c.want):
			t.Errorf("%s: identified %q, %v; want %q", c.name, got, ierr, c.want)
		}
		for _, src := range []string{"a", "b"} {
			aerr := p.Authorize(state(c.leaf), src)
			if (aerr == nil) != (src == c.want) {
				t.Errorf("%s: Authorize(%s) = %v", c.name, src, aerr)
			}
		}
	}
	unverified := tls.ConnectionState{PeerCertificates: []*x509.Certificate{cases[0].leaf.Cert}}
	if _, uerr := p.Identify(unverified); !errors.Is(uerr, peertls.ErrUnauthorized) {
		t.Errorf("unverified chain: %v", uerr)
	}
	if _, cerr := p.ClientConfig("c"); cerr == nil {
		t.Error("client configuration for an unknown source")
	}
	cc, err := p.ClientConfig("b")
	if err != nil || cc.ServerName != b || cc.MinVersion != tls.VersionTLS13 || cc.InsecureSkipVerify {
		t.Errorf("client configuration %+v, %v", cc, err)
	}
	sc := p.ServerConfig()
	if sc.ClientAuth != tls.RequireAndVerifyClientCert || sc.MinVersion != tls.VersionTLS13 || !sc.SessionTicketsDisabled {
		t.Errorf("server configuration %+v", sc)
	}
}

func TestLoad(t *testing.T) {
	set, opts := setup(t)
	p, err := peertls.Load(opts)
	if err != nil {
		t.Fatal(err)
	}
	if left := time.Until(p.NotAfter()); left <= 0 || left > peertlstest.Lifetime {
		t.Fatalf("NotAfter in %v", left)
	}
	dir := t.TempDir()
	write := func(name string, parts ...[]byte) string {
		path := filepath.Join(dir, name)
		if werr := peertlstest.WriteFile(path, parts...); werr != nil {
			t.Fatal(werr)
		}
		return path
	}
	noEKU, err := set.AggCA.Issue([]string{set.AggIdentity}, peertlstest.LeafOptions{ExtKeyUsage: []x509.ExtKeyUsage{}})
	if err != nil {
		t.Fatal(err)
	}
	serverOnly, err := set.AggCA.Issue([]string{set.AggIdentity},
		peertlstest.LeafOptions{ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		mutate func(*peertls.Options)
		ok     bool
	}{
		"no extended key usage": {func(o *peertls.Options) {
			o.CertFile, o.KeyFile = write("n.crt", noEKU.CertPEM), write("n.key", noEKU.KeyPEM)
		}, true},
		"server-only, listening only": {func(o *peertls.Options) {
			o.CertFile, o.KeyFile, o.Client = write("s.crt", serverOnly.CertPEM), write("s.key", serverOnly.KeyPEM), false
		}, true},
		"server-only, dialing": {func(o *peertls.Options) {
			o.CertFile, o.KeyFile = write("s2.crt", serverOnly.CertPEM), write("s2.key", serverOnly.KeyPEM)
		}, false},
		"not yet valid": {func(o *peertls.Options) {
			o.Now = func() time.Time { return time.Now().Add(-time.Hour) }
		}, false},
		"CA file with trailing junk": {func(o *peertls.Options) {
			o.CAFile = write("junk.pem", set.SourceCA["a"].PEM, []byte("not pem"))
		}, false},
		"CA file with leading junk": {func(o *peertls.Options) {
			o.CAFile = write("lead.pem", []byte("junk\n"), set.SourceCA["a"].PEM)
		}, false},
		"CA file with junk between blocks": {func(o *peertls.Options) {
			o.CAFile = write("mid.pem", set.SourceCA["a"].PEM, []byte("x\n"), set.SourceCA["b"].PEM)
		}, false},
		"CA file with a mangled block before a valid one": {func(o *peertls.Options) {
			o.CAFile = write("mangled.pem", []byte("-----BEGIN CERTIFICATE-----\nAAAA\n"), set.SourceCA["a"].PEM)
		}, false},
		"CA file with whitespace around blocks": {func(o *peertls.Options) {
			o.CAFile = write("ws.pem", []byte("\n \t\n"), set.SourceCA["a"].PEM, []byte("\n\n"), set.SourceCA["b"].PEM, []byte("\n"))
		}, true},
		"duplicate identity": {func(o *peertls.Options) {
			o.Sources = []peertls.Source{{Name: "a", Identity: "x.example"}, {Name: "b", Identity: "x.example"}}
		}, false},
		"empty identity": {func(o *peertls.Options) { o.Sources = []peertls.Source{{Name: "a"}} }, false},
		"no sources":     {func(o *peertls.Options) { o.Sources = nil }, false},
	} {
		o := opts
		c.mutate(&o)
		_, err := peertls.Load(o)
		if (err == nil) != c.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestOwnChainExpiry checks that intermediates in cert_file count: an
// expired one fails Load, an earlier-expiring one bounds every session,
// and an expired CA in ca_file fails Load.
func TestOwnChainExpiry(t *testing.T) {
	set, opts := setup(t)
	dir := t.TempDir()
	soon := time.Now().Add(10 * time.Minute).Truncate(time.Second)
	inter, err := set.AggCA.Intermediate("aggregator intermediate", soon)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := inter.Issue([]string{set.AggIdentity}, peertlstest.LeafOptions{})
	if err != nil {
		t.Fatal(err)
	}
	o := opts
	o.CertFile, o.KeyFile = filepath.Join(dir, "chain.crt"), filepath.Join(dir, "chain.key")
	if werr := peertlstest.WriteFile(o.CertFile, leaf.CertPEM, inter.PEM); werr != nil {
		t.Fatal(werr)
	}
	if werr := peertlstest.WriteFile(o.KeyFile, leaf.KeyPEM); werr != nil {
		t.Fatal(werr)
	}
	p, err := peertls.Load(o)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := set.IssueSource("a")
	if err != nil {
		t.Fatal(err)
	}
	if got := p.SessionExpiry(state(peer)); !got.Equal(soon) || !p.NotAfter().Equal(soon) {
		t.Fatalf("session expiry %v, NotAfter %v; want the intermediate's %v", got, p.NotAfter(), soon)
	}
	other, err := set.AggCA.Intermediate("unrelated intermediate", soon)
	if err != nil {
		t.Fatal(err)
	}
	wrong := o
	wrong.CertFile = filepath.Join(dir, "wrong.crt")
	if werr := peertlstest.WriteFile(wrong.CertFile, leaf.CertPEM, other.PEM); werr != nil {
		t.Fatal(werr)
	}
	if _, lerr := peertls.Load(wrong); lerr == nil || !strings.Contains(lerr.Error(), "did not issue") {
		t.Fatalf("unrelated intermediate: %v", lerr)
	}
	notCA := o
	notCA.CertFile = filepath.Join(dir, "notca.crt")
	if werr := peertlstest.WriteFile(notCA.CertFile, leaf.CertPEM, peer.CertPEM); werr != nil {
		t.Fatal(werr)
	}
	if _, lerr := peertls.Load(notCA); lerr == nil || !strings.Contains(lerr.Error(), "did not issue") {
		t.Fatalf("leaf as intermediate: %v", lerr)
	}
	o.Now = func() time.Time { return soon.Add(time.Minute) }
	if _, lerr := peertls.Load(o); lerr == nil || !strings.Contains(lerr.Error(), "chain entry 1") {
		t.Fatalf("expired intermediate: %v", lerr)
	}

	old, err := peertlstest.NewAuthorityValid("expired CA", time.Now().Add(-3*time.Hour), time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	o = opts
	o.CAFile = filepath.Join(dir, "ca.pem")
	if werr := peertlstest.WriteFile(o.CAFile, set.SourceCA["a"].PEM, old.PEM); werr != nil {
		t.Fatal(werr)
	}
	if _, lerr := peertls.Load(o); lerr == nil || !strings.Contains(lerr.Error(), "expired CA") {
		t.Fatalf("expired CA in ca_file: %v", lerr)
	}
}
