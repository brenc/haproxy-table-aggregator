package peertlstest

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
)

// Set is the disposable PKI of one test deployment, laid out as the
// identity policy in package peertls recommends: one CA issues the
// aggregator's certificate, and each source has a CA of its own. Its
// files live in Dir:
//
//   - agg.crt, agg.key: the aggregator's certificate and key
//     (Config.TLS.CertFile and KeyFile);
//   - sources-ca.pem: every source CA (Config.TLS.CAFile);
//   - <source>.pem: the source's certificate and key, for HAProxy's
//     "crt";
//   - <source>-trust.pem: the aggregator CA and the source's own CA, for
//     HAProxy's "ca-file".
type Set struct {
	// Dir holds the files.
	Dir string
	// AggIdentity is the DNS name in the aggregator's certificate.
	AggIdentity string
	// Identities maps each source name to the DNS name in its
	// certificate.
	Identities map[string]string
	// AggCA issues the aggregator's certificate.
	AggCA *Authority
	// SourceCA maps each source name to its CA.
	SourceCA map[string]*Authority
}

// Domain is the DNS suffix of the identities NewLabSet assigns.
const Domain = "htalab.test"

// LabIdentity is the identity NewLabSet gives the peer called name.
func LabIdentity(name string) string { return name + "." + Domain }

// NewLabSet is NewSet with LabIdentity for the aggregator and every
// source.
func NewLabSet(dir, agg string, sources ...string) (*Set, error) {
	ids := map[string]string{}
	for _, s := range sources {
		ids[s] = LabIdentity(s)
	}
	return NewSet(dir, LabIdentity(agg), ids)
}

// NewSet creates the CAs, issues a valid certificate for the aggregator
// and for each source, and writes every file into dir.
func NewSet(dir, aggIdentity string, identities map[string]string) (*Set, error) {
	s := &Set{Dir: dir, AggIdentity: aggIdentity, Identities: maps.Clone(identities), SourceCA: map[string]*Authority{}}
	var err error
	if s.AggCA, err = NewAuthority("htad test aggregator CA"); err != nil {
		return nil, err
	}
	agg, err := s.AggCA.Issue([]string{aggIdentity}, LeafOptions{})
	if err != nil {
		return nil, err
	}
	if err := s.WriteAgg(agg); err != nil {
		return nil, err
	}
	var bundle [][]byte
	for _, name := range s.Sources() {
		ca, err := NewAuthority("htad test source CA " + name)
		if err != nil {
			return nil, err
		}
		s.SourceCA[name] = ca
		bundle = append(bundle, ca.PEM)
		leaf, err := ca.Issue([]string{identities[name]}, LeafOptions{})
		if err != nil {
			return nil, err
		}
		if err := s.WriteSource(name, leaf); err != nil {
			return nil, err
		}
		if err := WriteFile(s.SourceTrust(name), s.AggCA.PEM, ca.PEM); err != nil {
			return nil, err
		}
	}
	if err := WriteFile(s.SourcesCA(), bundle...); err != nil {
		return nil, err
	}
	return s, nil
}

// Sources returns the source names, sorted.
func (s *Set) Sources() []string { return slices.Sorted(maps.Keys(s.Identities)) }

// AggCert is the aggregator's certificate file.
func (s *Set) AggCert() string { return filepath.Join(s.Dir, "agg.crt") }

// AggKey is the aggregator's private key file.
func (s *Set) AggKey() string { return filepath.Join(s.Dir, "agg.key") }

// SourcesCA is the file of every source CA, which the aggregator trusts.
func (s *Set) SourcesCA() string { return filepath.Join(s.Dir, "sources-ca.pem") }

// SourceCert is the source's combined certificate and key file.
func (s *Set) SourceCert(name string) string { return filepath.Join(s.Dir, name+".pem") }

// SourceTrust is the CA file the source's HAProxy trusts: the aggregator
// CA and its own.
func (s *Set) SourceTrust(name string) string { return filepath.Join(s.Dir, name+"-trust.pem") }

// WriteAgg replaces the aggregator's certificate and key files.
func (s *Set) WriteAgg(l *Leaf) error {
	if err := WriteFile(s.AggCert(), l.CertPEM); err != nil {
		return err
	}
	return WriteFile(s.AggKey(), l.KeyPEM)
}

// WriteSource replaces the source's combined certificate file.
func (s *Set) WriteSource(name string, l *Leaf) error {
	if _, ok := s.Identities[name]; !ok {
		return fmt.Errorf("peertlstest: no source %q", name)
	}
	return WriteFile(s.SourceCert(name), l.Combined())
}

// IssueSource issues a fresh valid certificate for the source from its
// own CA.
func (s *Set) IssueSource(name string) (*Leaf, error) {
	ca, ok := s.SourceCA[name]
	if !ok {
		return nil, fmt.Errorf("peertlstest: no source %q", name)
	}
	return ca.Issue([]string{s.Identities[name]}, LeafOptions{})
}
