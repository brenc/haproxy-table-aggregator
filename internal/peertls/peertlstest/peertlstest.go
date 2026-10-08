// Package peertlstest generates disposable certificate authorities and
// certificates for peers-session tests. Everything it makes is short-lived,
// lives only in memory or in the directory a test names (normally
// t.TempDir()), and must never be written to a tracked file.
package peertlstest

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"time"
)

// Validity defaults: certificates are valid from Backdate before their
// creation, to tolerate clock skew between test processes, until Lifetime
// after it.
const (
	Backdate = 5 * time.Minute
	Lifetime = 2 * time.Hour
)

// Authority is a disposable self-signed certificate authority.
type Authority struct {
	// Cert is the CA certificate.
	Cert *x509.Certificate
	// PEM is Cert, PEM-encoded.
	PEM []byte

	key *ecdsa.PrivateKey
}

// NewAuthority creates a CA with the given common name, valid for
// Lifetime.
func NewAuthority(name string) (*Authority, error) {
	now := time.Now()
	return newCA(name, nil, now.Add(-Backdate), now.Add(Lifetime))
}

// NewAuthorityValid creates a self-signed CA valid from notBefore to
// notAfter (an expired CA, for instance).
func NewAuthorityValid(name string, notBefore, notAfter time.Time) (*Authority, error) {
	return newCA(name, nil, notBefore, notAfter)
}

// Intermediate creates a CA signed by a, valid from Backdate ago until
// notAfter. Leaves it issues verify against a's certificate only when the
// intermediate's PEM follows them (see Leaf.Chain).
func (a *Authority) Intermediate(name string, notAfter time.Time) (*Authority, error) {
	return newCA(name, a, time.Now().Add(-Backdate), notAfter)
}

func newCA(name string, parent *Authority, notBefore, notAfter time.Time) (*Authority, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial(),
		Subject:               pkix.Name{CommonName: name, Organization: []string{"htad test"}},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLenZero:        parent != nil,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	signer, signerKey := tmpl, key
	if parent != nil {
		signer, signerKey = parent.Cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signer, &key.PublicKey, signerKey)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &Authority{Cert: cert, PEM: pemBlock("CERTIFICATE", der), key: key}, nil
}

// LeafOptions adjusts Issue. The zero value issues a certificate valid
// from Backdate ago for Lifetime, usable as both TLS server and client.
type LeafOptions struct {
	// NotBefore and NotAfter override the validity period when non-zero.
	NotBefore, NotAfter time.Time
	// ExtKeyUsage overrides the extended key usages (server and client
	// authentication by default).
	ExtKeyUsage []x509.ExtKeyUsage
	// CommonNameOnly puts the first name in the subject common name only,
	// with no subjectAltName.
	CommonNameOnly bool
}

// Leaf is an issued certificate and its private key.
type Leaf struct {
	// Cert is the certificate.
	Cert *x509.Certificate
	// CertPEM is Cert, PEM-encoded.
	CertPEM []byte
	// KeyPEM is the PKCS #8 private key, PEM-encoded.
	KeyPEM []byte
}

// Issue signs a certificate for the DNS names (the first is also the
// common name).
func (a *Authority) Issue(names []string, opts LeafOptions) (*Leaf, error) {
	if len(names) == 0 {
		return nil, errors.New("peertlstest: a leaf needs at least one DNS name")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: serial(),
		Subject:      pkix.Name{CommonName: names[0], Organization: []string{"htad test"}},
		DNSNames:     names,
		NotBefore:    now.Add(-Backdate),
		NotAfter:     now.Add(Lifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if !opts.NotBefore.IsZero() {
		tmpl.NotBefore = opts.NotBefore
	}
	if !opts.NotAfter.IsZero() {
		tmpl.NotAfter = opts.NotAfter
	}
	if opts.ExtKeyUsage != nil {
		tmpl.ExtKeyUsage = opts.ExtKeyUsage
	}
	if opts.CommonNameOnly {
		tmpl.DNSNames = nil
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.Cert, &key.PublicKey, a.key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	pk, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	return &Leaf{Cert: cert, CertPEM: pemBlock("CERTIFICATE", der), KeyPEM: pemBlock("PRIVATE KEY", pk)}, nil
}

// Expired issues a certificate for names whose validity ended an hour
// ago.
func (a *Authority) Expired(names []string) (*Leaf, error) {
	now := time.Now()
	return a.Issue(names, LeafOptions{NotBefore: now.Add(-3 * time.Hour), NotAfter: now.Add(-time.Hour)})
}

// Combined returns the certificate followed by the key: the single PEM
// file HAProxy's "crt" keyword loads.
func (l *Leaf) Combined() []byte {
	return append(bytes.Clone(l.CertPEM), l.KeyPEM...)
}

// WriteFile writes the concatenation of parts to path with mode 0600,
// replacing it atomically (a rename), so a process reading it sees the
// old or the new content, never a mix.
func WriteFile(path string, parts ...[]byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".peertlstest-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	for _, p := range parts {
		if _, err := tmp.Write(p); err != nil {
			_ = tmp.Close()
			return err
		}
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("peertlstest: %w", err)
	}
	return nil
}

func serial() *big.Int {
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		panic(err) // crypto/rand does not fail on supported platforms
	}
	return n
}

func pemBlock(typ string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der})
}
