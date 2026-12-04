package core

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// pki is a test CA, its server pair for 127.0.0.1 on disk, and the client pairs it signs
type pki struct {
	ca    *x509.Certificate
	caKey *ecdsa.PrivateKey
	files TLSFiles
	pool  *x509.CertPool
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func serial(t *testing.T) *big.Int {
	t.Helper()
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// newCA makes a self-signed CA certificate and its key
func newCA(t *testing.T, name string) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber:          serial(t),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

// leaf signs a certificate for name with ca, a server one for 127.0.0.1 or a client one
func leaf(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, name string,
	server bool, notAfter time.Time) (*x509.Certificate, *ecdsa.PrivateKey) {
	t.Helper()
	key := newKey(t)
	tmpl := &x509.Certificate{
		SerialNumber: serial(t),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	if server {
		tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		tmpl.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
		tmpl.DNSNames = []string{name}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, key
}

func certPEM(c *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw})
}

func keyPEM(t *testing.T, k *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
}

func write(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func newPKI(t *testing.T) *pki {
	t.Helper()
	dir := t.TempDir()
	ca, caKey := newCA(t, "test host CA")
	srv, srvKey := leaf(t, ca, caKey, "h1.test", true, time.Now().Add(24*time.Hour))
	p := &pki{ca: ca, caKey: caKey, pool: x509.NewCertPool(), files: TLSFiles{
		Cert: filepath.Join(dir, "host-server.pem"),
		Key:  filepath.Join(dir, "host-server-key.pem"),
		CA:   filepath.Join(dir, "host-ca.pem"),
	}}
	p.pool.AddCert(ca)
	write(t, p.files.Cert, certPEM(srv))
	write(t, p.files.Key, keyPEM(t, srvKey))
	write(t, p.files.CA, certPEM(ca))
	return p
}

// client signs a client pair for name and answers it with its pin
func (p *pki) client(t *testing.T, name string) (tls.Certificate, string) {
	t.Helper()
	c, k := leaf(t, p.ca, p.caKey, name, false, time.Now().Add(24*time.Hour))
	return tls.Certificate{Certificate: [][]byte{c.Raw}, PrivateKey: k, Leaf: c}, PinOf(c)
}

// state is what a completed handshake shows of a client certificate the CA verified
func (p *pki) state(t *testing.T, cert tls.Certificate) *tls.ConnectionState {
	t.Helper()
	return &tls.ConnectionState{
		HandshakeComplete: true,
		Version:           tls.VersionTLS13,
		PeerCertificates:  []*x509.Certificate{cert.Leaf},
		VerifiedChains:    [][]*x509.Certificate{{cert.Leaf, p.ca}},
	}
}
