package relay

import (
	"bytes"
	"crypto/tls"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/bugnet-sh/bugnet-router/host/internal/hostcfg"
)

// certWait is how long a read of the gate file serves before the next read
const certWait = 10 * time.Second

// maxCertFile bounds the gate file above the about 134 KiB GateFile writes from two 64 KiB inputs
const maxCertFile = 256 << 10

// errNoCert is the handshake's error while the relay holds no pair
var errNoCert = errors.New("relay: no certificate yet")

// CertSource re-reads the pair the core wrote at most every 10 s, keeping the last good one
func CertSource(dir string) func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	return certSource(dir, time.Now)
}

func certSource(dir string, now func() time.Time,
) func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c := &certs{path: filepath.Join(dir, hostcfg.GateCertFile), now: now}
	return c.get
}

// certs holds the last good pair, the file's last content and when it was last read
type certs struct {
	path string
	now  func() time.Time
	mu   sync.Mutex
	read time.Time
	seen []byte
	cert *tls.Certificate
}

func (c *certs) get(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t := c.now(); c.read.IsZero() || !t.Before(c.read.Add(certWait)) {
		c.read = t
		c.load()
	}
	if c.cert == nil {
		return nil, errNoCert
	}
	return c.cert, nil
}

// load takes the file's pair when it changed and loads, keeping the last good one otherwise
func (c *certs) load() {
	f, err := os.Open(c.path)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	raw, err := io.ReadAll(io.LimitReader(f, maxCertFile+1))
	if err != nil || bytes.Equal(raw, c.seen) {
		return
	}
	c.seen = raw
	if len(raw) > maxCertFile {
		logf("relay: %s is over %d bytes, the last good pair serves", c.path, maxCertFile)
		return
	}
	// the one file holds the chain then the key, and each half skips the other's blocks
	pair, err := tls.X509KeyPair(raw, raw)
	if err != nil {
		logf("relay: %s does not load, the last good pair serves: %v", c.path, err)
		return
	}
	c.cert = &pair
}
