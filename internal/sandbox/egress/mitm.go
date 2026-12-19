package egress

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/netip"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	maxCachedLeafCerts     = 256
	leafCertValidity       = 12 * time.Hour
	leafCertExpiryHeadroom = time.Hour
)

type cachedLeafCert struct {
	cert     *tls.Certificate
	notAfter time.Time
}

type EphemeralCA struct {
	rootCert *x509.Certificate
	rootKey  *ecdsa.PrivateKey
	leafKey  *ecdsa.PrivateKey
	certPEM  []byte
	now      func() time.Time

	sf    singleflight.Group
	mu    sync.RWMutex
	cache map[string]cachedLeafCert
}

func NewEphemeralCA() (*EphemeralCA, error) {
	rootKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("egress: generate CA key: %w", err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("egress: generate leaf key: %w", err)
	}
	serial, err := randomSerialNumber()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "Bowl Ephemeral Egress CA",
			Organization: []string{"Bowl"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &rootKey.PublicKey, rootKey)
	if err != nil {
		return nil, fmt.Errorf("egress: create CA cert: %w", err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("egress: parse CA cert: %w", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return &EphemeralCA{
		rootCert: parsed,
		rootKey:  rootKey,
		leafKey:  leafKey,
		certPEM:  pemBytes,
		now:      time.Now,
		cache:    make(map[string]cachedLeafCert),
	}, nil
}

func (ca *EphemeralCA) CertPEM() []byte {
	out := make([]byte, len(ca.certPEM))
	copy(out, ca.certPEM)
	return out
}

func (ca *EphemeralCA) currentTime() time.Time {
	if ca.now != nil {
		return ca.now().UTC()
	}
	return time.Now().UTC()
}

func (ca *EphemeralCA) lookupCachedCert(norm string, now time.Time) (*tls.Certificate, bool) {
	ca.mu.RLock()
	cached, ok := ca.cache[norm]
	ca.mu.RUnlock()
	if ok && now.Add(leafCertExpiryHeadroom).Before(cached.notAfter) {
		return cached.cert, true
	}
	return nil, false
}

func (ca *EphemeralCA) CertForHost(host string) (*tls.Certificate, error) {
	norm := NormalizeHost(host)
	if norm == "" {
		return nil, fmt.Errorf("%w: empty host for TLS cert", ErrInvalidInput)
	}

	now := ca.currentTime()
	if cached, ok := ca.lookupCachedCert(norm, now); ok {
		return cached, nil
	}

	v, err, _ := ca.sf.Do(norm, func() (any, error) {
		now := ca.currentTime()
		if cached, ok := ca.lookupCachedCert(norm, now); ok {
			return cached, nil
		}

		serial, err := randomSerialNumber()
		if err != nil {
			return nil, err
		}
		notAfter := now.Add(leafCertValidity)
		tmpl := &x509.Certificate{
			SerialNumber: serial,
			Subject: pkix.Name{
				CommonName: norm,
			},
			NotBefore:             now.Add(-5 * time.Minute),
			NotAfter:              notAfter,
			KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			BasicConstraintsValid: true,
		}
		if addr, err := netip.ParseAddr(norm); err == nil {
			tmpl.IPAddresses = []net.IP{net.IP(addr.Unmap().AsSlice())}
		} else {
			tmpl.DNSNames = []string{norm}
		}

		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.rootCert, &ca.leafKey.PublicKey, ca.rootKey)
		if err != nil {
			return nil, fmt.Errorf("egress: sign leaf cert for %s: %w", norm, err)
		}
		leaf := &tls.Certificate{
			Certificate: [][]byte{der, ca.rootCert.Raw},
			PrivateKey:  ca.leafKey,
		}

		ca.mu.Lock()
		if len(ca.cache) >= maxCachedLeafCerts {
			clear(ca.cache)
		}
		ca.cache[norm] = cachedLeafCert{
			cert:     leaf,
			notAfter: notAfter,
		}
		ca.mu.Unlock()
		return leaf, nil
	})
	if err != nil {
		return nil, err
	}
	return v.(*tls.Certificate), nil
}

func (ca *EphemeralCA) TLSConfigForHost(connectHost string) *tls.Config {
	pinned := NormalizeHost(connectHost)
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: []string{"http/1.1"},
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			if pinned == "" {
				return nil, fmt.Errorf("%w: empty host for TLS cert", ErrInvalidInput)
			}
			if hello != nil && hello.ServerName != "" && NormalizeHost(hello.ServerName) != pinned {
				return nil, fmt.Errorf("%w: TLS SNI %q does not match CONNECT host %q", ErrPolicyDenied, hello.ServerName, pinned)
			}
			return ca.CertForHost(pinned)
		},
	}
}

func randomSerialNumber() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("egress: generate cert serial: %w", err)
	}
	if n.Sign() == 0 {
		n.SetInt64(1)
	}
	return n, nil
}
