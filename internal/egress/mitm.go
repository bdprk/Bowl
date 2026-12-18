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
)

const maxCachedLeafCerts = 256

type EphemeralCA struct {
	rootCert *x509.Certificate
	rootKey  *ecdsa.PrivateKey
	certPEM  []byte

	mu    sync.RWMutex
	cache map[string]*tls.Certificate
}

func NewEphemeralCA() (*EphemeralCA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("egress: generate CA key: %w", err)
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
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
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
		rootKey:  key,
		certPEM:  pemBytes,
		cache:    make(map[string]*tls.Certificate),
	}, nil
}

func (ca *EphemeralCA) CertPEM() []byte {
	out := make([]byte, len(ca.certPEM))
	copy(out, ca.certPEM)
	return out
}

func (ca *EphemeralCA) CertForHost(host string) (*tls.Certificate, error) {
	norm := NormalizeHost(host)
	if norm == "" {
		return nil, fmt.Errorf("%w: empty host for TLS cert", ErrInvalidInput)
	}

	ca.mu.RLock()
	if cached, ok := ca.cache[norm]; ok {
		ca.mu.RUnlock()
		return cached, nil
	}
	ca.mu.RUnlock()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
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
			CommonName: norm,
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(12 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	if addr, err := netip.ParseAddr(norm); err == nil {
		tmpl.IPAddresses = []net.IP{net.IP(addr.Unmap().AsSlice())}
	} else {
		tmpl.DNSNames = []string{norm}
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.rootCert, &key.PublicKey, ca.rootKey)
	if err != nil {
		return nil, fmt.Errorf("egress: sign leaf cert for %s: %w", norm, err)
	}
	leaf := &tls.Certificate{
		Certificate: [][]byte{der, ca.rootCert.Raw},
		PrivateKey:  key,
	}

	ca.mu.Lock()
	defer ca.mu.Unlock()
	if existing, ok := ca.cache[norm]; ok {
		return existing, nil
	}
	if len(ca.cache) >= maxCachedLeafCerts {
		clear(ca.cache)
	}
	ca.cache[norm] = leaf
	return leaf, nil
}

func (ca *EphemeralCA) TLSConfigForHost(host string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			target := host
			if hello != nil && hello.ServerName != "" {
				target = hello.ServerName
			}
			return ca.CertForHost(target)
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
