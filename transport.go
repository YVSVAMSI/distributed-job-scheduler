package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"net/http"
	"os"
	"path/filepath"
)

// Provision a private CA and a distinct keypair per service. A configured
// directory must be complete. Never fall back to plaintext on a load error.
func transportTLS() (*tls.Config, error) {
	dir, enabled := os.LookupEnv("SCHEDULER_TLS_DIR")
	if !enabled {
		return nil, nil
	}
	if dir == "" {
		return nil, errors.New("empty SCHEDULER_TLS_DIR")
	}
	cert, e := tls.LoadX509KeyPair(filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"))
	if e != nil {
		return nil, e
	}
	ca, e := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if e != nil {
		return nil, e
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid CA")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, RootCAs: pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}, nil
}
func identity(c *tls.ConnectionState) string {
	if c == nil || len(c.VerifiedChains) == 0 || len(c.VerifiedChains[0]) == 0 {
		return ""
	}
	return c.VerifiedChains[0][0].Subject.CommonName
}
func requirePeer(name string) func(tls.ConnectionState) error {
	return func(c tls.ConnectionState) error {
		if identity(&c) != name {
			return errors.New("unexpected peer role")
		}
		return nil
	}
}
func workerTransport() (credentials.TransportCredentials, error) {
	config, e := transportTLS()
	if e != nil {
		return nil, e
	}
	if config == nil {
		return insecure.NewCredentials(), nil
	}
	config.VerifyConnection = requirePeer("worker")
	return credentials.NewTLS(config), nil
}
func (s Store) protectedAPI() *http.ServeMux { return s.routes(true) }
