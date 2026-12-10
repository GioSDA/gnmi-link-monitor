// Package gnmi manages gNMI gRPC connections and telemetry subscriptions.
package gnmi

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// TLSOptions configures gRPC transport security for gNMI targets.
type TLSOptions struct {
	Insecure   bool
	SkipVerify bool
	CAFile     string
}

// NewTransportCredentials builds gRPC transport credentials from opts.
func NewTransportCredentials(opts TLSOptions) (credentials.TransportCredentials, error) {
	if opts.Insecure && (opts.SkipVerify || opts.CAFile != "") {
		return nil, errors.New("insecure mode cannot be combined with skip-verify or a CA file")
	}
	if opts.Insecure {
		return insecure.NewCredentials(), nil
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: opts.SkipVerify, //nolint:gosec // Explicitly controlled by GNMI_TLS_SKIP_VERIFY for lab dev.
	}

	if opts.CAFile != "" {
		pemBytes, err := os.ReadFile(opts.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read CA file %q: %w", opts.CAFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("CA file %q contains no valid PEM certificates", opts.CAFile)
		}
		tlsCfg.RootCAs = pool
	}

	return credentials.NewTLS(tlsCfg), nil
}

// MetadataCredentials attaches gNMI username/password headers to each RPC.
type MetadataCredentials struct {
	Username       string
	Password       string
	AllowPlaintext bool
}

// GetRequestMetadata returns gRPC metadata headers required by SR Linux gNMI.
func (m MetadataCredentials) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	return map[string]string{
		"username": m.Username,
		"password": m.Password,
	}, nil
}

// RequireTransportSecurity enforces TLS unless plaintext mode was explicitly enabled.
func (m MetadataCredentials) RequireTransportSecurity() bool {
	return !m.AllowPlaintext
}
