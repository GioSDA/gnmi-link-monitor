package gnmi

import (
	"context"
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
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
)

type testPKI struct {
	caFile     string
	serverCert tls.Certificate
}

func generateTestPKI(t *testing.T) testPKI {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}

	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-lab-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, caPEM, 0o600); err != nil {
		t.Fatalf("write CA file: %v", err)
	}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}

	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "srl1.gnmi-example-lab.io"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}

	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caTmpl, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}

	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}

	srvCertPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER})

	srvCert, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatalf("load server key pair: %v", err)
	}

	return testPKI{
		caFile:     caFile,
		serverCert: srvCert,
	}
}

func startTestGRPCServer(t *testing.T, creds credentials.TransportCredentials) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	var opts []grpc.ServerOption
	if creds != nil {
		opts = append(opts, grpc.Creds(creds))
	}
	srv := grpc.NewServer(opts...)

	go func() {
		_ = srv.Serve(lis)
	}()

	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})

	return lis.Addr().String()
}

func dialAndWaitReady(t *testing.T, addr string, creds credentials.TransportCredentials) error {
	t.Helper()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	conn.Connect()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			return nil
		}
		if !conn.WaitForStateChange(ctx, state) {
			return ctx.Err()
		}
	}
}

func TestNewTransportCredentials_Handshake(t *testing.T) {
	pki := generateTestPKI(t)
	tlsSrvAddr := startTestGRPCServer(t, credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pki.serverCert},
	}))
	plainSrvAddr := startTestGRPCServer(t, nil)

	t.Run("CAFile verifies self-signed server certificate", func(t *testing.T) {
		creds, err := NewTransportCredentials(TLSOptions{CAFile: pki.caFile})
		if err != nil {
			t.Fatalf("NewTransportCredentials() error: %v", err)
		}
		if err := dialAndWaitReady(t, tlsSrvAddr, creds); err != nil {
			t.Fatalf("expected TLS handshake with CAFile to succeed, got: %v", err)
		}
	})

	t.Run("default TLS rejects untrusted self-signed certificate", func(t *testing.T) {
		creds, err := NewTransportCredentials(TLSOptions{})
		if err != nil {
			t.Fatalf("NewTransportCredentials() error: %v", err)
		}
		if err := dialAndWaitReady(t, tlsSrvAddr, creds); err == nil {
			t.Fatal("expected TLS handshake without CAFile or SkipVerify to fail")
		}
	})

	t.Run("SkipVerify accepts self-signed certificate", func(t *testing.T) {
		creds, err := NewTransportCredentials(TLSOptions{SkipVerify: true})
		if err != nil {
			t.Fatalf("NewTransportCredentials() error: %v", err)
		}
		if err := dialAndWaitReady(t, tlsSrvAddr, creds); err != nil {
			t.Fatalf("expected TLS handshake with SkipVerify to succeed, got: %v", err)
		}
	})

	t.Run("Insecure connects to plaintext gRPC server", func(t *testing.T) {
		creds, err := NewTransportCredentials(TLSOptions{Insecure: true})
		if err != nil {
			t.Fatalf("NewTransportCredentials() error: %v", err)
		}
		if err := dialAndWaitReady(t, plainSrvAddr, creds); err != nil {
			t.Fatalf("expected plaintext handshake to succeed, got: %v", err)
		}
	})
}

func TestNewTransportCredentials_Errors(t *testing.T) {
	badPEM := filepath.Join(t.TempDir(), "not-a-cert.pem")
	if err := os.WriteFile(badPEM, []byte("not pem data"), 0o600); err != nil {
		t.Fatalf("write bad PEM: %v", err)
	}

	tests := []struct {
		name    string
		opts    TLSOptions
		wantErr string
	}{
		{
			name:    "insecure with skip verify",
			opts:    TLSOptions{Insecure: true, SkipVerify: true},
			wantErr: "insecure mode cannot be combined",
		},
		{
			name:    "insecure with ca file",
			opts:    TLSOptions{Insecure: true, CAFile: "/tmp/ca.pem"},
			wantErr: "insecure mode cannot be combined",
		},
		{
			name:    "missing ca file",
			opts:    TLSOptions{CAFile: filepath.Join(t.TempDir(), "missing.pem")},
			wantErr: "read CA file",
		},
		{
			name:    "invalid PEM contents",
			opts:    TLSOptions{CAFile: badPEM},
			wantErr: "contains no valid PEM certificates",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewTransportCredentials(tc.opts)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestMetadataCredentials(t *testing.T) {
	secureCreds := MetadataCredentials{Username: "admin", Password: "secret"}
	if !secureCreds.RequireTransportSecurity() {
		t.Error("expected RequireTransportSecurity() to be true when AllowPlaintext is false")
	}

	md, err := secureCreds.GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatalf("GetRequestMetadata() unexpected error: %v", err)
	}
	if md["username"] != "admin" || md["password"] != "secret" {
		t.Errorf("unexpected metadata: %v", md)
	}

	plainCreds := MetadataCredentials{Username: "admin", Password: "secret", AllowPlaintext: true}
	if plainCreds.RequireTransportSecurity() {
		t.Error("expected RequireTransportSecurity() to be false when AllowPlaintext is true")
	}
}
