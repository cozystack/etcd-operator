/*
Copyright 2023 Timofey Larkin.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package agent

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func privateCAEndpoint(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return srv, caFile
}

func ownCertEndpoint(t *testing.T) (*httptest.Server, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "public-s3"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.IPv4(127, 0, 0, 1)},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, cert
}

func headObject(t *testing.T, d destination) error {
	t.Helper()
	c, err := d.s3Client(context.Background())
	if err != nil {
		t.Fatalf("s3Client: %v", err)
	}
	_, err = c.HeadObject(context.Background(), &s3.HeadObjectInput{
		Bucket: aws.String("bucket"),
		Key:    aws.String("key"),
	}, func(o *s3.Options) { o.RetryMaxAttempts = 1 })
	return err
}

func TestS3ClientPrivateCA(t *testing.T) {
	hermeticAWSEnv(t)
	srv, caFile := privateCAEndpoint(t)
	base := destination{kind: "s3", s3Endpoint: srv.URL, s3PathStyle: true, s3AccessKey: "test", s3SecretKey: "test"}

	t.Run("system roots reject the private CA", func(t *testing.T) {
		err := headObject(t, base)
		if err == nil || !strings.Contains(err.Error(), "certificate") {
			t.Fatalf("HeadObject error = %v, want a certificate verification failure", err)
		}
	})

	t.Run("caFile trusts the endpoint", func(t *testing.T) {
		d := base
		d.s3CAFile = caFile
		if err := headObject(t, d); err != nil {
			t.Fatalf("HeadObject with the CA bundle: %v", err)
		}
	})

	t.Run("insecure skips verification", func(t *testing.T) {
		d := base
		d.s3Insecure = true
		if err := headObject(t, d); err != nil {
			t.Fatalf("HeadObject with insecureSkipTLSVerify: %v", err)
		}
	})
}

// A bundle holding only the private CA must not cost the agent the system
// roots: the same agent may also write to a publicly trusted endpoint.
func TestS3ClientPrivateCAKeepsSystemRoots(t *testing.T) {
	hermeticAWSEnv(t)
	_, privateCAFile := privateCAEndpoint(t)
	// httptest's built-in certificate would also be the private CA above, so
	// the public endpoint gets a key of its own.
	public, publicCert := ownCertEndpoint(t)
	roots := x509.NewCertPool()
	roots.AddCert(publicCert)
	orig := systemCertPool
	systemCertPool = func() (*x509.CertPool, error) { return roots.Clone(), nil }
	t.Cleanup(func() { systemCertPool = orig })

	d := destination{kind: "s3", s3Endpoint: public.URL, s3PathStyle: true, s3CAFile: privateCAFile, s3AccessKey: "test", s3SecretKey: "test"}
	if err := headObject(t, d); err != nil {
		t.Fatalf("HeadObject to a system-trusted endpoint with a private CA bundle set: %v", err)
	}
}

func TestS3ClientRejectsCAFileWithoutPEM(t *testing.T) {
	hermeticAWSEnv(t)
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	d := destination{kind: "s3", s3Endpoint: "https://s3.example.internal", s3CAFile: caFile}
	if _, err := d.s3Client(context.Background()); err == nil || !strings.Contains(err.Error(), "no PEM certificate") {
		t.Fatalf("s3Client error = %v, want a no-PEM error", err)
	}
}

func TestS3ClientReportsUnparsableCACertificate(t *testing.T) {
	hermeticAWSEnv(t)
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	bad := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not DER")})
	if err := os.WriteFile(caFile, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	d := destination{kind: "s3", s3Endpoint: "https://s3.example.internal", s3CAFile: caFile}
	_, err := d.s3Client(context.Background())
	if err == nil || !strings.Contains(err.Error(), "parse certificate") {
		t.Fatalf("s3Client error = %v, want the certificate parse error", err)
	}
}

func TestLoadDestinationS3TLS(t *testing.T) {
	t.Setenv(envS3AccessKey, "AK")
	t.Setenv(envS3SecretKey, "SK")
	t.Setenv(envDestKind, "s3")
	t.Setenv(envS3Endpoint, "https://s3.example.internal")
	t.Setenv(envS3Bucket, "b")
	t.Setenv(envS3CAFile, "/etc/etcd-operator/s3-ca/ca.crt")
	t.Setenv(envS3Insecure, "true")
	d, err := loadDestination()
	if err != nil {
		t.Fatal(err)
	}
	if d.s3CAFile != "/etc/etcd-operator/s3-ca/ca.crt" || !d.s3Insecure {
		t.Fatalf("destination = %+v, want the CA file and insecure set", d)
	}
}

// Without the system roots the agent would trust the bundle alone, and a
// public endpoint would fail with an x509 error that says nothing of why.
func TestS3ClientReportsUnavailableSystemRoots(t *testing.T) {
	_, caFile := privateCAEndpoint(t)
	orig := systemCertPool
	systemCertPool = func() (*x509.CertPool, error) { return nil, errors.New("no roots here") }
	t.Cleanup(func() { systemCertPool = orig })
	_, err := destination{kind: "s3", s3Endpoint: "https://s3.example.com", s3CAFile: caFile}.s3HTTPClient()
	if err == nil || !strings.Contains(err.Error(), "no roots here") {
		t.Fatalf("s3HTTPClient error = %v, want the system roots failure", err)
	}
}

// Skipping verification on restore lets whoever intercepts the connection
// choose the data etcd bootstraps from, so the agent says so where the
// operator of the Pod will look.
func TestS3ClientWarnsWhenVerificationIsOff(t *testing.T) {
	for name, insecure := range map[string]bool{"insecure": true, "verified": false} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			orig := warnings
			warnings = &out
			t.Cleanup(func() { warnings = orig })
			_, caFile := privateCAEndpoint(t)
			d := destination{kind: "s3", s3Endpoint: "https://s3.example.com", s3Insecure: insecure}
			if !insecure {
				d.s3CAFile = caFile
			}
			if _, err := d.s3HTTPClient(); err != nil {
				t.Fatalf("s3HTTPClient: %v", err)
			}
			warned := strings.Contains(out.String(), envS3Insecure+"=true") && strings.Contains(out.String(), "restore")
			if warned != insecure {
				t.Errorf("warning written = %v, want %v; got %q", warned, insecure, out.String())
			}
		})
	}
}

// The client takes the location's own keys and nothing else: with them empty
// it must not authenticate through the default chain, which here would find
// the keys hermeticAWSEnv puts in the environment.
func TestS3ClientUsesOnlyTheLocationKeys(t *testing.T) {
	hermeticAWSEnv(t)
	srv, caFile := privateCAEndpoint(t)
	d := destination{kind: "s3", s3Endpoint: srv.URL, s3PathStyle: true, s3CAFile: caFile}
	err := headObject(t, d)
	if err == nil || !strings.Contains(err.Error(), "static credentials are empty") {
		t.Fatalf("HeadObject without the location's keys = %v, want the empty static credentials error", err)
	}
}
