/*
Copyright 2023 Timofey Larkin.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package agent

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
	base := destination{kind: "s3", s3Endpoint: srv.URL, s3PathStyle: true}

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

func TestLoadDestinationS3TLS(t *testing.T) {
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
