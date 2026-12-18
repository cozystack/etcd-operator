/*
Copyright 2024 The etcd-operator Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package main

import (
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

func s3Flags() Config {
	return Config{
		LegacyController:          defaultLegacyControllerRef,
		NewController:             defaultNewControllerRef,
		BackupS3Endpoint:          "https://s3.example.internal",
		BackupS3Bucket:            "b",
		BackupS3CredentialsSecret: "creds",
		BackupS3CAKey:             "ca.crt",
	}
}

func TestValidate_S3TLSFlags(t *testing.T) {
	for _, tc := range []struct {
		name, wantErr string
		mutate        func(*Config)
	}{
		{"ca secret", "", func(c *Config) { c.BackupS3CASecret = "s3-ca" }},
		{"insecure", "", func(c *Config) { c.BackupS3Insecure = true }},
		{"ca and insecure", "mutually exclusive", func(c *Config) {
			c.BackupS3CASecret = "s3-ca"
			c.BackupS3Insecure = true
		}},
		{"ca with empty key", "must not be empty", func(c *Config) {
			c.BackupS3CASecret = "s3-ca"
			c.BackupS3CAKey = ""
		}},
		{"ca key without a ca secret", "needs --backup-s3-ca-secret", func(c *Config) {
			c.BackupS3CAKey = "bundle.pem"
			c.BackupS3CAKeySet = true
		}},
		{"ca without an s3 destination", "only to an S3 backup destination", func(c *Config) {
			c.BackupS3Endpoint, c.BackupS3Bucket, c.BackupS3CredentialsSecret = "", "", ""
			c.BackupPVCClaim = "claim"
			c.BackupS3CASecret = "s3-ca"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := s3Flags()
			tc.mutate(&cfg)
			err := cfg.validate()
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("validate() = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("validate() = %v, want an error mentioning %q", err, tc.wantErr)
			}
		})
	}
}

func TestBackupDestination_S3TLS(t *testing.T) {
	cfg := s3Flags()
	if s3 := backupDestination(&cfg).S3; s3.CASecretRef != nil || s3.InsecureSkipTLSVerify {
		t.Fatalf("no TLS flags set, got caSecretRef=%v insecure=%t", s3.CASecretRef, s3.InsecureSkipTLSVerify)
	}

	cfg.BackupS3CASecret, cfg.BackupS3CAKey = "s3-ca", "bundle.pem"
	ref := backupDestination(&cfg).S3.CASecretRef
	if ref == nil || ref.Name != "s3-ca" || ref.Key != "bundle.pem" {
		t.Fatalf("caSecretRef = %+v, want s3-ca/bundle.pem", ref)
	}

	cfg = s3Flags()
	cfg.BackupS3Insecure = true
	if !backupDestination(&cfg).S3.InsecureSkipTLSVerify {
		t.Fatal("--backup-s3-insecure-skip-tls-verify not carried to the location")
	}
}

// The CA key flag has a default, so validate learns from the command line
// whether it was given.
func TestNoteSetFlags_CAKey(t *testing.T) {
	for name, args := range map[string][]string{
		"given":   {"--backup-s3-ca-key=bundle.pem"},
		"omitted": nil,
	} {
		t.Run(name, func(t *testing.T) {
			cmd := &cobra.Command{Use: "etcd-migrate"}
			cfg := &Config{}
			bindFlags(cmd, cfg)
			if err := cmd.ParseFlags(args); err != nil {
				t.Fatalf("parse %v: %v", args, err)
			}
			cfg.noteSetFlags(cmd)
			if want := args != nil; cfg.BackupS3CAKeySet != want {
				t.Errorf("BackupS3CAKeySet = %v, want %v", cfg.BackupS3CAKeySet, want)
			}
		})
	}
}
