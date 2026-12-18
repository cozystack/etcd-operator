/*
Copyright 2024 The etcd-operator Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"

	lll "github.com/cozystack/etcd-operator/api/v1alpha2"
)

// A one-shot run has no Secret arriving later, so a typo in a backup Secret
// must stop it at once rather than surface as a backup timeout.
func TestBackupOne_RefusesAMissingS3Secret(t *testing.T) {
	c := newCtrlFake(t).Build()
	dest := lll.SnapshotLocation{S3: &lll.S3SnapshotLocation{
		Endpoint:             "https://minio.svc:9000",
		Bucket:               "etcd",
		CredentialsSecretRef: corev1.LocalObjectReference{Name: "s3-creds"},
	}}
	lc := legacyCluster{Name: "c1", Namespace: "ns", UID: "uid-c1", Spec: legacySpecFixture()}
	err := backupOne(context.Background(), &Config{}, nil, c, lc, dest, "operator:latest", &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "Secret ns/s3-creds not found") {
		t.Fatalf("backupOne = %v, want an error naming the credentials Secret", err)
	}
	jobs := &batchv1.JobList{}
	if err := c.List(context.Background(), jobs); err != nil {
		t.Fatalf("list Jobs: %v", err)
	}
	if len(jobs.Items) != 0 {
		t.Error("a backup Job was created although its Pod could not start")
	}
}
