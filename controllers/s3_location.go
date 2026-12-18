/*
Copyright 2023 Timofey Larkin.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

package controllers

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	lll "github.com/cozystack/etcd-operator/api/v1alpha2"
)

// S3LocationPodConfig returns the environment, volumes and mounts the agent
// needs to reach an S3 snapshot location. Every Pod that runs the agent against
// S3 (snapshot Job, restore init container, migration snapshot Job) takes them
// from here, because the agent reads a closed set of variables and a Pod that
// misses one fails at runtime, not at render.
func S3LocationPodConfig(s3 *lll.S3SnapshotLocation) ([]corev1.EnvVar, []corev1.Volume, []corev1.VolumeMount) {
	env := []corev1.EnvVar{
		{Name: "SNAPSHOT_DEST_KIND", Value: "s3"},
		{Name: "S3_ENDPOINT", Value: s3.Endpoint},
		{Name: "S3_BUCKET", Value: s3.Bucket},
		{Name: "S3_KEY", Value: s3.Key},
		{Name: "S3_REGION", Value: s3.Region},
		{Name: "S3_FORCE_PATH_STYLE", Value: fmt.Sprintf("%t", s3.ForcePathStyle)},
		{Name: "AWS_ACCESS_KEY_ID", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: s3.CredentialsSecretRef, Key: "AWS_ACCESS_KEY_ID",
		}}},
		{Name: "AWS_SECRET_ACCESS_KEY", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: s3.CredentialsSecretRef, Key: "AWS_SECRET_ACCESS_KEY",
		}}},
	}
	if s3.InsecureSkipTLSVerify {
		env = append(env, corev1.EnvVar{Name: "S3_INSECURE_SKIP_TLS_VERIFY", Value: "true"})
	}
	ref := s3.CASecretRef
	if ref == nil {
		return env, nil, nil
	}
	env = append(env, corev1.EnvVar{Name: "S3_CA_FILE", Value: s3CAMountPath + "/" + s3CAFileName})
	vols := []corev1.Volume{{
		Name: s3CAVolumeName,
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: ref.Name,
			Items:      []corev1.KeyToPath{{Key: ref.Key, Path: s3CAFileName}},
		}},
	}}
	mounts := []corev1.VolumeMount{{Name: s3CAVolumeName, MountPath: s3CAMountPath, ReadOnly: true}}
	return env, vols, mounts
}

const (
	s3CAVolumeName = "s3-ca"
	s3CAMountPath  = "/etc/etcd-operator/s3-ca"
	s3CAFileName   = "ca.crt"
)

// S3LocationSecretsMissing names the first Secret or key the S3 location
// refers to that namespace lacks, and returns "" when every one is there. A
// Pod built from S3LocationPodConfig with such a reference never starts: the
// Secret or key surfaces only as FailedMount or CreateContainerConfigError on
// the Pod, so a caller checks it before creating one.
func S3LocationSecretsMissing(ctx context.Context, r client.Reader, namespace string, s3 *lll.S3SnapshotLocation) (string, error) {
	type ref struct{ name, key, role string }
	refs := []ref{
		{s3.CredentialsSecretRef.Name, "AWS_ACCESS_KEY_ID", "credentialsSecretRef"},
		{s3.CredentialsSecretRef.Name, "AWS_SECRET_ACCESS_KEY", "credentialsSecretRef"},
	}
	if ca := s3.CASecretRef; ca != nil {
		refs = append(refs, ref{ca.Name, ca.Key, "caSecretRef"})
	}
	secrets := map[string]*corev1.Secret{}
	for _, ref := range refs {
		secret, seen := secrets[ref.name]
		if !seen {
			secret = &corev1.Secret{}
			if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: ref.name}, secret); err != nil {
				if !apierrors.IsNotFound(err) {
					return "", err
				}
				secret = nil
			}
			secrets[ref.name] = secret
		}
		if secret == nil {
			return fmt.Sprintf("s3.%s: Secret %s/%s not found", ref.role, namespace, ref.name), nil
		}
		if _, ok := secret.Data[ref.key]; !ok {
			return fmt.Sprintf("s3.%s: Secret %s/%s has no key %q", ref.role, namespace, ref.name, ref.key), nil
		}
	}
	return "", nil
}
