/*
Copyright 2023 Timofey Larkin.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0
*/

// Package agent implements the snapshot and restore agents that run inside the
// operator image (invoked as `manager snapshot-agent` / `manager restore-agent`)
// in a Job (snapshot) or an initContainer (restore). The controller configures
// them entirely through environment variables so the agent image needs no
// Kubernetes API access.
package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// SnapshotTimeout bounds a single snapshot agent run. clientv3.New does not block
// on connect, so a parked/unreachable cluster surfaces as the Snapshot RPC
// hanging on a context with no deadline — this gives that context one, so the
// agent exits with a clear "context deadline exceeded" rather than blocking
// indefinitely. Kept under the snapshot Job's ActiveDeadlineSeconds (1800s) so
// the agent self-terminates with a logged error before the kubelet SIGKILLs the
// Pod; the Job deadline is the authoritative backstop for any other hang.
const SnapshotTimeout = 25 * time.Minute

// RestoreTimeout bounds a single restore agent run. The restore agent runs as a
// Pod init container — there is no Job ActiveDeadlineSeconds backstop — so this
// is the SOLE guard against a slow/black-holed S3 endpoint hanging the
// HeadObject/Download on a deadline-less context and wedging cluster bootstrap
// in Init forever. The bounded context is threaded into the S3 calls so a hang
// fails with a clear "context deadline exceeded" the operator can surface.
const RestoreTimeout = 30 * time.Minute

// Environment variable contract shared by both agents. The snapshot-job factory
// (controllers/snapshot_job.go) and the restore initContainer (buildPod) set
// these.
const (
	// etcd connection.
	envEndpoints   = "ETCD_ENDPOINTS"   // comma-separated client URLs
	envTLSCAPath   = "ETCD_TLS_CA_PATH" // server CA for verification
	envTLSCertPath = "ETCD_TLS_CERT_PATH"
	envTLSKeyPath  = "ETCD_TLS_KEY_PATH"
	envUsername    = "ETCD_USERNAME"
	envPassword    = "ETCD_PASSWORD"

	// destination (snapshot) / source (restore).
	envDestKind     = "SNAPSHOT_DEST_KIND" // "s3" | "pvc"
	envSnapshotName = "SNAPSHOT_NAME"
	envSnapshotUID  = "SNAPSHOT_UID" // EtcdSnapshot UID; stamped on the S3 object so a retry recognizes its own upload
	envS3Endpoint   = "S3_ENDPOINT"
	envS3Bucket     = "S3_BUCKET"
	envS3Key        = "S3_KEY"
	envS3Region     = "S3_REGION"
	envS3PathStyle  = "S3_FORCE_PATH_STYLE"
	envS3CAFile     = "S3_CA_FILE"                  // PEM bundle trusted on top of the system roots
	envS3Insecure   = "S3_INSECURE_SKIP_TLS_VERIFY" // "true" turns off endpoint certificate checks
	envS3AccessKey  = "AWS_ACCESS_KEY_ID"
	envS3SecretKey  = "AWS_SECRET_ACCESS_KEY"
	envPVCMountPath = "PVC_MOUNT_PATH" // where the destination/source PVC is mounted
	envPVCSubPath   = "PVC_SUBPATH"

	// restore-only.
	envDataDir        = "ETCD_DATA_DIR"
	envMemberName     = "ETCD_MEMBER_NAME"
	envInitialCluster = "ETCD_INITIAL_CLUSTER"
	envInitialToken   = "ETCD_INITIAL_CLUSTER_TOKEN"
	envPeerURLs       = "ETCD_PEER_URLS" // comma-separated
	envEtcdutlPath    = "ETCDUTL_PATH"   // etcdutl to exec; default is the etcd image's
	envToolsDir       = "TOOLS_DEST_DIR" // where install-tools copies the operator binary
)

// defaultEtcdutlPath is etcdutl's location in the upstream etcd image.
const defaultEtcdutlPath = "/usr/local/bin/etcdutl"

// destination captures the resolved snapshot destination / restore source.
type destination struct {
	kind        string // "s3" | "pvc"
	s3Endpoint  string
	s3Bucket    string
	s3Key       string // object-key prefix
	s3Region    string
	s3PathStyle bool
	s3CAFile    string
	s3Insecure  bool
	s3AccessKey string
	s3SecretKey string
	pvcMount    string
	pvcSubPath  string
}

func loadDestination() (destination, error) {
	d := destination{
		kind:        os.Getenv(envDestKind),
		s3Endpoint:  os.Getenv(envS3Endpoint),
		s3Bucket:    os.Getenv(envS3Bucket),
		s3Key:       os.Getenv(envS3Key),
		s3Region:    os.Getenv(envS3Region),
		s3PathStyle: os.Getenv(envS3PathStyle) == "true",
		s3CAFile:    os.Getenv(envS3CAFile),
		s3Insecure:  os.Getenv(envS3Insecure) == "true",
		s3AccessKey: os.Getenv(envS3AccessKey),
		s3SecretKey: os.Getenv(envS3SecretKey),
		pvcMount:    os.Getenv(envPVCMountPath),
		pvcSubPath:  os.Getenv(envPVCSubPath),
	}
	switch d.kind {
	case "s3":
		if d.s3Bucket == "" || d.s3Endpoint == "" {
			return d, fmt.Errorf("s3 destination requires %s and %s", envS3Endpoint, envS3Bucket)
		}
		// The restore init container reads the credentials Secret as
		// optional, so a Secret deleted under a retrying restore leaves these
		// empty rather than failing the container.
		if d.s3AccessKey == "" || d.s3SecretKey == "" {
			return d, fmt.Errorf("s3 destination requires %s and %s; is the Secret named by s3.credentialsSecretRef missing either key?", envS3AccessKey, envS3SecretKey)
		}
	case "pvc":
		if d.pvcMount == "" {
			return d, fmt.Errorf("pvc destination requires %s", envPVCMountPath)
		}
	default:
		return d, fmt.Errorf("unknown %s=%q (want s3|pvc)", envDestKind, d.kind)
	}
	return d, nil
}

// objectKey is the S3 object key: "<key-prefix>/<name>.db" (prefix optional).
func (d destination) objectKey(name string) string {
	file := name + ".db"
	switch {
	case d.s3Key == "":
		return file
	case strings.HasSuffix(d.s3Key, "/"):
		return d.s3Key + file
	default:
		return d.s3Key + "/" + file
	}
}

// uri renders the snapshot location for status/marker.
func (d destination) uri(name string) string {
	if d.kind == "s3" {
		return fmt.Sprintf("s3://%s/%s", d.s3Bucket, d.objectKey(name))
	}
	return "file://" + d.localPath(name)
}

// localPath is the on-disk path for a PVC destination/source.
func (d destination) localPath(name string) string {
	base := d.pvcMount
	if d.pvcSubPath != "" {
		base = base + "/" + d.pvcSubPath
	}
	return base + "/" + name + ".db"
}

// s3RequestChecksumCalculation is the S3 request-checksum policy applied to every
// S3 client the agent builds (s3Client). It has to be set in TWO independent
// places, because the snapshot upload touches two SDK layers that each carry their
// own copy of this knob and do NOT share it:
//
//   - the s3.Client option (s3Client, below) — covers the single-part PutObject
//     the transfer manager issues for a sub-5-MiB body (a small or freshly
//     bootstrapped cluster), plus HeadObject;
//   - the transfer manager's own Uploader.RequestChecksumCalculation
//     (newSnapshotUploader in snapshot.go) — covers the multipart parts the
//     manager issues for any body over its 5-MiB part size, i.e. every snapshot
//     of a non-trivial cluster. manager.NewUploader hardcodes this field to
//     WhenSupported and never reads the client option, so setting only the client
//     option leaves the multipart path broken.
//
// Both sites are load-bearing and MUST agree; deriving them from this one
// constant is what keeps them from drifting. Delete either and the RGW failure
// returns — for the multipart case, invisibly.
//
// Why WhenRequired: since early 2025 aws-sdk-go-v2 defaults to WhenSupported,
// which stamps a CRC32 on every PutObject/UploadPart — over HTTPS that rides as a
// STREAMING-UNSIGNED-PAYLOAD-TRAILER. Ceph RGW (the confirmed case) rejects the
// accompanying header with "InvalidArgument: x-amz-content-sha256 must be
// UNSIGNED-PAYLOAD, STREAMING-AWS4-HMAC-SHA256-PAYLOAD or a valid sha256 value".
// WhenRequired attaches a checksum only when the operation mandates one (none for
// a plain PutObject or UploadPart) and is equally accepted by real AWS S3.
const s3RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired

// s3Client builds an S3 client honoring a custom endpoint, region and
// path-style addressing. Credentials are the location's own keys only: the
// default chain would fall through to a shared profile, container credentials
// or the node's instance role. Used by BOTH the upload (snapshot) and download
// (restore) paths.
func (d destination) s3Client(ctx context.Context) (*s3.Client, error) {
	region := d.s3Region
	if region == "" {
		region = "us-east-1" // many S3-compatible endpoints ignore it but the SDK needs one
	}
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(d.s3AccessKey, d.s3SecretKey, "")),
	}
	httpClient, err := d.s3HTTPClient()
	if err != nil {
		return nil, err
	}
	if httpClient != nil {
		opts = append(opts, awsconfig.WithHTTPClient(httpClient))
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}
	return s3.NewFromConfig(cfg, func(o *s3.Options) {
		if d.s3Endpoint != "" {
			o.BaseEndpoint = aws.String(d.s3Endpoint)
		}
		o.UsePathStyle = d.s3PathStyle
		// One of the two sites that must pin this; see
		// s3RequestChecksumCalculation for the full rationale and
		// newSnapshotUploader for the other. Pinned unconditionally because
		// LoadDefaultConfig would otherwise take it from
		// AWS_REQUEST_CHECKSUM_CALCULATION, and the agent's environment is a closed
		// list built by the controller — nothing can set that var on the Pod.
		o.RequestChecksumCalculation = s3RequestChecksumCalculation
		// ResponseChecksumValidation is deliberately left at the SDK default
		// (WhenSupported): it validates only a checksum the backend actually
		// returns and skips composite (multipart) ones, so it cannot break an
		// S3-compatible backend. It is not an integrity guarantee for restore
		// either — WhenRequired above means the agent stores no checksum, so for
		// objects it wrote there is nothing to validate and the setting is inert.
		// Left alone because there is no reason to change it, not because it
		// protects anything.
	}), nil
}

// caBundleError explains a bundle AppendCertsFromPEM added nothing from: it
// skips a CERTIFICATE block it cannot parse without saying so, and that parse
// error (an EC key with explicit curve parameters, say) is the one to report.
func caBundleError(path string, bundle []byte) error {
	for rest := bundle; ; {
		var blk *pem.Block
		blk, rest = pem.Decode(rest)
		if blk == nil {
			return fmt.Errorf("S3 CA bundle %s holds no PEM certificate", path)
		}
		if blk.Type != "CERTIFICATE" {
			continue
		}
		if _, err := x509.ParseCertificate(blk.Bytes); err != nil {
			return fmt.Errorf("S3 CA bundle %s: parse certificate: %w", path, err)
		}
	}
}

// systemCertPool is the base the S3 CA bundle is added to; a variable so a
// test can stand in for the platform roots.
var systemCertPool = x509.SystemCertPool

// warnings receives what the agent reports without failing; a variable so a
// test can read it.
var warnings io.Writer = os.Stderr

// s3HTTPClient returns the HTTP client for an endpoint that needs its own TLS
// trust, or nil to keep the SDK default. The private CA is added to the system
// roots rather than replacing them, so a bundle holding only the private CA
// still lets the same agent reach a public endpoint.
func (d destination) s3HTTPClient() (*awshttp.BuildableClient, error) {
	if d.s3CAFile == "" && !d.s3Insecure {
		return nil, nil
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if d.s3Insecure {
		tlsCfg.InsecureSkipVerify = true //nolint:gosec // explicit opt-in on the S3 location
		_, _ = fmt.Fprintf(warnings, "warning: %s=true: the certificate of %s is not verified, so whoever can intercept the connection can read the snapshot, or, on restore, serve one etcd bootstraps from\n",
			envS3Insecure, d.s3Endpoint)
	}
	if d.s3CAFile != "" {
		bundle, err := os.ReadFile(d.s3CAFile)
		if err != nil {
			return nil, fmt.Errorf("read S3 CA bundle: %w", err)
		}
		// Falling back to the bundle alone would contradict "in addition to
		// the system roots" and show up as an unrelated x509 error on a
		// public endpoint.
		pool, err := systemCertPool()
		if err != nil {
			return nil, fmt.Errorf("load the system roots to add the S3 CA bundle to: %w", err)
		}
		if !pool.AppendCertsFromPEM(bundle) {
			return nil, caBundleError(d.s3CAFile, bundle)
		}
		tlsCfg.RootCAs = pool
	}
	return awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		tr.TLSClientConfig = tlsCfg
	}), nil
}

// etcdClient dials the cluster with the TLS/auth material the controller
// mounted/passed. Mirrors controllers/etcd_client.go's dial config.
func etcdClient() (*clientv3.Client, error) {
	eps := strings.Split(os.Getenv(envEndpoints), ",")
	if len(eps) == 0 || eps[0] == "" {
		return nil, fmt.Errorf("%s is empty", envEndpoints)
	}
	cfg := clientv3.Config{
		Endpoints:   eps,
		DialTimeout: 10 * time.Second,
		Username:    os.Getenv(envUsername),
		Password:    os.Getenv(envPassword),
	}
	tlsCfg, err := loadTLS()
	if err != nil {
		return nil, err
	}
	if tlsCfg != nil {
		cfg.TLS = tlsCfg
	}
	return clientv3.New(cfg)
}

func loadTLS() (*tls.Config, error) {
	caPath := os.Getenv(envTLSCAPath)
	if caPath == "" {
		return nil, nil // plaintext cluster
	}
	caPEM, err := os.ReadFile(caPath)
	if err != nil {
		return nil, fmt.Errorf("read CA %s: %w", caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("CA %s is not valid PEM", caPath)
	}
	cfg := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	certPath, keyPath := os.Getenv(envTLSCertPath), os.Getenv(envTLSKeyPath)
	if certPath != "" && keyPath != "" {
		cert, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			return nil, fmt.Errorf("load client cert: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}
