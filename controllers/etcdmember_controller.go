/*
Copyright 2023 Timofey Larkin.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controllers

import (
	"context"
	"crypto/tls"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	lll "github.com/cozystack/etcd-operator/api/v1alpha2"
)

// EtcdMemberReconciler reconciles an EtcdMember object.
type EtcdMemberReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	EtcdClientFactory EtcdClientFactory

	// OperatorImage is the operator's own image; the restore agent runs from
	// it as an initContainer on the bootstrap seed Pod.
	OperatorImage string

	// EtcdImageRepository is the operator-wide default etcd image repository
	// (registry host + path, no tag) used for member Pods whose EtcdCluster
	// does not set spec.image.repository. Empty falls back to the EtcdImage
	// built-in. Set from --etcd-image-repository / ETCD_IMAGE_REPOSITORY; the
	// common use is pointing every cluster at an air-gapped mirror once.
	EtcdImageRepository string
}

//+kubebuilder:rbac:groups=etcd-operator.cozystack.io,resources=etcdmembers,verbs=get;list;watch;update;patch
//+kubebuilder:rbac:groups=etcd-operator.cozystack.io,resources=etcdmembers/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=etcd-operator.cozystack.io,resources=etcdmembers/finalizers,verbs=update
//+kubebuilder:rbac:groups=etcd-operator.cozystack.io,resources=etcdclusters,verbs=get
//+kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;patch;delete
//+kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

func (r *EtcdMemberReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.FromContext(ctx)

	member := &lll.EtcdMember{}
	if err := r.Get(ctx, req.NamespacedName, member); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !member.DeletionTimestamp.IsZero() {
		return r.handleDeletion(ctx, member)
	}

	if !controllerutil.ContainsFinalizer(member, MemberFinalizer) {
		controllerutil.AddFinalizer(member, MemberFinalizer)
		if err := r.Update(ctx, member); err != nil {
			return ctrl.Result{}, err
		}
	}

	// The cluster controller creates this CR before it knows the peer URL
	// it'll register with etcd (apiserver fills GenerateName in the Create
	// response), so Spec.InitialCluster is populated in a follow-up Patch.
	// Until that patch lands, the pod has no valid --initial-cluster flag
	// to start with — wait. Finalizer was added above so deletion mid-flight
	// still triggers MemberRemove cleanup.
	if member.Spec.InitialCluster == "" {
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	// Dormant gate: the cluster controller flips Spec.Dormant=true on the
	// surviving member during a scale-to-zero pause. Delete the Pod (the
	// PVC stays owned by this EtcdMember). When the cluster controller
	// flips Dormant back to false on resume, the next reconcile recreates
	// the Pod against the existing PVC and etcd resumes from its data
	// dir with the same ClusterID and member ID. PVC stays put — no
	// reparenting, no adoption, no cross-resource coordination.
	if member.Spec.Dormant {
		// Capture before clear: ensurePodAbsent mutates
		// member.Status.PodName in-memory. Comparing against the
		// previous in-memory value (which started life as the stored
		// value) tells us whether we need a Status update without an
		// extra apiserver Get round-trip.
		prevPodName := member.Status.PodName
		if err := r.ensurePodAbsent(ctx, member); err != nil {
			log.Error(err, "failed to delete pod for dormant member")
			return ctrl.Result{}, err
		}
		// Persist the cleared PodName + a Paused condition. updateStatus()
		// is for the running flow (reads pod, derives Ready); for dormant
		// we know the answer directly. Idempotent — setMemberCondition
		// short-circuits when the condition already matches.
		changed := prevPodName != ""
		if setMemberCondition(member, lll.MemberReady, metav1.ConditionFalse, "Paused",
			"member is paused (spec.dormant=true); pod deleted, PVC preserved") {
			changed = true
		}
		if changed {
			if err := r.Status().Update(ctx, member); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// Memory-backed pod-loss detection: a tmpfs emptyDir dies with the Pod,
	// so a missing Pod whose UID we previously recorded means the data is
	// permanently lost. Re-creating a fresh Pod here would fail to rejoin
	// the cluster (this member's ID is in raft state but the WAL is empty).
	// Self-delete instead — the finalizer runs MemberRemove against peers
	// (quorum permitting) and the cluster controller's gap-fill creates a
	// replacement EtcdMember with a fresh member ID.
	//
	// If quorum is already lost (e.g. >floor((n-1)/2) memory members lost
	// simultaneously), MemberRemove will fail and the member stays in
	// Terminating until quorum returns. That is the correct outcome for
	// memory-backed clusters: the cluster is dead and the user has to
	// recreate.
	if member.Spec.Storage.Medium == lll.StorageMediumMemory && member.Status.PodUID != "" {
		lost, err := r.memoryMemberPodLost(ctx, member)
		if err != nil {
			return ctrl.Result{}, err
		}
		if lost {
			log.Info("memory-backed member's pod is gone; deleting member for replacement",
				"previousPodUID", member.Status.PodUID)
			if err := r.Delete(ctx, member); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
	}

	// Some Pods can never run again as they are, and nothing else replaces a
	// bare Pod: see podToRecreate. Delete it so the next pass recreates it:
	// PVC-backed resumes with the same member ID, memory-backed takes the
	// pod-loss path above. Not quorum-gated: a whole-cluster reboot lands
	// every member here at once. Ready=False is written before the delete so
	// a failed write leaves the Pod in place as the retry trigger; PodUID
	// stays for the pod-loss gate.
	if pod, msg, err := r.podToRecreate(ctx, member); err != nil {
		return ctrl.Result{}, err
	} else if pod != nil {
		if setMemberCondition(member, lll.MemberReady, metav1.ConditionFalse, "PodReplacing", msg) {
			if err := r.Status().Update(ctx, member); err != nil {
				return ctrl.Result{}, err
			}
		}
		log.Info("deleting pod for recreation", "why", msg, "podUID", pod.UID)
		if err := r.Delete(ctx, pod); err != nil && !errors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	if err := r.ensurePVC(ctx, member); err != nil {
		log.Error(err, "failed to ensure PVC")
		return ctrl.Result{}, err
	}

	if err := r.ensurePod(ctx, member); err != nil {
		log.Error(err, "failed to ensure Pod")
		return ctrl.Result{}, err
	}

	return r.updateStatus(ctx, member)
}

// memoryMemberPodLost reports whether the Pod we previously recorded a
// UID for is gone (NotFound) or has been replaced by a Pod with a
// different UID. A Terminating Pod with the recorded UID still counts as
// present — wait for kubelet GC before declaring loss.
func (r *EtcdMemberReconciler) memoryMemberPodLost(ctx context.Context, member *lll.EtcdMember) (bool, error) {
	pod := &corev1.Pod{}
	err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: member.Name}, pod)
	if errors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return string(pod.UID) != member.Status.PodUID, nil
}

// podInTerminalPhase reports whether the kubelet will never restart the Pod.
func podInTerminalPhase(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

// podToRecreate returns the member's own Pod, with the reason, when the
// kubelet can never get it running as it is, else nil. A Pod already
// terminating (drain, eviction, manual delete) is left to finish.
//
// Two shapes qualify:
//   - a terminal phase, which the kubelet never restarts (a graceful node
//     shutdown leaves etcd Succeeded);
//   - an adopted legacy StatefulSet Pod whose etcd container is not running
//     and whose etcd or init container is stuck in CreateContainerConfigError
//     on an env source buildPod does not emit.
//     Adoption deletes the legacy cluster-state ConfigMap those containers
//     pull env from, so the next start after a reboot fails with RestartCount
//     0 and a non-terminal phase, invisible to both the terminal-phase check
//     and the crash-loop trigger. Recreating from buildPod drops the
//     reference. A stuck sidecar never qualifies on its own: deleting a Pod
//     whose etcd still serves would cost a member, and this branch is not
//     quorum-gated. Only legacy Pods qualify, because buildPod never sets the
//     StatefulSet label: a replacement is recreated at most once, even if a
//     mutating webhook keeps injecting a missing source into it. A source
//     buildPod itself emits is excluded, since a replacement would hit the
//     same error.
func (r *EtcdMemberReconciler) podToRecreate(ctx context.Context, member *lll.EtcdMember) (*corev1.Pod, string, error) {
	pod := &corev1.Pod{}
	err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: member.Name}, pod)
	if errors.IsNotFound(err) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	if !podOwnedBy(pod, member) || pod.DeletionTimestamp != nil {
		return nil, "", nil
	}
	if podInTerminalPhase(pod) {
		return pod, terminalPodMessage(pod), nil
	}
	if pod.Labels[legacyStatefulSetPodLabel] == "" {
		return nil, "", nil
	}
	stuck := containerConfigErrors(pod)
	if len(stuck) == 0 {
		return nil, "", nil
	}
	foreign := foreignEnvSources(pod, r.buildPod(member, false))
	if len(foreign) == 0 {
		return nil, "", nil
	}
	return pod, fmt.Sprintf("adopted pod cannot create container %s (CreateContainerConfigError) and references "+
		"env sources the operator does not manage: %s; deleted for recreation",
		strings.Join(stuck, ", "), strings.Join(foreign, ", ")), nil
}

// legacyStatefulSetPodLabel is set by the StatefulSet controller on every Pod
// it creates, so only Pods adopted from the legacy operator carry it.
const legacyStatefulSetPodLabel = "statefulset.kubernetes.io/pod-name"

// containerConfigErrors names the init containers and the etcd container
// waiting on CreateContainerConfigError, sorted. It returns nil while etcd is
// running, whatever state the other containers are in.
func containerConfigErrors(pod *corev1.Pod) []string {
	var out []string
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != "etcd" {
			continue
		}
		if cs.State.Running != nil {
			return nil
		}
		if w := cs.State.Waiting; w != nil && w.Reason == "CreateContainerConfigError" {
			out = append(out, cs.Name)
		}
	}
	for _, cs := range pod.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil && w.Reason == "CreateContainerConfigError" {
			out = append(out, cs.Name)
		}
	}
	sort.Strings(out)
	return out
}

// foreignEnvSources lists the ConfigMaps and Secrets the live Pod's init and
// main containers pull env from that the desired Pod's do not, sorted.
func foreignEnvSources(live, desired *corev1.Pod) []string {
	want := envSources(desired)
	var out []string
	for src := range envSources(live) {
		if !want[src] {
			out = append(out, src)
		}
	}
	sort.Strings(out)
	return out
}

func envSources(pod *corev1.Pod) map[string]bool {
	srcs := map[string]bool{}
	for _, containers := range [][]corev1.Container{pod.Spec.InitContainers, pod.Spec.Containers} {
		for _, c := range containers {
			for _, ef := range c.EnvFrom {
				if ef.ConfigMapRef != nil {
					srcs["ConfigMap/"+ef.ConfigMapRef.Name] = true
				}
				if ef.SecretRef != nil {
					srcs["Secret/"+ef.SecretRef.Name] = true
				}
			}
			for _, e := range c.Env {
				if e.ValueFrom == nil {
					continue
				}
				if ref := e.ValueFrom.ConfigMapKeyRef; ref != nil {
					srcs["ConfigMap/"+ref.Name] = true
				}
				if ref := e.ValueFrom.SecretKeyRef; ref != nil {
					srcs["Secret/"+ref.Name] = true
				}
			}
		}
	}
	return srcs
}

// terminalPodMessage keeps the phase and reason the Pod died with; the
// replacement Pod's status will not carry them.
func terminalPodMessage(pod *corev1.Pod) string {
	msg := fmt.Sprintf("pod reached terminal phase %s", pod.Status.Phase)
	if pod.Status.Reason != "" {
		msg += " (" + pod.Status.Reason + ")"
	}
	return msg + "; deleted for recreation"
}

// ── Deletion ─────────────────────────────────────────────────────────────

func (r *EtcdMemberReconciler) handleDeletion(ctx context.Context, member *lll.EtcdMember) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(member, MemberFinalizer) {
		return ctrl.Result{}, nil
	}

	log := log.FromContext(ctx)

	clusterDeleting := false
	cluster := &lll.EtcdCluster{}
	err := r.Get(ctx, types.NamespacedName{
		Namespace: member.Namespace,
		Name:      member.Spec.ClusterName,
	}, cluster)
	switch {
	case errors.IsNotFound(err):
		clusterDeleting = true
	case err != nil:
		// Don't silently treat a transient apiserver error as "cluster
		// alive". Propagate so controller-runtime retries with backoff.
		return ctrl.Result{}, fmt.Errorf("get owner EtcdCluster: %w", err)
	case !cluster.DeletionTimestamp.IsZero():
		clusterDeleting = true
	}

	if !clusterDeleting {
		if err := r.removeMemberFromEtcd(ctx, cluster, member); err != nil {
			log.Error(err, "failed to remove member from etcd, will retry")
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
	}

	controllerutil.RemoveFinalizer(member, MemberFinalizer)
	if err := r.Update(ctx, member); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

// removeMemberFromEtcd handles three cases:
//
//  1. status.MemberID is set — call MemberRemove(id) directly.
//  2. status.MemberID is empty (e.g. the pod never finished bootstrapping
//     before the user scaled back down) — list the etcd cluster, find a
//     member matching this name and call MemberRemove on its ID. Etcd may
//     have an entry from MemberAdd even if the pod never started, so we must
//     still clean it up.
//  3. The member is not in etcd's list at all — treat as already gone and
//     return nil so the finalizer can be removed.
func (r *EtcdMemberReconciler) removeMemberFromEtcd(ctx context.Context, cluster *lll.EtcdCluster, member *lll.EtcdMember) error {
	memberList := &lll.EtcdMemberList{}
	if err := r.List(ctx, memberList,
		client.InNamespace(member.Namespace),
		client.MatchingLabels{LabelCluster: member.Spec.ClusterName},
	); err != nil {
		return err
	}

	// Only dial peers that aren't themselves being deleted. Endpoints of
	// a Terminating pod can hang the client until our 10s deadline and
	// don't help us anyway.
	scheme := clusterClientScheme(cluster)
	var endpoints []string
	otherMembers := 0
	for _, m := range filterActiveMembers(memberList.Items) {
		if m.Name == member.Name {
			continue
		}
		otherMembers++
		if m.Status.PodName != "" {
			// Build each peer's endpoint with that peer's OWN Service name:
			// an adopted peer resolves under the legacy headless Service even
			// when `member` (the one being removed) is native, or vice versa.
			endpoints = append(endpoints, clientURL(scheme, m.Name, memberServiceName(&m), member.Namespace))
		}
	}
	if len(endpoints) == 0 {
		if otherMembers > 0 {
			// Other members exist on the CR side but none have a PodName —
			// transient state (controller restart hasn't repopulated status,
			// or pods haven't been created yet). Don't silently skip
			// MemberRemove; return an error so the finalizer requeues.
			return fmt.Errorf("no reachable peers (%d other member(s) have empty PodName); will retry", otherMembers)
		}
		// Genuinely the last member — nothing to remove from.
		return nil
	}

	tlsCfg, err := buildOperatorTLSConfig(ctx, r.Client, cluster)
	if err != nil {
		return fmt.Errorf("build operator TLS config: %w", err)
	}
	user, pass, _, err := resolveEtcdCredentials(ctx, r.Client, cluster)
	if err != nil {
		return fmt.Errorf("resolve etcd credentials: %w", err)
	}
	etcdClient, err := r.EtcdClientFactory(ctx, endpoints, tlsCfg, user, pass)
	if err != nil {
		return err
	}
	defer etcdClient.Close()

	rmCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	id, err := r.resolveMemberID(rmCtx, member, etcdClient)
	if err != nil {
		return err
	}
	if id == 0 {
		// Not found in etcd. Already gone.
		return nil
	}

	_, err = etcdClient.MemberRemove(rmCtx, id)
	return err
}

// resolveMemberID returns the etcd member ID this EtcdMember refers to. If
// status.MemberID was populated we trust it; otherwise we ask etcd to look up
// the member by name. Returns 0 if not found in etcd.
func (r *EtcdMemberReconciler) resolveMemberID(
	ctx context.Context,
	member *lll.EtcdMember,
	c EtcdClusterClient,
) (uint64, error) {
	if member.Status.MemberID != "" {
		id, err := strconv.ParseUint(member.Status.MemberID, 16, 64)
		if err != nil {
			return 0, fmt.Errorf("parse memberID %q: %w", member.Status.MemberID, err)
		}
		return id, nil
	}

	resp, err := c.MemberList(ctx)
	if err != nil {
		return 0, err
	}
	for _, m := range resp.Members {
		if m.Name == member.Name {
			return m.ID, nil
		}
		// Match by peer URL too — etcd may have a member added via MemberAdd
		// whose Name is empty until it joins.
		expected := peerURL(memberPeerScheme(member), member.Name, memberServiceName(member), member.Namespace)
		for _, p := range m.PeerURLs {
			if p == expected {
				return m.ID, nil
			}
		}
	}
	return 0, nil
}

// ── PVC ──────────────────────────────────────────────────────────────────

func (r *EtcdMemberReconciler) ensurePVC(ctx context.Context, member *lll.EtcdMember) error {
	// Memory-backed members keep their data in a tmpfs emptyDir bound to
	// the Pod, not in a PVC. Skip both the create and the ownership check;
	// the Pod's volume source is the only consumer of Spec.Storage in
	// that mode.
	if member.Spec.Storage.Medium == lll.StorageMediumMemory {
		member.Status.PVCName = ""
		return nil
	}

	pvcName := "data-" + member.Name
	pvc := &corev1.PersistentVolumeClaim{}
	err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: pvcName}, pvc)
	if err == nil {
		// The PVC stays owned by this EtcdMember across pause/resume
		// (the cluster controller flips Spec.Dormant rather than
		// deleting the member CR), so ownership never moves. If the
		// PVC's controller-owner doesn't match this member's UID, it
		// belongs to something else and we must refuse — silently
		// inheriting another member's data dir would crashloop the
		// pod when etcd notices a removed memberID in the WAL.
		if !pvcOwnedBy(pvc, member) {
			return fmt.Errorf("PVC %q is owned by a different EtcdMember; awaiting GC before reuse", pvcName)
		}
		member.Status.PVCName = pvcName
		return nil
	}
	if !errors.IsNotFound(err) {
		return err
	}

	// The PVC is operator-created and operator-owned, so it carries the
	// cluster's additionalMetadata like every other child object (backup
	// tooling and cost-allocation selectors target PVCs specifically).
	pvcLabels, pvcAnnotations := applyAdditionalMetadata(
		memberLabels(member.Spec.ClusterName, member.Name), nil, member.Spec.AdditionalMetadata)
	pvc = &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        pvcName,
			Namespace:   member.Namespace,
			Labels:      pvcLabels,
			Annotations: pvcAnnotations,
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: member.Spec.Storage.StorageClassName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: member.Spec.Storage.Size,
				},
			},
		},
	}
	if err := controllerutil.SetControllerReference(member, pvc, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, pvc); err != nil {
		return err
	}
	member.Status.PVCName = pvcName
	return nil
}

// pvcOwnedBy returns true only if the PVC carries an EtcdMember owner
// reference whose UID matches this member — i.e. we created it. PVCs with
// no owner refs, or with owner refs pointing at anything else, are refused.
func pvcOwnedBy(pvc *corev1.PersistentVolumeClaim, member *lll.EtcdMember) bool {
	for _, o := range pvc.OwnerReferences {
		if o.Kind == "EtcdMember" && o.UID == member.UID {
			return true
		}
	}
	return false
}

// podOwnedBy mirrors pvcOwnedBy: true only when the Pod's owner refs
// point at this EtcdMember by UID. Less load-bearing than the PVC
// check (Pod corruption is recoverable; replacing one is cheap), but
// adopting a leftover Pod from a prior cluster generation would leave
// the operator reconciling against a Pod whose spec was written by a
// different controller incarnation. Refuse silent adoption — wait for
// GC and re-create the Pod ourselves.
func podOwnedBy(pod *corev1.Pod, member *lll.EtcdMember) bool {
	for _, o := range pod.OwnerReferences {
		if o.Kind == "EtcdMember" && o.UID == member.UID {
			return true
		}
	}
	return false
}

// ── Pod ──────────────────────────────────────────────────────────────────

func (r *EtcdMemberReconciler) ensurePod(ctx context.Context, member *lll.EtcdMember) error {
	pod := &corev1.Pod{}
	err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: member.Name}, pod)
	if err == nil {
		if !podOwnedBy(pod, member) {
			return fmt.Errorf("Pod %q is owned by a different EtcdMember; awaiting GC before reuse", member.Name)
		}
		member.Status.PodName = pod.Name
		member.Status.PodUID = string(pod.UID)
		if err := r.reconcileRoleLabel(ctx, pod, member); err != nil {
			return err
		}
		return nil
	}
	if !errors.IsNotFound(err) {
		return err
	}

	// Gate Pod creation on referenced TLS Secrets actually existing.
	// Without this check the Pod is created but stays in
	// ContainerCreating with FailedMount until the Secret materializes
	// — a confusing failure mode for users who typo a secret name or
	// haven't created the Secret yet. Returning an error here triggers
	// the standard backoff requeue.
	if err := r.checkTLSSecretsAvailable(ctx, member); err != nil {
		return err
	}

	// A missing/unreadable parent is treated as "not formed": that can only
	// happen before the cluster exists or while it is being deleted, and the
	// member's own MemberID still guards the seed case independently.
	clusterFormed := false
	if cluster, cErr := r.clusterFor(ctx, member); cErr == nil {
		clusterFormed = cluster.Status.ClusterID != ""
	}

	// A restore Secret the init container cannot read would leave the seed in
	// ContainerCreating or CreateContainerConfigError with no deadline.
	if restorePending(member, clusterFormed) && member.Spec.Restore.Source.S3 != nil {
		missing, err := S3LocationSecretsMissing(ctx, r.Client, member.Namespace, member.Spec.Restore.Source.S3)
		if err != nil {
			return err
		}
		if missing != "" {
			return fmt.Errorf("member %q restore source: %s", member.Name, missing)
		}
	}

	// A seed carrying a restore spec needs the operator image for its restore
	// init container. Refuse to create the Pod with an empty image — an
	// unschedulable/empty-image Pod would brick cluster bootstrap with an
	// opaque failure. Erroring here triggers the standard backoff requeue and
	// surfaces a clear reason.
	if restorePending(member, clusterFormed) && r.OperatorImage == "" {
		return fmt.Errorf("member %q requests a restore but the operator image is not configured "+
			"(set --operator-image / OPERATOR_IMAGE); refusing to create a seed Pod with an empty restore image", member.Name)
	}

	pod = r.buildPod(member, clusterFormed)
	if err := controllerutil.SetControllerReference(member, pod, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, pod); err != nil {
		return err
	}
	member.Status.PodName = pod.Name
	member.Status.PodUID = string(pod.UID)
	return nil
}

// checkTLSSecretsAvailable verifies that every TLS Secret referenced by
// this member exists. Returns nil for plaintext clusters or when all
// referenced Secrets are present; returns an error (which propagates to a
// requeue) otherwise.
func (r *EtcdMemberReconciler) checkTLSSecretsAvailable(ctx context.Context, member *lll.EtcdMember) error {
	if member.Spec.TLS == nil {
		return nil
	}
	check := func(name string) error {
		sec := &corev1.Secret{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: name}, sec); err != nil {
			return fmt.Errorf("TLS secret %s/%s: %w", member.Namespace, name, err)
		}
		return nil
	}
	if member.Spec.TLS.ClientServerSecretRef != nil {
		if err := check(member.Spec.TLS.ClientServerSecretRef.Name); err != nil {
			return err
		}
	}
	if member.Spec.TLS.PeerSecretRef != nil {
		if err := check(member.Spec.TLS.PeerSecretRef.Name); err != nil {
			return err
		}
	}
	return nil
}

// reconcileRoleLabel keeps the Pod's role label in sync with the
// member's Status.IsVoter. The cluster controller is the source of
// truth for IsVoter (written from etcd's MemberList); the member
// controller propagates that single bit to the Pod label so the
// per-cluster PodDisruptionBudget's selector — which keys on
// LabelRole=RoleVoter — protects voters and not learners.
//
// Idempotent: returns nil without a Patch when the label already
// matches the desired state.
func (r *EtcdMemberReconciler) reconcileRoleLabel(ctx context.Context, pod *corev1.Pod, member *lll.EtcdMember) error {
	hasLabel := pod.Labels[LabelRole] == RoleVoter
	want := member.Status.IsVoter
	if hasLabel == want {
		return nil
	}
	orig := pod.DeepCopy()
	if pod.Labels == nil {
		pod.Labels = map[string]string{}
	}
	if want {
		pod.Labels[LabelRole] = RoleVoter
	} else {
		delete(pod.Labels, LabelRole)
	}
	return r.Patch(ctx, pod, client.MergeFrom(orig))
}

// ensurePodAbsent is the dormant-state counterpart of ensurePod. It
// deletes the member's Pod if present (PVC stays in place — that's the
// whole point of the pause) and clears Status.PodName. Idempotent: if
// no Pod exists, this is a no-op.
func (r *EtcdMemberReconciler) ensurePodAbsent(ctx context.Context, member *lll.EtcdMember) error {
	pod := &corev1.Pod{}
	err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: member.Name}, pod)
	if errors.IsNotFound(err) {
		member.Status.PodName = ""
		member.Status.PodUID = ""
		return nil
	}
	if err != nil {
		return err
	}
	if pod.DeletionTimestamp.IsZero() {
		if err := r.Delete(ctx, pod); err != nil && !errors.IsNotFound(err) {
			return err
		}
	}
	member.Status.PodName = ""
	member.Status.PodUID = ""
	return nil
}

// containerResources returns the resource requirements for the etcd
// container, with a conservative fall-through default when the user
// hasn't set spec.resources on the cluster. The fall-through (100m
// CPU + 128Mi memory requests, no limits) preserves the operator's
// pre-existing default behaviour for clusters that don't opt into
// per-cluster sizing.
//
// The "user set anything" check is structural deep-equality against
// the zero value rather than just `len(Requests) > 0 || len(Limits) > 0`
// — DynamicResourceAllocation's Claims field is the third axis of
// ResourceRequirements and would otherwise be silently swallowed by
// the default fall-through.
func containerResources(member *lll.EtcdMember) corev1.ResourceRequirements {
	if !equality.Semantic.DeepEqual(member.Spec.Resources, corev1.ResourceRequirements{}) {
		return *member.Spec.Resources.DeepCopy()
	}
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("128Mi"),
		},
	}
}

// optionFlags renders the member's typed tuning options (mirrored from
// EtcdCluster.spec.options) as etcd command-line flags. Unset fields emit
// nothing, leaving etcd's built-in defaults in force.
func optionFlags(o *lll.EtcdOptions) []string {
	if o == nil {
		return nil
	}
	var flags []string
	if o.QuotaBackendBytes != nil {
		flags = append(flags, fmt.Sprintf("--quota-backend-bytes=%d", *o.QuotaBackendBytes))
	}
	if o.AutoCompactionMode != "" {
		flags = append(flags, "--auto-compaction-mode="+string(o.AutoCompactionMode))
	}
	if o.AutoCompactionRetention != "" {
		flags = append(flags, "--auto-compaction-retention="+o.AutoCompactionRetention)
	}
	if o.SnapshotCount != nil {
		flags = append(flags, fmt.Sprintf("--snapshot-count=%d", *o.SnapshotCount))
	}
	return flags
}

// restorePending reports whether the seed still has to populate its data dir
// from spec.restore. It reads the phase signals --initial-cluster-state does:
// once the member has been seen in etcd's member list or the cluster has
// latched a clusterID, an empty data dir is data loss rather than a pending
// bootstrap, and restoring a snapshot into it would fork the cluster. Past
// that point the restore's Secrets may be gone, so a recreated seed Pod must
// not reference them.
func restorePending(member *lll.EtcdMember, clusterFormed bool) bool {
	return member.Spec.Restore != nil && member.Status.MemberID == "" && !clusterFormed
}

// buildPod renders a member's Pod. clusterFormed reports whether the parent
// cluster has latched status.clusterID; see the --initial-cluster-state
// derivation below for why it is a parameter rather than read from the member.
func (r *EtcdMemberReconciler) buildPod(member *lll.EtcdMember, clusterFormed bool) *corev1.Pod {
	// --initial-cluster-state=new is a bootstrap instruction, not a property of
	// the seed. etcd honours it only on an empty data dir, so emitting it for
	// life means a seed that comes back with an *empty* dir (re-provisioned
	// volume, blank PV restore) silently forms a fresh one-member cluster on
	// its frozen self-only --initial-cluster and reports healthy — invisible to
	// self-heal, which needs a not-ready container. =existing fails loudly
	// instead, which is recoverable.
	//
	// Three conditions, and the first is a hard gate rather than a phase
	// signal: only the seed may ever be told to bootstrap. Keep it even though
	// the phase signals usually imply it — clusterFormed falls back to false
	// when the parent cluster cannot be read, and a scale-up member's MemberID
	// is empty until its Pod is Ready, so without spec.bootstrap a transient
	// Get failure would hand a scale-up member =new.
	//
	// The other two are the phase signals: the member has never been seen in
	// etcd's member list, and the cluster has not latched a clusterID. Either
	// one being set proves the cluster formed, which makes an empty data dir
	// data loss rather than a pending bootstrap.
	clusterState := "existing"
	if member.Spec.Bootstrap && member.Status.MemberID == "" && !clusterFormed {
		clusterState = "new"
	}

	clientScheme := memberClientScheme(member)
	peerScheme := memberPeerScheme(member)
	clientTLS := clientScheme == "https"
	peerTLS := peerScheme == "https"
	clientMTLS := clientTLS && member.Spec.TLS != nil && member.Spec.TLS.ClientMTLS

	pAddr := peerURL(peerScheme, member.Name, memberServiceName(member), member.Namespace)
	cAddr := clientURL(clientScheme, member.Name, memberServiceName(member), member.Namespace)

	// Data volume source: tmpfs emptyDir for memory-backed members,
	// PVC otherwise. SizeLimit on the emptyDir caps tmpfs allocation;
	// note that without a container memory limit covering it, tmpfs
	// writes still count against node-level memory rather than the
	// pod's cgroup — production memory clusters should also set
	// resources.limits.memory (tracked in
	// https://github.com/cozystack/etcd-operator/issues/16).
	var dataVolumeSource corev1.VolumeSource
	if member.Spec.Storage.Medium == lll.StorageMediumMemory {
		size := member.Spec.Storage.Size
		dataVolumeSource = corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{
				Medium:    corev1.StorageMediumMemory,
				SizeLimit: &size,
			},
		}
	} else {
		dataVolumeSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: "data-" + member.Name,
			},
		}
	}

	labels := memberLabels(member.Spec.ClusterName, member.Name)
	if member.Status.IsVoter {
		// The per-cluster PodDisruptionBudget selects on this label; the
		// cluster controller's reconcilePDB only counts members with
		// Status.IsVoter=true, so labelling at create time keeps the PDB
		// and Pod state consistent in one reconcile rather than two.
		labels[LabelRole] = RoleVoter
	}
	labels, annotations := applyAdditionalMetadata(labels, nil, member.Spec.AdditionalMetadata)
	// podToRecreate treats this label as proof of an adopted legacy Pod.
	delete(labels, legacyStatefulSetPodLabel)

	// Data dir defaults to the volume root; adopted legacy members carry an
	// AnnDataDirSubPath annotation (e.g. "default.etcd") so a replacement
	// Pod resumes from the existing data dir instead of bootstrapping an
	// empty one. memberDataDir validates the annotation and fails closed.
	dataDir := memberDataDir(member)

	cmd := []string{
		"etcd",
		"--name=" + member.Name,
		"--data-dir=" + dataDir,
		"--listen-peer-urls=" + peerScheme + "://0.0.0.0:2380",
		"--listen-client-urls=" + clientScheme + "://0.0.0.0:2379",
		"--advertise-client-urls=" + cAddr,
		"--initial-advertise-peer-urls=" + pAddr,
		"--initial-cluster=" + member.Spec.InitialCluster,
		"--initial-cluster-token=" + member.Spec.ClusterToken,
		"--initial-cluster-state=" + clusterState,
		// Plaintext metrics + /health listener on a separate port,
		// bound to 0.0.0.0 so kubelet HTTPGet probes (which dial the
		// Pod IP, not loopback) and Prometheus-style scrapers can both
		// reach it. Always on, regardless of TLS — Prometheus
		// integrations like cozystack's VMPodScrape target the named
		// "metrics" container port unconditionally.
		"--listen-metrics-urls=http://0.0.0.0:2381",
	}
	cmd = append(cmd, optionFlags(member.Spec.Options)...)

	volumes := []corev1.Volume{{Name: "data", VolumeSource: dataVolumeSource}}
	mounts := []corev1.VolumeMount{{Name: "data", MountPath: "/var/lib/etcd"}}

	if clientTLS {
		cmd = append(cmd,
			"--cert-file=/etc/etcd/tls/client/tls.crt",
			"--key-file=/etc/etcd/tls/client/tls.key",
		)
		if clientMTLS {
			cmd = append(cmd,
				"--client-cert-auth=true",
				"--trusted-ca-file=/etc/etcd/tls/client/ca.crt",
			)
		}
		volumes = append(volumes, corev1.Volume{
			Name: "tls-client",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: member.Spec.TLS.ClientServerSecretRef.Name,
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: "tls-client", MountPath: "/etc/etcd/tls/client", ReadOnly: true,
		})
	}
	switch {
	case member.Spec.TLS != nil && member.Spec.TLS.PeerAutoTLS:
		// INSECURE legacy-compat peer mode: etcd generates a self-signed peer
		// cert per member with no shared CA, so peer is encrypted but NOT
		// authenticated and there is nothing to mount. Only reached for
		// clusters adopted from a --peer-auto-tls legacy cluster: the cluster
		// controller derives this from the reserved AnnPeerAutoTLS annotation
		// etcd-migrate stamps (see AnnPeerAutoTLS).
		cmd = append(cmd, "--peer-auto-tls")
	case peerTLS:
		cmd = append(cmd,
			"--peer-cert-file=/etc/etcd/tls/peer/tls.crt",
			"--peer-key-file=/etc/etcd/tls/peer/tls.key",
			"--peer-trusted-ca-file=/etc/etcd/tls/peer/ca.crt",
			"--peer-client-cert-auth=true",
		)
		volumes = append(volumes, corev1.Volume{
			Name: "tls-peer",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{
					SecretName: member.Spec.TLS.PeerSecretRef.Name,
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: "tls-peer", MountPath: "/etc/etcd/tls/peer", ReadOnly: true,
		})
	}

	etcdImage := resolveEtcdImage(member, r.EtcdImageRepository)

	// Restore initContainers: while the seed still bootstraps, populate the
	// data dir from the snapshot before etcd starts. The agent no-ops if the
	// data dir is already initialized, so it's safe across Pod restarts.
	var initContainers []corev1.Container
	if restorePending(member, clusterFormed) {
		ics, extraVols := restoreInitContainers(member, pAddr, r.OperatorImage, etcdImage)
		initContainers = append(initContainers, ics...)
		volumes = append(volumes, extraVols...)
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        member.Name,
			Namespace:   member.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			Hostname:                  member.Name,
			Subdomain:                 memberServiceName(member),
			Affinity:                  member.Spec.Affinity,
			TopologySpreadConstraints: member.Spec.TopologySpreadConstraints,
			Tolerations:               member.Spec.Tolerations,
			ImagePullSecrets:          member.Spec.ImagePullSecrets,
			InitContainers:            initContainers,
			// etcd and the restore agent never call the Kubernetes API, so
			// don't mount a ServiceAccount token into the member Pod (matches
			// the snapshot Job's stance and trims needless attack surface).
			AutomountServiceAccountToken: ptrBool(false),
			SecurityContext: &corev1.PodSecurityContext{
				RunAsNonRoot: ptrBool(true),
				RunAsUser:    ptrInt64(65532),
				RunAsGroup:   ptrInt64(65532),
				FSGroup:      ptrInt64(65532),
				SeccompProfile: &corev1.SeccompProfile{
					Type: corev1.SeccompProfileTypeRuntimeDefault,
				},
			},
			Containers: []corev1.Container{{
				Name:  "etcd",
				Image: etcdImage,
				SecurityContext: &corev1.SecurityContext{
					AllowPrivilegeEscalation: ptrBool(false),
					Capabilities: &corev1.Capabilities{
						Drop: []corev1.Capability{"ALL"},
					},
				},
				Command: cmd,
				Ports: []corev1.ContainerPort{
					{Name: "client", ContainerPort: 2379},
					{Name: "peer", ContainerPort: 2380},
					{Name: "metrics", ContainerPort: 2381},
				},
				VolumeMounts: mounts,
				Resources:    containerResources(member),
				// Liveness MUST NOT require quorum. /health returns non-200
				// on a member that can't reach peers — if we put HTTPGet on
				// /health here, a transient partition cascade-kills every
				// pod and turns a 30s blip into a permanent outage that
				// needs a snapshot restore. TCP on the peer port (2380) is
				// the canonical "etcd process alive" check; quorum-aware
				// signalling stays in the readiness probe.
				LivenessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						TCPSocket: &corev1.TCPSocketAction{
							Port: intstr.FromInt(2380),
						},
					},
					InitialDelaySeconds: 15,
					PeriodSeconds:       10,
					FailureThreshold:    3,
				},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler: corev1.ProbeHandler{
						HTTPGet: &corev1.HTTPGetAction{
							Path: "/health",
							Port: intstr.FromInt(2381),
						},
					},
					InitialDelaySeconds: 5,
					PeriodSeconds:       5,
					FailureThreshold:    3,
				},
			}},
			Volumes: volumes,
		},
	}
}

const restoreSrcMountPath = "/restore/src"

// restore-tools carries the operator binary from install-tools to the restore
// container, which runs the etcd image (for its version-matched etcdutl).
const (
	restoreToolsVolumeName = "restore-tools"
	restoreToolsMountPath  = "/tools"
)

// restoreInitContainers builds the ordered initContainers that restore the data
// dir before etcd starts. The rebuild runs a version-matched etcdutl by running
// the agent from the target etcd image; that image can't copy etcdutl out, so
// install-tools first stages the operator binary onto a shared volume for the
// restore container to exec. peerAddr is this member's peer URL, fed (with
// member name / initial-cluster / token) to etcdutl so the restored data matches
// the identity the etcd container runs with. For an S3 source the object key is
// exact (not a prefix); for a PVC source the volume is mounted read-only and
// PVC_SUBPATH points to the snapshot file.
func restoreInitContainers(member *lll.EtcdMember, peerAddr, operatorImage, etcdImage string) ([]corev1.Container, []corev1.Volume) {
	src := member.Spec.Restore.Source
	env := []corev1.EnvVar{
		{Name: "ETCD_DATA_DIR", Value: "/var/lib/etcd"},
		{Name: "ETCD_MEMBER_NAME", Value: member.Name},
		{Name: "ETCD_INITIAL_CLUSTER", Value: member.Spec.InitialCluster},
		{Name: "ETCD_INITIAL_CLUSTER_TOKEN", Value: member.Spec.ClusterToken},
		{Name: "ETCD_PEER_URLS", Value: peerAddr},
	}
	mounts := []corev1.VolumeMount{
		{Name: "data", MountPath: "/var/lib/etcd"},
		{Name: restoreToolsVolumeName, MountPath: restoreToolsMountPath, ReadOnly: true},
	}
	vols := []corev1.Volume{{
		Name:         restoreToolsVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}}

	switch {
	case src.S3 != nil:
		s3Env, s3Vols, s3Mounts := S3LocationPodConfig(src.S3)
		// The Pod that ran the restore keeps these references for life, and the
		// kubelet re-runs init containers when it recreates the sandbox (node
		// reboot). The agent skips an initialized data dir before it reads
		// them, so optional lets the restore's Secrets go once it is done;
		// before bootstrap ensurePod refuses to create the Pod without them.
		markSecretRefsOptional(s3Env, s3Vols)
		env = append(env, s3Env...)
		vols = append(vols, s3Vols...)
		mounts = append(mounts, s3Mounts...)
	case src.PVC != nil:
		env = append(env,
			corev1.EnvVar{Name: "SNAPSHOT_DEST_KIND", Value: "pvc"},
			corev1.EnvVar{Name: "PVC_MOUNT_PATH", Value: restoreSrcMountPath},
			corev1.EnvVar{Name: "PVC_SUBPATH", Value: src.PVC.SubPath},
		)
		vols = append(vols, corev1.Volume{
			Name: "restore-src",
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: src.PVC.ClaimName,
				ReadOnly:  true,
			}},
		})
		mounts = append(mounts, corev1.VolumeMount{Name: "restore-src", MountPath: restoreSrcMountPath, ReadOnly: true})
	}

	// A fresh SecurityContext per container — not one pointer shared by both —
	// so a later edit to one can't silently mutate the other.
	restrictedSecurityContext := func() *corev1.SecurityContext {
		return &corev1.SecurityContext{
			AllowPrivilegeEscalation: ptrBool(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
		}
	}

	installTools := corev1.Container{
		Name:            "install-tools",
		Image:           operatorImage,
		Command:         []string{"/manager", "install-tools"},
		Env:             []corev1.EnvVar{{Name: "TOOLS_DEST_DIR", Value: restoreToolsMountPath}},
		SecurityContext: restrictedSecurityContext(),
		VolumeMounts: []corev1.VolumeMount{
			{Name: restoreToolsVolumeName, MountPath: restoreToolsMountPath},
		},
		Resources: restoreAgentResources(),
	}

	restore := corev1.Container{
		Name:            "restore",
		Image:           etcdImage,
		Command:         []string{restoreToolsMountPath + "/manager", "restore-agent"},
		Env:             env,
		SecurityContext: restrictedSecurityContext(),
		VolumeMounts:    mounts,
		Resources:       restoreAgentResources(),
	}

	return []corev1.Container{installTools, restore}, vols
}

// dataLossRestartThreshold is how many times the etcd container must have
// restarted before we treat a non-bootstrap member as unrecoverable and
// replace it. High enough to ride out transient join churn and slow restores;
// CrashLoopBackOff caps its backoff at 5m, so this many restarts means a
// member that has been unable to start for several minutes.
const dataLossRestartThreshold = 5

// etcdContainerStuck reports whether the pod's etcd container is persistently
// failing to start: not ready and restarted at least dataLossRestartThreshold
// times, excluding OOMKilled (a resource problem that re-creating the member
// would not fix). This is the signature of an unrecoverable member — most
// commonly a data dir lost while the cluster membership moved on, so the
// member's frozen --initial-cluster no longer matches the live cluster and
// etcd refuses to boot ("error validating peerURLs ... member count is
// unequal"). etcd ignores --initial-cluster for an initialised data dir, so a
// healthy member that merely restarts is unaffected.
//
// A Pod already being deleted (DeletionTimestamp set — manual restart, node
// drain, eviction) is never "stuck": its containers are terminating on the way
// to a clean reschedule, and treating that window as unrecoverable would
// trigger a needless member replacement. OOMKilled is excluded whether it is
// the last termination or the current one — a just-OOMKilled container sits in
// State.Terminated before it transitions to Waiting/CrashLoopBackOff.
func etcdContainerStuck(pod *corev1.Pod) bool {
	if pod.DeletionTimestamp != nil {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != "etcd" {
			continue
		}
		if cs.Ready || cs.RestartCount < dataLossRestartThreshold {
			return false
		}
		if t := cs.State.Terminated; t != nil && t.Reason == "OOMKilled" {
			return false
		}
		if t := cs.LastTerminationState.Terminated; t != nil && t.Reason == "OOMKilled" {
			return false
		}
		return true
	}
	return false
}

// clusterHasQuorumWithout reports whether the member's cluster still has quorum
// among its OTHER members — i.e. losing this one is a minority failure, so
// replacing it cannot break the cluster. Used to gate self-heal: we never
// delete a member during a cluster-wide outage (where many members crash at
// once), only an isolated stuck member backed by a healthy majority.
//
// ReadyMembers is the cluster controller's count and can lag: a member that has
// just started crash-looping may still be counted ready until that controller
// reconciles. So if THIS member's own status still records it as ready, subtract
// it — otherwise a second concurrent failure could read a stale-high count, pass
// the gate, and let one member be deleted when quorum is in fact already gone.
func (r *EtcdMemberReconciler) clusterHasQuorumWithout(ctx context.Context, member *lll.EtcdMember) bool {
	cluster, err := r.clusterFor(ctx, member)
	if err != nil {
		return false
	}
	desired := 0
	if cluster.Status.Observed != nil {
		desired = int(cluster.Status.Observed.Replicas)
	}
	if desired == 0 && cluster.Spec.Replicas != nil {
		desired = int(*cluster.Spec.Replicas)
	}
	if desired == 0 {
		return false
	}
	readyOthers := int(cluster.Status.ReadyMembers)
	for _, cond := range member.Status.Conditions {
		if cond.Type == lll.MemberReady && cond.Status == metav1.ConditionTrue {
			readyOthers--
			break
		}
	}
	return readyOthers >= desired/2+1
}

// ── Status ───────────────────────────────────────────────────────────────

func (r *EtcdMemberReconciler) updateStatus(ctx context.Context, member *lll.EtcdMember) (ctrl.Result, error) {
	log := log.FromContext(ctx)
	pod := &corev1.Pod{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: member.Name}, pod); err != nil {
		if errors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	changed := false
	if member.Status.PodName != pod.Name {
		member.Status.PodName = pod.Name
		changed = true
	}
	if member.Status.PodUID != string(pod.UID) {
		member.Status.PodUID = string(pod.UID)
		changed = true
	}
	// Memory-backed members have no PVC; leave Status.PVCName empty.
	if member.Spec.Storage.Medium != lll.StorageMediumMemory {
		wantPVC := "data-" + member.Name
		if member.Status.PVCName != wantPVC {
			member.Status.PVCName = wantPVC
			changed = true
		}
	}

	// /scale fields: Replicas reflects "Pod exists" (1) or not (0).
	// Selector matches this member's single Pod. Read only by
	// scale-resolving disruption budgets; not user-facing.
	if member.Status.Replicas != 1 {
		member.Status.Replicas = 1
		changed = true
	}
	wantSelector := fmt.Sprintf("%s=%s,app.kubernetes.io/component=%s", LabelCluster, member.Spec.ClusterName, member.Name)
	if member.Status.Selector != wantSelector {
		member.Status.Selector = wantSelector
		changed = true
	}

	podReady := false
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			podReady = true
			break
		}
	}

	// ready tracks whether this reconcile settled on MemberReady=True; only
	// then do we bother observing the running etcd version (below).
	ready := false

	switch {
	case !podReady:
		// Self-heal: etcd that can never start (classically a stale frozen
		// --initial-cluster: "member count is unequal") crash-loops forever.
		// Delete the CR — the finalizer MemberRemoves it and the cluster
		// controller gap-fills a replacement. Quorum-gated so a cluster-wide
		// outage never cascades into mass deletion. Covers memory members
		// too: the pod-loss check needs the Pod gone, but a wedged member's
		// Pod stays alive under the same UID.
		//
		// Covers the bootstrap seed too. Only the bootstrap *window* needs
		// protecting, and the quorum gate already does it: ReadyMembers stays 0
		// until clusterID latches, so nothing passes at any replica count (which
		// also permanently protects a 1-replica cluster's only member). Gating
		// on spec.bootstrap instead made the exemption outlive the window and
		// stranded corrupt seeds forever. Phase, not identity.
		if etcdContainerStuck(pod) &&
			r.clusterHasQuorumWithout(ctx, member) {
			log.Info("etcd member is persistently crash-looping while the rest of the cluster is healthy; deleting it for replacement",
				"restartThreshold", dataLossRestartThreshold)
			if err := r.Delete(ctx, member); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{}, nil
		}
		if setMemberCondition(member, lll.MemberReady, metav1.ConditionFalse, "PodNotReady",
			fmt.Sprintf("pod phase: %s", pod.Status.Phase)) {
			changed = true
		}
	case member.Status.MemberID == "":
		// Pod ready but we haven't matched it to an etcd member yet.
		// Try once, but don't claim Ready=True until we have the ID — the
		// finalizer needs it to perform a clean MemberRemove on scale-down.
		if id, err := r.discoverMemberID(ctx, member); err == nil {
			member.Status.MemberID = fmt.Sprintf("%016x", id)
			changed = true
			ready = true
			if setMemberCondition(member, lll.MemberReady, metav1.ConditionTrue, "PodReady",
				"etcd member is ready") {
				changed = true
			}
		} else {
			if setMemberCondition(member, lll.MemberReady, metav1.ConditionFalse, "DiscoveringMemberID",
				fmt.Sprintf("waiting for memberID: %v", err)) {
				changed = true
			}
		}
	default:
		ready = true
		if setMemberCondition(member, lll.MemberReady, metav1.ConditionTrue, "PodReady",
			"etcd member is ready") {
			changed = true
		}
	}

	// Observe the running etcd version once the member is Ready and record it
	// in status, plus surface a VersionDrifted condition when what etcd
	// actually runs diverges from the intended spec.version. Observation is
	// best-effort (observeVersion never errors); the drift condition is
	// informational — the operator does not act on it.
	if ready {
		if v := r.observeVersion(ctx, member); v != member.Status.Version {
			member.Status.Version = v
			changed = true
		}
		// Only evaluate drift once we know BOTH sides: the observed running
		// version and a non-empty intended spec.version. spec.version is
		// propagated from cluster.Status.Observed.Version for scale-up members,
		// which is transiently "" before the first latch — treat unknown intent
		// as "no drift" rather than flagging a spurious mismatch.
		if member.Status.Version != "" && member.Spec.Version != "" {
			condStatus := metav1.ConditionFalse
			reason := "VersionMatched"
			msg := fmt.Sprintf("running etcd version %q matches intended spec.version", member.Status.Version)
			if member.Status.Version != member.Spec.Version {
				condStatus = metav1.ConditionTrue
				reason = "VersionMismatch"
				msg = fmt.Sprintf("running etcd version %q does not match intended spec.version %q",
					member.Status.Version, member.Spec.Version)
				log.Info("etcd member version drift detected",
					"running", member.Status.Version, "intended", member.Spec.Version)
			}
			if setMemberCondition(member, lll.MemberVersionDrifted, condStatus, reason, msg) {
				changed = true
			}
		}
	}

	if changed {
		if err := r.Status().Update(ctx, member); err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

// clusterFor fetches the EtcdMember's parent EtcdCluster. The member controller
// needs it to build the operator-side dial config: TLS material
// (buildOperatorTLSConfig) and auth credentials (resolveEtcdCredentials, which
// reads cluster.status.authEnabled).
func (r *EtcdMemberReconciler) clusterFor(ctx context.Context, member *lll.EtcdMember) (*lll.EtcdCluster, error) {
	cluster := &lll.EtcdCluster{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: member.Namespace, Name: member.Spec.ClusterName}, cluster); err != nil {
		return nil, fmt.Errorf("fetch parent cluster %s/%s: %w", member.Namespace, member.Spec.ClusterName, err)
	}
	return cluster, nil
}

// discoverMemberID asks etcd for this member's ID. It prefers asking peers
// rather than the member's own pod: if this member is crashlooping (PVC
// corruption, OOM, etc.) its own etcd never responds, but the rest of the
// cluster knows perfectly well what its ID is. Falling back to self last
// keeps single-node bootstrap working.
//
// Peers are filtered to ones already observed Ready (i.e. voters in etcd
// terms). Including a still-learner peer in the endpoint list lets
// clientv3 balance MemberList to it and get back "rpc not supported for
// learner"; with a 5s context budget and connect-retries, that can wedge
// the discovery even when a voter peer is also present.
func (r *EtcdMemberReconciler) discoverMemberID(ctx context.Context, member *lll.EtcdMember) (uint64, error) {
	memberList := &lll.EtcdMemberList{}
	if err := r.List(ctx, memberList,
		client.InNamespace(member.Namespace),
		client.MatchingLabels{LabelCluster: member.Spec.ClusterName},
	); err != nil {
		return 0, err
	}

	scheme := memberClientScheme(member)
	var endpoints []string
	for _, m := range filterActiveMembers(memberList.Items) {
		if m.Name == member.Name {
			continue
		}
		if m.Status.PodName == "" {
			continue
		}
		if !m.Status.IsVoter {
			// Learners reject MemberList with "rpc not supported for
			// learner"; routing through them would just consume our
			// context budget.
			continue
		}
		// Each peer's endpoint uses that peer's own Service name (adopted
		// peers resolve under the legacy headless Service); self below uses
		// this member's.
		endpoints = append(endpoints, clientURL(scheme, m.Name, memberServiceName(&m), member.Namespace))
	}
	// Self is a *fallback*, not an always-on endpoint: dial our own etcd
	// only when no voter peer is available (single-node bootstrap, or no
	// other voter Ready yet). When this member is itself a still-learner
	// being discovered, appending self alongside a voter lets clientv3's
	// balancer round-robin MemberList onto our own etcd, which rejects it
	// with "rpc not supported for learner" — wedging discovery even though
	// a voter was in the list. Mirrors memberEndpoints' voter-or-fallback.
	if len(endpoints) == 0 {
		endpoints = append(endpoints, clientURL(scheme, member.Name, memberServiceName(member), member.Namespace))
	}

	tlsCfg, user, pass, err := r.etcdDialConfig(ctx, member)
	if err != nil {
		return 0, err
	}
	c, err := r.EtcdClientFactory(ctx, endpoints, tlsCfg, user, pass)
	if err != nil {
		return 0, err
	}
	defer c.Close()

	listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := c.MemberList(listCtx)
	if err != nil {
		return 0, err
	}
	expectedPeer := peerURL(memberPeerScheme(member), member.Name, memberServiceName(member), member.Namespace)
	for _, m := range resp.Members {
		if m.Name == member.Name {
			return m.ID, nil
		}
		// Window between MemberAddAsLearner and the new etcd reporting its
		// name: peer URL is the only stable identifier we have.
		for _, p := range m.PeerURLs {
			if p == expectedPeer {
				return m.ID, nil
			}
		}
	}
	return 0, fmt.Errorf("member %q not found in etcd member list", member.Name)
}

// etcdDialConfig builds the operator-side dial config for reaching this
// member's etcd cluster: the TLS config and the auth credentials. Only TLS
// clusters need the parent EtcdCluster fetched: auth requires client TLS
// (CEL-enforced), which is propagated to member.Spec.TLS.ClientServerSecretRef,
// so a member with no client TLS can never have auth enabled — its dial is
// plaintext and anonymous. When TLS is set we fetch the cluster once and
// derive both the TLS config and the credentials from it (after auth is
// enabled the peers we dial reject anonymous access). Returns (nil, "", "")
// for plaintext, anonymous clusters.
func (r *EtcdMemberReconciler) etcdDialConfig(ctx context.Context, member *lll.EtcdMember) (*tls.Config, string, string, error) {
	if member.Spec.TLS == nil || member.Spec.TLS.ClientServerSecretRef == nil {
		return nil, "", "", nil
	}
	cluster, err := r.clusterFor(ctx, member)
	if err != nil {
		return nil, "", "", err
	}
	tlsCfg, err := buildOperatorTLSConfig(ctx, r.Client, cluster)
	if err != nil {
		return nil, "", "", err
	}
	user, pass, _, err := resolveEtcdCredentials(ctx, r.Client, cluster)
	if err != nil {
		return nil, "", "", err
	}
	return tlsCfg, user, pass, nil
}

// observeVersion reads the etcd version this member is actually running from
// its own etcd endpoint (the Maintenance Status API, StatusResponse.Version)
// and returns it. Best-effort: on any dial/RPC failure it logs and returns the
// member's previous status.Version unchanged, so version observation never
// fails the reconcile or affects readiness — Ready stays driven purely by Pod
// readiness and MemberID discovery. The dial targets this member's own client
// URL (Status is per-endpoint, so it reports this member's version, not a
// peer's).
func (r *EtcdMemberReconciler) observeVersion(ctx context.Context, member *lll.EtcdMember) string {
	log := log.FromContext(ctx)
	prev := member.Status.Version

	self := clientURL(memberClientScheme(member), member.Name, memberServiceName(member), member.Namespace)

	tlsCfg, user, pass, err := r.etcdDialConfig(ctx, member)
	if err != nil {
		log.V(1).Info("skipping version observation: cannot build dial config", "error", err)
		return prev
	}
	c, err := r.EtcdClientFactory(ctx, []string{self}, tlsCfg, user, pass)
	if err != nil {
		log.V(1).Info("skipping version observation: cannot dial etcd", "error", err)
		return prev
	}
	defer c.Close()

	statusCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := c.Status(statusCtx, self)
	if err != nil {
		log.V(1).Info("skipping version observation: Status RPC failed", "error", err)
		return prev
	}
	return resp.Version
}

// ── Manager wiring ───────────────────────────────────────────────────────

func (r *EtcdMemberReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.EtcdClientFactory == nil {
		r.EtcdClientFactory = DefaultEtcdClientFactory
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&lll.EtcdMember{}).
		Owns(&corev1.Pod{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Complete(r)
}

func markSecretRefsOptional(env []corev1.EnvVar, vols []corev1.Volume) {
	for i := range env {
		if vf := env[i].ValueFrom; vf != nil && vf.SecretKeyRef != nil {
			vf.SecretKeyRef.Optional = ptrBool(true)
		}
	}
	for i := range vols {
		if vols[i].Secret != nil {
			vols[i].Secret.Optional = ptrBool(true)
		}
	}
}
