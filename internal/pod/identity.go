// Package pod builds and verifies execution objects shared by local Pod backends.
package pod

import (
	"fmt"

	"github.com/wsq2333/milos/internal/execution"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const IdentityAnnotation = "milos.example.io/execution-identity"
const DigestAnnotation = "milos.example.io/definition-digest"

// Ref describes a v1 Pod, including when a typed client omits TypeMeta.
func Ref(name string, uid types.UID) execution.ResourceRef {
	return execution.ResourceRef{APIVersion: "v1", Kind: "Pod", Name: name, UID: uid}
}

// CheckPrimary also runs before auxiliary resources can be created.
func CheckPrimary(key execution.Key, ref execution.ResourceRef) error {
	if ref == (execution.ResourceRef{}) {
		return nil
	}
	// A legacy handle can carry only a UID. Lookup still uses the deterministic name.
	if ref.APIVersion != "v1" || ref.Kind != "Pod" || (ref.Name != "" && ref.Name != key.Name()) {
		return execution.ErrIdentityConflict
	}
	return nil
}

// ValidSpec checks the common Pod contract before backend decorations.
func ValidSpec(spec *corev1.PodSpec, scheduler string) bool {
	return spec != nil && spec.SchedulerName == scheduler && spec.RestartPolicy == corev1.RestartPolicyNever &&
		len(spec.Containers) == 1 && len(spec.InitContainers) == 0 && len(spec.SchedulingGates) == 0
}

func Build(r execution.Request) *corev1.Pod {
	controller, block := true, true
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: r.Key.Name(), Namespace: r.Namespace,
			Labels:          map[string]string{"app.kubernetes.io/managed-by": "milos", "milos.example.io/workflow-uid": string(r.Key.WorkflowUID)},
			Annotations:     map[string]string{IdentityAnnotation: r.Key.Identity(), DigestAnnotation: r.Digest},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: r.OwnerAPIVersion, Kind: "WorkflowRun", Name: r.WorkflowName, UID: r.Key.WorkflowUID, Controller: &controller, BlockOwnerDeletion: &block}},
		},
		Spec: *r.Workload.Pod.DeepCopy(),
	}
}

// Verify refuses adoption across executions, including replacement Pods with the same name.
func Verify(p *corev1.Pod, r execution.Request, h execution.Handle) error {
	owner := metav1.GetControllerOf(p)
	if p.Name != r.Key.Name() || p.Namespace != r.Namespace ||
		p.Annotations[IdentityAnnotation] != r.Key.Identity() || p.Annotations[DigestAnnotation] != r.Digest ||
		owner == nil || owner.UID != r.Key.WorkflowUID || owner.Name != r.WorkflowName || owner.Kind != "WorkflowRun" || owner.APIVersion != r.OwnerAPIVersion ||
		(h.Primary.UID != "" && p.UID != h.Primary.UID) {
		return fmt.Errorf("%w: Pod %s/%s", execution.ErrIdentityConflict, p.Namespace, p.Name)
	}
	return nil
}
