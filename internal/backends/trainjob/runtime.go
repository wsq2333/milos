// Package trainjob integrates local Kubeflow Trainer without linking its controllers.
package trainjob

import (
	"context"
	"fmt"
	"strings"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/execution"
	"github.com/wsq2333/milos/internal/resources"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	u "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/openapi3"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	GVK        = schema.GroupVersionKind{Group: "trainer.kubeflow.org", Version: "v1alpha1", Kind: "TrainJob"}
	RuntimeGVK = GVK.GroupVersion().WithKind("TrainingRuntime")
	JobSetGVK  = schema.GroupVersionKind{Group: "jobset.x-k8s.io", Version: "v1alpha2", Kind: "JobSet"}
)

const CompilerVersion = "torch-ddp-v1"

type Backend struct {
	Client      client.Client
	Reader      client.Reader
	RuntimeName string
	MaxGPUs     int64
}

// CheckSchemas uses standard discovery permissions only when Trainer is enabled.
func CheckSchemas(root openapi3.Root) error {
	for gvk, paths := range map[schema.GroupVersionKind][]string{
		GVK:        {"spec.runtimeRef", "spec.labels", "spec.trainer.resourcesPerNode", "spec.trainer.numNodes", "spec.trainer.numProcPerNode", "spec.podTemplateOverrides", "status.conditions"},
		RuntimeGVK: {"spec.mlPolicy.torch", "spec.template.spec.replicatedJobs"},
		JobSetGVK:  {"spec.replicatedJobs", "status.conditions"},
	} {
		doc, err := root.GVSpecAsMap(gvk.GroupVersion())
		if err != nil {
			return fmt.Errorf("discover %s: %w", gvk, err)
		}
		schemas, _, _ := u.NestedMap(doc, "components", "schemas")
		var model map[string]any
		for _, value := range schemas {
			m, _ := value.(map[string]any)
			kinds, _, _ := u.NestedSlice(m, "x-kubernetes-group-version-kind")
			for _, k := range kinds {
				id, _ := k.(map[string]any)
				if id["kind"] == gvk.Kind && id["group"] == gvk.Group && id["version"] == gvk.Version {
					model = m
				}
			}
		}
		for _, path := range paths {
			cursor := model
			for _, field := range strings.Split(path, ".") {
				next, ok, _ := u.NestedFieldNoCopy(cursor, "properties", field)
				if !ok {
					return fmt.Errorf("missing %s field %s in OpenAPI", gvk, path)
				}
				cursor, _ = next.(map[string]any)
			}
		}
	}
	return nil
}

func object(gvk schema.GroupVersionKind) *u.Unstructured {
	obj := &u.Unstructured{}
	obj.SetGroupVersionKind(gvk)
	return obj
}

func (b *Backend) checkPolicy(name string, nodes, procs int32) error {
	if b == nil || b.RuntimeName == "" {
		return fmt.Errorf("TrainJob integration is disabled")
	}
	if name != b.RuntimeName {
		return fmt.Errorf("TrainingRuntime %q is not allowed", name)
	}
	if nodes <= 0 || procs <= 0 || int64(nodes)*int64(procs) > b.MaxGPUs {
		return fmt.Errorf("invalid worker counts or TrainJob GPU limit exceeded (%d)", b.MaxGPUs)
	}
	return nil
}

// Resolve validates every group before accepting any node. All groups share the
// one allowlisted runtime, so a mixed workflow needs only one snapshot read.
func (b *Backend) Resolve(ctx context.Context, namespace string, nodes []v1.NodeSpec) (*v1.TrainingRuntimeSnapshot, error) {
	hasTraining := false
	for _, n := range nodes {
		if t := n.TrainJob; t != nil {
			if err := b.checkPolicy(t.RuntimeRef, t.NumNodes, t.NumProcPerNode); err != nil {
				return nil, fmt.Errorf("node %q: %w", n.Name, err)
			}
			hasTraining = true
		}
	}
	if !hasTraining {
		return nil, nil
	}
	return b.snapshot(ctx, namespace)
}

func (b *Backend) snapshot(ctx context.Context, namespace string) (*v1.TrainingRuntimeSnapshot, error) {
	name := b.RuntimeName
	rt := object(RuntimeGVK)
	if err := b.Reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, rt); err != nil {
		return nil, err
	}
	spec, ok, err := u.NestedMap(rt.Object, "spec")
	if err != nil || !ok || rt.GetUID() == "" || rt.GetDeletionTimestamp() != nil {
		return nil, fmt.Errorf("invalid or terminating TrainingRuntime %q", name)
	}
	if err := validateRuntime(spec); err != nil {
		return nil, fmt.Errorf("TrainingRuntime %q: %w", name, err)
	}
	snap := &v1.TrainingRuntimeSnapshot{UID: string(rt.GetUID()), SpecDigest: resources.Digest(spec), CompilerVersion: CompilerVersion}
	snap.Digest = resources.Digest(snap)
	return snap, nil
}

func VerifySnapshot(s v1.TrainingRuntimeSnapshot) bool {
	digest := s.Digest
	s.Digest = ""
	return s.UID != "" && s.SpecDigest != "" && s.CompilerVersion == CompilerVersion && digest == resources.Digest(s)
}

func validateRuntime(spec map[string]any) error {
	ml, _, _ := u.NestedMap(spec, "mlPolicy")
	torch, ok, _ := u.NestedMap(ml, "torch")
	if !ok || torch["elasticPolicy"] != nil || ml["mpi"] != nil || spec["podGroupPolicy"] != nil {
		return fmt.Errorf("expected fixed Torch policy without gang scheduling")
	}
	js, _, _ := u.NestedMap(spec, "template", "spec")
	jobs, _, _ := u.NestedSlice(js, "replicatedJobs")
	if len(jobs) != 1 || js["ttlSecondsAfterFinished"] != nil || js["failurePolicy"] != nil || js["successPolicy"] != nil || js["managedBy"] != nil || js["suspend"] == true {
		return fmt.Errorf("expected one role without JobSet recovery, early completion, suspension or TTL")
	}
	// Trainer derives PET_MASTER_ADDR from the default JobSet service name.
	network, _, _ := u.NestedMap(js, "network")
	if network["enableDNSHostnames"] == false || network["publishNotReadyAddresses"] == false || (network["subdomain"] != nil && network["subdomain"] != "") {
		return fmt.Errorf("torchrun requires default JobSet DNS and publication before readiness")
	}
	role, _ := jobs[0].(map[string]any)
	template, found, _ := u.NestedMap(role, "template")
	var job batchv1.JobTemplateSpec
	if !found || role["name"] != "node" || (role["replicas"] != nil && role["replicas"] != int64(1)) ||
		runtime.DefaultUnstructuredConverter.FromUnstructured(template, &job) != nil || job.Labels["trainer.kubeflow.org/trainjob-ancestor-step"] != "trainer" {
		return fmt.Errorf("expected one node trainer role")
	}
	j := job.Spec
	// JobSet defaults an omitted completion mode to Indexed.
	if j.CompletionMode != nil && *j.CompletionMode != batchv1.IndexedCompletion {
		return fmt.Errorf("torchrun requires indexed worker ranks")
	}
	if j.BackoffLimit == nil || *j.BackoffLimit != 0 || j.TTLSecondsAfterFinished != nil || j.BackoffLimitPerIndex != nil || j.SuccessPolicy != nil || j.PodFailurePolicy != nil || j.ManagedBy != nil || (j.Suspend != nil && *j.Suspend) {
		return fmt.Errorf("expected backoffLimit 0 without Job recovery or TTL")
	}
	p := j.Template.Spec
	if p.AutomountServiceAccountToken == nil || *p.AutomountServiceAccountToken || p.RestartPolicy != corev1.RestartPolicyNever ||
		(p.SchedulerName != "" && p.SchedulerName != corev1.DefaultSchedulerName) || p.NodeName != "" || p.Hostname != "" || p.Subdomain != "" || len(p.SchedulingGates) > 0 ||
		len(p.Containers) != 1 || p.Containers[0].Name != "node" || len(p.InitContainers) > 0 || len(p.Volumes) > 0 {
		return fmt.Errorf("expected one node container with default scheduling, restartPolicy Never, no volumes and token automount disabled")
	}
	c := p.Containers[0]
	if len(c.VolumeMounts) > 0 || len(c.EnvFrom) > 0 || len(c.Env) > 0 || c.RestartPolicy != nil || len(c.RestartPolicyRules) > 0 {
		return fmt.Errorf("worker environment and mounts must come from the TrainJob")
	}
	return nil
}

// Ref leaves space for JobSet and indexed Pod hostname suffixes.
func Ref(k execution.Key) execution.ResourceRef {
	return execution.ResourceRef{APIVersion: GVK.GroupVersion().String(), Kind: GVK.Kind, Name: "milos-tj-" + k.Identity()[:32]}
}
