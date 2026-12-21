package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	milosv1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/backends/trainjob"
	"github.com/wsq2333/milos/internal/execution"
	executionpod "github.com/wsq2333/milos/internal/pod"
	"github.com/wsq2333/milos/internal/resources"
	"github.com/wsq2333/milos/internal/workflow"
	"github.com/wsq2333/milos/internal/workload"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

// prepare validates the supported contract before any backend operation.
func prepare(run *milosv1.WorkflowRun) ([]workflow.Node, string, error) {
	s := &run.Spec
	cfg := configuration(s.Execution)
	switch s.Execution.ContractVersion {
	case "v1":
		if cfg.Backend == execution.TrainJobBackend {
			return nil, "", fmt.Errorf("trainJob requires v2")
		}
	case "v2":
		if s.Execution.Backend != "" || cfg.Scheduler != "default-scheduler" {
			return nil, "", fmt.Errorf("v2 requires default-scheduler and no explicit backend")
		}
	default:
		return nil, "", fmt.Errorf("unsupported execution contract version")
	}
	if err := execution.ValidateConfiguration(cfg); err != nil {
		return nil, "", err
	}
	expectedAdmission, expectedPlacement := "None", "Local"
	if cfg.Backend != execution.NativeBackend {
		expectedAdmission = "Kueue"
	}
	if cfg.Backend == execution.MultiKueueBackend {
		expectedPlacement = "MultiKueue"
	}
	if s.Execution.Admission.Provider != expectedAdmission || s.Execution.Placement.Provider != expectedPlacement {
		return nil, "", fmt.Errorf("backend, admission and placement do not agree")
	}

	if s.DesiredState != "Running" && s.DesiredState != "Cancelled" {
		return nil, "", fmt.Errorf("unsupported desiredState")
	}
	if s.ExecutionPolicy.Parallelism < 1 || s.ExecutionPolicy.Parallelism > 128 || s.ExecutionPolicy.MaxRetries != 0 || s.ExecutionPolicy.WorkflowTimeoutSeconds < 0 || s.ExecutionPolicy.WorkflowTimeoutSeconds > 604800 {
		return nil, "", fmt.Errorf("invalid execution policy; parallelism must be 1..128, retries 0, and timeout 0..604800")
	}
	if err := validateTimeouts(s.ExecutionPolicy.NodeTimeouts); err != nil {
		return nil, "", err
	}
	if len(s.Definition.Volumes) > 32 {
		return nil, "", fmt.Errorf("at most 32 volumes are supported")
	}
	volumes := map[string]bool{}
	for _, v := range s.Definition.Volumes {
		if len(validation.IsDNS1123Label(v.Name)) != 0 || volumes[v.Name] {
			return nil, "", fmt.Errorf("invalid or duplicate volume %q", v.Name)
		}
		volumes[v.Name] = true
		source := v.VolumeSource.DeepCopy()
		count := 0
		if source.EmptyDir != nil {
			count++
			source.EmptyDir = nil
		}
		if source.PersistentVolumeClaim != nil {
			count++
			source.PersistentVolumeClaim = nil
		}
		data, _ := json.Marshal(source)
		if count != 1 || string(data) != "{}" {
			return nil, "", fmt.Errorf("volume %q must use exactly one emptyDir or persistentVolumeClaim source", v.Name)
		}
	}
	nodes := make([]workflow.Node, 0, len(s.Definition.Nodes))
	for _, n := range s.Definition.Nodes {
		if err := validateTimeouts(n.Timeouts); err != nil {
			return nil, "", fmt.Errorf("node %q: %w", n.Name, err)
		}
		if len(validation.IsDNS1123Label(n.Name)) != 0 {
			return nil, "", fmt.Errorf("invalid node name %q", n.Name)
		}
		if n.TrainJob != nil {
			total, _ := nodeTimeouts(s.ExecutionPolicy.NodeTimeouts, n.Timeouts)
			if s.Execution.ContractVersion != "v2" || total <= 0 {
				return nil, "", fmt.Errorf("node %q: trainJob requires v2 and a positive total timeout", n.Name)
			}
			if err := workload.ValidateTrainJob(s.Definition, n); err != nil {
				return nil, "", fmt.Errorf("node %q: %w", n.Name, err)
			}
		}
		if n.Requirements != nil {
			name := n.Requirements.ProfileRef.Name
			if name == "" || len(validation.IsDNS1123Subdomain(name)) != 0 {
				return nil, "", fmt.Errorf("node %q: invalid requirements.profileRef.name", n.Name)
			}
			if cfg.Backend != execution.NativeBackend || s.Execution.Scheduler.Name != "default-scheduler" {
				return nil, "", fmt.Errorf("profiles currently require native-pod/default-scheduler")
			}
		}
		c := n.Container
		if n.Requirements != nil {
			rr := resources.Normalize(c.Resources)
			for name, q := range rr.Requests {
				if len(validation.IsQualifiedName(string(name))) != 0 {
					return nil, "", fmt.Errorf("invalid resource name %q", name)
				}
				if strings.Contains(string(name), "/") {
					lim, ok := rr.Limits[name]
					_, integer := q.AsInt64()
					if !ok || !integer || q.Cmp(lim) != 0 {
						return nil, "", fmt.Errorf("extended resource %q requires equal integer requests and limits", name)
					}
				}
			}
		}

		if c.Image == "" {
			return nil, "", fmt.Errorf("node %q requires an image", n.Name)
		}
		if len(c.Resources.Claims) != 0 {
			return nil, "", fmt.Errorf("node %q: resource claims are not supported", n.Name)
		}
		for name, q := range c.Resources.Requests {
			if q.Sign() < 0 {
				return nil, "", fmt.Errorf("negative resource request on %q", n.Name)
			}
			if limit, ok := c.Resources.Limits[name]; ok && limit.Cmp(q) < 0 {
				return nil, "", fmt.Errorf("resource request exceeds limit on %q", n.Name)
			}
		}
		for _, q := range c.Resources.Limits {
			if q.Sign() < 0 {
				return nil, "", fmt.Errorf("negative resource limit on %q", n.Name)
			}
		}
		for _, mount := range c.VolumeMounts {
			if !volumes[mount.Name] {
				return nil, "", fmt.Errorf("unknown volume %q on node %q", mount.Name, n.Name)
			}
		}
		nodes = append(nodes, workflow.Node{Name: n.Name, Dependencies: n.Dependencies})
	}
	if _, err := workflow.Validate(nodes); err != nil {
		return nil, "", err
	}
	immutable := s.DeepCopy()
	immutable.DesiredState = ""
	sort.Strings(immutable.Execution.Placement.WorkerClusters)
	// Match the order-independent semantics of CRD map and set lists.
	sort.Slice(immutable.Definition.Nodes, func(i, j int) bool { return immutable.Definition.Nodes[i].Name < immutable.Definition.Nodes[j].Name })
	for i := range immutable.Definition.Nodes {
		sort.Strings(immutable.Definition.Nodes[i].Dependencies)
	}
	data, err := json.Marshal(immutable)
	if err != nil {
		return nil, "", err
	}
	if len(data) > 256*1024 {
		return nil, "", fmt.Errorf("execution definition exceeds 256 KiB")
	}
	sum := sha256.Sum256(data)
	return nodes, hex.EncodeToString(sum[:]), nil
}

func executionKey(run *milosv1.WorkflowRun, name string, s milosv1.NodeStatus) execution.Key {
	return execution.Key{WorkflowUID: run.UID, NodeID: name, Attempt: s.Attempt, DispatchGeneration: s.DispatchGeneration}
}

// identityRequest is sufficient for observation and cleanup. A committed
// profile decision remains authoritative even if its snapshot is lost.
func identityRequest(run *milosv1.WorkflowRun, node milosv1.NodeSpec, status milosv1.NodeStatus) execution.Request {
	digest := run.Status.DefinitionDigest
	cfg := configuration(run.Spec.Execution)
	if node.TrainJob != nil {
		cfg.Backend = execution.TrainJobBackend
	}
	if (node.Requirements != nil || node.TrainJob != nil) && status.Decision != nil {
		digest = status.Decision.ExecutionDigest
	}
	return execution.Request{
		Configuration: cfg,
		Key:           executionKey(run, node.Name, status),
		Namespace:     run.Namespace, WorkflowName: run.Name, OwnerAPIVersion: milosv1.GroupVersion.String(), Digest: digest,
	}
}

// Only Ensure needs a payload. Validation and snapshot verification precede dispatch.
func ensureRequest(run *milosv1.WorkflowRun, node milosv1.NodeSpec, status milosv1.NodeStatus) execution.Request {
	req := identityRequest(run, node, status)
	var resolved *milosv1.ResolvedTask
	if snap, ok := run.Status.ResolvedTasks[node.Name]; ok && node.Requirements != nil {
		resolved = &snap
	}
	req.Workload = workload.Compile(run.Spec.Definition, node, req.Configuration.Scheduler, resolved, status.TrainingRuntime)
	return req
}

func configuration(c milosv1.ExecutionConfig) execution.Configuration {
	if c.ContractVersion == "v2" && c.Backend == "" {
		c.Backend = execution.NativeBackend
	}
	return execution.Configuration{Backend: c.Backend, Scheduler: c.Scheduler.Name, QueueName: c.Admission.QueueRef, VolcanoQueue: c.Scheduler.QueueName, AdmissionCheck: c.Placement.AdmissionCheck, WorkerClusters: c.Placement.WorkerClusters}
}

// v1 stores the primary Pod in its original status fields.
func executionHandle(s milosv1.NodeStatus) execution.Handle {
	h := execution.Handle{
		WorkloadName: s.WorkloadName, WorkloadUID: types.UID(s.WorkloadUID), PodGroupUID: types.UID(s.PodGroupUID),
		WorkerCluster: s.WorkerCluster, WorkerPodUID: types.UID(s.WorkerPodUID), WorkerWorkloadUID: types.UID(s.WorkerWorkloadUID),
	}
	if p := s.Primary; p != nil {
		h.Primary = execution.ResourceRef{APIVersion: p.APIVersion, Kind: p.Kind, Name: p.Name, UID: types.UID(p.UID)}
	} else if s.PodName != "" || s.PodUID != "" {
		h.Primary = executionpod.Ref(s.PodName, types.UID(s.PodUID))
	}
	return h
}

func reservePrimary(run *milosv1.WorkflowRun, name string, s *milosv1.NodeStatus) {
	if s.TrainingRuntime != nil {
		applyHandle(s, execution.Handle{Primary: trainjob.Ref(executionKey(run, name, *s))})
		return
	}
	// The v1 API stores only the name until the backend binds the UID.
	s.PodName = executionKey(run, name, *s).Name()
}

func applyHandle(s *milosv1.NodeStatus, h execution.Handle) {
	if p := h.Primary; p.Kind == trainjob.GVK.Kind {
		s.Primary = &milosv1.PrimaryResource{APIVersion: p.APIVersion, Kind: p.Kind, Name: p.Name, UID: string(p.UID)}
	} else {
		s.PodName, s.PodUID = p.Name, string(p.UID)
	}
	s.WorkloadName, s.WorkloadUID = h.WorkloadName, string(h.WorkloadUID)
	s.PodGroupUID = string(h.PodGroupUID)
	s.WorkerCluster, s.WorkerPodUID, s.WorkerWorkloadUID = h.WorkerCluster, string(h.WorkerPodUID), string(h.WorkerWorkloadUID)
}

func executionDigest(run *milosv1.WorkflowRun, name string, status milosv1.NodeStatus) string {
	resolved := run.Status.ResolvedTasks[name].Digest
	if status.TrainingRuntime != nil {
		resolved = status.TrainingRuntime.Digest
	}
	return resources.Digest(struct {
		Definition string
		Resolved   string
		Key        execution.Key
	}{run.Status.DefinitionDigest, resolved, executionKey(run, name, status)})
}

// ValidateDefinition applies the same execution validation used by reconciliation.
func ValidateDefinition(run *milosv1.WorkflowRun) error { _, _, err := prepare(run); return err }
