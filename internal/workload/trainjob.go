package workload

import (
	"fmt"
	"strings"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/execution"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// ValidateTrainJob restricts the user surface to fixed-size, single-role torchrun.
func ValidateTrainJob(d v1.WorkflowDefinition, n v1.NodeSpec) error {
	t, c := n.TrainJob, n.Container
	if t == nil || len(validation.IsDNS1123Subdomain(t.RuntimeRef)) != 0 || t.NumNodes < 1 || t.NumProcPerNode < 1 {
		return fmt.Errorf("expected a runtime name and positive worker and process counts")
	}
	if n.Requirements != nil || c.WorkingDir != "" || c.ImagePullPolicy != "" || d.ServiceAccountName != "" || len(d.ImagePullSecrets) > 0 {
		return fmt.Errorf("TrainJob does not support profiles, workingDir, imagePullPolicy, serviceAccountName or imagePullSecrets")
	}
	if len(c.Command) != 1 || c.Command[0] != "torchrun" || len(c.Args) == 0 || strings.HasPrefix(c.Args[0], "-") || !strings.HasSuffix(c.Args[0], ".py") {
		return fmt.Errorf("expected torchrun with a Python script as its first argument")
	}
	for _, arg := range c.Args[1:] {
		flag, _, _ := strings.Cut(arg, "=")
		switch strings.ReplaceAll(strings.TrimPrefix(flag, "--"), "_", "-") {
		case "nnodes", "nproc-per-node", "node-rank", "master-addr", "master-port", "rdzv-id", "rdzv-backend", "rdzv-endpoint", "rdzv-conf", "max-restarts", "standalone":
			if strings.HasPrefix(arg, "--") {
				return fmt.Errorf("reserved launcher flag %s", flag)
			}
		}
	}
	seen := map[string]bool{}
	for _, env := range c.Env {
		if reservedEnv(env.Name) || seen[env.Name] {
			return fmt.Errorf("reserved or duplicate training environment variable %s", env.Name)
		}
		seen[env.Name] = true
	}
	for _, list := range []corev1.ResourceList{c.Resources.Requests, c.Resources.Limits} {
		for name := range list {
			if strings.Contains(string(name), "/") && name != "nvidia.com/gpu" {
				return fmt.Errorf("unsupported training device resource %q", name)
			}
		}
	}
	q, ok := c.Resources.Requests["nvidia.com/gpu"]
	lim, has := c.Resources.Limits["nvidia.com/gpu"]
	if !ok || !has || q.Cmp(lim) != 0 || q.CmpInt64(int64(t.NumProcPerNode)) != 0 {
		return fmt.Errorf("nvidia.com/gpu requests and limits must both equal numProcPerNode")
	}
	paths := map[string]bool{}
	for _, m := range c.VolumeMounts {
		if paths[m.MountPath] || m.MountPath == "" {
			return fmt.Errorf("invalid or duplicate mount path %q", m.MountPath)
		}
		paths[m.MountPath] = true
	}
	return nil
}

func reservedEnv(name string) bool {
	switch name {
	case "RANK", "LOCAL_RANK", "LOCAL_WORLD_SIZE", "WORLD_SIZE", "MASTER_ADDR", "MASTER_PORT", "NODE_RANK", "NNODES", "NPROC_PER_NODE", "GROUP_RANK", "ROLE_RANK", "ROLE_WORLD_SIZE", "CUDA_VISIBLE_DEVICES", "NVIDIA_VISIBLE_DEVICES":
		return true
	}
	return strings.HasPrefix(name, "PET_") || strings.HasPrefix(name, "TORCHELASTIC_")
}

// CompileTrainJob copies only referenced volumes. Shared workflow volumes may
// contain data intended exclusively for another node.
func CompileTrainJob(d v1.WorkflowDefinition, n v1.NodeSpec, snap *v1.TrainingRuntimeSnapshot) *execution.TrainJobInput {
	c := n.Container.DeepCopy()
	t := n.TrainJob
	in := &execution.TrainJobInput{RuntimeRef: t.RuntimeRef, NumNodes: t.NumNodes, NumProcPerNode: t.NumProcPerNode,
		Image: c.Image, Command: c.Command, Args: c.Args, Env: c.Env, Resources: c.Resources, Mounts: c.VolumeMounts}
	if snap != nil {
		in.RuntimeUID = snap.UID
		in.RuntimeDigest = snap.SpecDigest
	}
	for _, v := range d.Volumes {
		for _, m := range c.VolumeMounts {
			if m.Name == v.Name {
				in.Volumes = append(in.Volumes, *v.DeepCopy())
				break
			}
		}
	}
	return in
}
