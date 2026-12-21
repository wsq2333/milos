// Package workload compiles immutable execution inputs into base workload specs.
// It does not resolve live resources or control workflow progression.
package workload

import (
	milosv1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/execution"
	corev1 "k8s.io/api/core/v1"
)

// Compile selects the typed input for Ensure. All v1 nodes run as Pods.
func Compile(definition milosv1.WorkflowDefinition, node milosv1.NodeSpec, scheduler string, resolved *milosv1.ResolvedTask, runtime *milosv1.TrainingRuntimeSnapshot) execution.Workload {
	if node.TrainJob != nil {
		return execution.Workload{TrainJob: CompileTrainJob(definition, node, runtime)}
	}
	spec := CompilePod(definition, node, scheduler, resolved)
	return execution.Workload{Pod: &spec}
}

// CompilePod builds an independently owned PodSpec from already validated inputs.
func CompilePod(definition milosv1.WorkflowDefinition, node milosv1.NodeSpec, scheduler string, resolved *milosv1.ResolvedTask) corev1.PodSpec {
	c := node.Container
	automount := false
	spec := corev1.PodSpec{
		RestartPolicy: corev1.RestartPolicyNever, SchedulerName: scheduler,
		AutomountServiceAccountToken: &automount, ServiceAccountName: definition.ServiceAccountName,
		ImagePullSecrets: definition.ImagePullSecrets, Volumes: definition.Volumes,
		Containers: []corev1.Container{{Name: "main", Image: c.Image, Command: c.Command, Args: c.Args, Env: c.Env, Resources: c.Resources, VolumeMounts: c.VolumeMounts, WorkingDir: c.WorkingDir, ImagePullPolicy: c.ImagePullPolicy}},
	}
	if node.Requirements != nil && resolved != nil {
		spec.NodeSelector = resolved.Constraints.NodeSelector
		spec.Tolerations = resolved.Constraints.Tolerations
		spec.Containers[0].Resources = resolved.Resources
	}
	return *spec.DeepCopy()
}
