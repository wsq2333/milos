package workload

import (
	"testing"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestCompileTrainJobIsolatesInputs(t *testing.T) {
	d := v1.WorkflowDefinition{Volumes: []corev1.Volume{
		{Name: "private"},
		{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "shared"}}},
	}}
	n := v1.NodeSpec{TrainJob: &v1.TrainJobSpec{RuntimeRef: "torch", NumNodes: 2, NumProcPerNode: 8},
		Container: v1.ContainerSpec{Image: "train", Command: []string{"torchrun"}, Args: []string{"train.py"},
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}},
			Resources:    corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}},
		}}
	snap := &v1.TrainingRuntimeSnapshot{UID: "runtime", SpecDigest: "digest"}
	w := Compile(d, n, "default-scheduler", nil, snap)
	in := w.TrainJob
	if w.Pod != nil || in == nil || len(in.Volumes) != 1 || in.Volumes[0].Name != "data" || in.RuntimeUID != snap.UID || in.RuntimeDigest != snap.SpecDigest {
		t.Fatalf("unexpected training input: %+v", in)
	}
	in.Volumes[0].PersistentVolumeClaim.ClaimName = "other"
	in.Args[0] = "changed"
	delete(in.Resources.Limits, "nvidia.com/gpu")
	if d.Volumes[1].PersistentVolumeClaim.ClaimName != "shared" || n.Container.Args[0] != "train.py" || len(n.Container.Resources.Limits) != 1 {
		t.Fatal("creation payload aliases workflow inputs")
	}
}
