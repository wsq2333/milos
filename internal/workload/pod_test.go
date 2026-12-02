package workload

import (
	"reflect"
	"testing"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestCompilePodPreservesWorkloadFields(t *testing.T) {
	definition := v1.WorkflowDefinition{
		ServiceAccountName: "trainer",
		ImagePullSecrets:   []corev1.LocalObjectReference{{Name: "registry"}},
		Volumes: []corev1.Volume{
			{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "dataset", ReadOnly: true}}},
			{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: quantityPointer("2Gi")}}},
		},
	}
	node := v1.NodeSpec{Name: "train", Container: v1.ContainerSpec{
		Image: "trainer:v1", Command: []string{"python"}, Args: []string{"train.py"},
		Env:          []corev1.EnvVar{{Name: "TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "token"}, Key: "value"}}}},
		Resources:    corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
		VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data", ReadOnly: true}},
		WorkingDir:   "/workspace", ImagePullPolicy: corev1.PullIfNotPresent,
	}}
	automount := false
	want := corev1.PodSpec{
		RestartPolicy: corev1.RestartPolicyNever, SchedulerName: "volcano",
		AutomountServiceAccountToken: &automount, ServiceAccountName: "trainer",
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "registry"}},
		Volumes: []corev1.Volume{
			{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "dataset", ReadOnly: true}}},
			{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{SizeLimit: quantityPointer("2Gi")}}},
		},
		Containers: []corev1.Container{{
			Name: "main", Image: "trainer:v1", Command: []string{"python"}, Args: []string{"train.py"},
			Env:          []corev1.EnvVar{{Name: "TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "token"}, Key: "value"}}}},
			Resources:    corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
			VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data", ReadOnly: true}},
			WorkingDir:   "/workspace", ImagePullPolicy: corev1.PullIfNotPresent,
		}},
	}
	beforeDefinition, beforeNode := definition.DeepCopy(), node.DeepCopy()
	got := CompilePod(definition, node, "volcano", nil)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("PodSpec differs: got %#v, want %#v", got, want)
	}
	got.ImagePullSecrets[0].Name = "changed"
	got.Volumes[0].PersistentVolumeClaim.ClaimName = "changed"
	got.Volumes[1].EmptyDir.SizeLimit.Add(resource.MustParse("1Gi"))
	got.Containers[0].Command[0] = "changed"
	got.Containers[0].Args[0] = "changed"
	got.Containers[0].Env[0].ValueFrom.SecretKeyRef.Name = "changed"
	got.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("8")
	got.Containers[0].VolumeMounts[0].MountPath = "/changed"
	if !reflect.DeepEqual(definition, *beforeDefinition) || !reflect.DeepEqual(node, *beforeNode) {
		t.Fatal("compiled Pod aliases input data")
	}
}

func TestCompilePodSnapshotSelection(t *testing.T) {
	snapshot := &v1.ResolvedTask{
		Constraints: v1.ResourceProfileSpec{
			NodeSelector: map[string]string{"hardware.example/model": "large"},
			Tolerations:  []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
		},
	}
	for _, tc := range []struct {
		name         string
		requirements bool
		resolved     *v1.ResolvedTask
		apply        bool
	}{
		{"plain", false, nil, false},
		{"unrelated snapshot", false, snapshot, false},
		{"missing snapshot cleanup fallback", true, nil, false},
		{"persisted profile", true, snapshot, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := v1.NodeSpec{Container: v1.ContainerSpec{Image: "trainer:v1", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}}}}
			if tc.requirements {
				node.Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "gpu"}}
			}
			before := snapshot.DeepCopy()
			automount := false
			want := corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever, SchedulerName: "default-scheduler", AutomountServiceAccountToken: &automount,
				Containers: []corev1.Container{{Name: "main", Image: "trainer:v1", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}}}},
			}
			if tc.apply {
				want.NodeSelector = map[string]string{"hardware.example/model": "large"}
				want.Tolerations = []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}}
				want.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
			}
			got := CompilePod(v1.WorkflowDefinition{}, node, "default-scheduler", tc.resolved)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("PodSpec differs: got %#v, want %#v", got, want)
			}
			if tc.apply {
				got.NodeSelector["hardware.example/model"] = "changed"
				got.Tolerations[0].Key = "changed"
				got.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("8")
				got.Containers[0].Resources.Limits[corev1.ResourceCPU] = resource.MustParse("8")
			}
			if !reflect.DeepEqual(snapshot, before) {
				t.Fatal("compiled Pod aliases snapshot data")
			}
		})
	}
}

func TestCompilePodPreservesEmptyCollections(t *testing.T) {
	for _, empty := range []bool{false, true} {
		definition := v1.WorkflowDefinition{}
		node := v1.NodeSpec{Container: v1.ContainerSpec{Image: "test"}}
		if empty {
			definition.Volumes = []corev1.Volume{}
			definition.ImagePullSecrets = []corev1.LocalObjectReference{}
			node.Container.Command = []string{}
			node.Container.Resources.Requests = corev1.ResourceList{}
		}
		got := CompilePod(definition, node, "default-scheduler", nil)
		if !reflect.DeepEqual(got.Volumes, definition.Volumes) ||
			!reflect.DeepEqual(got.ImagePullSecrets, definition.ImagePullSecrets) ||
			!reflect.DeepEqual(got.Containers[0].Command, node.Container.Command) ||
			!reflect.DeepEqual(got.Containers[0].Resources, node.Container.Resources) {
			t.Fatalf("nil/empty collections changed (empty=%v)", empty)
		}
	}
}

func quantityPointer(value string) *resource.Quantity {
	q := resource.MustParse(value)
	return &q
}
