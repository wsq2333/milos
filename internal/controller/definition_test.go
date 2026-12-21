package controller

import (
	"reflect"
	"testing"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/execution"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestRequestPreservesExecutionEnvelope(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		requirements, snapshot, decision bool
		wantDigest                       string
	}{
		{"plain", false, false, false, "definition-digest"},
		{"plain ignores unrelated status", false, true, true, "definition-digest"},
		{"profile", true, true, true, "execution-digest"},
		{"before decision", true, true, false, "definition-digest"},
		{"missing snapshot retains decision", true, false, true, "execution-digest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := &v1.WorkflowRun{
				ObjectMeta: metav1.ObjectMeta{Name: "training", Namespace: "research", UID: "workflow-uid"},
				Spec:       v1.WorkflowRunSpec{Execution: v1.ExecutionConfig{Backend: "native-pod", Scheduler: v1.SchedulerConfig{Name: "default-scheduler"}}},
				Status:     v1.WorkflowRunStatus{DefinitionDigest: "definition-digest"},
			}
			node := v1.NodeSpec{Name: "train", Container: v1.ContainerSpec{Image: "trainer:v1"}}
			if tc.requirements {
				node.Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "gpu"}}
			}
			if tc.snapshot {
				run.Status.ResolvedTasks = map[string]v1.ResolvedTask{"train": {Constraints: v1.ResourceProfileSpec{NodeSelector: map[string]string{"hardware.example/model": "large"}}}}
			}
			status := v1.NodeStatus{Attempt: 2, DispatchGeneration: 3}
			if tc.decision {
				status.Decision = &v1.ExecutionDecision{ExecutionDigest: "execution-digest"}
			}
			automount := false
			want := execution.Request{
				Configuration: execution.Configuration{Backend: "native-pod", Scheduler: "default-scheduler"},
				Key:           execution.Key{WorkflowUID: "workflow-uid", NodeID: "train", Attempt: 2, DispatchGeneration: 3},
				Namespace:     "research", WorkflowName: "training", OwnerAPIVersion: "milos.example.io/v1alpha1", Digest: tc.wantDigest,
				Workload: execution.Workload{Pod: &corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever, SchedulerName: "default-scheduler", AutomountServiceAccountToken: &automount,
					Containers: []corev1.Container{{Name: "main", Image: "trainer:v1"}},
				}},
			}
			if tc.requirements && tc.snapshot {
				want.Workload.Pod.NodeSelector = map[string]string{"hardware.example/model": "large"}
			}
			if got := ensureRequest(run, node, status); !reflect.DeepEqual(got, want) {
				t.Fatalf("request differs: got %#v, want %#v", got, want)
			}
		})
	}
}

func TestV1StatusHandleRoundTrip(t *testing.T) {
	for _, old := range []v1.NodeStatus{
		{},
		{PodUID: "legacy-uid"},
		{PodName: "reserved", PodGroupUID: "group"},
		{PodName: "manager", PodUID: "manager-uid", WorkloadName: "queue-workload", WorkloadUID: "queue-uid",
			WorkerCluster: "worker", WorkerPodUID: "worker-pod", WorkerWorkloadUID: "worker-workload"},
	} {
		h := executionHandle(old)
		var want execution.ResourceRef
		if old.PodName != "" || old.PodUID != "" {
			want = execution.ResourceRef{APIVersion: "v1", Kind: "Pod", Name: old.PodName, UID: types.UID(old.PodUID)}
		}
		if h.Primary != want {
			t.Fatalf("wrong primary for legacy status: %+v", h)
		}
		var restored v1.NodeStatus
		applyHandle(&restored, h)
		if !reflect.DeepEqual(restored, old) {
			t.Fatalf("v1 status changed: got %+v, want %+v", restored, old)
		}
	}
}
