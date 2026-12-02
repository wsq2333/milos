package controller

import (
	"reflect"
	"testing"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/execution"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
		{"missing snapshot cleanup fallback", true, false, true, "definition-digest"},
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
				PodSpec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever, SchedulerName: "default-scheduler", AutomountServiceAccountToken: &automount,
					Containers: []corev1.Container{{Name: "main", Image: "trainer:v1"}},
				},
			}
			if tc.requirements && tc.snapshot {
				want.PodSpec.NodeSelector = map[string]string{"hardware.example/model": "large"}
			}
			if got := request(run, node, status); !reflect.DeepEqual(got, want) {
				t.Fatalf("request differs: got %#v, want %#v", got, want)
			}
		})
	}
}
