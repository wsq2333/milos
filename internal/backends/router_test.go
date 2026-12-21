package backends

import (
	"testing"

	"github.com/wsq2333/milos/internal/execution"
	corev1 "k8s.io/api/core/v1"
)

func TestRejectInvalidWorkloadRoutes(t *testing.T) {
	router := &Router{}
	pod, train := &corev1.PodSpec{}, &execution.TrainJobInput{}
	for _, tc := range []struct {
		backend string
		input   execution.Workload
	}{
		{execution.NativeBackend, execution.Workload{}},
		{execution.NativeBackend, execution.Workload{TrainJob: train}},
		{execution.TrainJobBackend, execution.Workload{Pod: pod}},
		{execution.TrainJobBackend, execution.Workload{TrainJob: train, Pod: pod}},
		{execution.TrainJobBackend, execution.Workload{TrainJob: train}},
	} {
		r := execution.Request{Configuration: execution.Configuration{Backend: tc.backend, Scheduler: "default-scheduler"}, Workload: tc.input}
		if _, err := router.Ensure(t.Context(), r, execution.Handle{}); err == nil {
			t.Fatalf("accepted invalid or disabled route %+v", tc)
		}
	}
}
