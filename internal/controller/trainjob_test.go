package controller

import (
	"context"
	"os"
	"testing"
	"time"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/backends"
	"github.com/wsq2333/milos/internal/backends/nativepod"
	"github.com/wsq2333/milos/internal/backends/trainjob"
	"github.com/wsq2333/milos/internal/execution"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	u "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/yaml"
)

func trainingHarness(t *testing.T) (*harness, *trainjob.Backend, *u.Unstructured) {
	t.Helper()
	h := newHarness(t)
	if err := batchv1.AddToScheme(h.c.Scheme()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("../../config/samples/trainingruntime.yaml")
	if err != nil {
		t.Fatal(err)
	}
	rt := &u.Unstructured{}
	if err = yaml.Unmarshal(data, rt); err != nil {
		t.Fatal(err)
	}
	rt.SetNamespace(h.key.Namespace)
	if err = h.c.Create(h.ctx, rt); err != nil {
		t.Fatal(err)
	}
	h.spec(func(s *v1.WorkflowRunSpec) {
		s.Execution.ContractVersion = "v2"
		s.Execution.Backend = ""
		s.ExecutionPolicy.NodeTimeouts = &v1.NodeTimeouts{TotalSeconds: seconds(60), RunSeconds: seconds(10)}
		n := &s.Definition.Nodes[0]
		n.TrainJob = &v1.TrainJobSpec{RuntimeRef: rt.GetName(), NumNodes: 2, NumProcPerNode: 8}
		n.Container.Command = []string{"torchrun"}
		n.Container.Args = []string{"train.py"}
		n.Container.Resources = corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}, Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")}}
	})
	tj := &trainjob.Backend{Client: h.c, Reader: h.c, RuntimeName: rt.GetName(), MaxGPUs: 16}
	h.backend = &backends.Router{Native: &nativepod.Backend{Client: h.c, Reader: h.c}, TrainJob: tj}
	h.trainJobs = tj
	return h, tj, rt
}

func TestTrainingDefinition(t *testing.T) {
	h, _, _ := trainingHarness(t)
	valid := h.run()
	if err := ValidateDefinition(valid); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*v1.WorkflowRunSpec, *v1.NodeSpec){
		"v1": func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) {
			s.Execution.ContractVersion = "v1"
			s.Execution.Backend = "native-pod"
		},
		"queue":          func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { s.Execution.Admission.Provider = "Kueue" },
		"explicit route": func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { s.Execution.Backend = "native-pod" },
		"no deadline":    func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { n.Timeouts = &v1.NodeTimeouts{TotalSeconds: seconds(0)} },
		"profile": func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) {
			n.Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "gpu"}}
		},
		"extra device": func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) {
			n.Container.Resources.Limits["example.com/accelerator"] = resource.MustParse("1")
		},
		"GPU count":    func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { n.TrainJob.NumProcPerNode = 7 },
		"GPU limits":   func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { n.Container.Resources.Limits = nil },
		"reserved env": func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { n.Container.Env = []corev1.EnvVar{{Name: "PET_NNODES"}} },
		"command":      func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { n.Container.Command = []string{"python"} },
		"launcher": func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) {
			n.Container.Args = append(n.Container.Args, "--node_rank=1")
		},
		"pull policy":     func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { n.Container.ImagePullPolicy = corev1.PullAlways },
		"service account": func(s *v1.WorkflowRunSpec, n *v1.NodeSpec) { s.Definition.ServiceAccountName = "other" },
	} {
		r := valid.DeepCopy()
		change(&r.Spec, &r.Spec.Definition.Nodes[0])
		if err := ValidateDefinition(r); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestTrainingPreflightBlocksWholeDAG(t *testing.T) {
	h, _, _ := trainingHarness(t)
	h.spec(func(s *v1.WorkflowRunSpec) { s.Definition.Nodes[1].Dependencies = nil })
	h.trainJobs = nil
	for range 4 {
		h.step()
	}
	r := h.run()
	if r.Status.DefinitionDigest != "" || len(h.pods()) != 0 || len(r.Status.Conditions) != 1 || r.Status.Conditions[0].Status != "False" {
		t.Fatalf("disabled backend admitted DAG: %+v", r.Status)
	}
}

func TestTrainingRuntimeDriftAndCancellation(t *testing.T) {
	h, _, rt := trainingHarness(t)
	h.until(func(r *v1.WorkflowRun) bool { return r.Status.Nodes["prepare"].ExecutionIntentRecorded })
	s := h.run().Status.Nodes["prepare"]
	if s.Primary == nil || s.Primary.Kind != "TrainJob" || s.Primary.UID != "" || s.TrainingRuntime == nil || s.Decision == nil || s.PodName != "" {
		t.Fatalf("bad reservation: %+v", s)
	}
	if err := u.SetNestedField(rt.Object, int64(3), "spec", "mlPolicy", "numNodes"); err != nil {
		t.Fatal(err)
	}
	if err := h.c.Update(h.ctx, rt); err != nil {
		t.Fatal(err)
	}
	h.step()
	if _, err := h.reconciler().Reconcile(h.ctx, ctrl.Request{NamespacedName: h.key}); err == nil {
		t.Fatal("expected runtime drift to block create")
	}
	if h.run().Status.Nodes["prepare"].Reason != "CreationError" || len(h.pods()) != 0 {
		t.Fatal("runtime drift fell back to Pod")
	}
	h.spec(func(s *v1.WorkflowRunSpec) { s.DesiredState = "Cancelled" })
	h.until(func(r *v1.WorkflowRun) bool { return r.Status.Phase == "Cancelled" })
}

type observedTraining struct {
	execution.Backend
	started  time.Time
	finished *time.Time
}

func (b *observedTraining) Observe(ctx context.Context, r execution.Request, h execution.Handle) (execution.Observation, error) {
	o, err := b.Backend.Observe(ctx, r, h)
	if err == nil && o.Available {
		o.StartedAt = &b.started
		if b.finished != nil {
			o.Phase = "Succeeded"
			o.FinishedAt = b.finished
		}
	}
	return o, err
}

func TestTrainJobRestartAndDeadlines(t *testing.T) {
	for _, mode := range []string{"early evidence", "late poll", "total", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			h, tj, rt := trainingHarness(t)
			h.until(func(r *v1.WorkflowRun) bool { return r.Status.Nodes["prepare"].ExecutionIntentRecorded })
			r := h.run()
			s := r.Status.Nodes["prepare"]
			created, err := tj.Ensure(h.ctx, ensureRequest(r, r.Spec.Definition.Nodes[0], s), executionHandle(s))
			if err != nil {
				t.Fatal(err)
			}
			if err = h.c.Delete(h.ctx, rt); err != nil {
				t.Fatal(err)
			}
			// A fresh reconciler must recover the uncommitted UID without reading the deleted runtime.
			h.step()
			s = h.run().Status.Nodes["prepare"]
			if s.Primary.UID != string(created.Handle.Primary.UID) || s.Workers == nil || s.Workers.Desired != 2 || s.PodUID != "" {
				t.Fatalf("recovery: %+v", s)
			}
			switch mode {
			case "total":
				h.now = h.now.Add(60 * time.Second)
			case "cancel":
				h.spec(func(s *v1.WorkflowRunSpec) { s.DesiredState = "Cancelled" })
				h.until(func(r *v1.WorkflowRun) bool { return r.Status.Phase == "Cancelled" })
				if !h.run().Status.Nodes["prepare"].CleanupComplete {
					t.Fatal("cancel leaked resources")
				}
				return
			default:
				b := &observedTraining{Backend: h.backend, started: h.now}
				h.backend = b
				h.step()
				h.now = h.now.Add(9 * time.Second)
				b.started = b.started.Add(-time.Second)
				if mode == "late poll" {
					finished := h.now
					b.finished = &finished
					h.now = h.now.Add(time.Second)
					h.step()
					if h.run().Status.Nodes["prepare"].Phase != "Succeeded" {
						t.Fatal("on-time result lost to late poll")
					}
					return
				}
			}
			h.step()
			s = h.run().Status.Nodes["prepare"]
			if s.Phase != "Cancelling" || s.CleanupComplete || (mode == "total" && s.StopReason != "NodeDeadlineExceeded") || (mode != "total" && s.StopReason != "RunDeadlineExceeded") {
				t.Fatalf("timeout: %+v", s)
			}
			h.until(func(r *v1.WorkflowRun) bool { return r.Status.Phase == "Failed" })
			if !h.run().Status.Nodes["prepare"].CleanupComplete || len(h.pods()) != 0 {
				t.Fatal("timeout cleanup or successor gating failed")
			}
		})
	}
}

func TestMixedV2ProfileResolution(t *testing.T) {
	h, _, _ := trainingHarness(t)
	h.spec(func(s *v1.WorkflowRunSpec) {
		s.Definition.Nodes[1].Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "cpu"}}
	})
	p := &v1.ResourceProfile{ObjectMeta: metav1.ObjectMeta{Name: "cpu", Namespace: "default"}, Spec: v1.ResourceProfileSpec{NodeSelector: map[string]string{"test": "cpu"}}}
	if err := h.c.Create(h.ctx, p); err != nil {
		t.Fatal(err)
	}
	h.until(func(r *v1.WorkflowRun) bool { return r.Status.DefinitionDigest != "" })
	r := h.run()
	if r.Spec.Execution.Backend != "" || r.Status.ResolvedTasks["left"].ProfileName != "cpu" {
		t.Fatal("Pod profile or immutable v2 input changed")
	}
}
