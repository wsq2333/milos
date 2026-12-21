//go:build integration

package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/backends"
	"github.com/wsq2333/milos/internal/backends/nativepod"
	"github.com/wsq2333/milos/internal/backends/trainjob"
	"github.com/wsq2333/milos/internal/controller"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	u "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/openapi3"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"
)

// Only an isolated API server runs here. Simulate Trainer's terminal condition.
func TestTrainJobAPIContract(t *testing.T) {
	trainer, jobset := os.Getenv("MILOS_TRAINER_CRDS"), os.Getenv("MILOS_JOBSET_CRDS")
	if trainer == "" || jobset == "" {
		t.Skip("set MILOS_TRAINER_CRDS and MILOS_JOBSET_CRDS")
	}
	local := false
	e := &envtest.Environment{UseExistingCluster: &local, CRDDirectoryPaths: []string{"../../config/crd/bases", trainer, jobset}, ErrorIfCRDPathMissing: true, DownloadBinaryAssets: os.Getenv("KUBEBUILDER_ASSETS") == "", DownloadBinaryAssetsVersion: "1.36.0", BinaryAssetsDirectory: filepath.Join(os.TempDir(), "milos-envtest")}
	cfg, err := e.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Stop(); err != nil {
			t.Error(err)
		}
	})
	ctx := context.Background()
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var last error
	if err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 15*time.Second, true, func(context.Context) (bool, error) {
		last = trainjob.CheckSchemas(openapi3.NewRoot(dc.OpenAPIV3()))
		return last == nil, nil
	}); err != nil {
		t.Fatalf("discovery: %v", last)
	}
	if err := v1.AddToScheme(scheme.Scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatal(err)
	}
	read := func(name string, obj client.Object) {
		data, err := os.ReadFile("../../config/samples/" + name + ".yaml")
		if err != nil {
			t.Fatal(err)
		}
		if err = yaml.Unmarshal(data, obj); err != nil {
			t.Fatal(err)
		}
		obj.SetNamespace("default")
	}
	rt := &u.Unstructured{}
	read("trainingruntime", rt)
	if err = c.Create(ctx, rt, client.FieldValidation("Strict")); err != nil {
		t.Fatal(err)
	}
	run := &v1.WorkflowRun{}
	read("trainjob", run)
	run.Spec.DesiredState = "Running"
	run.Spec.ExecutionPolicy.Parallelism = 1
	for name, mutate := range map[string]func(*v1.WorkflowRun){
		"v1-training": func(x *v1.WorkflowRun) {
			x.Spec.Execution.ContractVersion = "v1"
			x.Spec.Execution.Backend = "native-pod"
		},
		"explicit-backend": func(x *v1.WorkflowRun) { x.Spec.Execution.Backend = "native-pod" },
		"volcano-training": func(x *v1.WorkflowRun) { x.Spec.Execution.Scheduler.Name = "volcano" },
	} {
		bad := run.DeepCopy()
		bad.Name = name
		mutate(bad)
		if err := c.Create(ctx, bad); !apierrors.IsInvalid(err) {
			t.Fatalf("%s accepted: %v", name, err)
		}
	}
	if err = c.Create(ctx, run, client.FieldValidation("Strict")); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKeyFromObject(run)
	step := func() {
		tj := &trainjob.Backend{Client: c, Reader: c, RuntimeName: rt.GetName(), MaxGPUs: 16}
		rc := &controller.WorkflowRunReconciler{Client: c, Reader: c, TrainJobs: tj, Backend: &backends.Router{Native: &nativepod.Backend{Client: c, Reader: c}, TrainJob: tj}}
		if _, err := rc.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
		if err := c.Get(ctx, key, run); err != nil {
			t.Fatal(err)
		}
	}
	for range 15 {
		step()
		if run.Status.Nodes["prepare"].PodUID != "" {
			break
		}
	}
	s := run.Status.Nodes["prepare"]
	if s.PodUID == "" || run.Status.Nodes["train"].TrainingRuntime == nil {
		t.Fatalf("preflight: %+v", run.Status)
	}
	p := &corev1.Pod{}
	if err = c.Get(ctx, client.ObjectKey{Namespace: "default", Name: s.PodName}, p); err != nil {
		t.Fatal(err)
	}
	p.Status.Phase = corev1.PodSucceeded
	if err = c.Status().Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	for range 15 {
		step()
		s = run.Status.Nodes["train"]
		if s.Primary != nil && s.Primary.UID != "" {
			break
		}
	}
	if s.Primary == nil || s.Primary.UID == "" || s.PodUID != "" || s.Decision == nil {
		t.Fatalf("training identity: %+v", s)
	}
	root := &u.Unstructured{}
	root.SetGroupVersionKind(trainjob.GVK)
	if err = c.Get(ctx, client.ObjectKey{Namespace: "default", Name: s.Primary.Name}, root); err != nil {
		t.Fatal(err)
	}
	if owner := metav1.GetControllerOf(root); string(root.GetUID()) != s.Primary.UID || owner == nil || owner.UID != run.UID {
		t.Fatal("bad owner or primary")
	}
	resource, _, _ := u.NestedString(root.Object, "spec", "trainer", "resourcesPerNode", "limits", "nvidia.com/gpu")
	overrides, _, _ := u.NestedSlice(root.Object, "spec", "podTemplateOverrides")
	if resource != "8" || len(overrides) != 1 {
		t.Fatalf("bad compiled spec: %+v", root.Object["spec"])
	}
	override, _ := overrides[0].(map[string]any)
	volumes, _, _ := u.NestedSlice(override, "spec", "volumes")
	containers, _, _ := u.NestedSlice(override, "spec", "containers")
	label, _, _ := u.NestedString(override, "metadata", "labels", "milos.example.io/trainjob")
	if len(volumes) != 1 || len(containers) != 1 || label != root.GetName() {
		t.Fatalf("worker template incomplete: %+v", override)
	}
	step()
	if run.Status.Nodes["train"].Workers == nil || run.Status.Nodes["evaluate"].ExecutionIntentRecorded {
		t.Fatal("missing diagnostics or premature evaluation")
	}
	root.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Complete", "status": "True", "reason": "Finished", "message": "done", "lastTransitionTime": time.Now().UTC().Format(time.RFC3339)}}}
	if err = c.Status().Update(ctx, root); err != nil {
		t.Fatal(err)
	}
	step()
	if run.Status.Nodes["train"].Phase != "Succeeded" || run.Status.Nodes["evaluate"].ExecutionIntentRecorded {
		t.Fatalf("result was not committed separately: %+v", run.Status)
	}
	for range 10 {
		step()
		if run.Status.Nodes["evaluate"].PodUID != "" {
			return
		}
	}
	t.Fatalf("evaluation blocked: %+v", run.Status)
}
