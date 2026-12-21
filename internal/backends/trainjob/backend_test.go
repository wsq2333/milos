package trainjob

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/execution"
	"github.com/wsq2333/milos/internal/workload"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	u "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"
)

func fixture(t *testing.T) (*Backend, execution.Request, *u.Unstructured) {
	t.Helper()
	rt := object(RuntimeGVK)
	data, err := os.ReadFile("../../../config/samples/trainingruntime.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err = yaml.Unmarshal(data, rt); err != nil {
		t.Fatal(err)
	}
	rt.SetNamespace("test")
	rt.SetUID("runtime-uid")
	c := fake.NewClientBuilder().WithObjects(rt).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if obj.GetUID() == "" {
				obj.SetUID("root-uid")
			}
			return c.Create(ctx, obj, opts...)
		},
	}).Build()
	b := &Backend{Client: c, Reader: c, RuntimeName: rt.GetName(), MaxGPUs: 368}
	spec := v1.TrainJobSpec{RuntimeRef: rt.GetName(), NumNodes: 46, NumProcPerNode: 8}
	snap, err := b.Resolve(t.Context(), "test", []v1.NodeSpec{{TrainJob: &spec}})
	if err != nil || !VerifySnapshot(*snap) {
		t.Fatalf("snapshot %v %v", snap, err)
	}
	node := v1.NodeSpec{TrainJob: &spec, Container: v1.ContainerSpec{Image: "trainer", Command: []string{"torchrun"}, Args: []string{"train.py"}}}
	req := execution.Request{Key: execution.Key{WorkflowUID: "run", NodeID: "train"}, Namespace: "test", WorkflowName: "wf", OwnerAPIVersion: v1.GroupVersion.String(), Digest: "decision", Workload: execution.Workload{TrainJob: workload.CompileTrainJob(v1.WorkflowDefinition{}, node, snap)}}
	return b, req, rt
}

func create(t *testing.T, b *Backend, r execution.Request) (*u.Unstructured, execution.Handle) {
	t.Helper()
	result, err := b.Ensure(t.Context(), r, execution.Handle{})
	if err != nil || !result.Complete {
		t.Fatalf("ensure %+v %v", result, err)
	}
	root, err := b.get(t.Context(), r, result.Handle)
	if err != nil {
		t.Fatal(err)
	}
	return root, result.Handle
}

func TestRecoveryAndNoReplacement(t *testing.T) {
	b, r, rt := fixture(t)
	ctx := t.Context()
	root, h := create(t, b, r)
	if err := b.Client.Delete(ctx, rt); err != nil {
		t.Fatal(err)
	}
	// The create response was lost. Recovery must not need a live runtime.
	_, again := create(t, b, r)
	if h != again || h.Primary.UID != "root-uid" {
		t.Fatal("unstable identity")
	}
	if err := b.Client.Delete(ctx, root); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Ensure(ctx, r, h); !errors.Is(err, execution.ErrResourceMissing) {
		t.Fatalf("missing bound resource: %v", err)
	}
	replacement := root.DeepCopy()
	replacement.SetResourceVersion("")
	replacement.SetUID("other")
	if err := b.Client.Create(ctx, replacement); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Observe(ctx, r, h); !errors.Is(err, execution.ErrIdentityConflict) {
		t.Fatalf("adopted replacement: %v", err)
	}
	if _, err := b.Stop(ctx, r, h); !errors.Is(err, execution.ErrIdentityConflict) {
		t.Fatalf("deleted replacement: %v", err)
	}
	r.Digest = "wrong"
	if _, err := b.Stop(ctx, r, execution.Handle{}); !errors.Is(err, execution.ErrIdentityConflict) {
		t.Fatalf("accepted wrong digest: %v", err)
	}
}

func TestRuntimePolicyAndDrift(t *testing.T) {
	for _, change := range []string{"uid", "spec", "excess", "runtime", "disabled", "elastic", "ttl", "token", "non-indexed", "dns"} {
		t.Run(change, func(t *testing.T) {
			b, r, rt := fixture(t)
			ctx := t.Context()
			in := r.Workload.TrainJob
			switch change {
			case "uid":
				in.RuntimeUID = "stale"
			case "spec":
				in.RuntimeDigest = "stale"
			case "excess":
				b.MaxGPUs = 367
			case "runtime":
				b.RuntimeName = "other"
			case "disabled":
				b.RuntimeName = ""
			default:
				if err := b.Reader.Get(ctx, client.ObjectKeyFromObject(rt), rt); err != nil {
					t.Fatal(err)
				}
				js := rt.Object["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
				switch change {
				case "elastic":
					rt.Object["spec"].(map[string]any)["mlPolicy"].(map[string]any)["torch"] = map[string]any{"elasticPolicy": map[string]any{}}
				case "ttl":
					js["ttlSecondsAfterFinished"] = int64(1)
				case "dns":
					js["network"] = map[string]any{"enableDNSHostnames": false}
				case "non-indexed":
					job := js["replicatedJobs"].([]any)[0].(map[string]any)
					if err := u.SetNestedField(job, "NonIndexed", "template", "spec", "completionMode"); err != nil {
						t.Fatal(err)
					}
				case "token":
					job := js["replicatedJobs"].([]any)[0].(map[string]any)
					if err := u.SetNestedField(job, true, "template", "spec", "template", "spec", "automountServiceAccountToken"); err != nil {
						t.Fatal(err)
					}
				}
				if err := b.Client.Update(ctx, rt); err != nil {
					t.Fatal(err)
				}
				if _, err := b.snapshot(ctx, r.Namespace); err == nil {
					t.Fatal("unsafe runtime accepted")
				}
			}
			if _, err := b.Ensure(ctx, r, execution.Handle{}); err == nil {
				t.Fatal("unexpected dispatch")
			}
		})
	}
}

func TestWorkerSummaryAndCleanup(t *testing.T) {
	b, r, _ := fixture(t)
	ctx := t.Context()
	root, h := create(t, b, r)
	r.Workload = execution.Workload{}
	putObject := func(obj client.Object) {
		t.Helper()
		if err := b.Client.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	set := object(JobSetGVK)
	set.SetName(root.GetName())
	set.SetNamespace(r.Namespace)
	set.SetUID("set")
	set.SetLabels(map[string]string{executionLabel: set.GetName()})
	set.SetOwnerReferences([]metav1.OwnerReference{*metav1.NewControllerRef(root, GVK)})
	putObject(set)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "node-0", Namespace: r.Namespace, UID: "job", Labels: map[string]string{jobSetLabel: set.GetName()}, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, JobSetGVK)}}}
	putObject(job)
	start := time.Unix(1710000000, 0).UTC()
	var pods []*corev1.Pod
	for i := range 46 {
		name := fmt.Sprintf("worker-%02d", i)
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name), Namespace: r.Namespace, Labels: map[string]string{jobSetLabel: set.GetName(), executionLabel: set.GetName()}, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(job, batchv1.SchemeGroupVersion.WithKind("Job"))}}}
		p.Spec.NodeName = "host"
		if i != 45 {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "node", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(start.Add(time.Duration(45-i) * time.Second))}}}}
		} else {
			p.Status.Phase = corev1.PodFailed
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "node", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{StartedAt: metav1.NewTime(start)}}}}
		}
		putObject(p)
		pods = append(pods, p)
	}
	o, err := b.Observe(ctx, r, h)
	if err != nil || o.Phase != "Running" || o.Stage != "WaitingForStartup" || o.Reason != "WorkerFailed" || o.StartedAt == nil || !o.StartedAt.Equal(start) || o.Workers == nil || *o.Workers != (execution.WorkerSummary{Desired: 46, Scheduled: 46, Ready: 45}) {
		t.Fatalf("worker aggregate: %+v %v", o, err)
	}
	if data, _ := json.Marshal(o); len(data) > 1024 {
		t.Fatalf("observation contains unbounded worker data: %d", len(data))
	}
	pods[0].OwnerReferences[0].UID = "unrelated"
	if err := b.Client.Update(ctx, pods[0]); err != nil {
		t.Fatal(err)
	}
	if o, err = b.Observe(ctx, r, h); err != nil || o.Available || o.Workers != nil || o.Handle.Primary != h.Primary {
		t.Fatalf("unverified worker evidence: %+v %v", o, err)
	}
	if update, err := b.Stop(ctx, r, execution.Handle{}); err != nil || update.Complete || update.Handle != h {
		t.Fatalf("stop before handle commit: %+v %v", update, err)
	}
	if err := b.Client.Delete(ctx, set); err != nil {
		t.Fatal(err)
	}
	if err := b.Client.Delete(ctx, job); err != nil {
		t.Fatal(err)
	}
	if update, err := b.Stop(ctx, r, h); err == nil || update.Complete {
		t.Fatal("orphaned workers lost")
	}
	delete(pods[0].Labels, jobSetLabel)
	if err := b.Client.Update(ctx, pods[0]); err != nil {
		t.Fatal(err)
	}
	for _, p := range pods[1:] {
		if err := b.Client.Delete(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	if update, err := b.Stop(ctx, r, h); err == nil || update.Complete {
		t.Fatal("missed orphan with only the training label")
	}
	if err := b.Client.Delete(ctx, pods[0]); err != nil {
		t.Fatal(err)
	}
	if update, err := b.Stop(ctx, r, h); err != nil || !update.Complete {
		t.Fatalf("cleanup failed %+v %v", update, err)
	}
}

func TestTerminalConditionsAndCollection(t *testing.T) {
	b, r, _ := fixture(t)
	ctx := t.Context()
	root, h := create(t, b, r)
	ack := execution.ResultAck{Key: r.Key, Primary: h.Primary, Phase: "Succeeded"}
	if _, err := b.Collect(ctx, r, h, ack); !errors.Is(err, execution.ErrResultUnconfirmed) {
		t.Fatal("collected nonterminal execution")
	}
	for _, tc := range []struct {
		conditions []string
		want       string
	}{
		{[]string{"Complete", "Failed"}, "Unknown"}, {[]string{"Failed"}, "Failed"}, {[]string{"Complete"}, "Succeeded"},
	} {
		var conditions []any
		for _, kind := range tc.conditions {
			conditions = append(conditions, map[string]any{"type": kind, "status": "True", "lastTransitionTime": "2026-12-21T08:00:00Z"})
		}
		root.Object["status"] = map[string]any{"conditions": conditions}
		if err := b.Client.Update(ctx, root); err != nil {
			t.Fatal(err)
		}
		o, err := b.Observe(ctx, r, h)
		if err != nil || o.Phase != tc.want || (tc.want != "Unknown" && o.FinishedAt == nil) {
			t.Fatalf("terminal %+v %v", o, err)
		}
		if tc.want != "Succeeded" {
			if _, err = b.Collect(ctx, r, h, ack); !errors.Is(err, execution.ErrResultUnconfirmed) {
				t.Fatal("collected mismatched outcome")
			}
		}
	}
	if u, err := b.Collect(ctx, r, h, ack); err != nil || u.Complete {
		t.Fatalf("start collect: %+v %v", u, err)
	}
	if u, err := b.Collect(ctx, r, h, ack); err != nil || !u.Complete {
		t.Fatalf("repeat collect: %+v %v", u, err)
	}
}
