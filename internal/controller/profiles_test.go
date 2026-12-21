package controller

import (
	"reflect"
	"testing"

	v1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/backends/nativepod"
	executionpod "github.com/wsq2333/milos/internal/pod"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMissingProfileBlocksWholeWorkflow(t *testing.T) {
	h := newHarness(t)
	r := h.run()
	r.Spec.Definition.Nodes[1].Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "missing"}}
	if err := h.c.Update(h.ctx, r); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		h.step()
	}
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 0 || h.run().Status.DefinitionDigest != "" {
		t.Fatal("partially executed unresolved workflow")
	}
	p := &v1.ResourceProfile{ObjectMeta: metav1.ObjectMeta{Name: "missing", Namespace: "default"}, Spec: v1.ResourceProfileSpec{NodeSelector: map[string]string{"hardware.example/model": "h20"}}}
	if err := h.c.Create(h.ctx, p); err != nil {
		t.Fatal(err)
	}
	h.step()
	if len(h.run().Status.ResolvedTasks) != 1 {
		t.Fatal("did not recover after profile publication")
	}
}

func TestProfileReplayAfterSourceRemoval(t *testing.T) {
	for _, checkpoint := range []string{"snapshot", "intent", "created before handle"} {
		for _, replace := range []bool{false, true} {
			name := checkpoint + "/deleted"
			if replace {
				name = checkpoint + "/replaced"
			}
			t.Run(name, func(t *testing.T) {
				h := newHarness(t)
				r := h.run()
				r.Spec.Definition.Nodes[0].Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "gpu"}}
				r.Spec.Definition.Nodes[0].Container.Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}
				if err := h.c.Update(h.ctx, r); err != nil {
					t.Fatal(err)
				}
				profile := &v1.ResourceProfile{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "default"}, Spec: v1.ResourceProfileSpec{
					NodeSelector: map[string]string{"hardware.example/model": "original"},
					Tolerations:  []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
				}}
				if err := h.c.Create(h.ctx, profile); err != nil {
					t.Fatal(err)
				}
				h.until(func(r *v1.WorkflowRun) bool { return r.Status.DefinitionDigest != "" })
				snapshot := h.run().Status.ResolvedTasks["prepare"]
				if checkpoint != "snapshot" {
					h.until(func(r *v1.WorkflowRun) bool { return r.Status.Nodes["prepare"].ExecutionIntentRecorded })
				}
				r = h.run()
				before := ensureRequest(r, r.Spec.Definition.Nodes[0], r.Status.Nodes["prepare"])
				var created *corev1.Pod
				if checkpoint == "created before handle" {
					b := &nativepod.Backend{Client: h.c, Reader: h.c}
					if _, err := b.Ensure(h.ctx, before, executionHandle(r.Status.Nodes["prepare"])); err != nil {
						t.Fatal(err)
					}
					if h.run().Status.Nodes["prepare"].PodUID != "" || len(h.pods()) != 1 {
						t.Fatal("expected an existing Pod with an uncommitted handle")
					}
					created = h.pods()[0].DeepCopy()
				} else if len(h.pods()) != 0 {
					t.Fatal("Pod created before the intended crash point")
				}
				if err := h.c.Delete(h.ctx, profile); err != nil {
					t.Fatal(err)
				}
				if replace {
					replacement := &v1.ResourceProfile{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "default"}, Spec: v1.ResourceProfileSpec{NodeSelector: map[string]string{"hardware.example/model": "replacement"}}}
					if err := h.c.Create(h.ctx, replacement); err != nil {
						t.Fatal(err)
					}
				}
				// Each step constructs a fresh reconciler and backend.
				h.waitPod("prepare")
				r = h.run()
				after := ensureRequest(r, r.Spec.Definition.Nodes[0], r.Status.Nodes["prepare"])
				if checkpoint == "snapshot" {
					// Intent commits the execution digest after the earlier snapshot.
					before.Digest = r.Status.Nodes["prepare"].Decision.ExecutionDigest
				}
				if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(snapshot, r.Status.ResolvedTasks["prepare"]) {
					t.Fatal("replay changed the request or persisted snapshot")
				}
				pods := h.pods()
				if len(pods) != 1 || pods[0].Name != r.Status.Nodes["prepare"].PodName || string(pods[0].UID) != r.Status.Nodes["prepare"].PodUID {
					t.Fatal("replay did not bind exactly one Pod")
				}
				if created != nil && !reflect.DeepEqual(created, &pods[0]) {
					t.Fatal("recovery replaced or modified the existing Pod")
				}
				expected := executionpod.Build(before)
				if !reflect.DeepEqual(pods[0].Spec, expected.Spec) || !reflect.DeepEqual(pods[0].Annotations, expected.Annotations) || !reflect.DeepEqual(pods[0].OwnerReferences, expected.OwnerReferences) {
					t.Fatal("Pod shape or identity changed after restart")
				}
				if pods[0].Spec.NodeSelector["hardware.example/model"] != "original" || pods[0].Spec.Containers[0].Resources.Requests.Cpu().Cmp(resource.MustParse("4")) != 0 {
					t.Fatal("persisted profile constraints were not applied")
				}
				r.Spec.DesiredState = "Cancelled"
				if err := h.c.Update(h.ctx, r); err != nil {
					t.Fatal(err)
				}
				h.until(func(r *v1.WorkflowRun) bool { return r.Status.Phase == "Cancelled" })
				if len(h.pods()) != 0 || !h.run().Status.Nodes["prepare"].CleanupComplete {
					t.Fatal("cleanup depended on the removed source profile")
				}
			})
		}
	}
}

func TestInvalidPersistedProfileBlocksCreation(t *testing.T) {
	for _, damage := range []string{"missing snapshot", "corrupt snapshot", "missing decision", "corrupt decision"} {
		t.Run(damage, func(t *testing.T) {
			h := newHarness(t)
			r := h.run()
			r.Spec.Definition.Nodes[0].Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "gpu"}}
			if err := h.c.Update(h.ctx, r); err != nil {
				t.Fatal(err)
			}
			p := &v1.ResourceProfile{ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "default"}, Spec: v1.ResourceProfileSpec{NodeSelector: map[string]string{"hardware.example/model": "large"}}}
			if err := h.c.Create(h.ctx, p); err != nil {
				t.Fatal(err)
			}
			h.until(func(r *v1.WorkflowRun) bool { return r.Status.Nodes["prepare"].ExecutionIntentRecorded })
			r = h.run()
			switch damage {
			case "missing snapshot":
				delete(r.Status.ResolvedTasks, "prepare")
			case "corrupt snapshot":
				snap := r.Status.ResolvedTasks["prepare"]
				snap.Constraints.NodeSelector["hardware.example/model"] = "other"
				r.Status.ResolvedTasks["prepare"] = snap
			case "missing decision":
				s := r.Status.Nodes["prepare"]
				s.Decision = nil
				r.Status.Nodes["prepare"] = s
			case "corrupt decision":
				r.Status.Nodes["prepare"].Decision.ExecutionDigest = "corrupt"
			}
			if err := h.c.Status().Update(h.ctx, r); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				h.step()
			}
			if len(h.pods()) != 0 {
				t.Fatal("invalid persisted inputs dispatched")
			}
			conditions := h.run().Status.Conditions
			if len(conditions) != 1 || conditions[0].Status != metav1.ConditionFalse || conditions[0].Reason != "InvalidDefinition" {
				t.Fatalf("invalid persisted inputs were not reported: %+v", conditions)
			}
		})
	}
}

func TestCancelProfiledExecutionAfterSnapshotLoss(t *testing.T) {
	h := newHarness(t)
	r := h.run()
	r.Spec.Definition.Nodes[0].Requirements = &v1.TaskRequirements{ProfileRef: v1.ProfileReference{Name: "gpu"}}
	if err := h.c.Update(h.ctx, r); err != nil {
		t.Fatal(err)
	}
	profile := &v1.ResourceProfile{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu", Namespace: "default"},
		Spec:       v1.ResourceProfileSpec{NodeSelector: map[string]string{"hardware.example/model": "large"}},
	}
	if err := h.c.Create(h.ctx, profile); err != nil {
		t.Fatal(err)
	}
	h.waitPod("prepare")
	r = h.run()
	r.Status.ResolvedTasks = nil
	if err := h.c.Status().Update(h.ctx, r); err != nil {
		t.Fatal(err)
	}
	r = h.run()
	req := identityRequest(r, r.Spec.Definition.Nodes[0], r.Status.Nodes["prepare"])
	if req.Workload.Pod != nil || req.Digest != r.Status.Nodes["prepare"].Decision.ExecutionDigest {
		t.Fatal("cleanup must use the committed decision without a compiled workload")
	}
	r.Spec.DesiredState = "Cancelled"
	if err := h.c.Update(h.ctx, r); err != nil {
		t.Fatal(err)
	}
	h.until(func(r *v1.WorkflowRun) bool { return r.Status.Phase == "Cancelled" })
	if len(h.pods()) != 0 || !h.run().Status.Nodes["prepare"].CleanupComplete {
		t.Fatal("lost profile snapshot prevented cleanup")
	}
}
