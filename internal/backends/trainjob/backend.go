package trainjob

import (
	"context"
	"fmt"
	"time"

	"github.com/wsq2333/milos/internal/execution"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	u "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	identityAnnotation = "milos.example.io/execution-identity"
	digestAnnotation   = "milos.example.io/definition-digest"
	executionLabel     = "milos.example.io/trainjob"
	jobSetLabel        = "jobset.sigs.k8s.io/jobset-name"
)

var _ execution.Backend = (*Backend)(nil)

func build(r execution.Request) (*u.Unstructured, error) {
	in := r.Workload.TrainJob
	name := Ref(r.Key).Name
	labels := map[string]any{executionLabel: name}
	trainer := map[string]any{"numNodes": int64(in.NumNodes), "numProcPerNode": int64(in.NumProcPerNode), "image": in.Image}
	for field, val := range map[string]any{"resourcesPerNode": in.Resources, "command": in.Command, "args": in.Args, "env": in.Env} {
		if field == "env" && len(in.Env) == 0 {
			continue
		}
		if err := put(trainer, field, val); err != nil {
			return nil, err
		}
	}
	override := map[string]any{"targetJobs": []any{map[string]any{"name": "node"}}, "metadata": map[string]any{"labels": labels}}
	if len(in.Mounts) > 0 {
		container := map[string]any{"name": "node"}
		if err := put(container, "volumeMounts", in.Mounts); err != nil {
			return nil, err
		}
		spec := map[string]any{"containers": []any{container}}
		if err := put(spec, "volumes", in.Volumes); err != nil {
			return nil, err
		}
		override["spec"] = spec
	}
	obj := object(GVK)
	obj.SetName(name)
	obj.SetNamespace(r.Namespace)
	obj.SetLabels(map[string]string{executionLabel: name, "app.kubernetes.io/managed-by": "milos"})
	obj.SetAnnotations(map[string]string{identityAnnotation: r.Key.Identity(), digestAnnotation: r.Digest})
	controller, block := true, true
	obj.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: r.OwnerAPIVersion, Kind: "WorkflowRun", Name: r.WorkflowName, UID: r.Key.WorkflowUID, Controller: &controller, BlockOwnerDeletion: &block}})
	obj.Object["spec"] = map[string]any{"runtimeRef": map[string]any{"apiGroup": RuntimeGVK.Group, "kind": RuntimeGVK.Kind, "name": in.RuntimeRef},
		"trainer": trainer, "labels": labels, "podTemplateOverrides": []any{override}}
	return obj, nil
}

func put(dest map[string]any, field string, value any) error {
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&struct {
		Value any `json:"value"`
	}{value})
	if err == nil {
		dest[field] = obj["value"]
	}
	return err
}

func (b *Backend) get(ctx context.Context, r execution.Request, h execution.Handle) (*u.Unstructured, error) {
	ref := Ref(r.Key)
	ref.UID = h.Primary.UID
	if h.Primary != (execution.ResourceRef{}) && h.Primary != ref {
		return nil, execution.ErrIdentityConflict
	}
	obj := object(GVK)
	if err := b.Reader.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: ref.Name}, obj); err != nil {
		return nil, err
	}
	owner := metav1.GetControllerOf(obj)
	a := obj.GetAnnotations()
	if obj.GetUID() == "" || (ref.UID != "" && ref.UID != obj.GetUID()) || owner == nil || owner.UID != r.Key.WorkflowUID || owner.Kind != "WorkflowRun" || owner.Name != r.WorkflowName || owner.APIVersion != r.OwnerAPIVersion ||
		a[identityAnnotation] != r.Key.Identity() || r.Digest == "" || a[digestAnnotation] != r.Digest {
		return nil, execution.ErrIdentityConflict
	}
	return obj, nil
}

func bind(h execution.Handle, k execution.Key, obj *u.Unstructured) execution.Handle {
	h.Primary = Ref(k)
	h.Primary.UID = obj.GetUID()
	return h
}

func (b *Backend) Ensure(ctx context.Context, r execution.Request, h execution.Handle) (execution.Update, error) {
	in := r.Workload.TrainJob
	if in == nil || r.Workload.Pod != nil || r.Digest == "" {
		return execution.Update{}, fmt.Errorf("invalid TrainJob creation input")
	}
	obj, err := b.get(ctx, r, h)
	if apierrors.IsNotFound(err) {
		if h.Primary.UID != "" {
			return execution.Update{}, execution.ErrResourceMissing
		}
		if err := b.checkPolicy(in.RuntimeRef, in.NumNodes, in.NumProcPerNode); err != nil {
			return execution.Update{}, err
		}
		snap, e := b.snapshot(ctx, r.Namespace)
		if e != nil {
			return execution.Update{}, e
		}
		if in.RuntimeUID != snap.UID || in.RuntimeDigest != snap.SpecDigest {
			return execution.Update{}, fmt.Errorf("TrainingRuntime %q changed after acceptance", in.RuntimeRef)
		}
		obj, e = build(r)
		if e != nil {
			return execution.Update{}, e
		}
		err = b.Client.Create(ctx, obj, client.FieldValidation("Strict"))
		if apierrors.IsAlreadyExists(err) {
			obj, err = b.get(ctx, r, h)
		}
	}
	if err != nil {
		return execution.Update{}, err
	}
	if obj.GetDeletionTimestamp() != nil || obj.GetUID() == "" {
		return execution.Update{}, fmt.Errorf("TrainJob unavailable or terminating")
	}
	return execution.Update{Handle: bind(h, r.Key, obj), Complete: true}, nil
}

func (b *Backend) Stop(ctx context.Context, r execution.Request, h execution.Handle) (execution.Update, error) {
	obj, err := b.get(ctx, r, h)
	if err == nil {
		h = bind(h, r.Key, obj)
		if obj.GetDeletionTimestamp() == nil {
			uid := obj.GetUID()
			err = b.Client.Delete(ctx, obj, client.Preconditions{UID: &uid}, client.PropagationPolicy(metav1.DeletePropagationForeground))
			if err != nil && !apierrors.IsNotFound(err) {
				return execution.Update{}, err
			}
		}
		return execution.Update{Handle: h, RequeueAfter: 2 * time.Second}, nil
	}
	if !apierrors.IsNotFound(err) {
		return execution.Update{}, err
	}
	// Foreground deletion alone cannot account for every descendant. A matching
	// orphan is a blocker even when its owner chain can no longer be reconstructed.
	children, err := b.list(ctx, r)
	if err != nil {
		return execution.Update{}, err
	}
	if children.set != nil || len(children.jobs) > 0 || len(children.pods) > 0 {
		return execution.Update{}, fmt.Errorf("waiting for remaining TrainJob descendants")
	}
	// A Pod may retain the template label after losing its JobSet label.
	orphans := &corev1.PodList{}
	if err := b.Reader.List(ctx, orphans, client.InNamespace(r.Namespace), client.MatchingLabels{executionLabel: Ref(r.Key).Name}, client.Limit(1)); err != nil {
		return execution.Update{}, err
	}
	if len(orphans.Items) > 0 {
		return execution.Update{}, fmt.Errorf("waiting for remaining TrainJob worker Pods")
	}
	return execution.Update{Handle: h, Complete: true}, nil
}

func (b *Backend) Collect(ctx context.Context, r execution.Request, h execution.Handle, ack execution.ResultAck) (execution.Update, error) {
	if !ack.Confirms(r.Key, h) {
		return execution.Update{}, execution.ErrResultUnconfirmed
	}
	obj, err := b.get(ctx, r, h)
	if err != nil && !apierrors.IsNotFound(err) {
		return execution.Update{}, err
	}
	if err == nil {
		phase, _ := terminal(obj)
		if phase != ack.Phase {
			return execution.Update{}, execution.ErrResultUnconfirmed
		}
	}
	return b.Stop(ctx, r, h)
}
