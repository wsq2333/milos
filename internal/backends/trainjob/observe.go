package trainjob

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/wsq2333/milos/internal/execution"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	u "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type descendants struct {
	set  *u.Unstructured
	jobs []batchv1.Job
	pods []corev1.Pod
}

// Trainer names its JobSet after the TrainJob. JobSet stamps this name on
// both Jobs and Pods. Labels narrow the query, controller UIDs establish ownership.
func (b *Backend) list(ctx context.Context, r execution.Request) (descendants, error) {
	var d descendants
	name := Ref(r.Key).Name
	set := object(JobSetGVK)
	err := b.Reader.Get(ctx, types.NamespacedName{Namespace: r.Namespace, Name: name}, set)
	if err == nil {
		d.set = set
	} else if !apierrors.IsNotFound(err) {
		return d, err
	}
	opts := []client.ListOption{client.InNamespace(r.Namespace), client.MatchingLabels{jobSetLabel: name}}
	jobs := &batchv1.JobList{}
	if err = b.Reader.List(ctx, jobs, opts...); err != nil {
		return d, err
	}
	pods := &corev1.PodList{}
	if err = b.Reader.List(ctx, pods, opts...); err != nil {
		return d, err
	}
	d.jobs, d.pods = jobs.Items, pods.Items
	return d, nil
}

func owned(child, parent metav1.Object, gvk schema.GroupVersionKind) bool {
	owner := metav1.GetControllerOf(child)
	return owner != nil && owner.APIVersion == gvk.GroupVersion().String() && owner.Kind == gvk.Kind &&
		owner.Name == parent.GetName() && owner.UID != "" && owner.UID == parent.GetUID()
}

func (d descendants) verify(root *u.Unstructured) bool {
	if d.set == nil {
		return len(d.jobs) == 0 && len(d.pods) == 0
	}
	if !owned(d.set, root, GVK) || d.set.GetLabels()[executionLabel] != root.GetName() || len(d.jobs) > 1 {
		return false
	}
	for i := range d.jobs {
		if !owned(&d.jobs[i], d.set, JobSetGVK) {
			return false
		}
	}
	for i := range d.pods {
		if len(d.jobs) != 1 || !owned(&d.pods[i], &d.jobs[0], batchv1.SchemeGroupVersion.WithKind("Job")) || d.pods[i].Labels[executionLabel] != root.GetName() {
			return false
		}
	}
	return true
}

// A duplicated or contradictory terminal condition is not a result.
func terminal(obj *u.Unstructured) (string, *time.Time) {
	conditions, _, _ := u.NestedSlice(obj.Object, "status", "conditions")
	var phase string
	var when *time.Time
	for _, raw := range conditions {
		c, _ := raw.(map[string]any)
		if c["status"] != "True" || (c["type"] != "Complete" && c["type"] != "Failed") {
			continue
		}
		if phase != "" {
			return "Unknown", nil
		}
		phase = "Failed"
		if c["type"] == "Complete" {
			phase = "Succeeded"
		}
		if ts, ok := c["lastTransitionTime"].(string); ok {
			if t, err := time.Parse(time.RFC3339Nano, ts); err == nil && !t.IsZero() {
				when = &t
			}
		}
	}
	return phase, when
}

func (b *Backend) Observe(ctx context.Context, r execution.Request, h execution.Handle) (execution.Observation, error) {
	o := execution.Observation{Source: "TrainJob", Admission: "NotRequired", Placement: "Local", Handle: h, Phase: "Unknown", Stage: "ObservationUnavailable"}
	root, err := b.get(ctx, r, h)
	if apierrors.IsNotFound(err) {
		o.Reason = "ResourceMissing"
		if h.Primary.UID == "" {
			o.Reason, o.Stage = "NotCreated", "Creating"
		}
		return o, nil
	}
	if err != nil {
		return o, err
	}
	o.Handle = bind(h, r.Key, root)
	if root.GetDeletionTimestamp() != nil {
		o.Reason = "TrainJobDeleting"
		return o, nil
	}
	desired, ok, _ := u.NestedInt64(root.Object, "spec", "trainer", "numNodes")
	if !ok || desired < 1 || desired > 1<<31-1 {
		o.Reason = "InvalidWorkerCount"
		return o, nil
	}
	children, err := b.list(ctx, r)
	if err != nil || !children.verify(root) || int64(len(children.pods)) > desired {
		o.Reason = "WorkerObservationUnavailable"
		if err != nil {
			o.Message = err.Error()
		} else {
			o.Message = "incomplete or ambiguous worker ownership"
		}
		return o, nil
	}
	o.Available = true
	o.Workers = &execution.WorkerSummary{Desired: int32(desired)}
	// A stable order prevents list ordering alone from changing the persisted blocker.
	slices.SortFunc(children.pods, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	for i := range children.pods {
		observeWorker(&o, &children.pods[i])
	}
	phase, finished := terminal(root)
	switch phase {
	case "Unknown":
		o.Reason = "ConflictingConditions"
	case "Succeeded", "Failed":
		o.Phase, o.Stage, o.FinishedAt = phase, "Finished", finished
		o.Reason, o.Message = "TrainJob"+phase, ""
	default:
		o.Phase, o.Stage = "Submitted", "WaitingForStartup"
		if o.StartedAt != nil {
			o.Phase = "Running"
		}
		if o.Workers.Scheduled < o.Workers.Desired {
			o.Stage = "WaitingForScheduling"
		} else if o.Workers.Ready == o.Workers.Desired && o.StartedAt != nil {
			o.Stage = "Running"
		}
		if o.Reason == "" && o.Stage != "Running" {
			o.Reason = "WaitingForWorkers"
		}
	}
	return o, nil
}

func observeWorker(o *execution.Observation, p *corev1.Pod) {
	if p.Spec.NodeName != "" {
		o.Workers.Scheduled++
	}
	ready := false
	reason, message := "", ""
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			ready = true
		}
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse {
			reason, message = c.Reason, c.Message
		}
	}
	if ready {
		o.Workers.Ready++
	}
	for _, c := range p.Status.ContainerStatuses {
		if c.Name != "node" {
			continue
		}
		var start time.Time
		switch {
		case c.State.Running != nil:
			start = c.State.Running.StartedAt.Time
		case c.State.Terminated != nil:
			start = c.State.Terminated.StartedAt.Time
		case c.State.Waiting != nil:
			reason, message = c.State.Waiting.Reason, c.State.Waiting.Message
		}
		if !start.IsZero() && (o.StartedAt == nil || start.Before(*o.StartedAt)) {
			o.StartedAt = &start
		}
	}
	if p.Status.Phase == corev1.PodFailed {
		reason, message = "WorkerFailed", p.Status.Reason
	}
	if !ready && reason == "" {
		reason = "WorkerNotReady"
	}
	if (reason != "" && o.Reason == "") || (reason == "WorkerFailed" && o.Reason != "WorkerFailed") {
		o.Reason, o.Message = fmt.Sprintf("%.128s", reason), fmt.Sprintf("%s: %.768s", p.Name, message)
	}
}
