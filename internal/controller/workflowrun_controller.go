// Package controller coordinates persisted DAG decisions and backend operations.
package controller

import (
	"context"
	"reflect"
	"time"

	milosv1 "github.com/wsq2333/milos/api/v1alpha1"
	"github.com/wsq2333/milos/internal/backends/trainjob"
	"github.com/wsq2333/milos/internal/execution"
	"github.com/wsq2333/milos/internal/resources"
	"github.com/wsq2333/milos/internal/workflow"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const Finalizer = "milos.example.io/execution-cleanup"
const pollInterval = 5 * time.Second

type WorkflowRunReconciler struct {
	client.Client
	// Reader bypasses the cache for cancellation intent and optimistic status updates.
	Reader    client.Reader
	Backend   execution.Backend
	TrainJobs *trainjob.Backend
	// Now is injectable for deterministic deadline tests; nil uses the wall clock.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=milos.example.io,resources=resourceprofiles,verbs=get
// +kubebuilder:rbac:groups=milos.example.io,resources=workflowruns,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=milos.example.io,resources=workflowruns/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=milos.example.io,resources=workflowruns/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *WorkflowRunReconciler) Reconcile(ctx context.Context, key ctrl.Request) (ctrl.Result, error) {
	run := &milosv1.WorkflowRun{}
	if err := r.Reader.Get(ctx, key.NamespacedName, run); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !run.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(run, Finalizer) {
			return ctrl.Result{}, nil
		}
		return r.stop(ctx, run, "Deleted")
	}
	if !controllerutil.ContainsFinalizer(run, Finalizer) {
		before := run.DeepCopy()
		controllerutil.AddFinalizer(run, Finalizer)
		err := r.Patch(ctx, run, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
		return ctrl.Result{RequeueAfter: time.Millisecond}, err
	}
	if workflow.Terminal(workflow.Phase(run.Status.Phase)) {
		return ctrl.Result{}, nil
	}
	if run.Spec.DesiredState == "Cancelled" {
		return r.stop(ctx, run, "UserCancelled")
	}
	timeout := run.Spec.ExecutionPolicy.WorkflowTimeoutSeconds
	if run.Status.StopReason != "" {
		return r.stop(ctx, run, run.Status.StopReason)
	}
	if timeout > 0 && !run.CreationTimestamp.IsZero() && !r.now().Before(run.CreationTimestamp.Add(time.Duration(timeout)*time.Second)) {
		return r.stop(ctx, run, "DeadlineExceeded")
	}
	nodes, digest, err := prepare(run)
	if err != nil {
		return r.invalid(ctx, run, err.Error())
	}
	if run.Status.DefinitionDigest != "" && run.Status.DefinitionDigest != digest {
		return r.invalid(ctx, run, "immutable execution inputs changed after initialization")
	}
	before := run.DeepCopy()
	if run.Status.DefinitionDigest == "" {
		resolved, resolveErr := resources.Resolve(ctx, r.Reader, run)
		if resolveErr != nil {
			return r.invalid(ctx, run, resolveErr.Error())
		}
		snapshot, resolveErr := r.TrainJobs.Resolve(ctx, run.Namespace, run.Spec.Definition.Nodes)
		if resolveErr != nil {
			return r.invalid(ctx, run, diagnostic(resolveErr.Error()))
		}
		run.Status.ResolvedTasks = resolved
		run.Status.DefinitionDigest = digest
		run.Status.ObservedGeneration = run.Generation
		run.Status.Phase = string(workflow.Running)
		run.Status.Nodes = make(map[string]milosv1.NodeStatus, len(nodes))
		for _, n := range run.Spec.Definition.Nodes {
			stage := "WaitingForDependencies"
			if len(n.Dependencies) == 0 {
				stage = "WaitingForParallelism"
			}
			s := milosv1.NodeStatus{Phase: string(workflow.Waiting), Stage: stage, StageSince: timestamp(r.now())}
			if n.TrainJob != nil {
				s.TrainingRuntime = snapshot
			}
			run.Status.Nodes[n.Name] = s
		}
		meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{Type: "Accepted", Status: metav1.ConditionTrue, Reason: "ValidDefinition", Message: "The execution contract is valid", ObservedGeneration: run.Generation})
		return r.save(ctx, before, run)
	}
	for _, node := range run.Spec.Definition.Nodes {
		if node.TrainJob != nil {
			st := run.Status.Nodes[node.Name]
			if st.TrainingRuntime == nil || !trainjob.VerifySnapshot(*st.TrainingRuntime) {
				return r.invalid(ctx, run, "missing or corrupt training runtime snapshot")
			}
			if st.ExecutionIntentRecorded && (st.Primary == nil || st.Decision == nil || st.Decision.ExecutionDigest != executionDigest(run, node.Name, st) || st.Decision.ResolvedTaskDigest != st.TrainingRuntime.Digest) {
				return r.invalid(ctx, run, "missing or corrupt training decision")
			}
		}
		if node.Requirements != nil {
			snap, ok := run.Status.ResolvedTasks[node.Name]
			if !ok || !resources.Verify(snap) {
				return r.invalid(ctx, run, "missing or corrupt resolved task snapshot")
			}
			st := run.Status.Nodes[node.Name]
			if st.ExecutionIntentRecorded && (st.Decision == nil || st.Decision.ExecutionDigest != executionDigest(run, node.Name, st)) {
				return r.invalid(ctx, run, "missing or corrupt execution decision")
			}
		}
	}
	// Commit observations before planning successors, including recovery after Create.
	for _, node := range run.Spec.Definition.Nodes {
		s := run.Status.Nodes[node.Name]
		if !s.ExecutionIntentRecorded || workflow.Terminal(workflow.Phase(s.Phase)) {
			continue
		}
		if s.StopReason != "" {
			update, stopErr := r.Backend.Stop(ctx, identityRequest(run, node, s), executionHandle(s))
			if stopErr != nil {
				s.Message = diagnostic(stopErr.Error())
			} else {
				applyHandle(&s, update.Handle)
				s.CleanupComplete = update.Complete
				s.Message = ""
				if update.Complete {
					s.Phase = string(workflow.Failed)
					setStage(&s, "Finished", r.now())
				}
			}
			run.Status.Nodes[node.Name] = s
			continue
		}
		observation, observeErr := r.Backend.Observe(ctx, identityRequest(run, node, s), executionHandle(s))
		s.Workers = nil
		if observeErr != nil {
			setStage(&s, "ObservationUnavailable", r.now())
			s.Reason, s.Message = "ObservationError", diagnostic(observeErr.Error())
		} else {
			applyHandle(&s, observation.Handle)
			s.Admission, s.Placement, s.ObservationSource, s.FailureClass = observation.Admission, observation.Placement, observation.Source, observation.FailureClass
			if w := observation.Workers; w != nil {
				s.Workers = &milosv1.WorkerSummary{Desired: w.Desired, Scheduled: w.Scheduled, Ready: w.Ready}
			}
			if observation.Available {
				if observation.Phase != "Unknown" {
					s.Phase = observation.Phase
				}
				if observation.StartedAt != nil && (s.StartedAt == nil || (node.TrainJob != nil && observation.StartedAt.Before(s.StartedAt.Time))) {
					s.StartedAt = timestamp(*observation.StartedAt)
				}
				if node.TrainJob != nil && s.StartedAt != nil && s.Phase == string(workflow.Submitted) {
					s.Phase = string(workflow.Running)
				}
				if observation.FinishedAt != nil {
					s.FinishedAt = timestamp(*observation.FinishedAt)
				}
			}
			stage := observation.Stage
			if stage == "" {
				stage = "ObservationUnavailable"
			}
			setStage(&s, stage, r.now())
			// NotCreated does not supersede the last failed creation diagnostic.
			// Clear it only when a resource or a more specific observation exists.
			if observation.Reason != "NotCreated" || s.Reason != "CreationError" {
				s.Reason, s.Message = observation.Reason, diagnostic(observation.Message)
			}
		}
		// Older runs cannot gain a timeout through spec mutation. Use creation time
		// conservatively if an older persisted intent has no timestamp.
		if s.IntentRecordedAt == nil {
			s.IntentRecordedAt = run.CreationTimestamp.DeepCopy()
		}
		total, runtime := nodeTimeouts(run.Spec.ExecutionPolicy.NodeTimeouts, node.Timeouts)
		if reason := nodeTimeoutReason(s, total, runtime, r.now()); reason != "" {
			s.StopReason, s.Reason, s.FailureClass = reason, reason, "Timeout"
			s.StopRequestedAt = timestamp(r.now())
			s.Phase = string(workflow.Cancelling)
			setStage(&s, "Stopping", r.now())
		}
		run.Status.Nodes[node.Name] = s
	}
	if !reflect.DeepEqual(before.Status, run.Status) {
		return r.save(ctx, before, run)
	}
	states := make(map[string]workflow.State, len(nodes))
	for name, s := range run.Status.Nodes {
		states[name] = workflow.State{Phase: workflow.Phase(s.Phase), Reserved: s.ExecutionIntentRecorded}
	}
	plan, err := workflow.Compute(nodes, states, int(run.Spec.ExecutionPolicy.Parallelism))
	if err != nil {
		return r.invalid(ctx, run, err.Error())
	}
	for _, name := range plan.Skipped {
		s := run.Status.Nodes[name]
		s.Phase, s.Reason = string(workflow.Skipped), "DependencyFailed"
		setStage(&s, "Finished", r.now())
		run.Status.Nodes[name] = s
	}
	for _, name := range plan.Ready {
		s := run.Status.Nodes[name]
		if s.TrainingRuntime != nil {
			s.Decision = &milosv1.ExecutionDecision{ResolvedTaskDigest: s.TrainingRuntime.Digest, ExecutionDigest: executionDigest(run, name, s), Reason: "TrainingRuntime"}
		} else if snap, ok := run.Status.ResolvedTasks[name]; ok {
			s.Decision = &milosv1.ExecutionDecision{ResolvedTaskDigest: snap.Digest, ExecutionDigest: executionDigest(run, name, s), Reason: "ExplicitProfile"}
		}
		s.ExecutionIntentRecorded = true
		s.IntentRecordedAt = timestamp(r.now())
		setStage(&s, "Creating", r.now())
		reservePrimary(run, name, &s)
		run.Status.Nodes[name] = s
	}
	for _, node := range run.Spec.Definition.Nodes {
		s := run.Status.Nodes[node.Name]
		if s.Phase != string(workflow.Waiting) || s.ExecutionIntentRecorded {
			continue
		}
		stage := "WaitingForParallelism"
		for _, dependency := range node.Dependencies {
			if run.Status.Nodes[dependency].Phase != string(workflow.Succeeded) {
				stage = "WaitingForDependencies"
				break
			}
		}
		setStage(&s, stage, r.now())
		run.Status.Nodes[node.Name] = s
	}
	run.Status.Phase = string(plan.Phase)
	// Persist reservations before Create. A crash replays the same execution identity.
	if !reflect.DeepEqual(before.Status, run.Status) {
		return r.save(ctx, before, run)
	}
	for _, node := range run.Spec.Definition.Nodes {
		s := run.Status.Nodes[node.Name]
		handle := executionHandle(s)
		if !s.ExecutionIntentRecorded || handle.Primary.UID != "" || s.StopReason != "" || workflow.Terminal(workflow.Phase(s.Phase)) {
			continue
		}
		update, err := r.Backend.Ensure(ctx, ensureRequest(run, node, s), handle)
		if err != nil {
			s.Reason, s.Message = "CreationError", diagnostic(err.Error())
			run.Status.Nodes[node.Name] = s
			if !reflect.DeepEqual(before.Status, run.Status) {
				if _, saveErr := r.save(ctx, before, run); saveErr != nil {
					return ctrl.Result{}, saveErr
				}
			}
			return ctrl.Result{}, err
		}
		applyHandle(&s, update.Handle)
		if update.Complete {
			s.Phase, s.Reason, s.Message = string(workflow.Submitted), "", ""
		}
		run.Status.Nodes[node.Name] = s
		return r.save(ctx, before, run)
	}
	if workflow.Terminal(workflow.Phase(run.Status.Phase)) {
		return ctrl.Result{}, nil
	}
	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

func (r *WorkflowRunReconciler) save(ctx context.Context, before, run *milosv1.WorkflowRun) (ctrl.Result, error) {
	err := r.Status().Patch(ctx, run, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	return ctrl.Result{RequeueAfter: time.Millisecond}, err
}

func (r *WorkflowRunReconciler) invalid(ctx context.Context, run *milosv1.WorkflowRun, message string) (ctrl.Result, error) {
	before := run.DeepCopy()
	meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{Type: "Accepted", Status: metav1.ConditionFalse, Reason: "InvalidDefinition", Message: message, ObservedGeneration: run.Generation})
	if reflect.DeepEqual(before.Status, run.Status) {
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}
	return r.save(ctx, before, run)
}

func (r *WorkflowRunReconciler) stop(ctx context.Context, run *milosv1.WorkflowRun, reason string) (ctrl.Result, error) {
	before := run.DeepCopy()
	if run.Status.StopReason == "" || run.Status.Phase != string(workflow.Cancelling) {
		run.Status.StopReason, run.Status.Phase = reason, string(workflow.Cancelling)
		return r.save(ctx, before, run)
	}
	if run.Status.Nodes == nil {
		run.Status.Nodes = map[string]milosv1.NodeStatus{}
	}
	complete := true
	for _, node := range run.Spec.Definition.Nodes {
		s := run.Status.Nodes[node.Name]
		if s.CleanupComplete {
			continue
		}
		if s.ExecutionIntentRecorded {
			update, err := r.Backend.Stop(ctx, identityRequest(run, node, s), executionHandle(s))
			if err != nil {
				if node.TrainJob == nil {
					return ctrl.Result{}, err
				}
				s.Message = diagnostic(err.Error())
				if !workflow.Terminal(workflow.Phase(s.Phase)) {
					s.Phase, s.Reason = string(workflow.Cancelling), "CleanupPending"
					setStage(&s, "Stopping", r.now())
				}
				complete = false
				run.Status.Nodes[node.Name] = s
				continue
			}
			if node.TrainJob != nil {
				s.Message = ""
				if s.Reason == "CleanupPending" {
					s.Reason = s.StopReason
				}
			}
			applyHandle(&s, update.Handle)
			s.CleanupComplete = update.Complete
		} else {
			s.CleanupComplete = true
		}
		complete = complete && s.CleanupComplete
		if !workflow.Terminal(workflow.Phase(s.Phase)) {
			s.Phase = string(workflow.Cancelling)
			setStage(&s, "Stopping", r.now())
			if s.CleanupComplete {
				s.Phase = string(workflow.Cancelled)
				if s.StopReason != "" {
					s.Phase = string(workflow.Failed)
				}
				setStage(&s, "Finished", r.now())
			}
		}
		run.Status.Nodes[node.Name] = s
	}
	if complete {
		if !run.DeletionTimestamp.IsZero() {
			controllerutil.RemoveFinalizer(run, Finalizer)
			err := r.Patch(ctx, run, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
			return ctrl.Result{}, err
		}
		run.Status.Phase = string(workflow.Cancelled)
		if run.Status.StopReason == "DeadlineExceeded" {
			run.Status.Phase = string(workflow.Failed)
		}
	}
	if !reflect.DeepEqual(before.Status, run.Status) {
		return r.save(ctx, before, run)
	}
	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

func (r *WorkflowRunReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&milosv1.WorkflowRun{}).Owns(&corev1.Pod{}).Complete(r)
}
