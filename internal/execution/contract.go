// Package execution defines the backend lifecycle boundary, not DAG policy.
package execution

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	TrainJobBackend   = "trainjob"
	NativeBackend     = "native-pod"
	KueueBackend      = "kueue-pod"
	MultiKueueBackend = "multikueue-pod"
)

var (
	ErrIdentityConflict  = errors.New("execution identity conflict")
	ErrResourceMissing   = errors.New("previously bound execution resource is missing")
	ErrResultUnconfirmed = errors.New("terminal result is not acknowledged")
)

type Key struct {
	WorkflowUID        types.UID
	NodeID             string
	Attempt            int32
	DispatchGeneration int32
}

type Configuration struct {
	Backend        string
	Scheduler      string
	QueueName      string
	VolcanoQueue   string
	AdmissionCheck string
	WorkerClusters []string
}

// Workload holds the typed input for Ensure. Pod is the only v1 payload.
type Workload struct {
	Pod      *corev1.PodSpec
	TrainJob *TrainJobInput
}

// TrainJobInput is the complete creation payload, independent of Trainer client libraries.
type TrainJobInput struct {
	RuntimeRef     string
	RuntimeUID     string
	RuntimeDigest  string
	NumNodes       int32
	NumProcPerNode int32
	Image          string
	Command, Args  []string
	Env            []corev1.EnvVar
	Resources      corev1.ResourceRequirements
	Volumes        []corev1.Volume
	Mounts         []corev1.VolumeMount
}

type WorkerSummary struct {
	Desired, Scheduled, Ready int32
}

type Request struct {
	Configuration   Configuration
	Key             Key
	Namespace       string
	WorkflowName    string
	OwnerAPIVersion string
	Digest          string
	Workload        Workload
}

// ResourceRef identifies the primary object in the request namespace.
// The name is reserved before creation. UID is bound after verification.
type ResourceRef struct {
	APIVersion string
	Kind       string
	Name       string
	UID        types.UID
}

// Handle is persisted by the coordinator; it contains no live API objects.
// Optional fields bind admission, scheduling and remote execution resources.
type Handle struct {
	Primary           ResourceRef
	WorkloadName      string
	WorkloadUID       types.UID
	PodGroupUID       types.UID
	WorkerCluster     string
	WorkerPodUID      types.UID
	WorkerWorkloadUID types.UID
}

type Observation struct {
	Workers      *WorkerSummary
	Stage        string
	Message      string
	StartedAt    *time.Time
	FinishedAt   *time.Time
	Admission    string
	Placement    string
	Source       string
	Handle       Handle
	Phase        string
	Reason       string
	Available    bool
	FailureClass string
}

type Update struct {
	Handle       Handle
	Complete     bool
	RequeueAfter time.Duration
}

// ResultAck is constructed only after the result has been committed to status.
type ResultAck struct {
	Key     Key
	Primary ResourceRef
	Phase   string
}

// Confirms binds a terminal result to the exact execution and primary object.
// Backends still verify live terminal evidence and any remote associations.
func (a ResultAck) Confirms(key Key, h Handle) bool {
	return a.Key == key && a.Primary == h.Primary &&
		a.Primary.APIVersion != "" && a.Primary.Kind != "" && a.Primary.Name != "" && a.Primary.UID != "" &&
		(a.Phase == "Succeeded" || a.Phase == "Failed")
}

type Backend interface {
	Ensure(context.Context, Request, Handle) (Update, error)
	Observe(context.Context, Request, Handle) (Observation, error)
	Stop(context.Context, Request, Handle) (Update, error)
	Collect(context.Context, Request, Handle, ResultAck) (Update, error)
}
