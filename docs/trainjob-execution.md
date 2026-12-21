# One DAG node per distributed training run

Phase 2 implements an opt-in local backend for fixed-size PyTorch training.
The default v1 Pod contract and the four [backend operations](execution-abstraction.md)
remain unchanged. The examples use the existing WorkflowRun API group.
The execution contract version changes inside the spec.

## Enable training

1. Install [Kubeflow Trainer v2.1.0](https://github.com/kubeflow/trainer/tree/v2.1.0)
   and [JobSet v0.10.1](https://github.com/kubernetes-sigs/jobset/tree/v0.10.1)
   with their webhooks. These are the schema versions used in isolated tests.
2. Upgrade the WorkflowRun CRD and all Milos controllers before allowing v2
   submissions. In the execution namespace, install the versioned
   [TrainingRuntime](../config/samples/trainingruntime.yaml) and the optional
   [Role and binding](../deploy/rbac/trainjob/bindings.yaml). Set the Role and
   RoleBinding namespaces and the controller ServiceAccount subject explicitly.
   Restrict edits to runtimes and execution resources to trusted operators.
3. Append these controller arguments to allow one runtime and up to 16 GPUs
   **per TrainJob**. Parallel groups can consume more in aggregate. Use cluster
   quotas for namespace limits.

   ```text
   --enable-trainjob
   --trainjob-runtime=torch-ddp-v1
   --trainjob-max-gpus=16
   ```

4. Adapt the [mixed WorkflowRun](../config/samples/trainjob.yaml). Replace both
   application image references with an image containing torchrun, train.py and
   evaluate.py. Provision a shared writable PVC and match the claim name.
   Submit the WorkflowRun directly. The authoring CLI currently emits v1 only.

With training disabled the controller skips Trainer discovery and needs no
extra RBAC. Enabled controllers check required OpenAPI fields at startup.
Checks do not verify controller versions, admission behavior or GPU capacity.
Before rollback, block new v2 submissions and drain and remove existing v2 runs
with the capable controller. Keep its permissions and upstream APIs until
finalizer cleanup completes.

## Decision

Let a node describe **what runs** and the workflow describe **how it is scheduled**.
A 14-worker training run consumes one DAG slot, produces one result and owns one
TrainJob. Eight processes per worker produce 112 ranks. Trainer and JobSet
manage membership. Milos never starts a launcher Pod, assigns ranks, or creates
individual training Jobs.

Keep the [planner](../internal/workflow/planner.go), single controller,
WorkflowRun persistence and four backend operations. A DAG of independent workers
would let partial success, failure and cancellation escape the training group.
A generic manifest executor would make every new resource's completion and
ownership rules a user responsibility. Use two explicit workload types instead.

```mermaid
flowchart TD
    P[DAG planner] --> C[WorkflowRun reconciler]
    C -->|Persist intent and replay decision| S[WorkflowRun status]
    C -->|One request per node| R[Backend router]
    R --> B[Existing Pod backends]
    R --> T[TrainJob backend]
    B --> Pod
    T --> J[TrainJob]
    J -->|Kubeflow Trainer| JS[JobSet]
    JS --> W[Jobs and worker Pods]
    B -->|Observation| C
    T -->|Observation| C
```

## WorkflowRun contract

The following fragment uses CPU preparation, two training workers and a single GPU for evaluation.

```yaml
spec:
  execution:
    contractVersion: v2
    admission: {provider: None}
    placement: {provider: Local}
    scheduler: {name: default-scheduler}
  definition:
    nodes:
      - name: prepare
        container: {image: "example/data:v1", command: ["prepare"]}
      - name: train
        dependencies: [prepare]
        timeouts: {totalSeconds: 14400, runSeconds: 10800}
        trainJob:
          runtimeRef: torch-ddp-v1
          numNodes: 2
          numProcPerNode: 8
        container:
          image: example/train:v1
          command: ["torchrun"]
          args: ["train.py"]
          resources:
            requests: {nvidia.com/gpu: "8"}
            limits: {nvidia.com/gpu: "8"}
      - name: evaluate
        dependencies: [train]
        container:
          image: example/eval:v1
          command: ["evaluate"]
          resources: {limits: {nvidia.com/gpu: "1"}}
```

* **v1 stays unchanged.** Preserve the existing default and all supported Pod
  combinations. Require the existing backend field for v1 only. Reject
  `trainJob` on v1. Enforce the combinations in CRD validation and the controller.
* **v2 omits backend.** A node with no `trainJob` uses a Pod. The router derives
  the adapter from workload type and the three scheduling axes. Resolve
  the existing native route for Pod validation and profile resolution
  without rewriting the submitted spec or changing its digest. Start with
  None / Local / default-scheduler only. Reject unsupported combinations before
  reserving any node. A separate version prevents older controllers from
  treating training as a single Pod. No new WorkflowRun API group or CRD.
* **Fixed homogeneous Torch workers.** Require positive counts, one process per
  requested `nvidia.com/gpu` and equal integer GPU requests and limits per worker.
  Milos checks `numNodes × numProcPerNode` against the per-group cap and
  rejects other extended device resources. Worker counts refer to Pods.
  They do not imply a specific number of physical hosts. The default scheduler provides no Milos guarantee of
  gang placement, distinct hosts or network locality. Require a total timeout
  for training to bound partial allocation.

## Implementation boundaries

| Boundary | Change |
| --- | --- |
| `internal/workload` | Keep CompilePod. Add pure CompileTrainJob. Return exactly one typed payload, PodSpec or a small TrainJob input. No client, raw patches or plugin registry. |
| `internal/execution` | Keep Key, configuration, owner and digest. Give Handle a primary reference containing API version, kind, name and UID. Use the same reference in ResultAck. Preserve auxiliary Kueue, Volcano and remote identities. |
| `internal/controller` | Reserve the deterministic primary name, persist intent and decision, then test primary UID for binding. Route cleanup from persisted identity without recompilation or live profile/runtime resolution. |
| `internal/backends` | Extend the existing router. Only the TrainJob adapter translates typed inputs into unstructured Trainer objects and interprets descendants. |

Map legacy Pod status fields to the primary reference at the persistence
boundary. Keep writing those fields for Pods. Store a new primary reference
only for TrainJobs. Never put a TrainJob UID in `workloadUID` (Kueue) or
`workerPodUID` (remote execution). Preserve v1 JSON, digests, names and
profile snapshots. No per-rank objects in WorkflowRun status.

## Runtime and compiler boundary

Target [Trainer v2.1.0 TrainJob fields](https://github.com/kubeflow/trainer/blob/v2.1.0/pkg/apis/trainer/v1alpha1/trainjob_types.go)
(`trainer.kubeflow.org/v1alpha1`) with one allowlisted, namespaced
TrainingRuntime per controller. Use an indexed Job so torchrun receives
worker ranks through the Job completion index. Keep JobSet DNS hostnames and publication of unready
addresses enabled. Trainer derives the rendezvous address from the default
JobSet subdomain. Require a single trainer
role, no automatic group restarts, no early TTL and no service account token
automount. Version runtime names and protect them against edits and replacement
while referenced. A digest alone cannot freeze a live reference.

* Resolve the runtime before acceptance. Save its UID, spec digest and
  compiler version at acceptance. Bind that snapshot to the execution key
  and definition digest in the decision at reservation. Recheck before
  dispatch. Block drift,
  preserve observation and cleanup. Retry transient API errors.
* Map image, command, args, env, per-worker resources and counts to
  `spec.trainer`. Only generate targeted template overrides for Milos
  identity labels, referenced PVCs, emptyDir and their mounts. Require storage suitable for concurrent
  access. Keep emptyDir local to each worker. Reject conflicting or unmapped
  settings, including explicit working directory, pull policy, workflow
  service account and pull secrets for training. Use runtime defaults.
* Use one `torchrun` entrypoint per worker and the runtime's
  [Torch environment](https://trainer.kubeflow.org/en/latest/operator-guides/ml-policy.html).
  Reserve topology variables and launcher flags. Pass the Python script as
  the first argument. Adapt legacy wrappers outside Milos. In a 2 × 8 run
  the process world size is 16, even if a legacy shell calls the host count
  `WORLD_SIZE`.
* Keep existing native Pod profiles available to v2 Pod nodes. Reject
  `requirements` on TrainJob until profile constraints can be verified
  against the runtime's final worker template. No silent field loss.

## Lifecycle and failure semantics

1. **Ensure.** Use a short deterministic name derived from Key, an owner
   reference to the run, identity and digest annotations. Recover uncertain
   creates by uncached lookup and verification. Reject a different owner,
   digest or bound UID. Never recreate a missing bound object. A missing
   result is unknown, never success.
2. **Observe.** Trust only a verified TrainJob's unambiguous `Complete=True`
   or `Failed=True` for its outcome. Persist the result before planning
   successors. Missing or contradictory conditions cannot release them.
   A worker failure is diagnostic until Trainer reports the group outcome.
   `jobsStatus` counts Jobs. For worker evidence follow controller UIDs
   through JobSet, Job and Pod. The JobSet shares the TrainJob name.
   Its single indexed Job runs the
   workers. Scope Job and Pod lists by `jobset.sigs.k8s.io/jobset-name`.
   Check the Milos training label on the JobSet and Pods and verify
   ownership independently. Report only
   desired, scheduled and ready Pod counts plus one bounded blocker.
   Incomplete reads show unavailable diagnostics. Never infer training
   progress from readiness.
3. **Time.** Total time starts at intent. Runtime starts at the earliest
   verified trainer container start observed, including terminated containers.
   Persist it and only move it earlier on stronger evidence. Report partial
   startup even while runtime accrues. Keep phase Submitted until the first
   verified start, then Running until terminal or stopping. Use the terminal condition transition
   time for deadline comparison. Preserve [existing deadline precedence](timeouts.md)
   and the total-time fallback when timestamps are missing.
4. **Stop.** Persist stop intent first. Resolve even an unbound create by
   name. Use UID-guarded foreground deletion of the TrainJob and repeat
   scoped uncached checks for remaining JobSets, Jobs and Pods. Require
   verified label propagation before enabling this runtime. Missing root
   alone cannot confirm cleanup. Ambiguous descendants, read failures or
   identity conflicts keep cleanup pending with a diagnostic. Never delete
   children by label or strip finalizers. This provides Kubernetes-level
   cleanup evidence, without a physical process fence across partitions.
5. **Collect.** Retain natural completions for diagnosis as today. The
   reconciler currently has no automatic Collect loop. Require matching
   persisted Key, primary identity, phase and terminal evidence for Collect.
   Keep run deletion on the existing finalizer cleanup path. No new TTL,
   retries, checkpoint protocol or history store.

## Verification

[Unit and isolated API tests](development.md#api-integration-tests) cover
v1 compatibility, v2 validation, the mixed DAG, runtime drift, uncertain creates,
UID conflicts, restart, partial readiness, deadlines and blocked cleanup.
A synthetic 46 × 8 group exercises the bounded worker summary. The API test
uses upstream CRDs and supplies the terminal condition itself. It runs no
Trainer or JobSet controller, scheduler or GPU workloads.

Live acceptance remains pending. Verify 2 × 8 rendezvous, 16 distinct ranks,
a collective operation, shared output, worker failure, slow mounts, cancellation
and zero leaked descendants. Check the effective templates and labels, cleanup
after root disappearance and API load at larger scale.

TrainJob queue integration, gang scheduling, MultiKueue, DRA, RayJob and
CLI or Argo authoring for training remain future work.
