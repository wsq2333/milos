# Separate workload compilation from workflow control

Status: implemented and locally verified. Date: 2026-11-28. Code baseline: `5de1d41`.
Approved by the user on 2026-11-28 for the scope below.
Related discussion: extract the Pod construction boundary before adding DRA.
Estimated reading time: 4 minutes.

[Execution identity Phase 1](trainjob-execution.md) subsequently changed the
request envelope. The original extraction below describes the earlier baseline.
Today `workload.Compile` selects an independently owned PodSpec or a typed
[TrainJob input](trainjob-execution.md) for creation. Observation and cleanup
use identity alone.

## Goal and baseline behavior

Keep workflow progression independent of how a workload is constructed. This
change extracts the existing single-Pod construction logic without changing the
user-facing execution contract. DRA implementation follows separately.

The separation already exists for dependency planning:
[`workflow.Compute`](../internal/workflow/planner.go) consumes node dependencies
and execution state, without Kubernetes types. At the baseline,
[`controller.request`](../internal/controller/definition.go) constructed the
container and PodSpec, applies resolved profile constraints, and wraps the result
in execution identity. This put workload construction inside the coordinator.

The controller already persists immutable-input digests, resolved profile
snapshots, and per-node execution decisions before creating Pods. The backend
already owns creation, observation, stopping, and collection. These mechanisms
remain the foundation; no new execution-plan resource is needed.

## Implemented boundary

```mermaid
flowchart TD
    I[Immutable WorkflowRun definition] --> C[Pure Pod compiler]
    S[Persisted resolved task snapshot] --> C
    C --> R[Execution request with base PodSpec]
    P[Pure DAG planner] --> O[Workflow controller]
    O -->|Persist execution intent and identity| S2[WorkflowRun status]
    S2 -->|Replay identity and decision| R
    O -->|Invoke lifecycle after persistence| B[Execution backend]
    R --> B
    B -->|Identity metadata and scheduling decorations| K[Kubernetes resources]
    K -->|Observations| O
```

[`internal/workload`](../internal/workload/pod.go) provides a concrete, pure
`CompilePod` function accepting a
workflow definition, a node definition, the scheduler name, and an optional
resolved-task snapshot. It returns an independently owned `corev1.PodSpec`.
It has no Kubernetes client, clock, status writes, or DAG decisions.

The compiler copies the current container fields, volumes, image pull secrets,
service account, restart policy, and token-mount setting exactly. When the node
has requirements and a resolved snapshot is supplied, it applies that snapshot's
node selector, tolerations, and normalized resources. It never fetches a live
ResourceProfile or re-evaluates bounds during replay. Nested mutable inputs are
deep-copied so subsequent backend construction cannot alter persisted inputs.

`controller.request` is a thin adapter: select the stored snapshot, call
the compiler, and attach execution configuration, key, owner identity, and the
existing digest. Definition validation, snapshot integrity checks, decision
verification, profile resolution, and intent persistence stay in the controller's
existing flow. No second validation policy is introduced inside the compiler.

`pod.Build` continues adding deterministic names, ownership, and identity
annotations. Scheduling adapters retain their queue labels, gates, PodGroup
associations, remote finalizers, and auxiliary-resource lifecycle. Those fields
belong to their execution protocol. This first extraction isolates the base
workload shape; it does not move every Kubernetes object builder into one package.

## Compatibility and recovery

- Keep `execution.Request`, `Backend`, API schemas, YAML, RBAC, and CLI unchanged.
- Preserve digest algorithms, snapshot compiler version, execution names, and
  UID checks so existing in-flight runs remain recognizable after an upgrade.
- Runs without requirements keep their original resource requests and limits;
  the compiler must not normalize them or add hardware constraints.
- Runs with requirements use the persisted snapshot even if the profile is
  subsequently deleted or replaced. Missing or corrupt snapshots still block
  normal dispatch through the existing controller checks.
- Cancellation and deletion currently enter cleanup before normal validation.
  Preserve this ordering and the request adapter's existing fallback behavior;
  introducing a compilation error must not strand cleanup of an existing Pod.
- Keep reservations durable before creation, observation durable before successor
  planning, and cleanup repeatable after creation succeeds but handle persistence
  fails. No application retry or new allocation owner is introduced.

The main risk is accidental Pod or digest drift during extraction. Preserve nil
versus empty collections where observable and compare complete generated requests
and Pods in regression tests. This refactor does not claim that current snapshots
are sufficient for future DRA class/template lifecycle; that needs its own design.

## Implementation and acceptance

1. Add the pure compiler and replace inline PodSpec construction in the controller.
   Keep identity and lifecycle helpers in their existing packages.
2. Add regression cases for plain and profiled workloads, including limits-only
   resources, volumes, environment references, service accounts, tolerations, and
   mutation isolation. Assert expected Pod fields independently of compiler logic.
3. Exercise replay with a fresh reconciler after snapshot/intent persistence and
   after Pod creation before handle persistence. Delete or replace the source
   profile after snapshotting and verify the original constraints and identity.
4. Retain coverage for missing/corrupt snapshots, cancellation, timeouts, backend
   identity conflicts, Kueue gates, and Volcano PodGroup cleanup.
5. Update the architecture/package descriptions in the execution design and both
   READMEs, keeping English and Chinese substantive content aligned.

Validation completed on 2026-11-28:

- `go test -race ./...`, `go vet ./...`, and `go build ./...` passed, using
  `GOCACHE=/tmp/milos-go-build` because the default build cache is outside the
  writable sandbox. The controller race tests and vet were rerun successfully
  after the final integrity-test additions.
- Compiler tests verify complete PodSpec values, snapshot selection, preservation
  of nil/empty collections, and isolation of nested mutable inputs.
- Controller tests verify complete request envelopes and six recovery cases:
  source deletion/replacement after snapshot persistence, intent persistence, or
  Pod creation before handle persistence. They verify original constraints,
  retained Pod identity, and cancellation cleanup.
- Missing/corrupt snapshots and missing/corrupt execution decisions block dispatch.
  Existing timeout, cancellation, native lifecycle, and scheduling-adapter tests
  also passed in the full suite.
- Formatting, `git diff --check`, local documentation file links, code fences,
  and reciprocal README links passed checks.

No implementation deviations were needed. Integration-tagged API-server tests
and live cluster tests were not run; fake-client tests do not establish live
scheduler or GPU behavior. This change introduces neither a new scheduler
integration nor a hardware feature.

Acceptance: the controller no longer assembles the base PodSpec, existing
workflows produce equivalent Pods and identities, and restart/cleanup behavior
remains covered. Rollback needs no data migration because persisted formats stay
unchanged. No DRA, TAS, Job abstraction, commit, or push is included in this scope.

Approval covers this refactor and its compatibility checks; DRA remains separate.
