# Milos

English | [简体中文](README.zh-CN.md)

**Milos is an open-source implementation of the workflow orchestration core of our production training system for autonomous driving.** Its goal is to improve scheduling and resource allocation for ML training and inference on Kubernetes clusters with both CPU and GPU nodes.

In a typical training pipeline, CPU tasks prepare data, GPU workers train the model together, and an evaluation task reads the saved model. Milos preserves two design choices from production. Each stage declares its own resource needs, and the controller saves each result before starting dependent tasks.

We simplified the control plane for the open-source implementation. A single Milos controller coordinates the DAG and stores active state in Kubernetes. The default setup needs no external database or additional scheduler.

## Key features

| Feature | What you can do |
| --- | --- |
| [DAG orchestration](config/samples/diamond.yaml) | Run independent tasks in parallel, cap concurrency and skip tasks whose dependencies fail. |
| [Multi-node, multi-GPU training](config/samples/trainjob.yaml) | Mix CPU Pods with a fixed-size PyTorch TrainJob. The example uses 2 workers × 8 GPUs. Milos counts the entire group as one DAG node with one result. |
| [Resource profiles](docs/profile-authoring.md) | Browse platform-defined profiles and apply node selectors, tolerations and resource bounds to local Pods using the default scheduler. |
| [Scheduling integrations](docs/scheduling-integrations.md) | Opt into Kueue for admission, MultiKueue for remote dispatch or Volcano for Pod scheduling. |
| [Restart recovery](docs/execution-abstraction.md) | Resume from persisted execution decisions and verify resource identities after a controller restart. |
| [Timeouts and diagnostics](docs/timeouts.md) | Cancel a run, set workflow and node deadlines, limit runtime and inspect waiting reasons and worker counts. |
| [Workflow authoring](examples/milos/profile-workflow.yaml) | Compile Argo-style Milos YAML into a v1 WorkflowRun locally. The CLI accepts neither standard Argo manifests nor TrainJob definitions. |

**Validation scope.** Small CPU workflows and cancellation have run on a real cluster with Kueue and Volcano. TrainJob and MultiKueue are experimental. Their tests use isolated Kubernetes APIs with simulated execution. Real multi-GPU and multi-cluster runs remain unverified.

## Core architecture

![The Milos reconciler reads and updates WorkflowRun, consults the DAG planner and routes each node to NativePod, ScheduledPod or TrainJob.](docs/assets/milos-architecture.png)

1. The **DAG planner** selects ready nodes from dependency results and available parallelism. One training group counts as one node, regardless of worker count.
2. The **reconciler** records intent in `WorkflowRun.status` before creating resources. The [workload compiler](docs/workload-compilation.md) builds a typed Pod or TrainJob input.
3. The **backend router** selects NativePod, ScheduledPod or TrainJob. Each backend implements `Ensure`, `Observe`, `Stop` and `Collect`. For training, Kubeflow Trainer turns a TrainJob and TrainingRuntime into a JobSet. JobSet manages the underlying Job. Milos reports worker diagnostics and uses the TrainJob terminal condition to decide whether evaluation can start.

The default **v1** contract runs one Pod per node and supports the [Pod scheduling integrations](docs/scheduling-integrations.md). **v2** selects the backend per node and supports mixed Pod and TrainJob DAGs with local `default-scheduler` only. It provides no queue admission or gang scheduling.

## Code structure

```text
milos/
├── api/v1alpha1/          WorkflowRun and ResourceProfile APIs
├── cmd/
│   ├── controller/        Controller entry point and integration flags
│   └── milos/             Workflow compiler and profile catalog CLI
├── internal/
│   ├── workflow/          DAG validation and planning
│   ├── controller/        Reconciliation, status persistence and deadlines
│   ├── workload/          Pod and TrainJob compilation
│   ├── execution/         Execution identity and backend interface
│   ├── backends/          Router, nativepod, scheduledpod and trainjob
│   ├── pod/               Shared Pod lifecycle and ownership checks
│   ├── authoring/         Workflow input parsing and compilation
│   ├── catalog/           ResourceProfile discovery
│   └── resources/         Profile resolution and snapshots
├── config/                CRDs, RBAC and sample WorkflowRuns
├── deploy/                Controller manifests and optional integrations
├── examples/              Authoring and profile examples
├── example/               Cluster smoke tests
├── tests/                 Isolated API and opt-in live tests
└── docs/                  Design and operator guides
```

## Getting started

Use Go 1.26+ to build both binaries and compile the [profile example](examples/milos/profile-workflow.yaml) locally. These commands print a WorkflowRun without submitting it to a cluster.

```sh
make build
bin/milos --file examples/milos/profile-workflow.yaml --namespace default
```

- **First Pod workflow** — Follow the [deployment guide](deploy/README.md) and start with the [diamond DAG](config/samples/diamond.yaml).
- **Distributed training** — Follow the [TrainJob setup guide](docs/trainjob-execution.md), install the [TrainingRuntime](config/samples/trainingruntime.yaml) and adapt the image and shared PVC in the [mixed DAG](config/samples/trainjob.yaml). Submit this v2 WorkflowRun directly.
- **Development** — See the [development guide](docs/development.md) for unit and isolated API tests.
