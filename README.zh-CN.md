# Milos

[English](README.md) | 简体中文

**Milos 是我们自动驾驶生产训练系统中工作流编排核心的开源实现。** 它面向 CPU 和 GPU 混合部署的 Kubernetes 集群，目标是改善机器学习训练与推理工作流的调度和资源分配。

一条典型的训练流水线先用 CPU 准备数据，再用多机多卡训练模型，最后评估模型效果。Milos 保留了生产系统的两项设计原则。每个阶段独立声明资源需求，控制器先持久化阶段结果，再启动依赖它的下游任务。

开源实现精简了控制面。一个 Milos 控制器负责编排整个 DAG，运行状态直接保存在 Kubernetes 中。默认部署无需外部数据库或额外的调度器。

## 核心功能

| 功能 | 使用方式 |
| --- | --- |
| [DAG 编排](config/samples/diamond.yaml) | 并行运行相互独立的任务，限制并发数，在依赖失败时跳过下游任务。 |
| [多机多卡训练](config/samples/trainjob.yaml) | 在同一个 DAG 中组合 CPU Pod 和固定规模的 PyTorch TrainJob。示例使用 2 个 Worker，每个 Worker 申请 8 张 GPU。整个训练组只占一个 DAG 节点，产生一个结果。 |
| [资源配置](docs/profile-authoring.md) | 浏览平台发布的 ResourceProfile，为使用默认调度器的本地 Pod 设置节点选择器、容忍规则和资源上下限。 |
| [调度集成](docs/scheduling-integrations.md) | 可选用 Kueue 管理准入、MultiKueue 分发到远端集群，或 Volcano 调度 Pod。 |
| [重启恢复](docs/execution-abstraction.md) | 控制器重启后读取已保存的执行决策，核验资源身份并恢复编排。 |
| [超时与诊断](docs/timeouts.md) | 取消工作流，设置工作流和节点总超时，限制节点运行时长，查看等待原因和 Worker 数量。 |
| [工作流编写](examples/milos/profile-workflow.yaml) | 使用 CLI 在本地将 Milos 的 Argo 风格 YAML 编译为 v1 WorkflowRun。CLI 暂不支持导入标准 Argo 清单或编写 TrainJob。 |

**验证范围。** 小规模 CPU 工作流和取消流程已在真实集群中结合 Kueue 和 Volcano 验证。TrainJob 和 MultiKueue 仍为实验性功能，现有测试在隔离的 Kubernetes API 环境中模拟执行，尚未验证真实多机多卡训练和跨集群运行。

## 核心架构

![Milos 控制器读写 WorkflowRun，向 DAG Planner 获取就绪节点，再将各节点分发给 NativePod、ScheduledPod 或 TrainJob 后端。](docs/assets/milos-architecture.png)

1. **DAG Planner** 根据依赖结果和剩余并行名额选出就绪节点。无论有多少个 Worker，一个训练组都只算一个节点。
2. **Reconciler** 在创建资源前将执行意图写入 `WorkflowRun.status`。[工作负载编译器](docs/workload-compilation.md) 生成 Pod 或 TrainJob 类型的输入。
3. **后端路由器** 选择 NativePod、ScheduledPod 或 TrainJob。三个后端都实现 `Ensure`、`Observe`、`Stop` 和 `Collect`。训练任务由 Kubeflow Trainer 根据 TrainJob 和 TrainingRuntime 生成 JobSet，再由 JobSet 管理底层 Job。Milos 汇总 Worker 诊断信息，根据 TrainJob 的终态判断能否启动评估。

默认的 **v1** 执行契约中，每个节点运行一个 Pod，可使用 [Pod 调度集成](docs/scheduling-integrations.md)。**v2** 按节点选择后端，允许在 DAG 中混合使用 Pod 和 TrainJob，仅支持本地 `default-scheduler`，暂不支持队列准入或 Gang 调度。

## 代码结构

```text
milos/
├── api/v1alpha1/          WorkflowRun 和 ResourceProfile API
├── cmd/
│   ├── controller/        控制器入口与集成开关
│   └── milos/             工作流编译和资源目录 CLI
├── internal/
│   ├── workflow/          DAG 校验与规划
│   ├── controller/        工作流协调、状态持久化和超时控制
│   ├── workload/          Pod 和 TrainJob 编译
│   ├── execution/         执行身份和后端接口
│   ├── backends/          路由、nativepod、scheduledpod 和 trainjob
│   ├── pod/               Pod 生命周期与归属校验
│   ├── authoring/         工作流输入解析与编译
│   ├── catalog/           ResourceProfile 目录查询
│   └── resources/         资源配置解析与快照
├── config/                CRD、RBAC 和 WorkflowRun 示例
├── deploy/                控制器部署清单与可选集成
├── examples/              工作流编写和资源配置示例
├── example/               集群冒烟测试
├── tests/                 隔离 API 测试和可选的真实集群测试
└── docs/                  设计与运维指南
```

## 快速开始

使用 Go 1.26+ 构建控制器和 CLI，并在本地编译[资源配置示例](examples/milos/profile-workflow.yaml)。以下命令只输出 WorkflowRun，不会向集群提交任务。

```sh
make build
bin/milos --file examples/milos/profile-workflow.yaml --namespace default
```

- **第一个 Pod 工作流** — 参考[部署指南](deploy/README.md)，从[菱形 DAG](config/samples/diamond.yaml) 开始。
- **分布式训练** — 参考 [TrainJob 启用指南](docs/trainjob-execution.md)，安装 [TrainingRuntime](config/samples/trainingruntime.yaml)，替换[混合 DAG](config/samples/trainjob.yaml) 中的镜像和共享 PVC，然后直接提交该 v2 WorkflowRun。
- **本地开发** — [开发指南](docs/development.md) 介绍了单元测试和隔离 API 测试的运行方法。
