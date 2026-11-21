# PMIx 概念笔记：MPI 程序的启动与接线 <a id="top"></a>

> 本文是**独立的概念文档**（定位同 [cgroup-concepts.md](cgroup-concepts.md)）：讲 PMIx 本身——它是什么、解决什么问题、与 MPI / Slurm / PyTorch 各是什么关系。不绑定某个集群；本目录集群文档里所有 PMIx 相关的实测，在文末"实测索引"里给出出处。
>
> **证据标注**：实测（本目录文档记录过，出处见索引）/ 官方（SchedMD、PMIx 标准或 MPI 实现的文档）/ 社区（工单、邮件列表、厂商文档）/ 通用（通用知识，未在本环境验证）。

<!-- toc:start -->
**目录**

- [1. 一句话与速览](#s1)
- [2. 要解决的问题：MPI 程序怎么"起得来、连得上"](#s2)
- [3. PMIx 架构：客户端 / 服务端](#s3)
- [4. PMI 家族：PMI-1 → PMI-2 → PMIx](#s4)
- [5. PMIx 与 MPI 的关系](#s5)
- [6. PMIx 与 Slurm 的关系](#s6)
- [7. PMIx 与 PyTorch / NCCL 的关系（最容易混淆）](#s7)
- [8. 常见坑](#s8)
- [9. 本目录实测索引](#s9)
- [10. 参考资料](#s10)
<!-- toc:end -->

## 1. 一句话与速览 <a id="s1"></a>

**PMIx = Process Management Interface, next generation**（命名里的 x 即 "next"，社区口径）。它是 **MPI 程序启动时"接线"服务的标准接口**，附一个参考实现（libpmix 库）。

| 它是 | 它不是 |
|---|---|
| 一个**接口标准 + 参考库**：进程（MPI 库）与"进程管理服务"之间说什么话 | 不是 MPI（不提供任何通信原语） |
| 只在**启动那一瞬间**工作（`MPI_Init` 里） | 不是 Slurm 的一部分（Slurm 只是其实现方之一） |
| 由独立社区维护，MPI 实现和资源管理器两边都接它 | 不是 NCCL / PyTorch 的依赖（见第 7 章） |

一个实用的分层（实测总结）：**PMIx 只解决"集成标准"这一件事**——RM 当 server、MPI 库当 client 的分工由它成立；而资源管理本身（分配、仲裁、cgroup 隔离、记账）是 RM 的职能，PMIx server 到了 Slurm 里也不做这些。同样，没有 RM 时一个"只会铺进程"的启动器（如 OpenMPI 的 orted）也能当 server——**server 不必是完整 RM**。

为什么本目录反复提到它：Slurm 集群上跑 MPI 程序（含 nccl-tests 基线工具）首选 `srun --mpi=pmix`，而这条路要能通，需要装包、版本匹配两件事都做对——见第 6 章。

[↑ 返回目录](#top)

## 2. 要解决的问题：MPI 程序怎么"起得来、连得上" <a id="s2"></a>

MPI 的编程模型：**同一个程序跑 N 份副本（rank），rank 之间用消息传递通信**。所有 MPI 调用（`MPI_Send`、`MPI_Allreduce`…）的前提是：**大家已经互相认识了**。

`MPI_Init()` 必须回答四个问题：

| 问题 | MPI 术语 |
|---|---|
| 我是谁 | rank |
| 一共几个 | comm world 的 size |
| 同机的兄弟是谁 | local rank |
| 别人的地址在哪 | 连接信息（IP:端口 / IB 地址） |

**鸡生蛋问题**：每个进程被 exec 起来时，这些信息一个都没有；而"谁在哪台机器、编号几"只有**把进程拉起来的那一方**才知道。这就是 wire-up（接线）问题。

所以所有 MPI 实现都有个引导阶段（bootstrap / wire-up），原理都一样（通用）：

1. 一个**服务方**先就位，它看着（至少知道）所有进程的布局；
2. 每个进程起来后连上服务方，**领编号、上报自己的通信地址**；
3. 全体到齐后**交换地址**（一次会合）；
4. 进程之间直接建立 TCP / IB 连接，之后**服务方退场——数据通信与它再无关系**。

身份到达进程的第一步几乎都是**环境变量注入**（fork 前写好）：`PMIX_RANK` / `PMIX_NAMESPACE` / server 的联系地址（实测：mpirun 和 srun 都这么做，见索引）；rank 的第一手来源是环境，更丰富的信息（对端地址、KVS）才走协议向 server 查。PyTorch 的 `torchrun` 用 `MASTER_ADDR:MASTER_PORT` 会合，做的是**同一件事**（第 7 章）。

[↑ 返回目录](#top)

## 3. PMIx 架构：客户端 / 服务端 <a id="s3"></a>

```
启动器（srun / mpirun / prte）
   │ 拉起
   ▼
PMIx 服务端（每节点一个：slurmstepd 内嵌 / orted 内嵌 / prte 本身）
   ▲ 本机回环 tcp4://127.0.0.1:<端口>（或 unix socket）
   │ PMIx 协议
每个 rank 里的 PMIx 客户端（MPI 库在 MPI_Init 里调用，或程序自己直连）
```

- **服务端每节点一个**，不在进程里、在进程管理器里；客户端只连**本机**的服务端（实测：rank 环境里 `PMIX_SERVER_URI=tcp4://127.0.0.1:<端口>`）；跨节点的信息交换由各节点的服务端之间完成，rank 不直接跨节点找服务端；
- 服务端的宿主可考证（实测，见索引）：Slurm 侧 `PMIX_SERVER_URI4=pmix-server.<pid>;tcp4://127.0.0.1:<端口>`——**那个 pid 就是宿主 slurmstepd 的进程号**，端口监听者（`ss -tlnp`）和插件（`/proc/<pid>/maps` 里的 `mpi_pmix_v5.so`）都能对上；
- **一个进程里可以有多个客户端**（实测）：python 的 PMIx 绑定和 MPI 库可以共存——libpmix 的 init/finalize 是引用计数的，两次 init 不冲突；
- 客户端 / 服务端之间的主要操作（实测语义见索引）：

| 操作 | 作用 | 实测注意点 |
|---|---|---|
| 取作业信息 | 我的 rank、总数、节点列表（服务端登记好的） | 标准键**未必提供**——`PMIX_JOB_SIZE` 在 ORTE 和 Slurm 两个 server 上都 NOT_FOUND；`PMIX_UNIV_SIZE` 的**值由 server 定义**（ORTE 给总槽数、Slurm 给任务数）——"标准"只保证键名 |
| `put` / `commit` | 每个 rank 发布自己的数据（如通信地址） | **Put 的数据挂在调用者的 rank 名下**，别人取要指对 rank |
| `fence` | 集体同步：所有 rank 到齐，服务端之间交换数据 | Slurm 的实现**不做全量数据聚合**（见第 8 章的坑） |
| `get` | fence 之后，取任意对端的数据 | **查一个已退出的进程的数据会永久挂起**（Slurm 实测）——不报错、不超时 |
| `abort` / `spawn` 等 | 故障传播、动态进程（PMIx 相对 PMI-1/2 的扩展） | — |

[↑ 返回目录](#top)

## 4. PMI 家族：PMI-1 → PMI-2 → PMIx <a id="s4"></a>

| | PMI-1 | PMI-2 | PMIx |
|---|---|---|---|
| 出现 | MPICH 时代（通用） | 对 PMI-1 的修订（通用） | 2014 起（通用） |
| 形态 | 集中式 key-value 询问（KVS） | 仍集中式 | **独立标准**，分布式服务端 |
| 服务端 | 单点（mpirun / srun 进程本身） | 单点 | **每节点一个**，服务端之间交换 |
| 动态进程、故障传播 | 无 / 弱 | 部分 | 有 |
| 服务的对象 | MPI 进程模型 | MPI 进程模型 | 不限（也服务非 MPI 运行时） |

为什么要换代（通用）：PMI-1/2 是"每个 rank 到唯一服务端上存 / 取 key"，rank 一多服务端成瓶颈；PMIx 把服务端分布到每个节点，fence 的数据在本地交换。另外 PMIx 不再绑定 MPI 的进程模型。

**"PMI support" 报错的来源**：MPI 库编译时要选择带哪个客户端（PMI-2 / PMIx），没带的那个在 `MPI_Init` 找不到对应服务就直接退出——报错原文 `OMPI was not built with SLURM's PMI support`（实测见索引）。这句话的意思**不是程序坏了**，而是"这个 MPI 库不会说这个服务端的话"。

顺带辨析（易混）：**PMI ≠ PMPI**（后者是 MPI 的性能分析接口）；orted 命令行里 `-mca pmix "^s1,s2,cray,isolated"` 的排除清单里，s1/s2 就是 ORTE 为兼容 PMI-1/PMI-2 老环境装的适配组件（实测）——一个 pmix 框架里同时装着两代标准的客户端，按环境挑用。

[↑ 返回目录](#top)

## 5. PMIx 与 MPI 的关系 <a id="s5"></a>

一句话：**MPI 是通信库，PMIx 是它的点火系统。**

| | MPI（Open MPI / MPICH / Intel MPI / MVAPICH） | PMIx |
|---|---|---|
| 是什么 | 消息传递标准 + 实现，提供 `MPI_Send` 等通信原语 | 引导 / 接线服务的接口标准 |
| 工作时段 | 程序整个生命周期 | `MPI_Init` 那一小段，之后不再用 |
| 数据面 | rank 间 TCP / IB / 共享内存 | **不经 PMIx**——它只负责让双方拿到对方的地址 |
| 由谁实现 | 库，链接进用户程序 | 服务端在进程管理器里（slurmstepd / orted / prte），客户端在 MPI 库里 |

各 MPI 实现的支持情况（官方）：

| MPI | PMIx 支持 |
|---|---|
| Open MPI | 3.1+ 原生（`srun --mpi=pmix` / `MpiDefault=pmix`） |
| MPICH | v4+ 支持 PMI-1 / PMI-2 / PMIx |
| Intel MPI | 默认 Hydra 启动，官方推荐走 PMI-2（`I_MPI_PMI_LIBRARY` 指向 `libpmi2.so`），**无官方 PMIx 支持** |
| MVAPICH2 | PMI-1 / PMI-2 / PMIx 都可以 |

三个关键理解：

1. **PMIx 是独立标准**：不属于 MPI 论坛，也不属于 SchedMD。MPI 实现接它的客户端一侧，资源管理器（Slurm、PRRTE、K8s 的 MPI Operator 等）接服务端一侧——两边对上，MPI 程序就能"被任何一方启动并接线"；这就是 N×M 胶水变 N+M 的含义；
2. **版本要两边对上**：MPI 库编译时带的 PMIx 客户端版本，要能连上服务端的版本。实例（实测，见索引）：Slurm 的 `pmix_v5` 插件 + 系统 PMIx 5.0.1 + Open MPI 4.1.6 的客户端，能连上；Open MPI 没带 PMI2 客户端，所以 `--mpi=pmi2` 失败。通用规则：**client 版本不能比 server 新**；
3. **"MPI_Init 里当 PMIx client"是实现选择，不是 MPI 标准要求**（实测）：OMPI 4.x 经 ORTE/ext3x 组件这么做（`MPI_Init → OPAL → pmix 框架 → PMIx_Init → 连本地 server`），OMPI 5 换 PRRTE 后仍走 PMIx，MPICH 系走自己的路径。

还有一条实测边界值得记住：**MPI 库不读应用的 KVS**。KVS 是公共的（整个作业一个存储），但 MPI 库只认自己约定的那些键（换 btl 端点等），应用 Put 的键它不枚举、不消费——根本原因是 MPI 标准不知道 PMIx 存在。**应用的 PMIx 信息要影响 MPI 行为，只能程序自己 Get 出来当普通变量喂给 MPI 调用**（应用层桥接，实测可行：经 PMIx 分发 buffer 大小和轮数、驱动 MPI ping-pong）。

[↑ 返回目录](#top)

## 6. PMIx 与 Slurm 的关系 <a id="s6"></a>

Slurm 上启动 MPI 程序有两种方式，区别在**谁是进程管理器**：

| | `srun --mpi=pmix` | sbatch 里 `mpirun` |
|---|---|---|
| 进程管理器 | **Slurm** | **Open MPI** |
| 谁创建 rank 进程 | slurmstepd（Slurm） | orted（Open MPI 的守护进程） |
| PMIx 服务端在哪 | slurmstepd 内嵌（Slurm 的 pmix 插件） | orted / mpirun 内嵌（Open MPI 自己的） |
| Slurm 眼里有什么 | **每个 rank 一个任务**（记账、cgroup、`--kill-on-bad-exit`、信号转发都管到 rank） | 只有 `orted` 一个 step，**看不到 rank**——记账退化为黑盒 |
| 环境变量怎么到 rank | 默认整个带过去 | 要 `-x VAR` 逐个转发 |
| 耦合程度 | 深 | 松（Slurm 只是"把 orted 送到各节点"的运输队） |

`srun --mpi=pmix` 的流程（实测核对过环境变量与 step 记录，见索引）：

```
srun ──▶ slurmctld：创建 step，确定哪些节点、几个 rank
              │
              ▼
   各节点的 slurmstepd（Slurm 的 pmix 插件）：
      ① 在本节点内嵌启动一个 PMIx 服务端（dlopen mpi_pmix_vN.so）
      ② 把作业信息登记进去（rank 映射、节点列表、本地 rank）
      ③ fork 出本节点的 rank，并在环境里设 PMIX_RANK、PMIX_NAMESPACE 等
              │
              ▼
   每个 rank 的 MPI_Init：
      连上本机服务端 → put 自己的地址 → fence（各节点 slurmstepd 之间交换）→ get 到所有对端地址
              │
              ▼
   之后 rank 与 rank 之间直接通信，数据不经过 Slurm、也不经过 PMIx
```

补充两点实测细节（见索引）：slurmstepd 是 slurmd 为**每个作业步动态 fork** 的代理（进程名 `slurmstepd: [作业.步]`，随步生灭）——它是 Slurm 版的 orted，且**不涉及 SSH**（orted 由启动器经 ssh 铺，slurmstepd 由本机常驻服务 fork，作业启动不需要登录凭证）；mpirun 在 Slurm 里也能跑（OMPI 带 `--with-slurm` 构建时经 `plm:slurm` 用 srun 拉 orted），但属于遗留兼容路线——双重管理层、记账黑盒，现代集群首选 `srun --mpi=pmix`。

Slurm 侧的配置要点：

| 项 | 说明 |
|---|---|
| `libpmix2t64` 运行库 | Slurm 守护进程运行时 dlopen 加载它，缺了报 `can not load PMIx library`。apt 依赖关系（实测）：装 openmpi 时自动带上；只装 Slurm 侧则不会自动有，两种装法任选其一覆盖即可 |
| `srun --mpi=list` | 列出支持的 MPI 插件（如 `pmix_v3` / `pmix_v4` / `pmix_v5`） |
| `MpiDefault=pmix` | 可选：设默认；按作业用 `--mpi=` 或 `SLURM_MPI_TYPE` 覆盖；不设则每次显式写 `--mpi=pmix` |
| `mpi.conf` | 控制插件行为的可选配置文件 |
| 版本支持 | Slurm 20.11+ 支持 PMIx v1.2+ / v2.x / v3.x；22.05+ 支持 v2.x–v5.x（官方） |

两种方式下 PMIx 服务端的"身份证"（实测，见索引）：

| | `srun --mpi=pmix` | `mpirun` |
|---|---|---|
| `PMIX_NAMESPACE` | `slurm.pmix.<作业号>.<step号>` | Open MPI 自己的命名空间 |
| `PMIX_SERVER_TMPDIR` | `/var/lib/slurm/slurmd/pmix.<作业号>.<step号>/` | `/tmp/ompi.<主机名>.<uid>/...` |
| `PMIX_VERSION` / 安全模式 | 5.0.1a1 / `munge,native` | 5.0.1a1 / `munge,native` |

[↑ 返回目录](#top)

## 7. PMIx 与 PyTorch / NCCL 的关系（最容易混淆） <a id="s7"></a>

**PyTorch 分布式不使用 PMIx。**

- 训练进程的会合走 `MASTER_ADDR:MASTER_PORT`（c10d），通信走 gloo / NCCL——**两件事都不经 PMIx**；
- 非 MPI 程序（不调 `MPI_Init`）根本不会去连 PMIx 服务端。实测对照：`srun` 裸跑（不带 `--mpi`）的任务环境里 **0 个 `PMIX_*` 变量、50 个 `SLURM_*`**；加 `--mpi=pmix` 才多出 `PMIX_*`（且 `SLURM_*` 仍在，两者并存）。用 `--mpi=pmix` 发起非 MPI 程序时，得到的只是"每个 rank 是一个 Slurm 任务"这部分管理上的好处；
- torchrun 的 `MASTER_ADDR` 会合与 MPI 的 PMIx 接线，是**两套平行的引导机制**，解决同一个问题、互不相干。程序自己读 `SLURM_PROCID` 当 rank、首节点当 master、裸 TCP 通信的"手工 wire-up"，就是 torch.distributed `env://` 模式的雏形（实测可行）。

"我是第几个"的变量从哪来（实测，见索引）：

| 要的信息 | `torchrun` | `srun` 直起 | `srun --mpi=pmix` | `mpirun` |
|---|---|---|---|---|
| 全局 rank | `RANK` | `SLURM_PROCID` | `PMIX_RANK`（`SLURM_PROCID` 也对） | `OMPI_COMM_WORLD_RANK` / `PMIX_RANK`（**`SLURM_PROCID` 不对**） |
| 总进程数 | `WORLD_SIZE` | `SLURM_NTASKS` | `SLURM_NTASKS`（PMIx 没有总数变量，且 `PMIX_JOB_SIZE` 两个 server 都不提供） | `OMPI_COMM_WORLD_SIZE`（**`SLURM_NTASKS` 不对**） |
| 本节点内编号 | `LOCAL_RANK` | `SLURM_LOCALID` | `SLURM_LOCALID` | `OMPI_COMM_WORLD_LOCAL_RANK` |

ML 栈什么时候**真的**碰 PMIx：

| 场景 | 说明 |
|---|---|
| `nccl-tests` 基线（`all_reduce_perf` 等） | 多进程 / 多节点运行就是 MPI 程序，要用 `srun --mpi=pmix` 或 `mpirun` 启动 |
| Horovod | 通信走 NCCL / MPI，可选 MPI 底座 |
| DeepSpeed 等启动器 | 可选 OpenMPI 底座发起 |
| 纯 `srun python train.py` / `srun torchrun` | **不碰 PMIx** |

这也是把 PMIx 列入 RDMA 集群"必做"清单的真实含义（[rdma-concepts.md](rdma-concepts.md) 4.3）：**保证 `srun --mpi=pmix` 这条 MPI 启动路线可用**（基线工具如 nccl-tests 依赖它），而不是 NCCL 作业本身需要 PMIx。

[↑ 返回目录](#top)

## 8. 常见坑 <a id="s8"></a>

| 现象 | 原因 / 处理 |
|---|---|
| `srun` 直接跑 MPI 程序：`OMPI was not built with SLURM's PMI support` | 没指定 `--mpi`；加 `--mpi=pmix`（不支持 `pmi2` 的情况见下一行） |
| `--mpi=pmi2` 同样报错 | 这个 Open MPI 编译时没带 PMI2 客户端；用 `pmix` |
| `can not load PMIx library` | `libpmix2t64` 未装（见第 6 章依赖说明） |
| `mpirun` 下 `SLURM_PROCID` 全是 0 | 它是 orted 那个 step 的编号，不是 MPI rank；统一用 `PMIX_RANK` |
| 用 `PMIX_UNIV_SIZE` 当进程数 | 它的值**由 server 定义**——ORTE 给总槽数、Slurm 给任务数（实测两义）；取进程数用 `SLURM_NTASKS` / `OMPI_COMM_WORLD_SIZE`，`PMIX_JOB_SIZE` 别指望（两个 server 都不提供） |
| 取别人 Put 的数据报 `PMIX_ERR_TIMEOUT` | Put 的数据挂在**调用者 rank** 名下，Get 要指对 rank（用自己或错误的 rank 去查会等超时） |
| 原生 PMIx 程序的 Get 永久挂起、不报错 | 查的是**已退出进程**的数据：Slurm 的 fence 不做全量聚合，Get 远端走按需拉取，对端已退则请求无人应答——查询前保证对端活着（如先 barrier） |
| PMIx 接通了，rank 之间却连不上 | 不是 PMIx 的问题——它只管接线；查网卡选择（`NCCL_SOCKET_IFNAME` / `GLOO_SOCKET_IFNAME`）、防火墙 |
| 同一作业里连续两次会合，第二次连到上次的残留连接 | 两次用不同端口（torchrun 的 `--master-port` 同理，预防做法） |

[↑ 返回目录](#top)

## 9. 本目录实测索引 <a id="s9"></a>

| 结论 | 记录在 |
|---|---|
| PMIx 原生客户端的 put / commit / fence / get 全环语义、脱离 server 报 `PMIX_ERR_UNREACH`、server/client 对照（mpirun 兼任 HNP / 远端 orted） | [basic-hpc.md](basic-hpc.md) 5.3 |
| ORTE 的键集边界（`PMIX_JOB_SIZE` NOT_FOUND、`PMIX_UNIV_SIZE` = 总槽数）、pmix_keys 探针 | [basic-hpc.md](basic-hpc.md) 5.4 |
| Python 绑定（pypmix）：API 速记、`.pth` 打包坑、Put 挂调用者 rank、两种客户端共存一进程、应用层桥接（MPI 库不读应用 KVS） | [basic-hpc.md](basic-hpc.md) 5.5 |
| Slurm 键集对照（`PMIX_JOB_SIZE` 同样缺失、`PMIX_UNIV_SIZE` = 任务数——同键两义）；KVS 竞态（Get 已退出进程挂起）；slurmstepd 内嵌服务端取证（`pmix-server.<pid>`、dlopen `mpi_pmix_v5.so`） | [basic-hpc.md](basic-hpc.md) 7.2 |
| 裸 srun 零 PMIx（0 vs 14 个 `PMIX_*`）；SLURM_* 与 PMIX_* 并存；手工 wire-up（SLURM_PROCID + TCP） | [basic-hpc.md](basic-hpc.md) 7.1 |
| mpirun 在 Slurm 里经 `plm:slurm` 由 srun 拉 orted（两种场景的 "orted" step 对照：2 节点 vs 1 节点） | [basic-hpc.md](basic-hpc.md) 7.3 |
| put / commit / fence / get 语义、`PMIX_SERVER_URI` 是本机回环 | [basic-concepts.md](basic-concepts.md) 4.1 |
| `srun --mpi=pmix` 的接线流程（slurmstepd 内嵌服务端） | [basic-concepts.md](basic-concepts.md) 4.2 |
| 各启动方式的支持情况（pmix ✅、pmi2 ❌、无 `--mpi` ❌、mpirun 经 ssh ❌） | [basic-concepts.md](basic-concepts.md) 4.3 |
| 两种方式的 PMIx 服务端"身份证"（NAMESPACE / TMPDIR / munge 模式）、版本匹配（pmix_v5 + 5.0.1 + OMPI 4.1.6） | [basic-concepts.md](basic-concepts.md) 4.3、4.4 |
| `srun --mpi=pmix` vs `mpirun` 的集成深度（step 名称、NTasks、cgroup、kill-on-bad-exit） | [basic-concepts.md](basic-concepts.md) 4.4 |
| `mpirun` 如何经 `srun` 起 `orted`（plm slurm） | [basic-concepts.md](basic-concepts.md) 4.5 |
| 各启动方式的 rank 变量对照与翻译层 | [basic-concepts.md](basic-concepts.md) 4.6 |
| `libpmix2t64` 打包坑（dlopen、漏装报错） | [basic-3-8vcpu-3-h100-concepts.md](basic-3-8vcpu-3-h100-concepts.md) 第 10 节 |
| 各 MPI 实现的 PMIx 支持（官方口径）、`MpiDefault`、`--mpi=list` | [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 5.7 |
| PMIx 在第三个集群（RoCE，跨区域 head↔计算节点 RTT ~90–100 ms）复现：`srun --mpi=pmix` 跨节点 step 正常、`PMIX_NAMESPACE=slurm.pmix.<作业>.<step>`/`PMIX_RANK` 注入正确；`libpmix2t64` 装机事实再验证 | [advanced-roce.md](advanced-roce.md) 3.7 |

[↑ 返回目录](#top)

## 10. 参考资料 <a id="s10"></a>

**PMIx 本身**

- [PMIx 官方站点与标准](https://pmix.org/)（接口定义、版本演进）
- [Open MPI 文档中 PMIx 相关章节](https://docs.open-mpi.org/)（`PMIX_*` 环境变量、`--mpi` 支持）

**Slurm 侧**

- [SchedMD MPI 指南（PMI-1/PMI-2/PMIx、各 MPI 实现、`LimitMEMLOCK`）](https://slurm.schedmd.com/mpi_guide.html)
- [slurm.conf 手册（`MpiDefault`、`mpi.conf`）](https://slurm.schedmd.com/slurm.conf.html)

**本目录文档**

- [basic-hpc.md](basic-hpc.md)：PMIx 概念与实验（第 5 章：原生客户端 C/Python、键集边界；第 7 章：srun --mpi=pmix 的 A/B 与取证）
- [basic-concepts.md](basic-concepts.md) 第 4 节：MPI 任务创建方式的完整实测（两种方式的环境变量、step 记录、对照实验）
- [cgroup-concepts.md](cgroup-concepts.md)：cgroup 基础（PMIx 服务端跑在 slurmstepd 里的资源视角）

[↑ 返回目录](#top)
