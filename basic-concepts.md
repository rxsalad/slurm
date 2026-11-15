# 应用部署相关概念与实测笔记 <a id="top"></a>

在自建 Slurm 集群 `rs-nyc2-hpc`（DO nyc2：1 台 head、3 台 CPU 节点、3 台 H100 节点）上部署、运行分布式应用时遇到的概念、坑和实测结论。

**阅读顺序**：1 分布式通信（背景）→ 2 sbatch / srun 基础 → 3 作业出错怎么处理 → 4 MPI 任务怎么创建 → 5 AI/ML 的主流启动方式（总览）→ 6 容器化。后面的节依赖前面的概念；新主题追加在末尾。每个小节的末尾有 `[↑ 返回头部](#top)`，回到本页顶部的目录。

- **状态**：2026-11-15。每条结论都标明来源：**✅ 实测**（在本集群跑过）、**📖 通用说明**（Slurm / PyTorch 的通用行为，未在本集群验证）、**❌ 未测**。
- **相关文档**：
  - 集群搭建与软件环境：`basic-3-8vcpu-3-h100.md`（主机名、IP、PyTorch 安装见其第 0、4 节）；
  - Slurm 原理与选型、容器 vs host：`basic-3-8vcpu-3-h100-concepts.md`；
  - 用到本文概念的实验：`basic-project1.md`（CPU / gloo，其第 5 节指向本文第 2 节）、`basic-project2.md`（GPU / NCCL）、`basic-project2-1.md`（torchrun）、`basic-project2-2.md`（MPI）、`basic-project3.md`（docker 容器）。

<a id="toc"></a>

## 目录

| 节 | 主题 | 内容 | 来源 |
|---|---|---|---|
| [1](#s1) | 分布式通信：gloo / NCCL | 后端支持（[1.1](#s1-1)）、网卡与环境变量（[1.2](#s1-2)）、2 节点跨节点实测（[1.3](#s1-3)） | ✅ |
| [2](#s2) | sbatch / srun / 环境变量 | 两者分工、脚本在哪里执行、sbatch 作业的端到端生命周期、三类环境变量、与 bash 的界线、srun 执行后做了什么、两种提交方式对比、head 与计算节点上 srun 的区别 | 📖 + project1 实测示例 |
| [3](#s3) | 多节点作业出错时 Slurm 如何处理 | srun 行为、作业状态、节点故障、对 gloo 的影响、多 rank 结果如何汇总 | 📖 为主 |
| [4](#s4) | MPI 任务的创建方式（Slurm + Open MPI） | 接线（wire-up）与 PMIx、`srun --mpi=pmix` 原理、各方式对比与本集群支持情况、Slurm 与 MPI 的集成程度（`srun --mpi=pmix` 对 `mpirun`）、`mpirun` 如何访问其他节点（`plm slurm`）、各方式下的 rank 变量与翻译层、MCA 参数与环境变量转发、AI/ML 场景下 MPI 的位置 | 📖 + 探测作业 96 实测 |
| [5](#s5) | Slurm 上 AI/ML 的主流任务启动方式 | 四个层次、GPU 资源申请的两种写法、`srun` / `torchrun` / `srun --mpi=pmix` / `mpirun` / 容器的对比、怎么选、常见坑、本集群覆盖情况 | 📖 + project2 系列实测 |
| [6](#s6) | GPU 作业的容器化运行（docker 路线） | 各层放什么、本集群的容器路线、Slurm 与 docker 怎么配合、`docker run` 参数、传环境变量、取消时清理、镜像分发到所有节点、结果观察 | 📖 + project3 实测 |

## 速查：最容易踩的几条

| 场景 | 结论 | 详见 |
|---|---|---|
| gloo 跨节点报 `Connection refused`（`127.0.1.1`） | 每个 rank 设 `GLOO_SOCKET_IFNAME=eth1` | [1.2](#s1-2) |
| NCCL 运行 | 每个 rank 设 `NCCL_SOCKET_IFNAME=eth1`、`NCCL_IB_TC=104`，并在结果里写明 | [1.2](#s1-2) |
| CPU 节点要不要 NCCL | CPU 版 PyTorch 不含 NCCL，只能用 gloo | [1.1](#s1-1) |
| 脚本里不写 `srun` 直接跑 python | 只在第一个节点起 1 个进程，其余节点空着 | [2.1](#s2-1) |
| 作业脚本里的命令报 `command not found` | 脚本在**计算节点**上执行，命令要在计算节点上存在 | [2.2](#s2-2) |
| 多节点作业一个任务失败，其余怎么办 | 默认不杀其余任务；要快速失败用 `srun --kill-on-bad-exit=1` | [3.1](#s3-1) |
| 作业显示 COMPLETED 但任务其实失败了 | batch 脚本缺 `set -e`，最后一条命令成功掩盖了失败 | [3.2](#s3-2) |
| `srun` 直接起 MPI 程序报 `OMPI was not built with SLURM's PMI support` | 加 `--mpi=pmix`（本集群支持）；`pmi2` 不支持 | [4.3](#s4-3) |
| 每节点多卡该怎么写资源申请和发起 | `--ntasks-per-node=<GPU数> --gpus-per-task=1`（每 GPU 一个任务），或每节点一个 `torchrun`（本集群测不了多卡） | [5.2](#s5-2) |
| docker 容器里的 GPU 作业：容器看到所有 GPU、`scancel` 后容器残留 | 显式传 `--gpus device=$CUDA_VISIBLE_DEVICES`；容器放后台，脚本 `trap` TERM 后 `docker stop` | [6.4](#s6-4)、[6.6](#s6-6) |

---

<a id="s1"></a>

## 1. 分布式通信：gloo / NCCL

> ✅ 本节为实测。PyTorch 在本集群上做跨节点集合通信（all_reduce 等）：支持哪些后端（1.1）、网卡与环境变量的坑（1.2）、2 节点实测的命令与结果（1.3）。

<a id="s1-1"></a>

### 1.1 分布式通信后端（`torch.distributed`）

| 节点 | PyTorch | gloo | nccl | mpi |
|---|---|---|---|---|
| CPU ×3 | 2.15.0+cpu | ✅ | ❌（CPU 版不含） | ❌ |
| GPU ×3 | 2.15.0+cu132 | ✅ | ✅（NCCL 2.30.7） | ❌ |

- **gloo**：走 TCP，CPU / GPU 节点都能用，CPU 张量的集合通信用它；
- **nccl**：仅 GPU 节点，GPU 张量用它。本集群**没有 InfiniBand**（NCCL 日志 `NET/IB : No device found`），实际走 `NET/Socket`，即 TCP；
- **mpi**：未编译进 PyTorch，`backend="mpi"` 不可用。系统的 OpenMPI 4.1.6 是独立的，只提供 `mpirun`/`mpicc`（`basic-3-8vcpu-3-h100.md` 第 4 节）；
- 查询命令：

```bash
python3 -c "import torch.distributed as d; print(d.is_gloo_available(), d.is_nccl_available(), d.is_mpi_available())"
```

[↑ 返回头部](#top)

<a id="s1-2"></a>

### 1.2 网卡与环境变量（两个坑）

每台机器有两块网卡：`eth0`（公网 IP，另带 10.13.x.x）和 `eth1`（VPC 内网 `10.100.0.x`）。集合通信**应走 `eth1`**（内网免费、低延迟，公网计流量费）。

| 后端 | 必须/建议 | 说明 |
|---|---|---|
| gloo | **必须** `GLOO_SOCKET_IFNAME=eth1` | 不设会失败：gloo 把本机主机名解析成 `/etc/hosts` 里的 `127.0.1.1 <主机名>`，对端连 `127.0.1.1` 报 `Connection refused`（实测，错误 `Gloo connectFullMesh failed ... remote=[127.0.1.1]`）。与 `basic-3-8vcpu-3-h100.md` 第 3.3 节 ⚠️ 的 127.0.1.1 是同一个根因 |
| nccl | **建议** `NCCL_SOCKET_IFNAME=eth1` | 不设时 NCCL 把 `eth0`、`eth1` 都列为候选（日志 `NET/Socket : Using [0]eth0 [1]eth1`），**没有确认默认选了哪块**，设上可避免走公网 |
| nccl | **每次都设** `NCCL_IB_TC=104` | 约定：任何 NCCL 运行都在每个 rank 上导出，并在结果里写明。本集群无 IB，该变量实际不起作用，但仍按约定设置 |

[↑ 返回头部](#top)

<a id="s1-3"></a>

### 1.3 跨节点通信实测

最小测试：2 节点各 1 进程，`all_reduce` 一个 1M 元素的张量，rank r 的值为 r+1，期望结果 3.0。用 `torchrun` 经 ssh 启动（两台各执行一条，`--node-rank` 分别为 0 / 1，`--master-addr` 是 rank 0 的**内网 IP**）：

```bash
# gloo（CPU 节点；rank0=rs-nyc2-8vcpu-1 10.100.0.9）
GLOO_SOCKET_IFNAME=eth1 torchrun --nnodes=2 --nproc-per-node=1 --node-rank=<0|1> \
  --master-addr=10.100.0.9 --master-port=29521 ar_test.py gloo

# nccl（GPU 节点；rank0=rs-nyc2-h100x1-1 10.100.0.4）
NCCL_SOCKET_IFNAME=eth1 NCCL_IB_TC=104 torchrun --nnodes=2 --nproc-per-node=1 --node-rank=<0|1> \
  --master-addr=10.100.0.4 --master-port=29522 ar_test.py nccl
```

`ar_test.py` 的核心逻辑：`dist.init_process_group(backend)` → 按 rank 填值 → `dist.all_reduce(x)` → 校验每个元素等于 `world*(world+1)/2`；nccl 时张量放 `cuda:0`。

| 测试 | 节点 | 结果 |
|---|---|---|
| gloo，`GLOO_SOCKET_IFNAME=eth1` | rs-nyc2-8vcpu-1 / -2 | ✅ `allreduce=3.0 expect=3.0` |
| gloo，不设 `GLOO_SOCKET_IFNAME` | 同上 | ❌ `Connection refused`（127.0.1.1） |
| nccl，`NCCL_IB_TC=104` + `NCCL_SOCKET_IFNAME=eth1` | rs-nyc2-h100x1-1 / -2 | ✅ `allreduce=3.0`，日志 `Using network Socket`、`via NET/Socket/0` |
| nccl，仅 `NCCL_IB_TC=104`（未指定网卡） | 同上 | ✅ `allreduce=3.0` |

**覆盖范围与边界**（没测的不要当成已验证）：

- 1.3 的测试只覆盖 2 个节点、每节点 1 进程；CPU 第 3 台、GPU 第 3 台、3 节点同跑未在这里测；
- 只验证功能正确，**未测带宽/延迟**；
- 是 root 经 ssh + `torchrun` 直接启动，**没有走 Slurm**；
- 测试脚本放在各节点 `/tmp`，测完已删除。

走 Slurm 的做法（`sbatch` + `srun`，`MASTER_ADDR` 从 `/etc/hosts` 取内网 IP，gloo、1/2/3 个 CPU 节点、1–4 GiB all_reduce）见 `basic-project1.md`，实测结果在其第 8 节。

[↑ 返回头部](#top)

---

<a id="s2"></a>

## 2. sbatch / srun / 环境变量

> 概念说明为 Slurm 的通用行为；示例里的作业号、节点名、变量值来自 project1 的实测（作业 80/81/82，见 `basic-project1.md` 第 8 节）。

<a id="s2-1"></a>

### 2.1 sbatch 与 srun 的分工

`sbatch` 负责**申请资源**：在 head 上提交，排队，分到节点后只在**第一个节点**上把脚本执行一遍；`srun` 负责**在已分到的资源上启动进程**：不重新排队，直接用 `sbatch` 分到的节点，在每个节点各起一份。

| 写法（`sbatch -N 3`） | 实际效果 |
|---|---|
| `python3 allreduce_bench.py` | 只在第一个节点起 1 个进程，另外两个节点空着 |
| `srun python3 allreduce_bench.py` | 3 个节点各起 1 个进程，共 3 个 |

[↑ 返回头部](#top)

<a id="s2-2"></a>

### 2.2 作业脚本在哪里执行

`sbatch` 在 head 上**提交**：把脚本和选项交给 head 上的调度器（`slurmctld`），`#SBATCH` 行只是写在文件里的参数，等价于命令行选项。调度器排队、分到资源后，在**第一个分到的计算节点**上执行脚本（Slurm 先把脚本复制到该节点的 `/var/lib/slurm/slurmd/job<作业号>/slurm_script` 再运行），从脚本第一行命令起一路执行；此时 `#SBATCH` 行只是普通注释。head 只负责接收和调度，**不运行作业脚本**。

所以脚本里用到的命令必须在**计算节点**上存在，而不是 head 上存在。project1 首次运行就栽在这里：计算节点缺 `scontrol`（见 `basic-project1.md` 第 7 节）。

[↑ 返回头部](#top)

<a id="s2-3"></a>

### 2.3 sbatch 提交之后：作业的端到端生命周期

以 project1 的 `sbatch -N 2 allreduce.sbatch` 为例，从敲下命令到日志写完，依次发生这些事（组件位置：`slurmctld` 在 head，`slurmd` 在每个计算节点，`slurmstepd` 是 `slurmd` 为每个作业/任务临时起的管理进程）：

| 阶段 | 谁、在哪 | 发生什么 |
|---|---|---|
| 1. 提交 | `sbatch` 命令，在 hpc 上 | 读入脚本，解析 `#SBATCH` 行（命令行选项如 `-N 2` 优先），连同当前工作目录、环境变量一起，通过 RPC 发给 `slurmctld`。收到作业号后打印 `Submitted batch job N` 并**立刻返回**，不等作业运行 |
| 2. 校验与入队 | `slurmctld`，在 head 上 | 检查请求是否可能满足：分区 `cpu` 存在，`-N`、`--cpus-per-task=8`、`--mem=13G`、`--time` 不超过分区和节点的能力（节点是 8 vCPU、`RealMemory` 15000），不满足就直接拒绝。通过则分配作业号、**保存一份脚本副本**、把作业放进队列，状态 `PENDING`（`squeue` 里 `ST=PD`）。所以提交之后再改原脚本，已排队的作业不受影响 |
| 3. 排队等待 | `slurmctld` | 在 `PENDING` 里等，`squeue` 的 `NODELIST(REASON)` 给出原因：`Dependency`（等 `afterany` 指定的前一个作业结束）、`Priority`（前面还有更优先的作业）、`Resources`（资源暂时不够）。`run_all.sh` 一口气提交 3 个作业，后两个会停在 `Dependency` |
| 4. 分配资源 | `slurmctld` 的调度器 | 条件满足后，在 `cpu` 分区里挑出满足 `-N`、`--ntasks-per-node=1`、`--cpus-per-task=8`、`--mem=13G` 的空闲节点。8 个 CPU 就是整个节点的 vCPU 数，所以一个节点同时只能放一个这样的作业（由这几个数字推出）。分配成功后作业变 `RUNNING`，这些节点被标记为已占用，`--time` 的计时从此开始 |
| 5. 在第一个节点上运行脚本 | 第一个节点的 `slurmd` → `slurmstepd` | `slurmctld` 通知第一个节点启动批处理：`slurmd` 把脚本复制到本机 `/var/lib/slurm/slurmd/job<作业号>/slurm_script`，以提交用户（`rshue`）的身份起 `slurmstepd`，工作目录设为提交目录，环境变量为提交时的环境加上 `SLURM_*`，打开 `--output` 指定的日志文件（`logs/` 在 NFS 上，目录不存在就失败），然后执行脚本。这就是 `sacct` 里的 `.batch` 行。head 不参与运行 |
| 6. 脚本里的 `srun` | `srun` → `slurmctld` → 各节点 `slurmd` | `srun` 读 `SLURM_JOB_ID` 等变量，向 `slurmctld` 申请在**本作业已有的分配内**创建一个 step（不再排队）。各分到的节点上的 `slurmd` 各起一个 `slurmstepd` 去启动 `python3`，并设置 `SLURM_PROCID` 等。进程的输出经 `srun` 转发到批处理脚本的标准输出，也就写进了同一个日志文件。这就是 `sacct` 里的 `.0` 行；详细过程见 3.6 |
| 7. 结束与清理 | `slurmctld`、各节点 `slurmd` | 脚本退出后批处理 step 结束，作业进入 `COMPLETING`：清理残留进程，释放节点。最终状态由脚本退出码决定（0 为 `COMPLETED`，非 0 为 `FAILED`；见第 3.2 节）。超过 `--time` 则被终止，状态 `TIMEOUT`。最后写入记账数据库，`sacct` 才查得到 |

**怎么在 project1 里看到这些阶段**

- 阶段 3–4：提交后马上 `squeue`，能看到 `PD`、`R`；
- 阶段 5–6：`sacct -j <作业号>` 里的 `.batch`、`.0` 两行（`basic-project1.md` 第 6 节），日志文件的第一批输出是各 rank 的 `[rank N/总数] host=...`；
- 阶段 7：作业结束后 `squeue` 里消失，`sacct` 里状态变 `COMPLETED`。

> 验证状态：`PENDING → RUNNING → COMPLETED`、`.batch`/`.0` 两行、日志集中在一个文件，在作业 80/81/82 上都见到了。阶段 2、4、5 的内部细节（校验项、脚本复制位置、选节点的方式）是 Slurm 的通用设计，没有在本集群逐项验证。

[↑ 返回头部](#top)

<a id="s2-4"></a>

### 2.4 环境变量：三类

| 类型 | 谁设置 | 例子 | 特点 |
|---|---|---|---|
| 分配信息 | Slurm，设在批处理脚本的环境里 | `SLURM_JOB_ID`、`SLURM_JOB_NODELIST`、`SLURM_NTASKS`、`SLURM_SUBMIT_DIR` | `srun` 读它们知道往哪些节点起几个进程；脚本也用它们取作业号、节点列表、提交目录 |
| 脚本自己 `export` 的 | 作业脚本（project1 的 `allreduce.sbatch`） | `MASTER_ADDR`、`MASTER_PORT`、`GLOO_SOCKET_IFNAME`、`OMP_NUM_THREADS` | 只设置一次，`srun` 启动的所有进程继承同一份，值都一样 |
| 每个进程各自的 | Slurm，`srun` 启动进程时设置 | `SLURM_PROCID`（编号 0、1、2…） | 每个进程不同；程序靠它确定 rank，靠 `SLURM_NTASKS` 知道总数 |

`srun` 靠这几个变量知道"在几个节点、哪些节点运行"，所以脚本里的 `srun python3 allreduce_bench.py` 后面不用再写任何参数：

| 信息 | 变量 | 例子（`-N 3`） |
|---|---|---|
| 属于哪个作业 | `SLURM_JOB_ID` | `82` |
| 在哪些节点上运行 | `SLURM_JOB_NODELIST` | `rs-nyc2-8vcpu-[1-3]` |
| 几个节点 | `SLURM_JOB_NUM_NODES` | `3` |
| 每节点几个进程 | `SLURM_NTASKS_PER_NODE` | `1` |
| 总共几个进程 | `SLURM_NTASKS` | `3` |

- `srun` 命令行上显式写了 `-N`、`-n` 时以命令行为准，环境变量只是默认值；
- 环境变量不是唯一的通道：`srun` 凭 `SLURM_JOB_ID` 知道自己属于哪个作业后，还会与 Slurm 控制器通信，确认实际分到哪些节点并让各节点启动进程。所以"用哪些节点"是 Slurm 决定的，环境变量只是让 `srun` 找到这份决定；
- 对进程同理：进程放在哪个节点由 Slurm 决定，不是靠环境变量指定，环境变量只是把信息告知进程。

[↑ 返回头部](#top)

<a id="s2-5"></a>

### 2.5 哪些是 Slurm 提供的，哪些是 bash 的

- **Slurm 提供**：`sbatch`、`srun`、`scontrol`、`squeue` 等命令，`-N`、`--dependency` 等选项，`SLURM_*` 环境变量；
- **bash 的写法**：`$(dirname "$0")`、`${prev:+...}`、`$(...)`，与 Slurm 无关；
- **为什么作业脚本用 `SLURM_SUBMIT_DIR` 而不是 `$0`**：Slurm 会把批处理脚本复制到别处执行，`$0` 不再指向原目录；`SLURM_SUBMIT_DIR` 的值是执行 `sbatch` 时所在的目录。

[↑ 返回头部](#top)

<a id="s2-6"></a>

### 2.6 `srun` 执行后，Slurm 做了什么

`srun` 跑在第一个节点的批处理脚本里，环境里已有 `SLURM_JOB_ID`、`SLURM_JOB_NODELIST`、`SLURM_NTASKS` 等变量，据此知道自己属于哪个作业。它**不重新排队**，只是在这个作业已分到的资源里新建一个 **step**（`sacct` 里的 `.0`）。

| 步骤 | 谁 | 做什么 |
|---|---|---|
| 1 | `srun` | 解析选项，没写的取环境变量默认值（`SLURM_NTASKS` 等） |
| 2 | `srun` → `slurmctld` | 请求创建 step：不超出作业分配，也不和同一作业里其他正在跑的 step 抢资源 |
| 3 | `slurmctld` | 批准后分配 step 号，决定任务布局（哪些节点、各几个任务、`SLURM_PROCID` 怎么编），签发一份**带签名的 step 凭证**（munge 认证）返回给 `srun` |
| 4 | `srun` | 在本机开监听端口收各任务的输出和状态，并向每个节点的 `slurmd` 发"启动任务"请求，附上凭证、命令、工作目录、环境变量 |
| 5 | 各节点 `slurmd` | **验凭证**，通过后以提交用户身份起 `slurmstepd`；它建 cgroup、设置 CPU 绑定，设好 `SLURM_PROCID`、`SLURM_NODEID`、`SLURM_LOCALID` 等，再 `exec` 出任务进程 |
| 6 | `slurmstepd` ↔ `srun` | 任务的 stdout/stderr 经 `slurmstepd` 通过 TCP 转发回 `srun`，`srun` 写到自己的标准输出（即批处理脚本的 stdout，也就是日志文件）；`srun` 也把 Ctrl-C、SIGTERM 等信号转发给任务 |
| 7 | `slurmstepd` → `srun` | 任务退出后上报退出状态；`srun` 收齐后打印非 0 的错误，退出码取各任务的最大值（见 3.6） |
| 8 | `slurmctld` | step 完成，写入记账数据库，`sacct` 才出现 `.0` 行 |

**Slurm 不负责 rank 之间的通信。** 它只负责启动进程、给环境变量、转发输出。rank 之间怎么连是 PyTorch 自己的事：每个 rank 按 `MASTER_ADDR:MASTER_PORT` 连到 rank 0，再建立 gloo 的全连接。所以通信没有走 Slurm 的 PMI/PMIx，网卡问题（`eth1`、`127.0.1.1`，见第 1.2 节）只能靠脚本里的环境变量解决。

节点启动失败（如找不到 `python3`）时，`srun` 报 `launch failed` 或 `execve()` 错误，此时任务根本没跑起来，与"任务启动后在内部失败"（3.1、3.6）是两种情形。

**本集群上的实测依据**（hpc 上只读查询，2026-11-15）：

| 项 | 值 | 说明 |
|---|---|---|
| `sacct -j 82` 的 `82.0` | 3 节点，`AllocCPUS=24` | 每节点 8 个 CPU，与 `--cpus-per-task=8` 一致，说明 step 拿到了完整的 8 核（只看了记账分配，没核对进程的实际 CPU 绑定） |
| `82.0` 开始时间 | 比作业开始晚 1 秒 | step 启动很快 |
| `TaskPlugin` | `task/cgroup,task/affinity` | CPU 约束与绑定由 cgroup 和 affinity 做 |
| `ProctrackType` | `proctrack/cgroup` | 用 cgroup 跟踪作业里的进程 |
| `MpiDefault` | 空 | 默认不启用 PMI/PMIx，与"通信不走 Slurm"一致 |
| `TreeWidth` | 16 | 消息按树转发，3 个节点时由 `srun` 直接联系 |
| `SelectType` / `SelectTypeParameters` | `select/cons_tres` / `CR_CORE_MEMORY` | 核和内存都是可消耗资源；一个节点的 8 个核被一个 8 核作业占满后，同节点放不下第二个 |

> 验证状态：上表的配置值和 `sacct` 数字是实测；第 1–8 步的内部流程（step 凭证、`slurmstepd` 的动作、消息转发方式）是 Slurm 的通用设计，未在本集群逐项验证。

[↑ 返回头部](#top)

<a id="s2-7"></a>

### 2.7 直接 `srun` 与 `sbatch` + `srun`

| | 直接 `srun`（如 `srun -p cpu -N 3 python3 x.py`） | `sbatch` + `srun`（project1） |
|---|---|---|
| 申请资源 | `srun` 自己申请，一步到位 | `sbatch` 申请，脚本里的 `srun` 复用已分到的节点 |
| 运行方式 | **前台**：申请不到会卡在终端里等，运行时占着终端 | **后台**：`sbatch` 提交后立刻返回，在队列里排队、运行 |
| 断开 ssh | 作业随之终止 | 作业不受影响 |
| 输出 | 直接显示在终端 | 写进日志文件 |
| 环境变量、前置步骤 | 要在命令行里手动设置 | 写在脚本里，每次一致，可重复提交 |
| 适合 | 临时调试、短任务 | 正式运行、耗时长、要重复跑 |

project1 用 `sbatch` + `srun`：要先算出 rank 0 的内网 IP（`MASTER_ADDR`），这要等分到节点后才知道，所以需要一段"分到节点后先执行"的脚本，且测试要排队、跑几分钟，放后台更省事。调试可用 `salloc`：先申请资源得到交互 shell，再手动 `srun`。

[↑ 返回头部](#top)

<a id="s2-8"></a>

### 2.8 在 head 与计算节点上运行 `srun` 有区别吗

> 📖 Slurm 23.11 的通用行为。本集群里只验证过计算节点装 `slurm-client` 后 `scontrol ping` 返回 UP，**没有在 head 或计算节点上直接跑过 `srun`**。

**决定行为的不是"在哪个节点"，而是当前 shell 里有没有 `SLURM_JOB_ID`**，即 `srun` 是否处在某个作业的分配里。

| 场景 | `SLURM_JOB_ID` | `srun` 的行为 |
|---|---|---|
| 在 `sbatch` 脚本里（第一个计算节点上） | 有 | 不排队，在已有分配里新建 step |
| 在 `salloc` 的 shell 里 | 有 | 同上，只建 step |
| 在 head 上直接敲 `srun` | 无 | **先向 `slurmctld` 申请新分配并排队**，分到后再建 step，等于 `sbatch` 和 `srun` 合在一起，前台阻塞 |
| ssh 到某个计算节点后直接敲 `srun` | 无 | 与 head 上完全一样：计算节点只是一台客户端机器，没有特权，也不会优先用这台机器 |

**直接 `srun` 时，进程分别在哪**

- `srun` 进程跑在你敲命令的那台机器上，输出直接显示在你的终端；
- 任务进程跑在 Slurm 分配的节点上。head 不在 `cpu`、`gpu` 分区里，不会被分到任务；
- `srun` 进程要一直活着，**ssh 断了作业就没了**。所以正式运行用 `sbatch`，让 `srun` 活在计算节点上，不依赖终端。

**环境从哪来**

- 在 `sbatch` 里，批处理脚本的环境默认是**提交时 `sbatch` 所在 shell 的环境**（`--export=ALL`）加上 `SLURM_*`，即使脚本跑在计算节点上；脚本里的 `srun` 再把这份环境传给各任务；
- 在计算节点上直接 `srun`，环境就是该节点上那个 shell 的；
- head 与计算节点的 `PATH`、Python 环境、模块不一致时，同一条命令的结果可能不同。project1 在脚本里显式 `export` 需要的变量，避免依赖这一点。

**在任何一台机器上直接 `srun`，它需要**

| 条件 | 说明 |
|---|---|
| `slurm-client` 包 | 提供 `srun`、`scontrol`。计算节点原来没装，所以 job 75–77 失败；现在 6 个计算节点都装了（见 `basic-project1.md` 第 7 节） |
| munge 且密钥一致 | 与 `slurmctld`、`slurmd` 认证 |
| `slurm.conf` 可读 | 知道 `slurmctld` 在哪 |
| 网络可达 | 到 `slurmctld`（默认 6817）；各计算节点要能**回连** `srun` 所在的机器，因为输出和状态是 `slurmstepd` 主动连回 `srun` 的（2.6 第 6 步） |
| 用户在所有节点 UID 一致 | `rshue` 在 7 台上都是 UID 1001 |

没有查本集群有没有限制 `srun` 回连端口（`SrunPortRange`）的配置；节点都在同一个 VPC，一般不会遇到。

**对 project1 的含义**

- `allreduce.sbatch` 里的 `srun` 属于上表第一种场景，只建 step、不排队，也不依赖终端；
- 调试可用 `salloc`：它在 head 上给一个带 `SLURM_JOB_ID` 的 shell，里面的 `srun` 与批处理脚本里的行为一致，但 `srun` 进程在 head 上、依赖 ssh（见 2.7）。

[↑ 返回头部](#top)

---

<a id="s3"></a>

## 3. 多节点作业出错时，Slurm 如何处理

> 📖 本节主要是 Slurm 23.11 的通用行为，**未在本集群做故障注入验证**，各条验证状态见 [3.7](#s3-7)。

核心：Slurm 管理的单位是**整个作业分配**，不是单个节点；作业最终状态由 **batch 脚本的退出码**决定（脚本跑在第一个节点上，不在 head）。

<a id="s3-1"></a>

### 3.1 任务（进程）出错：srun 的行为

| 选项 | 行为 |
|---|---|
| 默认（`KillOnBadExit=0`） | 某任务以非 0 退出，srun 只打印 `srun: error: <node>: task N: Exited with exit code X`，**不杀其他任务**，等它们自己结束 |
| `srun --kill-on-bad-exit=1`（`-K`） | 任一任务非 0 退出，立即终止整个 step，是分布式训练常用的"快速失败" |
| `srun -W N`（`--wait`） | 第一个任务退出后，最多再等 N 秒，之后杀掉剩余任务 |

- srun 自己的退出码 = 各任务退出码中最大的；被信号杀死的任务按 128+信号 计。

[↑ 返回头部](#top)

<a id="s3-2"></a>

### 3.2 作业状态：以 batch 脚本退出码为准

- 脚本退出码 0 → `COMPLETED`；非 0 → `FAILED`。
- 脚本里有 `set -e` 时，srun 返回非 0 脚本立即退出，作业变 `FAILED`。**没有 `set -e` 且 srun 后面还有命令，最后一条成功就会显示 `COMPLETED`，任务实际已失败**。
- `sacct` 分层显示：`.batch`（脚本本身）和 `.0`（srun 的 step）各有 `ExitCode`，格式 `退出码:信号`。

[↑ 返回头部](#top)

<a id="s3-3"></a>

### 3.3 节点故障（slurmd 失联、机器宕机）

- 分配的节点变 DOWN，默认**杀掉整个作业**，状态 `NODE_FAIL`。
- 允许重排队（`--requeue`，或集群 `JobRequeue=1`）则回到 PENDING 重新调度。
- `sbatch --no-kill`（`-k`）：节点故障后作业继续跑剩下的节点，仅适合能容错的程序。
- 其他终止状态：`TIMEOUT`（超 `--time`）、`OUT_OF_MEMORY`（超 `--mem`）、`CANCELLED`（scancel；先发 SIGTERM，等 `KillWait`（默认 30 秒）后发 SIGKILL）。

[↑ 返回头部](#top)

<a id="s3-4"></a>

### 3.4 对 gloo / NCCL 集合通信的影响

| 情形 | 现象 |
|---|---|
| 某 rank 进程崩溃 | TCP 连接关闭，其他 rank 的 gloo 通常很快抛 `Connection closed by peer` 并退出，一般不会长时间卡住 |
| 某节点卡死、网络断开 | 其他 rank 卡在 `all_reduce`，直到 `init_process_group` 设定的 timeout（project1 为 10 分钟）或作业 `--time` 到期 |
| 想让整个作业立刻失败 | `srun --kill-on-bad-exit=1` |

[↑ 返回头部](#top)

<a id="s3-5"></a>

### 3.5 作业依赖与失败

- `sbatch --dependency=afterany:<jobid>`：前一个作业无论成败，后一个都会跑（project1 的 `run_all.sh` 用的就是它）。
- `afterok:<jobid>`：前一个失败后，后一个一直 PENDING，原因 `DependencyNeverSatisfied`，需手动 `scancel`。

[↑ 返回头部](#top)

<a id="s3-6"></a>

### 3.6 多个 rank 的结果如何汇总成作业状态

```
每个 rank（python 进程）：退出码 / 信号
   ↓  每个节点的 slurmstepd 对本节点任务 wait，记录退出状态并上报
srun（跑在 batch 脚本所在的第一个节点）：收齐所有任务状态，得到 step 状态和 srun 退出码
   ↓  srun 的退出码交给 batch 脚本
batch 脚本：脚本自己的退出码 → 作业状态
```

| 层次 | 规则 |
|---|---|
| 任务 | 每个 rank 是独立进程，各有退出码；Python 未捕获异常退出码为 1，被信号杀死按信号计 |
| srun | 对每个非 0 任务打印一条错误（相同状态的会合并），如 `srun: error: <node>: task 2: Exited with exit code 1`；srun 退出码 = 所有任务退出码的**最大值**（信号按 128+信号）；默认要等所有任务都结束才返回 |
| step（`sacct` 的 `.0` 行） | `ExitCode` 同样取最大值，格式 `退出码:信号`；非 0 则 `FAILED` |
| 作业（`sacct` 主行） | **只看 batch 脚本的退出码**：0 → `COMPLETED`，非 0 → `FAILED`；step 失败要经 batch 脚本才会传给作业。`DerivedExitCode` 是各 step 中最大的退出码，与作业自己的 `ExitCode` 是两个字段 |

3 个 rank 的例子：

| 情况 | srun 输出与退出码 | 作业 |
|---|---|---|
| rank2 抛异常退出（1），rank0、rank1 随后因连接断开也抛异常（1） | 三条错误，退出码 1 | `FAILED`，`1:0` |
| rank2 被 OOM 杀（SIGKILL），rank0、rank1 随后异常退出（1） | rank2 显示被杀，另两条退出码 1；srun 退出码取最大值 137 | `FAILED`，`137:0` |
| 三个 rank 都返回 0，但 check 为 FAIL | 无报错，退出码 0 | `COMPLETED`（project1 的 check 失败不改退出码） |

`--kill-on-bad-exit=1` 改变的只是"收到第一个非 0 退出后立刻杀掉该 step 的其余任务"。它只对"某任务以非 0 退出"这个事件有反应：进程卡死、节点失联时没有这个事件，救不了；节点失联走另一条路径（slurmctld 发现节点 DOWN → 作业 `NODE_FAIL`，见 3.3）。

对 project1 的含义：rank 异常退出会反映在 srun 退出码里，再经 `set -e` 传到作业状态，这条路径是通的；两个"沉默失败"的缺口是 check 不通过不改退出码（作业仍是 COMPLETED），以及 rank 卡死时没有退出事件，只能等 10 分钟的 gloo timeout。

[↑ 返回头部](#top)

<a id="s3-7"></a>

### 3.7 验证状态

| 内容 | 状态 |
|---|---|
| 作业失败时 `sacct` 分层显示 `.batch`/`.0` 与 `ExitCode`（`127:0`） | ✅ 已见（project1 首次运行 job 75–77，原因是计算节点缺 `scontrol`，见 `basic-project1.md` 第 7 节） |
| 3.1 的 `--kill-on-bad-exit`、`-W` 行为 | ❌ 未测 |
| 3.3 的 `NODE_FAIL`、重排队、`--no-kill` | ❌ 未测 |
| 3.4 的 rank 崩溃 / 卡死时 gloo 的实际表现 | ❌ 未测 |
| 3.6 的汇总规则（srun 退出码取最大值、作业状态只看 batch 脚本、`DerivedExitCode`）与 3 个 rank 的例子 | ❌ 未测（只在 job 75–77 见到单个失败 → `FAILED`） |
| 本集群的 `KillOnBadExit` / `JobRequeue` / `KillWait` 配置值 | ❌ 未查（可在 hpc 上执行 `scontrol show config \| grep -Ei 'KillOnBadExit\|JobRequeue\|KillWait'`） |

[↑ 返回头部](#top)

---

<a id="s4"></a>

## 4. MPI 任务的创建方式（Slurm + Open MPI）

> 原理为 Slurm / PMIx / Open MPI 的通用设计；"本集群支持哪些方式"来自探测作业 96 和 project2-2 的作业 102–106（2026-11-15，GPU 分区，实测），见 [4.3](#s4-3)。用法与完整输出见 `basic-project2-2.md`。

<a id="s4-1"></a>

### 4.1 要解决的问题：接线（wire-up）

MPI 程序的各个 rank 起来后，必须先知道：我是第几个、一共几个、哪些 rank 在同一节点、每个 rank 的网络地址。这一步叫**接线**，发生在 `MPI_Init` 里，需要有一个"进程管理服务"来提供。PyTorch 里 `torchrun` 靠 `MASTER_ADDR:MASTER_PORT` 的会合做的是同一件事。

**注意**：MPI 的接线（PMIx）与 PyTorch 的 `MASTER_ADDR` 会合是**两件事**。`mpirun` / `srun --mpi=pmix` 只负责把进程起起来、告诉它们编号（以及为 MPI 程序接线）；像 project2-2 的 `allreduce_bench.py` 这种非 MPI 程序，进程之间怎么连上，仍由 NCCL / PyTorch 用 `MASTER_ADDR:MASTER_PORT` 决定，与 PMIx 无关。

PMIx 是这类服务的标准接口：每个 rank（MPI 库里的 PMIx 客户端）在本机连上本节点的 PMIx 服务端。本集群 rank 的环境里 `PMIX_SERVER_URI` 是 `tcp4://127.0.0.1:<端口>`，即本机回环上的 TCP（目录里是否另有 Unix socket 没查）。

| 操作 | 作用 |
|---|---|
| 取作业信息 | 我的 rank、总数、本节点有哪些 rank、节点列表（服务端事先登记好的） |
| `put` / `commit` | 每个 rank 发布自己的通信地址 |
| `fence` | 一次集体操作：所有 rank 到齐，各节点的服务端互相交换数据 |
| `get` | fence 之后，取任意对端的地址 |

[↑ 返回头部](#top)

<a id="s4-2"></a>

### 4.2 `srun --mpi=pmix` 的原理

```
srun ──▶ slurmctld：创建 step，确定哪些节点、几个 rank
              │
              ▼
   各节点的 slurmstepd（Slurm 的 pmix 插件）：
      ① 在本节点内嵌启动一个 PMIx 服务端
      ② 把作业信息登记进去（rank 映射、节点列表、本地 rank）
      ③ fork 出本节点的 rank，并在环境里设 PMIX_RANK、PMIX_NAMESPACE、服务端 socket 路径等
              │
              ▼
   每个 rank 的 MPI_Init：
      连上本机服务端 → put 自己的 TCP 地址 → fence（各节点 slurmstepd 之间交换）→ get 到所有对端地址
              │
              ▼
   之后 rank 与 rank 之间直接建立 TCP 连接，数据不经过 Slurm
```

要点：
- **Slurm 自己充当进程管理器**：`slurmstepd` 里嵌了 PMIx 服务端，不需要额外守护进程（与 `mpirun` 的集成程度对比见 [4.4](#s4-4)）；
- **每个 rank 就是一个 Slurm 任务**，所以 `--kill-on-bad-exit`、记账、cgroup 隔离、信号转发都直接管到每个 rank；
- 通信的数据面不经过 Slurm，Slurm 只参与"接线"；
- **环境变量**：`srun` 默认把批处理脚本的环境整个带给任务（`--export=ALL` 是默认），所以 `MASTER_ADDR`、`NCCL_*` 等不需要像 `mpirun` 那样逐个转发（4.7）；
- **退出**：所有任务结束后 step 结束，`srun` 的退出码是各任务退出码的最大值；任一任务非 0 退出时，`--kill-on-bad-exit=1` 让 Slurm 立刻终止其余任务（默认不终止）；
- 需要两端的 PMIx 版本能对上：本集群 Slurm 插件是 `pmix_v5`，系统 PMIx 是 5.0.1，Open MPI 4.1.6 的客户端能连上（实测）。

[↑ 返回头部](#top)

<a id="s4-3"></a>

### 4.3 几种创建方式与本集群的支持情况

| 方式 | 谁提供接线服务 | 本集群 |
|---|---|---|
| **`srun --mpi=pmix`** | `slurmstepd` 里嵌的 PMIx 服务端；每个 rank 是一个 Slurm 任务 | ✅ 2 个 rank 起来，`MPI_Allreduce` 结果正确 |
| **`mpirun`（sbatch 里）** | `mpirun` 通过 `srun` 在每节点起一个 `orted`，它内嵌 PMIx 服务端并 fork rank；Slurm 只看到 `orted`，看不到 rank | ✅ 同上 |
| `srun --mpi=pmi2` | `slurmstepd` 提供 PMI2 服务，但 Open MPI 编译时没带 PMI2 客户端 | ❌ `OMPI was not built with SLURM's PMI support` |
| `srun`（不带 `--mpi`） | 没有任何服务提供 | ❌ 同样的报错，`MPI_Init` 找不到服务就退出（**不是**退化成每个进程自成一个 rank 0） |
| `mpirun` 经 ssh（`--mca plm rsh`） | `mpirun` 用 ssh 登录各节点起进程 | ❌ `Permission denied (publickey)`，节点之间没有免密 ssh |

**几点说明**：
- **反面例子的写法**（`negative.sbatch`）：`mpirun` 经 ssh 时加 `-o BatchMode=yes`，没有密钥就立刻失败，而不是停在密码提示上；加 `-o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=no`，不会在用户的 `~/.ssh/known_hosts` 里留下记录；每条命令外面包 `timeout`，防止卡住；
- **最小的接线检验**（`hello_mpi.c`）：每个 rank 贡献 `rank+1` 做 `MPI_Allreduce` 求和，结果应等于 `s(s+1)/2`；算对，说明 rank 之间真的连通了，不只是进程起来了；
- **工具只在计算节点上**：head 上没有 `mpicc`、`mpirun`、`torchrun`，也没有 `torch`（只有 `python3`，实测），所以编译和运行都要放在作业里（计算节点上有）。

各方式下"我是第几个"的变量（实测）：

| 方式 | `OMPI_COMM_WORLD_RANK` | `PMIX_RANK` | `SLURM_PROCID` |
|---|---|---|---|
| `mpirun` | 有（0、1） | 有（0、1） | **两个 rank 都是 0**（它是启动 `orted` 的任务的编号，不是 MPI rank） |
| `srun --mpi=pmix` | 没有 | 有（0、1） | 有（0、1），与 rank 一致 |

所以**统一取 rank 可以用 `PMIX_RANK`**，不能用 `SLURM_PROCID`。`mpirun` 下 rank 环境里的 `SLURM_*` 是启动 `orted` 的那个 step 的值（3 节点时 rank 1 的 `SLURM_NTASKS=1`、`SLURM_PROCID=0`），**总进程数要用 `OMPI_COMM_WORLD_SIZE`**。2、3 节点下都是这样（作业 102、103）。

两种方式的 PMIx 服务端不同（作业 102）：`mpirun` 是 Open MPI 自己内嵌的，`PMIX_SERVER_TMPDIR=/tmp/ompi.<主机名>.<uid>/...`；`srun --mpi=pmix` 是 `slurmstepd` 的，`PMIX_NAMESPACE=slurm.pmix.<作业号>.<step号>`、`PMIX_SERVER_TMPDIR=/var/lib/slurm/slurmd/pmix.<作业号>.<step号>/`。两者 `PMIX_VERSION` 都是 `5.0.1a1`，安全模式都是 `munge,native`。

**Slurm 眼里的差别**（`sacct` 不加 `-X`，作业 102）：`mpirun` 只有一个名为 `orted` 的 step（1 个任务，只在**非第一个节点**上，第一个节点的 `orted` 就是 `mpirun` 自己），看不到 rank；`srun --mpi=pmix` 的 step 以程序命名（`hello_mpi`，NTasks=2），每个 rank 是一个 Slurm 任务。`mpirun` 内部用 `srun` 起 `orted` 时，给那条 `srun` 加参数用 `OMPI_MCA_plm_slurm_args`（`ompi_info` 查到这个参数存在）。

[↑ 返回头部](#top)

<a id="s4-4"></a>

### 4.4 Slurm 与 MPI 的集成程度：`srun --mpi=pmix` 对 `mpirun`

"集成"有深浅。两种方式都用到了 Slurm 和 Open MPI，区别在于**谁是进程管理器**：

| | `srun --mpi=pmix` | `mpirun`（sbatch 里） |
|---|---|---|
| 谁是进程管理器 | **Slurm** | **Open MPI** |
| 谁创建 rank 进程 | `slurmstepd`（Slurm） | `orted`（Open MPI 的守护进程） |
| PMIx 接线服务在哪 | `slurmstepd` 内嵌（Slurm 的 pmix 插件） | `orted` / `mpirun` 内嵌（Open MPI 自己的） |
| Slurm 的角色 | 管理者 | 远程启动工具：`mpirun` 读作业的节点列表，再用 `srun` 在其他节点起 `orted` |
| Slurm 眼里有什么 | 每个 rank 一个任务 | 只有 `orted` 一个 step，看不到 rank |
| Slurm 的管理手段（记账、cgroup、`--kill-on-bad-exit`、信号转发） | 直接落在每个 rank 上 | 落在 `orted` 上，管不到 rank |
| 环境变量怎么传到 rank | 默认整个带过去 | 要用 `-x VAR` 逐个转发到远端（4.7） |
| 某个 rank 失败 | `--kill-on-bad-exit=1` 由 Slurm 终止其余任务 | `mpirun` 自己终止作业（通用行为，未测）；Slurm 管不到 rank |
| 耦合程度 | **深**：Slurm 取代 `mpirun` 做进程管理和接线 | **松**：Slurm 只负责把 `orted` 送到各节点 |

**深在哪里**（实测，作业 102、104）：

| 方面 | 依据 |
|---|---|
| 进程由 Slurm 创建 | `sacct` 里 step `hello_mpi` 的 NTasks = rank 数；`mpirun` 下 step 叫 `orted`，NTasks=1，只在非第一个节点 |
| 接线服务由 Slurm 提供 | `PMIX_NAMESPACE=slurm.pmix.<作业号>.<step号>`，`PMIX_SERVER_TMPDIR=/var/lib/slurm/slurmd/pmix.<作业号>.<step号>/`；`mpirun` 下是 `/tmp/ompi.<主机名>.<uid>/...` |
| rank 信息与 Slurm 一致 | `srun --mpi=pmix` 下 `PMIX_RANK` = `SLURM_PROCID`；`mpirun` 下 `SLURM_PROCID` 是 `orted` 的，两个 rank 都是 0 |

**三个要限定的地方**：

1. **只深在"启动和接线"这一层。** 进程起来后，rank 之间的数据通信（TCP、NCCL）不经过 Slurm。"深度集成"不等于 Slurm 参与通信；
2. **两边的 PMIx 要对得上。** 需要 Slurm 编译了 pmix 插件、MPI 库编译了 PMIx 客户端。本集群是对上的（Slurm 的 `pmix_v5`、系统 PMIx 5.0.1，实测通过）；`pmi2` 对不上（Open MPI 没带 PMI2 客户端），所以失败（4.3）；
3. **对非 MPI 程序，接线这一层没有被用上。** project2-2 的 `allreduce_bench.py` 从不调用 `MPI_Init`，不会去连 PMIx 服务端，这时用 `--mpi=pmix` 得到的只是"每个 rank 是一个 Slurm 任务"这部分好处（这是按设计的推断，实测看到的是程序正常工作）。

**一句话**：`srun --mpi=pmix` 让 Slurm 取代 `mpirun` 做进程管理和接线，与 MPI 在启动层深度集成；数据通信层两者互不相干。

[↑ 返回头部](#top)

<a id="s4-5"></a>

### 4.5 `mpirun` 如何访问其他节点、发布任务（`plm slurm`）

> 实测来自 project2-2 的作业 108（3 节点，`PLM_VERBOSE=1`，即 `mpirun --mca plm_base_verbose 10`，完整日志 `project2-2/logs/hello-108.out`）。

**起点**：`mpirun` 本身就是批处理脚本里的一个**普通进程**，跑在第一个节点上（即 `.batch` step 里）。此刻 Slurm 没有为它创建任何新 step，**Slurm 不认识 `mpirun`**，只知道批处理 step 里有个进程在跑。`mpirun` 从作业环境（`SLURM_JOB_NODELIST` 等）得知分到了哪些节点，再按 `-np` 和 `--map-by ppr:1:node` 决定"每个节点放 1 个 rank"。

**① 选哪种发起方式**：Open MPI 有多个"进程发起模块"（plm）：`rsh`（用 ssh）、`slurm`（用 `srun`）、`isolated` 等。启动时各自报优先级，选最高的。日志里：

```
Query of component [rsh] set priority to 10
Query of component [isolated] set priority to 0
Query of component [slurm] set priority to 75
Selected component [slurm]
```

在 Slurm 作业里 `slurm` 优先级最高，**自动选中，不需要 ssh**。强制改用 ssh（`--mca plm rsh`）会因节点间没有免密 ssh 而失败（`negative.sbatch`，`Permission denied (publickey)`）。

**② `mpirun` 实际调用的 `srun` 命令**（日志原文，3 节点，`mpirun` 在第一个节点）：

```
srun --ntasks-per-node=1 --kill-on-bad-exit --mpi=none --external-launcher \
     --nodes=2 --nodelist=rs-nyc2-h100x1-2,rs-nyc2-h100x1-3 --ntasks=2 \
     orted -mca ess "slurm" -mca ess_base_jobid "561643520" -mca ess_base_vpid "1" -mca ess_base_num_procs "3" \
           -mca orte_node_regex "rs-nyc[1:2]-h100x1-1,rs-nyc[1:2]-h100x1-2,rs-nyc[1:2]-h100x1-3@0(3)" \
           -mca orte_hnp_uri "561643520.0;tcp://10.100.0.4:33735" --mca plm_base_verbose "10"
```

| 参数 | 含义 |
|---|---|
| `--nodes=2 --nodelist=…-2,…-3 --ntasks=2 --ntasks-per-node=1` | 只在**除第一个节点以外**的节点上各起 1 个 `orted`；第一个节点上的 `orted` 功能由 `mpirun` 自己承担 |
| `--kill-on-bad-exit` | 任一个 `orted` 异常退出，Slurm 终止其余 `orted` |
| `--mpi=none` | 这一步不用 Slurm 的 MPI 接线；接线由 Open MPI 自己做 |
| `--external-launcher` | Slurm 提供给外部启动器（如 Open MPI）使用的选项；具体语义没有深究 |
| `orted -mca ess "slurm" …` | 要运行的守护进程及其参数：`ess_base_num_procs "3"` 与 3 个节点一致（`mpirun` + 2 个 `orted`），`orte_node_regex` 是节点列表 |
| **`orte_hnp_uri "…;tcp://10.100.0.4:33735"`** | **`mpirun` 的回连地址**：第一个节点的内网 IP 加一个随机端口。`orted` 起来后主动连它报到 |
| `--mca plm_base_verbose "10"` | 本次为了打印日志加的，`mpirun` 把自己的 MCA 参数也转发给了 `orted` |

用 `OMPI_MCA_plm_slurm_args` 可以给这条 `srun` 追加选项（project2-2 的 `bench.sbatch` 用它加了 `--gpus-per-node=1`）；本次探测没有设，所以命令里没有 GPU 选项。

**③ 之后发生的事**（按 Open MPI 的通用设计，日志里只看到了开头和结尾）：

1. Slurm 在其余节点上起好 `orted`；
2. 每个 `orted` 连回 `orte_hnp_uri`（`mpirun`），报到；
3. `mpirun` 通过这些连接下发：运行什么程序、环境变量（`-x` 指定的）、rank 编号；
4. `orted` fork 出本节点的 rank，设置 `OMPI_COMM_WORLD_*`、`PMIX_*`，由它内嵌的 PMIx 服务端为 rank 接线；
5. rank 结束后各节点的 `orted` 通过 `plm:base:receive update proc state` 向 `mpirun` 汇报，`mpirun` 返回；
6. rank 非 0 退出时，`mpirun` 通常会终止整个作业并返回非 0（通用行为，**未测**）；Slurm 的 `--kill-on-bad-exit` 只作用于 `orted` 那一步，管不到 rank。

**④ 与 Slurm 的关系**（`sacct`，作业 108）：

| step | 名称 | NTasks | 说明 |
|---|---|---|---|
| `108.0` | `orted` | **2** | 就是上面那条 `srun`，覆盖节点 2、3 |
| `108.1` | `hello_mpi` | 3 | 脚本里后一种方式 `srun --mpi=pmix` 的 step |

rank 是 `orted` 的子进程，Slurm 看不到。所以 rank 环境里的 `SLURM_*` 是 `orted` 那个 step 的值：节点 3 上的 rank 2 是 `SLURM_PROCID=1`、`SLURM_NTASKS=2`、`SLURM_STEP_ID=0`；节点 2 上的 rank 1 是 `SLURM_PROCID=0`，都**不是** MPI rank（4.3）。

**⑤ 对环境的依赖**：
- 计算节点上要有 `srun`（`slurm-client`）：`mpirun` 要在第一个节点上调用它。project1 第一次失败正是因为计算节点原来没有 `srun`（`basic-project1.md` 第 7 节）；缺 `srun` 时 `mpirun` 会怎样**没有单独测过**；
- `orted` 要能连回 `mpirun` 的地址：这里是第一个节点的内网 IP `10.100.0.4`，走 Open MPI 自己的控制通道，脚本里设 `OMPI_MCA_oob_tcp_if_include=eth1` 就是让它走内网网卡（不设时 3 节点是否可行没测）。

**如何自己看到这条命令**：提交时设 `PLM_VERBOSE=1`，如 `PLM_VERBOSE=1 sbatch -N 3 hello.sbatch`，日志里搜 `final top-level argv`。

[↑ 返回头部](#top)

<a id="s4-6"></a>

### 4.6 各发起方式下的"我是第几个"变量，与翻译层

程序需要的是 `RANK` / `WORLD_SIZE` / `LOCAL_RANK`。不同发起方式设置的变量名不同，且**有的变量在某些方式下不可靠**：

| 要的信息 | `torchrun` 启动 | `srun` 直接起 | `srun --mpi=pmix` | `mpirun` |
|---|---|---|---|---|
| 全局 rank | `RANK` | `SLURM_PROCID` | `PMIX_RANK`（`SLURM_PROCID` 也对） | `OMPI_COMM_WORLD_RANK` / `PMIX_RANK`（**`SLURM_PROCID` 不对**） |
| 总进程数 | `WORLD_SIZE` | `SLURM_NTASKS` | `SLURM_NTASKS`（`PMIX_*` 里**没有**总数变量） | `OMPI_COMM_WORLD_SIZE`（**`SLURM_NTASKS` 不对**） |
| 本节点内编号 | `LOCAL_RANK` | `SLURM_LOCALID` | `SLURM_LOCALID` | `OMPI_COMM_WORLD_LOCAL_RANK` |

（`srun --mpi=pmix` 与 `mpirun` 两列来自作业 102、103 的变量列表；`torchrun`、`srun` 直接起两列来自 project2-1、project2。）`mpirun` 下 `SLURM_*` 之所以不对，是因为 rank 继承的是启动 `orted` 的那个 step 的环境（4.5）。

**翻译层的做法**（project2-2 的 `mpi_env.sh`）：在启动器和程序之间放一个很小的脚本，把上面的变量翻译成程序认的标准名，然后启动程序。换发起方式只改翻译层，**不改程序**；也是程序将来能搬到其他平台（K8s 等）的做法。规则是"谁设了就用谁"，次序有讲究：

| 变量 | 取值次序 | 为什么这样排 |
|---|---|---|
| `RANK` | `OMPI_COMM_WORLD_RANK`，否则 `PMIX_RANK` | `PMIX_RANK` 在两种方式下都有；不用 `SLURM_PROCID`，`mpirun` 下它不对 |
| `WORLD_SIZE` | `OMPI_COMM_WORLD_SIZE`，否则 `SLURM_NTASKS` | `mpirun` 下 `SLURM_NTASKS` 不对（3 节点时 rank 1 是 1）；PMIx 没有总数变量，`srun` 方式只能用 `SLURM_NTASKS` |
| `LOCAL_RANK` | `OMPI_COMM_WORLD_LOCAL_RANK`，否则 `SLURM_LOCALID` | 同上 |

写翻译脚本的几个要点：
- 用 `${VAR:?提示}` 取值：变量缺失时立刻报错退出，并说明"不是由 mpirun 或 srun --mpi=pmix 启动的"，不要带着空值继续跑；
- 用 `exec` 启动程序：脚本被程序替换，启动器看到的退出码就是程序的退出码；
- 往日志里打印一行翻译结果（`RANK`、`WORLD_SIZE`、`LOCAL_RANK`、`MASTER`），便于核对。

`MASTER_ADDR` / `MASTER_PORT` 不属于启动器给的信息，不在翻译层算：由 sbatch 脚本导出，再经 `mpirun -x` 或 `srun` 的默认继承传进来。同一个作业里依次跑两种方式时，**两次用不同的端口**（project2-2 用作业端口和 +1），避免第二次连到上一次残留的连接（这是预防，没有做"用同一端口会怎样"的对照）。

[↑ 返回头部](#top)

<a id="s4-7"></a>

### 4.7 Open MPI 的 MCA 参数与环境变量转发

**MCA 参数**是 Open MPI 的运行时配置项，名字形如 `<框架>_<组件>_<参数>`。设置方式有三种：

| 方式 | 写法 | 说明 |
|---|---|---|
| 命令行 | `mpirun --mca plm rsh ...` | 只对这一次运行 |
| 环境变量 | `export OMPI_MCA_plm_slurm_args="--gpus-per-node=1"` | 前面加 `OMPI_MCA_`；也可以写在命令前，只对这一条命令生效（project2-2 对 `run` 函数就这样用） |
| 配置文件 | `mca-params.conf` 一类 | 通用做法，本集群没有查 |

用到的几个：

| 参数 | 含义 |
|---|---|
| `plm` | 进程发起模块：`slurm`（用 `srun`）、`rsh`（用 ssh）等，不设则按优先级自动选（4.5） |
| `plm_slurm_args` | 给 `mpirun` 内部那条 `srun` 追加的选项（`ompi_info` 查到这个参数存在）；project2-2 用它加 `--gpus-per-node=1`，**是否必要没有做对照** |
| `plm_base_verbose` | 打印发起过程（4.5 的命令就是这样看到的）；`mpirun` 会把自己的 MCA 参数**转发给 `orted`**（实测：日志里 `orted` 命令行末尾有 `--mca plm_base_verbose "10"`） |
| `btl_tcp_if_include` | **BTL** 是数据通路（点对点传输层），这里选 TCP 的网卡 |
| `oob_tcp_if_include` | **OOB**（带外）是控制通道：`orted` 回连 `mpirun`、交换接线信息，走的就是它（4.5 里的 `orte_hnp_uri`）；选它用的网卡。两者都设成 `eth1`，让它们走内网；2 节点不设也能跑通，3 节点不设没测 |

**环境变量转发**与 MCA 参数是两回事：

| 方式 | 环境变量怎么到达 rank |
|---|---|
| `srun` | 默认整个批处理脚本的环境都带过去 |
| `mpirun` | **不保证转发全部环境**到远端节点。要用的变量用 `-x VAR` 逐个列出（project2-2：`-x MASTER_ADDR -x MASTER_PORT -x NCCL_SOCKET_IFNAME -x NCCL_IB_TC -x NCCL_DEBUG -x OMP_NUM_THREADS`）。实测这些变量在远端 rank 上齐全（`[mpi_env]` 行和程序打印的设置行可证） |

**放置参数**：`-np N` 总 rank 数；`--map-by ppr:1:node` 的 `ppr` 是"每个资源放几个进程"，这里表示每个节点放 1 个 rank。

[↑ 返回头部](#top)

<a id="s4-8"></a>

### 4.8 AI/ML 场景下 MPI 的位置

> 这一节是我的判断，**不是统计数据**，也不是在本集群测出来的。AI/ML 在 Slurm 上各种启动方式的完整对比、怎么选，见[第 5 节](#s5)。

- 标准 PyTorch 没有 MPI 通信后端，GPU 之间用 NCCL；MPI 在 AI/ML 里往往**只是启动器**（project2-2 的做法）；
- 在 sbatch 里再套 `mpirun` 是更传统的写法，新写的脚本越来越少，原因是多了一层 `orted`，Slurm 看不到每个 rank（没有按 rank 的记账、cgroup）；需要 MPI 接线的程序，更常见的是在 `srun` 命令上加 `--mpi=pmix`；
- `mpirun` 经 ssh 用于没有调度器接线的平台，例如 K8s 上的 MPI Operator（launcher Pod 经 ssh 拉起 worker Pod）；
- 本集群 Open MPI **没有 CUDA 感知**（`mpi_built_with_cuda_support = false`）：MPI 不能直接收发显存，AI 场景要 CUDA-aware MPI 的话，通常用 NVIDIA 容器里自带的版本。

[↑ 返回头部](#top)

<a id="s4-9"></a>

### 4.9 验证状态

| 内容 | 状态 |
|---|---|
| 4.3 各方式的支持情况、各变量的取值 | ✅ 探测作业 96（2 节点、每节点 1 个 rank） |
| 3 节点下两种方式都能起 rank 并通过校验、能发起 NCCL 程序 | ✅ 作业 103、105 |
| 4.4 的对比表：step 名称与 NTasks、PMIx 命名空间与目录、`SLURM_PROCID` 的差别 | ✅ 作业 102、104 |
| 4.4 的"非 MPI 程序不连 PMIx 服务端" | 📖 按设计推断，实测只看到程序正常工作 |
| 4.5 的 plm 选择过程、`mpirun` 实际调用的 `srun` 命令、`orted` 的 step 与 NTasks、`orte_hnp_uri` | ✅ 作业 108 |
| 4.5 ③ 的后续流程（回连、下发、fork） | 📖 按 Open MPI 通用设计，日志里只看到开头和结尾 |
| 缺 `srun` 时 `mpirun` 的行为；3 节点不设 `oob_tcp_if_include` 是否可行 | ❌ 未测 |
| 4.6 的变量对照表（`srun --mpi=pmix`、`mpirun` 两列）与翻译规则；`PMIX_*` 里没有总数变量；`-x` 转发的变量在远端齐全 | ✅ 作业 102–105 |
| 4.6 两次运行用不同端口的必要性；4.7 的配置文件方式；`mpirun` 在 rank 失败时终止作业 | 📖 预防做法 / 通用说明，未测 |
| head 上没有 `mpicc`、`mpirun`、`torchrun`、`torch` | ✅ 只读查询 |
| 每节点多个 rank、CPU 分区上的行为 | ❌ 未测 |
| 4.2 的内部流程（跨节点 fence 走哪条通道等） | 📖 通用设计；只看到了环境变量（服务端地址、目录、命名空间），没看内部 |
| `mpirun` 经 ssh 配好免密后的行为 | ❌ 未测（要改节点 ssh 配置） |
| 4.8 的判断（MPI 在 AI/ML 里往往只是启动器、`mpirun` 越来越少） | 📖 判断，非统计 |

[↑ 返回头部](#top)

---

<a id="s5"></a>

## 5. Slurm 上 AI/ML 的主流任务启动方式

> 本节是**通用做法的总览**，其中"哪种更常见"是我的判断，**不是统计数据**。本集群实测过的部分标 ✅（对应 project2、project2-1、project2-2），没有测的标 📖（通用说明）或 ❌（未测）。MPI 方式的原理见第 4 节。

<a id="s5-1"></a>

### 5.1 先分清四个层次

"启动一个分布式训练作业"其实是四件事，写脚本时常混在一起：

| 层次 | 要决定什么 | 本集群的例子 |
|---|---|---|
| ① 资源申请 | 几个节点、每节点几张 GPU、几个 CPU、多少内存、多长时间 | `#SBATCH --nodes --gpus-per-node --cpus-per-task --mem --time` |
| ② 进程发起 | 谁来创建进程：`srun` 直接起，还是经 `torchrun` / `mpirun` | project2、project2-1、project2-2 |
| ③ 编号与会合 | 每个进程怎么知道自己是第几个、一共几个、rank 0 在哪 | `SLURM_PROCID` / `RANK` / `PMIX_RANK` + `MASTER_ADDR:MASTER_PORT` |
| ④ 运行环境 | 在宿主机上直接跑，还是在容器里 | 本集群都是宿主机 |

不同启动方式的区别主要在 ② 和 ③；程序越"只读标准变量"（`RANK`、`WORLD_SIZE`、`LOCAL_RANK`、`MASTER_*`），越容易换启动方式和平台（project2-1、project2-2 的做法）。

[↑ 返回头部](#top)

<a id="s5-2"></a>

### 5.2 GPU 作业资源申请的两种主流写法

| 写法 | 典型参数 | 含义 | 常配合 |
|---|---|---|---|
| **每节点一个启动器** | `--nodes=N --ntasks-per-node=1 --gpus-per-node=G` | 每节点一个任务，该任务再起 G 个 worker | `srun` + `torchrun --nproc-per-node=G` |
| **每个 GPU 一个任务** | `--nodes=N --ntasks-per-node=G --gpus-per-task=1`（CPU 用 `--cpus-per-task` 按 GPU 数均分） | Slurm 的每个任务就是一个 rank，各绑一张 GPU | `srun python train.py`，rank 来自 `SLURM_PROCID` |

- 本集群每节点只有 **1 张 GPU**（G=1），两种写法等价：project2 / project2-1 用的是 `--ntasks-per-node=1 --gpus-per-node=1`（✅）；**G>1 的情形没法测**（❌）；
- `srun --help` 里查到了 `--gpus-per-task`、`--gpu-bind`、`--cpu-bind`、`--exact`、`--gres`、`--gpus` 这些选项（✅），实际行为（尤其是多卡时的 GPU 与 CPU 绑定）❌ 未测；
- 本集群开了 `ConstrainDevices`：**不申请 GPU 的作业看不到卡**（✅，见 `basic-3-8vcpu-3-h100.md`）。`srun` 里最好把 `--gpus-per-node` 再写一遍，不依赖继承规则（project2 起一直这样做，✅ 能跑；"不写会怎样"没有做对照）。

[↑ 返回头部](#top)

<a id="s5-3"></a>

### 5.3 几种启动方式

| 方式 | 命令骨架 | rank 从哪来 | Slurm 看到什么 | 本集群 |
|---|---|---|---|---|
| **A. `srun` 直接起，每 GPU 一个任务** | `srun python train.py` | `SLURM_PROCID`、`SLURM_LOCALID`、`SLURM_NTASKS` | 每个 rank 是一个任务：记账、cgroup、`--kill-on-bad-exit` 都管得到 | ✅ project2（G=1） |
| **B. `srun` + `torchrun`（每节点一个）** | `srun bash -c 'exec torchrun --nnodes=$SLURM_JOB_NUM_NODES --nproc-per-node=G --node-rank=$SLURM_NODEID --master-addr=... --master-port=... train.py'` | `torchrun` 设的 `RANK`、`LOCAL_RANK`、`WORLD_SIZE` | 每节点一个任务（`torchrun`），看不到 worker | ✅ project2-1（静态会合，G=1） |
| **C. `srun --mpi=pmix`** | `srun --mpi=pmix ./mpi_prog` | `PMIX_RANK`、`SLURM_PROCID` | 同 A | ✅ project2-2（用它发起 NCCL 程序） |
| **D. sbatch 里 `mpirun`** | `mpirun -np N --map-by ppr:1:node ./prog` | `OMPI_COMM_WORLD_RANK`、`PMIX_RANK` | 只看到 `orted` | ✅ project2-2 |
| **E. 容器** | `srun --container-image=<镜像> python train.py`（pyxis/enroot） | 同 A 或 B | 同 A 或 B | ❌ 本集群**没有 pyxis**：`srun --help` 里只有 `--container`（OCI bundle），没有 `--container-image`；本集群可用的是 docker 路线，见[第 6 节](#s6)（project3 ✅） |

要点：
- **A** 的 `MASTER_ADDR` 通常在脚本里取第一个节点：`scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1`。本集群主机名会被解析成 `127.0.1.1`，所以 project2 改成从 `/etc/hosts` 取内网 IP（本集群特有的坑，✅）。有的框架（如 PyTorch Lightning）能自动识别 `SLURM_*` 变量，不用手写这些（📖）；
- **B** 有两种会合方式：**静态**（`--node-rank` + `--master-addr`，✅ 在本集群跑通）和 **`c10d`**（`--rdzv-backend=c10d --rdzv-endpoint=$MASTER_ADDR:端口 --rdzv-id=$SLURM_JOB_ID`，不用手给 `node-rank`，适合弹性、自动重启；❌ 在本集群**没测**，可能因主机名解析成 `127.0.1.1` 出问题）。`--node-rank="$SLURM_NODEID"` 必须在**每个节点上**求值，所以要用 `bash -c '...'` 加单引号（✅）；
- **C、D** 面向需要 MPI 接线的程序（`nccl-tests`、Horovod、HPC 软件），原理见第 4 节；PyTorch 没有 MPI 后端时，它们只当启动器；Horovod 的 `horovodrun`、DeepSpeed 的启动器等可以选 OpenMPI 或 Slurm 做底层发起（📖）；
- **E** 在大规模 AI 集群里很常见（环境一致、不污染宿主机）。本集群的容器路线（docker、apptainer 等）见 `basic-3-8vcpu-3-h100-concepts.md`，没有 pyxis 这条。

另外几种与"怎么发起"相关的 Slurm 能力（📖）：

| 能力 | 用途 | 本集群 |
|---|---|---|
| `salloc` + `srun` | 先申请资源得到交互 shell，再手动 `srun`，用于调试 | 未测 |
| `sbatch --array` | 大量互不通信的独立任务，如超参数扫描 | 未测 |
| `--signal=B:USR1@<秒>` + `--requeue` | 超时或被抢占前给脚本发信号，保存检查点后重新排队 | 配置 `JobRequeue=1`（✅ 查到）；实际行为未测 |
| `--exclusive` | 独占节点，避免被其他作业干扰计时 | 未测 |

[↑ 返回头部](#top)

<a id="s5-4"></a>

### 5.4 怎么选（📖，我的判断）

| 你的情形 | 倾向的方式 |
|---|---|
| 只用 PyTorch、每节点单卡 | A 或 B 都行，A 更简单 |
| 每节点多卡，想让 Slurm 管到每个 GPU 任务（记账、绑定） | A（`--ntasks-per-node=G --gpus-per-task=1`） |
| 每节点多卡，想要 `torchrun` 的故障重启或弹性 | B |
| 要跑 MPI 程序（`nccl-tests`、Horovod 等） | C，或 D |
| 以后可能搬到 Kubernetes 等平台 | 程序只读标准变量（`RANK`、`WORLD_SIZE`、`LOCAL_RANK`、`MASTER_*`），平台相关的事放在启动脚本里（project2-1、project2-2 的做法） |
| 要环境可复现、不污染宿主机 | 加容器（E），先确认集群有没有 pyxis |

[↑ 返回头部](#top)

<a id="s5-5"></a>

### 5.5 常见坑

| 坑 | 现象 / 做法 | 状态 |
|---|---|---|
| 忘了申请 GPU | 作业里看不到卡，`torch.cuda.is_available()` 为 `False` | ✅ 本集群 `ConstrainDevices` |
| `MASTER_ADDR` 用主机名 | 本集群解析成 `127.0.1.1`，别的节点连不上；用内网 IP | ✅ |
| NCCL 走错网卡 | `NCCL_SOCKET_IFNAME=eth1`；`NCCL_IB_TC=104` 按约定每次设 | ✅（第 1.2 节） |
| 一个 rank 崩了，其余 rank 一直等 | `srun --kill-on-bad-exit=1`；默认不杀 | 📖，选项有 ✅；"rank 崩溃"场景未测 |
| `torchrun` 的 `--node-rank` 在所有节点上都是 0 | 要在每个节点上求值：`srun bash -c '... $SLURM_NODEID ...'` | ✅ project2-1 |
| `mpirun` 下用 `SLURM_PROCID` 当 rank | `mpirun` 里它是 `orted` 那个 step 的值，用 `OMPI_COMM_WORLD_RANK` / `PMIX_RANK` | ✅ project2-2 |
| 没带环境变量到远端 rank | `mpirun` 要 `-x` 逐个列出；`srun` 默认整个带过去 | ✅ project2-2 |
| 启动器悄悄改变 CPU 绑定 | `mpirun` 默认绑核，进程数少时可能只绑到 1 个核，NCCL 走 TCP 需要 CPU 线程，带宽可能变低 | ❌ **猜测**：project2-2 里 N=2 时 `mpirun` 的带宽只有 `srun` 的一半，未验证 |
| `--cpus-per-task` 与 `OMP_NUM_THREADS` 不一致 | 线程数超过分到的核数会互相抢 | 📖 |
| 作业被超时或抢占 | 用 `--signal` 提前通知、`--requeue` 重新排队，配合检查点 | 📖 |

[↑ 返回头部](#top)

<a id="s5-6"></a>

### 5.6 本集群上的对照

| 项目 | 资源申请 | 发起方式 | 状态 |
|---|---|---|---|
| project1 | CPU 节点，每节点 1 个任务 | A（`srun` 直接起，gloo） | ✅ |
| project2 | GPU 节点，`--ntasks-per-node=1 --gpus-per-node=1` | A（`srun` 直接起，NCCL） | ✅ |
| project2-1 | 同上 | B（`srun` + `torchrun`，静态会合） | ✅ |
| project2-2 | 同上 | C（`srun --mpi=pmix`）、D（`mpirun`） | ✅ |
| project3 | 同上 | A + 容器（E 的 docker 变体，`srun` 起 `docker_run.sh`，再 `docker run`） | ✅ |

没覆盖的：每节点多卡（A 的 `--gpus-per-task`、B 的 `--nproc-per-node>1`）、`c10d` 会合、容器的 pyxis / apptainer 路线（docker 路线见第 6 节）、`salloc`、job array、检查点与 requeue。

[↑ 返回头部](#top)

<a id="s5-7"></a>

### 5.7 验证状态

| 内容 | 状态 |
|---|---|
| 5.3 里 A、B（静态会合）、C、D 在 G=1 的 GPU 节点上能发起 NCCL 作业 | ✅ project2、project2-1、project2-2 |
| 本集群没有 pyxis；`srun` 有 `--gpus-per-task`、`--gpu-bind` 等选项；`JobRequeue=1` | ✅ 只读查询（2026-11-15） |
| 每节点多卡的写法与 GPU / CPU 绑定行为 | ❌ 本集群每节点 1 张 GPU，测不了 |
| `c10d` 会合、容器、`salloc`、job array、`--signal` + `--requeue` 的实际行为 | ❌ 未测 |
| "哪种方式更常见"的判断、`mpirun` 绑核的猜测 | 📖 判断 / ❌ 未验证 |

[↑ 返回头部](#top)

---

<a id="s6"></a>

## 6. GPU 作业的容器化运行（docker 路线）

> 用法与完整输出见 `basic-project3.md`；容器 vs host 的取舍、docker 路线下 Slurm 管不到什么的原始实测见 `basic-3-8vcpu-3-h100-concepts.md` 第 5 节。本节标 ✅ 的来自 project3 的作业 113–116（2026-11-15，真实容器）或只读查询；标 📖 的是通用说明；标 ❌ 的没有测。

<a id="s6-1"></a>

### 6.1 容器要解决什么，各层放什么

GPU 业务的建议是"瘦 host + 容器"：host 只放 NVIDIA 驱动、容器运行时、NFS 挂载；框架、CUDA 运行时、依赖都进镜像。

| 层 | 放什么 | project3 里 |
|---|---|---|
| host | 驱动（580.196.07）、docker 29.1.3 + nvidia-container-toolkit、NFS | 容器启动时由 toolkit 注入 `/dev/nvidia*` 和 host 驱动库 |
| 镜像 | 框架 / CUDA runtime / cuDNN | `pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime`（约 3.3 GB） |
| NFS | 代码、数据、日志，全集群共享 | 项目目录只读挂进容器 |
| Slurm | 调度、GPU 分配、记账 | 作业申请 GPU，`srun` 每节点起一个任务 |

**选镜像的原则**（project3）：框架版本与 host 对齐（都是 PyTorch 2.15.0、CUDA 13.2），这样做对比实验时变量最少；用 `runtime` 版而不是 `devel` 版（约 3.3 GB 对约 14 GB），不需要编译工具时没必要拉大的；驱动永远在 host，镜像里不装驱动。

[↑ 返回头部](#top)

<a id="s6-2"></a>

### 6.2 本集群有哪些容器路线

| 路线 | 本集群 | 依据 |
|---|---|---|
| **docker**（sbatch 里 `docker run`） | ✅ 可用，project3 用的就是它 | GPU 节点 docker 29.1.3，`rshue` 在 `docker` 组，镜像仓库可达，本地盘 `/var/lib/docker` 约 671 GB 空闲 |
| pyxis + enroot（`srun --container-image=…`） | ❌ 没有 | `srun --help` 里没有 `--container-image`；GPU 节点上没有 `enroot` |
| Apptainer / Singularity | ❌ 没有 | GPU 节点上没有 |
| Slurm 原生 `--container`（OCI bundle） | ❌ 未配置 | `srun --help` 有该选项，但没有 `oci.conf`（见上面那份概念文档） |

在多用户共享的 Slurm 集群上，更常见的是 pyxis/enroot 或 Apptainer（📖 我的判断，不是统计）：容器进程在作业 cgroup 内，资源限制是强制的。docker 路线在单用户测试集群、云上自建集群里很常见，是本集群当前唯一可用的容器路线。

[↑ 返回头部](#top)

<a id="s6-3"></a>

### 6.3 docker 路线下，Slurm 与 docker 怎么配合

```
sbatch ──▶ 批处理脚本（第一个节点）
              └─ srun ──▶ 每个节点上起 1 个任务：docker_run.sh（Slurm 的任务，在作业 cgroup 内）
                              └─ docker run ──▶ 本节点的 docker 守护进程（root，**不在**作业 cgroup 内）创建容器
                                                  └─ 容器里的 python allreduce_bench.py
```

关键点：**容器是 docker 守护进程创建的，不是 `docker_run.sh` 的子进程**。作业 cgroup 上的限制到不了容器。`basic-3-8vcpu-3-h100-concepts.md` 第 5 节在 2026-11-15 的实测（用的是 `python:3.12-alpine` 和 `docker run --gpus all`，不是 project3 的镜像）：

| 资源 | 宿主机进程 | docker 容器 |
|---|---|---|
| `--mem` | 超限被 OOM 杀 | 不受约束，只是记账 |
| `--cpus-per-task` | 被限制 | 不受约束 |
| GPU（未申请） | 看不到卡 | `--gpus all` 仍看到所有卡 |
| `scancel` | 随作业 cgroup 清理 | **容器残留** |

所以 docker 路线下，`#SBATCH --cpus-per-task`、`--mem` 只用于调度和记账；真正起隔离作用的是启动脚本里**显式写的** `--gpus device=…` 和清理逻辑（6.4、6.6）。

[↑ 返回头部](#top)

<a id="s6-4"></a>

### 6.4 `docker run` 的参数：GPU 作业为什么这样写

project3 的 `docker_run.sh` 里（✅ 在 N=1/2/3 上都跑通）：

| 参数 | 含义 | 为什么 |
|---|---|---|
| `--gpus "device=$CUDA_VISIBLE_DEVICES"` | 只给容器 Slurm 分的那块卡 | docker 不受作业设备隔离约束，必须显式传；Docker 29 内置 `--gpus`，不需要注册 nvidia runtime。本集群每节点 1 张卡，值恒为 `0`；多卡节点的编号对应没测 |
| `--network=host` | 与宿主机共用网络 | 多节点 NCCL 走节点间内网 `eth1`，`MASTER_ADDR` 是宿主机的内网 IP；默认桥接网络下对不上 |
| `--ipc=host` | 共享宿主机 IPC / 共享内存 | NCCL 与 PyTorch 的常规要求。**是否必要没有做对照** |
| `--ulimit memlock=-1 --ulimit stack=67108864` | 取消锁定内存限制、栈设 64 MiB | NCCL 的常规建议；本集群走 TCP。**是否必要没有做对照** |
| `-v 项目目录:/work:ro -w /work` | 把 NFS 上的项目目录只读挂进容器 | 各节点都有；只读，容器里的 root 不会往 NFS 写出 root 属主的文件（✅ 挂载正常） |
| `--rm --name <名字>` | 退出后删除；容器名带作业号和 rank | 便于 `docker stop` 定位，也便于排查残留 |
| `-e NAME=值` / `-e NAME` | 往容器里传环境变量 | 见 6.5 |

另外两处预防：`CUDA_VISIBLE_DEVICES` 没设就报错退出（说明作业没向 Slurm 申请 GPU，不让容器去用一块"没分给你"的卡）；镜像不在本节点就报错退出（不在作业里悄悄拉几个 GB）。这两条失败路径只在本地用假 `docker` 模拟过，真实环境没触发。

**换到 Kubernetes 时的对应**（📖 常见做法，❌ 未在本集群验证）：

| `docker run` | Pod 配置 |
|---|---|
| `--gpus device=…` | `resources.limits: nvidia.com/gpu: 1`（需要 NVIDIA device plugin） |
| `--network=host` | `hostNetwork: true`，或集群的高速网络方案 |
| `--ipc=host` | `hostIPC: true`，或把 `emptyDir`（`medium: Memory`）挂到 `/dev/shm` |
| `-v … -w` | `volumeMounts` + `workingDir` |
| `-e RANK=…` | `env`；rank 常来自 Indexed Job 序号或训练算子设置的变量 |

[↑ 返回头部](#top)

<a id="s6-5"></a>

### 6.5 怎么把 Slurm 的信息传进容器

**容器不会自动继承宿主机的环境变量**，所有要用的变量都要传。两种写法：

| 写法 | 含义 | project3 里 |
|---|---|---|
| `-e RANK="$SLURM_PROCID"` | 带值：在宿主机上、每个任务各自求值，再传进去 | `RANK`、`WORLD_SIZE`、`LOCAL_RANK`：这就是**翻译层**，把 Slurm 的变量翻译成程序认的标准名（与 4.6 的 `mpi_env.sh` 同一思路） |
| `-e NAME`（不带值） | 把启动脚本环境里已有的同名变量原样传进去 | `MASTER_ADDR`、`MASTER_PORT`、`NCCL_*`、`OMP_NUM_THREADS`（由 `allreduce.sbatch` 导出） |

✅ 实测：日志里容器内程序打印的 `MASTER=10.100.0.4:<端口>`、`NCCL_IB_TC=104`、`NCCL_SOCKET_IFNAME=eth1` 都对，说明这些变量传进去了。要在宿主机上 `srun` 起一个"每个任务各自求值"的命令时，`$SLURM_PROCID` 这类变量要在**每个任务的环境里**求值（用启动脚本，而不是在 sbatch 里直接展开，否则所有节点拿到同一个值，参见 2.4）。

[↑ 返回头部](#top)

<a id="s6-6"></a>

### 6.6 作业被取消时怎么清理容器

问题：`scancel` 或超时时，Slurm 终止的是作业 cgroup 里的进程，而容器在 docker 守护进程名下，**会残留**（`basic-3-8vcpu-3-h100-concepts.md` 第 5 节实测：`scancel` 45 秒后容器仍在运行；GPU 容器还会一直占着卡）。

写法（该文档实测有效；project3 的 `docker_run.sh` 采用同样的写法）：

```bash
trap 'stopped=1; docker stop -t 5 "$name" >/dev/null 2>&1 || true' TERM INT
docker run --rm --name "$name" ... &      # 容器放后台
pid=$!
wait "$pid"; rc=$?                        # 等它；wait 的返回值就是容器里程序的退出码
if [ "$stopped" = 1 ]; then wait "$pid" 2>/dev/null; exit 143; fi
exit $rc
```

要点：
- **容器必须放后台、脚本用 `wait` 等**：bash 在前台命令跑完之前不执行 `trap`，放前台的话收到 TERM 也停不了容器；
- `--name` 带上作业号和 rank，才好精确 `docker stop`；
- `docker run` 会把容器里程序的退出码传出来，`wait` 拿到后作为脚本的退出码，`srun --kill-on-bad-exit=1` 才能据此判断成败；
- 只覆盖 `scancel` 和超时（被发 TERM）的情形；节点崩溃、`kill -9` 仍可能残留，要定期查 `docker ps` 里的孤儿容器。

验证状态：**本地用假 `docker` 命令模拟**过：退出码 0、3 原样传出；TERM 时调用 `docker stop -t 5 allreduce-123-1`，脚本退出 143。**project3 的真实容器上，`scancel` 路径没有测**（只测了正常结束：3 个节点上 `docker ps -a` 为空）。

[↑ 返回头部](#top)

<a id="s6-7"></a>

### 6.7 镜像怎么分发到所有 GPU 节点

镜像存在**每个节点的本地盘**（`/var/lib/docker`），不共享，所以每个节点都要各拉一次。project3 的做法（✅ 作业 113）：

1. `pull.sbatch` 申请 `--partition=gpu --nodes=3 --ntasks-per-node=1`：gpu 分区一共 3 台，申请 3 个节点就是全部 GPU 节点；Slurm 要等 3 台都空闲才启动；不申请 GPU；
2. 脚本只在第一个节点上运行，其中的 `srun docker pull "$IMAGE"` 在已分到的 3 个节点上各起 1 个任务，每个任务调用**本节点的** docker 守护进程拉取，3 个节点并发；
3. 任务以提交者身份运行，能用 docker 靠各节点的 `docker` 组加 `LaunchParameters=disable_send_gids`；
4. 最后一个 `srun` 打印各节点镜像 ID，核对一致。

实测：31 秒完成，`sacct` 里 `113.0`（`docker`）NTasks=3，三个节点的镜像 ID 一致（`sha256:924707fa…`，3290870317 字节）。

局限与习惯：
- "所有 GPU 节点"靠的是**分区正好 3 台加 `--nodes=3`**，节点增减时要同步改；想只拉到指定节点，加 `--nodelist` 并调整 `--nodes`；
- `docker pull` 幂等，镜像已在时很快返回；
- **镜像先单独拉好，测试作业里不拉**：几个 GB 的拉取会占用 `--time` 并让耗时不可比；测试作业发现缺镜像就直接报错（退出码 2）；
- 更省事的分发方式（📖）：一个节点 `docker save` 放 NFS，其他节点 `docker load`；多节点各自拉取在本集群 3 次并发没有触发 Docker Hub 的匿名限流（实测），规模大时要留意。

[↑ 返回头部](#top)

<a id="s6-8"></a>

### 6.8 容器化后的结果观察

| 项 | 实测（作业 114–116） |
|---|---|
| 容器里的 `torch`、NCCL | `2.15.0+cu132`、2.30.7，与宿主机完全相同 |
| 容器里能否看到 GPU | ✅ 每个 rank 都是 `NVIDIA H100 80GB HBM3` |
| 跨节点 NCCL（`--network=host`，`eth1`） | ✅ N=2、3 正常，`check` 全 `OK` |
| 带宽与宿主机（project2）对比 | N=2 的 `busbw` 低 11–16%，N=3 低 5–7%；**不能归因于容器**：宿主机上不同运行之间本身就有类似差异（project2-2 的 `srun --mpi=pmix` 那次，N=2 也是 1.21 GB/s），且每个项目只运行了一次 |
| 日志里的 `NCCL WARN lib wrapper not initialized`（`ibvwrap.cc`） | 容器日志每个作业都有，宿主机日志没有；出现在程序结束阶段，不影响结果和退出码；**原因没查**，猜测与 `runtime` 镜像缺 IB 用户态库有关（未验证） |

[↑ 返回头部](#top)

<a id="s6-9"></a>

### 6.9 验证状态

| 内容 | 状态 |
|---|---|
| 6.2 本集群的容器路线（docker 可用；没有 pyxis / enroot / apptainer） | ✅ 只读查询 |
| 6.4 的参数在 N=1/2/3 上跑通；容器里看到 GPU；`-e` 传的变量都对；只读挂载 NFS 正常 | ✅ 作业 113–116 |
| 6.7 的并发拉取（31 秒、三个节点镜像 ID 一致） | ✅ 作业 113 |
| 6.6 正常结束后无残留容器；退出码原样传出 | ✅ 作业 114–116（正常结束）/ 假 `docker` 模拟（控制流） |
| 6.6 `scancel` 后真实容器是否被清理（project3 的脚本） | ❌ 未测（概念文档里用另一个镜像实测过同样写法） |
| 6.3 的资源不受约束（`--mem`、CPU、GPU） | ✅ 概念文档的实测，**不是** project3 的镜像和程序 |
| `--ipc=host`、`--ulimit` 是否必要；缺镜像、没申请 GPU 的失败路径 | ❌ 未测 |
| 多卡节点的 GPU 编号对应；其他镜像（如 NGC） | ❌ 本集群测不了 / 未试 |
| K8s 对应表 | 📖 常见做法 |
| `NCCL WARN` 的原因；容器与宿主机的带宽差异 | ❌ 未查 / 无法归因 |

[↑ 返回头部](#top)
