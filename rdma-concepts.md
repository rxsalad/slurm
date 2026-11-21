# Slurm 如何管理 RDMA（fabric 网卡）：原理与已验证做法 <a id="top"></a>

> 本文记录 **"Slurm 该如何管理 RDMA 网卡"的通用原理与配置方法**，适用于任何带 RDMA 网卡（IB / RoCE）的 GPU 集群。
> 原理依据官方与社区资料；做法与坑经真实 RoCE 集群验证（2026-11，出处随注标明）——机型相关数值与完整实测见各集群主文档。
>
> **前置阅读**：[cgroup-concepts.md](cgroup-concepts.md)（cgroup 基础）；[pmix-concepts.md](pmix-concepts.md)（PMIx 与 MPI 启动）。

<!-- toc:start -->
**目录**

- [1. 速览：核心结论与标注约定](#s1)
- [2. 分工：Slurm 管什么、不管什么](#s2)
- [3. 主流做法（做法 A）：整机独占 + NCCL 自选卡](#s3)
- [4. Slurm 侧配置要点](#s4)
  - [4.1 memlock（必做）](#s4-1)
  - [4.2 提交端 memlock 的来源（机制与实测）](#s4-2)
  - [4.3 PMIx（必做）](#s4-3)
  - [4.4 gres.conf：只有 GPU，没有网卡](#s4-4)
- [5. 作业侧 NCCL 参数：模板与实测坑](#s5)
- [6. 为什么不用"网卡做成 GRES"（做法 C）](#s6)
- [7. 拓扑感知调度：什么时候需要、什么时候有害](#s7)
- [8. 边界：容器与 Prolog](#s8)
- [9. 验证清单](#s9)
- [10. 小结](#s10)
- [11. 参考资料](#s11)
<!-- toc:end -->

## 1. 速览：核心结论与标注约定 <a id="s1"></a>

**阅读顺序**

| 序 | 文档 | 内容 |
|---|---|---|
| 1 | [cgroup-concepts.md](cgroup-concepts.md) | cgroup 基础（为什么 Slurm 管不到网卡带宽） |
| 2 | 本文 | 结论 + 配置方法 + 坑 + 验证清单 |
| 3 | 各集群主文档 | 机型相关数值与完整实测（本文实测出处：advanced-roce.md） |

**核心结论**

| # | 结论 | 详见 | 状态 |
|---|---|---|---|
| 1 | RDMA 网卡**不作为"按作业分配的资源"管理**：网卡不进 `gres.conf`、作业独占整机、选卡交给 NCCL / UCX（做法 A，主流） | 2、3 | ✅ 实测有效 |
| 2 | Slurm 侧**必做的配置只有两项**：memlock（`LimitMEMLOCK=infinity` + `PropagateResourceLimitsExcept=MEMLOCK`）和 PMIx 启动；否则 RDMA 作业可能起不来 / 段错误 | 4.1、4.3 | ✅ 两条均实测 |
| 3 | 用哪块网卡、GPU 配哪块网卡：**Slurm 没有内置机制传递这件事**，由 NCCL / UCX 按 PCIe 拓扑决定；`NCCL_IB_HCA` 等变量是约束，不是答案 | 2、5 | ✅ 实测：rail 数据 + 163 GB/s 基线 |
| 4 | 网卡隔离靠**整机独占**，不靠 cgroup：`ConstrainDevices` 限制 `/dev/infiniband/*` 的效果无权威资料确认 | 2、6 | 未验证 |
| 5 | 拓扑感知调度是 Slurm 在**多节点** RDMA 场景的核心价值；**部分节点不在 fabric 上时配置反而有害**——有选择空间（≥3 节点/分区）再配 | 7 | 实测决策案例 |
| 6 | 容器里用 RDMA：设备映射由容器运行时决定，Slurm 管不到——docker 路线实测可追平宿主机带宽，但有四个必要配置 | 8 | ✅ 实测 |

**标注约定**

| 标注 | 含义 |
|---|---|
| 官方 | 来自 SchedMD / NCCL 官方文档 |
| 社区 | 来自厂商文档、工单、邮件列表 |
| 通用 | 通用知识，按机制可复现 |
| 实测 | 已在真实 RDMA 环境验证过（出处随注标明；机型相关数值见各集群主文档） |

[↑ 返回目录](#top)

## 2. 分工：Slurm 管什么、不管什么 <a id="s2"></a>

> **一句话：Slurm 负责"把作业放到哪几台机器、给它什么运行环境"；"走哪块网卡、怎么传"由 MPI / NCCL / UCX 决定。**

GPU 是 Slurm 的一等公民（GRES + cgroup 设备隔离，见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 3 章）；RDMA 网卡在业界主流做法里**不是"按作业分配的资源"**：

| 层面 | Slurm 做什么 | 主流程度 |
|---|---|---|
| **拓扑感知调度** | 用 `topology.conf` 告诉调度器交换机层级，让多节点作业尽量落在同一 leaf 下 | **最主流**，Slurm 在 RDMA 场景最核心的价值（官方；第 7 章） |
| **作业运行环境** | 保证作业能锁定内存（memlock）、MPI 能经 PMIx 启动 | **必做**，否则作业起不来 / 段错误（官方 / 社区；均实测） |
| **整机分配** | 多节点训练独占整机（`--exclusive` 或 `--gpus-per-node=8`），网卡随机器独占 | **最主流**（通用；实测即此形态） |
| **NIC 作为 GRES** | 把每块网卡当资源分配，并用 cgroup 限制设备 | **少见**，只在同机多作业要隔离网卡时才考虑（第 6 章） |
| **GPU 与网卡亲和** | **不由 Slurm 负责**，NCCL / UCX 按 PCIe 拓扑自己选卡 | 通用做法（官方 NCCL） |

**管（要做的）**

| 环节 | 机制 |
|---|---|
| 分配：作业落在哪台机器 | `select/cons_tres` 按节点余量分配 CPU / 内存 / GPU → 整机独占时网卡随之独占 |
| 运行环境：作业能跑 RDMA | memlock（4.1）、PMIx（4.3）；CPU / 内存 / GPU 的 cgroup 限制照常（与网卡无关） |
| 多节点：节点之间隔几跳交换机 | 拓扑感知调度（第 7 章） |

**不管（不要指望 Slurm）**

| 事项 | 谁管 |
|---|---|
| 作业用哪块网卡 | NCCL / UCX（`NCCL_IB_HCA` 是约束不是答案，第 5 章） |
| 这张 GPU 配哪块网卡 | NCCL 按 PCIe 拓扑；**Slurm 没有内置机制把"分到的网卡"告诉 NCCL**（官方文档未见） |
| 网卡带宽公平性 | 网络侧（QoS / 流量类别，如 `NCCL_IB_TC`）（通用） |
| 网卡设备隔离 | 整机独占；cgroup 的 `ConstrainDevices` 对 `/dev/infiniband/*` 的效果**无权威资料**（第 6 章） |

[↑ 返回目录](#top)

## 3. 主流做法（做法 A）：整机独占 + NCCL 自选卡 <a id="s3"></a>

> **一句话：网卡对 Slurm 透明；作业整台整台地要机器；选卡是 NCCL 的事。**

为什么这是主流（三条理由）：

1. **隔离靠整机独占，不依赖未经验证的 cgroup 能力**：`ConstrainDevices` 对 `/dev/infiniband/*` 能否正确放行 / 拒绝没有权威资料，且共享设备 `rdma_cm` 可能被误拒（第 6 章）；
2. **NCCL 有 Slurm 没有的信息**：PCIe 拓扑（GPU 与哪块网卡最近）只有 NCCL / UCX 在运行时拿得到，选卡本来就是它的职责（官方 NCCL）；
3. **零映射维护**：不用维护 `uverbs ↔ mlx5 ↔ GPU` 的对应关系（做法 C 的维护成本，第 6 章）。

厂商实例都长这样（社区）：CoreWeave 的 Slurm 示例用 `--gpus-per-node 8` + `export NCCL_IB_HCA=ibp`，没有用 GRES 绑网卡；NVIDIA DGX Cloud 的 H100 示例用排除列表 `NCCL_IB_HCA="^mlx5_2,mlx5_11"` + `NCCL_CROSS_NIC=0`。

**具体形态**——四样东西，缺一不可：

1. **`gres.conf` 里只有 GPU**，一行网卡都没有（4.4）；
2. **作业独占整机**：`--gpus-per-node=8` 或 `--exclusive`（多节点训练本来就整台地要，不存在"抢网卡"）；
3. **作业脚本给 NCCL 约束**（第 5 章）：`NCCL_IB_HCA`（限定 / 排除）、必要的 GID / 流量类别 / 跨网卡变量；
4. **Slurm 配置只做 memlock + PMIx**（4.1、4.3）。

✅ **实测佐证**（advanced-roce.md 第 6 章）：2 节点 × 8 rank 的 16 GiB AllReduce，GPU 与 4 条 400G rail 按 PCIe 拓扑自动配对（`NCCL_IB_HCA` 只做限定），busbw 163 GB/s ≈ 4×400G 近线速——做法 A 在真实 RoCE 环境把链路打满。

[↑ 返回目录](#top)

## 4. Slurm 侧配置要点 <a id="s4"></a>

[↑ 返回目录](#top)

### 4.1 memlock（必做） <a id="s4-1"></a>

`RLIMIT_MEMLOCK` 是内核的**每进程资源限额**：该进程最多能持有多少**锁定内存**（用 `mlock()` 等钉在物理内存、内核不得换出的页）；`ulimit -l` 是查看 / 设置它的接口（单位 KB，`-Hl` 为硬上限）。为什么要限：锁定页被**永久移出系统可回收的物理内存**，不限额的话单个进程即可耗尽整机内存（DoS 向量），所以内核按进程封顶；进程只能把 soft 限上调到 hard 以内，抬高 hard 需要 `CAP_SYS_RESOURCE`——**上限由环境（systemd / PAM / 内核默认）定，进程自己只能花预算**。

RDMA 注册内存（`ibv_reg_mr`）要求驱动把缓冲区的页**钉在物理内存里**——网卡 DMA 引擎直接读写物理地址、绕过页表，缓冲区的物理位置不能变——这个钉页就是锁定内存，**按字节计入该配额**；**页不要求物理连续**：钉的是"物理页列表"，注册时内核收集 VA 范围内每页的物理地址写进 HCA 自己的转译表（Mellanox MPT/MTT），DMA 时逐页查表（scatter-gather）；"绕过页表"指绕过 **CPU** 的页表，不是要求一整块连续物理内存。配额耗尽时注册返回 ENOMEM，MPI / NCCL 初始化失败甚至段错误（社区，SchedMD 工单 3363）。NCCL 每张 GPU / 每个通道都要注册缓冲区（几十 MB 起），默认的 8 MB 配额（systemd 服务默认）完全不够 RDMA 负载。

限制**生效在被 Slurm 拉起的作业进程**（slurmstepd → 作业任务）上，配置点在拉起链的上游。限制值经"继承 + 覆写"两级传进作业，所以**两处都要处理**：

```
systemd ──LimitMEMLOCK──> slurmd ──继承──> slurmstepd ──启动──> 作业进程
                                                        ↑
                    slurm.conf PropagateResourceLimits（默认 ALL）
                    启动作业时把提交者 shell 的 memlock 值覆写进来（盖掉继承值）
```

1. **继承基线**（值的来源，配在 slurmd 单元）：slurmd 自己几乎不用锁定内存，这个值是 `slurmd → slurmstepd → 任务进程` 继承链的第一环，**受益者是作业进程**；
2. **覆写闸门**（决定 ① 的值能否保住）：`PropagateResourceLimits`（默认 ALL）让 slurmstepd 在作业 step 启动时把任务进程的 memlock **覆写成提交者 shell 提交时的值**；`Except=MEMLOCK` 把 memlock 排除在覆写之外，任务进程保住 ① 继承的值（工单 3363 的做法）。两条缺一条的后果正好互补：
   - **只配 ①**：任务进程被覆写成提交者的值——提交者的 memlock 随其登录环境变（4.2），可能很大也可能不够；
   - **只配 ②**：任务进程保住继承值，但那是 systemd 服务默认 8 MB（4.2）——NCCL 注册必挂。

配置：**目标只有一个——Slurm 拉起的作业里 `ulimit -l` 是 `unlimited`。** 分三步，缺一不可：

| 步 | 在哪做 | 做什么 | 为了什么 |
|---|---|---|---|
| 1 | GPU 节点 | 给 slurmd 加 `LimitMEMLOCK=infinity` | 作业进程的 memlock 默认从 slurmd 继承；不改就是 systemd 服务默认的 8 MB（4.2），NCCL 注册内存必失败 |
| 2 | `slurm.conf`（全集群同一份） | 加一行 `PropagateResourceLimitsExcept=MEMLOCK` | Slurm 默认会用**提交者 shell** 的 memlock 覆盖第 1 步的值（提交端的值从哪来见 4.2，随环境变）；这行让它别动 memlock |
| 3 | GPU 节点 | 重启 slurmd，再用**普通用户**验证 | 新限额只对新起的进程生效；root 的 memlock 往往很大，验证不出问题 |

**步骤 1：slurmd 加 drop-in**（drop-in 是不改包自带 unit 文件的追加配置）

```bash
systemctl edit slurmd        # 打开编辑器，写入下面两行，保存退出（会自动 daemon-reload）
```

```ini
[Service]
LimitMEMLOCK=infinity
```

写 `infinity` 而不是 `unlimited`：这是 systemd 的标准写法，社区报告 `unlimited` 在某些环境无效。

**步骤 2：`slurm.conf` 加一行**

```
PropagateResourceLimitsExcept=MEMLOCK
```

含义：其余限额（NOFILE、STACK 等）仍按默认从提交者传播，只有 memlock 不传播。改完按"先分发到所有节点、再 `scontrol reconfigure`"的流程。这个参数改完是否还要重启 slurmd，**未验证**。

**步骤 3：重启并验证**

```bash
systemctl restart slurmd                              # GPU 节点
systemctl show slurmd -p LimitMEMLOCK                 # 期望 LimitMEMLOCK=infinity
srun bash -c 'ulimit -l'                              # 用普通用户执行，期望 unlimited
```

结果不对时怎么判断：

| `ulimit -l` 的输出 | 说明 |
|---|---|
| `unlimited` | 两处都生效 |
| `8192`（8 MB） | 步骤 1 没生效（没重启 slurmd，或 drop-in 没写对） |
| 一个很大的数字或普通用户 shell 的值 | 步骤 2 没生效，作业被提交者的值覆盖了 |

补充说明：

- `limits.conf` / `limits.d` 里的 memlock 对经 sshd 登录的 shell 都不生效（4.2 实测），更**不覆盖 slurmd 拉起的作业**，不要用它代替上面两步（Red Hat 文档 + 4.2 实测）；
- 启动时序（社区）：IB 端口开机后可能要几秒才激活，若 slurmd 先于端口就绪，作业可能失败；重启验证（9 #9）。

✅ **实测佐证**（advanced-roce.md 3.7）：两级配置后三个分区的作业 `ulimit -l` 均 unlimited，RDMA AllReduce 正常。

[↑ 返回目录](#top)

### 4.2 提交端 memlock 的来源（机制与实测） <a id="s4-2"></a>

> 起因：root 登录 GPU 节点 `ulimit -l` 得到一个很大的值——既不是 limits.conf 写的 `unlimited`，也不是内核默认 8 MB。查其来源，才能判断 4.1 步骤 2 防的"提交者覆写"到底会写成什么。

**结论：登录 shell 的 memlock 值来自 systemd（PID 1）本身，经 session scope 传进登录 shell；`limits.conf` / `limits.d` 的 memlock 条目对登录 shell 无效。**

实测链（Ubuntu 24.04 / systemd 255.4，两台不同内存规格的机器对照；`/proc/<pid>/limits` 的 `Max locked memory`）：

| 对象 | 值 | 说明 |
|---|---|---|
| PID 1（systemd，`/sbin/init`） | **MemTotal ÷ 8**（按页向下取整） | 内核默认是 8 MB，此值非内核所设，是 systemd 启动时自设 |
| systemd 拉起的**服务**（sshd、logind、`user@0` …） | `8388608` B = 8 MB | 服务进程被重置为单元配置或内核默认（实测 sshd 进程即 8 MB） |
| systemd 拉起的 **scope**（`systemd-run`、ssh 登录的 `session-*.scope`） | 同 PID 1 | 单元未设 `LimitMEMLOCK` 时取 manager（PID 1）的值（`systemd-run` 实测） |
| 登录 shell | 同 scope 值（soft = hard） | = MemTotal ÷ 8 |

佐证与排除：

- **规律跨机器规格成立**：两台不同内存的机器，PID 1 均为各自 MemTotal ÷ 8，登录 shell 同值；
- `systemctl show` 对照：查**不存在的单元**返回 manager 的 MemTotal/8；查真实且未配 `LimitMEMLOCK` 的服务单元返回 8 MB——**服务取内核默认、scope 取 manager 自身值**，是两条不同的路径；
- **标记值实验**：临时向 `/etc/security/limits.d/` 写入大额 memlock 条目后重新登录，`ulimit -l` 不变 → `limits.conf` / `limits.d` 的 memlock 条目经 sshd 登录链路**不生效**，最终值以 systemd 侧为准（PAM `pam_limits` 与 scope 取值的先后未深究）；`su` 则直接继承父 shell（其 PAM 栈无 `pam_limits`）；
- 已排除的候选来源：`system.conf`（`DefaultLimitMEMLOCK`）、logind.conf、ssh 单元文件与 drop-in、`/etc/profile.d`——均无 memlock 设置；PID 1 的其他非内核默认限额（NOFILE 等）同属 systemd 启动时自设（通用：systemd 会抬高自己的限额；**"MemTotal/8" 这一具体取值无文档记载**，按实测描述）。

**对 4.1 的含义**：提交端 shell 的 memlock **不是 `unlimited`，而是"内存的 1/8"**——随机器规格变（大内存机器通常够 NCCL 用，小规格机器可能不够），不能依赖。正确做法是 4.1 的 ① + ② 都配，让作业进程拿到 slurmd 的 `unlimited` 而不是提交端的"MemTotal/8"。

[↑ 返回目录](#top)

### 4.3 PMIx（必做） <a id="s4-3"></a>

> PMIx 是什么、与 MPI / PyTorch 的关系：见 [pmix-concepts.md](pmix-concepts.md)。这里的"必做"指**保证 `srun --mpi=pmix` 这条 MPI 启动路线可用**（验证清单 9 #5 依赖它），**不是** NCCL / PyTorch 作业本身需要 PMIx——`srun python train.py`、`srun torchrun` 都不碰 PMIx。

- 装包清单带 PMIx 库（官方：Slurm 经 PMIx 启动任务，`srun --mpi=pmix` 是 MPI 作业首选；ssh 式 `mpirun` 不推荐，影响任务绑定和记账）；
- 两个实测的装机事实：`libpmix2t64` 必须显式装（apt 依赖不跟踪，漏装报 `can not load PMIx library`）；装 openmpi 时会作为依赖自动带上——两种装法任选其一覆盖；
- `MpiDefault=pmix` 可设可不设；按作业用 `srun --mpi=` / `SLURM_MPI_TYPE` 覆盖；
- 验证：`srun --mpi=list` 能看到 `pmix_*`，跑一个最小 PMIx 作业（9 #5）。

✅ **实测佐证**（advanced-roce.md 3.7）：`libpmix2t64` 装齐后跨节点 `srun --mpi=pmix` step 正常创建、`PMIX_RANK` 注入正确。

[↑ 返回目录](#top)

### 4.4 gres.conf：只有 GPU，没有网卡 <a id="s4-4"></a>

- `slurm.conf`：`GresTypes=gpu`、GPU 节点行写 `Gres=gpu:<卡数>`；
- `gres.conf`：每张卡一行 `NodeName=<节点> Name=gpu File=/dev/nvidia<N>`（`File=` 必须写，否则条目被忽略、节点 `INVAL`——medium-heterogeneous-concepts.md 3.3 的机制）；AMD 每卡 `File=/dev/dri/renderDxxx` + `Flags=amd_gpu_env`；
- `Cores=` 按每张卡所在 socket 列，**先查每张卡的 `numa_node` 再写**（9 #2 / #3）；
- **不写任何 `Name=nic` 行**——理由见第 6 章。

[↑ 返回目录](#top)

## 5. 作业侧 NCCL 参数：模板与实测坑 <a id="s5"></a>

```bash
#!/bin/bash
#SBATCH --gpus-per-node=8            # 或 --exclusive
#SBATCH --cpus-per-gpu=<K> --mem-bind=local

# 实测 mlx5 与 GPU 的映射后（9 #2 / #3），列出健康卡；或改用排除列表 "^mlx5_<故障卡的编号>"
export NCCL_IB_HCA="mlx5_0,mlx5_1,..."
# 如团队有流量类别约定（如 DSCP / TC），在脚本导出；srun 继承作业环境，写到脚本即可到所有 rank
# ibstat 显示 RoCE 时：export NCCL_IB_GID_INDEX=3   # RoCE v2（实测值，见下表 #4）
# 确认 rail-optimized 后：export NCCL_CROSS_NIC=0
```

**参数语义**（官方 NCCL）：

- `NCCL_IB_HCA`：**限定 / 排除**（支持 `^` 前缀排除），最终"每张 GPU 用哪块网卡"仍是 NCCL 的 PCIe 拓扑决定；NCCL 最多 32 个 HCA；
- `NCCL_CROSS_NIC`：rail-optimized 网络（每网卡接自己的 leaf、跨 rail 慢）设 `0`，同一 ring / tree 固定走一块网卡；默认 `2` 允许换卡；
- `NCCL_IB_GID_INDEX`：RoCE 场景选 GID（DGX Cloud 示例用 `3`）；
- `NCCL_IB_TC`：RDMA 流量类型，交换机侧 QoS 识别用——按团队约定每次 NCCL 运行都设；
- 单机阶段这些变量基本不生效（机内走 NVLink），模板的意义是**多节点时不用改脚本**。

**实测坑（RoCE 集群，2026-11，advanced-roce.md 6.6 / 6.7）**：

| # | 坑 | 现象 | 修法 |
|---|---|---|---|
| 1 | **`NCCL_SOCKET_IFNAME` 是前缀匹配** | 写 `eth1` 把 `eth10–eth17`（fabric VRF 口）一并选上 → `bind failed: Cannot assign requested address`；`^` 排除也是前缀匹配（`eth1` 会把自己排掉）且列表条目数有上限（实测 ~16 项后失效） | **`=` 前缀 = 精确匹配**：`NCCL_SOCKET_IFNAME="=eth1"`；`==` 反而 invalid usage |
| 2 | **通道数变量名** | `NCCL_NCHANNELS` 不是合法变量（NCCL 日志无 "set by environment" 行） | 正名 `NCCL_MIN_NCHANNELS` / `NCCL_MAX_NCHANNELS`；TCP（禁 IB）场景通道数直接决定聚合带宽 |
| 3 | **异步计时** | 测出 0.000 s / 假带宽（实测踩过 67740 GB/s） | NCCL 是异步执行模型，计时前后 `torch.cuda.synchronize()` |
| 4 | **GID_INDEX 查法** | RoCE 口的 GID 表里混着 IB/RoCE v1 与 RoCE v2 项 | `cat /sys/class/infiniband/<dev>/ports/1/gid_attrs/types/*`——实测本口 IPv6 GID 的 **RoCE v2 = index 3**（与 DGX Cloud 示例一致） |

[↑ 返回目录](#top)

## 6. 为什么不用"网卡做成 GRES"（做法 C） <a id="s6"></a>

> **一句话：能做，但官方无示例、隔离未验证、维护成本高；没有"同机多作业要隔离网卡"的需求就不做。**

- **配置形式**（推演，非官方示例）：

  ```
  # slurm.conf
  GresTypes=gpu,nic
  NodeName=<节点> ... Gres=gpu:8,nic:<网卡数>

  # gres.conf（每块网卡一行；Cores= 按其所在 socket）
  NodeName=<节点> Name=nic File=/dev/infiniband/uverbs0 Cores=...
  ```

  用户申请 `--gres=gpu:2,nic:2`。

- **官方态度**：`gres.conf` 手册把 `nic` 列为 GRES 类型但**没有任何配置示例**；手册里唯一的非 GPU 示例是计数型 `Name=bandwidth Type=lustre Count=4G Flags=CountOnly`（用途是限制资源用量）；`File=` 被明确要求的只有 GPU 类型，手册**没有说** `/dev/infiniband/*` 是不是合法的 `File=`，也没有 `AutoDetect` 检测网卡。
- **三个实际风险**：
  1. `ConstrainDevices` 对 `/dev/infiniband/*` 能否正确放行 / 拒绝**无权威资料**；共享的 `rdma_cm`、`umad*` 若被一并拒绝，建连直接失败——必须像 GPU 那样真正 `open` 验证（方法同 medium-heterogeneous-concepts.md 3.6）；
  2. **Slurm 没有内置机制把"分到的网卡"写进 `NCCL_IB_HCA`**（官方文档未见）：分了网卡还要自写 `TaskProlog`，把 GRES 编号换算成 `mlx5_N` 再导出；
  3. 维护成本：`uverbs ↔ mlx5 ↔ GPU` 对应关系要自己维护，换硬件 / 改配置都要跟着改。
- **替代**：`Flags=CountOnly`（不挂设备文件、只记数量，官方）可以限制"这台机器同时几个作业能用网卡"，但**没有设备隔离**；
- **唯一适用场景**：同一台机器多个作业共享、且要按卡分配 / 隔离网卡。多 GPU 作业整机独占的约定下，没有这个需求。

[↑ 返回目录](#top)

## 7. 拓扑感知调度：什么时候需要、什么时候有害 <a id="s7"></a>

> **一句话：多节点作业的通信性能取决于节点之间隔几跳交换机；Slurm 用 `topology.conf` 知道这件事。但拓扑只在有"选择空间"时起作用——每分区 ≤2 节点时无收益，部分节点不在 fabric 上时配置反而有害。**

**Slurm 的做法**（官方）：

- 不配置拓扑插件时，Slurm 把节点当一维数组按 best-fit 分配；
- **`topology/tree`**：`slurm.conf` 设 `TopologyPlugin=topology/tree`，`topology.conf` 写层级——叶交换机 `SwitchName=<名> Nodes=<节点列表>`，上层 `SwitchName=<名> Switches=<下层>`；官方建议只写"叶 + 节点"和**一个顶层**交换机，全连接会让调度算法变慢；
- **`--switches=<数量>[@<等待时间>]`**：限制作业跨几个叶交换机、最多等多久；调度算法是对"当前可用资源"的 best fit，结果可能比最优跨更多交换机；管理员可用 `SchedulerParameters` 的 `max_switch_wait` 限制等待上限；
- **环境变量（仅 tree）**：`SLURM_TOPOLOGY_ADDR`（到节点的交换机路径）、`SLURM_TOPOLOGY_ADDR_PATTERN`；
- 没有共同上层交换机的两组节点**不能放进同一个作业**，除非设 `TopologyParam=TopoOptional`；Dragonfly 网络用 `TopologyParam=dragonfly`；节点的 `Weight` 优先于拓扑选择；
- 版本提醒：`topology/tree` 与 `topology.conf` 是老功能、各版本可用；`topology/block`、`ring`、`topology.yaml` 是较新版本才有，采用前确认版本支持；
- 官方生成工具：`slurmibtopology`（InfiniBand）、`opa2slurm`（Omni-Path）、`ec2-topology`（AWS EFA）；Slurm 不会自动发现 IB 拓扑。

⚠️ **什么时候不该配（实测教训，advanced-roce.md 第 8 章）**：

- **没有选择空间时无收益**：每分区只有 2 台、多节点作业必然全用两台——调度器没有"挑哪几台"的问题，`--switches=1` 恒真；
- **部分节点不在 fabric 上时配置有害**：只把 fabric 节点归到 leaf，跨该分区的多节点作业因"无共同上层交换机"**直接起不来**，`TopoOptional` 又等于绕开约束——先等所有节点有明确的 leaf 归属再配（实测触发条件：无 RDMA 的节点换宿主机，或任一分区加到 ≥3 台）；
- 直连网段（每 NIC 一对、无实物 leaf）上"leaf"只是逻辑分组，配置是形式。

**落地步骤**（多节点就绪后）：

1. 确认各节点每条 rail 的 leaf 归属（网卡的网关 / next-hop 地址通常就是其 leaf 的地址；或查网络侧文档）；
2. 写 `topology.conf`：小规模手写比 `slurmibtopology` 更可控；
3. 作业加 `--switches=1`，核对 `SLURM_TOPOLOGY_ADDR` 与实际交换机一致；
4. 跑跨节点 NCCL 基线（9 #7）。

[↑ 返回目录](#top)

## 8. 边界：容器与 Prolog <a id="s8"></a>

**容器进程不在作业 cgroup 内**（原理与实测证据见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 6 章）：容器里能用哪些 RDMA 设备**取决于容器运行时的设备映射，不取决于 Slurm 分了什么**。

- **docker 路线（✅ 实测已验证**，RoCE 集群，advanced-roce.md 第 7 章）：`--device /dev/infiniband` + `--network host` 可跑通多节点 RDMA 并**追平宿主机带宽**（162 vs 163 GB/s），但有四个必要配置——
  1. `--privileged`：缺它 RDMA 注册内存报 `ibv_reg_mr_iova2 Invalid argument`（根因未深究）；
  2. `*_VISIBLE_DEVICES` 传**物理索引**：容器无 cgroup，Slurm 的相对编号会选错物理卡；
  3. `NCCL_MIN/MAX_NCHANNELS` 显式设：容器里 NCCL 默认只建 2 条通道（宿主的 1/19 带宽）；
  4. **不把作业的 `--cpuset-cpus` 照搬给容器**：实测带宽腰斩（容器内 NCCL 比宿主形态更吃核）；
  - `--network host` 是功能必需而非优化（RoCE 的 GID/可达性在宿主网络栈上，bridge 模式下 GID 指向容器内不存在的地址）；
- **Pyxis + Enroot**：容器进程在作业内、Slurm 限制天然生效，不需要上述透传——`enroot.conf` 设 `ENROOT_RESTRICT_DEV n` 让容器看到宿主的 `/dev/infiniband`（社区，AWS 指南，未验证）；**docker 迁过去后的验收标准**：同实验跑出 ≥宿主机带宽且不需要透传清单；
- **Prolog / Epilog 在作业 cgroup 之外运行**（官方）：它们能看到全部 RDMA 设备，不代表作业能用——**验证隔离永远以作业内 `open` 为准**。

[↑ 返回目录](#top)

## 9. 验证清单 <a id="s9"></a>

> 实测出处统一为 advanced-roce.md（MI325x8 + B300x8 RoCE 集群，2026-11）；章节号均指该文档。

| # | 项 | 命令 / 方法 | 预期 / 记录 | 状态 |
|---|---|---|---|---|
| 1 | 协议 | `ibstat`、`rdma link` | 端口 active；确认 IB 还是 RoCE（决定 `NCCL_IB_GID_INDEX`） | ✅ 实测：RoCE，GID_INDEX=3（6.1/6.3） |
| 2 | 设备与编号 | `ls /dev/infiniband`、`readlink /sys/class/infiniband/mlx5_N/device/net/*`、每卡 `numa_node` | 记下每张卡的 mlx5 / uverbs / NUMA | ✅ 实测：mlx5↔eth↔NUMA 全表（5.5） |
| 3 | GPU ↔ 网卡映射 | `nvidia-smi topo -m`；AMD 用 sysfs `numa_node` | 每张 GPU 的 rail 网卡；确认故障网卡影响范围 | ✅ 实测：B300 PXB 配对 + MI325 直连 rail 表（5.5） |
| 4 | 单机基线 | `nccl-tests` `all_reduce_perf`（NVLink 路径）；单卡 loopback `ib_write_bw` | 记录基线；`NCCL_DEBUG=INFO` 确认机内走 NVLink | ✅ 部分：机内 rank 走 `via P2P/IPC`（NCCL 日志实证）；专用 nccl-tests 未跑 |
| 5 | PMIx | `srun --mpi=list`；最小 PMIx 作业 | 见 `pmix_*`；作业正常 | ✅ 实测：跨节点 step + PMIX_RANK 注入（3.7） |
| 6 | memlock | 4.1 两处配置 → 作业里 `ulimit -l` | `unlimited` | ✅ 实测：三分区均 unlimited（3.7） |
| 7 | 跨节点基线 | 跨节点 `all_reduce_perf` / 等价负载 | 每 GPU 走自己 rail；记录基线 | ✅ 实测：16 GiB AllReduce busbw 163 GB/s ≈ 4×400G 近线速（6.6） |
| 8 | 拓扑 | `topology.conf` + `TopologyPlugin=topology/tree` + `--switches=1` | `SLURM_TOPOLOGY_ADDR` 与实际 leaf 一致 | ❌ 决策：当前每分区 2 节点无收益且可能有害；触发条件与预置写法见第 7 章与 advanced-roce.md 第 8 章 |
| 9 | 启动时序 | 重启节点 | slurmd 起来时 IB 端口已 active | ❌ 未测 |
| 10 | 容器 | docker `--device /dev/infiniband` 或 Pyxis + Enroot | 容器内 `ibstat` 见设备；多节点 NCCL 跑通 | ✅ 实测（docker）：追平宿主机带宽，四要素见第 8 章；Pyxis/Enroot 未装未测 |

[↑ 返回目录](#top)

## 10. 小结 <a id="s10"></a>

| 问题 | 答案 |
|---|---|
| Slurm 能不能把 RDMA 网卡当资源按作业分配？ | 能（GRES），但官方无网卡示例、隔离未验证；**不做**（第 6 章） |
| 网卡怎么隔离？ | **整机独占**（`--gpus-per-node=8` / `--exclusive`）；不靠 cgroup |
| 用哪块网卡、GPU 配哪块网卡？ | **NCCL 按 PCIe 拓扑选**；`NCCL_IB_HCA` 是约束 |
| 作业为什么起不来？ | 先查 **memlock**（4.1），再查协议 / GID（9 #1）；容器里再查 privileged（第 8 章） |
| 多节点怎么保证通信快？ | **拓扑感知调度**（第 7 章）——但要先有选择空间，且所有节点都有 leaf 归属 |
| MPI 怎么启动？ | `srun --mpi=pmix`（4.3） |
| 容器里怎么用？ | 设备映射由容器运行时决定，Slurm 管不到；docker 路线四个必要配置（第 8 章），或迁 Pyxis + Enroot |

[↑ 返回目录](#top)

## 11. 参考资料 <a id="s11"></a>

**本目录文档**

- [cgroup-concepts.md](cgroup-concepts.md)：cgroup 基础（前置阅读）
- [pmix-concepts.md](pmix-concepts.md)：PMIx 与 MPI 启动
- [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md)：GRES / cgroup / NUMA 亲和 / 容器绕过实测
- advanced-roce.md：RoCE 集群完整实测（本文实测出处）

**Slurm 官方文档**

- [gres.conf 手册（`nic`、`File`、`Cores`、`Flags=CountOnly`）](https://slurm.schedmd.com/gres.conf.html)
- [拓扑指南（`topology.conf`、`--switches`、`slurmibtopology`）](https://slurm.schedmd.com/topology.html)
- [MPI 指南（PMIx、`LimitMEMLOCK`）](https://slurm.schedmd.com/mpi_guide.html)
- [cgroup.conf 手册（`ConstrainDevices` 等）](https://slurm.schedmd.com/cgroup.conf.html)

**厂商与云平台文档**

- [NCCL 环境变量（`NCCL_IB_HCA`、`NCCL_CROSS_NIC`、`NCCL_IB_GID_INDEX`、`NCCL_MIN/MAX_NCHANNELS`）](https://docs.nvidia.com/deeplearning/nccl/user-guide/docs/env.html)
- [NVIDIA DGX Cloud Slurm 环境变量示例](https://docs.nvidia.com/dgx-cloud/slurm/latest/environment-variables.html)
- [CoreWeave：使用 GPUDirect RDMA](https://docs.coreweave.com/products/networking/hpc-interconnect/use-gpudirect-rdma.md)
- [AWS：Slurm + Pyxis + Enroot（`ENROOT_RESTRICT_DEV`）](https://awslabs.github.io/accelerated-compute-tutorials/ai-infra/environment/slurm-pyxis-enroot/)
- [Red Hat：提高用户可锁定（pin）的内存（RDMA）](https://docs.redhat.com/en/documentation/red_hat_enterprise_linux/9/html5/configuring_infiniband_and_rdma_networks/increasing-the-amount-of-memory-that-users-are-allowed-to-pin-in-the-system_configuring_infiniband_and_rdma_networks)

**工单与社区**

- [SchedMD 工单 3363：memlock 与 `PropagateResourceLimitsExcept=MEMLOCK`](https://support.schedmd.com/show_bug.cgi?id=3363)
- [Niflheim Slurm 配置（IB 端口开机激活时序）](https://wiki.fysik.dtu.dk/niflheim/Slurm_configuration)

[↑ 返回目录](#top)
