# 异构 Slurm 集群：关键原理与知识点 <a id="top"></a>

> 本文记录**原理和知识点**；实际操作步骤、命令、实测结果见 [medium-heterogeneous.md](medium-heterogeneous.md)。
> **前置阅读**：[cgroup-concepts.md](cgroup-concepts.md)（Linux cgroup 基础，与 Slurm 无关）。本文假设读者已读过它，不再解释 cgroup 的基本概念（层级、控制器、`cpuset` / `memory` / `devices`），只讲 Slurm 怎么用。
> 环境：Slurm 23.11.4、Ubuntu 24.04、cgroup v2，集群 `rs-hpc`；"实测"均为 2026-11-15 的结果。

<!-- toc:start -->
**目录**

- [速览：核心结论与标注约定](#s1)
- [1. GRES 介绍](#s2)
  - [1.1 什么是 GRES](#s3)
  - [1.2 三要素：Name / Type / Count](#s4)
  - [1.3 配置：谁写什么、放在哪](#s5)
    - [1.3.1 三个配置文件的分工](#s6)
    - [1.3.2 放在哪台机器的哪个目录（本集群实测）](#s7)
    - [1.3.3 我们的源文件与分发](#s8)
    - [1.3.4 相关的其他路径（本集群实测）](#s9)
    - [1.3.5 两类 GRES](#s10)
    - [1.3.6 要点](#s11)
  - [1.4 申请：`--gres` 与 `--gpus` 两套参数](#s12)
  - [1.5 调度与分配](#s13)
    - [1.5.1 多 GPU 节点：能控制"几张"和"哪几张"吗？](#s14)
  - [1.6 记账：GRES 要显式加入 TRES](#s15)
  - [1.7 相关概念（本集群未使用）](#s16)
  - [1.8 常见坑](#s17)
- [2. cgroup：Slurm 如何限制 CPU、内存和 GPU](#s18)
  - [2.1 Slurm 如何使用 cgroup：分工](#s19)
  - [2.2 目录结构（实测）](#s20)
  - [2.3 三个控制器对照](#s21)
  - [2.4 CPU：`cpuset` 限在哪个 socket](#s22)
  - [2.5 内存：`memory.max` 管用量，不管 NUMA 位置](#s23)
  - [2.6 GPU：`devices` 限制设备文件](#s24)
  - [2.7 复现命令：在 Slurm 作业里查看 cgroup](#s25)
  - [2.8 局限与常见坑](#s26)
- [3. Slurm 如何管理 NVIDIA 和 AMD GPU](#s27)
  - [3.1 GPU 的三层配置](#s28)
  - [3.2 两个厂商的差异](#s29)
  - [3.3 `File=` 是必需的](#s30)
  - [3.4 AMD：找对物理卡的设备文件](#s31)
  - [3.5 环境变量与 `Flags`](#s32)
  - [3.6 隔离靠 cgroup 设备控制（对两个厂商都有效）](#s33)
    - [3.6.1 环境变量与 cgroup 的分工](#s34)
    - [3.6.2 cgroup 控制的对象：设备文件（不是 PCIe 地址）](#s35)
  - [3.7 NUMA 亲和：`Cores=`](#s36)
  - [3.8 自动检测（`AutoDetect`）与显式配置](#s37)
  - [3.9 本集群的取舍（与主流做法的对照）](#s38)
- [4. CPU、内存、GPU 的 NUMA 亲和性](#s39)
  - [4.1 为什么要放在同一个 NUMA（通用）](#s40)
  - [4.2 三类设备的拓扑信息从哪里查](#s41)
  - [4.3 Slurm 管哪几环](#s42)
  - [4.4 实测：把 CPU、内存、GPU 绑到同一个 NUMA](#s43)
  - [4.5 本集群现状与建议](#s44)
  - [4.6 常见坑](#s45)
- [5. Slurm 如何管理 RDMA 网卡](#s46)
  - [5.1 先说结论：Slurm 并不像管 GPU 那样"管"RDMA 网卡](#s47)
  - [5.2 RDMA 网卡在系统里长什么样（通用）](#s48)
  - [5.3 做法一：不把网卡当 GRES（主流）](#s49)
  - [5.4 做法二：NIC 作为 GRES（少见）](#s50)
  - [5.5 拓扑感知调度：Slurm 在 RDMA 场景里最核心的功能](#s51)
  - [5.6 作业运行环境：memlock 与启动时序](#s52)
  - [5.7 MPI 作业的启动（官方）](#s53)
  - [5.8 容器里的 RDMA](#s54)
  - [5.9 GPU 与网卡的亲和：Slurm 不管，NCCL / UCX 管](#s55)
  - [5.10 网卡与 NUMA 亲和：统一管理的三种做法](#s56)
  - [5.11 等 RDMA 硬件到位后的验证清单（全部未验证）](#s57)
  - [5.12 本章小结](#s58)
- [6. 容器任务的资源控制](#s59)
  - [6.1 问题的本质：cgroup 是进程的属性](#s60)
  - [6.2 常见容器运行方式对比](#s61)
  - [6.3 实测：Docker 容器绕过了作业的三类限制](#s62)
  - [6.4 补救：把作业的资源透传给 `docker run`](#s63)
  - [6.5 管理员侧的选项](#s64)
  - [6.6 本集群现状与建议](#s65)
  - [6.7 复现实验的命令](#s66)
  - [6.8 验证方法的坑](#s67)
- [7. 参考资料](#s68)
<!-- toc:end -->

## 速览：核心结论与标注约定 <a id="s1"></a>

**阅读顺序**（后面的章依赖前面的章）

| 章 | 内容 | 需要先看 |
|---|---|---|
| 前置 | [cgroup-concepts.md](cgroup-concepts.md)：cgroup 基础 | — |
| 1 | GRES：Slurm 怎么表示、申请、调度、记账一类资源 | — |
| 2 | cgroup：Slurm 怎么用它限制 CPU、内存、GPU | 前置、1.3 |
| 3 | GPU（NVIDIA / AMD）：设备文件、环境变量、隔离、`Cores=` | 1、2 |
| 4 | NUMA：CPU、内存、GPU 放在同一个 NUMA（实测） | 2、3 |
| 5 | RDMA 网卡（预研，未实测），以及网卡与 NUMA 亲和 | 3、4 |
| 6 | 容器：为什么管不住，怎么补救（实测） | 2、3 |

**核心结论**

| # | 结论 | 详见 |
|---|---|---|
| 1 | GRES 是节点上可数、可独占的资源；GPU 就是类型名为 `gpu` 的 GRES，配置分三处：`slurm.conf`、`gres.conf`、`cgroup.conf` | 1.1、1.3 |
| 2 | **cgroup 只限制、不选择**：调度器选，cgroup 限，`task/affinity` 绑。核用 `cpuset`、内存用量用 `memory`、GPU 用 `devices`；`cpuset.mems` 不会被收窄，内存的 NUMA 位置靠 `--mem-bind`（实测） | 第 2 章 |
| 3 | GPU 隔离是**两层**：环境变量决定"怎么编号、用哪几张"（便利，可被用户改），cgroup 设备控制决定"能不能用"（强制） | 3.6.1 |
| 4 | cgroup 控制的是**设备文件**（major:minor），与 PCIe 地址无关；所以 `gres.conf` 里 `File=` 必须写 | 3.3、3.6.2 |
| 5 | AMD 要找对**物理卡**的 `renderD*` 节点，不能只写数量 | 3.4 |
| 6 | **张数**可精确控制；**哪几张**由 Slurm 挑、不能点名；要保证卡与核同 socket 用 `--gres-flags=enforce-binding` | 1.5.1、3.7 |
| 7 | GPU **记账**要显式加 `AccountingStorageTRES=gres/gpu`，只对之后的作业生效 | 1.6 |
| 8 | CPU、内存、GPU 的 NUMA 亲和 Slurm 能管（`Cores=` + `--gres-flags=enforce-binding` + `--mem-bind=local`，实测） | 第 4 章 |
| 9 | RDMA 网卡 Slurm 不像管 GPU 那样管：核心是**拓扑感知调度**和 **memlock**，选哪块网卡由 NCCL / UCX 决定；GPU 与网卡的亲和 Slurm 不管，靠整机独占 + NCCL，或把网卡做成 GRES（本环境无 RDMA 硬件，全部未验证） | 第 5 章 |
| 10 | **容器管不住**：容器里的进程不在作业 cgroup 内，Docker 容器的 CPU / 内存 / GPU 限制全部失效（实测）；要限制得换在作业内启动容器的运行时，或在脚本里把资源透传给 `docker run`（只是约定） | 第 6 章 |

**标注约定**

| 标注 | 含义 |
|---|---|
| 实测 | 在本集群上验证过 |
| 官方 | 来自 SchedMD 官方文档 |
| 社区 | 来自厂商文档、工单、邮件列表 |
| 通用 | 通用知识，未在本环境验证 |
| 推演 / 未验证 | 按机制推出，需要实测后才能采信 |

[↑ 返回目录](#top)

## 1. GRES 介绍 <a id="s2"></a>

[↑ 返回目录](#top)

### 1.1 什么是 GRES <a id="s3"></a>

**GRES = Generic RESource（通用资源）**：Slurm 里除 CPU、内存之外，**挂在节点上、可被作业独占申请的可数资源**。典型是 GPU，也包括 MIG 切片、MPS / shard 份额、网卡、FPGA 等。

Slurm 核心只原生理解 CPU 和内存；其他一切加速器都走 GRES 这套通用机制，所以"NVIDIA 和 AMD 怎么管"本质是"GRES 机制 + 各厂商的设备文件和环境变量"（第 3 章）。

GRES 的生命周期：**声明**（管理员告诉 Slurm 有什么）→ **申请**（用户在作业里要多少）→ **调度**（`cons_tres` 按节点余量分配）→ **隔离与传递**（cgroup 放行设备，见第 2 章；设置环境变量，见 3.5）→ **记账**（TRES，见 1.6）。

[↑ 返回目录](#top)

### 1.2 三要素：Name / Type / Count <a id="s4"></a>

GRES 的写法统一是 `name[:type]:count`：

| 部分 | 含义 | 例子 |
|---|---|---|
| Name | 资源类别，需先在 `GresTypes` 登记 | `gpu` |
| Type | 可选，细分型号，用于让用户指定型号 | `h100`、`mi300x` |
| Count | 数量 | `1`、`8` |

- 本集群**只用 Name 和 Count**：`Gres=gpu:1`（H100 节点）、`Gres=gpu:8`（MI300X 节点），不设 Type。nvidia / amd 两个分区本身已按厂商分开，不需要靠 Type 区分。
- 设了 Type 后，用户才能写 `--gres=gpu:h100:2`；同一节点上不同型号的卡要分行、写不同 Type。
- 自动检测下，配置的 Type 要与检测到的 GPU 名**相同或为其子串**（空格换成下划线）。

[↑ 返回目录](#top)

### 1.3 配置：谁写什么、放在哪 <a id="s5"></a>

#### 1.3.1 三个配置文件的分工 <a id="s6"></a>

| 文件 | 管什么 |
|---|---|
| `slurm.conf` | 全局配置：`GresTypes=gpu`；节点行里的 `Gres=gpu:N`；调度、分区、记账等 |
| `gres.conf` | 每个 GRES 单元对应哪个设备文件（`File=`）、近端核（`Cores=`）、环境变量（`Flags=`）等 |
| `cgroup.conf` | `ConstrainDevices=yes` 才会按 GRES 隔离设备；另有 `ConstrainCores`、`ConstrainRAMSpace`（cgroup 的用法见第 2 章） |

#### 1.3.2 放在哪台机器的哪个目录（本集群实测） <a id="s7"></a>

四个文件**都在各机器的 `/etc/slurm/` 下**（Debian/Ubuntu 的 apt 包默认路径，`SLURM_CONF=/etc/slurm/slurm.conf`），不同角色的机器放的文件不同：

| 机器（角色） | `/etc/slurm/` 下的文件 |
|---|---|
| rs-atl1-0（head：slurmctld + slurmdbd） | `slurm.conf`、`cgroup.conf`、`gres.conf`、`slurmdbd.conf`（权限 600，属主 `slurm:slurm`） |
| rs-atl1-8vcpu-1（cpu 计算节点，无 GPU） | `slurm.conf`、`cgroup.conf`（**没有 `gres.conf`**） |
| rs-nyc2-h100x1-1（NVIDIA 计算节点） | `slurm.conf`、`cgroup.conf`、`gres.conf` |
| rs-sfo2-mi300x8-1（AMD 计算节点） | `slurm.conf`、`cgroup.conf`、`gres.conf` |

规则：

- `slurm.conf`、`cgroup.conf`：**4 台内容必须相同**（slurmd 与 slurmctld 会比对 `slurm.conf` 并告警；本集群用 md5 校验）。
- `gres.conf`：**只放 head 和有 GPU 的节点**，内容也相同（每行用 `NodeName=` 区分是哪台机器的设备）。cpu 节点上放它，slurmd 会去校验不存在的设备而 fatal。
- `slurmdbd.conf`：**只放 head**，含数据库密码，所以必须 `chmod 600` 且属主是 `slurm`，否则 slurmdbd 拒绝启动。
- `slurm.conf` 缺失时，Slurm 命令会尝试走 "configless"（按 DNS SRV 找控制器），表现为 `resolve_ctls_from_dns_srv: res_nsearch error`、`Could not establish a configuration source`。本集群没用 configless，看到这个报错就是 `/etc/slurm/slurm.conf` 没分发。

#### 1.3.3 我们的源文件与分发 <a id="s8"></a>

配置的"源文件"在操作机 nuc 上：

```
nuc:/home/ubuntu/work/slurm/medium-conf/
├── slurm.conf        → scp 到 4 台的 /etc/slurm/
├── cgroup.conf       → scp 到 4 台的 /etc/slurm/
├── gres.conf         → scp 到 head + 2 台 GPU 节点的 /etc/slurm/
└── slurmdbd.conf     → scp 到 head 的 /etc/slurm/（再 chown slurm:slurm、chmod 600）
```

以 nuc 上这份为准，改完再分发；**不要直接改各机器上的 `/etc/slurm/*.conf`**，否则 4 台会不一致。

#### 1.3.4 相关的其他路径（本集群实测） <a id="s9"></a>

| 用途 | 路径 | 在哪些机器 |
|---|---|---|
| slurmctld 状态目录（`StateSaveLocation`） | `/var/lib/slurm/slurmctld` | head（计算节点上没有这个目录） |
| slurmd 工作目录（`SlurmdSpoolDir`） | `/var/lib/slurm/slurmd` | 3 台计算节点 |
| slurmdbd 工作目录 | `/var/lib/slurm/slurmdbd` | head |
| 会计数据库（MariaDB） | `/var/lib/mysql`，库名 `slurm_acct_db` | head |
| 日志 | 未配 `SlurmctldLogFile` / `SlurmdLogFile`（值为 `(null)`），**走 journald**：`journalctl -u slurmctld` / `slurmdbd` / `slurmd`；`/var/log/slurm/` 目录存在但没用上 | 各机器 |
| 插件目录（`PluginDir`） | `/usr/lib/x86_64-linux-gnu/slurm-wlm`（`gpu_rsmi.so`、`gpu_generic.so`、`gres_gpu.so` 等，见 3.8） | 4 台 |
| systemd 服务 | `slurmctld`、`slurmdbd`（head）；`slurmd`（计算节点）；slurmd 可选的 `/etc/default/slurmd`（里面写 `SLURMD_OPTIONS`，文件不存在也行） | 见左 |
| PID 文件 | `/run/slurmctld.pid`、`/run/slurmd.pid` | 见左 |
| 设备文件（GRES 的 `File=` 指向） | NVIDIA：`/dev/nvidia0`；AMD：`/dev/dri/renderD129…185`，另有 `/dev/kfd` | GPU 节点 |
| cgroup v2 挂载点 | `/sys/fs/cgroup` | 4 台 |
| 作业的 cgroup 目录（结构见 2.2） | `/sys/fs/cgroup/system.slice/<节点名>_slurmstepd.scope/job_<作业号>/`（实测形如 `.../rs-nyc2-h100x1-1_slurmstepd.scope/job_24`，其下有 `cpuset.cpus`、`memory.max` 等；作业申请 11000 MiB 时 `memory.max=11534336000`） | 计算节点 |

- 设备隔离的白名单是 cgroup v2 的设备控制（内核 eBPF，实测作业 cgroup 上挂着 `cgroup_device` 类型的程序 `Slurm_Cgroup_v2`，见 3.6.2），**不是文件**，所以在 `/sys/fs/cgroup/...` 下看不到"允许哪些设备"的列表；验证隔离只能真正 `open` 设备（见 3.6）。
- 日志走 journald 意味着：想排查先在对应机器上 `journalctl -u <服务名>`；若要落文件，需在 `slurm.conf` 里设置 `SlurmctldLogFile` / `SlurmdLogFile` 并保证目录属主允许 `slurm` 用户写入。

#### 1.3.5 两类 GRES <a id="s10"></a>

- **有设备文件的（file-backed）**：配 `File=`，每个单元对应一个设备，能被 cgroup 隔离。**GPU 必须是这一类**（见 3.3）。
- **纯计数的（count-only）**：不配 `File=`，只是个数字，比如带宽配额，没有设备可隔离。

#### 1.3.6 要点 <a id="s11"></a>

- `slurm.conf` 的 `Gres=gpu:8` 与 `gres.conf` 里实际配出的数量**必须一致**，否则节点被置 `INVAL`；
- 官方手册：同一类 GRES 在各个有该资源的节点上，要么都配 `File=`、要么都不配；改 `File` 记录前先 drain 节点（本集群是空闲状态下直接重启生效，没遇到问题）。

[↑ 返回目录](#top)

### 1.4 申请：`--gres` 与 `--gpus` 两套参数 <a id="s12"></a>

| 参数 | 含义（实测落点） |
|---|---|
| `--gres=gpu:N` | **每节点** N 张。作业里记为 `TresPerNode=gres/gpu:N` |
| `--gres=gpu:<type>:N` | 每节点指定型号 N 张（需配置了 Type） |
| `--gpus=N` | **整个作业**共 N 张，由调度器分配到节点上。记为 `TresPerJob=gres/gpu:N` |
| `--gpus-per-node=N` | 每节点 N 张（sbatch 脚本里常用 `#SBATCH --gpus-per-node=N`） |
| `--gpus-per-task=N` / `--gpus-per-socket=N` | 每任务 / 每 socket N 张 |
| `--cpus-per-gpu=N` / `--mem-per-gpu=N` | 每张 GPU 配多少核 / 内存 |
| `--gres-flags=enforce-binding` | 强制只使用 `Cores=` 声明的近端核（见 3.7） |

- `--gpus` 系列是 Slurm 19.05 引入的较新写法，语义更清晰（按作业总量 / 每任务）；`--gres` 是传统写法（按节点）。单节点作业两者等价。
- 23.11 里旧短参数 `--gpu=` 已移除（报 "option is ambiguous"）。

实测（2026-11-15）：

```
srun -p amd    --gres=gpu:2 ...  →  ROCR_VISIBLE_DEVICES=0,1
srun -p nvidia --gres=gpu:1 ...  →  CUDA_VISIBLE_DEVICES=0
```

申请不合法时的报错：

| 申请 | 报错 |
|---|---|
| 申请超过节点拥有的数量（nvidia 分区 `--gres=gpu:2`，节点只有 1 张） | `Requested node configuration is not available` |
| 在没有 GPU 的分区申请 GPU（cpu 分区 `--gpus=1`） | `Requested node configuration is not available` |
| 申请没登记的类别（`--gres=foo:1`） | `Invalid generic resource (gres) specification` |

[↑ 返回目录](#top)

### 1.5 调度与分配 <a id="s13"></a>

- 调度依赖 `SelectType=select/cons_tres`（"consumable TRES"）：它按**节点上的余量**逐项扣减 CPU、内存和 GRES，并支持 `--gpus-per-task`、`--gpus-per-socket` 这类按 GPU 的申请参数（老的 `select/cons_res` 没有）。
- 一个节点上多个作业可以**分着用同一台机器的不同 GPU**：互不重叠，各自拿到不同的设备编号。
- 查看节点的 GRES 配置和占用：

```
sinfo -N -o "%N %P %G"                 # 各节点的 GRES；括号里 S:0-1 是 Cores= 对应的 socket
scontrol -d show node <node>           # -d 才有 GresUsed，如 GresUsed=gpu:(null):3(IDX:0-2)
```

- 查看作业实际分到哪几张卡：

```
scontrol -d show job <id>              # 每节点一行：GRES=gpu:3(IDX:0-2)；JOB_GRES=gpu:3
```

  `IDX` 是 Slurm 的 GPU 编号（按 `gres.conf` 里 `File=` 的顺序），作业里 `*_VISIBLE_DEVICES` 的值与它对应。
- 区分几个"数量"：`Gres=gpu:8` 是配置总量；`GresUsed` 是当前已分配；作业里的 `TresPerNode` / `TresPerJob` 是**申请量**。

#### 1.5.1 多 GPU 节点：能控制"几张"和"哪几张"吗？ <a id="s14"></a>

**结论：张数可以精确控制；具体用物理上的哪几张，普通用户不能直接点名，由 Slurm 挑，但可以加约束，作业内部可以决定"哪个任务用哪张"。** 以下均为 2026-11-15 在 MI300X 节点（8 卡，2 路）上的实测。

**① 几张：可以，精确**

`--gpus=N`、`--gres=gpu:N`、`--gpus-per-node=N`、`--gpus-per-task=N` 都能精确指定张数；申请超过节点拥有的数量会被拒绝（见 1.4）。

**② 哪几张：由 Slurm 挑，不能点名**

- 没有"按编号申请"的参数：`--gres=gpu:renderD137:1` 报 `Requested node configuration is not available`，`--gres=gpu:2,gpu-index=3` 报 `Invalid generic resource (gres) specification`。
- Slurm 的挑法**不是"取编号最小的空闲卡"**，而是先选 CPU 核、再按核与 GPU 的亲和（`Cores=`）选卡。实测（GPU 0 已被占用，socket0 = GPU 0–3，socket1 = GPU 4–7）：

| 申请 | 实际分到（`IDX`） | 说明 |
|---|---|---|
| `--gpus=1` | `0` | 第一个作业 |
| `--gpus=2`（GPU 0 已占） | `4-5`，核 `80` | **没有取空闲的 1-2，而是整个换到 socket1** |
| `--gpus=4`（默认） | `1-3,6`，核 `1` | **跨了 socket**：核在 socket0，GPU 6 在 socket1 |
| `--gpus=4 --gres-flags=enforce-binding` | **PENDING**（`Resources`） | 两个 socket 各自都凑不齐 4 张本地卡，宁可排队 |
| `--gpus=2 --gres-flags=enforce-binding --cpus-per-gpu=1`（GPU 0 已占） | 物理卡 `renderD161`、`renderD169`（socket1） | 卡与核同 socket |

- **默认情况下 `Cores=` 只是偏好**：作业可能拿到与自己的核不在同一 socket 的卡（上表第 3 行）。要保证"卡和核同一 socket"，用 `--gres-flags=enforce-binding`，代价是可能排队。
- **想要"连续 / 同一 socket 的 N 张卡"**：申请时加 `--gres-flags=enforce-binding`，并让 N 不超过一个 socket 的卡数（本机 ≤ 4）。
- **编号会变**：`IDX` 是 Slurm 按 `gres.conf` 里 `File=` 顺序给的编号，改了 `gres.conf` 它就变；不要把它当成稳定的物理编号写进脚本。

**③ 作业内部：把"哪个任务用哪张"定下来**

作业拿到若干张卡之后，任务和卡的对应关系可以控制。实测（`-n2 --gpus=2`，用"能 open 哪个 renderD"确认物理卡）：

| 选项 | task 0 | task 1 | 说明 |
|---|---|---|---|
| （不加） | 两张都能用 | 两张都能用 | 默认共享作业分到的所有卡 |
| `--gpus-per-task=1` | `renderD129` | `renderD137` | 一任务一卡，**物理上隔离** |
| `--gpu-bind=single:1` | `renderD129` | `renderD137` | 同上 |
| `--gpu-bind=map_gpu:1,0` | `renderD137` | `renderD129` | **显式映射**：task0→作业里的第 2 张，task1→第 1 张 |

要点：

- `map_gpu` 里的数字是**相对作业已分到的那几张卡**的序号，不是物理编号；
- 一任务一卡时，每个任务里的 `ROCR_VISIBLE_DEVICES` 都是 `0`（卡在任务的 cgroup 里被重新编号），**看这个变量分不出任务用的是哪张物理卡**——要验证用 `open` 设备文件或 `rocm-smi --showuniqueid`；
- 还有 `--gpu-bind=closest`（选离任务绑定的核最近的卡）和 `--gpu-bind=verbose`（打印绑定结果）；本次没测。

**④ 想让作业只用某几张具体的物理卡：Slurm 没有直接开关，可行的办法**

| 办法 | 做法 | 状态 |
|---|---|---|
| 给每张卡不同的 `Type` | `gres.conf` 里 `Name=gpu Type=card3 File=...`，用户 `--gres=gpu:card3:1`。官方称 Type 是任意字符串 | **未实测**；代价是维护成本高、调度灵活性下降 |
| `--exclusive` 整机 | 独占整台机器的所有卡 | 可行，最常用 |
| 拆成不同节点 / 分区 | 把想固定的卡单独做成节点或分区 | 通常不现实 |
| 在作业里用 `--gpu-bind=map_gpu` | 只能在**已分到的卡**里重排，不能挑卡 | 已实测 |
| 管理员侧：自定义 Prolog / 提交过滤器 | 靠脚本影响选择 | 本次没做 |

一般建议：只关心**张数和亲和**，不要依赖具体编号；确实要固定，用 `--exclusive`，或接受 `Type` 方案的维护成本。

[↑ 返回目录](#top)

### 1.6 记账：GRES 要显式加入 TRES <a id="s15"></a>

**TRES（Trackable RESources）** 是 Slurm 记账的单位。`cpu`、`mem`、`node` 默认就记，**GRES 默认不记**，必须在 `slurm.conf` 里显式加入：

```
AccountingStorageTRES=gres/gpu
```

（要按型号分别记，再加 `gres/gpu:<type>`；本集群没设 Type，所以不需要。）

**本集群的前后对比（2026-11-15 实测）**

| | 配置前 | 配置后 |
|---|---|---|
| `scontrol show config` 的 `AccountingStorageTRES` | `cpu,mem,energy,node,billing,fs/disk,vmem,pages` | `cpu,mem,energy,node,billing,fs/disk,vmem,pages,gres/gpu,gres/gpumem,gres/gpuutil` |
| `sacctmgr show tres` | 无 gres 项 | 多了 `gres/gpu`(1001)、`gres/gpumem`(1002)、`gres/gpuutil`(1003) |
| `--gpus=3` 作业的 `AllocTRES` | `billing=1,cpu=1,mem=11000M,node=1`（**看不到 GPU**） | `billing=1,cpu=1,gres/gpu=3,mem=11000M,node=1` |
| `--gpus=1` 作业（nvidia） | 同上，无 GPU | `billing=1,cpu=1,gres/gpu=1,mem=11000M,node=1` |
| 不申请 GPU 的作业 | 无 GPU | 无 `gres/gpu`（正确） |

要点：

- **生效方式**：改源文件 → 分发到 4 台 → **重启 slurmctld** → `scontrol reconfigure`（本次就是这样做的）；slurmd 不用重启。
- **只对之后的作业生效**：加配置**之前**已结束的作业不会补记。实测：配置前申请过 GPU 的作业 10、20，`sacct` 的 `AllocTRES` 里仍然没有 `gres/gpu`。
- Slurm 自动附带了 `gres/gpumem`、`gres/gpuutil` 两项。它们的数据来自自动检测（`AutoDetect=nvml` / `rsmi` 等）；本集群用显式 `File=`，**这两项有没有数据本次没有验证**。
- **按 GPU 时统计**：`sreport -t hours -T gres/gpu cluster AccountUtilizationByUser start=<时间>`。实测命令可用，但 `sreport` 依赖按小时的汇总，刚跑完的短作业显示 `0`；要看 GPU 时需要等汇总滚动或看 `sacct`。
- **按 GPU 数限额**：现在可以用 `GrpTRES=gres/gpu=N`、`MaxTRESPerUser=gres/gpu=N` 之类的 QOS / 关联限额（本次未配置、未测试）。
- 不影响调度与隔离，只影响**统计与限额**。

[↑ 返回目录](#top)

### 1.7 相关概念（本集群未使用） <a id="s16"></a>

以下是 GRES 之上的几种"细分"手段，官方手册有说明，本集群没配过，**仅作了解、未实测**：

- **MIG**（NVIDIA 多实例 GPU）：把一张卡硬切成多个独立实例，每个实例当作一个 GRES；需要 NVML 自动检测，配置里用 `MultipleFiles=`。
- **MPS**（NVIDIA 多进程服务）：多个作业共享一张卡的算力，按百分比分配；在 `gres.conf` 里用 `Name=mps` 配合 `Count`。
- **shard**：把一张卡切成若干"份额"让多个作业共享，不做硬隔离；`Name=shard`，同样用 `Count`，作业拿到的变量里 `CUDA_VISIBLE_DEVICES` / `ROCR_VISIBLE_DEVICES` / `GPU_DEVICE_ORDINAL` 视厂商而定。

这些都是"让一张卡被多个作业共用"，与本集群"整卡独占"的用法不同。

[↑ 返回目录](#top)

### 1.8 常见坑 <a id="s17"></a>

| 现象 | 原因 |
|---|---|
| 节点 `INVAL`，原因 `gres/gpu count reported lower than configured` | `gres.conf` 配出的数量少于 `slurm.conf` 的 `Gres=`；GPU 缺 `File=` 会被忽略 |
| `Invalid GRES configured on node ...` | `gres.conf` 的类别 / 数量与 `slurm.conf` 的 `Gres=` / `GresTypes` 不一致 |
| cpu 节点 slurmd 启动失败 | 误放了 `gres.conf`，去校验不存在的设备 |
| 作业申请 GPU 却一直排队 / 报 `Requested node configuration is not available` | 申请量超过任何一个节点的配置量，或分区里没有 GPU 节点 |
| 改了 `File=` / 节点定义不生效 | 需重启 slurmctld 和 slurmd，`scontrol reconfigure` 不够 |
| `sacct` 里看不到 GPU | 没配 `AccountingStorageTRES=gres/gpu`，或作业是配置之前跑的（1.6） |
| 作业里 `*_VISIBLE_DEVICES` 与 Prolog 里不一致 | 正常：作业在 cgroup 内重新编号，Prolog / Epilog 在 cgroup 外（见 3.6） |

[↑ 返回目录](#top)

## 2. cgroup：Slurm 如何限制 CPU、内存和 GPU <a id="s18"></a>

> **一句话结论：cgroup 只负责"限制"，不负责"选择"。** 给作业哪些核、哪几张 GPU、多少内存，是 Slurm 调度器按申请量和 `gres.conf` 算出来的；`task/cgroup` 插件把结果写进 cgroup，由内核强制执行。三种资源用三个不同的控制器：核用 `cpuset`，内存用量用 `memory`，GPU 用 `devices`。**cgroup 不管内存放在哪个 NUMA 节点**（本集群实测 `cpuset.mems` 没被收窄），NUMA 内存位置靠 `--mem-bind`。

[↑ 返回目录](#top)

### 2.1 Slurm 如何使用 cgroup：分工 <a id="s19"></a>

cgroup 本身是内核的标准机制（基础见 [cgroup-concepts.md](cgroup-concepts.md)）。**Slurm 只是它的使用者**：调度器算好给作业哪些资源，`task/cgroup` 和 `proctrack/cgroup` 插件把结果写进 cgroup，之后由内核强制执行。

**分工：谁选、谁限、谁绑**

| 环节 | 谁来做 | 例子 |
|---|---|---|
| 选：哪些核、哪几张卡、多少内存 | 调度器（`select/cons_tres`） | `--cpus-per-task`、`--gpus`、`--mem`、`--sockets-per-node`、`--gres-flags=enforce-binding`，以及 `gres.conf` 的 `Cores=` |
| 限：作业**整体**只能用这些 | `task/cgroup` + cgroup 控制器 | `cpuset.cpus`、`memory.max`、设备白名单 |
| 绑：作业**内部**每个 task 用哪些核、内存放哪 | `task/affinity` | `--cpu-bind=cores`（`sched_setaffinity`）、`--mem-bind=local`（内存策略） |

所以"把线程限制在一个 socket 里"是两件事的叠加：调度器只从一个 socket 选核（选），cgroup 的 `cpuset` 让作业跳不出这些核（限）。线程由内核调度，并且**继承**创建它的进程的 CPU 亲和性，所以进程被限在哪些核上，它的所有线程就只能在这些核上。

**Slurm 在 cgroup 上做的事**：slurmstepd 启动作业时，

1. 在 `slurmstepd.scope` 下建 `job_N/step_M/...` 目录（目录结构见 2.2）；
2. 往目录里写 `cpuset.cpus`、`memory.max`，并给设备白名单挂 eBPF 程序（对应关系见 2.3）；
3. 把作业进程放进这棵树，作业结束后删掉目录。

这些操作用的都是 cgroup-concepts.md 里讲过的标准接口，不依赖 Slurm，手工也能做到（cgroup-concepts.md 第 3 节）。

**Slurm 里不靠 cgroup 的部分**（它们是进程自己的属性，不是 cgroup 的限制）：

| 手段 | 实现 | 说明 |
|---|---|---|
| `--cpu-bind` | `sched_setaffinity` | 进程可以自己改回去（只要还在 cgroup 允许的核内） |
| `--mem-bind` | 进程的内存策略（`set_mempolicy`） | 决定内存放在哪个 NUMA，cgroup 不管（2.5） |
| `CUDA_VISIBLE_DEVICES`、`ROCR_VISIBLE_DEVICES` | 环境变量 | 只是约定，隔离靠 `devices`（3.6.1） |

**一句话**：Slurm 调度器决定给多少，插件把结果写进 cgroup，之后由内核强制。因此 Slurm 的限制只对**在作业 cgroup 里的进程**有效，容器进程不在其中（第 6 章）。

[↑ 返回目录](#top)

### 2.2 目录结构（实测） <a id="s20"></a>

`ProctrackType=proctrack/cgroup` 和 `task/cgroup` 为每个作业建一棵目录树（节点上，cgroup v2）：

```
/sys/fs/cgroup/system.slice/<节点名>_slurmstepd.scope/
└── job_<作业号>/                 ← 作业层：cpuset.cpus、memory.max 写在这里
    ├── step_batch/               ← sbatch 脚本本身
    │   ├── slurm/
    │   └── user/                 ← 用户进程；这一层同样带 memory.max
    │       └── task_0/
    ├── step_0/                   ← 第一个 srun
    │   ├── slurm/
    │   └── user/task_0/ ...
    └── step_1/ ...
```

- `slurm/` 和 `user/` 两个子目录的含义，这里只核对了目录名，没有逐项验证；从名字和进程所在位置推断：`user/` 放用户进程。
- 每层的 `cgroup.controllers` 都是 `cpuset cpu memory`，说明这三个控制器已经向下委派。`devices` 在 cgroup v2 里没有控制器文件，是挂在 cgroup 上的 eBPF 程序（见 3.6.2）。

**限制值写在哪一层（实测，作业 `--mem=2G -c8 --gpus=2`，作业 139；task 层一行取自作业 135、140）：**

| 层 | `cpuset.cpus` | `cpuset.mems` | `memory.max` | 设备 eBPF 程序 |
|---|---|---|---|---|
| `job_<号>/` | `8-15` | `0-1` | `2147483648`（2 GiB） | 1 个 |
| `step_*/` | （空，继承） | （空，继承） | `max` | 0 个 |
| `step_*/user/` | `8-15` | `0-1` | `2147483648` | 1 个 |
| `step_*/user/task_*/` | （空，继承） | （空，继承） | **`max`** | — |

要点：**进程在自己所在的那一层读 `memory.max` 会得到 `max`**（task 层不设限），上限在上两层。想读作业的内存上限，要读 `job_<号>` 那一层，不能直接读 `/proc/self/cgroup` 指向的目录。

[↑ 返回目录](#top)

### 2.3 三个控制器对照 <a id="s21"></a>

| 资源 | cgroup v2 控制器 | `cgroup.conf` 参数 | 写入什么 | 越界时 |
|---|---|---|---|---|
| CPU 核 | `cpuset` | `ConstrainCores=yes` | `cpuset.cpus` = 分到的核 | 进程只是**调度不到**别的核上，不报错 |
| 内存用量 | `memory` | `ConstrainRAMSpace=yes`（交换：`ConstrainSwapSpace`） | `memory.max` = 作业内存 | 先回收，回收不了则 **OOM kill** |
| GPU | `devices`（eBPF） | `ConstrainDevices=yes` | 设备白名单 = 分到的 `File=` | 打开设备文件返回**拒绝（EPERM）** |

本集群的 `cgroup.conf` 只有四行：`CgroupPlugin=cgroup/v2`、`ConstrainCores=yes`、`ConstrainRAMSpace=yes`、`ConstrainDevices=yes`。**没有开 `ConstrainSwapSpace`**，实测 `memory.swap.max = max`，即交换不受限。`slurm.conf` 里要有 `TaskPlugin=task/affinity,task/cgroup`、`ProctrackType=proctrack/cgroup`、`SelectType=select/cons_tres`（`CR_Core_Memory`）。

[↑ 返回目录](#top)

### 2.4 CPU：`cpuset` 限在哪个 socket <a id="s22"></a>

实测（作业 135：`--ntasks=2 -c8 --gpus=2 --sockets-per-node=1 --gres-flags=enforce-binding --mem=2G`，两个 task 都用 `--cpu-bind=cores --mem-bind=local`）：

| 层 | 看到的核 |
|---|---|
| 作业层 `cpuset.cpus` | `0-15`（都在 NUMA 0，核 0–79） |
| rank 0 进程 `Cpus_allowed_list` | `0-7` |
| rank 1 进程 `Cpus_allowed_list` | `8-15` |

两层各管一半：cgroup 把作业限在 0–15，`--cpu-bind=cores` 再把两个 task 分到 0–7 和 8–15。**线程实测**：在 rank 0 里起 16 个忙等线程，用 `ps -L -o psr` 采样 10 次，线程出现过的核只有 `0–7`，没有越界。线程在这 8 个核之间仍可迁移；不想让线程迁移，要靠程序侧的 `OMP_PLACES` / `OMP_PROC_BIND`，不是 Slurm 的事。

[↑ 返回目录](#top)

### 2.5 内存：`memory.max` 管用量，不管 NUMA 位置 <a id="s23"></a>

**用量（实测）**：作业 `--mem=300M`，里面的 python 每次追加 100 MiB。第一次写完后被杀：

```
已写入 100 MiB
slurmstepd-...: error: Detected 1 oom_kill event in StepId=141.0. Some of the step tasks have been OOM Killed.
srun: error: ...: task 0: Out Of Memory        （srun 退出码 1）
```

没有在 300 MiB 整点被杀，推测是 `bytearray` 扩容时新旧缓冲区同时存在，峰值接近 300 MiB（推演，未单独验证）。

**NUMA 位置（实测，作业 135、140）**：

| 项 | 值 | 来源 |
|---|---|---|
| 作业层 `cpuset.mems.effective` | `0-1`（两个 NUMA 都允许） | cgroup |
| 进程 `Mems_allowed_list` | `0-1` | cgroup（内核从 cpuset 取） |
| `numactl --show` 的 `membind` | `0`，`policy: bind` | `--mem-bind=local`（`task/affinity` 设置的内存策略） |

也就是说：**cgroup 没有把内存限制在 NUMA 0**，限制来自 `--mem-bind` 设的进程内存策略。因此内存的 NUMA 绑定只在用了 `--mem-bind`（或进程自己调用 `numactl`/`set_mempolicy`）时才有；只靠 cgroup 不会有。这是本集群 Slurm 23.11.4 + 当前 `cgroup.conf` 下的结果，别的版本或参数未验证。

[↑ 返回目录](#top)

### 2.6 GPU：`devices` 限制设备文件 <a id="s24"></a>

原理和实测表见 3.6、3.6.1、3.6.2，这里只补层级和一次新的核对（作业 135，分到 GPU 0、1）：

| 设备文件 | 结果 |
|---|---|
| `/dev/kfd`、`renderD129`（GPU 0）、`renderD137`（GPU 1） | OPEN |
| `renderD145`、`153`、`161`、`185`（GPU 2、3、4、7） | 拒绝 |

设备 eBPF 程序挂在**作业层**和 `step_*/user/` 层（各 1 个），`step_*/` 和 `step_batch/` 这两层没有（实测 `bpftool cgroup show`，各层的 eBPF 程序数）。环境变量（`ROCR_VISIBLE_DEVICES=0,1`）只是编号约定，隔离靠这一层。

[↑ 返回目录](#top)

### 2.7 复现命令：在 Slurm 作业里查看 cgroup <a id="s25"></a>

在 head 上以 root 执行，`srun` 都加了 `</dev/null` 避免读标准输入：

```bash
# 1) CPU / 内存 / NUMA：作业层与 task 层各读一遍（预期：cpuset.mems 仍是 0-1，membind 是 0）
srun -p amd --ntasks=1 -c8 --gpus=2 --mem=2G --sockets-per-node=1 --gres-flags=enforce-binding --cpu-bind=cores --mem-bind=local bash -c '
CG=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)
J=${CG%/step_*}            # 上溯到 job_<作业号> 这一层
for d in $J $CG; do
  echo "== ${d#/sys/fs/cgroup}"
  for f in cpuset.cpus.effective cpuset.mems.effective memory.max memory.swap.max; do echo "  $f = $(cat $d/$f)"; done
done
grep -E "Cpus_allowed_list|Mems_allowed_list" /proc/self/status
numactl --show | grep -E "policy|membind"' </dev/null

# 2) 内存超限：预期 oom_kill、srun 退出码 1
srun -p amd -c2 --mem=300M python3 -c "
b = bytearray()
for i in range(1, 9):
    b.extend(b'x' * (100 * 1024 * 1024)); print('已写入', 100 * i, 'MiB', flush=True)" </dev/null
echo "srun 退出码=$?"
```

设备的开/拒检查见 3.6 的表和 3.6.2 的命令；`bpftool` 要在计算节点上执行。

不用 Slurm、手工用 cgroup 限制一个进程的例子见 [cgroup-concepts.md](cgroup-concepts.md) 第 3 节。

[↑ 返回目录](#top)

### 2.8 局限与常见坑 <a id="s26"></a>

- **容器绕过**：容器进程不在作业的 cgroup 里，以上三类限制全部管不到，实测见第 6 章。
- **root 能自己绕**：root 可以把进程写进别的 cgroup，或改 `cpuset`，cgroup 防不住 root。本集群只有 root 一人使用，所以限制的作用是**防误用**，不是防越权。
- **读错层**：在作业里读 `/proc/self/cgroup` 指向的 task 层，`memory.max` 是 `max`，上限在上两层（2.2）。
- **作业状态不反映 OOM**：OOM 发生在 step 里时，只要批处理脚本最后一条命令返回 0，`sacct` 仍显示 `COMPLETED`、退出码 `0:0`（实测，作业 136）。判断要看 `srun` 的输出和退出码，或在脚本里 `set -e`。
- **交换不受限**：没开 `ConstrainSwapSpace`，`memory.swap.max = max`；内存限制在有交换分区的节点上，行为会比"超限即杀"软。
- **没验证的**：Slurm 其他版本里 `cpuset.mems` 是否会被设成分到的 NUMA；`slurm/` 子目录的确切内容；`Could not read node # N`（RCCL 在 2 张卡的作业里的告警）是否与 cgroup 有关，仍然只是推断。

[↑ 返回目录](#top)

## 3. Slurm 如何管理 NVIDIA 和 AMD GPU <a id="s27"></a>

[↑ 返回目录](#top)

### 3.1 GPU 的三层配置 <a id="s28"></a>

GPU 在 Slurm 里就是类型名为 `gpu` 的 GRES（概念见第 1 章），不区分厂商。三层各管一件事：

| 层 | 配置 | 作用 |
|---|---|---|
| 声明 | `slurm.conf`：`GresTypes=gpu`、节点行 `Gres=gpu:N` | 告诉调度器有这种资源、每个节点多少个 |
| 设备映射 | `gres.conf`：`Name=gpu File=<设备文件>` | 把"第 i 个 GPU"对应到具体设备文件 |
| 调度与隔离 | `SelectType=select/cons_tres` + `cgroup.conf` 的 `ConstrainDevices=yes` + `TaskPlugin=task/cgroup` | 按申请量分配；用 cgroup 只放行分到的设备 |

用户侧一致：`--gpus=N`、`--gpus-per-node=N`、`--cpus-per-gpu=N`，厂商差异只体现在**设备文件**和**环境变量**上。

[↑ 返回目录](#top)

### 3.2 两个厂商的差异 <a id="s29"></a>

| | NVIDIA | AMD（ROCm） |
|---|---|---|
| 设备文件 | `/dev/nvidia0`、`/dev/nvidia1`…（每卡一个） | 每卡一个 render 节点 `/dev/dri/renderD<N>`；计算还需要共享的 `/dev/kfd` |
| 传给作业的环境变量 | `CUDA_VISIBLE_DEVICES` | `ROCR_VISIBLE_DEVICES`（不是 `HSA_VISIBLE_DEVICES`） |
| 自动检测库 | NVML（`AutoDetect=nvml`）；24.11 起另有无需库的 `AutoDetect=nvidia` | ROCm SMI（`AutoDetect=rsmi`） |
| 手动配置要点 | `File=/dev/nvidiaN` | `File=/dev/dri/renderDxxx`，且要找对物理卡的节点（见 3.4） |

[↑ 返回目录](#top)

### 3.3 `File=` 是必需的 <a id="s30"></a>

官方 gres.conf 手册："File is required for all gpu typed GRES"。只写数量不行：

- 实测（AMD 节点）：`gres.conf` 写 `Name=gpu:8` 或 `Name=gpu Count=8`，slurmd 日志 `Ignoring file-less GPU gpu:(null) from final GRES list`，上报 0 张；slurmctld 报 `gres/gpu count reported lower than configured (0 < 8)`，节点被置 `INVAL+DRAIN`。
- 原因：`File=` 不只是"告诉 Slurm 有几张"，它同时是 **cgroup 设备隔离的对象**（见 3.6），没有设备文件就没法隔离，所以 Slurm 直接忽略这类条目。
- 手动配置时 `Count` 默认等于 `File` 的个数；同一节点的多个 `File` 要按**递增顺序**，保证设备编号稳定。
- 被 `INVAL` 的节点，修好配置后要重启 slurmctld 与 slurmd（节点定义变了，`scontrol reconfigure` 不够），再 `scontrol update nodename=<n> state=resume`。

[↑ 返回目录](#top)

### 3.4 AMD：找对物理卡的设备文件 <a id="s31"></a>

MI300X 在 SPX 模式下，一台机器除了 8 个物理 GPU 节点，还会多出一批 XCP（分区）节点（实测共 `renderD128`–`renderD192` 约 65 个）。写进 `gres.conf` 的必须是**物理卡**的节点：

- 实测 8 张物理卡对应 `renderD129, 137, 145, 153, 161, 169, 177, 185`（间隔 8）；`renderD128` 是板载显卡，其余是 XCP 分区。
- 查法：`rocm-smi --showbus` 取每张卡的 PCI 总线号 → `ls -l /dev/dri/by-path | grep <bus>-render` 得到 renderD 编号；`/sys/class/kfd/kfd/topology/nodes/*/properties` 里的 `drm_render_minor` 可交叉验证。
- 为什么间隔 8：每张物理卡后面挂着若干 XCP 分区节点，编号连续分配。

[↑ 返回目录](#top)

### 3.5 环境变量与 `Flags` <a id="s32"></a>

Slurm 按分到的卡设置可见设备变量，由 `gres.conf` 的 `Flags` 控制：

- `Flags=nvidia_gpu_env` → `CUDA_VISIBLE_DEVICES`
- `Flags=amd_gpu_env` → `ROCR_VISIBLE_DEVICES`
- 其他：`intel_gpu_env`（`ZE_AFFINITY_MASK`）、`opencl_env`（`GPU_DEVICE_ORDINAL`）、`no_gpu_env`（都不设，与其他互斥）
- 不写 `Flags` 时，默认会把 nvidia / amd / intel / opencl 的变量**都**设上。
- **AMD 已知问题**：官方手册提示 `ROCR_VISIBLE_DEVICES` 与 `CUDA_VISIBLE_DEVICES` 有处理顺序的问题。AMD 节点显式写 `Flags=amd_gpu_env`，只设 ROCm 的变量。实测：加上后 amd 作业里 `CUDA_VISIBLE_DEVICES` 为空，`ROCR_VISIBLE_DEVICES` 正确（`--gpus=2` → `0,1`）。

[↑ 返回目录](#top)

### 3.6 隔离靠 cgroup 设备控制（对两个厂商都有效） <a id="s33"></a>

cgroup 的基础见 [cgroup-concepts.md](cgroup-concepts.md) 第 8 节（8.2 讲 GPU：cgroup 只管能不能访问，不管算力和显存用量），Slurm 对 cgroup 的整体用法见第 2 章。这里讲 GPU 这一块。

机制：`task/cgroup` 为作业创建 cgroup，`ConstrainDevices=yes` 时只放行**该作业分到的 GRES 设备文件**，GRES 列表里的其他设备一律拒绝 open。

实测（AMD 节点，真正 open 设备文件）：

| 场景 | `/dev/kfd` | 分到卡的 renderD | 其他卡的 renderD | `/dev/dri/card*` |
|---|---|---|---|---|
| 不申请 GPU | 拒绝 | 拒绝 | 拒绝 | **可以** |
| `--gpus=1`（分到 GPU 0） | 可以 | `renderD129` 可以 | 拒绝 | **可以** |

NVIDIA 节点同理：不申请 GPU 的作业 `nvidia-smi` 报 `No devices found`。

几个容易误判的点：

- **只 `ls` 不能证明可访问**：设备文件列得出来，不代表 open 得了。验证隔离必须真正 `open`（例如 `exec 3<>/dev/kfd`）；我们早先误判"AMD 无设备级隔离"，就是因为只做了 `ls`。
- **`/dev/kfd` 不在 GRES 里却被拒绝**：说明 Slurm 的 cgroup 设备策略是"默认拒绝、只放行白名单"，`/dev/kfd` 是在作业分到 GPU 时随之放行的。
- **`/dev/dri/card*` 不受限**：它不在 GRES 里，所以任何作业都能 open。它是显示/KMS 节点，ROCm 计算走 `kfd` + `renderD`，不走 card，因此实际风险很小。要连 card 一起限，社区做法是 `MultipleFiles=` 把一张卡的 renderD 和 card 写在一起（该写法在本集群未验证）。
- **容器、Prolog / Epilog 在 cgroup 隔离范围之外**，说明见 3.6.1 末尾。

#### 3.6.1 环境变量与 cgroup 的分工 <a id="s34"></a>

Slurm 让作业"只用分到的 GPU"靠**两层机制配合**，不是二选一：

| | 环境变量 | cgroup 设备控制 |
|---|---|---|
| 具体是什么 | NVIDIA：`CUDA_VISIBLE_DEVICES`；AMD：`ROCR_VISIBLE_DEVICES`（由 `gres.conf` 的 `Flags` 决定，见 3.5） | `cgroup.conf` 里 `ConstrainDevices=yes`（配合 `TaskPlugin=task/cgroup`），只放行分到的 GRES 设备文件 |
| 作用 | 告诉 CUDA / ROCm 运行时**枚举哪几张**，并把编号重排成 `0, 1, …` | 在内核层面**拒绝** open 其他 GPU 的设备文件 |
| 性质 | **软约定**：靠程序自觉，用户可以改 | **强制**：用户在作业里改不了 |
| 谁来设置 | slurmstepd 启动任务时写进环境 | slurmstepd 为作业 / 任务创建 cgroup 并设置设备白名单 |

一句话：**cgroup 决定"能不能用"（权限），环境变量决定"在能用的里面怎么编号、用哪几张"（便利）。**

**实测：作业里手动改环境变量，改不出分到的范围**（2026-11-15，MI300X 节点 `--gpus=1`，分到物理卡 `renderD129`；"torch sees" 用 PyTorch 的 `torch.cuda.device_count()`；"能 open" 指真正 open 8 个 `renderD*`）：

| 场景 | 环境变量 | 能 open 的设备 | torch 看到 |
|---|---|---|---|
| 正常 | Slurm 设的 `ROCR_VISIBLE_DEVICES=0` | `renderD129` | 1 张 |
| `unset ROCR_VISIBLE_DEVICES` | 空 | 仍只有 `renderD129` | 仍是 1 张 |
| 手动改成 `ROCR_VISIBLE_DEVICES=0,1,2,3,4,5,6,7` | 8 张全列上 | 仍只有 `renderD129` | 仍是 1 张 |
| 手动改成 `ROCR_VISIBLE_DEVICES=5` | 指向不存在的编号 | 仍只有 `renderD129` | **0 张** |
| NVIDIA，`--gpus=1`，`unset CUDA_VISIBLE_DEVICES` | 空 | — | `nvidia-smi -L` 仍是 1 张，torch 1 张 |
| NVIDIA，**不申请 GPU**，手动设 `CUDA_VISIBLE_DEVICES=0` | 指向 0 号 | — | `nvidia-smi` 报 `No devices found`，torch 0 张 |

从中得出的结论：

- **环境变量只能在 cgroup 放行的范围内"缩小"，不能"放大"**：把变量清空或改成全部编号，作业能用的设备也不会变多；改成不存在的编号只会让自己什么都看不到（第 4 行）。
- **没有环境变量也不会越权**：`unset` 之后运行时枚举到的仍然只是被放行的那张（第 2 行），因为其余设备根本打不开。这说明**真正的隔离在 cgroup**，环境变量只是让编号好用、让用户能在已分到的卡里选子集。
- **编号是 cgroup 内部重排的**：作业里 `ROCR_VISIBLE_DEVICES=0` 指的是"我被放行的第 1 张"，不是物理编号（物理卡是 `renderD129`）。所以只看这个变量**分不出物理卡**，要验证用 `open` 设备文件、`rocm-smi --showuniqueid` 之类（见 1.5.1）。
- **不申请 GPU 时变量没有意义**：没有任何设备被放行，手动设什么都看不到卡（最后一行）。

**如果不开 `ConstrainDevices=yes` 会怎样**：只剩环境变量一层，用户 `unset` 它或改成别的编号就能用到别人的卡，多用户集群不可接受。本集群的 `cgroup.conf` 已开启，见主文档 3.5。

**两层都管不到的情形**：

- **容器**：docker 容器里的进程不在作业的 cgroup 内，cgroup 管不到；环境变量也只是约定。容器里能看到哪些 GPU 取决于容器运行时的设备映射（如 `--gpus`、`--device`，或 container toolkit），不取决于 Slurm 分了哪张卡。实测见第 6 章。
- **Prolog / Epilog**：它们运行在作业 cgroup **之外**，看到的是物理编号，作业里看到的是重排后的编号，两者对不上是正常的（例如分到 `/dev/nvidia1` 的作业里 `CUDA_VISIBLE_DEVICES=0`，Prolog 里是 1）。

#### 3.6.2 cgroup 控制的对象：设备文件（不是 PCIe 地址） <a id="s35"></a>

**结论：Slurm 的 GPU 隔离是按"设备文件"控制的，与 PCIe 地址无关。** cgroup 看到的只有设备文件的**类型 + 主设备号:次设备号（major:minor）+ 访问权限**。

**机制（三步）**

1. 管理员在 `gres.conf` 里用 `File=` 写出每个 GPU 对应的设备文件（如 `/dev/nvidia0`、`/dev/dri/renderD129`）；
2. 作业启动时，slurmstepd 取这些文件的主、次设备号；
3. 为该作业的 cgroup 设置设备白名单：**只放行分到的那几个设备文件**，其余设备文件在 `open` 时被内核拒绝。

在 cgroup v2 下，白名单由内核的 **eBPF 设备控制程序**实现（cgroup v1 用 `devices.allow` / `devices.deny` 文件，v2 取消了这些文件）。

**实测（2026-11-15）**

① 设备文件与设备号（`stat -c "%n %F %t:%T"`，`%t:%T` 是**十六进制**主:次）：

| 节点 | 设备文件 | 十六进制 | 十进制 major:minor |
|---|---|---|---|
| AMD | `/dev/dri/renderD129`（GPU 0） | `e2:81` | `226:129` |
| AMD | `/dev/dri/renderD137`（GPU 1） | `e2:89` | `226:137` |
| AMD | `/dev/dri/card1` | `e2:1` | `226:1` |
| AMD | `/dev/kfd`（8 张卡共享） | `ed:0` | `237:0` |
| NVIDIA | `/dev/nvidia0` | `c3:0` | `195:0` |
| NVIDIA | `/dev/nvidiactl` | `c3:ff` | `195:255` |

可以看到：**同一厂商的不同 GPU 共享同一个主设备号，靠次设备号区分**（AMD 的 `renderD129`、`renderD137` 都是 major 226，minor 就是 129、137）；cgroup 白名单里放行或拒绝的，就是这样的 `c <major>:<minor>` 条目。

② 作业的 cgroup 上确实挂着设备控制程序（`--gpus=1` 的 amd 作业运行时，在 AMD 节点上）：

```
# bpftool cgroup show /sys/fs/cgroup/system.slice/rs-sfo2-mi300x8-1_slurmstepd.scope/job_82
ID       AttachType      AttachFlags     Name
581      cgroup_device   override        Slurm_Cgroup_v2
```

即：程序类型 `cgroup_device`，名字 `Slurm_Cgroup_v2`，由 Slurm 的 cgroup/v2 插件挂上去。

③ 对设备文件做 `open` 的结果就是 3.6 那张表：分到的 `renderD129` 能开，没分到的 `renderD137` 被拒；不申请 GPU 时 `/dev/kfd` 和全部 `renderD*` 都被拒。

**可以自己复现的命令**

```bash
# 设备文件的类型和设备号（在 GPU 节点上；%t:%T 为十六进制）
stat -c "%n  %F  %t:%T" /dev/kfd /dev/dri/renderD129 /dev/dri/renderD137 /dev/dri/card1   # AMD 节点
stat -c "%n  %F  %t:%T" /dev/nvidia0 /dev/nvidiactl                                       # NVIDIA 节点

# 作业的设备控制程序（先在 head 提交一个占着 GPU 的作业，再到对应计算节点上查）
#   head 上：   sbatch -p amd --gpus=1 --wrap 'sleep 60'
#   计算节点上：d=$(find /sys/fs/cgroup -maxdepth 4 -type d -name 'job_<作业号>' | head -1)
#              bpftool cgroup show "$d"
```

**PCIe 地址在哪里起作用（只在配置阶段，不参与访问控制）**

| 用途 | 怎么用到 PCIe 地址 |
|---|---|
| 找对 AMD 的设备文件 | `rocm-smi --showbus` 得到总线号（如 `83:00.0`），经 `/dev/dri/by-path/pci-0000:83:00.0-render` 对应到 `renderD129`（见 3.4） |
| 判断 GPU 属于哪个 NUMA / socket | 读 `/sys/bus/pci/devices/0000:<bus>:00.0/numa_node`，用来写 `Cores=`（见 3.7） |
| 自动检测 | `AutoDetect=nvml` / `rsmi` 按 PCI 总线号给设备排序、得到编号、`Cores`、`Links`（本集群未用，见 3.8） |

我们的 `gres.conf` 里**直接写设备文件路径**，没有出现任何 PCIe 地址。

**由此带来的几个实际后果**

- **`File=` 必须写**（3.3）：没有设备文件，cgroup 就没有可控制的对象，所以 Slurm 会忽略没有 `File=` 的 GPU 条目；
- **控制精度 = 设备文件的粒度**：一张卡对应哪些设备文件，就只能控制到这些文件。AMD 每卡一个 `renderD<N>`，另外 8 张卡共享一个 `/dev/kfd`（申请 GPU 后随之放开）；
- **没列进 `File=` 的设备不在 GRES 管理内**：实测 `/dev/dri/card*` 任何作业都能 `open`（它是显示 / KMS 节点，ROCm 计算不走它）；其他没列出的设备（如 NVIDIA 的 `nvidiactl`）本次没有逐个测它们在"不申请 GPU"时是否被拒；
- **与 PCIe 无关意味着**：换了插槽、PCI 总线号变了，只要设备文件路径没变，Slurm 的控制不受影响；反过来，设备文件的编号（如 `renderD129`）在驱动重新加载或硬件变化后可能变，所以改硬件后要重新核对 `gres.conf`（见 3.4）。

**没有验证的部分**：`bpftool cgroup show` 只显示程序已挂载，**不显示白名单里具体放行了哪些 `major:minor`**（需要 dump eBPF 指令，本次没做）。"放行的是分到那几个设备文件"这一点由 `open` 的实测结果间接证实，没有直接读出白名单。

[↑ 返回目录](#top)

### 3.7 NUMA 亲和：`Cores=` <a id="s36"></a>

多路服务器上，GPU 挂在某个 socket 的 PCIe 根上，用远端 socket 的 CPU 核会多一跳。`gres.conf` 的 `Cores=` 声明每张卡的"近端核"：

- 取值是 Slurm 的**逻辑核编号**，且必须**按整个 socket 列出**（如 `0-79`），不对齐 socket 边界会被拒绝。
- 默认只是偏好（调度时优先选近端核）；`--gres-flags=enforce-binding` 强制只用近端核，`disable-binding` 不限制。
- 查每张卡的 NUMA：`/sys/bus/pci/devices/0000:<bus>:00.0/numa_node`；核编号看 `lscpu` 的 `NUMA nodeN CPU(s)`。
- 实测：MI300X 节点 2 路×80 核，GPU 0–3 在 node0（核 0–79），GPU 4–7 在 node1（核 80–159）；配置后 `scontrol show node` 显示 `Gres=gpu:8(S:0-1)`，`--gpus=1 --cpus-per-gpu=2` 的作业绑在 socket0 的核 0,1。
- 相关：`slurm.conf` 的节点拓扑（`Sockets`/`CoresPerSocket`）要与 `slurmd -C` 的实际检测一致，否则告警 `Node reconfigured socket/core boundaries`。实测该节点是 `Sockets=2 CoresPerSocket=80`，不是 `1×160`。

[↑ 返回目录](#top)

### 3.8 自动检测（`AutoDetect`）与显式配置 <a id="s37"></a>

| 取值 | 厂商 | 依赖 |
|---|---|---|
| `nvml` | NVIDIA | NVML 库；能识别 MIG、NVLink |
| `nvidia` | NVIDIA | 无需库；**24.11 起**；不识别 MIG / NVLink |
| `rsmi` | AMD | ROCm SMI 库；另提供 `gres/gpumem`、`gres/gpuutil` 会计和 `--gpu-freq` |
| `oneapi` | Intel | oneAPI 运行时 |
| `off` | — | 关闭检测，用于覆盖全局设置 |

- 自动检测会顺带填好 `File`、`Cores`、`Links`、`Type`；没列出全部检测到的设备时，对应 slurmd 会被 drain。
- **取决于发行版打包**：Ubuntu 24.04 的 Slurm 23.11.4 包里只有 `gpu_generic`、`gpu_rsmi`、`gpu_nrt` 三个插件，**没有 nvml 插件**，所以 NVIDIA 节点在这个包上不能用 `AutoDetect=nvml`，只能显式写 `File=`；AMD 节点 `gpu_rsmi` 插件和 `/opt/rocm/lib/librocm_smi64.so` 都在，可以用 `AutoDetect=rsmi`，本集群没试，用的是显式写法。
- 显式配置的好处是**完全可预期**；代价是换机型 / 改分区模式后要手改。

[↑ 返回目录](#top)

### 3.9 本集群的取舍（与主流做法的对照） <a id="s38"></a>

| 项目 | 做法 | 判断 |
|---|---|---|
| NVIDIA | `File=/dev/nvidia0` | 对；该包无 nvml，显式写是唯一选择 |
| AMD | 每卡一行 `File=/dev/dri/renderDxxx` + `Cores=` + `Flags=amd_gpu_env` | 对；与 AMD 官方文档的 MI300X 示例同一写法 |
| 隔离 | `ConstrainDevices=yes` | 有效（3.6 实测） |
| `/dev/dri/card*` | 不限制 | 可接受；不参与计算 |
| 容器 | 未处理 | 已知边界，见 3.6 |

[↑ 返回目录](#top)

## 4. CPU、内存、GPU 的 NUMA 亲和性 <a id="s39"></a>

> 本章把前面章节分散的内容合起来讲：**让一个作业用到的 CPU 核、内存、GPU 尽量在同一个 NUMA 节点内**。这几环 Slurm 都能管，已在 MI300X 节点**实测**。网卡是第四环，放在 5.10。前置：cgroup 的 `cpuset` 与 `--cpu-bind`、`--mem-bind` 的分工见 2.1、2.4、2.5。

[↑ 返回目录](#top)

### 4.1 为什么要放在同一个 NUMA（通用） <a id="s40"></a>

- 多路服务器的每个 socket（通常对应一个 NUMA 节点）有自己的**内存**和 **PCIe 根**；GPU、RDMA 网卡挂在某个 socket 的 PCIe 上。
- 数据路径：进程在某个 CPU 核上运行 → 访问某块 NUMA 内存 → 经 PCIe 到 GPU / 网卡。如果这几个不在同一个 NUMA，数据要经过 socket 之间的互联（Intel UPI、AMD Infinity Fabric 等），**多一跳**，延迟更高、带宽受限。
- 网卡（RDMA）也挂在某个 socket 的 PCIe 上；网卡与 GPU 是否同 NUMA 对多节点通信影响最大，放在 5.10 讲（背景见 5.9）。
- 本集群 MI300X 节点实测（`numactl -H`）：2 个 NUMA 节点，本地距离 `10`，跨节点距离 `20`。这是内核给出的**相对距离**（ACPI 报告的数值），**不是带宽或延迟的实测**；而且该节点是虚拟机（`lscpu` 的 `BIOS Model name` 为 `pc-q35-6.1`），距离值由虚拟化层给出，是否等于物理上的真实代价没有验证。

可以把目标写成一句话：**同一个任务，它的核、它的内存、它用的 GPU，三者同 NUMA**（有网卡时再加上网卡，见 5.10）。

[↑ 返回目录](#top)

### 4.2 三类设备的拓扑信息从哪里查 <a id="s41"></a>

| 对象 | 要看什么 | 命令 | 来源 |
|---|---|---|---|
| CPU / 内存 | NUMA 节点数、每个节点的核与内存、距离 | `lscpu`、`numactl -H` | 实测 |
| GPU | 所在 NUMA | `cat /sys/bus/pci/devices/0000:<bus>:00.0/numa_node`；NVIDIA 还可用 `nvidia-smi topo -m`（有 `CPU Affinity`、`NUMA Affinity` 两列） | 实测 |
| 整体视图 | GPU、网卡之间的 PCIe 距离级别（`nvidia-smi topo -m` 里的 `PIX`/`PXB`/`PHB`/`NODE`/`SYS`），或 hwloc 的 `lstopo` | `nvidia-smi topo -m`、`lstopo` | `topo -m` 的图例（含 `NODE`、`SYS`）实测可见，其余级别与 `lstopo` 为通用 |

**本集群实测拓扑**：

| 节点 | NUMA | GPU ↔ NUMA | 网卡 |
|---|---|---|---|
| rs-sfo2-mi300x8-1（AMD） | 2 个；node0 = 核 0–79，node1 = 核 80–159 | GPU 0–3（总线号 83/8b/93/9b）→ node0；GPU 4–7（a3/ab/b3/bb）→ node1 | 无 RDMA 设备 |
| rs-nyc2-h100x1-1（NVIDIA） | **只暴露 1 个**（node0 = 核 0–19） | `nvidia-smi topo -m` 显示 `NUMA Affinity 0`、`GPU NUMA ID N/A`；sysfs 的 `numa_node` 为 **`-1`** | 无 RDMA 设备 |

注意：两个 GPU 节点都是云虚拟机，NUMA 信息都由虚拟化层决定。NVIDIA 节点**没有暴露**（单 NUMA、`numa_node=-1`），在这类节点上谈 NUMA 亲和没有意义；AMD 节点暴露了 2 个 NUMA，且 GPU 的 `numa_node` 与 Slurm 的核分配**自洽**（实测 4.4），可以用，但它是否等于物理机上的真实拓扑没有验证。写 `Cores=` 之前先确认节点能给出可信的拓扑。

[↑ 返回目录](#top)

### 4.3 Slurm 管哪几环 <a id="s42"></a>

| 亲和关系 | Slurm 的机制 | 状态 |
|---|---|---|
| 进程 ↔ CPU 核 | `task/affinity` 插件：`--cpu-bind`；`TaskPlugin=task/affinity,task/cgroup`（本集群已配）；`ConstrainCores=yes` 限制作业只能用分到的核（实测，见 2.4） | 实测 |
| 进程 ↔ 内存 NUMA | `--mem-bind=local`（内存分配绑定到进程所在 NUMA） | 实测 |
| CPU ↔ GPU | `gres.conf` 的 `Cores=` 声明每张卡的近端核；`--gres-flags=enforce-binding` 强制用近端核；`--cpus-per-gpu` 按卡配核 | 实测（见 1.5.1、3.7） |
| 任务 ↔ GPU | `--gpus-per-task`、`--gpu-bind=single:N` / `map_gpu`；`--gpu-bind=closest` | 实测（见 1.5.1），`closest` 的行为见 4.4 |

网卡相关的两环（CPU ↔ 网卡、GPU ↔ 网卡）见 5.10。

补充（官方）：`gres.conf` 的 `Cores=` 默认以 **socket** 为单位，必须按整个 socket 列出；如果一个 socket 内有多个 NUMA 节点（例如 BIOS 开了 sub-NUMA clustering），可以用 `SlurmdParameters=numa_node_as_socket`（或 `l3cache_as_socket`）把"socket"改按 NUMA 节点（或 L3 缓存）划分。本集群 `SlurmdParameters` 为空，AMD 节点又是一个 socket 对应一个 NUMA，所以没有差别。

[↑ 返回目录](#top)

### 4.4 实测：把 CPU、内存、GPU 绑到同一个 NUMA <a id="s43"></a>

MI300X 节点（GPU 0–3 → node0，GPU 4–7 → node1），2026-11-15。下面每一步都用同一段探针：打印分到的 GPU（真正 `open` 哪个 `renderD*`）、绑定的 CPU 核、`numactl --show` 的内存策略。

| # | 命令（`srun -p amd` 之后的选项） | 分到的 GPU（所在 NUMA） | CPU 核（所在 NUMA） | `numactl --show`：`nodebind` / `membind` | 结论 |
|---|---|---|---|---|---|
| 1 | `--gpus=1 --cpus-per-gpu=4 --cpu-bind=verbose,cores` | `renderD129`（node0） | `0-3`（node0） | `0` / `0 1`（内存未绑定） | 这次碰巧同 NUMA；默认只是**偏好** |
| 2 | `--gpus=1 --cpus-per-gpu=4 --gres-flags=enforce-binding` | `renderD161`（node1） | `80-83`（node1） | `1` / `0 1` | **强制同 NUMA**：选中 node1 的卡，就配 node1 的核；内存仍未绑定 |
| 3 | `--gpus=1 --cpus-per-gpu=4 --mem-bind=verbose,local` | `renderD129`（node0） | `0-3`（node0） | `0` / **`0`**（`policy: bind`） | **内存也绑到 node0** |
| 4 | `-n2 --gpus=2 --cpus-per-task=2 --gpu-bind=closest` | 两个任务**都**能打开 `renderD129`、`renderD137`（均 node0） | `0,1` 与 `2,3`（node0） | `0` / `0 1` | `closest` 只影响亲和，**不把每个任务限制到一张卡**；要一任务一卡用 `--gpus-per-task=1` |
| 5 | `--gpus=4 --cpus-per-gpu=2 --gres-flags=enforce-binding` | `renderD161/169/177/185`（4 张全在 node1） | `80-87`（node1） | `1` / `0 1` | **同一个 socket 的 4 张卡配 8 个本地核**；内存仍未绑定 |

要点：

- 要"保证"同 NUMA 用 `--gres-flags=enforce-binding`；不加它，GPU 与核可能跨 NUMA（见 1.5.1 的 `--gpus=4` 例子：核在 socket0、有一张卡在 socket1）。
- **绑了核不等于绑了内存**：第 1、2 行 `membind` 仍是默认；要让内存也落在同一 NUMA，加 `--mem-bind=local`（第 3 行）。
- cgroup 与绑定选项的关系（实测，见 2.4、2.5）：`ConstrainCores` 先在作业层用 `cpuset.cpus` 划出范围，`--cpu-bind=cores` 再把各 task 分到其中一部分；内存的 NUMA 位置不由 cgroup 管（`cpuset.mems` 仍是全部节点），要靠 `--mem-bind`；GPU 由设备 cgroup 划范围。

可直接复制的验证命令（在 head 上执行；`</dev/null` 不能省，原因见主文档 3.8）：

```bash
INFO='g=""; for r in 129 137 145 153 161 169 177 185; do if (exec 3<>/dev/dri/renderD$r) 2>/dev/null; then g="$g renderD$r"; fi; done; echo "GPU:$g | ROCR=$ROCR_VISIBLE_DEVICES | cpus: $(taskset -cp $$ | sed "s/.*: //") | $(numactl --show | grep -E "^(policy|nodebind|membind)" | tr "\n" " ")"'

srun -p amd --gpus=1 --cpus-per-gpu=4 --cpu-bind=verbose,cores                       bash -c "$INFO" </dev/null   # 1
srun -p amd --gpus=1 --cpus-per-gpu=4 --gres-flags=enforce-binding                   bash -c "$INFO" </dev/null   # 2
srun -p amd --gpus=1 --cpus-per-gpu=4 --mem-bind=verbose,local                       bash -c "$INFO" </dev/null   # 3
srun -p amd --gpus=4 --cpus-per-gpu=2 --gres-flags=enforce-binding                   bash -c "$INFO" </dev/null   # 5
```

对照表：`renderD129/137/145/153` → node0（核 0–79），`renderD161/169/177/185` → node1（核 80–159）。

[↑ 返回目录](#top)

### 4.5 本集群现状与建议 <a id="s44"></a>

| 环 | 现状 |
|---|---|
| CPU ↔ GPU（AMD 节点） | **已配好**：`gres.conf` 每张卡的 `Cores=`，GPU 0–3 → 核 0–79，GPU 4–7 → 核 80–159（见 3.7）；要强制就在作业里加 `--gres-flags=enforce-binding` |
| CPU ↔ GPU（NVIDIA 节点） | 虚拟机只有 1 个 NUMA，**不涉及**；`gres.conf` 没有 `Cores=` |
| 内存 NUMA | **默认不绑定**（实测 `membind: 0 1`）；需要在作业里加 `--mem-bind=local` |

AMD 节点上跑多卡作业的推荐写法：

```bash
srun -p amd --gpus=<N> --cpus-per-gpu=<K> --gres-flags=enforce-binding --mem-bind=local <程序>
```

[↑ 返回目录](#top)

### 4.6 常见坑 <a id="s45"></a>

| 现象 | 原因 / 处理 |
|---|---|
| 配了 `Cores=` 但作业的 GPU 和核仍然跨 NUMA | 默认只是偏好；加 `--gres-flags=enforce-binding`（代价：可能排队，见 1.5.1） |
| 核绑对了，性能仍受远端内存拖累 | 内存没绑；加 `--mem-bind=local`（实测默认 `membind: 0 1`） |
| `numa_node` 是 `-1`、`nvidia-smi topo -m` 里 `GPU NUMA ID` 是 `N/A` | 云虚拟机隐藏了 NUMA 信息；这类节点不要依赖 NUMA 亲和 |
| `--gpu-bind=closest` 后每个任务仍能看到多张卡 | `closest` 只管亲和不做隔离；一任务一卡用 `--gpus-per-task=1`（见 1.5.1） |
| `Cores=` 报错或被拒绝 | 必须按整个 socket 列出；socket 内有多个 NUMA 时用 `SlurmdParameters=numa_node_as_socket` |
| 单节点 BIOS 的 NUMA 配置变了，亲和失效 | sub-NUMA clustering、NPS 等 BIOS 设置会改变 NUMA 个数（通用），改后要重新核对 `Cores=` |

[↑ 返回目录](#top)

## 5. Slurm 如何管理 RDMA 网卡 <a id="s46"></a>

> **适用范围**：本集群没有 RDMA 网卡（4 台 droplet，跨区域走以太网，RTT 22–76 ms），本章是按**业界现状**整理的预研，**没有任何一条在本环境实测过**；各条结论的来源见文首"标注约定"。等有 RDMA 机器后，按 5.11 的清单逐项验证，再把结论改成"实测"。网卡与 NUMA 亲和（核、内存、GPU、网卡四者同 NUMA）放在 5.10。

[↑ 返回目录](#top)

### 5.1 先说结论：Slurm 并不像管 GPU 那样"管"RDMA 网卡 <a id="s47"></a>

GPU 是 Slurm 的一等公民（GRES + cgroup 隔离，见第 2、3 章）；RDMA 网卡在业界的主流做法里**不被当作"按作业分配的资源"**。Slurm 在 RDMA 场景里主要做这几件事：

| 层面 | Slurm 做什么 | 主流程度 |
|---|---|---|
| **拓扑感知调度** | 用 `topology.conf` 等告诉调度器交换机层级，让多节点作业尽量落在同一交换机下 | **最主流**，Slurm 在 RDMA 场景里最核心的价值 |
| **作业运行环境** | 保证作业能锁定内存（memlock）、MPI 能通过 PMIx 启动、容器里能看到 RDMA 设备 | **必做**，否则作业起不来 / 段错误 |
| **整机分配** | 多节点训练通常**独占整机**（`--exclusive` 或 `--gpus-per-node=8`），网卡随之独占，不需要单独调度 | **最主流** |
| **NIC 作为 GRES** | 把每块网卡当资源分配，并用 cgroup 限制设备 | **少见**，只在同机多作业要隔离网卡时才用 |
| **GPU 与网卡亲和** | **不由 Slurm 负责**，由 NCCL / UCX 按 PCIe 拓扑自己选卡 | 通用做法 |

一句话：**Slurm 负责"把作业放到哪几台机器、给它什么运行环境"，"走哪块网卡、怎么传"由 MPI / NCCL / UCX 决定。**

[↑ 返回目录](#top)

### 5.2 RDMA 网卡在系统里长什么样（通用） <a id="s48"></a>

- 三种承载：**InfiniBand**（专用交换网络）、**RoCE**（RDMA over Converged Ethernet，跑在以太网上）、**iWARP**（较少见）；GPU 集群里最常见的是 InfiniBand 和 RoCE v2。
- 常见网卡：NVIDIA / Mellanox ConnectX 系列（内核模块 `mlx5_core`、`mlx5_ib`，公共模块 `ib_core`）；也有 Broadcom、AWS EFA 等。
- 设备文件：`/dev/infiniband/uverbsN`（用户态 verbs，一块网卡一个）、`/dev/infiniband/rdma_cm`、`/dev/infiniband/umad*`、`issm*`。
- 查看：`/sys/class/infiniband/`（设备名如 `mlx5_0`）、`ibstat`、`ibv_devinfo`、`rdma link`。
- **内存注册需要锁定内存**：RDMA 要把缓冲区"钉"在物理内存里，所以进程的 `RLIMIT_MEMLOCK`（`ulimit -l`）要足够大，见 5.6。
- **GPUDirect RDMA**：网卡直接读写 GPU 显存，绕过 CPU 内存；与"网卡和 GPU 是否挂在同一 PCIe 交换机下"强相关（5.9）。

[↑ 返回目录](#top)

### 5.3 做法一：不把网卡当 GRES（主流） <a id="s49"></a>

最常见的 RDMA GPU 集群做法：

- **网卡不出现在 `gres.conf`**，作业按节点或按 GPU 申请：`--gpus-per-node=8`、`--exclusive`。
- 多节点训练独占整机，作业独享这台机器的所有网卡，不存在"抢网卡"的问题。
- 选哪块卡**由用户的作业脚本或 NCCL 自己决定**：
  - 厂商示例（社区 / 厂商文档）：CoreWeave 的 Slurm 示例用 `--gpus-per-node 8` 并 `export NCCL_IB_HCA=ibp`，没有用 GRES 绑网卡；NVIDIA DGX Cloud 的 H100 示例用排除列表 `export NCCL_IB_HCA="^mlx5_2,mlx5_11"` 并配 `NCCL_CROSS_NIC=0`。
- **隔离靠"整机独占"，不靠 cgroup**。同机多作业共享时网卡本来就是共享的，RDMA 网卡的带宽公平性主要靠网络侧（QoS / 流量类别）。

[↑ 返回目录](#top)

### 5.4 做法二：NIC 作为 GRES（少见） <a id="s50"></a>

适用场景：同一台机器上有多块 RDMA 网卡、**多个作业要共享这台机器**、并且想**按卡分配或隔离**（例如一台 8 卡机器切给 4 个作业，每个 2 卡 + 2 块网卡）。

**配置形式**（推演，非官方示例，**未验证**）：

```
# slurm.conf
GresTypes=gpu,nic
NodeName=<node> ... Gres=gpu:8,nic:8

# gres.conf（每块网卡一行；Cores= 按其所在 socket）
NodeName=<node> Name=nic File=/dev/infiniband/uverbs0 Cores=0-79
NodeName=<node> Name=nic File=/dev/infiniband/uverbs1 Cores=0-79
...
```

用户申请：`--gres=gpu:2,nic:2`。

**官方文档对此的态度**（官方）：
- `gres.conf` 手册把 `nic`（Network Interface Card）列在"带可选插件的通用资源"里，但**没有任何配置示例**；
- 手册里唯一的非 GPU 示例是计数型 `NodeName=tux[0-7] Name=bandwidth Type=lustre Count=4G Flags=CountOnly`，用途是"为工作流限制资源使用"；
- `File` 被明确要求的只有 GPU 类型；手册**没有说** `/dev/infiniband/*` 是不是合法的 `File=`，也没有 `AutoDetect` 去检测网卡。

**要点与风险**：

- **`Flags=CountOnly`**：不挂设备文件，只记数量（"Do not attempt to load a plugin of the GRES type as this GRES will only be used to track counts"）。可以用它**限制每台机器同时能有几个作业用网卡**，但**没有设备隔离**。
- **用 `File=` 指向 `/dev/infiniband/uverbsN` 时能否被 `ConstrainDevices` 正确放行 / 拒绝，没有找到权威资料确认**（社区）。需要在第一台 RDMA 机器上用真正的 `open` 验证（方法同 3.6）；同时要确认作业**需要的其他 RDMA 设备**（`rdma_cm`、`umad*`）没被一并拒绝，否则 `rdma_cm` 建连会失败。
- **Slurm 没有内置"把分到的网卡写进 `NCCL_IB_HCA`"的机制**（官方文档未见）。用 GRES 分了网卡后，要让 NCCL 只用分到的卡，需要自己在 `TaskProlog` 里把 GRES 编号换成 `mlx5_N` 并导出 `NCCL_IB_HCA`；否则 NCCL 仍会看到并使用整机所有网卡（如果设备没被 cgroup 挡住）。
- 维护成本高：网卡名、`uverbs` 编号与 `mlx5_N` 的对应关系要自己维护。所以业界更多选择"整机独占"。
- **cgroup 本身对网卡能做什么**：除了 `devices`（设备文件），内核还有 `rdma` 控制器，限制每个 cgroup 的 RDMA 资源**个数**（HCA 句柄、对象），不限带宽；cgroup v2 没有网络带宽控制器（见 [cgroup-concepts.md](cgroup-concepts.md) 8.3）。Slurm 没有用到 `rdma` 控制器（官方文档未见，通用）。

[↑ 返回目录](#top)

### 5.5 拓扑感知调度：Slurm 在 RDMA 场景里最核心的功能 <a id="s51"></a>

**问题**：多节点作业的通信性能取决于节点之间隔了几跳交换机。同一叶交换机（leaf）下的节点互通最快；跨交换机要经过上层，延迟更高、可能被收敛比限制。调度器不知道网络结构就只能"随便找几台空闲的"。

**Slurm 的做法**（官方）：

- **不配置拓扑插件**时，Slurm 把节点当作一维数组、按"最合适"（best fit）分配。
- **`topology/tree`**：在 `slurm.conf` 里 `TopologyPlugin=topology/tree`，在 `topology.conf` 里描述交换机层级：
  - 叶交换机：`SwitchName=<名字> Nodes=<节点列表>`；上层交换机：`SwitchName=<名字> Switches=<下层交换机列表>`；节点列表支持主机列表语法（如 `tux[0-3,12,18-20]`）。
  - 官方建议只写"叶交换机 + 节点"和**一个顶层交换机**；把所有连接都写全会让调度算法变慢。
  - 没有共同上层交换机的两组节点**不能放进同一个作业**，除非设 `TopologyParam=TopoOptional`。
  - Dragonfly 网络用 `TopologyParam=dragonfly`。节点的 `Weight` 优先于拓扑选择。
  - `LinkSpeed` 可选，但官方说"目前不使用"。
- **作业选项 `--switches=<数量>[@<等待时间>]`**：限制作业跨几个叶交换机，并最多等多久。调度算法是对"当前可用资源"的 best fit，所以结果可能比最优跨更多交换机；管理员可用 `SchedulerParameters` 里的 `max_switch_wait` 限制等待上限。
- **环境变量（仅 tree）**：`SLURM_TOPOLOGY_ADDR`（到节点的交换机路径）、`SLURM_TOPOLOGY_ADDR_PATTERN`。
- **其他插件**：`topology/block`（把基础块 bblock 聚合成更大的块，由 `BlockSizes` 设定，用于减少碎片，配套 `--spread-segments`、`--consolidate-segments`；与 `-w/--nodelist` 有冲突）；`topology/torus3d`；官方页面还提到 `topology/ring`（称 26.05 引入）。
- **配置文件怎么来**：官方页面列出独立工具生成 `topology.conf`：**`slurmibtopology`**（InfiniBand）、**`opa2slurm`**（Omni-Path）、**`ec2-topology`**（AWS EFA）。官方页面没有说 Slurm 自己会自动发现 IB 拓扑。
- **`topology.yaml`**：官方页面称 25.05 引入，用于给不同分区定义多套拓扑；页面没有说它会自动生成 IB 拓扑。云上动态节点可用 `scontrol` 或 `slurmd --conf` 设置拓扑。

> **版本提醒**：本集群是 Slurm **23.11.4**。`topology/tree` 与 `topology.conf` 是老功能；`block`、`ring`、`topology.yaml` 是较新版本才有，使用前要对照 `man topology.conf` 确认本版本支持。

[↑ 返回目录](#top)

### 5.6 作业运行环境：memlock 与启动时序 <a id="s52"></a>

RDMA 作业最常见的"起不来"原因是**锁定内存限制太小**。

- **现象**：MPI / NCCL 在注册内存时失败、段错误，或报类似 `PSM2 can't open hfi unit`（Omni-Path，SchedMD 工单 3363）。
- **原因**：作业进程继承的 `RLIMIT_MEMLOCK` 太低。两个来源：
  1. `slurmd` 自己的限制：systemd 服务要设 `LimitMEMLOCK=infinity`（Slurm MPI 指南对"锁定内存导致段错误"给的就是这条建议）；
  2. **提交端的限制被传进作业**：`PropagateResourceLimits` 默认会把提交者 shell 的限制带进作业，覆盖 slurmd 的设置（SchedMD 工单 3363 的做法是在 `slurm.conf` 加 `PropagateResourceLimitsExcept=MEMLOCK`）；开了 `UsePAM` 时，PAM 的限制还会给传播值加上限（社区）。
- **检查**：在作业里跑 `ulimit -l`，应为 `unlimited`。
- **systemd 写法**：用 `infinity`；有社区回答称 `unlimited` 在某些环境无效，需以所用 systemd 版本为准。
- **做法（清单）**：`slurmd.service` 加 `LimitMEMLOCK=infinity`（`systemctl edit slurmd`）→ `slurm.conf` 加 `PropagateResourceLimitsExcept=MEMLOCK` → 重启 slurmd → 在作业里 `ulimit -l` 验证。
- **启动时序**（社区，Niflheim wiki）：IB 端口在开机后可能要几秒才激活，如果 slurmd 先于 IB 端口启动，作业可能失败。需要时让 slurmd 在 IB 就绪后启动（systemd 依赖或启动延迟）。
- Red Hat 对 RDMA 的建议是通过 `limits.conf` 给用户组提高 memlock，但那只对交互登录生效，**不覆盖 slurmd 拉起的作业**，所以仍要靠上面两条。

[↑ 返回目录](#top)

### 5.7 MPI 作业的启动（官方） <a id="s53"></a>

- **首选方式**：让 Slurm 通过 PMI-1 / PMI-2 / **PMIx** 直接启动任务，`srun --mpi=pmix`；`mpirun` 走 ssh 在 Slurm 之外启动"不推荐"，会影响任务绑定和记账。
- **设置**：`slurm.conf` 的 `MpiDefault` 设默认值；`srun --mpi=` 或 `SLURM_MPI_TYPE` 按作业覆盖；`srun --mpi=list` 列出可用插件（如 `pmix_v3,pmix_v4`）；`mpi.conf` 控制插件行为。
- **PMIx 版本**：Slurm 20.11+ 支持 PMIx v1.2+、v2.x、v3.x；22.05+ 支持 v2.x–v5.x；编译时需 `--with-pmix`。本集群装了 `libpmix2t64`（见主文档 3.1），这是 PMIx 运行库。
- **Open MPI**：3.1+ 原生支持 PMIx（`--mpi=pmix` 或 `MpiDefault=pmix`）；用 PMI-2 则要 `--mpi=pmi2`。
- **Intel MPI**：默认 Hydra，Slurm 注入环境变量让 Hydra 通过 `srun` 引导；官方推荐 `export I_MPI_PMI_LIBRARY=<slurm>/lib/libpmi2.so`；Intel 没有官方 PMIx 支持。
- **MPICH / MVAPICH2**：MPICH v4+ 支持 PMI-1 / PMI-2 / PMIx；都可以用 `srun --mpi=pmi2` 或 `--mpi=pmix`。
- Slurm 的 MPI 指南**没有**专门讨论 InfiniBand / UCX 的配置；网络层（UCX、verbs、HCA 选择）由 MPI 库自己配置。

[↑ 返回目录](#top)

### 5.8 容器里的 RDMA <a id="s54"></a>

多节点训练常用 **Pyxis + Enroot**：Pyxis 是 Slurm 的 SPANK 插件，给 `srun`/`sbatch` 增加 `--container-image` 等选项；Enroot 是不需要 root 的容器运行时。

- **让容器看见 RDMA 设备**（社区，AWS 的 Slurm 指南，针对 EFA）：在 `enroot.conf` 里设 `ENROOT_RESTRICT_DEV n`，容器里就能看到宿主机的 `/dev/infiniband`；EFA 通信需要这样。InfiniBand 的情况类推，**未验证**。
- 大共享内存：NCCL 多节点常需要 `--container-mounts=/dev/shm:/dev/shm`（社区）。
- **排查清单**（AMD Primus 多节点指南，对 NVIDIA 同样适用）：InfiniBand / RoCE 已 up（`ibstat`）、`/dev/infiniband` 存在、`ib_core`、`mlx5_core` 等内核模块已加载；初始化卡住 / 超时常见原因是缺 `/dev/infiniband`、模块没加载或容器设备映射不对。
- **与 3.6.1 同一条边界**：容器里的进程不在作业 cgroup 内，`ConstrainDevices` 管不到；容器里能用哪些 RDMA 设备取决于容器运行时的设备映射，不取决于 Slurm 分了哪块网卡（Docker 绕过作业限制的实测见第 6 章）。

[↑ 返回目录](#top)

### 5.9 GPU 与网卡的亲和：Slurm 不管，NCCL / UCX 管 <a id="s55"></a>

- NCCL 按 PCIe 拓扑自己为每个 GPU 选"最近"的网卡；**Slurm 不参与选卡**，也没有内置机制把"这张 GPU 配哪块网卡"告诉 NCCL。
- 常用 NCCL 变量（官方 NCCL 文档与厂商示例）：
  - `NCCL_IB_HCA`：限定 / 排除用哪些 HCA（支持 `^` 排除；NCCL 最多 32 个 HCA）；
  - `NCCL_CROSS_NIC`：设 `0` 表示同一个环 / 树始终用同一块网卡，避免跨 rail，适合 **rail-optimized** 网络（每块网卡接各自的交换机、跨 rail 很慢）；默认 `2` 允许在更快时换卡；
  - `NCCL_IB_GID_INDEX`：RoCE 场景选 GID（DGX Cloud 示例用 `3`）；
  - `NCCL_PXN_DISABLE`：PXN 允许 GPU 借用挂在别的 PCIe 交换机上的网卡以提高多 rail 带宽，代价是更多显存（AMD Primus 指南默认关闭）。
- **本团队约定**：任何 NCCL 运行必须在**每个 rank** 上 `export NCCL_IB_TC=104`，并在结果里写明。放进 sbatch 脚本时要确保变量传到所有 rank（`srun` 会继承作业环境）。
- 所以在 Slurm 这一层，GPU 与网卡亲和的"实现手段"只有两个：**整机分配**（`--gpus-per-node=8`）让 NCCL 看到全部 GPU 和网卡；以及 NIC GRES 加自写 `TaskProlog`（5.4，少见）。

[↑ 返回目录](#top)

### 5.10 网卡与 NUMA 亲和：统一管理的三种做法 <a id="s56"></a>

第 4 章讲了 CPU、内存、GPU 这三环（Slurm 能管，已实测）。网卡是第四环：目标是**同一个任务的核、内存、GPU、网卡四者同 NUMA**。网卡这一环本环境没有硬件，下面全部按业界做法整理，**未验证**。

| 亲和关系 | Slurm 的机制 | 状态 |
|---|---|---|
| CPU ↔ RDMA 网卡 | 把网卡做成 GRES 并写 `Cores=`（见 5.4）；否则 Slurm 不管 | 推演，**未验证** |
| GPU ↔ RDMA 网卡 | **Slurm 不管**，由 NCCL / UCX 按 PCIe 拓扑选卡（见 5.9） | 官方 / 通用 |

网卡所在的 NUMA 查法：`cat /sys/class/infiniband/<设备>/device/numa_node`，另有 `ibstat`、`rdma link`（通用，本环境无网卡）。GPU 与网卡之间的 PCIe 距离级别的看法见 4.2 的"整体视图"一行。

**三种做法：**

| | 做法 | 谁来保证 CPU / 内存 / GPU / 网卡同 NUMA | 成熟度 |
|---|---|---|---|
| **A** | **整机独占**（`--exclusive` 或 `--gpus-per-node=8`），让 NCCL / UCX 自己选网卡 | CPU / 内存 / GPU：作业脚本或 MPI 的绑定选项；GPU ↔ 网卡：NCCL 按 PCIe 拓扑选 | **最主流** |
| **B** | Slurm 管 CPU ↔ GPU ↔ 内存（`Cores=` + `enforce-binding` + `--mem-bind=local`），**网卡由作业脚本按 NUMA 选** | Slurm + 脚本 | 半自动，推演，**未验证** |
| **C** | **网卡也做 GRES**，`Cores=` 与同 NUMA 的 GPU 相同，让 Slurm 一次选出同 NUMA 的 GPU + 网卡 + 核 | Slurm（再用 `TaskProlog` 把分到的网卡换成 `NCCL_IB_HCA`） | 全自动，少见，**未验证** |

**A：整机独占 + NCCL 自选（推荐起点）**

```bash
#SBATCH --exclusive                # 或 --gpus-per-node=8
#SBATCH --cpus-per-gpu=<K> --mem-bind=local
export NCCL_IB_TC=104              # 团队约定：每个 rank 都设（见 5.9）
srun --cpu-bind=cores <程序>       # 每个 rank 绑核；再由 MPI / 框架把 rank 对应到本 NUMA 的 GPU
```

NCCL 的网卡选择变量见 5.9（`NCCL_IB_HCA`、`NCCL_CROSS_NIC`、`NCCL_PXN_DISABLE`）。

**B：脚本按 NUMA 选网卡（推演，需要实测）**

思路：作业拿到的核在哪个 NUMA，就用该 NUMA 的网卡。

```bash
# 取当前任务所在的 NUMA 节点，再挑出同 NUMA 的 RDMA 设备（有多块时取第一块或全部）
node=$(numactl --show | awk '/^nodebind:/{print $2}')
hca=$(for d in /sys/class/infiniband/*; do
        [ "$(cat $d/device/numa_node)" = "$node" ] && basename $d
      done | paste -sd, -)
export NCCL_IB_HCA="$hca"
```

风险：虚拟机里 `numa_node` 可能是 `-1`（见 4.2）；一个任务跨了多个 NUMA 时要自己处理；脚本逻辑要在第一台 RDMA 机器上验证。

**C：网卡做 GRES（推演，未验证）**

以 2 路、每路 4 张 GPU + 4 块网卡的机器为例：

```
# gres.conf：GPU 与同 NUMA 的网卡写同样的 Cores
NodeName=<node> Name=gpu File=/dev/nvidia[0-3] Cores=0-31
NodeName=<node> Name=gpu File=/dev/nvidia[4-7] Cores=32-63
NodeName=<node> Name=nic File=/dev/infiniband/uverbs[0-3] Cores=0-31
NodeName=<node> Name=nic File=/dev/infiniband/uverbs[4-7] Cores=32-63
```

申请：`--gres=gpu:2,nic:2 --gres-flags=enforce-binding`，Slurm 会选出落在同一 socket 的 GPU、网卡和核。风险与 5.4 相同：`/dev/infiniband/*` 能否被设备 cgroup 正确放行 / 拒绝没有权威资料，且 Slurm 不会自动把分到的网卡写进 `NCCL_IB_HCA`，需要自己写 `TaskProlog`。

**本集群现状**：RDMA 网卡本环境没有；硬件到位后先走做法 A，有"同机多作业共享、要隔离网卡"的需求再评估 B / C，验证清单见 5.11。

**常见坑**：NCCL 选的网卡和 Slurm 分的核不在同一 NUMA。Slurm 不管 GPU ↔ 网卡；需要在脚本里用 `NCCL_IB_HCA` 指定，或接受 NCCL 的 PCIe 拓扑选择（见 5.9、做法 B）。

[↑ 返回目录](#top)

### 5.11 等 RDMA 硬件到位后的验证清单（全部未验证） <a id="s57"></a>

1. **设备**：`ls /dev/infiniband`、`ls /sys/class/infiniband`、`ibstat`、`rdma link`；记下每块网卡的 `mlx5_N`、`uverbsN`、所在 NUMA 与 PCIe 位置（`/sys/class/infiniband/<dev>/device/numa_node`）。
2. **memlock**：`slurmd.service` 加 `LimitMEMLOCK=infinity`，`slurm.conf` 加 `PropagateResourceLimitsExcept=MEMLOCK`，作业里 `ulimit -l` 为 `unlimited`。
3. **PMIx**：`srun --mpi=list` 能看到 `pmix_*`；`srun --mpi=pmix` 跑一个小 MPI 作业。
4. **带宽基线**：节点内与跨节点各跑一次 `nccl-tests`（`all_reduce_perf`）或 `ib_write_bw`，记录基线；跑 NCCL 时按团队约定 `export NCCL_IB_TC=104`，并在结果里写明。
5. **拓扑**：用 `slurmibtopology` 生成 `topology.conf`，设 `TopologyPlugin=topology/tree`，用 `--switches=1` 提交作业，核对 `SLURM_TOPOLOGY_ADDR` 与实际交换机一致。**先确认 Slurm 版本是否支持所选插件**。
6. **决定是否用 NIC GRES**：先看是否真有"同机多作业要隔离网卡"的需求；没有就走 5.3（整机独占）。
7. **若用 NIC GRES**：`Name=nic File=/dev/infiniband/uverbsN` 配好后，**真正 `open`** 验证：不申请网卡的作业能否 open `uverbs`、申请后能否 open、`rdma_cm` 是否一并放行（对应 5.4 的风险）。
8. **容器**：Pyxis + Enroot 里 `ibstat` 能看到设备，多节点 NCCL 能跑通；确认 `ENROOT_RESTRICT_DEV` 等设置。
9. **启动时序**：重启一台机器，确认 slurmd 起来时 IB 端口已 active。

[↑ 返回目录](#top)

### 5.12 本章小结 <a id="s58"></a>

| 问题 | 业界做法 |
|---|---|
| Slurm 能不能把 RDMA 网卡当资源分配？ | 能（GRES），但**官方没有网卡示例**，业界**很少**这样用 |
| 多节点作业怎么保证通信快？ | **拓扑感知调度**（`topology/tree` 等 + `--switches`） |
| 作业为什么起不来？ | 多半是 **memlock**（`LimitMEMLOCK=infinity` + `PropagateResourceLimitsExcept=MEMLOCK`） |
| 用哪块网卡、GPU 配哪块网卡？ | **NCCL / UCX 自己选**，用 `NCCL_IB_HCA`、`NCCL_CROSS_NIC` 调；Slurm 不参与 |
| 网卡怎么隔离？ | 主要靠**整机独占**；cgroup 隔离网卡设备的做法**无权威资料，需实测** |
| MPI 怎么启动？ | `srun --mpi=pmix`（首选），不要用 ssh 式 `mpirun` |
| 容器里怎么用？ | Pyxis + Enroot，设备映射由 Enroot 决定，不受 Slurm cgroup 约束 |
| 网卡与 NUMA 怎么统一？ | 整机独占 + NCCL 自选（做法 A）；脚本按 NUMA 选网卡（B）和网卡 GRES（C）都未验证，见 5.10 |

[↑ 返回目录](#top)

## 6. 容器任务的资源控制 <a id="s59"></a>

> **一句话结论：作业资源限制（CPU、内存、GPU）能不能管住容器，取决于容器进程在不在作业的 cgroup 里。** 本集群现有的 Docker（由 dockerd 启动容器）**管不住**——2026-11-15 在三类资源上都实测绕过了。要真正限制，需要换成"在作业内启动容器"的运行时，或者至少让作业脚本把资源显式透传给 `docker run`（后者只是约定，不是强制）。

[↑ 返回目录](#top)

### 6.1 问题的本质：cgroup 是进程的属性 <a id="s60"></a>

第 2 章讲过（cgroup 基础见 [cgroup-concepts.md](cgroup-concepts.md)），Slurm 靠 cgroup 限制作业：`ConstrainCores`（核）、`ConstrainRAMSpace`（内存）、`ConstrainDevices`（GPU）。这些限制都**挂在进程所属的 cgroup 上**，只管这个 cgroup 里的进程。

容器是否受限，就看容器里的进程**属于哪个 cgroup**：

- 如果容器进程是**作业任务的后代**（通用认识：Apptainer、Enroot、作业内 rootless Podman 属于这一类；Slurm 原生 OCI 官方文档没有明确说明），它们留在作业的 cgroup 里，限制自然生效；
- 如果容器进程由 **dockerd / containerd** 启动（Docker 的默认方式），它们是守护进程的后代，进入 `docker-<id>.scope` 自己的 cgroup，**作业的 cgroup 管不到它们**。

[↑ 返回目录](#top)

### 6.2 常见容器运行方式对比 <a id="s61"></a>

| 方式 | 容器进程由谁启动 | 作业的 CPU / 内存 / GPU 限制是否生效 | 是否要特权 | 本集群 |
|---|---|---|---|---|
| **Docker**（dockerd） | dockerd / containerd | **否**（实测，见 6.3） | 要 `docker` 组，**等价于 root** | 3 台都装了，Docker 29.1.3，runc，cgroup v2 + systemd 驱动 |
| **Slurm 原生 OCI**（`srun --container`、`oci.conf`） | Slurm 以用户身份调用 OCI 运行时（runc / crun / nvidia-container-runtime 等；官方：所有命令以用户身份运行，无特殊权限） | 官方文档**没有明确说明**如何施加 CPU / 内存 / 设备限制，只说"容器受所用 OCI 运行时的限制" | 无特权（rootless） | `srun --container` 选项存在，但**没有 `oci.conf`**，未配置 |
| **Pyxis + Enroot** | Pyxis 是 SPANK 插件，Enroot 在作业任务内启动容器 | 通用认识：在作业任务内，继承作业 cgroup；官方 Pyxis 页面未讨论 | 无特权 | 没装 |
| **Apptainer / Singularity** | 无守护进程，容器是作业任务的子进程 | 通用认识：继承作业 cgroup | 无特权（user namespace） | 没装 |
| **Podman**（在作业内 rootless 运行） | 作业任务的子进程 | **官方**：配置 `cgroupns = "host"` 与 `cgroup_manager = "cgroupfs"` 后，容器进程"受 Slurm 的 cgroup 限制（CPU、内存、设备）" | 无特权 | 没装 |
| **scrun 集成 Docker / Podman**（23.02+） | Slurm 的 `scrun` 把 `docker run` 转成 Slurm 作业 | 官方：有较多限制（`none` 网络驱动、不支持 `docker exec`、`compose` 等） | 无特权 | 没配 |

官方还说明：所有原生容器都必须以**非特权**方式运行；Shifter、Sarus 这类 SPANK 插件方案 SchedMD 未测试验证，用了这类插件的站点**不应该同时有 `oci.conf`**，可能冲突。

[↑ 返回目录](#top)

### 6.3 实测：Docker 容器绕过了作业的三类限制 <a id="s62"></a>

环境：Docker 29.1.3，镜像 `ubuntu:24.04`，作业以 root 提交（所以 `docker run` 不需要额外授权）。三个实验都是在 Slurm 作业里直接 `docker run`。

**① CPU 与内存（cpu 节点，`srun -p cpu --mem=200M -c1`）**

| 项 | 作业本身 | Docker 容器 |
|---|---|---|
| 所在 cgroup | `/system.slice/rs-atl1-8vcpu-1_slurmstepd.scope/job_92` | `/system.slice/docker-<容器 ID>.scope`（**不在作业 cgroup 内**） |
| 可用核数（`nproc`） | **1**（`taskset` 显示只能用核 0） | **8**（节点全部核） |
| 内存 | `memory.max = 209715200`（200 MiB） | **成功申请了 600 MB** |

**② NVIDIA GPU（`srun -p nvidia -n1`，不申请 GPU）**

| | 结果 |
|---|---|
| 作业本身 | `CUDA_VISIBLE_DEVICES` 为空，`nvidia-smi -L` 报 `No devices found.` |
| 容器：`docker run --rm --gpus all ubuntu:24.04 nvidia-smi -L` | **`GPU 0: NVIDIA H100 80GB HBM3 (UUID: ...)`**：没申请 GPU 却用上了 |

**③ AMD GPU（`srun -p amd --gpus=1 --gres-flags=enforce-binding`，分到 GPU 4，即 `renderD161`）**

| | 能 open 的 `renderD*` |
|---|---|
| 作业本身 | 只有 `renderD161`，其余 7 张 DENIED |
| 容器：`docker run --device /dev/kfd --device /dev/dri/renderD129 ... --device /dev/dri/renderD185`（列全 8 张） | **8 张全部 OPEN** |

这就是 3.6.1 里"容器在隔离范围之外"的实测证据。结论：**在多用户场景下，允许用户用 Docker 就等于允许他绕过 Slurm 的所有资源限制**，而且能用 Docker 的用户本身就拥有 root 等价权限（能把宿主机根目录挂进容器）。

[↑ 返回目录](#top)

### 6.4 补救：把作业的资源透传给 `docker run` <a id="s63"></a>

作业脚本里**自己**把分到的资源传给 Docker。注意这是**约定而不是强制**：用户完全可以不传，或者传更多（6.3 的实验就是这样绕过的）。只在**可信的单用户或小团队**场景下有意义。

下面三段都在作业里执行，实测有效（2026-11-15）。

**CPU 与内存**（把作业的核和内存上限传给 Docker）：

```bash
path=$(cut -d: -f3 /proc/self/cgroup); jobpath=${path%%/step_*}
cpus=$(taskset -cp $$ | sed 's/.*: //')            # 作业被分到的核，如 0 或 0-3
mem=$(cat /sys/fs/cgroup$jobpath/memory.max)       # 作业内存上限（字节）
docker run --rm --cpuset-cpus="$cpus" --memory="$mem" <镜像> <命令>
```

实测（`--mem=200M -c1`）：容器里 `nproc` 为 `1`；申请 600 MB 内存时容器被 OOM 杀掉（退出码 `137`）。

**AMD GPU**（把作业进程自己能 `open` 的 GPU 设备传给容器）：

```bash
devs="--device /dev/kfd"
for r in 129 137 145 153 161 169 177 185; do
  d=/dev/dri/renderD$r
  if (exec 3<>$d) 2>/dev/null; then devs="$devs --device $d"; fi
done
docker run --rm $devs <镜像> <命令>
```

实测：作业分到 `renderD161`，透传后容器里只有 `renderD161` 存在且能 open；**不加 `--device` 时容器里一个 `renderD*` 也没有**（Docker 只会创建被指定的设备节点）。

**NVIDIA GPU**（用作业里能列出的 GPU 的 UUID）：

```bash
uuid=$(nvidia-smi --query-gpu=uuid --format=csv,noheader | paste -sd, -)   # 作业里只列得出分到的卡
docker run --rm --gpus "device=$uuid" <镜像> nvidia-smi -L
```

实测：容器里看到作业分到的那张 H100。**用 UUID 而不是编号**：作业里 `CUDA_VISIBLE_DEVICES=0` 是 cgroup 内重排后的编号，而 Docker 的 `--gpus device=0` 指的是宿主机上的物理编号，两者可能对不上（推断：本集群 NVIDIA 节点只有 1 张 GPU，没有办法在实测里区分）；UUID 不受影响。

[↑ 返回目录](#top)

### 6.5 管理员侧的选项 <a id="s64"></a>

| 选项 | 说明 | 状态 |
|---|---|---|
| 多用户集群**不给普通用户 Docker 权限** | `docker` 组等价于 root；这是最直接的办法 | 通用 |
| 改用在作业内启动容器的运行时 | Pyxis + Enroot、Apptainer、Podman（rootless，`cgroupns=host`、`cgroup_manager=cgroupfs`）、或 Slurm 原生 OCI（`oci.conf` + runc / crun）；容器进程留在作业 cgroup 内，限制自然生效 | 官方 / 通用，**本集群未安装、未验证**；AMD GPU 在这些运行时里的用法需另行验证 |
| 让 Docker 容器放进作业的 cgroup（`docker run --cgroup-parent=...`） | 本集群 Docker 的 cgroup 驱动是 **systemd**（`docker info` 实测），`--cgroup-parent` 要求写 systemd slice 名，不能直接指向作业的 cgroup 路径 | **未验证**，不建议 |
| 用 Prolog / Epilog 清理作业结束后残留的容器 | Docker 容器不是作业进程的后代，作业结束时 slurmstepd 清理不到它们（推断，依据是容器的 cgroup 不在作业下） | 推断，**未验证** |

[↑ 返回目录](#top)

### 6.6 本集群现状与建议 <a id="s65"></a>

| 项 | 现状 / 建议 |
|---|---|
| 容器运行时 | 三台节点都是 Docker 29.1.3；没有 Podman、Apptainer、Enroot、Pyxis；没有 `oci.conf` |
| 当前使用方式 | 只有 root（一个人）在用，**不存在越权问题**；容器里没有任何 Slurm 限制，**用到 GPU 时要自己传设备**（6.4） |
| 多用户之前必须解决 | 去掉普通用户的 Docker 权限，改用 Pyxis + Enroot 或 Apptainer 之类；NVIDIA 与 AMD 的 GPU 用法各自验证 |
| 过渡做法 | 单用户 / 可信团队：用 6.4 的透传写法，并把 CPU、内存、GPU 的透传封装成一个脚本，避免遗漏 |

[↑ 返回目录](#top)

### 6.7 复现实验的命令 <a id="s66"></a>

先在三台节点上 `docker pull ubuntu:24.04`（测试时拉的，测完已删除）。以下在 head 上执行，作业以 root 提交。

```bash
# ① CPU 与内存：作业只有 1 核、200 MiB，容器却有 8 核、能申请 600 MB
srun -p cpu --mem=200M -c1 bash -s <<'EOF'
path=$(cut -d: -f3 /proc/self/cgroup); jobpath=${path%%/step_*}
echo "[job]       cgroup=$jobpath"
echo "[job]       memory.max=$(cat /sys/fs/cgroup$jobpath/memory.max) | nproc=$(nproc) | allowed cpus: $(taskset -cp $$ | sed 's/.*: //')"
id=$(docker run -d ubuntu:24.04 sleep 30 </dev/null)
pid=$(docker inspect -f '{{.State.Pid}}' $id)
echo "[container] cgroup=$(cut -d: -f3 /proc/$pid/cgroup)"
echo "[container] nproc=$(docker run --rm ubuntu:24.04 nproc </dev/null)"
echo "[container] 申请 600MB（作业 --mem=200M）: $(docker run --rm ubuntu:24.04 bash -c 'x=$(head -c 600000000 /dev/zero | tr "\0" a); echo 成功 ${#x} 字节' </dev/null 2>&1 | tail -1)"
docker rm -f $id </dev/null >/dev/null 2>&1
EOF

# ② NVIDIA：不申请 GPU，容器却能用 GPU
srun -p nvidia -n1 bash -s <<'EOF'
echo "[job]       CUDA_VISIBLE_DEVICES=[$CUDA_VISIBLE_DEVICES] | nvidia-smi -L: $(nvidia-smi -L 2>&1 | head -1)"
echo "[container] docker run --gpus all: $(docker run --rm --gpus all ubuntu:24.04 nvidia-smi -L </dev/null 2>&1 | head -2 | tr '\n' ' ')"
EOF

# ③ AMD：作业只分到 1 张，容器能用 8 张
srun -p amd --gpus=1 --gres-flags=enforce-binding bash -s <<'EOF'
probe='for r in 129 137 145 153 161 169 177 185; do d=/dev/dri/renderD$r; if [ ! -c $d ]; then printf "renderD$r:不存在 "; elif (exec 3<>$d) 2>/dev/null; then printf "renderD$r:OPEN "; else printf "renderD$r:DENIED "; fi; done; echo'
allall="--device /dev/kfd"; for r in 129 137 145 153 161 169 177 185; do allall="$allall --device /dev/dri/renderD$r"; done
echo "[job]       $(bash -c "$probe")"
echo "[container] 列出全部 8 张: $(docker run --rm $allall ubuntu:24.04 bash -c "$probe" </dev/null 2>&1 | tail -1)"
EOF
```

[↑ 返回目录](#top)

### 6.8 验证方法的坑 <a id="s67"></a>

- **探测设备能否 `open` 时，必须先确认它是字符设备**（`[ -c 设备 ]`）。`exec 3<>文件` 在文件**不存在**时会**自己创建一个普通文件**并返回成功：我第一次在容器里测透传效果时，因为容器内本来就没有那些设备节点，探针把它们"创建"出来，8 个全显示 OPEN，是假阳性。宿主机上的设备节点本来就存在，不受影响。
- 作业里 `CUDA_VISIBLE_DEVICES` / `ROCR_VISIBLE_DEVICES` 是 cgroup 内部的编号，**不会自动传进 Docker 容器**（通用：`docker run` 默认不继承客户端环境变量；6.3 的 NVIDIA 实验里作业变量为空，容器也照样看到 GPU），也不等于物理编号（见 3.6.1）；容器里看到哪些 GPU 完全取决于 `--gpus` / `--device` 参数。
- 看容器有没有被作业限制，最直接的证据是看容器进程的 cgroup：`docker inspect -f '{{.State.Pid}}' <id>` 取得 PID，再看 `/proc/<PID>/cgroup`；路径含 `docker-<id>.scope` 就说明不在作业 cgroup 里。

[↑ 返回目录](#top)

## 7. 参考资料 <a id="s68"></a>

**本目录文档**

- [cgroup-concepts.md](cgroup-concepts.md)：cgroup 基础（前置阅读）
- [medium-heterogeneous.md](medium-heterogeneous.md)：本集群的操作步骤与实测

**Slurm 官方文档**

- [GRES 指南](https://slurm.schedmd.com/gres.html)
- [gres.conf 手册（`File`、`Cores`、`Links`、`Flags`、`AutoDetect`、`nic`、`Flags=CountOnly`）](https://slurm.schedmd.com/gres.conf.html)
- [拓扑指南（topology.conf、`--switches`、插件、生成工具）](https://slurm.schedmd.com/topology.html)
- [MPI 指南（PMIx、Open MPI、Intel MPI、`LimitMEMLOCK`）](https://slurm.schedmd.com/mpi_guide.html)
- [cgroup.conf 手册（`ConstrainCores`、`ConstrainRAMSpace`、`ConstrainSwapSpace`、`ConstrainDevices`、`CgroupPlugin`）](https://slurm.schedmd.com/cgroup.conf.html)
- [Slurm 的 cgroup v2 说明](https://slurm.schedmd.com/cgroup_v2.html)
- [容器指南（`--container`、`oci.conf`、Docker / Podman / Singularity / Enroot 集成）](https://slurm.schedmd.com/containers.html)

**Linux 内核文档**

- [Control Group v2（`cpuset`、`memory`、`devices` 的接口与语义）](https://docs.kernel.org/admin-guide/cgroup-v2.html)

**厂商与云平台文档**

- [AMD Container Toolkit：Enroot 与 Pyxis（含 MI300X 的 gres.conf 示例）](https://instinct.docs.amd.com/projects/container-toolkit/en/latest/container-runtime/enroot-pyxis-installation.html)
- [AMD Primus：多节点网络指南（IB 检查清单、PXN）](https://rocm.docs.amd.com/projects/primus/en/latest/04-technical-guides/multi-node-networking.html)
- [NCCL 环境变量（`NCCL_IB_HCA`、`NCCL_CROSS_NIC` 等）](https://docs.nvidia.com/deeplearning/nccl/user-guide/docs/env.html)
- [NVIDIA DGX Cloud Slurm 环境变量示例](https://docs.nvidia.com/dgx-cloud/slurm/latest/environment-variables.html)
- [CoreWeave：使用 GPUDirect RDMA](https://docs.coreweave.com/products/networking/hpc-interconnect/use-gpudirect-rdma.md)
- [AWS：Slurm + Pyxis + Enroot（`ENROOT_RESTRICT_DEV`）](https://awslabs.github.io/accelerated-compute-tutorials/ai-infra/environment/slurm-pyxis-enroot/)
- [NVIDIA Pyxis（Slurm 的 SPANK 容器插件，`--container-image` 等选项）](https://github.com/NVIDIA/pyxis)
- [Microsoft：CycleCloud Slurm 多节点容器与 NCCL](https://techcommunity.microsoft.com/t5/azure-high-performance-computing/running-container-workloads-in-cyclecloud-slurm-multi-node-multi/ba-p/4399865)
- [Red Hat：提高用户可锁定（pin）的内存（RDMA）](https://docs.redhat.com/en/documentation/red_hat_enterprise_linux/9/html/configuring_infiniband_and_rdma_networks/increasing-the-amount-of-memory-that-users-are-allowed-to-pin-in-the-system_configuring-infiniband-and-rdma-networks)

**工单与社区**

- [SchedMD 工单 10894：AMD GPU 插件设置了错误的环境变量](https://support.schedmd.com/show_bug.cgi?id=10894)
- [SchedMD 工单 3363：OmniPath 下 srun 报 PSM2 can't open hfi unit（memlock 与 `PropagateResourceLimitsExcept=MEMLOCK`）](https://support.schedmd.com/show_bug.cgi?id=3363)
- [slurm-users：用 gres 管理 /dev/dri/card* 与 renderD* 的权限](https://groups.google.com/g/slurm-users/c/n_oUtvdTC4o)
- [Niflheim Slurm 配置（IB 端口开机激活时序）](https://wiki.fysik.dtu.dk/niflheim/Slurm_configuration)

[↑ 返回目录](#top)
