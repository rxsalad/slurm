# Slurm 集群概念笔记 <a id="top"></a>

本文解释自建 Slurm 集群 `rs-nyc2-hpc`（DO nyc2：1 个 head + 3 台 CPU 节点 + 3 台 H100 节点；Ubuntu 24.04 apt 源 Slurm 23.11.4 + MUNGE，cgroup v2，DO 托管 NFS）**为什么这样配、各部分怎么工作**。怎么搭、怎么复现见 [basic-3-8vcpu-3-h100.md](basic-3-8vcpu-3-h100.md)；本文只讲原理、边界和踩过的坑。

**证据等级**（每条结论都带标记，不混写）：

| 标记 | 含义 |
|---|---|
| **实测** | 2026-11-15 在本集群（nyc2）上亲手验证，命令与结果见各节和第 10 节之后的"验证记录" |
| **部署时实测** | 2026-11-14 部署、排错过程中观察到，今天没有复测 |
| **按文档** | 来自 man 页或通用机制，未在本集群验证 |

## 目录 <a id="toc"></a>

| 节 | 主题 | 小节 |
|---|---|---|
| [1](#s1) | 架构：谁做什么 | |
| [2](#s2) | MUNGE：认证 | |
| [3](#s3) | cgroup v2：把分配变成内核强制 | |
| [4](#s4) | GRES：GPU 的申报、调度与隔离 | |
| [5](#s5) | 作业怎么跑：容器 vs host | [运行时路线](#s5-runtime) · [Docker 29 的 GPU](#s5-docker29) · [作业里的 docker 组](#s5-groups) · [sbatch 模板](#s5-template) · [两步走](#s5-twostep) · [CPU 要不要容器](#s5-cpu) · [Slurm 管不到什么](#s5-limits) |
| [6](#s6) | NFS：共享盘与 root squash | |
| [7](#s7) | 会计库 | |
| [8](#s8) | 改配置：先分发、再通知 | |
| [9](#s9) | 用户视角：登录与提交 | |
| [10](#s10) | 版本差异：23.11 与旧教程 | |
| [11](#s11) | 本集群与理想状态的差距 | |
| [附](#log) | 验证记录（2026-11-15） | |

## 1. 架构：谁做什么 <a id="s1"></a>

```
                      ┌────────────── head: rs-nyc2-0 ──────────────┐
 用户 ssh ──────────▶ │ slurmctld ──▶ slurmdbd ──▶ MariaDB          │
 (sbatch/squeue/…)    │ (调度、状态)   (会计网关)   (slurm_acct_db)   │
                      └───────┬─────────────────────────────────────┘
                              │ 6817 / 6818（MUNGE 签名认证）
        ┌─────────────┬───────┴──────┬──────────────────┬────────────────┐
  rs-nyc2-8vcpu-1  …-2 / …-3   rs-nyc2-h100x1-1   …-2 / …-3
  slurmd (cpu)     slurmd (cpu) slurmd (gpu, GRES) slurmd (gpu, GRES)
        └─────────────┴──────────────┴──────────────────┴────────────────┘
                 共享 NFS：/mnt/rs-nyc2-slurm（脚本、数据、日志）
```

| 组件 | 跑在哪 | 职责 |
|---|---|---|
| slurmctld | head | 调度决策、节点/作业状态；唯一的"大脑" |
| slurmd | 每个计算节点 | 节点代理：接作业、建 cgroup、起进程 |
| Slurm 客户端命令（`slurm-client` 包） | **全部 7 台** | `sbatch` / `srun` / `scontrol` / `squeue` / `sinfo` / `sacct` 等命令；**没有守护进程**，每次执行时才临时连 slurmctld（按本机 `/etc/slurm/slurm.conf` 找 `SlurmctldHost`，MUNGE 认证），不需要额外配置 |
| slurmdbd + MariaDB | head | 会计（作业历史）；只有 slurmctld 连 slurmdbd，计算节点从不碰数据库 |
| MUNGE | 全部 | 节点间认证 |
| chrony | 全部 | 对时（MUNGE 票据依赖时钟） |

**铁律：同一集群所有节点必须同一版本**（ctld↔slurmd 协议互通），升级要全集群一起。**实测**：7 台均为 `slurm-wlm 23.11.4`。

**为什么计算节点也必须装客户端命令**：`sbatch` 在 head 上**提交**，但批处理脚本由 slurmd 复制到 `/var/lib/slurm/slurmd/job<作业号>/slurm_script`，在**第一个分到的计算节点**上执行，head 不运行脚本内容。脚本里常见的 `srun`（把进程铺到所有分到的节点）、`scontrol show hostnames`（展开节点列表）、`squeue` 等，都是在计算节点上被调用的，所以这些命令必须在**计算节点**上存在。`slurmd` 包本身不带它们、也不依赖 `slurm-client`；它们在 `slurm-client` 包里，head 上是被 `slurmctld` 依赖而自动装上的（`dpkg -S /usr/bin/scontrol` 显示属于 `slurm-client`），所以最初只有 head 有。

> **踩坑（2026-11-15）**：最初计算节点只装了 `slurmd`，脚本里的 `scontrol` 报 `command not found`（退出码 127），project1 的三个作业（75/76/77）全部失败。补装 `slurm-client`（23.11.4-1.2ubuntu5，6 台计算节点）后修复。该包不改变 slurmd 的行为，装完 slurmd 仍 `active`、`sinfo` 仍 6 节点 idle，**不需要重启任何服务**。

[↑ 返回目录](#top)

## 2. MUNGE：认证 <a id="s2"></a>

**key 本身没有有效期，有有效期的是它签出的票据（ticket）。**

- `/etc/munge/munge.key` 是长期对称密钥（**实测**：128 字节 = 1024 bit；`unmunge` 显示 `CIPHER: aes128`、`MAC: sha256`）。生成后一直有效，直到你主动重生成并重新分发——所以同步 key 只需做一次；
- 票据是 slurmd 向 slurmctld 证明身份时现签现用的，**实测默认 TTL = 300 秒**：`munge -n | unmunge | grep TTL` 直接显示；
- 调 TTL 的方式：签发端 `munge --ttl=<秒>`；守护进程的上限由 `munged --max-ttl`（**实测**帮助里默认 `[3600]`）控制，写在 `/etc/default/munge` 的 `OPTIONS` 里（本集群该文件里没有 `OPTIONS`，用默认值）。**没有 `munged.conf`，也没有 `ticket_lifetime` 这个参数**（**实测** `/etc/munge/` 下只有 `munge.key`）。

类比：key 是公章，ticket 是盖了章的一次性便条。

**因果链**：票据带签发/过期时间，验证方拿**本地时钟**比对，票据只活 5 分钟，时钟漂几秒就可能判无效 → **chrony 必须有**；key 对不上则验证不过 → **全节点 key 必须一致**。验证 key 一致性要**跨节点**做（`ssh head 'munge -n' | ssh node unmunge`），本机 `munge | unmunge` 只能证明本机自洽。

**什么时候换 key**：节点被攻破/退役、合规要求定期换、重建集群。正常运行中 key 不会到期。

[↑ 返回目录](#top)

## 3. cgroup v2：把分配变成内核强制 <a id="s3"></a>

**没有 cgroup 时 Slurm 的分配只是记账，不是强制**：申请 4 核的作业可以 fork 24 个线程吃满整机；申请 8GB 的作业实际吃 40GB 会触发节点级 OOM，可能杀掉 slurmd/sshd 把节点搞挂。有了 cgroup，限制由内核执行。

### cgroup.conf 的开关（本集群当前配置）

```
CgroupPlugin=cgroup/v2
ConstrainCores=yes       # 作业只能用分到的核（cpuset）
ConstrainRAMSpace=yes    # 作业内存不超过申请量（memory.max）
ConstrainDevices=yes     # 按 GRES 限制作业能访问的设备（GPU）
```

man 页（**实测**，`man cgroup.conf`）写明 `ConstrainCores`、`ConstrainRAMSpace`、`ConstrainDevices` 的**默认值都是 `no`**，不写就等于没开。

- **ConstrainCores=yes**：用 cpuset 把作业限制在分配给它的核上（**实测**：`-c2` 的作业 `cpuset.cpus.effective=0-1`）。对 GPU 训练尤其有用（数据加载在 CPU 上，不想被邻居抢）；
- **ConstrainRAMSpace=yes**：把申请量写进 `memory.max`（**实测**：`--mem=1G` → `1073741824`）。man：硬上限 = 申请量 × `AllowedRAMSpace`，本集群没改该值，实测 `memory.max` 恰为申请量。
  **超限后的行为（实测）**：`--mem=1G` 的作业里让宿主机 python 占 2G，被 OOM 杀（`host-exit=137`，stderr 里 `Killed`），Slurm 报 `Detected 1 oom_kill event in StepId=….batch`，作业状态 `OUT_OF_MEMORY`（`ExitCode=0:125`）。这也是 `RealMemory` 要留 ~500MB 余量的原因。

`ProctrackType=proctrack/cgroup` 是 cgroup 的另一个用途——**跟踪**作业的全部子孙进程，结束时干净杀掉。一个"跟踪"，一个"限制"。

### 流程与层级

```
sbatch --cpus-per-task=2 --mem=1G
  → slurmctld 调度：检查节点有空闲 2 核 + 1G，记账
  → slurmd 在 cgroup 树下建该作业的 cgroup，写入 cpuset / memory.max
  → 作业进程放进去，内核强制
  → 作业结束：slurmd 销毁 cgroup，资源释放
```

**实测的 cgroup 路径**（注意层级）：

```
/system.slice/<节点名>_slurmstepd.scope/job_<id>/step_batch/user/task_0
```

### 怎么验证（**坑：限额不在叶子上**）

```bash
sbatch -w rs-nyc2-8vcpu-1 --mem=1G -c2 --wrap='sleep 100'
# 在 rs-nyc2-8vcpu-1 上（pgrep 的 [0] 是为了不匹配到 pgrep 自己的命令行）：
pid=$(pgrep -f 'sleep 10[0]' | head -1)
cg=$(cut -d: -f3 /proc/$pid/cgroup)                     # 叶子：.../step_batch/user/task_0
cat /sys/fs/cgroup$cg/memory.max                         # 叶子里是 "max"——别被骗
cat /sys/fs/cgroup$(dirname $cg)/memory.max              # 上一层 step_batch/user：1073741824 ← 限额在这
cat /sys/fs/cgroup$cg/cpuset.cpus.effective              # 绑定的核：0-1
```

### 它不管的

| 资源 | cgroup 限制吗 | 谁管 |
|---|---|---|
| CPU 核、内存 | ✅ | cgroup |
| GPU 设备可见性 | ✅ 宿主机进程（需 `ConstrainDevices=yes`，已开）；❌ docker 容器 | 容器见第 4、5 节 |
| GPU 显存 / 算力 | ❌（**按文档**） | 显存无硬限额（超了是 CUDA `out of memory`，不是 cgroup 杀进程）；算力调度（时间片/MIG）在驱动与硬件层，不归 cgroup |
| 磁盘 IO、网络 | ❌（**按文档**） | Slurm 不管 |
| docker 容器的 CPU / 内存 / GPU | ❌（**实测**） | 见第 5 节"Slurm 管不到什么" |

GPU 作业的 `--mem` 依然重要：torch dataloader / pinned memory 悄悄涨 CPU 内存是常见事故，cgroup 保证它最坏只弄挂自己。

[↑ 返回目录](#top)

## 4. GRES：GPU 的申报、调度与隔离 <a id="s4"></a>

**GRES 是 Slurm 管 CPU/内存之外硬件资源的机制**，GPU 是最常见场景。没有它，调度器不知道"这个作业要 1 块 GPU"，会把作业排到没卡的节点、让两个作业抢同一块卡、无法统计 GPU 用量。

### 三处配置，类型名必须一致

**GPU 的 GRES 类型名是 `gpu`，不是 `nvidia`**：

```
# slurm.conf：类型声明 + 节点绑定
GresTypes=gpu
NodeName=rs-nyc2-h100x1-1 ... Gres=gpu:1
#   Gres= 格式 <name>[:<型号>][:no_consume]:<数量>；第二字段是型号（如 h100），不是厂商。
#   写 "gpu:nvidia:1" 会被当成"型号 nvidia 的卡"，对不上 gres.conf，报 Invalid GRES configured on node

# gres.conf（head + GPU 节点都要有）：设备文件明细
NodeName=rs-nyc2-h100x1-1 Name=gpu File=/dev/nvidia0
```

gres.conf 放 **head + GPU 节点**：slurmctld 用它建立集群 GPU 清单，GPU 节点的 slurmd 用它校验/映射本机设备。**CPU 节点上不要放**，slurmd 会校验不存在的 `/dev/nvidia0` 直接 fatal（**部署时实测**）。

> **`AutoDetect=nvml` 在本集群不可用**：man 页里 `AutoDetect` 列了 `nvml`，但 Ubuntu 的 slurm 包只带 `gpu_generic` / `gpu_nrt` / `gpu_rsmi` 三个插件（**实测** `ls /usr/lib/x86_64-linux-gnu/slurm-wlm/ | grep gpu_`），**没有 `gpu_nvml`**。想用 NVML 自动探测要源码编译。所以本集群显式写 `File=`。

### 作业运行时：调度 → 环境变量 → 设备隔离

```bash
srun -p gpu --gpus=1 ./train.py     # 旧短参数 --gpu= 在 23.11 已移除
```

**实测** `srun --gpu=1` 报：`option '--gpu=1' is ambiguous; possibilities: '--gpu-bind' '--gpu-freq' '--gpus' '--gpus-per-node' ...`。

1. **调度**：slurmctld 只把作业排到有空闲 GPU 的节点；
2. **选卡**：slurmd 给作业设 `CUDA_VISIBLE_DEVICES`（**实测**：`--gpus=1` 作业里是 `0`；不申请 GPU 的作业里是**空**）；
3. **记账**：GPU 占用作为 `gres/gpu` TRES 计入作业记录，`sacct` 可统计；
4. **设备隔离——靠 `ConstrainDevices=yes`**：

   **实测**：不申请 GPU 的作业（`srun -p gpu -N1 nvidia-smi -L`）→ `No devices found.`；`--gpus=1` → 看到 1 块 H100。
   **机制（按文档）**：cgroup v2 的 device controller——slurmd 按 GRES 分配 + gres.conf 的 `File=` 映射，把设备白名单写进作业 cgroup（v2 上由 cgroup 的 eBPF 程序在 `open()` 时强制），白名单外的 `/dev/nvidia*` 打开即 `EPERM`，NVML/CUDA 初始化拿不到设备。
   **为什么"看不到卡"能证明是 cgroup 而不是环境变量**：`nvidia-smi` 走 NVML 枚举，**不认 `CUDA_VISIBLE_DEVICES`**。**实测**：在 `--gpus=1` 的作业里，把变量改成 `7` 或清空，`nvidia-smi -L` 依然列出 `GPU 0: NVIDIA H100 80GB HBM3`。所以"不申请 GPU 就看不到卡"是 cgroup 设备白名单拦的，不是环境变量的君子协定。
   **⚠️ 边界：管不到 docker 容器**。docker 守护进程在作业 cgroup 之外，**实测**：未申请 GPU 的作业里，宿主机 `nvidia-smi -L` 报 `No devices found.`，而同一作业里 `docker run --rm --gpus all nvidia/cuda:12.6.3-base-ubuntu22.04 nvidia-smi -L` 能看到 `GPU 0: NVIDIA H100 80GB HBM3`。所以这层隔离只保护宿主机进程；容器路线下，"能用 docker 的人就能用任何卡"。要堵住：限制谁能用 docker，或改走 apptainer（容器进程在作业 cgroup 内，设备约束对它生效——**按文档推断，未实测**）。
   `File=` 仍然必须写（gpu 类型的 GRES 要它来对应设备文件；设备隔离依赖这个对应关系是合理推断）。

### 验证

```bash
scontrol show node rs-nyc2-h100x1-1     # Gres=gpu:1；有作业时 AllocTRES 含 gres/gpu:1
```

一句话：GRES 走"申报 → 调度 → 选卡"链路，`gres.conf` 申报有哪些卡，`Gres=` 绑到节点，`--gpus=N` 申请；真正的"隔离"还要靠 `ConstrainDevices`。

[↑ 返回目录](#top)

## 5. 作业怎么跑：容器 vs host <a id="s5"></a>

**结论：GPU 业务用"瘦 host + 容器"。** host 只放 NVIDIA 驱动、容器运行时、NFS 挂载；一切会变的（PyTorch/cuDNN/CUDA runtime/依赖）进镜像，不要往 host 装 ML 框架。

为什么：ML 环境变化太快（不同项目要不同 PyTorch+CUDA+cuDNN+flash-attn 组合，host 不可能同时满足）；环境固化在镜像里可复现、可移植；职责分离——Slurm 管"分哪块卡、给多少核/内存"，容器管"作业环境"。

| 层 | 放什么 |
|---|---|
| Host | NVIDIA 驱动、docker + nvidia-container-toolkit、NFS |
| 镜像 | 框架 / CUDA runtime / 依赖 |
| NFS | 数据集、模型权重、作业日志，全集群共享 |
| Slurm | 调度、GPU 分配、CPU/内存限额、记账 |

驱动永远在 host（往容器里装驱动是常见错误）；容器启动时由 toolkit 注入 `/dev/nvidia*` 和 host 驱动库。

> 说明：基础手册 `basic-3-8vcpu-3-h100.md` 第 4 节为了先把 Slurm 链路跑通，在节点上装了 PyTorch（便于直接 `srun python`）。这与"瘦 host"不矛盾——那是验证链路用的；真实负载按本节建议进镜像。

### 两条运行时路线 <a id="s5-runtime"></a>

| 路线 | 方式 | 特点 |
|---|---|---|
| **docker**（本集群当前路线） | sbatch 脚本里 `docker run` | 直观、DO AI/ML 镜像预装；docker 守护进程是 rootful 且**在作业 cgroup 之外** |
| apptainer（singularity） | 脚本里直接 `apptainer exec` | HPC 标准，rootless、无守护进程，容器进程就在作业 cgroup 内，所以 `--mem` 等限制应当对它生效（**按文档推断，未实测**） |

> **更正两个常见说法**：① apptainer **不是** Slurm"原生"，只是脚本里直接调用的普通命令；② `srun --container-image` **不是** Slurm 原生选项，它来自 NVIDIA 的 **pyxis/enroot** 插件。**实测** `srun --help` 里只有 `--container`（Path to OCI container bundle）和 `--container-id`：那是 Slurm 21.08 起的**原生 OCI bundle** 支持，需要 `oci.conf` + runc/crun 等运行时，本集群没有 `/etc/slurm/oci.conf`（**实测**），即未配置。

建议：先 docker 起步；将来多用户/多节点再迁 apptainer。

### Docker 29 的 GPU 支持 <a id="s5-docker29"></a>

Docker 29+ 内置 `--gpus`，装了 nvidia-container-toolkit 即可，**不需要** `nvidia-ctk runtime configure` 注册。**实测**（rs-nyc2-h100x1-1）：`docker info` 的 Runtimes 里只有 `io.containerd.runc.v2 runc`、Default Runtime 是 `runc`、`/etc/docker/daemon.json` 不存在，但 `docker run --gpus all` 直接可用——这是正常形态，**不是缺配置**（旧版 docker <29 才需要注册）。GPU 节点上驱动 580.196.07、CUDA 13.1（nvcc）、docker 29.1.3、toolkit 1.20.1 均由 AI/ML 镜像预装（**实测**）；CPU 节点是 `docker.io` 29.1.3，无 GPU，不需要 nvidia runtime。

### 作业里的 docker 权限：head 解析组 <a id="s5-groups"></a>

**现象**：普通用户 ssh 登录后属于 `docker` 组、`docker run` 正常；但**经 Slurm 起的作业**里 `id` 若只有用户自己的主组，`docker run` 会报 `permission denied while trying to connect to the docker API at unix:///var/run/docker.sock`。

**根因**：23.11 默认由 **slurmctld（head）查好用户名和扩展 gids 再随作业下发**，而不是在各节点上本地解析（man：`LaunchParameters=disable_send_gids` 关闭此行为；**实测** `man slurm.conf` 里有该参数）。head 上没有 docker 组（**实测**：head 上 `getent group docker` 为空，docker 只装在计算节点），所以作业里自然没有。

**解决**：slurm.conf 加 `LaunchParameters=disable_send_gids`（`scontrol reconfigure` 即可，不用重启服务）。之后各节点本地解析，作业里带**该节点自己的** docker 组。**实测**：各节点 docker 组 GID 不一致——CPU 节点是 `114`、GPU 节点是 `112`，head 没有——也无所谓；rshue 经 `srun` 在 CPU 节点和 GPU 节点上的 `id -nG` 都含 `docker`。也**不需要**给 head 加 docker 组。

> 诚实说明：加这个参数**之前**的报错现象，是在此前另一个集群上排错时观察到的；本集群从一开始就设了 `disable_send_gids`，所以"修复前"的报错没有在本集群复现（要复现得临时去掉该参数，不值得动线上配置）。上面"修复后"的部分在本集群是**实测**。

**取舍**：关掉 send_gids 后，组信息改为每个节点自己查（man 说默认下发是为了缓解"大量节点同时启动作业时名字服务压力"）。本集群 6 个计算节点、用户本地建，无影响；上规模或接 LDAP 时要重新评估。前提不变：提交用户在所有节点存在，且需要的组在各节点本地配好。

### sbatch 提交模板（docker 路线） <a id="s5-template"></a>

```bash
#!/bin/bash
#SBATCH --job-name=train
#SBATCH --partition=gpu
#SBATCH --gpus-per-node=1        # Slurm 分配 1 块 GPU，并设 CUDA_VISIBLE_DEVICES
#SBATCH --cpus-per-task=16
#SBATCH --mem=200G               # 容器内存不受它约束，要留余量
#SBATCH --time=12:00:00
#SBATCH --output=/mnt/rs-nyc2-slurm/rshue/jobs/train_%j.log

# --gpus "device=$CUDA_VISIBLE_DEVICES"：把 Slurm 分的那块卡显式传给 docker；
# --ipc=host：PyTorch DataLoader 共享内存需要；数据放 NFS，容器内挂 /data。
# ⚠️ 注释不能写在行尾的 "\" 后面：反斜杠后跟空格+注释会让续行失效，命令在这一行就结束了。
# 后台起容器 + wait + 收到 TERM 时 docker stop：保证 scancel 后容器被清掉（见"Slurm 管不到什么"）。
trap 'docker stop -t 5 train-$SLURM_JOB_ID' TERM
docker run --rm --name train-$SLURM_JOB_ID \
  --gpus "device=$CUDA_VISIBLE_DEVICES" \
  --ipc=host \
  -v /mnt/rs-nyc2-slurm:/data \
  yourtrain:latest train.py --data /data/mydataset &
wait
```

**验证范围**：模板里的各个做法分别实测过——`--gpus device=$CUDA_VISIBLE_DEVICES`（部署时，GPU 节点作业内 docker 见 H100）、`trap` + 后台 + `wait` 清容器（今天，见下）、`disable_send_gids` 下作业内 docker 可用（今天）。整份模板含占位镜像 `yourtrain:latest`，**没有原样运行**。注意：`srun cmd args` 不经 shell，`$VAR` 不展开，要变量展开就包一层 `sh -c '...'`；sbatch 脚本里天然有 shell，不受影响。

### 两步走 <a id="s5-twostep"></a>

1. **先直接跑 host 验证 Slurm 链路**：`srun -p gpu --gpus=1 nvidia-smi` + 几行小 Python，把调度跑通（本集群已通过）；
2. **真实负载再容器化**。

### CPU 业务要不要容器：判据是"环境复杂度"，不是 CPU vs GPU <a id="s5-cpu"></a>

| 场景 | 推荐 |
|---|---|
| Python/数据管道、依赖版本敏感、多作业共享一套环境 | 容器——与 GPU 路线统一，一份模板两边通用 |
| 编译好的静态二进制（MPI/OpenMP）、要调 hugepage/RDMA/高性能 IO | 裸 host——传统答案是模块系统（Spack/Lmod）；容器反添 NFS+overlayfs 开销 |
| 单用户、种类少、环境稳定 | 裸 host + NFS 上的 conda/venv 最省事 |

一句话：GPU 默认容器；CPU 看业务——环境会变的用容器，环境固定的裸 host 不亏。CPU 节点已装 docker.io 并自启（**实测** `enabled`）。

### docker 路线下 Slurm 管不到什么 <a id="s5-limits"></a>

**作业脚本里直接跑进程，Slurm 管得住；经 `docker run` 起的容器，基本管不住**——容器由 docker 守护进程（root，在作业 cgroup 之外）创建，不是作业进程的子进程，作业 cgroup 上的限制到不了它。

**实测**（2026-11-15，rs-nyc2-8vcpu-1，rshue 提交，镜像 `python:3.12-alpine`；每组对照在同样的资源申请下做）：

| 资源 | 宿主机进程（作业直接跑） | docker 容器（作业里 `docker run`） |
|---|---|---|
| 内存（`--mem=1G`，进程占内存并逐页写入） | ✅ 占 2G 被 OOM 杀（`host-exit=137`，Slurm 报 `oom_kill`，状态 `OUT_OF_MEMORY`） | ❌ 占 3G 正常结束（`alloc+touch 3G ok`，作业 `COMPLETED`） |
| CPU（`-c1`，4 个忙循环跑 8 秒，用 CPU 秒数除以墙钟秒数） | ✅ `cpu=8.0s / real=8.0s` ≈ **100%** | ❌ `cpu=32.0s / real=8.1s` ≈ **396%** |
| GPU（未申请 GPU） | ✅ `No devices found.`（见第 4 节） | ❌ `docker run --gpus all` 仍见 H100（见第 4 节） |
| 作业取消（`scancel`） | ✅ 作业进程随 cgroup 清理 | ⚠️ **容器残留**，见下 |

结论：**docker 路线下，`--mem` / `-c` / `--gpus` 对容器只是"记账"，不是"强制"**。超限的后果是节点级 OOM、抢别人的核、抢别人的卡，而不是只杀自己。这在单用户测试集群无所谓；多用户共用前要么限制谁能用 docker（docker 组 ≈ root），要么迁 apptainer（按文档推断可管住，未实测）。

Slurm 在 docker 路线下仍管：作业能否启动、排队顺序、落到哪个节点、会计里的**申请量**（不是容器实际用量）。

#### ⚠️ 作业被取消后容器会残留（实测）

`sbatch` 脚本里前台 `docker run --rm --name resid-$SLURM_JOB_ID python:3.12-alpine sleep 600`：作业运行时容器在；`scancel` 后作业显示 `CANCELLED`，**45 秒后容器仍在运行**（`docker ps` 里还有 `resid-<jobid>`，测完手动 `docker rm -f` 清掉；机制未深究）。残留的容器会继续占内存/CPU，GPU 容器还会一直占着卡。

**补救写法（已实测）**：后台起容器 + `wait` + 收到 TERM 时 `docker stop`；`scancel` 后 20 秒内容器已被清掉（`docker ps` 为空）：

```bash
trap 'docker stop -t 5 train-$SLURM_JOB_ID' TERM
docker run --rm --name train-$SLURM_JOB_ID --gpus "device=$CUDA_VISIBLE_DEVICES" yourtrain:latest train.py &
wait
```

要点：容器必须 `&` 放后台、脚本 `wait`——bash 在前台命令跑完之前不执行 trap；`--name` 带上 `$SLURM_JOB_ID` 才好精确 stop。只覆盖 `scancel` / 超时被 TERM 的情形；节点崩溃、`kill -9` 等仍可能残留，所以也要定期查 `docker ps` 里的孤儿容器。

#### 其他注意项（**按文档**）

- **镜像每节点各拉一份**：`/var/lib/docker` 必须放本地盘（别挂 NFS）；多节点共享镜像要么各自 pull，要么一节点 `docker save` 放 NFS、其他节点 `docker load`。

[↑ 返回目录](#top)

## 6. NFS：共享盘与 root squash <a id="s6"></a>

用 DO 托管 NFS（同 VPC，服务端不用自建）。作业脚本、数据、日志都放共享盘——家目录各节点独立，放家目录会"提交成功但 compute 找不到文件"。

### root squash：只"欺负" root

**root squash 只针对 UID 0 这一个身份，普通用户的 UID 原样透传。** 服务端按 export 策略映射 UID（**实测**，2026-11-15）：

| 请求方 UID | 服务端映射 | 实测结果 |
|---|---|---|
| 0（root） | → `nobody`（65534） | root 建的文件属主 `uid=65534`（`nobody`）；`chown 1001` 报 `Operation not permitted`，属主不变 |
| 1001（rshue） | 原样保留 | rshue 建的文件 `uid=1001`，在另一节点（rs-nyc2-h100x1-2）上显示属主 `rshue` |

本 NFS 没有启用 `all_squash`（否则 rshue 的文件也会是 nobody）。

**为什么只针对 root（机制，按文档）**：root 的特权来自**本机内核**——本地盘上 root 无视权限，是本机 VFS 层给 `CAP_SYS_ADMIN` 的 DAC 豁免。NFS 服务器是另一个操作系统，网络上来的"我是 UID 0"只是进程的**声明**，没有内核背书；普通用户本来就没有内核豁免，权限完全由 mode bits 决定，没有特权可剥夺，自然不用 squash。**squash 针对的是"特权声明"，不是"用户"。**

**安全意义**：没有 root squash，任何一台客户端被攻破拿到 root，就能 chown 任意文件、读所有 600 私密文件、删光数据——一台机器失守 = 整个共享存储失守。多租户托管服务必须开启；自建 NFS 的 `/etc/exports` 默认也是 `root_squash`。

### 对集群的实际影响

- 共享盘根目录是 777（**实测** `drwxrwxrwx`），**多用户模式是"每用户以自己的身份登录后自建顶级目录"**（自建即拥有）；管理员 root 代建反而属主是 nobody；
- 连带效果：**实测** rshue 的 `600` 文件，从另一节点以 root 读报 `Permission denied`——NFS 上这反而是隐私的好保障。注意 mode bits 仍然起作用：rshue 目录是 `775`，root（nobody 身份）能列出它；要连 root 也看不了得设 `700`（按 mode bits 推断，未单独测）；
- 前提是各节点同名用户 **UID 一致**，属主才能跨节点正确识别。

[↑ 返回目录](#top)

## 7. 会计库 <a id="s7"></a>

### 数据链路与放置

```
slurmd → slurmctld → slurmdbd ──(localhost)──▶ MariaDB（head，库 slurm_acct_db）
```

- 数据库放 head、同机 localhost：它只有 slurmdbd 一个消费者，会计写入是低频小数据，小集群这是标准姿势；`'slurm'@'localhost'` 只允许本地连接，3306 不暴露到 VPC；
- 超大集群才考虑独立 DB 服务器，主要为**磁盘可靠性和备份**，不是性能；
- 数据在 head 本地盘 `/var/lib/mysql`，不在 NFS——head 磁盘坏了历史就丢；生产环境定期 `mysqldump`；
- 不启用会计，集群照常跑，只是 `sacct`/`sreport` 没历史（**按文档**）；
- "接线"在 slurm.conf：`AccountingStorageType=accounting_storage/slurmdbd` + `Host/Port`（端口与 slurmdbd.conf 的 `DbdPort` 一致）。不配这几行，slurmctld 根本不连库，`sacct` 空空如也，集群照常跑，不容易发现。
- **表名带集群名前缀**（**实测**）：`rs-nyc2-hpc_job_table`、`rs-nyc2-hpc_step_table`，不是旧版的 `job`/`step`。直接 SQL 前先 `SHOW TABLES FROM slurm_acct_db`。

### ⚠️ 用户不会自动登记

**实测**（2026-11-15）：

- `sacct -X -u rshue` **有**记录，`User=rshue`，但 `Account` 为**空**；
- `sacctmgr list users` 里**只有 root**（`root|root`），`sacctmgr list assoc` 只有 root 的两条关联，rshue 没有；
- 集群 `AccountingStorageEnforce = none`。

所以：**作业历史会按进程 UID 记录，但 slurmdbd 不会为用户自动建用户/账户/关联。** "无账户的作业"照常能提交、能跑、能 `sacct -u rshue` 查到。需要手动用 `sacctmgr` 建账户和关联的场景，是你要**做配额、公平份额或强制准入**时：

```bash
sacctmgr add account proj-ai
sacctmgr add user rshue account=proj-ai            # 建用户并挂到账户（建立 association）
sacctmgr mod user rshue set MaxTRESPerJob=gpu=1    # 单作业最多 1 卡（限额挂在关联上）
# 要让"没关联就不能提交"生效，还要在 slurm.conf 设 AccountingStorageEnforce=associations
```

（以上 `sacctmgr` 语法**按文档**，未在本集群执行。）没有这些配置时所有用户平等排队（FIFO + backfill），小集群够用。

查询用：`sacct -u rshue`、`sacctmgr list users`、`sacctmgr list assoc`。`sacct` 写库有延迟（**部署时实测**：刚跑完立刻查为空，20 秒内出现）。

[↑ 返回目录](#top)

## 8. 改配置：先分发、再通知 <a id="s8"></a>

**`scontrol reconfigure` 不分发配置文件**——它是 slurmctld 通知每个 slurmd"重读你**本机**的配置"。23.11 经典布局下 slurmd 读本机 `/etc/slurm/slurm.conf`（没有 `common.conf`、不是配置下发），所以顺序是：

```
改 slurm.conf（编辑一份）→ scp 到所有节点（新+老）→ head 上 scontrol reconfigure
```

- slurmctld 重读本机文件（节点表/分区立即生效），再通知各 slurmd 重读；
- Slurm 会比对各守护进程的配置哈希，某节点还拿着旧文件会告警"配置不一致"——这也是要分发到所有机器的原因之一；
- 本集群规模 scp 即可，大集群用 ansible/puppet。

| 变更 | 生效方式 |
|---|---|
| 加/删节点、分区、绝大多数参数 | `scontrol reconfigure` |
| man 页标注需重启的参数（如 `SelectType`） | `systemctl restart slurmctld` |
| 重启 slurmd | **实测不会杀作业**：`sbatch` 一个 `sleep 120` 后 `systemctl restart slurmd`，重启前后作业都是 `RUNNING`、进程 pid 不变、slurmd 恢复 `active` |

> **更正**：旧说法"重启 slurmd 会杀掉在跑的作业"在 23.11.4 上不成立——作业进程由 slurmstepd 管，不随 slurmd 重启。但重启期间节点会短暂不响应，生产上仍应避开高峰、一次别重启太多台。

[↑ 返回目录](#top)

## 9. 用户视角：登录与提交 <a id="s9"></a>

**谁能提交**：任何系统用户都行，没有 Slurm 专用账号。分清三个"用户"：

| 用户 | 是谁 | 干什么 |
|---|---|---|
| 提交用户 | 运行 `sbatch`/`srun` 的人 | 任何系统用户 |
| `slurm`（`SlurmUser`） | 安装包创建的系统用户 | slurmctld/slurmdbd 的运行身份，**不是**登录/提交账号 |
| `root` | 管理员 ssh 进节点的人 | 直接提交可行（测试期的作业多数是 root 提交的）；生产别用 root 跑作业 |

**真正的约束：提交用户必须在所有节点存在且同名同 UID**——作业调度到 compute 后 slurmd 要 `setuid` 成提交者，解析不到 UID 作业直接失败（**按文档**）。**密码不需要**：登录走 SSH 密钥，Slurm 只认进程 UID；compute 上 slurmd 只查 `/etc/passwd`，连 `/etc/shadow` 都用不到。建用户命令见 `basic-3-8vcpu-3-h100.md` 第 6 节。

### 日常动线

```bash
# 1. 登录：只登 head（"前台"；compute 是"机房"，人不进去）
ssh rshue@<head 公网 IP>
sinfo; squeue                         # squeue 默认只显示自己的作业

# 2. 写脚本：必须放 NFS（compute 要读得到脚本、写得出日志）
mkdir -p /mnt/rs-nyc2-slurm/rshue/jobs && vi /mnt/rs-nyc2-slurm/rshue/jobs/train.sh
#   模板见第 5 节；host 直跑的话 sbatch 头同上，正文换成 python train.py

# 3. 提交：资源不够自动排队，backfill 补排，用户不用管
sbatch /mnt/rs-nyc2-slurm/rshue/jobs/train.sh      # → Submitted batch job 42

# 4. 监控
squeue                                # ST=R 在跑 / PD 排队；NODELIST 看在哪台
tail -f /mnt/rs-nyc2-slurm/rshue/jobs/train_42.log # 日志在 NFS 上，head 直接看

# 5. 结束 / 取消 / 查账
scancel 42
sacct -j 42                           # 状态、核/内存/GPU、耗时（写库有延迟）
```

### 体验要点

| 维度 | 体验 |
|---|---|
| 登录点 | 只有 head 一个入口 |
| 工作目录 | 一切在 `/mnt/rs-nyc2-slurm/` 下，7 台通用 |
| GPU 排队 | 3 台 GPU 节点各 1 张 H100 → 同一时刻最多 3 个单卡 GPU 作业，其余自动排队 |
| 运行环境 | 节点上不装 ML 框架（真实负载），镜像 + `docker run`（作业里 docker 组见第 5 节） |
| 默认内存 | 不写 `--mem` 时按核分配：cpu 分区 1800M/核、gpu 分区 11500M/核（`DefMemPerCPU`，**实测**：`sacct` 里 `AllocTRES` 单核作业分别是 `mem=1800M` 和 `mem=11500M`）；大作业仍应显式写 `--mem` |

用户世界：一个 ssh 入口 + 一个共享目录 + 几个命令（sinfo / sbatch / squeue / scancel / sacct）。

[↑ 返回目录](#top)

## 10. 版本差异：23.11 与旧教程 <a id="s10"></a>

版本号是 **YY.MM.patch**（`23.11.4` = 2023 年 11 月大版本的第 4 次维护修订）。本集群用 **23.11.4**（Ubuntu 24.04 apt 源）。网上很多教程对应更早的版本，下表是对着本集群 man 页、`scontrol show config` 和实际行为核对出的差异（**man 页项均为 2026-11-15 实测**）：

| 项目 | 旧教程常见说法 | 23.11 实际情况 |
|---|---|---|
| `common.conf` | "23.11 新引入，slurmd 不再读 slurm.conf" | **不存在**：`slurm.conf` man 里提到 0 次，man5 里没有 `common.conf` 页；slurm.conf 必须在每台节点 |
| cgroup v1 | "23.11 移除" | 仍支持：`man cgroup.conf` 里 `cgroup/v1` 出现 3 次（`cgroup/v2` 5 次） |
| 调度器参数 | `SlurmSchedPlug=sched/backfill` | 改名 **`SchedulerType`**（man 有 `SchedulerType`，无 `SlurmSchedPlug`） |
| `CryptoType` | slurm.conf / slurmdbd.conf 里写 `crypto/munge` | **已无此参数**：`scontrol show config` 和两个 man 页都没有；写进去 slurmdbd 日志报 `unrecognized key: CryptoType`（**部署时实测**） |
| `FastSchedule` / `backfill_slots` | 旧教程常见 | 已废弃/移除（`scontrol show config` 里没有） |
| slurmdbd.conf | `SlurmdbdPort=`、`StateSaveLocation=` | **`DbdPort=`**；man 里没有 `SlurmdbdPort` 和 `StateSaveLocation`（写了日志报 unrecognized key） |
| GPU 申请 | `srun --gpu=1` | 短参数 `--gpu` 已移除 → `--gpus=1`（**实测**报 ambiguous；sbatch 的 `--gpus-per-node` 不变） |
| GRES 命名 | `GresTypes=nvidia`、`gpu:nvidia:1` | 类型名是 **`gpu`**；`Gres=` 第二字段是型号不是厂商 |
| gres.conf 位置 | "只放 head" | **head + GPU 节点**；放 CPU 节点会 fatal（**部署时实测**） |
| NodeName 写法 | 随意用 `rs-nyc2-8vcpu-[1-3]` | slurmd 不认 hostlist，fatal `Unable to determine this slurmd's NodeName`；写显式节点名（**部署时实测**） |
| PMIx | "包已内置" | 运行时库 **`libpmix2t64` 要另装**：Slurm 用 PMIx 作作业步骤的进程管理/启动接口（slurmstepd 内嵌 PMIx server），守护进程是运行时 dlopen 加载的，apt 依赖不跟踪，漏装则报 `can not load PMIx library`（**部署时实测**） |
| spool 目录 | `/var/spool/slurmctld` | `/var/spool` 是 `root` 属主 `755`，slurm 用户无权在其下建目录 → 用包预建的 `/var/lib/slurm/*`（**实测**：`slurmctld`、`slurmd`、`slurmdbd`、`checkpoint` 都在，属主 `slurm`） |
| `AutoDetect=nvml` | "23.11 可用" | man 里有，但 **Ubuntu 包里没有 `gpu_nvml` 插件**，不可用（**实测**，见第 4 节） |
| `srun --container-image` | "Slurm 原生" | 来自 pyxis 插件；原生是 `--container`（OCI bundle，**实测** `srun --help`，第 5 节） |
| `squeue -u all` / `sacct -u all` | 旧教程用 `all` 看所有人 | **实测**报 `Invalid user: all` / `Invalid user id: all`；多用户用逗号分隔，或 `sinfo -R` |
| `scontrol purge` | 旧教程里清理作业 | **实测**报 `invalid keyword: purge`，没有这个命令 |

> 以往版本的里程碑（哪个版本引入 `--gpus`、cgroup v2、PMIx 等）旧版笔记里列过一张表，**无法在本集群核实，已删除**。需要时请查官方发布说明。

**升级**：想用新特性只能[源码编译](https://slurm.schedmd.com/download.html)后**全集群一次性升到同一版本**（先停作业，按 head → compute 顺序替换，`systemctl restart` 后验证）。发行版 apt 的 Slurm 通常落后上游，够用就好，追新走源码。

[↑ 返回目录](#top)

## 11. 本集群与"理想状态"的差距 <a id="s11"></a>

下表是 nyc2 集群当前状态与"理想状态"的差距。部署层面的待办（数据库密码、会计库备份、共用 SSH 密钥等）见 `basic-3-8vcpu-3-h100.md` 第 7 节。

| # | 项 | 当前状态 | 影响 / 建议 |
|---|---|---|---|
| 1 | ✅ GPU 设备隔离 | `ConstrainDevices=yes`（**实测**生效） | 不申请 GPU 的宿主机作业 `No devices found`；**管不到 docker 容器**（实测）；容器侧需限制 docker 使用者或迁 apptainer |
| 2 | ✅ 默认内存 | `DefMemPerCPU`：全局 1800、gpu 分区 11500（**实测**） | 不写 `--mem` 时按核分配 |
| 3 | ✅ 作业里的 docker 组 | `LaunchParameters=disable_send_gids`（**实测**） | 不需要统一各节点 GID，也不需要给 head 加 docker 组 |
| 4 | ✅ 无废弃参数 | slurm.conf 里没有 `CryptoType` 等 | — |
| 5 | ⚠️ 会计无 association | `AccountingStorageEnforce=none`，rshue 无关联、作业无 Account（**实测**） | 无法做配额/公平份额；多人共用前再用 `sacctmgr` 建账户并设 Enforce |
| 7 | ✅ 计算节点有客户端命令 | 6 台计算节点已装 `slurm-client`（**实测**：`which srun sbatch scontrol squeue` 都在；`rshue` 在计算节点上 `scontrol ping` 返回 `Slurmctld(primary) at rs-nyc2-0 is UP`） | sbatch 脚本里可以直接用 `srun` / `scontrol`；见第 1 节 |
| 6 | ⚠️ docker 不受 Slurm 限制 | 内存 / CPU / GPU 对容器均不强制，`scancel` 后容器残留（**实测**） | 限制谁能用 docker，或迁 apptainer；脚本里用 `trap` + `docker stop` 兜底 |

[↑ 返回目录](#top)

## 验证记录（2026-11-15） <a id="log"></a>

本次对全文逐条核对，**所有"实测"结论都在 nyc2 集群上重做了一遍**（集群 `rs-nyc2-hpc`，Slurm 23.11.4）。结果：

| 项 | 结论 |
|---|---|
| MUNGE | key 128 字节，aes128 / sha256，TTL 300，`--max-ttl` 默认 3600，`/etc/munge/` 只有 `munge.key` |
| cgroup | `-c2` → cpuset `0-1`；`--mem=1G` → 叶子 `memory.max=max`、上一层 `step_batch/user` 为 `1073741824`；路径 `/system.slice/<节点>_slurmstepd.scope/job_<id>/step_batch/user/task_0`；超限宿主机进程 exit 137、`OUT_OF_MEMORY` |
| man 页默认值 | `ConstrainCores`、`ConstrainRAMSpace`、`ConstrainDevices` 默认均 `no` |
| GRES | 无 `gpu_nvml` 插件；`--gpu=1` ambiguous；申请 GPU 时 `CUDA_VISIBLE_DEVICES=0`，不申请时为空；`nvidia-smi` 不认该变量（改成 7 或清空仍列 GPU 0） |
| 设备隔离 | 不申请 GPU → `No devices found.`；`--gpus=1` → 1 块 H100；同作业里 `docker --gpus all` 仍见 H100 |
| Docker | 29.1.3；Runtimes 仅 runc、无 `daemon.json`，`--gpus all` 直接可用；驱动 580.196.07、CUDA 13.1、toolkit 1.20.1 |
| docker 组 | CPU 节点 GID 114、GPU 节点 112、head 无；rshue 经 `srun` 在 CPU / GPU 节点 `id -nG` 均含 `docker` |
| docker 限制 | 内存：宿主机占 2G 被杀、容器占 3G 无事；CPU：100% 对 396%；`scancel` 后容器 45 秒仍在；`trap` + `wait` 20 秒内清掉 |
| NFS root squash | root 建文件属主 65534，`chown` 被拒；rshue 的 uid 1001 透传，跨节点属主一致；600 文件 root 读被拒；根目录 777 |
| 会计 | 用户表只有 root，关联只有 root；rshue 的作业 Account 为空；`AccountingStorageEnforce=none`；表名带集群前缀 |
| 重启 slurmd | 作业仍 `RUNNING`，pid 不变 |
| 计算节点客户端命令 | 补装前：计算节点上 `scontrol`、`srun` 等均不存在（`which` 无输出），sbatch 脚本调用 `scontrol` 报 `command not found`；补装 `slurm-client` 后 6 台都有 `srun/sbatch/scontrol/squeue`，版本 `slurm-wlm 23.11.4`，slurmd 仍 `active`；`rshue` 在计算节点上 `scontrol ping` 为 UP、`sinfo` 看到 cpu 3 + gpu 3 个 idle，无需额外配置 |
| 版本差异 | man 页逐项核对（`common.conf`、`SchedulerType`、`CryptoType`、`DbdPort`、cgroup v1 等）；`squeue/sacct -u all` 报错、`scontrol purge` 不存在；`srun` 只有 `--container` / `--container-id`，无 `oci.conf` |

**没有在本集群重做、保持原标记的**：docker 加 `disable_send_gids` 之前的报错现象（第 5 节说明）、apptainer 的约束效果（按文档推断）、`sacctmgr add/mod` 语法（按文档）、GPU 显存/算力不归 cgroup（按文档）、PMIx 漏装的报错和几处 fatal 报错（部署时实测，不便为复测而破坏线上配置）。

**旧版笔记里被推翻或修正的说法**（这些修正在本次重测中仍然成立）：

| 旧说法 | 实测结论 |
|---|---|
| `munged.conf` 的 `ticket_lifetime` 控制票据有效期 | 无此文件/参数；TTL 用 `munge -n \| unmunge` 查（300），上限 `--max-ttl`（3600） |
| GRES 让作业"只能看到分给它的那块卡" | 靠 `ConstrainDevices=yes`；默认 `no`，不开则不申请 GPU 的作业也能看到卡 |
| `AutoDetect=nvml` 23.11 可用 | Ubuntu 包无 `gpu_nvml` 插件 |
| 会计库在首次提交作业时自动登记用户 | 不会；users 表只有 root，rshue 无 association（作业记录有，Account 为空） |
| 重启 slurmd 会杀在跑的作业 | 不会 |
| 验证 cgroup：读 `/proc/$pid/cgroup` 路径下的 `memory.max` | 叶子里是 `max`，限额在上一层 `step_batch/user` |
| `ConstrainCores=no` 时"只限 CPU 时间片（2 核=200%）" | 无依据，已删；man 只说 yes 时用 cpuset 限制核 |
| apptainer + `sbatch --container-image` 是 Slurm 原生 | 不是；原生是 `--container`（OCI bundle），`--container-image` 属 pyxis |
| sbatch 模板 `docker run ... \ # 注释` | 续行失效，已改 |
| 作业里缺 docker 组是"权限问题"、要用 `sg docker` | 根因是 head 解析组后下发；`disable_send_gids` 解决，模板无需 `sg` |
| 版本里程碑表（17.11~25.11） | 无法核实，已删 |

**确认无误的**：key 1024 bit、TTL 300、`--gpu=` 报 ambiguous、`ConstrainCores`/`ConstrainRAMSpace` 的 cpuset/memory.max 生效、root squash（root→nobody、chown 被拒、1001 透传）、docker 29 `--gpus` 无需注册 runtime、cgroup v1 在 man 页中仍列出、`sacct` 写库有延迟。

[↑ 返回目录](#top)
