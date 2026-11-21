# project10：AMD 节点 2 张 GPU 的 AllReduce（NUMA 对齐） <a id="top"></a>

<!-- toc:start -->
**目录**

- [1. 文件](#s1)
- [2. 快速开始](#s2)
- [3. NUMA 对齐是怎么做到的](#s3)
- [4. 作业脚本要点](#s4)
- [5. 运行结果](#s5)
- [6. 同时运行多个作业，与 GPU 编号](#s6)
  - [6.1 每个作业分到哪几张物理卡（实测，作业 152–155）](#s7)
  - [6.2 程序看到的 GPU 编号，都是相对本作业的](#s8)
- [7. 已验证与未验证](#s9)
- [8. 修改与同步](#s10)
<!-- toc:end -->

在自建 Slurm 集群 `rs-hpc` 的 AMD 节点（8×MI300X，2 个 NUMA）上，用 2 个进程、2 张 GPU 做 PyTorch `all_reduce`（RCCL），并保证 **GPU、CPU 核、内存在同一个 NUMA**。脚本和日志放在共享存储 `/mnt/ds`，用 root 运行。参照 [project2](basic-project2.md)（多节点 H100 的 all_reduce），这里只保留最小的内容：一个程序、一个作业脚本。

- **状态**：2026-11-15 运行成功，作业 142、146 都 `COMPLETED`，`check` 全是 `OK`，NUMA 对齐检查 `OK`，结果见第 5 节；同时运行多个作业和 GPU 编号见第 6 节。
- **相关文档**：cgroup 基础见 [cgroup-concepts.md](cgroup-concepts.md)；Slurm 怎么做 NUMA 对齐的原理见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 4 章；集群与 PyTorch 环境见 [medium-heterogeneous.md](medium-heterogeneous.md)。
- **文件位置**：源文件在 nuc 的 `/home/ubuntu/work/slurm/project10/`，运行副本在共享存储 `/mnt/ds/project10/`（head、AMD 节点都挂载了）。

## 1. 文件 <a id="s1"></a>

| 文件 | 作用 |
|---|---|
| `allreduce.py` | 测试程序：检查 NUMA 对齐，对 1/2/4 GiB 张量做 `all_reduce` 并校验结果、打印带宽 |
| `allreduce.sbatch` | 作业脚本：申请资源、设置 NUMA 对齐选项、用 `srun` 起 2 个进程 |
| `run.sh` | 在 head 上运行：提交 1 个或多个作业，等它们结束，打印状态和日志 |
| `logs/allreduce-<作业号>.out` | 作业日志（两个进程的输出汇在一起） |

[↑ 返回目录](#top)

## 2. 快速开始 <a id="s2"></a>

**在 head 上以 root 运行**（脚本和日志都在共享存储上，head 和 AMD 节点路径相同）。head 是 `rs-atl1-0`，Slurm 的作业都从它提交。

**第 1 步：登录 head**（在 nuc 上执行，用 root 免密登录）：

```bash
ssh root@165.245.131.109            # 登录后提示符形如 root@rs-atl1-0:~#
```

**第 2 步：在 head 上运行脚本**（在哪个目录都行，脚本会自己切到 `/mnt/ds/project10`）：

```bash
bash /mnt/ds/project10/run.sh       # 提交 1 个作业，等它结束，打印状态和日志（约 20 秒）
```

用完 `exit` 退出 head。不想登录进去，可以在 nuc 上一条命令完成（脚本在 head 上执行，输出回到 nuc 的终端）：

```bash
ssh root@165.245.131.109 'bash /mnt/ds/project10/run.sh'
```

`run.sh` 做的事：确保 `logs/` 存在 → `sbatch allreduce.sbatch` → 等作业结束 → `sacct` 看状态（应为 `COMPLETED  0:0`）→ 打印日志。不想等的话，也可以只提交：`sbatch /mnt/ds/project10/allreduce.sbatch`，日志在 `/mnt/ds/project10/logs/allreduce-<作业号>.out`。

改了源文件后，先从 nuc 同步到共享存储并核对 md5（共享存储有约 5 秒的目录缓存，等一下再核对）：

```bash
cd /home/ubuntu/work/slurm/project10
HEAD=root@165.245.131.109
ssh -n $HEAD 'mkdir -p /mnt/ds/project10/logs'
for f in allreduce.py allreduce.sbatch run.sh; do ssh $HEAD "cat > /mnt/ds/project10/$f" < $f; done
sleep 10; md5sum allreduce.* run.sh; ssh -n $HEAD 'md5sum /mnt/ds/project10/allreduce.* /mnt/ds/project10/run.sh'
```

日志里会有两行 PyTorch 的 `UserWarning: Failed to initialize NumPy`：这个环境没装 numpy，程序用不到它，不影响结果。

[↑ 返回目录](#top)

## 3. NUMA 对齐是怎么做到的 <a id="s3"></a>

由 **Slurm** 做对齐，**程序只负责检查**。`allreduce.sbatch` 里有三处：

| 选项 | 位置 | 作用 |
|---|---|---|
| `--sockets-per-node=1` | `#SBATCH` | 作业的核只取自一个 socket（本机一个 socket 就是一个 NUMA） |
| `--gres-flags=enforce-binding` | `#SBATCH` | GPU 必须和分到的核同 socket；凑不齐就排队，不会给一张跨 socket 的卡 |
| `--cpu-bind=cores --mem-bind=local` | `srun` | 每个进程钉在自己的核上；内存分配在进程所在的 NUMA |

这台机器的拓扑：GPU 0–3 在 NUMA 0（核 0–79），GPU 4–7 在 NUMA 1（核 80–159）。`gres.conf` 里每张卡写了 `Cores=`，Slurm 才知道卡和核的对应关系。原理见概念文档第 2、3.7、4 章。

**程序里的检查**（`allreduce.py`）：每个进程各自读三项，要求都落在同一个 NUMA，并且两个进程的 GPU 也在同一个 NUMA：

- GPU 所在 NUMA：用 PyTorch 给出的 PCI 地址读 `/sys/bus/pci/devices/<地址>/numa_node`；
- CPU 核所在 NUMA：`sched_getaffinity` 得到的核，对照 `/sys/devices/system/node/node*/cpulist`；
- 内存绑定：`numactl --show` 的 `membind`。

不对齐就退出码 3，不做测量。

[↑ 返回目录](#top)

## 4. 作业脚本要点 <a id="s4"></a>

- **申请**：`--ntasks=2`（每个进程用 1 张 GPU）、`--gpus=2`、`--cpus-per-task=8`、`--mem=64G`。必须申请 GPU：本集群开了 `ConstrainDevices`，不申请的作业看不到任何 GPU。
- **进程组**：单节点，`MASTER_ADDR=127.0.0.1`，端口 `20000 + 作业号 % 20000`。进程 i 用 GPU i。
- **环境变量**：`NCCL_IB_TC=104`（约定每次都设并写明；本机没有 InfiniBand，实际不起作用）、`NCCL_SOCKET_IFNAME=eth1`。
- **`srun` 里重复写了 `--gpus` 和 `--cpus-per-task`**：不依赖从 `sbatch` 继承。
- **`--kill-on-bad-exit=1`**：任何一个进程非 0 退出，其余进程立刻被终止，不会等 10 分钟超时。

[↑ 返回目录](#top)

## 5. 运行结果 <a id="s5"></a>

作业 146（作业 142 的结果几乎相同）。`NCCL_IB_TC=104`，两张 GPU 为 GPU 0（`83:00.0`）和 GPU 1（`8b:00.0`），都在 NUMA 0：

```
[rank 0] GPU 0 pci=0000:83:00.0 numa=0 | 核 8 个 numa=[0] | 内存 membind=[0] → 对齐
[rank 1] GPU 1 pci=0000:8b:00.0 numa=0 | 核 8 个 numa=[0] | 内存 membind=[0] → 对齐
NUMA 对齐检查：OK（两张 GPU 在同一个 NUMA）；NCCL_IB_TC=104
=== 2 张 GPU all_reduce（torch 2.14.1+rocm7.2，hip 7.2.53211）===
   GiB   avg(s)  algbw(GB/s)  busbw(GB/s)  check
     1    0.023       47.487       47.487  OK
     2    0.045       47.623       47.623  OK
     4    0.090       47.695       47.695  OK
```

2 个进程时 `busbw` 等于 `algbw`（系数 2(N-1)/N = 1）。作业 142 的 `busbw` 为 47.478 / 47.599 / 47.676 GB/s。

[↑ 返回目录](#top)

## 6. 同时运行多个作业，与 GPU 编号 <a id="s6"></a>

节点有 8 张 GPU，可以同时提交 4 个 `allreduce.sbatch`（每个作业 2 张 GPU），4 个作业同时在这台节点上运行，互不重叠。

在 head 上，给 `run.sh` 传个数 4：

```bash
bash /mnt/ds/project10/run.sh 4     # 同时提交 4 个作业，等全部结束，打印每个作业的状态和日志
```

输出里先是 `sacct` 的表（4 个作业的开始时间应几乎相同），然后是每个作业的日志。看每个作业用了哪两张卡，读日志里的 `[rank 0]`、`[rank 1]` 两行（PCI 地址）。

[↑ 返回目录](#top)

### 6.1 每个作业分到哪几张物理卡（实测，作业 152–155） <a id="s7"></a>

4 个作业的开始时间相同（04:07:24），都 `COMPLETED`，`check` 全是 `OK`，NUMA 对齐检查全是 `OK`：

| 作业 | 进程 0 的 PCI | 进程 1 的 PCI | 物理 GPU | NUMA | busbw（1/2/4 GiB，GB/s） |
|---|---|---|---|---|---|
| 152 | `83:00.0` | `8b:00.0` | GPU 0、1 | 0 | 47.33 / 47.47 / 47.53 |
| 154 | `93:00.0` | `9b:00.0` | GPU 2、3 | 0 | 47.48 / 47.70 / 47.78 |
| 153 | `a3:00.0` | `ab:00.0` | GPU 4、5 | 1 | 47.42 / 47.55 / 47.62 |
| 155 | `b3:00.0` | `bb:00.0` | GPU 6、7 | 1 | 47.51 / 47.69 / 47.76 |

- **分配方式**：`--sockets-per-node=1` 加 `--gres-flags=enforce-binding`，Slurm 把两个作业放在 NUMA 0，另外两个放在 NUMA 1，每个作业的核和内存都在对应的 NUMA 上。
- **带宽**：4 个作业同时跑时，`busbw` 和单独跑时（47.5–47.7 GB/s）一样。每个作业用的是自己那两张卡之间的链路，互不抢占。
- **物理 GPU 编号**是我按 PCI 地址对照出来的（GPU 0–3 的总线号 83/8b/93/9b，GPU 4–7 的是 a3/ab/b3/bb，对照表见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 4.2）。

[↑ 返回目录](#top)

### 6.2 程序看到的 GPU 编号，都是相对本作业的 <a id="s8"></a>

另外提交了 4 个同样资源的探针作业（作业 148–151，临时脚本，已删除）打印环境变量和每个 `cuda:N` 的 PCI 地址。4 个作业里，每个进程看到的完全一样：

```
ROCR_VISIBLE_DEVICES=0,1   device_count=2   进程 0 用 cuda:0，进程 1 用 cuda:1
```

而每个作业里的 `cuda:0` 对应的物理卡不同（见 6.1 的表）。原因：cgroup 的设备白名单只放行分给本作业的两张卡，ROCm 运行时只枚举能打开的卡，把它们从 0 开始编号。

| 层面 | 编号含义 |
|---|---|
| 作业内的 `cuda:N`、`ROCR_VISIBLE_DEVICES` | **相对本作业**，从 0 开始 |
| PCI 地址（如 `83:00.0`） | 物理的，不随作业变化 |
| 设备文件（如 `renderD129`） | 物理的，但编号取决于驱动 |
| Slurm 的 `IDX`（`scontrol -d show job`） | Slurm 自己的编号，按 `gres.conf` 里 `File=` 的顺序 |

**`ROCR_VISIBLE_DEVICES` 是谁设置的**：不是 `srun` 命令。`srun`、`sbatch` 只是客户端，把"申请了几张 GPU"告诉 Slurm；作业或 step 在计算节点上启动时，由 Slurm（slurmstepd）按分到的卡生成这个变量，写进进程的环境，再启动你的程序。

- **变量名**由 `gres.conf` 的 `Flags` 决定：本集群 AMD 节点写的是 `Flags=amd_gpu_env`，所以设的是 `ROCR_VISIBLE_DEVICES`（NVIDIA 节点是 `CUDA_VISIBLE_DEVICES`）。
- **值**是相对本作业（或本 step）的编号。同一个作业里用 `--gpus-per-task=1`，每个进程只拿到一张卡，进程里的值是 `0`（见概念文档 1.5.1 的实测）。
- **不经过 `srun` 也有**：另一次测试（作业 135）里，sbatch 脚本本身（没有经过 `srun`）读到的也是 `ROCR_VISIBLE_DEVICES=0,1`。
- **它只是约定，不是隔离**：真正的隔离靠 cgroup 的设备白名单。作业里 `unset` 它或改成别的值，能打开的设备也不会变多（概念文档 3.6.1 的实测表）。

自己看一下（在 head 上执行）：

```bash
srun -p amd --gpus=2 bash -c 'echo "2 张: ROCR_VISIBLE_DEVICES=$ROCR_VISIBLE_DEVICES"' </dev/null
srun -p amd --gpus=1 bash -c 'echo "1 张: ROCR_VISIBLE_DEVICES=$ROCR_VISIBLE_DEVICES"' </dev/null
srun -p amd --ntasks=2 --gpus=2 --gpus-per-task=1 bash -c 'echo "每进程 1 张，进程 $SLURM_PROCID: ROCR_VISIBLE_DEVICES=$ROCR_VISIBLE_DEVICES"' </dev/null
```

预期分别是 `0,1`、`0`、每个进程 `0`。没有验证的一点：进程的父进程是 slurmstepd（可用 `ps -ef` 查看），这是按进程结构推断的。

使用上的建议：

- 代码里只用相对编号，如 `torch.cuda.set_device(rank)`，在任何作业里都对；
- 要知道跑在哪张物理卡上，看 PCI 地址（`allreduce.py` 已经打印），不要看 `cuda:N` 或 `ROCR_VISIBLE_DEVICES`；
- 日志里记物理位置时写 PCI 地址；
- 不要把这两个变量的值当物理编号写进脚本。

同时能跑几个作业取决于资源：每个作业 2 张 GPU、16 个核、64G 内存，8 张卡正好 4 个作业。第 5 个作业会排队（按资源推断，没有实测）。

[↑ 返回目录](#top)

## 7. 已验证与未验证 <a id="s9"></a>

**已验证（2026-11-15）**

| 项 | 结果 |
|---|---|
| 正常运行 | 作业 142、146 `COMPLETED`，`check` 全 `OK` |
| 内存故意绑到对面的 NUMA（`numactl --membind=1`，`--mem-bind=none`） | 两个进程都报"未对齐"，退出码 3，没有带宽数据 |
| 不申请 GPU | 两个进程都报"只看到 0 张 GPU"，退出码 2 |
| 共享存储上的文件 | nuc 和 `/mnt/ds` 上的 md5 一致 |
| 同时提交 4 个作业 | 4 个作业同时运行、都 `COMPLETED`，各用不同的两张卡，NUMA 对齐，带宽与单独运行相同（第 6 节） |

**未验证**

- 这一版**没有对照实验**，不知道 NUMA 错位对带宽的影响。上一版做过（CPU、内存错位时带宽没有可测差异），原始日志和旧文档在 nuc 的 `backup/project10-old-*.tar.gz` 和 `backup/medium-project10.md.*-old.bak` 里。
- 没有查 GPU 之间实际走哪条链路（上一版用 RCCL 日志看过是 XGMI），也没测其他 GPU 组合和更多进程。
- 虚拟机报告的 NUMA 信息是否等于物理机，没有验证。

[↑ 返回目录](#top)

## 8. 修改与同步 <a id="s10"></a>

- 只改 nuc 上的源文件，然后按第 2 节的第 1 步同步到 `/mnt/ds/project10/` 并核对 md5；不要直接改共享存储上的副本。
- 作业日志在 `/mnt/ds/project10/logs/`，取回 nuc（在 nuc 上执行）：`ssh -n $HEAD 'cd /mnt/ds/project10/logs && tar cf - allreduce-*.out' | tar xf - -C /home/ubuntu/work/slurm/project10/logs`，再对两边的 `md5sum` 核对。
- 提交前 `logs/` 目录必须已经存在，否则作业直接失败且没有日志；刚创建的目录要等约 5 秒，计算节点才看得见。
- 共享存储是 rclone 挂载，文件没有可执行位：用 `sbatch 脚本`、`python 程序` 的方式运行，不要直接 `./脚本`。

[↑ 返回目录](#top)
