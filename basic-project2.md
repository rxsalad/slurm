# project2：GPU 节点 PyTorch all_reduce 带宽测试（NCCL） <a id="top"></a>

在自建 Slurm 集群 `rs-nyc2-hpc` 的 GPU 节点上，用 PyTorch `torch.distributed`（NCCL，TCP）测 GPU 张量 `all_reduce` 的耗时与带宽：节点数 1、2、3（每节点 1 张 H100），张量大小 1、2、4 GiB。是 [project1](basic-project1.md)（CPU 节点 / gloo）的 GPU 版，测法、指标、输出格式保持一致，方便对比。在 Host（集群 head，`ssh hpc`，`rshue` 身份）上用 `sbatch` 提交，作业在 GPU 节点上跑。

- **状态**：2026-11-15 运行成功。作业 86 / 87 / 88（N=1 / 2 / 3）全部 `COMPLETED`、`ExitCode=0:0`，`check` 全是 `OK`，结果见[第 7 节](#s7)；已验证与未验证见[第 8 节](#s8)。
- **相关文档**：集群与软件环境见 `basic-3-8vcpu-3-h100.md`；Slurm 原理见 `basic-3-8vcpu-3-h100-concepts.md`；NCCL 的网卡与环境变量见 `basic-concepts.md` 第 1.2 节；sbatch / srun 的概念见其第 3 节；CPU 版见 `basic-project1.md`。
- **文件位置**：源文件在 nuc 的 `/home/ubuntu/work/slurm/project2/`，运行副本在 hpc 的 `/mnt/rs-nyc2-slurm/rshue/project2/`（计算节点只读得到 NFS）。改源文件后必须同步到 hpc、运行产生的日志要取回 nuc，见[第 9 节](#s9)。

## 目录 <a id="toc"></a>

| 节 | 主题 | 一句话 |
|---|---|---|
| [1](#s1) | 文件与调用链 | 三个文件怎么串起来；与 project1 的差异 |
| [2](#s2) | 快速开始 | 拷贝、提交、看结果 |
| [3](#s3) | 测试程序 `allreduce_bench.py` | 它怎么测、怎么算；GPU 计时要注意什么 |
| [4](#s4) | 作业脚本 `allreduce.sbatch` | 资源申请（含 GPU）、`MASTER_ADDR`、NCCL 环境变量、`srun` 选项 |
| [5](#s5) | GPU 相关要点 | 为什么必须申请 GPU、怎么确认拿到了 GPU、怎么确认走的传输层、失败时怎么快速退出 |
| [6](#s6) | 查看作业状态与结果 | 命令与 project1 相同，这里只列 GPU 版的不同点 |
| [7](#s7) | 运行结果 | 作业 86 / 87 / 88 的数据与观察 |
| [8](#s8) | 已验证与未验证 | 哪些确认了，哪些还没有 |
| [9](#s9) | 修改与同步 | 源文件 nuc→hpc 同步；日志 hpc→nuc 取回 |

## 1. 文件与调用链 <a id="s1"></a>

三个文件是一条调用链，与 project1 完全同构：

```
run_all.sh  ──sbatch──▶  allreduce.sbatch  ──srun──▶  allreduce_bench.py
(批量提交)              (一个作业：资源 + 环境)        (在每个节点各跑一份的测试程序)
```

| 文件（`project2/`） | 作用 |
|---|---|
| `run_all.sh` | 依次提交 N=1、2、3 三个作业；作业用 `--dependency=afterany` 串行，不抢带宽 |
| `allreduce.sbatch` | 一个作业：向 Slurm 申请 GPU 节点，算出并导出 `MASTER_ADDR`、`NCCL_*` 等环境变量，用 `srun` 在每个节点各起一个进程 |
| `allreduce_bench.py` | 测试程序：初始化 NCCL，对 1/2/4 GiB 的 GPU 张量做 `all_reduce`，计时、校验，rank 0 打印结果 |

**与 project1 的差异**：

| | project1（CPU） | project2（GPU） |
|---|---|---|
| 分区 / 节点 | `cpu`，`rs-nyc2-8vcpu-[1-3]`（8 vCPU、15 GB） | `gpu`，`rs-nyc2-h100x1-[1-3]`（20 vCPU、240 GB、1×H100 80GB） |
| 资源申请 | `--cpus-per-task=8`，`--mem=13G` | 另加 **`--gpus-per-node=1`**（必须），`--cpus-per-task=8`，`--mem=32G` |
| 后端 / 张量位置 | gloo / 内存 | nccl / 显存 |
| 网卡变量 | `GLOO_SOCKET_IFNAME=eth1` | `NCCL_SOCKET_IFNAME=eth1`、`NCCL_IB_TC=104`、`NCCL_DEBUG`（默认 WARN） |
| 计时 | 直接用 `perf_counter` | 前后加 `torch.cuda.synchronize()`（CUDA 操作是异步的） |
| `srun` 选项 | 无 | `--gpus-per-node=1 --kill-on-bad-exit=1` |
| 校验失败 | 只在表里显示 `FAIL`，作业仍 `COMPLETED` | **退出码 1，作业 `FAILED`** |
| 看不到 GPU | 不适用 | 提前报错，退出码 2，不等超时 |

**可调参数很少**：节点数用 `sbatch -N` 指定（`run_all.sh` 固定 1、2、3，gpu 分区一共 3 台）；张量大小、预热次数、计时次数是 `allreduce_bench.py` 开头的三个常量（`SIZES_GB = (1, 2, 4)`、`WARMUP = 2`、`ITERS = 5`，与 project1 相同）；每节点固定 1 个进程、1 张 GPU。

[↑ 返回目录](#toc)

## 2. 快速开始 <a id="s2"></a>

脚本必须放在 **NFS** 上，计算节点才读得到：

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq project2 hpc:/mnt/rs-nyc2-slurm/rshue/

# 在 Host（ssh hpc）上
cd /mnt/rs-nyc2-slurm/rshue/project2
bash run_all.sh                       # 提交 N=1、2、3 三个作业，打印各自作业号
squeue                                # 看排队 / 运行
tail -f logs/allreduce-<作业号>.out    # 实时看某个作业
sacct -j <作业号> -X -o JobID,State,Elapsed,NodeList,ExitCode   # 结束后看成败
```

- 只跑某一个规模：`mkdir -p logs && sbatch -N 2 allreduce.sbatch`。GPU 节点只有 3 台，`-N 4` 以上会被 Slurm 拒绝；
- 确认实际走的传输层：`NCCL_DEBUG=INFO bash run_all.sh`（见[第 5 节](#s5)）；
- GPU 节点同时只能被一个作业占用（每台 1 张卡），如果别的作业在用，本作业会排队；
- **全部跑完约 2 分钟**（作业 86 / 87 / 88 分别约 4 秒 / 41 秒 / 1 分 17 秒，不含排队），作业上限 30 分钟（`--time`）。

[↑ 返回目录](#toc)

## 3. 测试程序 `allreduce_bench.py` <a id="s3"></a>

由 `allreduce.sbatch` 里的 `srun` 在每个节点各起一份。流程：检查 GPU → 初始化进程组 → 对每个大小先预热再计时 → 校验结果 → rank 0 打印结果表 → 按校验结果设退出码。

| 步骤 | 做法 | 为什么 |
|---|---|---|
| rank / world | 读 `SLURM_PROCID`、`SLURM_NTASKS` | 由 `srun` 注入，每个进程各不相同（`basic-concepts.md` 第 3.4 节） |
| 检查 GPU | `torch.cuda.is_available()` 为假就报错、退出码 2 | 没申请 GPU 时本节点看不到卡；提前退出，配合 `--kill-on-bad-exit=1` 不会让其余 rank 等超时 |
| 选设备 | `torch.cuda.set_device(SLURM_LOCALID)`，每节点 1 个进程，即 `cuda:0` | 作业只被分到 1 张卡，经 cgroup 隔离后进程里只看得到这 1 张，编号就是 `cuda:0` |
| 初始化 | `init_process_group("nccl", init_method="tcp://MASTER_ADDR:MASTER_PORT", device_id=...)`，超时 10 分钟 | rank 0 在该地址监听，其余 rank 连过来交换信息，之后 NCCL 建立 GPU 间连接 |
| buffer | 只按最大大小（4 GiB）在**显存**里分配一块 float32，较小的大小取前缀视图 | 避免反复分配几 GiB 显存 |
| 填充 | 每轮 `x.fill_(rank + 1)`，在计时之外 | `all_reduce` 是就地求和，上一轮结果会污染下一轮 |
| 计时 | `fill_` 后 `synchronize` → `barrier` → `synchronize` → 开表 → `all_reduce` → `synchronize` → 停表；单次耗时再对所有 rank 取 **MAX** | CUDA 与 NCCL 操作都是异步提交的；不同步的话量到的只是"提交"时间，数字会偏小得离谱 |
| 预热 | 每个大小先跑 `WARMUP=2` 次，丢弃；再计时 `ITERS=5` 次取平均 | 第一次集合通信才会真正建立 NCCL 的通信连接，会明显偏慢 |
| 校验 | 最后一轮在 GPU 上检查所有元素是否等于 `W(W+1)/2` | 小整数在 float32 里精确，可直接用 `==` |
| 输出 | 每个 rank 打一行 `[rank N/总数] host=... gpu=...`；rank 0 另打版本和 NCCL 设置、逐轮耗时、结果表 | `gpu=` 证明拿到了卡；NCCL 设置写进结果（`NCCL_IB_TC` 按约定每次都写明） |
| 退出码 | 所有 `check` 都是 `OK` 则 0，否则 1 | 和 project1 不同：失败会让作业变 `FAILED`，不用再人工看 `check` 列 |

**指标定义**与 project1 完全相同（沿用 `nccl-tests` 的约定）：

| 列 | 含义 |
|---|---|
| `avg(s)` / `best(s)` | 计时 5 次的平均 / 最短耗时（每次是各 rank 中最慢的） |
| `algbw` | 张量字节数 ÷ 平均耗时，单位 GB/s（1e9） |
| `busbw` | `algbw × 2(N-1)/N`，使不同节点数的结果可比 |
| `check` | `OK` / `FAIL` |

**只有 1 个进程时（`-N 1`）`all_reduce` 是空操作**，没有数据收发，程序显示 `n/a` 并提示忽略；要看通信性能请看 2 个及以上节点。注意：N=1 在 GPU 上这一步也不会测到 GPU 内存带宽，它**不是**基线。

[↑ 返回目录](#toc)

## 4. 作业脚本 `allreduce.sbatch` <a id="s4"></a>

### 4.1 资源申请（`#SBATCH`）

| 指令 | 值 | 说明 |
|---|---|---|
| `--partition` | `gpu` | GPU 分区，`rs-nyc2-h100x1-[1-3]` |
| `--nodes` | 1 | 默认值，提交时的 `-N` 覆盖它 |
| `--ntasks-per-node` | 1 | 每节点 1 个进程，总进程数 = 节点数 |
| `--gpus-per-node` | 1 | **必须**。不申请的话，作业在节点上看不到 GPU（集群开了 `ConstrainDevices`，见[第 5 节](#s5)） |
| `--cpus-per-task` | 8 | NCCL 走 TCP 时网络收发由 CPU 线程完成；节点共 20 vCPU，用 8 个 |
| `--mem` | 32G | 主机内存；张量在显存里，主机内存只放运行时，这个值很宽松 |
| `--time` | 00:30:00 | 运行上限，超时 Slurm 终止作业；实测最长的作业 1 分 17 秒，30 分钟很宽松 |
| `--output` | `logs/allreduce-%j.out` | 日志；**`logs/` 必须事先存在**（`run_all.sh` 会建），否则作业直接失败且没有日志 |

### 4.2 脚本做的事

| 步骤 | 做法 | 为什么 |
|---|---|---|
| 回到提交目录 | `cd "$SLURM_SUBMIT_DIR"` | Slurm 会把脚本复制到别处执行，不 `cd` 回来就找不到 `allreduce_bench.py` |
| `MASTER_ADDR` | 展开 `SLURM_JOB_NODELIST` 取第一个节点，再从 `/etc/hosts` 取名字匹配、IP 不以 `127.` 开头的那一行 | 必须是**内网 IP**；主机名会被解析成 `127.0.1.1`，别的节点连不上（与 project1 相同） |
| `MASTER_PORT` | `20000 + SLURM_JOB_ID % 20000` | 每个作业端口不同，避免相邻作业撞端口 |
| `NCCL_SOCKET_IFNAME=eth1` | 必须设（建议） | 让 NCCL 走 VPC 内网网卡；不设时 `eth0`（公网）也是候选，会计流量费 |
| `NCCL_IB_TC=104` | 每次都设 | 约定：任何 NCCL 运行都在每个 rank 上设置，并在结果里写明；本集群无 InfiniBand，实际不起作用 |
| `NCCL_DEBUG` | `${NCCL_DEBUG:-WARN}` | 默认只报警告；提交时 `NCCL_DEBUG=INFO sbatch ...` 可临时打开 |
| `OMP_NUM_THREADS=8` | 与 `--cpus-per-task` 一致 | 线程数与 cgroup 限制一致 |
| 启动 | `srun --gpus-per-node=1 --kill-on-bad-exit=1 python3 allreduce_bench.py` | 见下 |

`srun` 的两个选项：
- `--gpus-per-node=1`：在 step 里再申请一遍 GPU。作业已经有 GPU，`srun` 通常会继承，但这里显式写出，**不依赖继承规则**；
- `--kill-on-bad-exit=1`：任何一个进程以非 0 退出，立刻终止其余进程。默认不杀，一个 rank 崩了其余 rank 可能一直等它，直到 10 分钟超时（`basic-concepts.md` 第 2.1、2.4 节）。

### 4.3 `run_all.sh` 里的 `sbatch` 那一行

```bash
prev=$(sbatch --parsable ${prev:+--dependency=afterany:$prev} -N $n allreduce.sbatch)
```

与 project1 相同：`-N $n` 覆盖节点数，`--parsable` 只输出作业号，`--dependency=afterany` 让三个作业串行。逐项解释见 `basic-project1.md` 第 4.3 节。

[↑ 返回目录](#toc)

## 5. GPU 相关要点 <a id="s5"></a>

**为什么必须申请 GPU**：集群的 `cgroup.conf` 里 `ConstrainDevices=yes`，作业只能看到分给它的卡。不申请 GPU 的作业里 `nvidia-smi -L` 输出 `No devices found.`、`torch.cuda.is_available()` 为 `False`（`basic-3-8vcpu-3-h100.md` 里的 GPU 设备隔离双向验证）。本项目的程序在这种情况下会提前报错退出，而不是等超时。

**怎么确认作业拿到了 GPU**：日志里每个 rank 的启动行 `[rank N/总数] host=... gpu=NVIDIA H100 80GB HBM3`。注意记账里**看不到 GPU**：本集群 `AccountingStorageTRES` 只有 `cpu,mem,energy,node,billing,fs/disk,vmem,pages`，没有 `gres/gpu`，所以 `sacct` 的 `AllocTRES` 不会显示 GPU 数量。

**怎么确认 NCCL 走的传输层**：默认 `NCCL_DEBUG=WARN`，日志里看不到。想确认，用 `NCCL_DEBUG=INFO bash run_all.sh` 重跑一次，在日志里找 `NET/Socket`、`Using network Socket`（`basic-concepts.md` 第 1.3 节的 2 节点测试里就是这样）。INFO 日志很长，测带宽的正式运行用默认的 WARN。**作业 86 / 87 / 88 用的就是默认的 WARN，传输层尚未确认。**

**NCCL 走 TCP 的含义**：本集群没有 InfiniBand，NCCL 退化到 TCP socket，带宽取决于 VPC 网络与 CPU 线程，**与 H100 本身的互联能力无关**，不代表 HPC 网络水平。如果结果远低于预期，可以考虑 NCCL 的 socket 调优参数（`NCCL_SOCKET_NTHREADS`、`NCCL_NSOCKS_PERTHREAD`）；本项目的基线不设它们，调优是后续工作。

**失败时怎么快速退出**：
- 看不到 GPU：程序退出码 2，`--kill-on-bad-exit=1` 终止其余 rank，作业 `FAILED`；
- 校验失败：退出码 1，作业 `FAILED`；
- 某个 rank 崩溃：其余 rank 通常很快因连接断开而报错退出（`basic-concepts.md` 第 2.4 节，**未测**）；
- 某节点卡死或断网：没有退出事件，只能等 10 分钟的超时或 `--time` 到期。

[↑ 返回目录](#toc)

## 6. 查看作业状态与结果 <a id="s6"></a>

命令与 project1 完全相同（`basic-project1.md` 第 6 节有 `squeue` / `sacct` 各列与状态码的详细说明）。在 Host 上，先 `cd /mnt/rs-nyc2-slurm/rshue/project2`：

```bash
squeue                                   # 排队中 / 运行中的作业
sacct -j <作业号> -X -o JobID,JobName,State,Elapsed,NodeList,ExitCode
cat logs/allreduce-<作业号>.out           # 结果表；失败时的报错也在这里
tail -f logs/allreduce-<作业号>.out       # 运行中实时跟踪
scancel <作业号>                          # 取消作业
```

GPU 版的不同点：

- `squeue` 的 `PARTITION` 列是 `gpu`，`NODELIST` 是 `rs-nyc2-h100x1-*`；
- **成败判断更简单**：`State=COMPLETED` 且 `ExitCode=0:0` 就够了，校验失败也会让作业 `FAILED`（project1 还要再看日志里的 `check` 列）；
- `ExitCode` 常见值：`2:0` 看不到 GPU（`--gpus-per-node` 漏了）；`1:0` 校验失败或程序报错，看日志；`TIMEOUT` 超过 `--time`；
- 日志里每个 rank 的启动行带 `gpu=...`，用它确认拿到了卡。

[↑ 返回目录](#toc)

## 7. 运行结果 <a id="s7"></a>

2026-11-15，在 hpc 上执行 `bash run_all.sh`，三个作业在 `gpu` 分区的 `rs-nyc2-h100x1-[1-3]` 上串行执行，全部 `COMPLETED`、`ExitCode=0:0`，所有 `check` 都是 `OK`。日志里程序打印的 NCCL 设置：`torch=2.15.0+cu132`、`nccl=2.30.7`、`NCCL_IB_TC=104`、`NCCL_SOCKET_IFNAME=eth1`、`NCCL_DEBUG=WARN`。每个 rank 的启动行都是 `gpu=NVIDIA H100 80GB HBM3`。

| 作业 | 节点数 | 节点 | 耗时 |
|---|---|---|---|
| 86 | 1 | `rs-nyc2-h100x1-1` | 4 秒 |
| 87 | 2 | `rs-nyc2-h100x1-[1-2]` | 41 秒 |
| 88 | 3 | `rs-nyc2-h100x1-[1-3]` | 1 分 17 秒 |

### 7.1 N=1（作业 86）

`all_reduce` 是空操作，耗时 0.000 s，带宽显示 `n/a`，`check` 为 `OK`。程序按设计工作，**这一行没有通信性能意义**。

### 7.2 N=2（作业 87）

| GiB | avg(s) | best(s) | algbw(GB/s) | busbw(GB/s) | check |
|---|---|---|---|---|---|
| 1 | 0.770 | 0.754 | 1.395 | 1.395 | OK |
| 2 | 1.564 | 1.519 | 1.373 | 1.373 | OK |
| 4 | 3.020 | 2.964 | 1.422 | 1.422 | OK |

### 7.3 N=3（作业 88）

| GiB | avg(s) | best(s) | algbw(GB/s) | busbw(GB/s) | check |
|---|---|---|---|---|---|
| 1 | 1.497 | 1.457 | 0.717 | 0.957 | OK |
| 2 | 2.973 | 2.958 | 0.722 | 0.963 | OK |
| 4 | 6.148 | 6.023 | 0.699 | 0.931 | OK |

### 7.4 观察

- **耗时与张量大小成正比**（N=2：0.77 → 1.56 → 3.02 s；N=3：1.50 → 2.97 → 6.15 s），带宽在三档大小上基本不变，说明测到的是带宽上限，不是启动延迟；
- **5 次计时的离散度小**：同一档内最大与最小相差约 3–4%（如 N=3、4 GiB：6.02–6.24 s）；预热的第一次略慢（N=2、1 GiB：0.843 s，稳态约 0.75–0.78 s），其后的预热与计时几乎一样。这只是一次运行，没有跨运行的方差；
- **3 节点的 `busbw` 低于 2 节点**：0.93–0.96 对 1.37–1.42 GB/s。ring all_reduce 的预期是 `busbw` 与节点数无关（project1 的 CPU 版确实如此，约 0.216 对 0.222 GB/s），这里没有出现。**原因没有查**，可能与 NCCL 在 3 个 rank 时的算法选择、TCP 连接数等有关，但没有证据，不下结论；
- **与 project1（CPU / gloo）对比**：2 节点 `busbw` 约 1.4 对 0.215 GB/s（约 6.5 倍），3 节点约 0.95 对 0.222 GB/s（约 4.3 倍）。**据用户说明，GPU 节点的内网带宽比 CPU 节点高**（未测、未核对规格），所以这个差距不能全部归因于 NCCL 比 gloo 快；要比较两个库，需要在同一类节点上对比（如在 GPU 节点上跑 gloo）；
- **显存**：4 GiB 张量在每张 80GB 的 H100 上没有问题；
- **耗时**：作业最长 1 分 17 秒，`--time=00:30:00` 很宽松；
- **传输层没有确认**：本次是默认 `NCCL_DEBUG=WARN`。

本集群**没有 InfiniBand**，NCCL 走 VPC 内网 TCP，带宽不代表 HPC 网络水平，也与 H100 本身的互联能力无关。

[↑ 返回目录](#toc)

## 8. 已验证与未验证 <a id="s8"></a>

**已验证**：

- 运行前：`bash -n`（两个脚本）、`python3 -m py_compile`（测试程序）通过；文件同步到 hpc 后 md5 一致；`sbatch --test-only -N 1/2/3` 通过，选中 `rs-nyc2-h100x1-1`、`h100x1-[1-2]`、`h100x1-[1-3]`；
- 作业 86 / 87 / 88（2026-11-15）：
  - NCCL 初始化（含 `device_id=` 参数和 `torch.cuda.nccl.version()`）在 PyTorch 2.15.0+cu132、NCCL 2.30.7 上可用；跨 2、3 个节点的 `all_reduce` 正常，1/2/4 GiB 的显存分配与结果校验通过；
  - `srun --gpus-per-node=1` 在批处理脚本里正常：每个 rank 都看到 H100（启动行 `gpu=NVIDIA H100 80GB HBM3`）；
  - `MASTER_ADDR` 取内网 IP、`NCCL_SOCKET_IFNAME=eth1` 下初始化与通信正常；
  - `-N 1` 显示 `n/a`，退出码 0；
  - `--dependency=afterany` 把三个作业串行执行（88 在 87 结束的同一秒开始）；
  - 日志合并：一个作业一个日志文件，各 rank 启动行都在里面，结果表只由 rank 0 打印；
  - 作业只用 GPU 节点，没有占用 CPU 节点；总耗时远小于 `--time`。

**未验证 / 后续**：

- **NCCL 实际走的传输层与网卡**：本次是 `NCCL_DEBUG=WARN`，要用 `NCCL_DEBUG=INFO` 重跑一次，找 `NET/Socket`；
- **3 节点 `busbw` 低于 2 节点的原因**（见 7.4）；
- **带宽瓶颈归因**（VPC 网络、CPU 线程还是 NCCL 的 socket 参数）：需要 `iperf3` 测节点间原始 TCP 带宽作对比（要在节点上装 `iperf3`），并试 `NCCL_SOCKET_NTHREADS`、`NCCL_NSOCKS_PERTHREAD`；
- **GPU 节点与 CPU 节点的网络规格**：只有用户说明"GPU 节点内网带宽更高"，没有实测，也没核对 DO 的规格表；
- **失败场景**：看不到 GPU（预期退出码 2）、校验失败（预期退出码 1）、rank 崩溃，代码上如此设计，未构造过；
- **只运行了一次**：没有跨运行的方差；只测了每节点 1 个进程、1 张卡。

[↑ 返回目录](#toc)

## 9. 修改与同步 <a id="s9"></a>

### 9.1 源文件：nuc → hpc

**以 nuc 上的源文件为准**，hpc 上的副本只用于运行，不要直接在 hpc 上改。改完 `project2/` 下任何文件后，立即同步并校验：

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq project2 hpc:/mnt/rs-nyc2-slurm/rshue/
ssh hpc "chmod +x /mnt/rs-nyc2-slurm/rshue/project2/*.py /mnt/rs-nyc2-slurm/rshue/project2/*.sh"

# 校验：两边 md5 应一致
for f in allreduce_bench.py allreduce.sbatch run_all.sh; do
  md5sum project2/$f | cut -c1-32
  ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project2/$f" | cut -c1-32
done
```

改脚本后可用 `sbatch --test-only -N 3 allreduce.sbatch`（在 hpc 的 `project2/` 下）检查资源申请是否合法，它只校验并估算调度，不会真的提交。改文档（本文件）只在 nuc 上，不用同步到 hpc；改文档前按约定备份到 `backup/`。

### 9.2 日志：hpc → nuc

作业在 hpc 上运行，日志产生在 hpc 的 NFS 上。要在 nuc 上留档或分析，**反向拷回**（只拷 `logs/`，不碰源文件）：

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq hpc:/mnt/rs-nyc2-slurm/rshue/project2/logs project2/

# 校验：两边 md5 应一致（每个文件）
for f in project2/logs/*; do
  b=$(basename $f)
  [ "$(md5sum $f | cut -c1-32)" = "$(ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project2/logs/$b" | cut -c1-32)" ] && echo "OK  $b" || echo "DIFF $b"
done
```

等作业结束后再拷（运行中拷到的是不完整的版本）。2026-11-15 已拷回 3 个日志：`allreduce-86/87/88.out`，md5 全部一致。**不要用这条命令拷整个 `project2`**，那样会用 hpc 上的副本覆盖 nuc 上的源文件。

[↑ 返回目录](#toc)
