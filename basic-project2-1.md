# project2-1：GPU 节点 NCCL all_reduce 带宽测试（torchrun 发起） <a id="top"></a>

[project2](basic-project2.md) 的变体：**测量程序和测法不变，只把发起方式从 `srun` 直接起进程改成 `srun` + `torchrun`**。用来验证带宽结果与发起方式无关，同时演练 `torchrun` 在 Slurm 上的用法（rank 从哪来、`node-rank` 怎么给、`MASTER_ADDR` 怎么给）。在 Host（集群 head，`ssh hpc`，`rshue` 身份）上用 `sbatch` 提交，作业在 GPU 节点上跑。

**额外目标：测试程序不依赖 Slurm**，只读 `torchrun` 的标准环境变量，将来可以原样搬到 Kubernetes 等平台（见[第 4 节](#s4)）。

- **状态**：2026-11-15 运行成功。作业 93 / 94 / 95（N=1 / 2 / 3）全部 `COMPLETED`、`ExitCode=0:0`，`check` 全是 `OK`；带宽与 project2 在误差范围内一致，结果见[第 6 节](#s6)，已验证与未验证见[第 7 节](#s7)。
- **相关文档**：`basic-project2.md`（`srun` 直接起的基线，指标定义、GPU 要点、状态命令都在那里，本文不重复）；NCCL 与网卡变量见 `basic-concepts.md` 第 1.2 节；sbatch / srun 概念见其第 2 节；多节点失败行为见其第 3 节。
- **文件位置**：源文件在 nuc 的 `/home/ubuntu/work/slurm/project2-1/`，运行副本在 hpc 的 `/mnt/rs-nyc2-slurm/rshue/project2-1/`。改源文件后必须同步到 hpc、日志要取回 nuc，见[第 8 节](#s8)。

## 目录 <a id="toc"></a>

| 节 | 主题 | 一句话 |
|---|---|---|
| [1](#s1) | 目的与对比设计 | 要回答什么、怎么保证对比公平 |
| [2](#s2) | 文件与调用链 | 与 project2 的差异 |
| [3](#s3) | 启动命令逐项解释 | `srun` + `bash -c` + `torchrun` 每一部分为什么这样写 |
| [4](#s4) | 测试程序的改动与可移植性 | 程序与平台之间的接口；换到 Kubernetes 要改哪里 |
| [5](#s5) | 快速开始 | 拷贝、提交、看结果；怎么对比 |
| [6](#s6) | 运行结果 | 作业 93 / 94 / 95 的数据，与 project2 的对比 |
| [7](#s7) | 已验证与未验证 | 哪些确认了，哪些还没有 |
| [8](#s8) | 修改与同步 | 源文件 nuc→hpc；日志 hpc→nuc |

## 1. 目的与对比设计 <a id="s1"></a>

**要回答的问题**：换成 `torchrun` 发起后，NCCL `all_reduce` 的耗时、`busbw`、校验结果与 project2 是否一致？

**为什么预期一致**：`torchrun` 只负责启动 worker 和设置环境变量，数据通信走的还是同一套 NCCL、同一张网络，不在 `torchrun` 的路径上。如果有显著差异，才说明发起方式带来了别的影响，那本身就是结果。

**怎么保证对比公平**（只改一个变量）：

| 保持不变 | 值 |
|---|---|
| 分区、节点、GPU | `gpu` 分区，每节点 1 张 H100，`-N 1/2/3` |
| 资源申请 | `--gpus-per-node=1`、`--cpus-per-task=8`、`--mem=32G` |
| NCCL 设置 | `NCCL_SOCKET_IFNAME=eth1`、`NCCL_IB_TC=104`、`NCCL_DEBUG=WARN` |
| 测试内容 | 张量 1/2/4 GiB float32，预热 2 次、计时 5 次，取各 rank 最大耗时 |
| 提交方式 | `run_all.sh` 依次提交 N=1、2、3，`afterany` 串行 |

| 唯一改变 | project2 | project2-1 |
|---|---|---|
| 发起方式 | `srun python3 allreduce_bench.py` | `srun` 每节点起 1 个 `torchrun`，由它起 worker |

**对比时要注意**：project2 只运行了一次，没有跨运行的方差。判断"有没有差异"时，先看同一档大小各次计时的离散度（project2 里约 3–4%）；两边差异远大于这个范围才值得追查。必要时对两个项目各多跑几次再比。

[↑ 返回目录](#toc)

## 2. 文件与调用链 <a id="s2"></a>

调用链多了一层 `torchrun`：

```
run_all.sh ──sbatch──▶ allreduce.sbatch ──srun──▶ torchrun ──fork──▶ allreduce_bench.py
(批量提交)            (一个作业：资源 + 环境)    (每节点 1 个)       (每节点 1 个 worker)
```

| 文件（`project2-1/`） | 作用 | 与 project2 的差异 |
|---|---|---|
| `run_all.sh` | 依次提交 N=1、2、3 三个作业 | 只改了注释 |
| `allreduce.sbatch` | 一个作业：申请 GPU 节点，导出 `MASTER_ADDR` / `NCCL_*`，发起 `torchrun` | **最后的启动命令不同**（第 3 节）；`--job-name` 改为 `allreduce-tr` |
| `allreduce_bench.py` | 测试程序 | rank 只读 `torchrun` 的标准变量、用 `env://` 初始化（第 4 节），**不含任何 `SLURM_*`**；测量逻辑未改 |

[↑ 返回目录](#toc)

## 3. 启动命令逐项解释 <a id="s3"></a>

`allreduce.sbatch` 最后的命令：

```bash
srun --gpus-per-node=1 --kill-on-bad-exit=1 bash -c '
  exec torchrun --nnodes="$SLURM_JOB_NUM_NODES" --nproc-per-node=1 --node-rank="$SLURM_NODEID" \
       --master-addr="$MASTER_ADDR" --master-port="$MASTER_PORT" allreduce_bench.py'
```

**分工**：`srun` 负责"每个节点起 1 个任务"，这个任务是 `torchrun`；`torchrun` 负责"在本节点起 worker，并为 worker 设置 `RANK`、`LOCAL_RANK`、`WORLD_SIZE`、`MASTER_ADDR`、`MASTER_PORT`"。

| 部分 | 含义 | 为什么 |
|---|---|---|
| `--gpus-per-node=1`、`--kill-on-bad-exit=1` | 与 project2 相同 | step 里再申请一遍 GPU；任一任务（这里是 `torchrun`）非 0 退出就终止其余任务 |
| `--nnodes="$SLURM_JOB_NUM_NODES"` | 总节点数 = 作业的 `-N` | 由 Slurm 提供，不手写 |
| `--nproc-per-node=1` | 每节点 1 个 worker | 本集群每节点只有 1 张 GPU |
| `--node-rank="$SLURM_NODEID"` | 本节点是第几个节点（0、1、2…） | 每个节点的值不同；Slurm 启动任务时为每个任务设置 `SLURM_NODEID` |
| `--master-addr` / `--master-port` | rank 0 所在节点的内网 IP 和端口 | 就是 sbatch 脚本里导出的 `MASTER_ADDR` / `MASTER_PORT`。**必须显式给**：不给时 `torchrun` 会用主机名，而本机主机名解析成 `127.0.1.1`，别的节点连不上（`basic-concepts.md` 第 1.2 节） |
| `bash -c '...'` + 单引号 | 把整条 `torchrun` 命令交给 `srun` 起的 bash | **`$SLURM_NODEID` 必须在每个节点上、任务启动之后才求值**。直接写在 sbatch 脚本里，展开发生在第一个节点的批处理 shell 里，所有节点都会拿到 0。放进单引号，sbatch 脚本不展开，由各节点上的 bash 求值 |
| `exec` | 让 bash 被 `torchrun` 替换 | `srun` 看到的任务退出码就是 `torchrun` 的退出码 |

**会合方式选"静态"，不用 `--rdzv-backend=c10d`**：
- 静态方式靠 `node-rank` 为 0 的节点承担协调（在 `master-addr:master-port` 上起 TCPStore），这个用法在 `basic-concepts.md` 第 1.3 节里经 ssh 在这批 GPU 节点上验证过；
- `c10d` 会合需要判断"本机是不是会合地址所在的机器"，而本机主机名解析成 `127.0.1.1`，是否会因此判错**没有测**，所以先不用；它的好处是不用手给 `node-rank`，适合以后需要弹性、自动重启的场景。

**失败行为与 project2 的差别**（按 `torchrun` 的设计推断，**未测**）：

| 情形 | project2（`srun` 直接起） | project2-1（`torchrun`） |
|---|---|---|
| 某个 rank 异常退出 | 该任务的退出码直接汇总进 `srun` | `torchrun` 终止本节点的 worker，自己以非 0 退出，`srun` 只看到 `torchrun` 这一个任务的退出码 |
| 自动重启 | 无 | 默认 `--max-restarts=0`，不重启；可以开，但本项目不用 |
| 看不到 GPU | 程序退出码 2 | 程序退出码 2，`torchrun` 报 worker 失败后以非 0 退出（具体码未测） |

[↑ 返回目录](#toc)

## 4. 测试程序的改动与可移植性 <a id="s4"></a>

测量逻辑（buffer、填充、同步、计时、MAX 汇总、校验、结果表、退出码）与 project2 **完全相同**。区别在"程序怎么知道自己是谁"：

**① 程序只读标准环境变量**：不再读任何 `SLURM_*`（`SLURM_PROCID` 等的兜底已去掉）。

| 变量 | 含义 | 缺失时 |
|---|---|---|
| `RANK` | 本进程的全局编号 | 报错、退出码 2，提示"要由 torchrun 启动" |
| `WORLD_SIZE` | 总进程数 | 同上 |
| `LOCAL_RANK` | 本进程在本节点内的编号，用作 GPU 编号 | 同上 |
| `MASTER_ADDR` / `MASTER_PORT` | rank 0 的地址和端口 | 同上 |
| `NCCL_*` | NCCL 行为（`NCCL_SOCKET_IFNAME`、`NCCL_IB_TC` 等） | 不必需，用 NCCL 默认值；程序会把它们打印到日志 |

**② 初始化**：`init_process_group("nccl", init_method="env://", ...)`，地址、rank、world size 都由 PyTorch 从上面的变量读取，程序里不拼地址、不传 rank。

**③ 平台中立的输出**：看不到 GPU 时的报错不再提 Slurm 选项；结果表标题写 `N 个 rank（每个 rank 1 张 GPU）`，不再假定"rank 数 = 节点数"。

**日志里多了信息**，用来确认真的是 `torchrun` 在发起：每个 rank 的启动行末尾有 `launcher=torchrun`（没有 `TORCHELASTIC_RUN_ID` 时写 `other`）；rank 0 的设置行末尾有 `MASTER=<地址>:<端口>`，可以核对地址就是传入的内网 IP；结果表标题也带 `launcher=...`。

### 4.1 程序与平台的分工

测试程序只通过上面的环境变量与平台打交道，**平台相关的事都放在启动脚本里**：

| 事项 | Slurm（本项目的做法） | Kubernetes（常见做法，**示意，未在本集群验证**） |
|---|---|---|
| 申请 GPU | `--gpus-per-node=1` | Pod 的 `resources.limits` 里 `nvidia.com/gpu: 1`（需要 NVIDIA device plugin） |
| 起几个进程 | `sbatch` + `srun`，每节点 1 个 `torchrun` | 每个 Pod 里跑 1 个 `torchrun`，节点数 = Pod 数（`Job` / `JobSet` / Kubeflow `PyTorchJob`） |
| 节点编号（静态会合要用） | `SLURM_NODEID` → `--node-rank` | Indexed Job 的序号（`JOB_COMPLETION_INDEX`）；或改用 `c10d` 会合，不需要 node-rank |
| `MASTER_ADDR` | 脚本里从 `/etc/hosts` 取 rank 0 的内网 IP | 通常是 headless Service 的 DNS 名；`PyTorchJob` 会自动设置 |
| 网卡 | `NCCL_SOCKET_IFNAME=eth1` | 取决于 Pod 网络，要按实际网卡名设置 |
| 一个进程失败时清理其余进程 | `srun --kill-on-bad-exit=1` | 由 Pod / Job 的失败策略决定 |

要点：换平台时只需要改"启动脚本"这一层，`allreduce_bench.py` 不用动。程序里仍保留的假设只有：用 NCCL 后端、每个进程使用 1 张 GPU（`LOCAL_RANK` 当 GPU 编号）、`float32`、张量大小写在文件开头的常量里。

**这仍是一个已知限制**：本集群每节点只有 1 张 GPU，所以每节点多个 worker（`--nproc-per-node>1`，`LOCAL_RANK` 取 0、1、…）**在这里测不了**。

[↑ 返回目录](#toc)

## 5. 快速开始 <a id="s5"></a>

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq project2-1 hpc:/mnt/rs-nyc2-slurm/rshue/

# 在 Host（ssh hpc）上
cd /mnt/rs-nyc2-slurm/rshue/project2-1
bash run_all.sh                       # 提交 N=1、2、3 三个作业，打印各自作业号
squeue
tail -f logs/allreduce-<作业号>.out
sacct -j <作业号> -X -o JobID,State,Elapsed,NodeList,ExitCode
```

**确认真的是 `torchrun` 在发起**：看日志里每个 rank 的启动行有 `launcher=torchrun`，且 `MASTER=` 是 rank 0 节点的内网 IP（`10.100.0.x`）。

**对比 project2**：取两边 N=2、N=3 的结果表，逐档比较 `avg(s)` 和 `busbw`；project2 的数据见 `basic-project2.md` 第 7 节。状态命令、`sacct` 各列含义、`ExitCode` 的解读与 project2 相同（`basic-project2.md` 第 6 节）。

全部跑完约 2 分钟（作业 93 / 94 / 95 分别约 4 秒 / 43 秒 / 1 分 19 秒，不含排队），与 project2 同量级，`--time=00:30:00` 同样宽松。

[↑ 返回目录](#toc)

## 6. 运行结果 <a id="s6"></a>

2026-11-15，在 hpc 上执行 `bash run_all.sh`，三个作业在 `gpu` 分区的 `rs-nyc2-h100x1-[1-3]` 上串行执行，全部 `COMPLETED`、`ExitCode=0:0`，所有 `check` 都是 `OK`。日志里程序打印的设置：`torch=2.15.0+cu132`、`nccl=2.30.7`、`NCCL_IB_TC=104`、`NCCL_SOCKET_IFNAME=eth1`、`NCCL_DEBUG=WARN`；每个 rank 的启动行都带 `launcher=torchrun`，`MASTER=` 分别是 `10.100.0.4:20093`、`:20094`、`:20095`（rank 0 节点的内网 IP，端口 = `20000 + 作业号 % 20000`，与 sbatch 脚本算出的一致）。

| 作业 | 节点数 | 节点 | 耗时（project2 同规模） |
|---|---|---|---|
| 93 | 1 | `rs-nyc2-h100x1-1` | 4 秒（4 秒） |
| 94 | 2 | `rs-nyc2-h100x1-[1-2]` | 43 秒（41 秒） |
| 95 | 3 | `rs-nyc2-h100x1-[1-3]` | 1 分 19 秒（1 分 17 秒） |

### 6.1 N=1（作业 93）

`all_reduce` 是空操作，耗时 0.000 s，带宽显示 `n/a`，`check` 为 `OK`，结果表标题是 `1 个 rank（每个 rank 1 张 GPU）`。**这一行没有通信性能意义。**

### 6.2 N=2（作业 94）

| GiB | avg(s) | best(s) | algbw(GB/s) | busbw(GB/s) | check |
|---|---|---|---|---|---|
| 1 | 0.777 | 0.767 | 1.381 | 1.381 | OK |
| 2 | 1.582 | 1.561 | 1.358 | 1.358 | OK |
| 4 | 3.103 | 3.063 | 1.384 | 1.384 | OK |

### 6.3 N=3（作业 95）

| GiB | avg(s) | best(s) | algbw(GB/s) | busbw(GB/s) | check |
|---|---|---|---|---|---|
| 1 | 1.509 | 1.493 | 0.712 | 0.949 | OK |
| 2 | 3.012 | 2.948 | 0.713 | 0.951 | OK |
| 4 | 6.110 | 6.009 | 0.703 | 0.937 | OK |

### 6.4 与 project2（`srun` 直接起）对比

| 规模 | GiB | avg(s)：project2 → project2-1 | 变化 | busbw(GB/s)：project2 → project2-1 | 变化 |
|---|---|---|---|---|---|
| N=2 | 1 | 0.770 → 0.777 | +0.9% | 1.395 → 1.381 | −1.0% |
| N=2 | 2 | 1.564 → 1.582 | +1.2% | 1.373 → 1.358 | −1.1% |
| N=2 | 4 | 3.020 → 3.103 | +2.7% | 1.422 → 1.384 | −2.7% |
| N=3 | 1 | 1.497 → 1.509 | +0.8% | 0.957 → 0.949 | −0.8% |
| N=3 | 2 | 2.973 → 3.012 | +1.3% | 0.963 → 0.951 | −1.2% |
| N=3 | 4 | 6.148 → 6.110 | −0.6% | 0.931 → 0.937 | +0.6% |

### 6.5 观察

- **结论：没有看到发起方式带来的差异。** 六档的耗时和 `busbw` 变化都在 ±2.7% 以内，而同一档内 5 次计时的离散度约 2–5%（如 N=2、4 GiB：3.063–3.138 s；N=3、4 GiB：6.009–6.308 s），差异落在这个范围内；
- **N=2 三档都略慢（+0.9% 到 +2.7%）**，但每个项目各只有一次运行，没有跨运行的方差，**不能据此说 `torchrun` 有开销**；要判断需要各多跑几次；
- **3 节点 `busbw` 低于 2 节点这一现象复现了**：project2-1 是 0.94–0.95 对 1.36–1.38 GB/s，与 project2 的 0.93–0.96 对 1.37–1.42 GB/s 一致。说明它不是某一次运行的偶然，也与发起方式无关；原因仍未查（见 `basic-project2.md` 第 7.4 节）；
- **`torchrun` 的会合没有问题**：3 个节点的 rank 0、1、2 正好分别落在 `h100x1-1`、`-2`、`-3`，说明 `--node-rank="$SLURM_NODEID"` 在每个节点上取到了各自的值；
- **传输层没有确认**：默认 `NCCL_DEBUG=WARN`，没看过 `NET/Socket`。

[↑ 返回目录](#toc)

## 7. 已验证与未验证 <a id="s7"></a>

**已验证**：

- 运行前：`bash -n`（两个脚本）和 `python3 -m py_compile`（测试程序）通过；`allreduce_bench.py` 里已没有任何 `SLURM_*`（`grep` 确认）；本地用环境变量模拟，`bash -c '...'` 里的变量能正确展开成 `torchrun --nnodes=3 --nproc-per-node=1 --node-rank=2 --master-addr=10.100.0.4 --master-port=23456 allreduce_bench.py`；文件同步到 hpc 后 md5 一致；`sbatch --test-only -N 1/2/3` 通过；
- 作业 93 / 94 / 95（2026-11-15）：
  - `srun` + `bash -c` + `torchrun` 在 Slurm 里整套跑通；`SLURM_NODEID` 在各节点上取到各自的值（rank 0/1/2 落在 3 个不同节点）；
  - 静态会合（`--nnodes --node-rank --master-addr --master-port`）在 Slurm 下有效，`MASTER=` 是传入的内网 IP 和端口，每个 rank 的启动行都是 `launcher=torchrun`；
  - 只读 `RANK` / `WORLD_SIZE` / `LOCAL_RANK` / `MASTER_*`、用 `init_method="env://"` 初始化，NCCL 初始化与跨 2、3 节点的 `all_reduce` 正常，校验全部通过；
  - 带宽与 project2 在误差范围内一致（6.4 节）；3 节点 `busbw` 低于 2 节点的现象复现；
  - `-N 1` 显示 `n/a`，退出码 0；`--dependency=afterany` 把三个作业串行执行；日志合并为一个文件；总耗时远小于 `--time`。

**未验证 / 后续**：

- **缺环境变量时的报错路径**（预期退出码 2）、看不到 GPU、校验失败、rank 崩溃时 `torchrun` 与 `srun` 的退出码和作业状态（第 3 节的表是推断）；
- **发起方式是否有极小的开销**：每个项目只运行了一次，没有跨运行的方差，需要各多跑几次才能判断 ±3% 以内的差异；
- **`c10d` 会合**在本集群上是否会因 `127.0.1.1` 出问题；
- **NCCL 实际走的传输层与网卡**：要 `NCCL_DEBUG=INFO` 重跑；
- **3 节点 `busbw` 低于 2 节点的原因**，以及带宽瓶颈归因（需要 `iperf3`、NCCL socket 调优）；
- **在 Kubernetes 等其他平台上运行**：第 4.1 节的对照表只是常见做法的示意，没有实测；
- **每节点多 worker**：本集群每节点只有 1 张 GPU，测不了。

[↑ 返回目录](#toc)

## 8. 修改与同步 <a id="s8"></a>

**以 nuc 上的源文件为准**，hpc 上的副本只用于运行，不要直接在 hpc 上改。

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）：同步源文件并校验
scp -rq project2-1 hpc:/mnt/rs-nyc2-slurm/rshue/
ssh hpc "chmod +x /mnt/rs-nyc2-slurm/rshue/project2-1/*.py /mnt/rs-nyc2-slurm/rshue/project2-1/*.sh"
for f in allreduce_bench.py allreduce.sbatch run_all.sh; do
  md5sum project2-1/$f | cut -c1-32
  ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project2-1/$f" | cut -c1-32
done

# 作业跑完后：把日志取回 nuc（只拷 logs/，方向与上面相反，不要拷整个目录）
scp -rq hpc:/mnt/rs-nyc2-slurm/rshue/project2-1/logs project2-1/
for f in project2-1/logs/*; do
  b=$(basename $f)
  [ "$(md5sum $f | cut -c1-32)" = "$(ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project2-1/logs/$b" | cut -c1-32)" ] && echo "OK  $b" || echo "DIFF $b"
done
```

改脚本后可用 `sbatch --test-only -N 3 allreduce.sbatch`（在 hpc 的 `project2-1/` 下）检查资源申请，它只校验，不会提交。改文档（本文件）只在 nuc 上，改前按约定备份到 `backup/`。

[↑ 返回目录](#toc)
