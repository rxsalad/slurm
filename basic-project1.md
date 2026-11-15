# project1：CPU 节点 PyTorch all_reduce 带宽测试 <a id="top"></a>

在自建 Slurm 集群 `rs-nyc2-hpc` 的 CPU 节点上，用 PyTorch `torch.distributed`（gloo，TCP）测 `all_reduce` 的耗时与带宽：节点数 1、2、3，张量大小 1、2、4 GiB。在 Host（集群 head，`ssh hpc`，`rshue` 身份）上用 `sbatch` 提交，作业在计算节点上跑。

- **状态**：2026-11-15 运行成功。首次运行（作业 75/76/77）因计算节点缺 `scontrol` / `srun` 失败，补装 `slurm-client` 后重跑（作业 80/81/82）全部 `COMPLETED`，结果见[第 8 节](#s8)。
- **相关文档**：集群与软件环境见 `basic-3-8vcpu-3-h100.md`；Slurm 原理见 `basic-3-8vcpu-3-h100-concepts.md`；gloo 的网卡坑见 `basic-concepts.md` 第 1.2 节；sbatch / srun / 环境变量的概念见其第 3 节。
- **文件位置**：源文件在 nuc 的 `/home/ubuntu/work/slurm/project1/`，运行副本在 hpc 的 `/mnt/rs-nyc2-slurm/rshue/project1/`（计算节点只读得到 NFS）。改源文件后必须同步到 hpc、运行产生的日志要取回 nuc，见[第 10 节](#s10)。

## 目录 <a id="toc"></a>

| 节 | 主题 | 一句话 |
|---|---|---|
| [1](#s1) | 文件与调用链 | 三个文件怎么串起来 |
| [2](#s2) | 快速开始 | 拷贝、提交、看结果 |
| [3](#s3) | 测试程序 `allreduce_bench.py` | 它怎么测、怎么算 |
| [4](#s4) | 作业脚本 `allreduce.sbatch` | 资源申请、`MASTER_ADDR`、环境变量、提交的那一行 |
| [5](#s5) | 关键概念与日志 | 概念索引（正文在 `basic-concepts.md` 第 3 节）；日志一个作业一个文件 |
| [6](#s6) | 查看作业状态与结果 | `squeue` / `sacct` / 日志怎么看、怎么判断成败 |
| [7](#s7) | 首次运行失败与修复 | 作业 75/76/77 的原因与补救 |
| [8](#s8) | 运行结果 | 作业 80/81/82 的数据与观察 |
| [9](#s9) | 已验证与未验证 | 哪些确认了，哪些还没有 |
| [10](#s10) | 修改与同步 | 源文件 nuc→hpc 同步；日志 hpc→nuc 取回 |

## 1. 文件与调用链 <a id="s1"></a>

三个文件是一条调用链：

```
run_all.sh  ──sbatch──▶  allreduce.sbatch  ──srun──▶  allreduce_bench.py
(批量提交)              (一个作业：资源 + 环境)        (在每个节点各跑一份的测试程序)
```

| 文件（`project1/`） | 作用 |
|---|---|
| `run_all.sh` | 依次提交 N=1、2、3 三个作业；作业用 `--dependency=afterany` 串行，不抢带宽 |
| `allreduce.sbatch` | 一个作业：向 Slurm 申请资源，算出并导出 `MASTER_ADDR` 等环境变量，用 `srun` 在每个节点各起一个进程 |
| `allreduce_bench.py` | 测试程序：初始化 gloo，对 1/2/4 GiB 张量做 `all_reduce`，计时、校验，rank 0 打印结果 |

**可调参数很少**：节点数用 `sbatch -N` 指定（`run_all.sh` 固定 1、2、3）；张量大小、预热次数、计时次数是 `allreduce_bench.py` 开头的三个常量（`SIZES_GB = (1, 2, 4)`、`WARMUP = 2`、`ITERS = 5`），要改就直接改；每节点固定 1 个进程。

[↑ 返回目录](#toc)

## 2. 快速开始 <a id="s2"></a>

脚本必须放在 **NFS** 上，计算节点才读得到（家目录是各节点本地盘）：

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq project1 hpc:/mnt/rs-nyc2-slurm/rshue/

# 在 Host（ssh hpc）上
cd /mnt/rs-nyc2-slurm/rshue/project1
bash run_all.sh                       # 提交 N=1、2、3 三个作业，打印各自作业号
squeue                                # 看排队 / 运行
tail -f logs/allreduce-<作业号>.out    # 实时看某个作业
sacct -j <作业号> -X -o JobID,State,Elapsed,NodeList,ExitCode   # 结束后看成败
```

只跑某一个规模：`mkdir -p logs && sbatch -N 2 allreduce.sbatch`。CPU 节点只有 3 台，`-N 4` 以上会被 Slurm 拒绝。

**全部跑完约需 10 分钟**（作业 80 / 81 / 82 分别约 6 秒 / 4 分 13 秒 / 5 分 25 秒），耗时主要在 2、3 节点的 4 GiB 那一档。

[↑ 返回目录](#toc)

## 3. 测试程序 `allreduce_bench.py` <a id="s3"></a>

由 `allreduce.sbatch` 里的 `srun` 在每个节点各起一份。流程：初始化进程组 → 对每个大小先预热再计时 → 校验结果 → rank 0 打印结果表。

| 步骤 | 做法 | 为什么 |
|---|---|---|
| rank / world | 读 `SLURM_PROCID`、`SLURM_NTASKS` | 由 `srun` 注入，每个进程各不相同（`basic-concepts.md` 第 3.4 节） |
| 初始化 | `init_process_group("gloo", init_method="tcp://MASTER_ADDR:MASTER_PORT")`，超时 10 分钟 | rank 0 在该地址监听，其余 rank 连过来，之后 gloo 两两建立 TCP 连接 |
| buffer | 只按最大大小（4 GiB）分配一块 float32，较小的大小取前缀视图 | 避免反复分配几 GiB 内存 |
| 填充 | 每轮 `x.fill_(rank + 1)`，在计时之外 | `all_reduce` 是就地求和，上一轮结果会污染下一轮 |
| 计时 | 每轮先 `barrier` 对齐，只计 `all_reduce` 本身；单次耗时再对所有 rank 取 **MAX** | 不让"等最晚的 rank"算进耗时；有效耗时取最慢者 |
| 预热 | 每个大小先跑 `WARMUP=2` 次，丢弃；再计时 `ITERS=5` 次取平均 | 首次通信要建连接、触碰内存页，会偏慢 |
| 校验 | 最后一轮检查所有元素是否等于 `W(W+1)/2`（rank r 填 `r+1`，求和） | 小整数在 float32 里精确，可直接用 `==` |
| 输出 | 只有 rank 0 打印逐轮耗时和结果表 | 避免重复 |

**指标定义**（沿用 `nccl-tests` 的约定）：

| 列 | 含义 |
|---|---|
| `avg(s)` / `best(s)` | 计时 5 次的平均 / 最短耗时（每次是各 rank 中最慢的） |
| `algbw` | 张量字节数 ÷ 平均耗时，单位 GB/s（1e9） |
| `busbw` | `algbw × 2(N-1)/N`，ring all_reduce 里每个字节要在链路上走 `2(N-1)/N` 倍，乘上它才能在不同节点数之间比较 |
| `check` | `OK` / `FAIL` |

**两个注意**：
- **只有 1 个进程时（`-N 1`）`all_reduce` 是空操作**，没有任何数据收发，耗时约 0，算出的带宽没有意义。程序对这种情况显示 `n/a` 并提示忽略；**要看通信性能请看 2 个及以上节点**；
- **校验失败只是在表里显示 `FAIL`，不会改变退出码**：作业状态仍是 `COMPLETED`，所以判断成败要看日志里的 `check` 列，不能只看 `sacct`。

[↑ 返回目录](#toc)

## 4. 作业脚本 `allreduce.sbatch` <a id="s4"></a>

### 4.1 资源申请（`#SBATCH`）

| 指令 | 值 | 说明 |
|---|---|---|
| `--partition` | `cpu` | 只用 CPU 分区（`rs-nyc2-8vcpu-[1-3]`），**不会占用 GPU 节点** |
| `--nodes` | 1 | 默认值，提交时的 `-N` 覆盖它 |
| `--ntasks-per-node` | 1 | 每节点 1 个进程，总进程数 = 节点数 |
| `--cpus-per-task` | 8 | 整个节点的 8 个核 |
| `--mem` | 13G | 每节点内存；节点可用约 15000 MB，4 GiB 张量加通信缓冲够用 |
| `--time` | 00:30:00 | 运行上限，超时 Slurm 终止作业 |
| `--output` | `logs/allreduce-%j.out` | 日志，`%j` 换成作业号；**`logs/` 必须事先存在**（`run_all.sh` 会建），否则作业直接失败且没有日志 |

`#SBATCH` 行必须写在第一条可执行命令之前，否则被忽略；命令行上的同名选项（如 `-N`）优先。

### 4.2 脚本做的事

| 步骤 | 做法 | 为什么 |
|---|---|---|
| 回到提交目录 | `cd "$SLURM_SUBMIT_DIR"` | Slurm 会把脚本复制到别处执行，不 `cd` 回来就找不到 `allreduce_bench.py` |
| 找 rank 0 | `scontrol show hostnames "$SLURM_JOB_NODELIST" \| head -n1` | 展开节点列表，第一个节点就是 rank 0 所在节点 |
| `MASTER_ADDR` | 从该节点 `/etc/hosts` 取名字匹配、IP 不以 `127.` 开头的那一行 | 必须是**内网 IP**，不能写主机名：本机主机名会解析成 `127.0.1.1`，别的节点连不上 |
| `MASTER_PORT` | `20000 + SLURM_JOB_ID % 20000` | 每个作业端口不同，避免相邻作业撞端口 |
| `GLOO_SOCKET_IFNAME=eth1` | 必须设 | 让 gloo 走 VPC 内网网卡；不设会 `Connection refused`（`basic-concepts.md` 第 1.2 节） |
| `OMP_NUM_THREADS=8` | 与 `--cpus-per-task` 一致 | 避免线程数与 cgroup 限制不一致 |
| 启动 | `srun python3 allreduce_bench.py` | 在所有分到的节点上各起一个进程；不用 `srun` 就只会在第一个节点跑 1 个进程 |

脚本里的 `scontrol`、`srun` 是在**计算节点**上被调用的，所以计算节点必须装 `slurm-client`（第 7 节）。

### 4.3 `run_all.sh` 里的 `sbatch` 那一行

```bash
prev=$(sbatch --parsable ${prev:+--dependency=afterany:$prev} -N $n allreduce.sbatch)
```

格式是 `sbatch [选项...] 脚本文件`：最后的 `allreduce.sbatch` 是脚本文件名，不是选项。

| 选项 | 含义 |
|---|---|
| `-N $n` | 申请 n 个节点，覆盖脚本里的 `--nodes=1`，所以同一个脚本能跑出三种规模 |
| `--parsable` | 只输出作业号，方便存进变量 |
| `--dependency=afterany:<作业号>` | 等指定作业结束（成败都算）再开始，三个作业串行 |
| `${prev:+...}` | bash 语法：`prev` 非空才展开；第一轮为空，`--dependency` 整个消失 |

`cd "$(dirname "$0")"` 是 bash 的写法，与 Slurm 无关（`$0` 是脚本自己的路径）；`run_all.sh` 是直接用 bash 执行的，所以可以用它。

### 4.4 提交之后，Slurm 做了什么

作业从提交到结束的 7 个阶段（入队、分配资源、在第一个节点运行脚本、`srun` 启动 step、清理）见 `basic-concepts.md` 第 3.3 节；`srun` 启动任务的细节见第 3.6 节。本文第 6 节教怎么用 `squeue` / `sacct` 看到这些阶段。

[↑ 返回目录](#toc)

## 5. 关键概念与日志 <a id="s5"></a>

### 5.1 概念索引

sbatch / srun 的分工、作业脚本在哪里执行、环境变量三类、Slurm 与 bash 的界线、直接 `srun` 与 `sbatch` + `srun` 的对比，已移到 `basic-concepts.md` 第 3 节（通用概念集中放在那里）：

| 想了解 | 看 |
|---|---|
| 为什么要 `sbatch` + `srun`，只写 `python3` 会怎样 | `basic-concepts.md` 第 3.1 节 |
| 脚本在哪个节点执行，为什么命令要在计算节点上存在 | 第 3.2 节 |
| 提交之后 Slurm 做了什么（入队、分配、运行、清理的 7 个阶段） | 第 3.3 节 |
| `SLURM_PROCID`、`SLURM_NTASKS` 等变量谁设置、`srun` 怎么知道起几个进程 | 第 3.4 节 |
| `$(dirname "$0")` 是谁的写法，为什么用 `SLURM_SUBMIT_DIR` | 第 3.5 节 |
| `srun` 执行后 Slurm 具体做了什么（step、凭证、任务启动、输出转发） | 第 3.6 节 |
| 直接 `srun` 与 `sbatch` + `srun` 的区别，本项目为什么选后者 | 第 3.7 节 |
| 在 head 上和在计算节点上跑 `srun` 有什么区别 | 第 3.8 节 |

### 5.2 日志：一个作业一个文件

一个作业只有**一个**日志文件 `logs/allreduce-<作业号>.out`，作业里所有进程的输出都汇集写进去，不是每个节点一个；标准错误默认也写进同一文件。每个 rank 启动时各打印一行 `[rank N/总数] host=...`（顺序不固定），逐轮耗时和结果表只由 rank 0 打印。N=1、2、3 三个作业各有自己的文件。

[↑ 返回目录](#toc)

## 6. 查看作业状态与结果 <a id="s6"></a>

在 Host 上，先 `cd /mnt/rs-nyc2-slurm/rshue/project1`：

```bash
squeue                                   # 排队中 / 运行中的作业（已结束的看不到）
sacct -j 80,81,82 -X -o JobID,JobName,State,Elapsed,NodeList,ExitCode   # 作业最终状态
cat logs/allreduce-<作业号>.out           # 作业输出：结果表，失败时的报错也在这里
tail -f logs/allreduce-<作业号>.out       # 运行中实时跟踪
scancel <作业号>                          # 取消作业
```

| 命令 | 能看到什么 | 注意 |
|---|---|---|
| `squeue` | 排队（`PD`）和运行（`R`）的作业，`NODELIST(REASON)` 列显示节点或排队原因 | **作业结束后就看不到了**，所以结束后它是空的 |
| `sacct -j <作业号> -X` | 结束后的历史：`State`、`Elapsed`、`NodeList`、`ExitCode` | 记录写入有约 20 秒延迟；`-X` 只显示作业本身，不列步骤 |
| `logs/allreduce-<作业号>.out` | 程序输出，失败时的报错 | 一个作业一个文件 |
| `scontrol show job <作业号>` | 作业详情 | 只在结束后几分钟内查得到，之后以 `sacct` 为准 |

**`squeue` 的 `ST` 列（作业状态）**：

| 代码 | 全称 | 含义 |
|---|---|---|
| `PD` | Pending | 排队中，还没开始运行 |
| `R` | Running | 正在运行 |
| `CG` | Completing | 正在收尾，进程刚结束、在清理资源 |
| `CD` | Completed | 成功结束（`squeue` 里很快消失，用 `sacct` 看） |
| `F` / `CA` / `TO` / `OOM` | Failed / Cancelled / Timeout / Out Of Memory | 失败 / 被取消 / 超时 / 内存超限被杀 |

`PD` 时 `NODELIST(REASON)` 是**排队原因**：`(Dependency)` 在等依赖的作业；`(Resources)` 资源不够；`(Priority)` 前面还有优先级更高的作业。`bash run_all.sh` 之后常见的画面：

```
JOBID PARTITION  NAME   USER ST   TIME NODES NODELIST(REASON)
   82       cpu allreduc rshue PD   0:00     3 (Dependency)
   81       cpu allreduc rshue  R   0:19     2 rs-nyc2-8vcpu-[1-2]
```

N=1 的作业已结束所以不在队列里；81（N=2）在跑；82（N=3）是 `PD (Dependency)`——`run_all.sh` 让它等 81 结束，不是资源不够，也不是卡住。

**`sacct` 里的行 = 作业 + 作业步骤**（不加 `-X` 时分行列出）：

| 行 | 含义 |
|---|---|
| `82` | 作业本身 |
| `82.batch` | 批处理步骤：`allreduce.sbatch` 这个脚本自己在第一个节点上的运行 |
| `82.0` | `srun` 启动的步骤，即真正跑 `allreduce_bench.py` 的那一步（第二次 `srun` 是 `.1`），占用作业分到的全部节点 |

失败的作业 75 只有 `75` 和 `75.batch` 两行：脚本在 `scontrol` 处就失败了，没有执行到 `srun`，所以没有 `75.0`。成功的作业 80/81/82 都有 `.batch` 和 `.0`。

**怎么判断成败**：
- `State=COMPLETED`、`ExitCode=0:0`，**且**日志末尾结果表里 `check` 列全是 `OK`，才算成功（校验失败不改变退出码，见第 3 节）；
- `ExitCode` 格式是 `退出码:信号`：`127:0` 脚本里有命令找不到；`1:0` 一般是程序报错，看日志里的 Python 堆栈；`0:9` 或 `OUT_OF_MEMORY` 被内存限制杀掉；`TIMEOUT` 超过 `--time`；
- 汇总结果：`grep -A6 "=== 结果" logs/allreduce-*.out`；
- 内存：本集群没有开作业内存统计，`sacct` 的 `MaxRSS` 为空，只能看有没有被 `OUT_OF_MEMORY` 杀掉。

[↑ 返回目录](#toc)

## 7. 首次运行失败与修复 <a id="s7"></a>

**2026-11-15 首次运行（`bash run_all.sh`）：三个作业全部失败。**

| 作业号 | 节点数 | 状态 | 耗时 | 退出码 |
|---|---|---|---|---|
| 75 | 1 | FAILED | 0 s | 127 |
| 76 | 2 | FAILED | 1 s | 127 |
| 77 | 3 | FAILED | 0 s | 127 |

三个日志（`logs/allreduce-75/76/77.out`，仍保留）都只有一行：

```
/var/lib/slurm/slurmd/job00075/slurm_script: line 41: scontrol: command not found
```

**原因**：作业脚本在**计算节点**上执行（`basic-concepts.md` 第 3.2 节），而计算节点当时只装了 `slurmd`，**没有 `scontrol`，也没有 `srun`**（head 上有：它们在 `slurm-client` 包里，被 `slurmctld` 依赖而自动装上；`slurmd` 不依赖它，所以计算节点没有）。脚本里的 `scontrol show hostnames` 先失败，即使绕过它，最后的 `srun` 也会失败。这是集群搭建时的缺口：`basic-3-8vcpu-3-h100.md` 第 3.1 节的装包表里计算节点只列了 `slurmd`，当时没有人在计算节点上跑过需要这些命令的脚本。

**修复**：采用主流做法，在 6 台计算节点用 root 补装 `slurm-client`（23.11.4-1.2ubuntu5，与集群版本一致）。该包只有命令、没有守护进程，不改变 `slurmd` 行为，不需要重启服务，也不需要额外配置（命令按本机 `/etc/slurm/slurm.conf` 找 head，用已有的 MUNGE 认证）。验证：6 台 `which srun sbatch scontrol squeue` 都有，`slurmd` 仍 `active`；`rshue` 在计算节点上 `scontrol ping` 返回 `Slurmctld(primary) at rs-nyc2-0 is UP`。集群文档 `basic-3-8vcpu-3-h100.md` 第 3.1 节和 `basic-3-8vcpu-3-h100-concepts.md` 第 1 节已同步。补装后重跑即成功（第 8 节）。

[↑ 返回目录](#toc)

## 8. 运行结果 <a id="s8"></a>

2026-11-15，作业 80 / 81 / 82 依次由 `run_all.sh` 提交，`sacct` 全部 `COMPLETED`、`ExitCode 0:0`，各有 `.batch` 和 `.0` 两个子行；日志里 `check` 列全是 `OK`。环境：CPU 节点 `rs-nyc2-8vcpu-[1-3]`，每节点 1 个进程，PyTorch 2.15.0+cpu，gloo，`GLOO_SOCKET_IFNAME=eth1`，每节点 `--mem=13G`；预热 2 次、计时 5 次，下表耗时为 5 次平均。

| 节点数 | 作业 | 总耗时 | 1 GiB | 2 GiB | 4 GiB | algbw（GB/s） | busbw（GB/s） |
|---|---|---|---|---|---|---|---|
| 1 | 80 | 6 s | ≈0 | ≈0 | ≈0 | 无意义 | 无意义 |
| 2 | 81 | 4 m 13 s | 5.04 s | 9.98 s | 19.9 s | 0.213 ~ 0.216 | 0.213 ~ 0.216 |
| 3 | 82 | 5 m 25 s | 6.46 s | 12.9 s | 25.9 s | 0.166 | 0.221 ~ 0.222 |

**观察**：
- **耗时与张量大小成正比**（1/2/4 GiB 约 5/10/20 s），带宽稳定；预热轮与计时轮几乎一样，波动在 2% 以内；
- **2 节点与 3 节点的 `busbw` 几乎相同**（约 0.216 对 0.222 GB/s）：符合 ring all_reduce 的预期——链路速度是瓶颈，节点增多后 `algbw` 下降（0.215→0.166）而 `busbw` 不变，说明这个指标适合跨规模比较；
- **带宽很低**：约 0.22 GB/s（≈1.8 Gbit/s）。瓶颈在 VPC 网络还是在 gloo 本身，**尚未判断**；要区分需用 `iperf3` 测节点间原始 TCP 带宽作对比；
- **内存**：4 GiB 张量在 2、3 节点下 `--mem=13G` 都没被杀，够用；
- **作业 80（1 节点）当时显示的带宽是错的，应忽略**：打印的 `algbw` 为 12796 ~ 42933 GB/s，是因为 1 个进程时 `all_reduce` 是空操作（耗时约 0），**并非"内存归约基线"**。之前文档和脚本里的这个说法有误，已更正；脚本也已改为对 1 个进程显示 `n/a`（第 3 节）。该改动在作业 80 之后才做，**尚未重跑验证**。

本集群**没有 InfiniBand**，走 VPC 内网 TCP，带宽不代表 HPC 网络水平。

[↑ 返回目录](#toc)

## 9. 已验证与未验证 <a id="s9"></a>

**已验证（作业 80 / 81 / 82）**：
- `MASTER_ADDR` 取内网 IP、`GLOO_SOCKET_IFNAME=eth1`、`srun` 在每个节点起 1 个进程并注入 `SLURM_PROCID` / `SLURM_NTASKS`，gloo 跨 2、3 节点初始化与 `all_reduce` 均正常；
- 1/2/4 GiB 单张量（元素数最大 2^30）的 gloo `all_reduce` 可行，结果校验通过；
- `--dependency=afterany` 把三个作业串行执行（82 在 81 结束后才开始）；
- 日志合并：一个作业一个日志文件，各 rank 启动行都在里面，结果表只由 rank 0 打印；
- 作业只用 CPU 节点（`NodeList` 均为 `rs-nyc2-8vcpu-*`），没有占用 GPU 节点。

**未验证 / 后续**：
- 带宽瓶颈归因（网络还是 gloo）：需 `iperf3` 对比，要在计算节点上装 `iperf3`；
- 单进程场景的 `n/a` 显示：脚本改动后未重跑 `-N 1`；
- 校验失败（`FAIL`）时作业仍显示 `COMPLETED`：这是代码如此，未构造失败场景验证；
- 只测了每节点 1 个进程；每节点多进程、更大的节点数未测。

[↑ 返回目录](#toc)

## 10. 修改与同步 <a id="s10"></a>

### 10.1 源文件：nuc → hpc

**以 nuc 上的源文件为准**，hpc 上的副本只用于运行，不要直接在 hpc 上改。改完 `project1/` 下任何文件（含脚本）后，立即同步并校验：

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq project1 hpc:/mnt/rs-nyc2-slurm/rshue/
ssh hpc "chmod +x /mnt/rs-nyc2-slurm/rshue/project1/*.py /mnt/rs-nyc2-slurm/rshue/project1/*.sh"

# 校验：两边 md5 应一致
for f in allreduce_bench.py allreduce.sbatch run_all.sh; do
  md5sum project1/$f | cut -c1-32
  ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project1/$f" | cut -c1-32
done
```

- 改脚本后可用 `sbatch --test-only -N 3 allreduce.sbatch`（在 hpc 的 `project1/` 下）检查 `#SBATCH` 和资源申请是否合法：它只校验并估算调度，不会真的提交；
- 改文档（本文件）只在 nuc 上，不用同步到 hpc；改文档前按约定备份到 `backup/`。

### 10.2 日志：hpc → nuc

作业在 hpc 上运行，日志（`logs/allreduce-<作业号>.out`）产生在 hpc 的 NFS 上。要在 nuc 上留档或分析，**反向拷回**（方向与 10.1 相反，只拷 `logs/`，不碰源文件）：

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq hpc:/mnt/rs-nyc2-slurm/rshue/project1/logs project1/

# 校验：两边 md5 应一致（每个文件）
for f in project1/logs/*; do
  b=$(basename $f)
  [ "$(md5sum $f | cut -c1-32)" = "$(ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project1/logs/$b" | cut -c1-32)" ] && echo "OK  $b" || echo "DIFF $b"
done
```

- 这是一次性的复制，hpc 上的 `logs/` 原样保留；每次新跑完作业后需要重新执行；
- 同名文件会被覆盖（作业号不重复，所以同名文件内容不会变，只有作业还在运行时拷到的是不完整的版本，**等作业结束后再拷**）；
- 2026-11-15 已拷回 6 个日志：`allreduce-75/76/77.out`（首次失败）、`allreduce-80/81/82.out`（成功），md5 全部一致；
- 注意方向：10.1 的 `scp -rq project1 hpc:...` 会把 nuc 上的 `logs/` 一并带到 hpc，内容相同，没有影响；但**不要用 10.2 的命令拷整个 `project1`**，那样会用 hpc 上的副本覆盖 nuc 上的源文件。

[↑ 返回目录](#toc)
