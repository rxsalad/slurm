# project2-2：用 MPI 体系发起任务（mpirun 与 srun --mpi=pmix） <a id="top"></a>

[project2-1](basic-project2-1.md) 的延伸：**关注"任务是怎么被创建出来的"，不关注性能**。在 Slurm + Open MPI 的集群上，MPI 任务有几种主流的创建方式；本项目把本集群**支持的**两种（`mpirun`、`srun --mpi=pmix`）各跑一遍，把**不支持的**三种（`srun --mpi=pmi2`、不带 `--mpi` 的 `srun`、`mpirun` 经 ssh）留成可复现的反面例子，并演示同一个 NCCL 测试程序（project2-1 的 `allreduce_bench.py`，一字不改）如何被这两种方式发起。在 Host（集群 head，`ssh hpc`，`rshue` 身份）上用 `sbatch` 提交，作业在 GPU 节点上跑。

- **状态**：2026-11-15 运行成功。5 个作业（102–106）全部 `COMPLETED`、`ExitCode=0:0`：`mpirun` 与 `srun --mpi=pmix` 两种方式在 2、3 个节点上都能发起最小 MPI 程序和 NCCL 测试（校验全部 `OK`），三种反面例子按预期失败。结果见[第 7 节](#s7)，已验证与未验证见[第 8 节](#s8)；支持情况（第 3 节）来自先前的探测作业 96。
- **相关文档**：MPI 任务创建方式的原理与主流做法见 `basic-concepts.md` 第 4 节；`allreduce_bench.py` 的来历与平台无关设计见 `basic-project2-1.md`；NCCL 与网卡变量见 `basic-concepts.md` 第 1.2 节；sbatch / srun 概念见其第 3 节。
- **文件位置**：源文件在 nuc 的 `/home/ubuntu/work/slurm/project2-2/`，运行副本在 hpc 的 `/mnt/rs-nyc2-slurm/rshue/project2-2/`。改源文件后必须同步到 hpc、日志要取回 nuc，见[第 9 节](#s9)。

## 目录 <a id="toc"></a>

| 节 | 主题 | 一句话 |
|---|---|---|
| [1](#s1) | 目的与方案 | 要回答什么，两部分各做什么 |
| [2](#s2) | 文件与调用链 | 六个文件、五个作业 |
| [3](#s3) | 本集群支持哪些方式 | 探测作业 96 的结果：两种支持，三种不支持 |
| [4](#s4) | 第一部分：最小 MPI 程序 | `hello_mpi.c`、`hello.sbatch`，看各方式设了哪些变量 |
| [5](#s5) | 第二部分：发起 NCCL 测试 | `mpi_env.sh` 翻译层，`bench.sbatch` 的写法 |
| [6](#s6) | 快速开始 | 拷贝、提交、看结果 |
| [7](#s7) | 运行结果 | 作业 102–106 的输出，两种方式的差别，Slurm 眼里的 step，反面例子 |
| [8](#s8) | 已验证与未验证 | 哪些确认了，哪些还没有 |
| [9](#s9) | 修改与同步 | 源文件 nuc→hpc；日志 hpc→nuc；临时目录 |

## 1. 目的与方案 <a id="s1"></a>

**要回答的问题**：在这个集群上，MPI 任务有哪些创建方式可用？各自设置了哪些"我是第几个"的变量？一个平台无关的 PyTorch/NCCL 程序，怎么用 MPI 体系的启动器发起？

**为什么 PyTorch 作业也要关心 MPI**：标准 PyTorch 没有 MPI 通信后端，GPU 之间的通信用 NCCL。但 `mpirun` / `srun --mpi=pmix` 仍是常见的**进程启动器**，MPI 在这里只负责把进程起起来并"接线"（`basic-concepts.md` 第 4 节）。

**两部分**：

| 部分 | 做什么 | 看什么 |
|---|---|---|
| **一：最小 MPI 程序** | 一个很小的 C 程序，用两种方式发起 | rank、`MPI_Allreduce` 能否算对、各体系设置的变量（`OMPI_COMM_WORLD_RANK`、`PMIX_RANK`、`SLURM_PROCID`……） |
| **二：发起 NCCL 测试** | 用同样两种方式发起 `allreduce_bench.py`，中间加一个翻译脚本 | 同一份 Python 程序，换发起方式只改翻译层；校验通过即可，**带宽不是目的** |

**不关注性能**：只跑 N=2、3，各一次，不重复、不对比带宽。

[↑ 返回目录](#toc)

## 2. 文件与调用链 <a id="s2"></a>

```
run_all.sh ──sbatch──▶ hello.sbatch    ──▶ ① mpirun            ──▶ hello_mpi            （第一部分）
(批量提交)             (-N 2、-N 3)         ② srun --mpi=pmix   ──▶ hello_mpi

           ──sbatch──▶ bench.sbatch    ──▶ ① mpirun            ──▶ mpi_env.sh ──▶ allreduce_bench.py（第二部分）
                       (-N 2、-N 3)         ② srun --mpi=pmix   ──▶ mpi_env.sh ──▶ allreduce_bench.py

           ──sbatch──▶ negative.sbatch ──▶ 三种预期失败的方式                                     （反面例子）
```

| 文件（`project2-2/`） | 作用 |
|---|---|
| `hello_mpi.c` | 最小 MPI 程序：打印 rank / size / 主机名，做一次 `MPI_Allreduce` 校验，打印各体系的 rank 变量（`HELLO_ENV=1` 时再列出 `PMIX_*` 等） |
| `hello.sbatch` | 作业：编译 `hello_mpi.c`，依次用 `mpirun`、`srun --mpi=pmix` 发起（**不申请 GPU**） |
| `mpi_env.sh` | 翻译层：把 `OMPI_COMM_WORLD_*` / `PMIX_RANK` / `SLURM_*` 翻译成 `RANK` / `WORLD_SIZE` / `LOCAL_RANK`，再 `exec python3 allreduce_bench.py` |
| `allreduce_bench.py` | **project2-1 的拷贝，一字未改**（md5 `909d8985660f0d203ebee4b9cd8f3fb9`，与 `project2-1/` 下的一致） |
| `bench.sbatch` | 作业：申请 GPU，导出 `MASTER_ADDR` / `NCCL_*`，依次用 `mpirun`、`srun --mpi=pmix` 发起 `mpi_env.sh` |
| `negative.sbatch` | 作业：依次运行三种**预期失败**的方式，记录报错；作业本身以 0 退出 |
| `run_all.sh` | 依次提交 5 个作业（hello N=2/3、bench N=2/3、negative N=2），`afterany` 串行 |

[↑ 返回目录](#toc)

## 3. 本集群支持哪些方式 <a id="s3"></a>

2026-11-15 的探测作业（作业 96，GPU 分区 2 个节点、每节点 1 个 rank，同一个最小 MPI 程序；完整日志见 `logs/probe-96.out`）：

| 方式 | 结果 | 依据 |
|---|---|---|
| **`mpirun`（sbatch 里）** | ✅ 支持 | 2 个 rank 分别在 `h100x1-1`、`h100x1-2`，`MPI_Allreduce` = 3，等于期望值 |
| **`srun --mpi=pmix`** | ✅ 支持 | 同上，`PMIX_RANK` 为 0、1，`SLURM_PROCID` 与 rank 一致 |
| `srun --mpi=pmi2` | ❌ 不支持 | `MPI_Init` 报错 `OMPI was not built with SLURM's PMI support` |
| `srun`（不带 `--mpi`） | ❌ 不支持 | 同样的报错，退出码 1 |
| `mpirun` 经 ssh（`--mca plm rsh`） | ❌ 目前不行 | `rshue@h100x1-2: Permission denied (publickey)`，节点之间没有免密 ssh |

**配置依据**：Open MPI 4.1.6（Ubuntu 软件包），编译参数带 `--with-slurm`、`--with-pmix=...`，**没有 `--with-pmi`**，所以不支持 PMI2；系统的 PMIx 是 5.0.1，与 Slurm 的 `pmix_v5` 插件对得上；`srun --mpi=list` 列出 `none`、`pmi2`、`cray_shasta`、`pmix`。

**探测中的几个现象**：
- `mpirun` 下 `SLURM_PROCID` 两个 rank **都是 0**：它属于启动 `orted` 的那个任务，**不是 MPI rank**，所以翻译脚本不能用它；`OMPI_COMM_WORLD_RANK` 和 `PMIX_RANK` 都正确；
- `srun --mpi=pmix` 下 `OMPI_COMM_WORLD_RANK` **没有**，`PMIX_RANK` 和 `SLURM_PROCID` 正确；
- 所以 **`PMIX_RANK` 在两种支持的方式下都有**，翻译脚本统一用它（优先用 `OMPI_COMM_WORLD_RANK`）；
- 不带 `--mpi` 时，Open MPI 检测到被 `srun` 直接启动但没有 PMI 服务，直接退出，**不是**退化成"每个进程自成一个 rank 0"；
- `mpirun` 不设、设 `OMPI_MCA_btl_tcp_if_include=eth1` / `oob_tcp_if_include=eth1` 都成功（2 节点，探测作业）；本项目设上，3 节点也跑通（作业 103、105）；3 节点不设是否可行未测。

没测的：CPU 分区上是否一样（同一套软件包，但没跑）；让节点之间能免密 ssh（要改节点的 ssh 配置，需要你决定）。

[↑ 返回目录](#toc)

## 4. 第一部分：最小 MPI 程序 <a id="s4"></a>

`hello_mpi.c`（C，`mpicc` 编译）每个 rank 打印一行：

```
rank 1/2 host=rs-nyc2-h100x1-2 allreduce=3 expect=3 OK | OMPI_RANK=1 PMIX_RANK=1 PMI_RANK=- SLURM_PROCID=0
```

| 字段 | 含义 |
|---|---|
| `rank r/s` | `MPI_Comm_rank` / `MPI_Comm_size`，MPI 自己的编号 |
| `allreduce` / `expect` / `OK` | 每个 rank 贡献 `r+1` 求和，应为 `s(s+1)/2`；算对说明 rank 之间真的连通了 |
| `OMPI_RANK`、`PMIX_RANK`、`PMI_RANK`、`SLURM_PROCID` | 各体系设置的"我是第几个"，`-` 表示没设 |

`hello.sbatch` 设了 `HELLO_ENV=1`，所以每个 rank 还会列出自己环境里的 `PMIX_*`、`OMPI_COMM_WORLD_*` 和部分 `SLURM_*` 变量，用来直观看到"谁设置了什么"（PMIx 服务端的 socket 路径等）。**没有 GPU 参与**，所以这个作业没有申请 GPU。

**每一步的退出码都会打印**，任何一种方式失败，整个作业以非 0 退出，不会静默。

**想看 `mpirun` 怎么去其他节点起进程**：提交时设 `PLM_VERBOSE=1`（`PLM_VERBOSE=1 sbatch -N 3 hello.sbatch`），`hello.sbatch` 会给 `mpirun` 加 `--mca plm_base_verbose 10`，日志里搜 `final top-level argv` 就是它调用的 `srun` 命令。输出很长，平时不开。2026-11-15 跑过一次（作业 108，日志 `logs/hello-108.out`），结果见 `basic-concepts.md` 第 4.5 节。

[↑ 返回目录](#toc)

## 5. 第二部分：发起 NCCL 测试 <a id="s5"></a>

`allreduce_bench.py` 只认 `RANK` / `WORLD_SIZE` / `LOCAL_RANK` / `MASTER_ADDR` / `MASTER_PORT`（`basic-project2-1.md` 第 4 节）。`mpirun` 和 `srun --mpi=pmix` 设的是别的变量，所以中间放一个翻译脚本 `mpi_env.sh`，**换发起方式只改它，不改 Python**。

**翻译规则**：

| 变量 | 来源（先 Open MPI，后 PMIx / Slurm） | 说明 |
|---|---|---|
| `RANK` | `OMPI_COMM_WORLD_RANK`，否则 `PMIX_RANK` | 两种方式下 `PMIX_RANK` 都有（探测实测）；不用 `SLURM_PROCID` |
| `WORLD_SIZE` | `OMPI_COMM_WORLD_SIZE`，否则 `SLURM_NTASKS` | PMIx 没有直接给总数的变量 |
| `LOCAL_RANK` | `OMPI_COMM_WORLD_LOCAL_RANK`，否则 `SLURM_LOCALID` | 每节点 1 个 rank，恒为 0 |
| `MASTER_ADDR` / `MASTER_PORT` | 不翻译，由 `bench.sbatch` 导出 | 算法与 project2 相同；两种方式各用一个端口（作业端口 和 +1） |

缺任何一个必需变量，`mpi_env.sh` 报错退出（本地用环境变量模拟验证过三种情形，见第 8 节）。每个 rank 会往日志里写一行 `[mpi_env] host=... RANK=... WORLD_SIZE=... LOCAL_RANK=... MASTER=...`，便于核对。

**`bench.sbatch` 里两种方式的写法**：

| 方式 | 写法要点 |
|---|---|
| `mpirun` | `mpirun -np $SLURM_NTASKS --map-by ppr:1:node -x MASTER_ADDR -x MASTER_PORT -x NCCL_* ... mpi_env.sh`。**`-x` 逐个列出要带给远端 rank 的环境变量**（`mpirun` 不保证转发全部环境，这是标准写法）；另设 `OMPI_MCA_plm_slurm_args="--gpus-per-node=1"`，给 `mpirun` 内部用来起 `orted` 的那条 `srun` 加上 GPU 申请，否则 `orted` 所在的 step 可能没有 GPU，rank 继承它的设备权限会看不到卡（与 project2 里 `srun` 要显式写 `--gpus-per-node` 同理，已设置，实测中每个 rank 都看到了 H100；**没有做不设它的对照，所以不知道是否必要**） |
| `srun --mpi=pmix` | `srun --mpi=pmix --gpus-per-node=1 --kill-on-bad-exit=1 mpi_env.sh`。`srun` 默认把批处理脚本的环境整个带过去，不需要 `-x` |

**注意**：`allreduce_bench.py` 不是 MPI 程序（不调用 `MPI_Init`），通信靠 NCCL；MPI 在这里只是启动器。非 MPI 程序被 `mpirun` / `srun --mpi=pmix` 发起，实测中一切正常（校验通过，退出码 0）。

**NCCL 设置**与 project2 完全相同：`NCCL_SOCKET_IFNAME=eth1`、`NCCL_IB_TC=104`、`NCCL_DEBUG` 默认 `WARN`，并由程序写进日志。

[↑ 返回目录](#toc)

## 6. 快速开始 <a id="s6"></a>

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq project2-2 hpc:/mnt/rs-nyc2-slurm/rshue/

# 在 Host（ssh hpc）上
cd /mnt/rs-nyc2-slurm/rshue/project2-2
bash run_all.sh                       # 依次提交 5 个作业，打印各自作业号
squeue
cat logs/hello-<作业号>.out            # 第一部分
cat logs/bench-<作业号>.out            # 第二部分
cat logs/negative-<作业号>.out         # 反面例子
sacct -j <作业号> -o JobID,JobName,State,Elapsed,ExitCode    # 不加 -X，能看到每个 step
```

- 只跑一个：`mkdir -p logs && sbatch -N 2 hello.sbatch`（或 `bench.sbatch`、`negative.sbatch`）；
- **怎么看 Slurm 眼里的差别**：`sacct` 不加 `-X`。`mpirun` 下 Slurm 只看到启动 `orted` 的 step；`srun --mpi=pmix` 下每个 rank 都是一个 Slurm 任务；
- 成败：`hello` 和 `bench` 作业 `State=COMPLETED` 且 `ExitCode=0:0`，表示两种方式都成功；任何一种失败，作业以非 0 退出，日志里对应那一节有报错；`negative` 作业总是 `COMPLETED`，看日志里三节的 `[exit=...]`（预期都是非 0）；
- 耗时：hello 约 2 秒；bench 每个作业依次跑两种方式，N=2 约 2 分 21 秒、N=3 约 2 分 38 秒；negative 不到 1 秒。

[↑ 返回目录](#toc)

## 7. 运行结果 <a id="s7"></a>

2026-11-15，在 hpc 上执行 `bash run_all.sh`，5 个作业在 `gpu` 分区上串行执行，全部 `COMPLETED`、`ExitCode=0:0`。

| 作业 | 脚本 | 节点数 | 耗时 |
|---|---|---|---|
| 102 | `hello.sbatch` | 2 | 2 秒 |
| 103 | `hello.sbatch` | 3 | 2 秒 |
| 104 | `bench.sbatch` | 2 | 2 分 21 秒（两种方式各一次） |
| 105 | `bench.sbatch` | 3 | 2 分 38 秒 |
| 106 | `negative.sbatch` | 2 | < 1 秒 |

### 7.1 第一部分：最小 MPI 程序（作业 102、103）

两种方式在 2、3 个节点上都成功，每个 rank 的 `MPI_Allreduce` 结果都等于期望值（N=2 为 3，N=3 为 6），`OK`。作业 103（3 节点）里每个 rank 的 "我是第几个"：

| 方式 | rank 0 / 1 / 2 的 `OMPI_RANK` | `PMIX_RANK` | `SLURM_PROCID` |
|---|---|---|---|
| `mpirun` | 0 / 1 / 2 | 0 / 1 / 2 | **0 / 0 / 1**（不是 MPI rank） |
| `srun --mpi=pmix` | -（没设） | 0 / 1 / 2 | 0 / 1 / 2 |

作业 102（2 节点）里列出的环境变量，两种方式的差别：

| 变量 | `mpirun` | `srun --mpi=pmix` |
|---|---|---|
| `PMIX_NAMESPACE` | 数字（如 `600244225`） | `slurm.pmix.102.1`（含作业号和 step 号） |
| `PMIX_SERVER_TMPDIR` | `/tmp/ompi.<主机名>.<uid>/...`（Open MPI 自己内嵌的 PMIx 服务端） | `/var/lib/slurm/slurmd/pmix.102.1/`（`slurmstepd` 的 PMIx 服务端，在 slurmd 的目录下） |
| `PMIX_VERSION` | `5.0.1a1` | `5.0.1a1` |
| `PMIX_SERVER_URI*` | `tcp4://127.0.0.1:<端口>` | `tcp4://127.0.0.1:<端口>`（本机回环上的 TCP） |
| `PMIX_SECURITY_MODE` | `munge,native` | `munge,native` |
| `OMPI_COMM_WORLD_*`（`RANK`、`SIZE`、`LOCAL_RANK`…） | 有 | **没有** |
| `SLURM_NTASKS` / `SLURM_STEP_ID` | rank 0 是 2（批处理脚本的环境）；rank 1 是 **1**，`SLURM_STEP_ID=0`（启动 `orted` 的 step） | 都是 2，`SLURM_STEP_ID=1`（`srun` 的 step） |

**所以 `mpirun` 下 `SLURM_*` 的值是启动 `orted` 的那个 step 的，不是 MPI 作业的**（rank 1 的 `SLURM_NTASKS=1`、`SLURM_PROCID=0`）。`mpi_env.sh` 的 `WORLD_SIZE` 优先用 `OMPI_COMM_WORLD_SIZE`，正好避开了这个坑。

### 7.2 Slurm 眼里的 step（`sacct`，不加 `-X`）

作业 102：

| step | 名称 | NTasks | 节点 | 对应 |
|---|---|---|---|---|
| `102.batch` | `batch` | 1 | `h100x1-1` | 批处理脚本，`mpirun` 本身就在这里 |
| `102.0` | `orted` | **1** | **只有 `h100x1-2`** | `mpirun` 通过 `srun` 在**其余节点**起的守护进程；第一个节点的 `orted` 就是 `mpirun` 自己，不单独成 step |
| `102.1` | `hello_mpi` | **2** | `h100x1-[1-2]` | `srun --mpi=pmix`：每个 rank 是一个 Slurm 任务 |

`mpirun` 下 Slurm 只看到 `orted`，**看不到每个 rank**；`srun --mpi=pmix` 下每个 rank 都是 Slurm 任务。作业 104 同理：`104.0 orted`（1 个任务，1 分 34 秒）和 `104.1 mpi_env.sh`（2 个任务，47 秒）。

### 7.2.1 `mpirun` 的发起命令（作业 108，`PLM_VERBOSE=1`，3 节点）

`plm` 选中了 `slurm`（优先级 75，`rsh` 为 10），`mpirun` 调用的命令是：`srun --ntasks-per-node=1 --kill-on-bad-exit --mpi=none --external-launcher --nodes=2 --nodelist=rs-nyc2-h100x1-2,rs-nyc2-h100x1-3 --ntasks=2 orted -mca ess "slurm" ... -mca orte_hnp_uri "...;tcp://10.100.0.4:33735"`。`sacct`：`108.0 orted` NTasks=2（节点 2、3），`108.1 hello_mpi` NTasks=3。逐项解释见 `basic-concepts.md` 第 4.5 节。

### 7.3 第二部分：发起 NCCL 测试（作业 104、105）

四次运行（2 种方式 × 2 种规模）**都成功**，所有 `check` 都是 `OK`；`mpi_env.sh` 打印的 `[mpi_env]` 行里每个 rank 的 `RANK`、`WORLD_SIZE`、`LOCAL_RANK`、`MASTER` 都对（`MASTER` 是 rank 0 节点的内网 IP `10.100.0.4`，端口两种方式分别是作业端口和 +1）；每个 rank 的启动行都是 `gpu=NVIDIA H100 80GB HBM3`；程序里 `launcher=other`（不是 `torchrun`，符合预期）。

**带宽不是目的，仅记录**（`busbw`，GB/s，1 / 2 / 4 GiB）：

| 作业 | 规模 | `mpirun` | `srun --mpi=pmix` |
|---|---|---|---|
| 104 | N=2 | 0.572 / 0.579 / 0.579 | 1.213 / 1.208 / 1.218 |
| 105 | N=3 | 0.919 / 0.972 / 0.946 | 0.945 / 0.918 / 0.882 |

### 7.4 反面例子（作业 106）

| 方式 | 退出码 | 现象 | 与探测作业 96 对比 |
|---|---|---|---|
| `srun --mpi=pmi2` | 1 | `OPAL ERROR ... ext3x_client.c`，`OMPI was not built with SLURM's PMI support` | 一致 |
| `srun`（不带 `--mpi`） | 1 | 同样的报错 | 一致 |
| `mpirun` 经 ssh | 255 | `rshue@h100x1-2: Permission denied (publickey)` | 一致 |

### 7.5 观察

- **两种受支持的方式都能发起平台无关的 NCCL 程序**，`allreduce_bench.py` 一字未改，只靠 `mpi_env.sh` 翻译变量；
- `PMIX_RANK` 在两种方式下都有，作为统一的 rank 来源在 2、3 个节点上都对；
- Slurm 的视角差异（7.2）是两种方式最实质的区别：`mpirun` 只有 `orted` 一个 step；
- **有一处意外，记在这里但没有深究**：N=2 时 `mpirun` 的 `busbw` 只有 0.57 GB/s，约为 `srun --mpi=pmix`（1.21）的一半，也低于 project2 / project2-1 的 1.36–1.42；N=3 时两种方式接近（0.88–0.97）。这是一次运行，且 `mpirun` 在两种方式里先跑，没有重复。**一个未经验证的猜测**：Open MPI 的 `mpirun` 默认会绑核（进程数 ≤ 2 时绑到单个核，更多时绑到整个 socket），Python 进程只能用 1 个核，NCCL 走 TCP 需要 CPU 线程，就慢了；N=3 时绑到整个 socket，就恢复了。验证办法：在 `mpi_env.sh` 里打印 `os.sched_getaffinity(0)`，或者给 `mpirun` 加 `--bind-to none` 重跑。如果猜测成立，这就是"启动器会悄悄改变资源绑定"的一个实例；
- `srun --mpi=pmix` 的 N=2 结果（1.21）也比 project2 / project2-1（1.36–1.42）低约 13%，原因不明，同样是单次运行。

[↑ 返回目录](#toc)

## 8. 已验证与未验证 <a id="s8"></a>

**已验证**：

- 探测作业 96（2026-11-15）：支持情况，如第 3 节；
- 运行作业 102–106（2026-11-15）：
  - `mpirun` 与 `srun --mpi=pmix` 在 **2、3 个节点**上都能发起最小 MPI 程序，`MPI_Allreduce` 结果正确；
  - 同样两种方式能发起 NCCL 的 `allreduce_bench.py`，经 `mpi_env.sh` 翻译变量后校验全部通过，退出码 0；程序不是 MPI 程序（不调用 `MPI_Init`），两种启动器照常工作；
  - `PMIX_RANK` 作为统一的 rank 来源，在两种方式、2/3 节点下都对；`mpirun` 下 `SLURM_*` 是 `orted` step 的值（rank 1 的 `SLURM_NTASKS=1`），不能用；
  - `sacct` 里 `mpirun` 只有 `orted` step（1 个任务，只在非第一个节点），`srun --mpi=pmix` 的 step 里每个 rank 是一个任务；
  - 三种反面例子按预期失败，报错与探测一致；
  - 运行前：5 个脚本 `bash -n` 通过，`allreduce_bench.py` 与 project2-1 的 md5 一致，`mpi_env.sh` 本地模拟通过，`hello_mpi.c` 编译通过，文件同步到 hpc 后 md5 一致，`sbatch --test-only` 通过。

**未验证 / 后续**：

- **N=2 时 `mpirun` 的带宽只有一半**（7.5）：是否因为默认绑核没有验证；两种方式只各跑了一次，没有重复；
- `OMPI_MCA_plm_slurm_args="--gpus-per-node=1"` **是否必要**：已设置，rank 都看到 GPU，但没做不设的对照；
- `-x` 转发的变量：实测中 `MASTER_ADDR`、`MASTER_PORT`、`NCCL_*` 在远端 rank 上齐全（`[mpi_env]` 行和程序打印的设置行可证），没有逐个核对其余变量；
- 3 节点下 `mpirun` **不设**网卡变量是否可行（本项目设了）；
- CPU 分区、每节点多个 rank（本集群每节点 1 张 GPU，测不了多卡）、`mpirun` 经 ssh 配好免密后的行为；
- 4.2 里 PMIx 的内部流程（跨节点 `fence` 走哪条通道等）只看到了环境变量，没有看内部；
- 在 Kubernetes 等其他平台上运行：本项目只在 Slurm 上做过。

[↑ 返回目录](#toc)

## 9. 修改与同步 <a id="s9"></a>

**以 nuc 上的源文件为准**，hpc 上的副本只用于运行，不要直接在 hpc 上改。

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）：同步源文件并校验
scp -rq project2-2 hpc:/mnt/rs-nyc2-slurm/rshue/
ssh hpc "chmod +x /mnt/rs-nyc2-slurm/rshue/project2-2/*.sh /mnt/rs-nyc2-slurm/rshue/project2-2/*.py"
for f in allreduce_bench.py hello_mpi.c mpi_env.sh hello.sbatch bench.sbatch negative.sbatch run_all.sh; do
  md5sum project2-2/$f | cut -c1-32
  ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project2-2/$f" | cut -c1-32
done

# 作业跑完后：把日志取回 nuc（只拷 logs/，方向相反，不要拷整个目录）
scp -rq hpc:/mnt/rs-nyc2-slurm/rshue/project2-2/logs project2-2/
for f in project2-2/logs/*; do
  b=$(basename $f)
  [ "$(md5sum $f | cut -c1-32)" = "$(ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project2-2/logs/$b" | cut -c1-32)" ] && echo "OK  $b" || echo "DIFF $b"
done
```

- `allreduce_bench.py` 是 project2-1 的拷贝；如果以后改了 project2-1 的那份，要记得同步这里，并核对 md5；
- 改脚本后可用 `sbatch --test-only -N 2 hello.sbatch`（在 hpc 的 `project2-2/` 下）检查资源申请；改文档只在 nuc 上，改前按约定备份到 `backup/`；
- **临时探测目录**：`hpc:/mnt/rs-nyc2-slurm/rshue/mpi-probe/`（探测作业 96 的程序、脚本、日志 `probe-96.out`）。其内容已并入本项目（`hello_mpi.c` 是它的扩展版），**确认不再需要后可以删除**；探测日志已拷回 nuc 的 `project2-2/logs/probe-96.out`（md5 一致），第 3 节的结果出自它。

[↑ 返回目录](#toc)
