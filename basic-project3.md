# project3：GPU 节点上的容器化 NCCL all_reduce 测试（docker） <a id="top"></a>

[project2](basic-project2.md)（在宿主机上直接跑）的容器版：**测量程序和测法不变，只把运行环境从"宿主机上的 Python"换成"docker 容器里的 Python"**。运行的是同一份平台无关的 `allreduce_bench.py`（project2-1 的拷贝，一字未改）。用来演练 GPU 作业怎么在 Slurm 里用容器运行（这是 GPU 业务的建议路线，见 `basic-3-8vcpu-3-h100-concepts.md` 第 5 节），并验证容器化后带宽结果是否与宿主机一致。在 Host（集群 head，`ssh hpc`，`rshue` 身份）上用 `sbatch` 提交，作业在 GPU 节点上跑。

- **状态**：2026-11-15 运行成功。拉镜像（作业 113）和 N=1 / 2 / 3 三个测试作业（114 / 115 / 116）全部 `COMPLETED`、`ExitCode=0:0`，`check` 全是 `OK`；容器里的 PyTorch、NCCL 版本与宿主机相同；N=2、N=3 的带宽比 project2 低，但差距能否归因于容器还不能下结论，结果见[第 6 节](#s6)，已验证与未验证见[第 7 节](#s7)。
- **相关文档**：`basic-3-8vcpu-3-h100-concepts.md` 第 5 节（容器 vs host、docker 路线下 Slurm 管不到什么，本项目的做法大多来自这里）；`basic-project2.md`（宿主机基线）；`basic-project2-1.md`（`allreduce_bench.py` 的来历与平台无关设计）；`basic-concepts.md` 第 5 节（AI/ML 启动方式，容器是其中的 E）。
- **文件位置**：源文件在 nuc 的 `/home/ubuntu/work/slurm/project3/`，运行副本在 hpc 的 `/mnt/rs-nyc2-slurm/rshue/project3/`。改源文件后必须同步到 hpc、日志要取回 nuc，见[第 8 节](#s8)。

## 目录 <a id="toc"></a>

| 节 | 主题 | 一句话 |
|---|---|---|
| [1](#s1) | 目的与对比设计 | 要回答什么，只改一个变量 |
| [2](#s2) | 文件与调用链 | 五个文件、四个作业 |
| [3](#s3) | `docker run` 参数逐项解释 | 每个参数为什么这样写；容器化后 Slurm 管不到什么 |
| [4](#s4) | 镜像：选择与拉取 | 选了哪个镜像、为什么、怎么拉 |
| [5](#s5) | 快速开始 | 拷贝、提交、看结果 |
| [6](#s6) | 运行结果 | 作业 113–116 的数据，与 project2 的对比，日志里的 NCCL 警告 |
| [7](#s7) | 已验证与未验证 | 哪些确认了，哪些还没有 |
| [8](#s8) | 修改与同步 | 源文件 nuc→hpc；日志 hpc→nuc |

## 1. 目的与对比设计 <a id="s1"></a>

**要回答的问题**：
1. GPU 作业在这个集群上怎么用 docker 容器运行（Slurm 与 docker 怎么配合）？
2. 容器化后，NCCL `all_reduce` 的校验、耗时、`busbw` 与 project2（宿主机）是否一致？

**为什么预期带宽一致**：容器用 `--network=host` 共用宿主机网络，通信走的还是同一张内网、同一套 NCCL，容器本身不在数据路径上。有显著差异才值得追查。

**只改一个变量**（沿用 project2 → project2-1 的对比方式）：

| 保持不变 | 值 |
|---|---|
| 分区、节点、GPU | `gpu` 分区，每节点 1 张 H100，`-N 1/2/3` |
| 资源申请 | `--gpus-per-node=1`、`--cpus-per-task=8`、`--mem=32G` |
| NCCL 设置 | `NCCL_SOCKET_IFNAME=eth1`、`NCCL_IB_TC=104`、`NCCL_DEBUG=WARN` |
| 测试内容与程序 | `allreduce_bench.py`（同一份），1/2/4 GiB float32，预热 2 次、计时 5 次 |
| Slurm 侧结构 | `sbatch` + `srun`，每节点 1 个任务，rank 来自 Slurm 变量 |

| 唯一改变 | project2 | project3 |
|---|---|---|
| 运行环境 | 宿主机上的 `python3`（PyTorch 2.15.0+cu132 装在宿主机） | docker 容器里的 `python`（镜像 `pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime`） |

镜像里的 PyTorch 版本与宿主机相同（2.15.0，CUDA 13.2），所以带宽差异不会来自框架版本；实测容器里的 `torch` 是 `2.15.0+cu132`、NCCL 是 2.30.7，与宿主机完全相同。

**对比时要注意**：project2 只运行了一次，没有跨运行的方差。判断"有没有差异"时，先看同一档大小各次计时的离散度（project2 里约 2–5%），差异远大于这个范围才值得追查。

[↑ 返回目录](#toc)

## 2. 文件与调用链 <a id="s2"></a>

```
run_all.sh ──sbatch──▶ pull.sbatch       ──srun──▶ docker pull（3 个节点各拉一份镜像）
(批量提交)
           ──sbatch──▶ allreduce.sbatch  ──srun──▶ docker_run.sh ──docker run──▶ 容器里的 allreduce_bench.py
                       (-N 1、2、3)       (每节点 1 个)   (翻译变量 + 起容器 + 清理)
```

| 文件（`project3/`） | 作用 |
|---|---|
| `allreduce_bench.py` | **project2-1 的拷贝，一字未改**（md5 `909d8985660f0d203ebee4b9cd8f3fb9`）；只读 `RANK` / `WORLD_SIZE` / `LOCAL_RANK` / `MASTER_*`，不依赖 Slurm 或 docker |
| `docker_run.sh` | 每个节点上由 `srun` 起一份：把 Slurm 变量翻译成标准变量，`docker run` 起容器运行程序，被取消时停掉容器 |
| `allreduce.sbatch` | 一个作业：申请 GPU 节点，导出 `MASTER_ADDR` / `NCCL_*`，用 `srun` 在每个节点起 `docker_run.sh` |
| `pull.sbatch` | 在 3 个 GPU 节点上各拉一份镜像（不申请 GPU） |
| `run_all.sh` | 先提交拉镜像，再依次提交 N=1、2、3，`afterany` 串行 |

[↑ 返回目录](#toc)

## 3. `docker run` 参数逐项解释 <a id="s3"></a>

`docker_run.sh` 里的命令（与 project2 的 `srun python3 allreduce_bench.py` 对应）：

```bash
docker run --rm --name "$name" \
  --gpus "device=$CUDA_VISIBLE_DEVICES" \
  --network=host --ipc=host \
  --ulimit memlock=-1 --ulimit stack=67108864 \
  -v "$SLURM_SUBMIT_DIR":/work:ro -w /work \
  -e RANK="$SLURM_PROCID" -e WORLD_SIZE="$SLURM_NTASKS" -e LOCAL_RANK="$SLURM_LOCALID" \
  -e MASTER_ADDR -e MASTER_PORT \
  -e NCCL_SOCKET_IFNAME -e NCCL_IB_TC -e NCCL_DEBUG -e OMP_NUM_THREADS \
  "$IMAGE" python allreduce_bench.py &
```

| 参数 | 含义 | 为什么 |
|---|---|---|
| `--rm` | 容器退出后自动删除 | 不留已退出的容器 |
| `--name allreduce-<作业号>-<rank>` | 容器名 | 便于 `docker stop` 精确定位，也便于排查残留容器 |
| `--gpus "device=$CUDA_VISIBLE_DEVICES"` | 只给容器 Slurm 分的那块卡 | **docker 守护进程不受作业的设备隔离约束**：不显式指定，`--gpus all` 能看到节点上所有 GPU，包括别人作业的（实测见 `basic-3-8vcpu-3-h100-concepts.md` 第 5 节）。本集群 Docker 29 内置 `--gpus`，不需要注册 nvidia runtime |
| `--network=host` | 容器与宿主机共用网络 | 多节点 NCCL 靠节点间的内网（`eth1`）通信，`MASTER_ADDR` 也是宿主机的内网 IP；用默认的桥接网络，容器里的 `eth1`、宿主机 IP 都对不上 |
| `--ipc=host` | 共享宿主机的 IPC / 共享内存 | NCCL 与 PyTorch 的常规要求，也是上面那份概念文档里 docker 模板的写法 |
| `--ulimit memlock=-1 --ulimit stack=67108864` | 取消锁定内存限制、栈设为 64 MiB | NCCL 的常规建议；本集群走 TCP，**没有做"不加会怎样"的对照** |
| `-v 项目目录:/work:ro -w /work` | 把项目目录（在 NFS 上）只读挂进容器，工作目录设为它 | 各节点都有这个目录；只读，容器里的 root 不会往 NFS 写出 root 属主的文件 |
| `-e RANK=…` 等（带值） | **翻译层**：Slurm 变量 → 标准变量 | 值在宿主机上、每个任务各自求值（`SLURM_PROCID` 对每个任务不同），再传进容器 |
| `-e NAME`（不带值） | 把 `docker_run.sh` 环境里已有的同名变量原样传进容器 | `MASTER_*`、`NCCL_*` 由 `allreduce.sbatch` 导出，容器不会自动继承宿主机的环境变量，必须逐个传 |
| `"$IMAGE" python allreduce_bench.py` | 镜像和命令 | 镜像默认 `pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime`，可用环境变量 `IMAGE` 覆盖 |
| 末尾的 `&` | 容器放到后台 | 脚本才能用 `wait` 等它，并在等待期间及时执行 `trap`（见下） |

**脚本里的其他处理**：

| 处理 | 做法 | 原因 |
|---|---|---|
| 检查 GPU | `: "${CUDA_VISIBLE_DEVICES:?…}"` | 没有这个变量说明作业没向 Slurm 申请 GPU；提前报错，而不是让容器去用一块"没分给你"的卡 |
| 检查镜像 | `docker image inspect "$IMAGE"`，没有就退出码 2 | 不在作业里悄悄拉几个 GB；先运行 `pull.sbatch` |
| 清理 | `trap '… docker stop -t 5 "$name"' TERM INT`，容器放后台、脚本 `wait` | 见下"Slurm 管不到什么" |
| 退出码 | `wait` 返回 `docker run` 的退出码，作为脚本的退出码；被信号打断时退出 143 | `srun --kill-on-bad-exit=1` 据此判断成败；`docker run` 会把容器里程序的退出码传出来 |

### 容器化后 Slurm 管不到什么

引自 `basic-3-8vcpu-3-h100-concepts.md` 第 5 节（那里是 2026-11-15 的实测，用的是 CPU 节点上的 `python:3.12-alpine` 和 GPU 节点上的 `docker run --gpus all`；**不是**本项目的镜像和程序）：

| 资源 | 宿主机进程 | docker 容器 |
|---|---|---|
| 内存（`--mem`） | 超限被 OOM 杀 | 不受约束，只是记账 |
| CPU（`--cpus-per-task`） | 被限制在分到的核数 | 不受约束 |
| GPU（`--gpus-per-node`） | 不申请就看不到卡 | `--gpus all` 仍看到所有卡；要靠 `--gpus device=…` 显式限制 |
| `scancel` | 随作业 cgroup 清理 | **容器残留**；要靠 `trap` + `docker stop` 清理（该文档实测有效） |

所以 `allreduce.sbatch` 里的 `--cpus-per-task=8`、`--mem=32G` 在容器路线下**只用于调度和记账，不是强制**；真正起隔离作用的是 `docker_run.sh` 里的 `--gpus device=…` 和 `trap`。

### 换到 Kubernetes 时的对应关系（常见做法，**未在本集群验证**）

`allreduce_bench.py` 不用改，`docker_run.sh` 这一层换成 Pod 的配置：

| `docker run` | Pod 配置里的对应 |
|---|---|
| `--gpus device=…` | `resources.limits: nvidia.com/gpu: 1`（需要 NVIDIA device plugin） |
| `--network=host` | `hostNetwork: true`，或使用集群的高速网络方案 |
| `--ipc=host` | `hostIPC: true`，或挂一个 `emptyDir`（`medium: Memory`）到 `/dev/shm` |
| `--ulimit memlock=-1` | 容器安全上下文 / 运行时的 ulimit 设置 |
| `-v … -w` | `volumeMounts` + `workingDir` |
| `-e RANK=…` | `env`；rank 通常来自 Indexed Job 的序号或 `torchrun` / 训练算子自动设置的变量 |

[↑ 返回目录](#toc)

## 4. 镜像：选择与拉取 <a id="s4"></a>

**默认镜像**：`pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime`（Docker Hub，约 3.29 GB，2026-10-28 更新）。选它的原因：
- PyTorch 版本与宿主机相同（2.15.0），CUDA 13.2 与宿主机的 `+cu132` 一致，变量最少；
- `runtime` 版比 `devel` 版小得多（后者约 14 GB），本测试不需要编译工具；
- 带 CUDA 运行时、cuDNN，PyTorch 自带 NCCL，不需要 host 上的任何 ML 软件；驱动在 host（580.196.07，CUDA 13.1），容器靠 nvidia-container-toolkit 注入。

**已核对的**（2026-11-15，只读）：Docker Hub 上有这个标签，`docker manifest inspect` 在 GPU 节点上能取到镜像清单；`registry-1.docker.io`、`nvcr.io` 从节点可达（返回 401 是正常的"需要认证"）；节点本地盘 `/var/lib/docker` 有约 671 GB 空闲；节点上目前只有 `nvidia/cuda:12.6.3-base-ubuntu22.04` 一个镜像。

**要换镜像**：设环境变量 `IMAGE`，如 `IMAGE=nvcr.io/nvidia/pytorch:<标签> bash run_all.sh`（NGC 镜像很大，且 `python` 的路径、NCCL 版本可能不同，**未试过**）。

**拉取**：每个节点各存一份（镜像在各节点的本地盘），所以要在 3 个节点上各拉一次。`pull.sbatch` 用 `srun docker pull` 完成，拉完打印每个节点上的镜像 ID 和大小，便于核对三个节点一致。`docker pull` 是幂等的，镜像已在时很快返回；实测（作业 113）：3 个节点并发拉取，31 秒全部完成，三个节点的镜像 ID 一致（`sha256:924707fa…`，3290870317 字节）；Docker Hub 对匿名拉取有频率限制，这次没有触发。

**为什么单独拉**：镜像约 3.3 GB，首次拉取要几十秒到几分钟，放进测试作业会占用 `--time` 且让耗时不可比；所以测试作业里 `docker_run.sh` 发现没有镜像就直接报错，不在作业里拉。

**怎么做到"在所有 GPU 节点上各拉一份"**（`run_all.sh` 与 `pull.sbatch` 的注释里有逐步说明）：

| 步骤 | 做什么 |
|---|---|
| 1 | `run_all.sh` 不自己拉，只是提交 `pull.sbatch`（排在四个作业的最前面） |
| 2 | `pull.sbatch` 申请 `--partition=gpu --nodes=3 --ntasks-per-node=1`：gpu 分区一共只有 3 台，申请 3 个节点就是**全部 GPU 节点**；Slurm 等这 3 台都空闲才启动它；不申请 GPU |
| 3 | 脚本只在第一个节点上运行；其中的 `srun docker pull "$IMAGE"` 在已分到的 3 个节点上各起 1 个任务，每个任务执行 `docker pull` |
| 4 | 每个任务调用**本节点自己的** docker 守护进程，镜像存在**本节点的本地盘**，所以每个节点都要各拉一次；3 个节点并发拉取 |
| 5 | 任务以 `rshue` 的身份运行，能用 docker 是因为各节点的 `docker` 组加上 `LaunchParameters=disable_send_gids` |
| 6 | 脚本最后用第二个 `srun` 在每个节点上打印镜像 ID 和大小，核对三个节点一致 |

实测（作业 113）：`sacct` 里 `113.0`（`docker`）NTasks=3，节点 `h100x1-[1-3]`，31 秒完成。局限：**"所有 GPU 节点"靠的是分区正好 3 台加上 `--nodes=3`**，以后节点增减要同步改 `pull.sbatch`；节点被别的作业占着时，拉镜像作业要等到 3 台都空闲才开始；想只拉到指定节点，可以加 `--nodelist` 并调整 `--nodes`。

**没有 apptainer / enroot**：GPU 节点上没有这两个工具（只读查询），`srun` 也没有 `--container-image`（没有 pyxis），所以容器路线只有 docker，与概念文档里"先 docker 起步"一致。

[↑ 返回目录](#toc)

## 5. 快速开始 <a id="s5"></a>

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）
scp -rq project3 hpc:/mnt/rs-nyc2-slurm/rshue/

# 在 Host（ssh hpc）上
cd /mnt/rs-nyc2-slurm/rshue/project3
bash run_all.sh                       # 先拉镜像，再依次提交 N=1、2、3，打印各自作业号
squeue
cat logs/pull-<作业号>.out             # 镜像拉取情况
tail -f logs/allreduce-<作业号>.out    # 实时看某个测试作业
sacct -j <作业号> -X -o JobID,State,Elapsed,NodeList,ExitCode
```

- 只跑某一个规模（镜像已拉好）：`mkdir -p logs && sbatch -N 2 allreduce.sbatch`；
- 换镜像：`IMAGE=<镜像> bash run_all.sh`；
- 想看 NCCL 的详细日志：`NCCL_DEBUG=INFO bash run_all.sh`；
- 日志里每个 rank 有一行 `[docker_run] host=… name=… image=… GPU=… RANK=… WORLD_SIZE=… LOCAL_RANK=… MASTER=…`，用于核对翻译结果；
- **确认容器清理**：作业结束（或 `scancel`）后，在 GPU 节点上 `docker ps` 里不应有 `allreduce-<作业号>-*`；
- 耗时：拉镜像（3 个节点并发）31 秒；测试作业 N=1 / 2 / 3 分别约 6 秒 / 49 秒 / 1 分 23 秒（含启动容器），与 project2 同量级。

[↑ 返回目录](#toc)

## 6. 运行结果 <a id="s6"></a>

2026-11-15，在 hpc 上执行 `bash run_all.sh`，4 个作业在 `gpu` 分区上串行执行，全部 `COMPLETED`、`ExitCode=0:0`。

| 作业 | 脚本 | 节点数 | 耗时 |
|---|---|---|---|
| 113 | `pull.sbatch` | 3 | 31 秒（3 个节点并发拉取镜像） |
| 114 | `allreduce.sbatch` | 1 | 6 秒 |
| 115 | `allreduce.sbatch` | 2 | 49 秒 |
| 116 | `allreduce.sbatch` | 3 | 1 分 23 秒 |

**容器内的环境**（程序打印）：`torch=2.15.0+cu132`、`nccl=2.30.7`、`NCCL_IB_TC=104`、`NCCL_SOCKET_IFNAME=eth1`、`NCCL_DEBUG=WARN`，与宿主机（project2）完全一致；每个 rank 的启动行都是 `gpu=NVIDIA H100 80GB HBM3`，说明容器里看到了 Slurm 分的那块卡；`[docker_run]` 行里 `GPU=0`、`RANK`、`WORLD_SIZE`、`LOCAL_RANK`、`MASTER=10.100.0.4:<端口>` 都对（容器名 `allreduce-<作业号>-<rank>`）。

### 6.1 N=1（作业 114）

`all_reduce` 是空操作，耗时 0.000 s，带宽显示 `n/a`，`check` 为 `OK`。**这一行没有通信性能意义。**

### 6.2 N=2（作业 115）

| GiB | avg(s) | best(s) | algbw(GB/s) | busbw(GB/s) | check |
|---|---|---|---|---|---|
| 1 | 0.911 | 0.877 | 1.179 | 1.179 | OK |
| 2 | 1.764 | 1.736 | 1.217 | 1.217 | OK |
| 4 | 3.531 | 3.459 | 1.216 | 1.216 | OK |

### 6.3 N=3（作业 116）

| GiB | avg(s) | best(s) | algbw(GB/s) | busbw(GB/s) | check |
|---|---|---|---|---|---|
| 1 | 1.609 | 1.582 | 0.667 | 0.890 | OK |
| 2 | 3.205 | 3.153 | 0.670 | 0.893 | OK |
| 4 | 6.470 | 6.413 | 0.664 | 0.885 | OK |

### 6.4 与 project2（宿主机）对比

| 规模 | GiB | avg(s)：project2 → project3 | 变化 | busbw(GB/s)：project2 → project3 | 变化 |
|---|---|---|---|---|---|
| N=2 | 1 | 0.770 → 0.911 | +18.3% | 1.395 → 1.179 | −15.5% |
| N=2 | 2 | 1.564 → 1.764 | +12.8% | 1.373 → 1.217 | −11.4% |
| N=2 | 4 | 3.020 → 3.531 | +16.9% | 1.422 → 1.216 | −14.5% |
| N=3 | 1 | 1.497 → 1.609 | +7.5% | 0.957 → 0.890 | −7.0% |
| N=3 | 2 | 2.973 → 3.205 | +7.8% | 0.963 → 0.893 | −7.3% |
| N=3 | 4 | 6.148 → 6.470 | +5.2% | 0.931 → 0.885 | −4.9% |

### 6.5 观察

- **容器化后的带宽在 N=2、N=3 下都比 project2 低**（N=2 低 11–16%，N=3 低 5–7%），差距大于同一次运行内 5 次计时的离散度（N=2、4 GiB：3.459–3.629 s，约 5%；N=3、4 GiB：6.413–6.564 s，约 2%）；
- **但不能据此说是容器造成的。** 同样是宿主机上、不经过容器的运行，结果本身就有差异：project2 / project2-1 在 N=2 上是 1.36–1.42 GB/s，而 project2-2 的 `srun --mpi=pmix` 那次是 1.21–1.22 GB/s，与本次容器的 1.18–1.22 几乎一样。每个项目只运行了一次，**没有跨运行的方差**，也不知道网络在不同时间的波动，所以只能说"没有证据表明容器有影响，也没有证据表明没有"；要判断，需要把宿主机和容器的运行交替多做几次；
- 容器里的 `torch`、NCCL 版本与宿主机一致，所以差异不太可能来自库的版本；
- **3 节点 `busbw` 低于 2 节点这一现象又复现了**（0.89 对 1.2），与 project2 / 2-1 / 2-2 一致，原因仍未查；
- **作业正常结束后，3 个节点上都没有残留容器**（`docker ps -a` 为空）；`scancel` 路径没有测；
- **日志里有一条 NCCL 警告**，每个作业都有（3 个作业日志里共出现，宿主机的 project2 / 2-1 / 2-2 日志里没有）：`NCCL WARN lib wrapper not initialized`，来自 `misc/ibvwrap.cc:185 (wrap_ibv_alloc_pd)`，出现在结果表和 `NCCL version` 之后，即程序结束阶段。它没有影响结果和退出码（作业 `COMPLETED`、`check` 为 `OK`）。**原因没有查**；一个未验证的猜测：宿主机装有 IB 用户态库（`libibverbs`），而 `runtime` 镜像里没有，NCCL 在退出时仍去探测 IB；
- **传输层没有确认**：默认 `NCCL_DEBUG=WARN`，没看过 `NET/Socket`。

[↑ 返回目录](#toc)

## 7. 已验证与未验证 <a id="s7"></a>

**已验证**：

- 运行前（只读查询和本地检查）：GPU 节点上 docker 29.1.3，`rshue` 在 `docker` 组；`/var/lib/docker` 在本地盘；没有 apptainer / singularity / enroot；镜像仓库可达；4 个脚本 `bash -n` 通过；`allreduce_bench.py` 与 project2-1 的 md5 一致；文件同步到 hpc 后 md5 一致；`sbatch --test-only` 通过；`docker_run.sh` 的控制流用假 `docker` 命令在本地模拟过（退出码原样传出、TERM 时调用 `docker stop`、缺 `CUDA_VISIBLE_DEVICES` 时报错）；
- 作业 113–116（2026-11-15，真实容器）：
  - **镜像**：`pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime` 能在 3 个节点上并发拉取成功（31 秒），三个节点镜像 ID 一致；镜像里的 `python` 命令可用，带 PyTorch；
  - **容器里能看到 GPU**：`--gpus "device=$CUDA_VISIBLE_DEVICES"`（本集群每节点 1 张卡，恒为 `0`）让容器看到那块 H100；
  - **容器里的 `torch` 是 `2.15.0+cu132`、NCCL 是 2.30.7**，与宿主机相同；
  - **多节点通信**：`--network=host` 下，NCCL 经 `eth1` 跨 2、3 个节点通信正常，校验全部通过；
  - **翻译层**：`docker_run.sh` 把 `SLURM_PROCID` 等翻译成 `RANK` / `WORLD_SIZE` / `LOCAL_RANK` 并传进容器，`MASTER_*`、`NCCL_*` 用 `-e NAME` 传入，都对；
  - **`-v …:ro` 只读挂载 NFS 项目目录**正常；
  - **退出码**：作业 `COMPLETED`、`ExitCode=0:0`；
  - **清理**：正常结束后 3 个节点上都没有残留容器；
  - `-N 1` 显示 `n/a`。

**未验证 / 后续**：

- **容器化是否影响带宽**：N=2、N=3 比 project2 低（6.4 节），但宿主机上的不同运行之间本身就有类似的差异（project2-2 的 `srun --mpi=pmix` 那次），每个项目只运行了一次，无法归因；需要宿主机与容器交替多跑几次；
- **`scancel` 后容器是否被清理**：`trap` + `docker stop` 的写法在概念文档里实测过，但本项目的脚本和容器没有实际测（本次只测了正常结束）；
- **`NCCL WARN lib wrapper not initialized`** 的原因，以及是否与缺少 IB 用户态库有关；
- `--ipc=host`、`--ulimit memlock=-1 --ulimit stack=…` 是否必要（都加了，没做对照）；
- **失败场景**：缺镜像、没申请 GPU 时的退出码和作业状态（代码上如此设计，未构造）；
- **多卡节点**：`CUDA_VISIBLE_DEVICES` 与 `docker --gpus device=…` 的编号是否对得上（本集群每节点 1 张卡，测不了）；
- NCCL 实际走的传输层（要 `NCCL_DEBUG=INFO` 重跑）；
- 其他镜像（如 NGC 的 `nvcr.io/nvidia/pytorch`）；
- 在 Kubernetes 上运行（第 3 节的对应表只是常见做法的示意）；
- **docker 是本集群当前唯一可用的容器路线**，在多用户共享的 Slurm 集群上，更常见的是 pyxis/enroot 或 apptainer（本集群没装），docker 路线下 Slurm 对容器只是记账不是强制（第 3 节）。

[↑ 返回目录](#toc)

## 8. 修改与同步 <a id="s8"></a>

**以 nuc 上的源文件为准**，hpc 上的副本只用于运行，不要直接在 hpc 上改。

```bash
# 在 nuc 上（/home/ubuntu/work/slurm）：同步源文件并校验
scp -rq project3 hpc:/mnt/rs-nyc2-slurm/rshue/
ssh hpc "chmod +x /mnt/rs-nyc2-slurm/rshue/project3/*.sh /mnt/rs-nyc2-slurm/rshue/project3/*.py"
for f in allreduce_bench.py docker_run.sh allreduce.sbatch pull.sbatch run_all.sh; do
  md5sum project3/$f | cut -c1-32
  ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project3/$f" | cut -c1-32
done

# 作业跑完后：把日志取回 nuc（只拷 logs/，方向相反，不要拷整个目录）
scp -rq hpc:/mnt/rs-nyc2-slurm/rshue/project3/logs project3/
for f in project3/logs/*; do
  b=$(basename $f)
  [ "$(md5sum $f | cut -c1-32)" = "$(ssh hpc "md5sum /mnt/rs-nyc2-slurm/rshue/project3/logs/$b" | cut -c1-32)" ] && echo "OK  $b" || echo "DIFF $b"
done
```

- `allreduce_bench.py` 是 project2-1 的拷贝；如果以后改了 project2-1 的那份，要同步这里并核对 md5；
- 改脚本后可用 `sbatch --test-only -N 2 allreduce.sbatch`（在 hpc 的 `project3/` 下）检查资源申请；
- 改文档只在 nuc 上，改前按约定备份到 `backup/`。

[↑ 返回目录](#toc)
