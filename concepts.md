# 概念总纲：自建 Slurm/GPU 集群的全部关键知识点 <a id="top"></a>

> **定位**：本目录所有集群文档（basic-hpc / medium-heterogeneous / advanced-roce）与所有 `*-concepts.md` 的**知识点总汇**。日常先看本文——每个点一段话讲透结论，需要完整推导/命令/实测数据时再跳转深文档（每个点都标注出处）。
>
> **证据约定**：标注 ✅ 的在真实集群实测过（出处见括号）；标 📖 的是通用行为/官方文档；标 ⚠️ 的是已知坑。

<!-- toc:start -->
**目录**

- [0. 知识地图（哪个主题看哪份）](#s0)
- [1. 集群架构与 Slurm 组件](#s1)
- [2. 资源管理总模型："选-限-绑"与四类资源](#s2)
- [3. GRES 与 GPU 管理](#s3)
- [4. cgroup：把分配变成内核强制](#s4)
- [5. NUMA 亲和：四环对齐](#s5)
- [6. 作业启动方式谱系（AI/ML）](#s6)
- [7. PMIx 与 MPI](#s7)
- [8. 网络与 RDMA](#s8)
- [9. 共享存储](#s9)
- [10. 容器](#s10)
- [11. 大坑索引（跨文档汇总）](#s11)
- [12. 后续实验建议与主流未做项](#s12)
<!-- toc:end -->

## 0. 知识地图 <a id="s0"></a>

| 主题 | 深文档 | 内容 |
|---|---|---|
| cgroup 基础（与 Slurm 无关） | [cgroup-concepts.md](cgroup-concepts.md) | v2 手把手：cpuset/cpu.max/memory/pids/设备 eBPF |
| GRES / cgroup / GPU 厂商 / NUMA / 容器绕过 | [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) | 最系统的原理文档 |
| RDMA 管理 | [rdma-concepts.md](rdma-concepts.md) | 做法A、memlock、NCCL 参数、topology、容器 RDMA |
| PMIx | [pmix-concepts.md](pmix-concepts.md) | wire-up、键集、启动器变量对照 |
| sbatch/srun 生命周期、MPI 四种创建、AI/ML 启动 | [basic-concepts.md](basic-concepts.md) | 作业端视角最细 |
| Slurm 架构/MUNGE/23.11 版本差异 | [basic-3-8vcpu-3-h100-concepts.md](basic-3-8vcpu-3-h100-concepts.md) | 组件与版本考古 |
| 集群实操（CPU 集群） | [basic-hpc.md](basic-hpc.md) | OpenMPI/mpi4py/PMIx/Slurm 全链实验 |
| 集群实操（异构 GPU 集群） | [advanced-roce.md](advanced-roce.md) | RoCE fabric、AllReduce 对照、容器透传（最新最全） |
| Pyxis + Enroot（容器主流路线） | [pyxis-enroot-concepts.md](pyxis-enroot-concepts.md) | 原理：树内进程、镜像为什么要转换、核敏感性 |
| 集群实操（Pyxis+Enroot 部署验收） | [advanced-roce-2.md](advanced-roce-2.md) | 部署流程、四要素全免实测、163.28 验收通过、坑 16-21 |

[↑ 返回目录](#top)

## 1. 集群架构与 Slurm 组件 <a id="s1"></a>

| 组件 | 跑在哪 | 职责 | 关键事实 |
|---|---|---|---|
| slurmctld | head | 调度决策、节点/作业状态，唯一"大脑" | 按主机名找节点，配置哈希全集群比对 |
| slurmdbd + MariaDB | head | 会计（作业历史） | 先 dbd 后 ctld 启动；用户不会自动登记 association |
| slurmd | 每计算节点 | 节点代理：接作业、建 cgroup、fork slurmstepd | 常驻 systemd 服务 |
| slurmstepd | 每节点、每作业步动态 fork | fork/exec 任务、注入 SLURM_*、执行 cgroup、转发 I/O | **Slurm 版 orted**：随作业生灭、不涉 SSH；PMIx server 也内嵌在这 |
| slurm-client | **所有**机器 | srun/sbatch/scontrol/squeue 等 | ⚠️ slurmd 不依赖它——忘了装节点上就没有提交命令 |
| MUNGE | 全部 | 节点间认证 | key 长期有效、票据 TTL 300 s——**跨节点验票**才能查出 key 不一致；key 分发时接收端 ssh 不能带 `</dev/null` |
| chrony | 全部 | 对时 | 时钟漂几秒 MUNGE 就失败 |

经典布局（23.11.4）：`slurm.conf` 每台都要有、内容一致（没有 configless、没有 common.conf）；`gres.conf` 只放 head + GPU 节点；`slurmdbd.conf` 仅 head 且 600。版本必须全集群一致。（basic-3-8vcpu-3-h100-concepts 1/2/10）

[↑ 返回目录](#top)

## 2. 资源管理总模型："选-限-绑"与四类资源 <a id="s2"></a>

**总模型（一句话贯穿一切）**：

| 环节 | 谁做 | 例子 |
|---|---|---|
| **选** | 调度器（cons_tres） | 给哪些核/卡/内存——`--gpus`、`--cpus-per-gpu`、`--mem`、`enforce-binding` |
| **限** | cgroup（内核强制） | cpuset.cpus / memory.max / 设备白名单 |
| **绑** | task/affinity（作业内） | `--cpu-bind`、`--mem-bind`、程序 set_device |

cgroup **只限制、不选择**；环境变量（`*_VISIBLE_DEVICES`）是**软约定**，cgroup 是**硬隔离**——unset 环境变量改不出分到的范围，open 不了就是用不了。（✅ medium-concepts 3.6.1、advanced-roce 6.4）

**四类资源一张表**（advanced-roce 5.1）：

| 资源 | 管法 | 申请 | 越界后果 |
|---|---|---|---|
| CPU | cpuset 强制 | `--cpus-per-task/gpu` | 调度不到别的核（不报错） |
| MEM | memory.max 强制 | `--mem`（默认 DefMemPerCPU 随核走） | OOM 只杀本作业、sacct 留痕 |
| GPU | GRES + 设备白名单 | `--gpus*` | open EPERM / `No devices found` |
| RDMA | **不做 GRES**：整机独占 + NCCL 自选 | `--gpus-per-node=8` / `--exclusive` | 无隔离，靠约定 |

- ⚠️ `memory.max` 写在 `job_<id>` 层**不在 task 叶子层**（叶子读是 `max`）；
- ⚠️ `cpuset.mems` 不收窄——内存跟核同 NUMA 必须显式 `--mem-bind=local`；
- 多 GPU 作业模板：`--gpus-per-node=N --cpus-per-gpu=K --gres-flags=enforce-binding --mem-bind=local`。

[↑ 返回目录](#top)

## 3. GRES 与 GPU 管理 <a id="s3"></a>

- **三处配置**：`slurm.conf`（GresTypes=gpu + 节点行 Gres=gpu:8）→ `gres.conf`（每卡一行 `File=` + `Cores=` + `Flags`）→ `cgroup.conf`（ConstrainDevices=yes）；
- ⚠️ **`File=` 必须写**：GPU 类没有它条目被忽略、节点 INVAL+DRAIN——它同时是 cgroup 白名单的对象（medium-concepts 3.3）；
- ⚠️ **AMD**：MI300/MI325 一台 50+ 个 renderD（XCP 平台设备），必须挑出 8 个物理卡的（by-path + rocm-smi --showbus）；`Flags=amd_gpu_env` 只注入 `ROCR_VISIBLE_DEVICES`（R-O-C-R = ROC Runtime；**不存在** `ROCM_VISIBLE_DEVICES`）；
- **变量名映射表编译在 `gres_gpu.so` 里**（strings 可证），Flags= 决定注入哪组；不写 Flags 四组全设、程序各取所需（✅ advanced-roce 6.4.2）；
- **分配单位是 GRES 索引**（= gres.conf 行序），设备文件由 gres.conf 翻译；"GPU 4/5/6/7"人类编号 Slurm 全链不认识——**索引会随行序变，脚本别依赖**（✅ advanced-roce 6.4.3）；
- **不能点名 GPU**：张数精确、哪几张调度器挑；socket 落点是"先选核再配卡"的副产品（核 = 编号最低的空闲核）；要特定 socket 用**占位作业/提交顺序**、`--sockets-per-node=1`、drain；核卡同 socket 靠 `enforce-binding`（默认 Cores= 只是偏好）（✅ medium-concepts 1.5.1、advanced-roce 6.4.3）；
- 任务↔卡映射：`--gpus-per-task=1`（一任务一卡）或 `--gpu-bind=map_gpu:...`；
- 记账要显式 `AccountingStorageTRES=gres/gpu`，只对之后的作业生效；
- Ubuntu 打包：**无 gpu_nvml 插件**——NVIDIA 只能显式 `File=`，AutoDetect=nvml 不可用；`gpu_rsmi` 在，可 AutoDetect=rsmi（我们用显式写法）。

[↑ 返回目录](#top)

## 4. cgroup：把分配变成内核强制 <a id="s4"></a>

- 没有它 Slurm 的分配只是记账：4 核作业 fork 24 线程照样吃满整机（basic-3-8vcpu... 3）；
- v2 操作即读写文件：建目录=建组、写 `memory.max`=设限、写 PID 到 `cgroup.procs`=入组；**子组突破不了父组**；"内部进程"规则；设备控制是 eBPF 没有文件接口（cgroup-concepts 全篇）；
- Slurm 的目录：`/sys/fs/cgroup/system.slice/<节点>_slurmstepd.scope/job_<id>/step_*/user/task_*`；eBPF 程序名 `Slurm_Cgroup_v2`，挂在 job 层和 user 层；
- **验证设备隔离必须真 open**：`ls` 看得到 ≠ 开得了；AMD 不申请 GPU 时 `/dev/kfd` 和全部 renderD 被拒、分到卡后 kfd 随之放行、`/dev/dri/card*` 始终放行（不参与计算）（✅ medium-concepts 3.6）;
- cgroup 管不了的：GPU 显存/算力份额（超显存是 CUDA OOM 不是 cgroup 杀）、网络带宽（RDMA 绕过内核栈，带宽公平靠网络侧 QoS）、**容器进程**（dockerd 的孩子在另一棵树上，见 §10）。

[↑ 返回目录](#top)

## 5. NUMA 亲和：四环对齐 <a id="s5"></a>

目标：**同一任务的核、内存、GPU、网卡四者同 NUMA**（跨 socket 访问多一跳）。

| 环 | 机制 | 状态 |
|---|---|---|
| CPU↔GPU | gres.conf `Cores=` + `enforce-binding` | ✅ 可管 |
| CPU↔MEM | `--mem-bind=local` | ✅ 选项，默认不绑 |
| GPU↔网卡 | **Slurm 不管**，NCCL 按 PCIe 拓扑（`nvidia-smi topo -m` 的 PXB 最近对） | 硬件决定 |
| 节点↔节点 | topology.conf + tree + `--switches`（**有选择空间再配**，见 §8） | 视规模 |

拓扑查法：GPU 的 `cat /sys/bus/pci/devices/<bus>/numa_node`；核分布 `lscpu`。实测（advanced-roce 5.5）：B300 完美 rail（GPU0-3↔eth2-9 numa0，GPU4-7↔eth10-17 numa1）；MI325 直连对等 rail（GPU4-7↔eth6-9）。⚠️ 虚拟机可能不暴露 NUMA（nvidia 节点 numa=-1 的集群上谈亲和无意义）；实测 AllReduce 对内存 NUMA 不敏感（16 GiB 驻留显存），但数据加载类负载有意义。（medium-concepts 4、advanced-roce 5.5/6.6）

[↑ 返回目录](#top)

## 6. 作业启动方式谱系（AI/ML） <a id="s6"></a>

**四层次**：① 资源申请（#SBATCH 行）→ ② 进程发起（srun/torchrun/mpirun）→ ③ 编号与会合（环境契约）→ ④ 运行环境（host/容器）。

**环境契约是可移植层的全部**：`RANK / WORLD_SIZE / LOCAL_RANK / MASTER_ADDR / MASTER_PORT`——谁启动谁注入（torchrun 自己设；srun 不设，程序从 `SLURM_*` 推导：`RANK←SLURM_PROCID`、`WORLD_SIZE←SLURM_NTASKS`、master=首节点）。程序只读这些标准变量，换启动器/平台不改程序。

| 方式 | 控制链 | 适用 | 建议 |
|---|---|---|---|
| **srun 裸用** | srun→slurmstepd→任务 | 进程独立（参数扫描）、自带 TCP/gloo/NCCL 通信的程序 | **非 MPI 程序首选** |
| **srun 直起 + env://** | 同上，每进程一个任务 | torch 分布式最薄路径 | 记账到进程粒度 |
| **srun + torchrun**（每节点一个） | Slurm 到节点，本机由 torchrun | 要弹性会合/故障重启 | 记账退化为黑盒（step 名 torchrun） |
| **srun --mpi=pmix** | slurmstepd 内嵌 PMIx server | MPI 程序、原生 PMIx 程序 | **MPI 首选** |
| sbatch 里 mpirun | salloc/sbatch→mpirun→orted | 遗留脚本 | **不推荐**：双重管理、记账黑盒、rank 不可见 |
| ssh + torchrun/mpirun | 无 RM | 无调度器环境 | 零排队零记账零隔离，凭证=登录凭证 |

**两条铁律**（basic-hpc 3.10/8.4、advanced-roce 6 反复验证）：
1. **每嵌一层启动器，外层管理粒度退一层**（orted/torchrun/docker 都是黑盒 step）；
2. **数据面不认启动器**：所有方式 AllReduce busbw 全部持平（163/161/130 GB/s 量级一致）——选型只关乎控制面。

GPU 选择信息怎么到 worker（六步链）：调度器挑卡→cgroup 白名单→slurmstepd 注入 `*_VISIBLE_DEVICES`（白名单内**相对编号**）→torchrun 只注入 RANK 契约→程序 set_device(LOCAL_RANK)→运行时按白名单枚举。物理身份靠 busId/open 探测，不靠环境变量。（✅ advanced-roce 6.4.1）

[↑ 返回目录](#top)

## 7. PMIx 与 MPI <a id="s7"></a>

- **wire-up 问题**：进程被铺出来后"我是谁、一共几个、对端在哪"只能由铺进程的一方注入——所有 MPI 实现的引导阶段同构；torchrun 的 MASTER_ADDR 会合是**平行的另一套**，互不相干；
- PMIx = 接线标准 + 参考库：**RM 当 server（slurmstepd/orted 内嵌，每节点一个、本机回环）、MPI 库当 client**；fence 之后数据面直连，PMIx 退场；
- 深浅集成：`srun --mpi=pmix`（Slurm 管到每个 rank）vs mpirun（Slurm 只见 orted）；**PyTorch/NCCL 完全不用 PMIx**——`srun python train.py` 零 PMIX_* 变量；
- ⚠️ 键集坑：`PMIX_JOB_SIZE` ORTE 和 Slurm 都不给；`PMIX_UNIV_SIZE` 同键两义（ORTE=总槽、Slurm=任务数）；mpirun 下 `SLURM_PROCID` 不是 MPI rank——统一用 `PMIX_RANK`；
- ⚠️ KVS 坑：Put 挂在调用者 rank 名下（Get 要指对 rank）；Slurm 的 fence 不做全量聚合——**查询已退出进程的数据永久挂起不报错**（先 barrier 保活）；
- ⚠️ `libpmix2t64` 必须显式装（Slurm dlopen 加载，apt 依赖不跟踪；装 openmpi 会自动带上——二选一）；版本规则 client 不能比 server 新。（pmix-concepts 全篇、basic-hpc 5/7）

[↑ 返回目录](#top)

## 8. 网络与 RDMA <a id="s8"></a>

**主流做法 A**：网卡不进 gres.conf、作业整机独占、选卡交 NCCL（按 PCIe 拓扑，`NCCL_IB_HCA` 是约束不是答案）——✅ 实测 163 GB/s 近线速证明成立。

**Slurm 侧必做两项**：
1. **memlock 两级缺一不可**：slurmd drop-in `LimitMEMLOCK=infinity`（继承基线）+ `slurm.conf` `PropagateResourceLimitsExcept=MEMLOCK`（防提交者覆写；提交端 shell 的值是 MemTotal/8，随机器变不可依赖）；验证：作业里 `ulimit -l` = unlimited；
2. **PMIx**（保证 `srun --mpi=pmix` 路线可用，见 §7）。

**NCCL 参数要点与坑**（rdma-concepts 5、advanced-roce 6.7）：

| 参数 | 要点 |
|---|---|
| `NCCL_IB_HCA` | 限定/排除（`^`）；RoCE 场景配 `NCCL_IB_GID_INDEX`（sysfs gid_attrs/types 实查，RoCE v2 实测=3） |
| `NCCL_CROSS_NIC=0` | rail-optimized 网络：rank 固定自己的网卡 |
| `NCCL_IB_TC=104` | 团队约定：RDMA 流量类型，每次 NCCL 运行都设 |
| ⚠️ `NCCL_SOCKET_IFNAME` | **前缀匹配**！`eth1` 会带上 eth10-17（fabric 口）→ bind failed；`^` 排除也前缀且 ~16 项后失效；**`"=eth1"` 才是精确匹配** |
| ⚠️ 通道数 | 正名 `NCCL_MIN/MAX_NCHANNELS`（`NCCL_NCHANNELS` 不被识别）；容器里默认塌缩到 2 条（宿主 16） |
| ⚠️ 计时 | NCCL 异步——`torch.cuda.synchronize()` 前后包住，否则假带宽 |

**拓扑感知调度**（topology.conf + tree + `--switches`）：多节点 RDMA 场景 Slurm 的核心价值，但⚠️ **有选择空间（≥3 节点/分区）才配；部分节点不在 fabric 上时配置有害**（无共同上层交换机的作业直接起不来）。（rdma-concepts 7、advanced-roce 8）

**fabric 配置两种形态**（advanced-roce 1.2/1.3）：手写 IPv4 /24（点对直连，简单集群）vs metadata 方案（VRF + fd02:: + 叶侧路由，rail-optimized 正确形态）；⚠️ DO 的 `10.0.0.0/8` 跨区域路由不在 netplan——`netplan apply` 会冲掉它，需持久化。

[↑ 返回目录](#top)

## 9. 共享存储 <a id="s9"></a>

- 对象存储（DO Spaces）+ rclone：定位是**大文件的存取层**（copy/sync/挂载），不是 POSIX 文件系统——**无跨机文件锁**（约定一文件一写者）、小读写即 S3 请求、Python 环境别放上去；
- rclone mount 的参数决定跨机可见延迟：write-back 1s + dir-cache 5s ≈ 2–6 s；
- NFS 的 root squash：只 squash root（特权声明），普通 UID 透传；管理员别用 root 代建用户目录（属主变 nobody）；跨节点识别属主要求同名同 UID。

[↑ 返回目录](#top)

## 10. 容器 <a id="s10"></a>

**本质**：cgroup 是进程的属性——容器进程是不是作业的后代决定限制生不生效。docker（dockerd 的孩子）**全部绕过**：CPU/MEM/GPU 限制失效、scancel 后容器残留（trap+wait+docker stop 兜底）。（✅ medium-concepts 6）

**docker 透传 GPU+RDMA 的四要素**（✅ advanced-roce 7，实测 162 GB/s 追平宿主机 163）：

| 要素 | 缺了会怎样 |
|---|---|
| `--privileged` | RDMA 注册内存 `ibv_reg_mr_iova2 Invalid argument` |
| `*_VISIBLE_DEVICES` 传**物理索引**（探针翻译） | 相对编号指向物理 0-3，socket 全配错 |
| `NCCL_MIN/MAX_NCHANNELS=16` | 通道塌缩到 2 条，1/19 带宽 |
| **不传 `--cpuset-cpus`** | 限在作业核内带宽腰斩（容器内 NCCL 更吃核） |

外加：`--device=/dev/kfd` `/dev/dri` `/dev/infiniband`、`--network host`（RoCE GID/可达性在宿主栈，功能必需）、`--ipc host --shm-size`、`-e` 转发身份契约（不带值的 `-e` 从 client 环境转发）、⚠️ 续行符后不能写注释。

**路线定位（✅ roce-2 已验收）**：docker 手工透传 = 云上自建/单用户的务实路线（**已降级备用**）；主流路线 **Pyxis+Enroot 已部署并验收通过**——同实验 **163.28 GB/s** 追平基线、**四要素全部不需要**（`--privileged` 是 docker namespace 的产物，非 RDMA 固有需求；相对编号天然正确；通道不塌缩；memlock 继承）、scancel 零残留。实测新变量：**容器内 NCCL 比宿主机吃核**——32 核 -29%，80 核回满（`--cpus-per-gpu=20` 是 MI325 的 enforce-binding 上限）；与 docker 的本质差别是"**限得住、也能显式放宽**"。（✅ advanced-roce-2）

[↑ 返回目录](#top)

## 11. 大坑索引（跨文档汇总，按踩中概率排序） <a id="s11"></a>

| # | 坑 | 一句话修法 | 出处 |
|---|---|---|---|
| 1 | `127.0.1.1 <hostname>` 让每台把自己解析成回环 | 删该行，/etc/hosts 统一指向内网 IP | basic 3.x |
| 2 | "ping 不通"≠"网络不通" | 分清协议：云防火墙常只放 tcp 不放 icmp | advanced-roce 1.1 |
| 3 | `netplan apply` 冲掉 DO 的 10/8 跨区域路由 | 持久化 91-vpc-route.yaml | advanced-roce 3.3 |
| 4 | sbatch 输出路径在执行节点解释 | `-o` 指到共享存储 | basic-hpc 7.3 |
| 5 | 计算节点缺 slurm-client（scontrol/srun） | 显式装；sbatch 脚本在 compute 上执行 | basic-3-8vcpu 1 |
| 6 | GPU 作业缺 gres.conf 的 `File=` | AMD 写对物理 renderD；NVIDIA 写 /dev/nvidiaN | medium-concepts 3.3 |
| 7 | MUNGE key 分发时接收端 ssh 带 `</dev/null` | stdin 就是 key，别重定向 | advanced-roce 3.4 |
| 8 | `NCCL_SOCKET_IFNAME` 前缀匹配 | `"=eth1"` 精确匹配 | advanced-roce 6.7-4 |
| 9 | NCCL 异步计时假带宽 | synchronize 前后包住 | advanced-roce 6.7-1 |
| 10 | 会合端口写死 29500 | `$((29500 + SLURM_JOB_ID % 100))` | advanced-roce 6.7-6 |
| 11 | CUDA_VISIBLE_DEVICES 是相对编号 | 物理身份靠 busId / open / nvidia-smi -L | medium-concepts 3.6 |
| 12 | 容器在作业 cgroup 外（限制全失效 + scancel 残留） | 透传清单 or 迁 apptainer；trap+docker stop | medium-concepts 6 |
| 13 | dd 测挂载盘是 VFS 缓存速度 | 真实上传看 journalctl | advanced-roce 2.3 |
| 14 | srun 吃 stdin（bash -s 喂脚本时） | 每个 srun 加 `</dev/null` | basic-concepts 3.8 |
| 15 | 续行符 `\` 后写注释 | 注释单独成行 | advanced-roce 7.4-9 |
| 16 | 往 slurm.conf 加 plugstack include → **5 台 slurmd 全起不来** | Slurm 自动读 sysconfdir/plugstack.conf，slurm.conf 零改动 | advanced-roce-2 1.4 |
| 17 | pyxis 在头文件版本不符的机器上编译 | head 装 `libslurm-dev` 构建（spank.h 不在 plugins-dev 里），产物二进制全集群分发 | advanced-roce-2 1.2 |
| 18 | `--cpus-per-gpu` 超 socket 核区 + enforce-binding → PENDING 永不排上 | MI325 上限 20（socket 核区 80 个） | advanced-roce-2 4.3 |
| 19 | 对照实验不带占位作业 → 落错 socket 还当成功 | 提前必查探针行（物理卡/核/HCA 三者同 socket） | advanced-roce-2 4.3 |

[↑ 返回目录](#top)

## 12. 后续实验建议与主流未做项 <a id="s12"></a>

### 12.1 值得做的实验（按价值排序）

| # | 实验 | 为什么 / 前置 | 验收标准 |
|---|---|---|---|
| 1 | **b300x8-2 换到 fabric 宿主机** | 它是当前最大短板：跨节点只有 eth1（~1.5 GB/s）；换掉后 nvidia 分区才有 rail 感知 | 1.3 的 metadata 不再 400；B300 fabric AllReduce 对照 amd 组 |
| 2 | **nccl-tests 基线**（all_reduce_perf 等） | 业界标准工具，比自写程序更能与外界对标；同时验证 `srun --mpi=pmix` 跑真 MPI 程序（装 openmpi） | 跑通 + 记录单机/跨节点基线 |
| 3 | **每条 rail 的裸 RDMA 基线**（ib_write_bw） | NCCL 163 GB/s 是聚合值；eth5 损坏后 socket0 只剩 3 条 rail 的影响需要分解 | 每 rail 带宽表，定位故障口影响 |
| 4 | **topology.conf**（触发条件满足后） | b300x8-2 上 fabric 或任一分区加第 3 台时 | SLURM_TOPOLOGY_ADDR 与 leaf 一致；drain 一台后作业按 Topology 原因排队 |
| 5 | **分布式训练真负载**（DDP/FSDP） | AllReduce 是合成基线；真负载含数据加载（host 内存热路径，`--mem-bind=local` 届时可能见效） | 吞吐曲线 + 各分区对照 |
| 6 | checkpoint + `--signal=B:USR1@N` + `--requeue` | 长训练作业的容错标配 | 超时前存档、重排队续跑 |
| 7 | **Pyxis 在 nvidia 分区（B300）对照** | amd 分区已验收；B300 无 fabric 双机，用 eth1 组先验机制（112 核/socket 的核上限待测） | 与宿主机 eth1 基线（1.47）对照 |

### 12.2 主流但未做的实践（工程补课清单）

| 领域 | 主流做法 | 当前状态 / 建议 |
|---|---|---|
| **多用户** | 普通用户 + 全节点同名同 UID + sacctmgr association + `AccountingStorageEnforce=associations` + 配额 | 全 root 单用户；上多用户前：建用户、收 docker 权限（docker 组≈root）、按 medium-concepts 6.6 的清单走 |
| **容器** | Apptainer / Pyxis+Enroot（进程在作业内） | **Pyxis+Enroot 已部署验收通过**（roce-2，默认路线）；docker 降级备用；B300 分区对照未做（12.1-7） |
| **镜像分发** | 私有 registry（push 一次、各节点 pull 同一 digest） | docker 镜像手动 pull（39.4 GB × 2）+ pyxis `.sqsh` 本地直转（28.4 GB × 2）；节点多了必须上 registry，各节点 enroot import 同一份 |
| **会计库备份** | 定期 mysqldump（数据在 head 本地盘） | 未配；head 磁盘坏=历史丢 |
| **MUNGE key 轮换** | 节点退役/合规时重生成分发 | 单集群无轮换记录 |
| **AutoDetect** | nvml/rsmi 自动清点 GPU | Ubuntu 包无 gpu_nvml（NVIDIA 只能显式）；AMD 可试 rsmi（我们用显式） |
| **Prolog/Epilog** | 作业前钩子检查/作业后清理（容器残留） | 未配；pyxis 路线下值得加（清 `--container-name` 的根文件系统缓存，roce-2 5） |
| **监控** | node_exporter/GPU exporter + 告警 | 未配（超出 Slurm 范畴，随规模补） |
| **启动时序** | IB 端口激活慢于 slurmd 的防护 | 未测（rdma-concepts 9 #9）；重启一台节点即验 |
| **RDMA 调优** | NCCL_IB_QPS_PER_CONNECTION / NCCL_P2P_CHUNKSIZE 等按硬件调 | 未做；参照 DO 文档"实测低于理论值"的建议项 |

[↑ 返回目录](#top)
