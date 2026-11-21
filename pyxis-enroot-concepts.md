# Pyxis + Enroot：概念与原理 <a id="top"></a>

> **定位**：容器在 Slurm 作业内的主流路线。2026-11-21 已在本集群部署并完成验收（全部可复现细节见 [advanced-roce-2.md](advanced-roce-2.md)），对照对象是 advanced-roce 7 定稿的 docker 手工透传路线。
>
> **证据约定**：标 ✅ 的在本集群实测过（roce-2 指其对应章节）；标 📖 的是通用行为/官方文档；标 ⚠️ 的是已知坑。

<!-- toc:start -->
**目录**

- [1. 一句话模型：容器只是文件系统](#s1)
- [2. 解决什么问题](#s2)
- [3. Enroot：无守护进程运行时](#s3)
- [4. Pyxis：SPANK 插件](#s4)
- [5. 运行时链路](#s5)
- [6. 对照 docker 与验收结论](#s6)
- [7. 落地手册](#s7)
- [8. 边界与未做](#s8)
<!-- toc:end -->

## 1. 一句话模型：容器只是文件系统 <a id="s1"></a>

**说穿了：Enroot 就是"拿镜像当根文件系统，跑一个普通进程"**。两步：把 `.sqsh`（squashfs 只读文件）挂成根文件系统，然后在这个根下 exec 你的程序——完事，出来的是个普通进程。容器里"神秘"的部分只剩文件系统；其余一切（权限、设备、网络、cgroup）走的都是普通进程的路。

"容器 vs 普通进程"的真正区别只有一个——**进程挂在谁的进程树下面**：

| | docker | Enroot |
|---|---|---|
| 文件系统 | 分层镜像，由 dockerd 管理 | 一个 `.sqsh` 普通文件，挂载即用 |
| 进程 | **dockerd 的孩子**（特权守护进程 fork） | **slurmstepd 直接 fork**（就是当前 UID） |
| 距离 Slurm | 作业进程树**之外** | 作业进程树**之内** |

这一行差异派生本文全部结论。两个由此而来的定位校准：

- **"容器运行时"没有了**：docker 的复杂来自 client → 特权 dockerd → uid 映射这条链，以及"Slurm 的分配要人工翻译成 client 参数"的转述成本（advanced-roce 7 的 20 行透传清单）；Enroot 不是换一个守护进程，是**这条链整条不存在**——设备可见性靠作业 cgroup 白名单（本来就有），权限就是进程自己的 UID；
- **不是"终极方案"，且隔离更少**：Apptainer 同样无守护进程、同样树内进程（HPC 圈部署面更广，镜像自成 SIF 格式）；Pyxis 依赖 SPANK，**离开 Slurm 不存在**；docker 的 dev/调试生态它也不替代。反向取舍也要认：**enroot 的隔离比 docker 少**（无独立网络栈、无 PID 隔离、无 uid 映射）——HPC 要的是"环境一致 + 不越权"（Slurm cgroup + 无特权进程已覆盖），不是"不可信代码的沙箱"；后者是 docker 的领域。

## 2. 解决什么问题 <a id="s2"></a>

docker 路线的三个根本痛点，全部由"进程在树内"一个事实消解（✅ 逐项实测，roce-2 3/5）：

| 痛点 | docker 路线 | Pyxis+Enroot |
|---|---|---|
| **限制失效** | 容器在作业 cgroup 外：CPU/MEM 限制只剩记账，作业可吃满整机 | "选-限-绑"全链条自动成立（✅ 容器内核与申请一致：80-159） |
| **生杀不同树** | scancel 杀不到容器，残留要 `trap+wait+docker stop` 兜底 | scancel 即全部回收（✅ 进程/挂载零残留） |
| **透传清单税** | 四要素 + 一串 flag 靠人记，漏一项静默劣化（通道塌到 2 条 = 1/19 带宽，不报错） | **四要素全免**（✅ privileged / 物理索引翻译 / NCHANNELS / network host 逐项实测不需要） |

治理收益：sacct 的 step 名是真实程序名（✅），容器负载不再是调度器黑盒。

**代价**（✅ 实测修正，都比预想小）：镜像转换 ~5 分钟/台（本地直转不重拉）；`--container-name` 的根文件系统缓存占磁盘（不带 name 即自动清理）；换来一个**新变量——核数**（§6，docker 时代限不限无所谓，现在申请多少核直接决定带宽）。

## 3. Enroot：无守护进程 <a id="s3"></a>

四件小事（📖 官方文档，转换一项 ✅ 实测）：

1. **import**：OCI 镜像 → `.sqsh`。`dockerd://<镜像>` 从本地 Docker daemon 直转（✅ 39.4 GB → 28.4 GB，~5 分钟），registry 用 `docker://`——**现有镜像直接复用，Dockerfile 不用改写**；
2. **create**：`.sqsh` 解包为用户级目录（交互调试用，作业里不需要）；
3. **start**：squashfs 只读挂载 + tmpfs 上层 overlay，exec 目标程序；
4. 全程 **unprivileged**：无特权守护进程、无 uid 映射、进程就是当前 UID——不需要 root 也不需要 docker 组（"docker 组 ≈ root"的越权面随之消失，concepts §12.2）。

**为什么必须转换镜像**：两种格式服务于不同的运行方式。OCI 镜像是**分层压缩包**——为 registry 传输与层去重设计，本身**不是文件系统**，必须由 dockerd 逐层解开叠成 overlay 才能用；`.sqsh` 是 **squashfs**——内核原生支持的只读文件系统，`mount x.sqsh` 直接挂、零解压。一句话：**docker 镜像是"给程序解压的原料"，`.sqsh` 是"给内核挂载的成品"**——把原料提前做成成品，守护进程就失去了存在的理由。转换是纯格式转换（内容不变所以镜像里的环境原样可用）、一次性成本（等价于把 `docker pull` 那步多产出一份文件），也是"slurmd 为什么不用干 dockerd 的活"的答案：直接跑 OCI 就得让 slurmd 解层叠层，等于把守护进程搬进 Slurm；选 squashfs 是用"转一次"的静态成本换掉"每次运行都要解"的动态成本。

推论：`.sqsh` 是普通文件，分发就是文件拷贝问题（本地盘/rsync/registry+各节点 import 均可）。

## 4. Pyxis：SPANK 插件 <a id="s4"></a>

SPANK（**S**lurm **P**lug-in **A**rchitecture for **N**ode and job (K)ontrol，"Kontrol" 借来凑出缩写）是 Slurm 的作业生命周期钩子机制：slurmd 在作业启动前后调用插件（📖 `man 7 spank`）。**Pyxis 是其中一个实现，做的事很薄**：

- 把 `--container-image`、`--container-mounts`、`--container-name` 等参数注册进 srun/sbatch 命令行；
- 启动钩子里调 enroot 挂文件系统，结束钩子里清理。

除此之外**不引入任何机制**：跨节点由 srun 铺开（每节点一个容器实例）、`SLURM_*` 与 NCCL 环境变量照常继承进容器——这是"薄"的实证：实验脚本里 NCCL 参数零改动，从 docker 版迁移只是把 20 行 docker run 换成 3 个 `--container-*` 参数（✅ roce-2 4）。

## 5. 运行时链路 <a id="s5"></a>

`srun --container-image=x.sqsh` 全链（与宿主机六步链对照，concepts §6）：

```
srun → slurmctld 选资源 → slurmd fork slurmstepd（建 cgroup：cpuset/memory/设备白名单）
     → SPANK 启动钩子（Pyxis）：enroot 挂 .sqsh overlay
     → slurmstepd 在容器根下 exec 任务进程
        → 进程是 slurmstepd 的孩子 → 就在 job_<id>/step_*/task_* 树内
        → cpuset / memory.max / *_VISIBLE_DEVICES / ulimit -l 全部天然生效
```

**GPU/RDMA 怎么进容器：没有"容器特有"的一步**——cgroup 白名单放行、slurmstepd 注入 `*_VISIBLE_DEVICES`（相对编号在白名单内枚举出来就是分到的卡，✅ 与宿主机同一条链）。这正是零透传清单的原因，也顺带解释了 docker 的两个坑为什么在这里不存在：

- docker 要物理索引翻译，因为容器无 cgroup、相对编号会指向物理 GPU 0-3；这里 cgroup 在，相对编号天然正确；
- docker 通道塌缩到 2 条是容器环境的默认行为差异；这里容器内就是 16 条（✅）。

## 6. 对照 docker 与验收结论 <a id="s6"></a>

| 维度 | docker 透传（advanced-roce 7，✅ 162.43 GB/s） | Pyxis+Enroot（✅ 163.28 GB/s） |
|---|---|---|
| 进程树 | dockerd 的孩子，作业树外 | slurmstepd 的孩子，作业树内 |
| CPU/MEM 限制 | 失效；手动 `--cpuset-cpus` 反而腰斩（88） | 自动生效；核数要给够（见下） |
| scancel | 残留，脚本兜底 | 进程/挂载零残留 |
| RDMA | `--privileged` + `--device=/dev/infiniband` | 白名单内自动可见（✅ IB 实测；privileged 是 docker namespace 的产物，非 RDMA 固有需求） |
| memlock | `--ulimit` 手动带 | 继承 slurmd（✅ 容器内 unlimited） |
| 特权 | `--privileged` | 无 |

**验收结论**（✅ roce-2 4.1）：同实验（MI325×2 fabric AllReduce）**163.28 GB/s ≥ 163 基线、零透传清单**——迁移标准达成，pyxis+enroot 为本集群容器默认路线，docker 降级备用。

**实测新知——核敏感性**（✅ roce-2 4.2，把 advanced-roce 7.3-11 的未解项量化了）：

| 形态 | 核（每节点） | busbw |
|---|---|---|
| 宿主机 | 32 | 163.23 GB/s |
| 容器 | 32 | **116.11 GB/s（-29%）** |
| 容器 | 80 | **163.28 GB/s（回满）** |

机制未深究（疑与容器内 P2P 路径差异使更多数据走 CPU 暂存有关）。工程结论：**容器内 NCCL 比宿主机吃核**——docker 时代"限核就腰斩、想放宽只能整机"，pyxis 时代"限得住、也能显式放宽"（调申请参数即回满）。**这是两条路线在"限"上的本质差别**，多用户下决定性。

## 7. 落地手册 <a id="s7"></a>

**安装**（✅ roce-2 1 可复现流程）：

- enroot 官方 deb（GitHub releases）全集群 `apt install`；
- pyxis 源码 `make`（无预编译 deb，无第三方依赖）。⚠️ **必须在同版本头文件的机器上构建**：head 装 `libslurm-dev`（spank.h 在这，`slurm-wlm-basic-plugins-dev` **不含头文件**；操作机的 apt 源可能是别的版本）。产物 `spank_pyxis.so` 二进制全集群分发——SPANK 插件由 slurmd dlopen，不链接 libslurm，版本约束只在构建时；
- 插件放 Ubuntu 插件目录 `/usr/lib/x86_64-linux-gnu/slurm-wlm/`（⚠️ `/usr/lib/slurm/` 不是本机布局）；配置链 `/etc/slurm/plugstack.conf` → `include plugstack.conf.d/pyxis.conf` → `required <so 路径>`，6 台一致；
- ⚠️ **slurm.conf 一行都不用改**：Slurm 自动读 `sysconfdir/plugstack.conf`。往 slurm.conf 加 `include plugstack.conf` 会让解析器撞上 SPANK 的 `required` 语法——**5 台 slurmd 全部起不来**（实测踩中：slurmd failed、scontrol reconfigure fatal）；
- 装完 `systemctl restart slurmd`（不杀在跑作业），slurmctld 不动。

**作业参数**（✅ roce-2 4.4 的生产模板）：

```bash
srun -p amd -N2 --ntasks-per-node=1 --gpus-per-node=4 --cpus-per-gpu=20 \
      --gres-flags=enforce-binding --mem-bind=local \
      --container-image=/root/rocm-torch.sqsh \
      --container-mounts=/opt/torch-2.14.1:/opt/torch-2.14.1,/mnt/ds/hpc:/work \
      --container-workdir=/work <程序>
```

- ⚠️ **`--cpus-per-gpu` 上限 20（MI325）**：enforce-binding 把核圈在 GPU 所在 socket 的 `Cores=` 区间（80 个），20×4=80 是上限，超了 PENDING(Resources) 永远排不上；
- ⚠️ 对照实验前必查探针行（物理卡、核、HCA 三者同 socket）——不带占位作业直接提会落 socket0，而 HCA 固定 socket1 的 mlx5 时测的是跨 socket 网卡；
- NCCL 环境变量随作业环境自动继承进容器（✅ 不需要 `--container-env`）；**docker 踩过的 NCCL 数据面坑在 Enroot 里原样存在**（`"=eth1"` 精确匹配、synchronize 计时等，见 advanced-roce 6.7 坑表）。

**镜像与残留**：

- `.sqsh` 放本地盘——**别放 DO Spaces 挂载点**（concepts §9，squashfs 随机读在 fuse 上不可用）；
- ⚠️ `--container-name=xxx` 会把容器根文件系统持久化（复用是设计目的）；**不带 name 作业结束自动清理**。清残留：`enroot remove -f <name>`（多用户下可配 Epilog）。

## 8. 边界与未做 <a id="s8"></a>

1. **AMD 侧完全可用**（✅ 预判被推翻）：kfd/renderD/IB 在容器内自动可见，**不需要** `--container-mounts` 带设备——验收实验就是在 AMD 分区跑的；
2. **squashfs 挂载依赖内核** overlay/fuse（Ubuntu 24.04 原生满足）；禁 unprivileged mount 的站点 fallback 是 Apptainer（同样树内，镜像自成 SIF 格式）；
3. **镜像分发是新增运维项**：28 GB `.sqsh` × 节点数；节点多了配私有 registry + 各节点 import；
4. **未做**：B300（nvidia 分区，112 核/socket）的 pyxis 对照与核上限、`--container-save` 镜像保存流、多用户下的 enroot 运行时目录配额。

[↑ 返回目录](#top)
