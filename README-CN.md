# 在 DigitalOcean 上自建 Slurm HPC 集群：实操笔记与复现手册

在 DigitalOcean Droplet 上从零搭建自管 Slurm 集群（head + CPU / GPU 计算节点），挂载共享存储，安装 PyTorch / MPI / Docker，并跑通、实测多机 PyTorch **AllReduce** 测试（gloo / NCCL / RCCL）的完整笔记与脚本——含一套 RoCE fabric 异构集群（AMD MI325x8 + NVIDIA B300x8）。每篇文档都按"可复现"标准写作：代码块按顺序执行即可得到同一套集群，实测结果和验证记录附在文内。

- **环境**：Ubuntu 24.04、Slurm 23.11.4（apt 源）、MUNGE、cgroup v2、PyTorch 2.15、OpenMPI、Docker、Pyxis+Enroot
- **操作方式**：所有集群操作从一台操作机（nuc，即本仓库所在机器）通过 ssh 执行
- **凭证约定**：`DIGITALOCEAN_ACCESS_TOKEN` 等凭证只放 `doctl` 登录态或环境变量，**不写进仓库里的任何文件**
- **文档语言**：本仓库中英混合。**双语文档（中/英各一份，成对维护）**只有三对——`concepts`（总纲）、`basic-hpc`（CPU 集群手册）、`advanced-roce`（RoCE 集群手册），英文版统一加 `-en` 后缀；**其余全部文档（各集群手册、七份原理文档、项目文档）均为中文**。README 以语言区分：本文件中文，[README.md](README.md) 英文

## 目录

### 从这里开始

| 文档 | 说明 |
|---|---|
| [concepts.md](concepts.md) / [concepts-en.md](concepts-en.md)（中/英） | **知识总纲**——汇总所有原理文档与集群手册的关键知识点，日常先看这份，需要完整推导/命令/实测数据时按文中出处跳转；含大坑索引与后续实验/工程待办清单 |

### 一、集群搭建手册（怎么搭）

| 文档 | 集群形态 | 说明 |
|---|---|---|
| [basic-atl1-2-8vcpu-1-h200.md](basic-atl1-2-8vcpu-1-h200.md) | DO atl1：1 head + 2 CPU + 1×H200 | 第一个集群（4 台）。单区域、单厂商，全流程最简，适合入门 |
| [basic-3-8vcpu-3-h100.md](basic-3-8vcpu-3-h100.md) | DO nyc2：1 head + 3 CPU + 3×H100 | 可复现重建手册（7 台）。变量文件 + 幂等步骤 + 验收脚本（[rs-nyc2-conf/verify-cluster.sh](rs-nyc2-conf/verify-cluster.sh)），全 PASS 才算复现成功 |
| [medium-heterogeneous.md](medium-heterogeneous.md) | 跨区域 ATL1+SFO2+NYC2：CPU + NVIDIA H100 + AMD MI300X×8 | 跨区域、异构（AMD + NVIDIA）4 台。共享存储用 rclone mount（DO Spaces），含 MI300X contracted fleet 建机与 AMD 相关验证清单 |
| [basic-hpc.md](basic-hpc.md) / [basic-hpc-en.md](basic-hpc-en.md)（中/英） | DO nyc2：1 head + 3 CPU | 无 GPU 管理负担的全链实验：NFS → OpenMPI → mpi4py → PMIx（原生客户端、与 Slurm 的 A/B）→ Slurm → srun/torchrun/mpirun 仲裁 → PyTorch 分布式 → 容器 |
| [advanced-roce.md](advanced-roce.md) / [advanced-roce-en.md](advanced-roce-en.md)（中/英） | 跨区域 ATL1+SFO2：1 head + 1 CPU + 2×AMD MI325x8 + 2×NVIDIA B300x8 | **RoCE fabric 异构集群（6 台）**：rail-optimized fabric（手写 /24 与 DO metadata 两种形态）、Slurm（GRES/NUMA）、RDMA 必做项（memlock + PMIx）、16 GiB AllReduce 对照（fabric RDMA 163 vs eth1 3.4/1.5 GB/s）、同机并发、docker GPU+RDMA 透传调查（9→162 GB/s） |
| [advanced-roce-2.md](advanced-roce-2.md) | 同一集群 | **RoCE 集群上的 Pyxis+Enroot 部署与验收**：enroot 4.2.1 + pyxis 0.24.0 安装（含构建坑）、`dockerd://` 镜像转换、docker 四要素逐项推翻、同实验 163.28 GB/s 零透传验收通过、核敏感性实测（32 核 -29%、80 核回满）、scancel/sacct 治理验证、坑 16-21 |

### 二、原理与笔记（为什么这么做）

| 文档 | 内容 |
|---|---|
| [basic-3-8vcpu-3-h100-concepts.md](basic-3-8vcpu-3-h100-concepts.md) | Slurm 集群概念：架构分工、MUNGE、cgroup v2、GRES、root squash、容器边界、版本差异（23.11 经典布局） |
| [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) | 异构集群关键原理：GRES 三要素、`--gres` 与 `--gpus`、调度与分配、NUMA 对齐、设备隔离等 |
| [cgroup-concepts.md](cgroup-concepts.md) | cgroup 入门：亲手用命令限制一个进程（v1/v2、常用控制器、限额验证的坑） |
| [basic-concepts.md](basic-concepts.md) | 应用部署相关概念与实测笔记：gloo / NCCL 后端、网卡与环境变量（两个坑）、跨节点通信实测 |
| [pmix-concepts.md](pmix-concepts.md) | PMIx：wire-up 问题、client/server 架构、PMI-1/2→PMIx、与 Slurm 的集成深浅、各启动器的变量对照 |
| [rdma-concepts.md](rdma-concepts.md) | Slurm 如何管理 RDMA（IB/RoCE）：主流做法（整机独占 + NCCL 自选）、memlock 两级配置、NCCL 参数坑、拓扑感知调度（何时有益何时有害）、容器里的 RDMA（实测） |
| [pyxis-enroot-concepts.md](pyxis-enroot-concepts.md) | Pyxis+Enroot 容器路线：容器只是文件系统（进程树内）、镜像为什么要转换（OCI 分层 vs squashfs）、SPANK、与 docker 的对照及实测验收、核敏感性 |

### 三、测试项目（代码 + 文档 + 实测日志）

每个项目目录包含：作业脚本（`.sbatch`）、测试程序、提交脚本（`run_all.sh` / `run.sh`）和 `logs/`（对应集群当时的真实输出）。

| 项目 | 文档 | 内容 |
|---|---|---|
| [project1/](project1/) | [basic-project1.md](basic-project1.md) | CPU 节点 PyTorch all_reduce 带宽测试（gloo），1/2/3 节点规模 |
| [project2/](project2/) | [basic-project2.md](basic-project2.md) | GPU 节点 PyTorch all_reduce（NCCL，`srun` 发起，多节点 H100） |
| [project2-1/](project2-1/) | [basic-project2-1.md](basic-project2-1.md) | NCCL all_reduce（`torchrun` 发起），并与 project2 对比 |
| [project2-2/](project2-2/) | [basic-project2-2.md](basic-project2-2.md) | MPI 体系发起任务（`mpirun` 与 `srun --mpi=pmix`），含最小 MPI 程序与负面测试 |
| [project3/](project3/) | [basic-project3.md](basic-project3.md) | GPU 节点上的容器化 NCCL all_reduce（docker），含 Slurm 管不到容器的边界讨论 |
| [project10/](project10/) | [medium-project10.md](medium-project10.md) | AMD 节点 2 张 GPU 的 AllReduce（RCCL），GPU / CPU 核 / 内存 NUMA 对齐 |
| [advanced/hpc/](advanced/hpc/) | [advanced-roce.md](advanced-roce.md) 第 6–7 章 + [advanced-roce-2.md](advanced-roce-2.md) 第 4 章 | 16 GiB AllReduce 全套（fabric RDMA / eth1 TCP / B300 对照）、同机并发脚本、docker 透传与 pyxis 变体脚本；`logs/` 精选 13 份证据日志（README 逐份对应章节） |

项目文档的通用用法：把脚本放到共享存储（NFS 或 rclone 挂载点）上，再登录 head 用 `sbatch` 提交；具体步骤见各文档"快速开始"一节。

### 四、配置与工具

| 目录 | 内容 |
|---|---|
| [rs-nyc2-conf/](rs-nyc2-conf/) | nyc2 集群（basic-3-8vcpu-3-h100.md）：`env.sh` 变量文件、`verify-cluster.sh` 验收脚本、`conf/`（slurm.conf 等；`slurmdbd.conf` 含数据库密码，已被 .gitignore 忽略） |
| [medium-conf/](medium-conf/) | 跨区域异构集群（medium-heterogeneous-concepts.md）的 Slurm 配置文件：`slurm.conf` / `slurmdbd.conf` / `gres.conf` / `cgroup.conf` |
| [advanced/](advanced/) | RoCE 集群（advanced-roce.md）：fabric netplan 模板与 `gen-netplan.sh`、`slurm/`（四份 Slurm 配置）、`hpc/`（AllReduce 全套脚本与精选日志） |
| [backup/](backup/) | 各文档与脚本的旧版本备份（已被 .gitignore 忽略，不随仓库分发） |

## 使用须知

1. **执行约定**：各手册的所有命令都在**本文件所在目录**（仓库根目录）下执行，路径一律用相对路径；代码块按章节顺序执行；需要变量的文档先 `source` 对应的 `env.sh`（见各文档"约定与变量"一节）。
2. **快照会过期**：文档中的内网/公网 IP、镜像 ID 是构建当时的快照。重建后 IP 会变化（用 `doctl` 按 droplet 名字查），镜像 ID 会随 DO 更新而变（用 slug 解析当前镜像）。
3. **危险操作**：手册中的"拆除"章节会销毁 droplet，属危险操作，执行前需人工确认（basic-3-8vcpu-3-h100.md 第 9 节等）。
4. **日志是实测输出**：`project*/logs/` 与 `advanced/hpc/logs/` 下是当时在对应集群跑出的真实结果，重跑作业号、部分数值会不同。
5. **版本漂移**：apt 源的包版本会随时间更新；复现时若版本漂移，以各文档验收脚本的期望值为准再调整。

## License

[MIT](LICENSE)
