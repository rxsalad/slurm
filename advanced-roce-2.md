# 自建 Slurm 集群（Pyxis + Enroot 容器路线） <a id="top"></a>

在 [advanced-roce.md](advanced-roce.md) 的集群上部署 Pyxis + Enroot，完成 advanced-roce 7.4 定下的迁移验收：**同实验（AMD 双机 fabric AllReduce）跑出 ≥163 GB/s 且不需要 docker 透传清单**。结论先行：**验收通过**（163.28 GB/s，零透传），另测得容器形态的核敏感性（32 核掉三成、80 核回满）。

- **状态**（2026-11-21 单日完成）：部署 + 镜像转换 + 单节点冒烟 + 双机对照实验 + 治理验证（scancel/sacct/清理）全部实测通过。
- **版本**：Slurm 23.11.4（集群既有）+ enroot 4.2.1（官方 deb）+ pyxis 0.24.0（源码构建）。
- **写法**：与 advanced-roce.md 同一"可复现"标准；机器清单与变量沿用其第 0 章，本文不重复。

| 章 | 内容 |
|---|---|
| [1 部署](#s1) | enroot deb + pyxis 源码构建（版本坑）、SPANK 三级配置、两个致命坑 |
| [2 镜像转换](#s2) | `dockerd://` 从本地 docker 直转 .sqsh |
| [3 单节点冒烟](#s3) | docker 四要素逐项自动满足的验证清单 |
| [4 双机对照实验](#s4) | 116 → 163.28 的归因（核数）、三形态对照矩阵 |
| [5 治理验证](#s5) | scancel 残留、sacct 可见性、容器缓存清理 |
| [6 结论与坑清单](#s6) | 迁移结论、坑索引（接 advanced-roce 6.7/7.4 编号） |

## 1. 部署 <a id="s1"></a>

### 1.1 enroot（6 台）

官方 deb 一次下载、全集群分发：

```bash
# 操作机
curl -sL -o enroot.deb "https://github.com/NVIDIA/enroot/releases/download/v4.2.1/enroot_4.2.1-1_amd64.deb"
for h in $ALL; do scp -q enroot.deb root@$h:/root/; ssh -n root@$h 'apt-get install -y -qq /root/enroot.deb && rm /root/enroot.deb'; done
```

### 1.2 pyxis（源码构建，必须在 head 上）

pyxis 0.24.0 没有预编译 deb，`make` 即可（无第三方依赖），但有两个版本坑：

1. **构建机必须与集群同版头文件**：pyxis 编译要 `slurm/spank.h`，在 head（noble 源 = 23.11.4）上装 `libslurm-dev` 构建。操作机装 dev 包会拉到别的版本——**不在操作机上编**；
2. `slurm-wlm-basic-plugins-dev` **不含任何头文件**，正确的是 `libslurm-dev`（spank.h 在 `/usr/include/slurm/spank.h`）。

```bash
ssh -n root@$HEAD 'apt-get install -y -qq make gcc libslurm-dev >/dev/null
  cd /root && curl -sL -o pyxis.tar.gz https://github.com/NVIDIA/pyxis/archive/refs/tags/v0.24.0.tar.gz
  tar xf pyxis.tar.gz && cd pyxis-0.24.0 && make -s all && make install libdir=/usr/lib >/dev/null'
```

产物两件：`spank_pyxis.so`（插件本体）、`pyxis.conf`（`required <so 路径>` 一行）。构建只做一次，`spank_pyxis.so` 二进制可原样分发到 6 台（SPANK 插件由 slurmd dlopen，不链接 libslurm，版本绑定的只有构建时的头文件）。

### 1.3 SPANK 三级配置（6 台一致）

```bash
# 插件放 Ubuntu 打包的插件目录（与 gres_gpu.so 同目录）
install -m 644 spank_pyxis.so /usr/lib/x86_64-linux-gnu/slurm-wlm/
# 配置链：/etc/slurm/plugstack.conf（slurmd 自动读取，见坑 16）→ 子配置 → 插件
echo "include /etc/slurm/plugstack.conf.d/pyxis.conf" > /etc/slurm/plugstack.conf
printf "required /usr/lib/x86_64-linux-gnu/slurm-wlm/spank_pyxis.so\n" > /etc/slurm/plugstack.conf.d/pyxis.conf
```

一致性校验（slurm.conf / plugstack.conf / pyxis.conf 三个 md5 六台全同），然后**只重启 5 台 compute 的 slurmd**（`systemctl restart slurmd`，不杀在跑作业，advanced-roce 3.7 已验）+ head `scontrol reconfigure`；slurmctld 不动。

**验证生效**：`srun -p cpu --container-image=nonexistent.sqsh hostname` 报 `spank: required plugin spank_pyxis.so: task_init() failed`——插件已由 slurmstepd 加载、参数已被 srun 接受（错在镜像不存在）。

### 1.4 部署坑（两个差点全集群瘫痪）

| # | 坑 | 现象 | 修法 |
|---|---|---|---|
| 16 | **把 plugstack.conf 再 include 进 slurm.conf** | slurm.conf 解析器不认 SPANK 的 `required` 语法 → **5 台 slurmd 全部起不来**、`scontrol reconfigure` fatal | 不加。Slurm **自动**读 `sysconfdir/plugstack.conf`（Ubuntu 即 /etc/slurm/plugstack.conf），slurm.conf 一行都不用改 |
| 17 | **插件装到 `/usr/lib/slurm/`** | 该路径在 Ubuntu 打包下不存在（插件的真目录是 `/usr/lib/x86_64-linux-gnu/slurm-wlm/`） | 装 slurm-wlm 目录，pyxis.conf 里写同一路径 |

（编号接 advanced-roce 6.7/7.4 坑表；16 是**实测踩中**：restart 后 5 台 slurmd failed，journalctl 的 Parse error 直接给出原因。）

## 2. 镜像转换 <a id="s2"></a>

enroot import 的 `dockerd://` 协议**直接从本地 Docker daemon 取镜像**，不用重拉 39.4 GB：

```bash
for h in $MI325; do ssh -n root@$h 'nohup enroot import -o /root/rocm-torch.sqsh \
  "dockerd://rocm/pytorch:rocm7.2.2_ubuntu24.04_py3.12_pytorch_release_2.7.1" \
  > /tmp/enroot-import.log 2>&1 &'; done
```

实测：两台并行各 **~5 分钟**，39.4 GB 镜像 → **28.4 GB** `.sqsh`（squashfs 压缩），落本地盘（1.9 T 余量充足）。`.sqsh` 是普通文件，分发就是常规文件拷贝问题；**不放 /mnt/ds**（rclone fuse 上的 squashfs 随机读不可用）。

## 3. 单节点冒烟（docker 四要素逐项验证） <a id="s3"></a>

advanced-roce 7.4 的透传四要素，在 pyxis 容器里全部**自动满足**——每项都在容器内实测：

| docker 要素 | pyxis 实测（容器内） | 凭据 |
|---|---|---|
| `--privileged`（RDMA） | **不需要**：`/dev/infiniband/` 可见（uverbs0 等）、fabric 实验跑通 RDMA 注册内存 | 冒烟 `ls /dev/infiniband`；作业 79/83 `NET/IB : Using ...RoCE` |
| 物理索引翻译（ROCR） | **不需要**：`ROCR=0,1` 相对编号在 cgroup 白名单内枚举就是分到的卡 | 冒烟 + 探针行物理卡与核同 socket |
| `NCCL_MIN/MAX_NCHANNELS=16` | **不需要**：容器内默认就是 16 条（docker 塌缩到 2 的坑不存在） | 作业 79 日志 `Channel 00/16` |
| 不传 cpuset（容器吃核） | **cgroup 自动限**：核 80-87/80-159 与申请一致；但核数变成新变量（见 4.3） | 探针 + sacct AllocTRES |
| （第五项）`--network host` | 不需要：容器本就在宿主网络栈 | OOB eth1 地址直接可用 |
| memlock `--ulimit` | 不需要：从 slurmd 继承 | 容器内 `ulimit -l` = unlimited |

冒烟命令（amd 分区，容器内 torch 层验证 cgroup 白名单粒度）：

```bash
srun -p amd -N1 -n1 --gpus=2 --cpus-per-gpu=4 --gres-flags=enforce-binding \
  --container-image=/root/rocm-torch.sqsh --container-name=smoke \
  --container-mounts=/opt/torch-2.14.1:/opt/torch-2.14.1 \
  /opt/torch-2.14.1/bin/python -c 'import torch; print(torch.cuda.device_count())'
# 2 —— 只见分到的卡；torch 2.14.1+rocm7.2 容器内正常
```

## 4. 双机对照实验：116 → 163.28 的归因 <a id="s4"></a>

脚本 [advanced/hpc/amd_allreduce_fabric_pyxis.sbatch](advanced/hpc/amd_allreduce_fabric_pyxis.sbatch)（已同步 `/mnt/ds/hpc/`）：与 advanced-roce 7 的 docker 版同题——同一测量程序、GPU 4-7（socket1）、`NCCL_IB_HCA=mlx5_4-7` 等参数全同，NCCL 变量走作业环境继承（不用 `-e` 逐个转发）。**与 docker 版的本质差异**：探针只留证据（不再生成 `--device` 列表和物理索引翻译）、第二步从 20 行 docker run 换成 3 个 `--container-*` 参数。

socket1 落座沿用占位技巧（advanced-roce 6.7-2）：先提 `sleep` 占位作业拿走 socket0（4 卡 + 32 核），`sleep 5` 后正式作业自然落 GPU 4-7。

### 4.1 三形态对照矩阵

| 形态 | 作业 | 核（每节点） | busbw | 透传清单 |
|---|---|---|---|---|
| 宿主机（advanced-roce ①基线） | 27 | 32（8/GPU） | **163.23 GB/s** | — |
| docker（advanced-roce ⑤定稿） | 72 | 整机（不传 cpuset） | 162.43 GB/s | 四要素 + 20 行参数 |
| **pyxis（本题）** | 79 | 32（8/GPU，cgroup 内） | **116.11 GB/s** | **零** |
| **pyxis + 多核** | 83 | 80（20/GPU） | **163.28 GB/s** | **零** |

全部 checksum OK、16 通道、`NET/IB : 4×RoCE`（凭据链完整：探针物理卡 renderD161-185 + 核 80-159 对齐 mlx5_4-7 rail）。

### 4.2 归因：容器内 NCCL 更吃核（advanced-roce 7.3-11 未解项的量化）

- 作业 79 排除通道塌缩（16 条正常）后，唯一剩余变量是核：**宿主机 32 核跑 163、容器 32 核只有 116（-29%）**——7.3-11 的"容器内 NCCL 更吃核"在 pyxis 路线**复现且可量化**；
- `--cpus-per-gpu` 8→20（32→80 核）后回到 **163.28**：核数补足即满血。
- **与 docker 路线的对照意义**：docker 里"限核就腰斩（88）"无解——容器不在 cgroup 内，想放宽只能整机；pyxis 是**限得住、也能显式放宽**（改申请参数），多用户下这个差别是本质的。

### 4.3 enforce-binding 的核区上限（踩坑后实测）

`--cpus-per-gpu=32`（128 核）+ `enforce-binding` 会 **PENDING(Resources) 凑不齐**：核被强制圈在 GPU 所在 socket 的 `Cores=` 区间（MI325 socket1 = 80 个核），128 > 80 无解。**MI325 上 GPU 作业核申请的上限是 `--cpus-per-gpu=20`**（80 核恰好占满 socket1）。另一个坑：不带占位作业直接提，作业落 socket0（GPU 0-3）而 HCA 固定 socket1 的 mlx5_4-7，测的是跨 socket 网卡而非核数（作业 80 取消重测）。

### 4.4 生产参数（本集群 MI325 fabric 作业）

```bash
srun -p amd -N2 --ntasks-per-node=1 --gpus-per-node=4 --cpus-per-gpu=20 \
      --gres-flags=enforce-binding --mem-bind=local \
      --container-image=/root/rocm-torch.sqsh \
      --container-mounts=/opt/torch-2.14.1:/opt/torch-2.14.1,/mnt/ds/hpc:/work \
      --container-workdir=/work <torchrun ...>
```

## 5. 治理验证 <a id="s5"></a>

**scancel 干净度**（docker 路线要 trap+wait+docker stop 兜底的项）：sbatch 容器 sleep 作业 RUNNING 中 scancel → 6 秒后节点上**进程零残留**（sleep/torchrun 全消失）、**enroot 挂载零残留**。

**磁盘层残留**（新运维项，与进程无关）：`--container-name=xxx` 会把导入的容器根文件系统留在 enroot 运行时目录（`enroot list` 可见），复用是它的设计目的；**不带 `--container-name` 则自动清理**。清残留：`enroot remove -f <name>`（本文实测清掉 4 个）。多用户下建议要么不用 name，要么配 Epilog 清理（advanced-roce concepts §12.2 未配项）。

**sacct 可见性**：step 名是真实程序名（`83.0 bash / 83.1 bash COMPLETED`）——对照 torchrun 层的"黑盒 step"退化（advanced-roce §6），容器层没有增加新的黑盒。

## 6. 结论与坑清单 <a id="s6"></a>

| 结论 | 内容 |
|---|---|
| **验收通过** | 163.28 ≥ 163 基线、零透传清单——advanced-roce 7.4 的迁移标准达成 |
| 四要素全免 | privileged / 物理索引翻译 / NCHANNELS / --network host / --ulimit：**全部不需要**（3 章逐项实测）。docker 的 `--privileged` 坑是 docker namespace 的产物，不是 RDMA 的固有需求 |
| 新变量：核数 | 容器内 NCCL 比宿主机吃核：32 核 -29%，80 核回满；**MI325 上限 `--cpus-per-gpu=20`**（enforce-binding 核区） |
| scancel 天然干净 | 进程/挂载零残留；磁盘层缓存用 name 才有、可清理 |
| 路线定位 | pyxis+enroot 从"待验证"升级为**本集群容器默认路线**；docker 透传降级为备用（4.2 的放宽能力是本质差别） |

追加坑（编号接 17）：

| # | 坑 | 修法 |
|---|---|---|
| 18 | pyxis 在本机/版本不匹配的机器上编译 | 只在与集群同版 `libslurm-dev` 的机器（head）上构建；产物二进制全集群分发 |
| 19 | `--cpus-per-gpu` 超过 socket 核区 + `enforce-binding` → PENDING(Resources) 永远排不上 | MI325 上 ≤20；报这个原因先看 sacct 的 AllocTRES 与 gres.conf Cores= 区间 |
| 20 | 不带占位作业提交 + HCA 固定某 socket → 测出跨 socket 带宽还当成功 | 对照实验前必查探针行（物理卡、核、HCA 三者同 socket） |
| 21 | `--container-name` 的根文件系统缓存越积越多 | 不用 name（自动清理）或定期 `enroot remove` / Epilog |

**未做**：B300（nvidia 分区）的 pyxis 对照（B300 无 fabric 双机，先用 eth1 组可验机制）、`--container-save` 镜像保存流、多用户下的 enroot 运行时目录配额。

[↑ 返回目录](#top)
