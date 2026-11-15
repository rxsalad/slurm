# 自建 Slurm 集群（DO atl1：3 CPU + 1×H200）

在 DigitalOcean atl1 区域从零搭一套自管 Slurm：1 个 head、2 个 CPU 计算节点、1 个 H200 GPU 节点，共享 DO 托管 NFS。

- **版本**：Ubuntu 24.04 apt 源的 Slurm **23.11.4** + MUNGE 0.5.15，cgroup v2。
- **状态**：2026-11-13 全流程实跑成功；**2026-11-14 对着在线集群复核**（见文末"复核记录"），本文命令与配置均以复核结果为准。
- **相关文档**：原理与选型见 `concepts.md`（GRES、cgroup、MUNGE、会计库、用户视角等），本文只管"怎么搭"。

目录：[0 约定](#0-约定与变量) · [1 创建机器](#1-创建机器) · [2 NFS](#2-nfs) · [3 Slurm](#3-slurm-集群) · [4 日常运维](#4-日常运维) · [5 用户与容器](#5-普通用户与容器化) · [6 已知问题](#6-已知问题与建议) · [复核记录](#复核记录)

## 0. 约定与变量

| 机器 | 内网 IP | 公网 IP | 规格 | 角色 |
|---|---|---|---|---|
| rs-atl1-0 | 10.128.0.3 | 165.245.143.104 | s-8vcpu-16gb-amd | head：slurmctld + slurmdbd + MariaDB |
| rs-atl1-1 | 10.128.0.4 | 134.199.203.146 | s-8vcpu-16gb-amd | compute |
| rs-atl1-2 | 10.128.0.10 | 134.199.194.22 | s-8vcpu-16gb-amd | compute |
| rs-atl1-h200x1-1 | 10.128.0.11 | 129.212.190.6 | gpu-h200x1-141gb | GPU compute（slurmd + GRES） |

所有命令从一台"操作机"（本文是 nuc）用 root 通过公网 IP ssh 执行。先把变量定义好，后文直接引用：

```bash
HEAD=165.245.143.104
CPU_NODES="134.199.203.146 134.199.194.22"
GPU=129.212.190.6
COMPUTE="$CPU_NODES $GPU"          # 所有跑作业的节点
ALL="$HEAD $COMPUTE"               # 全部 4 台
```

> `DIGITALOCEAN_ACCESS_TOKEN` 只放环境变量，**不要写进仓库里的任何文件**（包括笔记、脚本）。

## 1. 创建机器

4 台放同一个 VPC（内网互通、UFW 默认未启用），打同一个 tag 方便批量管理。

```bash
create() {   # 用法: create <name> <size> <image-id>
  curl -sS -X POST "https://api.digitalocean.com/v2/droplets" \
    -H "Authorization: Bearer ${DIGITALOCEAN_ACCESS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"name\":\"$1\",\"region\":\"atl1\",\"size\":\"$2\",\"image\":$3,
         \"vpc_uuid\":\"31ef3fba-d8ed-4d78-a6ab-589bdaaa3721\",
         \"ssh_keys\":[55531023],\"tags\":[\"rs-test\"]}"
}
create rs-atl1-0 s-8vcpu-16gb-amd 252242095      # Ubuntu 24.04
create rs-atl1-1 s-8vcpu-16gb-amd 252242095
create rs-atl1-2 s-8vcpu-16gb-amd 252242095
create rs-atl1-h200x1-1 gpu-h200x1-141gb 252254616   # NVIDIA AI/ML Ready 镜像（驱动 + docker + toolkit 预装）

doctl compute droplet list | grep rs-atl1     # 等 4 台都 active，记下 IP
```

- 镜像 ID 会随 DO 更新而变，用 `doctl compute image list --public | grep -E 'ubuntu-24|NVIDIA'` 取最新；
- GPU 节点的 NVIDIA 驱动（580.196.07）由 AI/ML 镜像预装，不用另装。

## 2. NFS

用 **DO 托管 NFS**（同 VPC，无需自建 server，**不要**装 `nfs-kernel-server`），4 台只配客户端。

| 项 | 值 |
|---|---|
| 服务端（VPC 内网 IP） | 10.128.0.6 |
| Export 路径 | `/35310957/6b2543db-6d92-46ea-9ed2-a0a2cce54914` |
| 容量 | 500 GB |
| 挂载点（4 台统一） | `/mnt/nfs-atl1-vpc-rs` |

```bash
# 每台执行一次（幂等：fstab 已有条目则不重复写）
for h in $ALL; do ssh root@$h '
  apt-get update -qq && apt-get install -y nfs-common
  mkdir -p /mnt/nfs-atl1-vpc-rs
  grep -q nfs-atl1-vpc-rs /etc/fstab || echo "10.128.0.6:/35310957/6b2543db-6d92-46ea-9ed2-a0a2cce54914 /mnt/nfs-atl1-vpc-rs nfs _netdev,nofail,x-systemd.automount,x-systemd.idle-timeout=600,vers=4.1 0 0" >> /etc/fstab
  systemctl daemon-reload && mount -a
  df -h /mnt/nfs-atl1-vpc-rs | tail -1      # 应显示 500G
'; done
```

fstab 选项：`_netdev,nofail` 等网络就绪再挂、失败不阻塞开机；`x-systemd.automount` 按需挂载，600 秒无访问自动卸载（所以刚开机 `df` 可能看不到挂载，访问一下目录就出现）。

**验证跨节点读写**：

```bash
ssh root@134.199.203.146 'echo "$(hostname) $(date)" > /mnt/nfs-atl1-vpc-rs/test.txt'
ssh root@134.199.194.22  'cat /mnt/nfs-atl1-vpc-rs/test.txt'    # 应读到上面写的内容
```

实测：4 节点互写互读正常；顺序写 ~204 MB/s、读 ~409 MB/s；reboot 后自动挂载正常。

> 用途：sbatch 脚本、作业数据、`--output` 日志都放这里——head 提交后 compute 能读到脚本，日志也不用钻进单台节点去捞。

### 多用户与权限（root squash）

DO 托管 NFS 开了 **root squash**：root 在 NFS 上被降为 `nobody`，建出的文件属主是 nobody，且 root **无法 chown**（`Operation not permitted`）。共享盘根目录是 777，正确模式是**每个用户自建自己的顶级目录**：

```bash
# 以 rshue 为例，用 rshue 身份在任意节点执行一次
mkdir /mnt/nfs-atl1-vpc-rs/rshue
```

- 管理员别用 root 代建（属主会是 nobody）；root 只往 NFS 放"公共只读"内容，或干脆不放；
- 前提是各节点同名用户 **UID 一致**（见第 5 节），属主才能跨节点正确识别；机制详解见 concepts.md"NFS root squash"。

## 3. Slurm 集群

总流程：装包 → 对时 → hosts → 同步 MUNGE key → 写配置并分发 → 建会计库 → 启动 → 验证。
**唯一的跨机器依赖是共享 MUNGE key（3.4）**，其余各步各机器相互独立，可以并行做。

### 3.1 装包

| 角色 | 命令 |
|---|---|
| head | `apt-get install -y chrony munge slurmctld slurmdbd mariadb-server libpmix2t64` |
| CPU compute | `apt-get install -y chrony munge slurmd libpmix2t64 docker.io` |
| GPU compute | `apt-get install -y chrony munge slurmd libpmix2t64`（docker 与 nvidia-container-toolkit 镜像已预装） |

```bash
ssh root@$HEAD 'apt-get update -qq && apt-get install -y chrony munge slurmctld slurmdbd mariadb-server libpmix2t64'
for h in $CPU_NODES; do ssh root@$h 'apt-get update -qq && apt-get install -y chrony munge slurmd libpmix2t64 docker.io'; done
ssh root@$GPU 'apt-get update -qq && apt-get install -y chrony munge slurmd libpmix2t64'
```

- `slurmctld` 只装 head；`slurmd` 只装跑作业的节点；`slurmdbd` + `mariadb-server` 是会计（可选，见 3.6）；`chrony`/`munge` 4 台都要；
- `docker.io` 只装**跑作业的 CPU 节点**（head 不跑作业不用装）；
- 包会自动创建 `munge` / `slurm` 系统用户，不用手动建。

两个包名坑（Ubuntu 24.04 实测）：

- **没有 `munge-tools` 包**（那是 RHEL 的叫法）——`munge`/`unmunge` 都在 `munge` 包里；
- **`libpmix2t64` 必须另装**——slurmctld/slurmd/slurmstepd 都要它，不装则 slurmctld 报 `can not load PMIx library`，`srun` 起不了作业步骤。

### 3.2 时间同步（4 台）

MUNGE 票据只活 300 秒，时钟漂几秒就可能认证失败，所以必须对时。

```bash
for h in $ALL; do ssh root@$h 'systemctl disable --now systemd-timesyncd; systemctl enable --now chrony'; done
for h in $ALL; do ssh root@$h 'echo $(hostname): $(chronyc tracking | grep "System time")'; done   # 应在微秒~毫秒级
```

先停 `systemd-timesyncd`，避免两个 NTP 客户端互相干扰。

### 3.3 /etc/hosts（4 台）

用内网 IP。MUNGE 与 Slurm 都按主机名识别节点，**各机器解析结果必须一致**。

```bash
for h in $ALL; do ssh root@$h 'grep -q rs-atl1-h200x1-1 /etc/hosts || cat >> /etc/hosts <<EOF
10.128.0.3  rs-atl1-0
10.128.0.4  rs-atl1-1
10.128.0.10 rs-atl1-2
10.128.0.11 rs-atl1-h200x1-1
EOF'; done
```

### 3.4 同步 MUNGE key

所有节点必须用**同一份** `/etc/munge/munge.key`。droplet 之间没有互相 ssh 的密钥，所以由操作机中转——**用管道直接流转，key 不落地到操作机磁盘**：

```bash
# head 上 munge 的 key 是首次启动时自动生成的；确保它在跑并开机自启
ssh root@$HEAD 'systemctl enable --now munge'

for h in $COMPUTE; do
  ssh root@$HEAD 'cat /etc/munge/munge.key' | ssh root@$h '
    cat > /etc/munge/munge.key
    chown munge:munge /etc/munge/munge.key && chmod 400 /etc/munge/munge.key   # 属主/权限不对 munge 拒绝启动
    systemctl enable munge && systemctl restart munge'    # 用 restart 而非 enable --now：munge 若已带着自己生成的 key 在跑，不重启就不会加载新 key
done
```

**验证必须跨节点**——只做本机 `munge | unmunge` 只能证明本机自洽，查不出 key 不一致：

```bash
# head 签票据，各节点验票；每行都应是 Success (0)
for h in $COMPUTE; do
  printf "$h: "; ssh root@$HEAD 'munge -n' | ssh root@$h 'unmunge | grep STATUS'
done
```

失败按序排查：key 是否一致（`md5sum` 对比）→ 权限是否 400、属主是否 munge → 时钟是否漂移 → 主机名解析。

### 3.5 Slurm 配置（写一份、分发到全部节点）

> ⚠️ **23.11 是经典布局：`slurm.conf` 每台节点都要有**（slurmctld 和 slurmd 都读本机文件），**没有 `common.conf`**——网上"23.11 起 slurmd 不读 slurm.conf"的说法不适用于这个版本。各参数与旧教程的差异见 concepts.md"版本脉络"。

在操作机上建一个工作目录，写下面 4 个文件，然后统一分发。

**`slurm.conf`**（4 台内容相同）：

```
# === 集群基本信息 ===
ClusterName=rs-hpc                  # 集群名。事后改名会触发 "CLUSTER NAME MISMATCH"，
                                    # 需删 /var/lib/slurm/slurmctld/clustername 再重启 slurmctld，
                                    # 且会计库里会残留旧集群记录（见第 6 节）——一开始就起好
SlurmUser=slurm                     # 守护进程运行身份（安装包自动创建）
AuthType=auth/munge                 # 认证：MUNGE（23.11 已无 CryptoType 参数，别写）
SlurmctldHost=rs-atl1-0             # 控制器所在机器，slurmd 向它注册
SlurmctldPort=6817
SlurmdPort=6818

# === 状态目录（Debian 包预建、slurm 属主；别用 /var/spool，slurm 用户无权在那里建目录） ===
StateSaveLocation=/var/lib/slurm/slurmctld   # 作业状态（别删，删了作业记录就丢）
SlurmdSpoolDir=/var/lib/slurm/slurmd         # slurmd spool（batch 脚本落盘处）

# === 进程跟踪 / 任务 / 调度 ===
ProctrackType=proctrack/cgroup          # 用 cgroup 跟踪作业进程
TaskPlugin=task/affinity,task/cgroup    # CPU 亲和 + cgroup 资源限制
ReturnToService=2                       # 节点故障恢复后自动回到可用
LaunchParameters=disable_send_gids      # 各节点本地解析用户组（默认由 head 解析后下发；head 无 docker 组会让作业里缺 docker 组，见第 5 节）
SchedulerType=sched/backfill            # 回填调度
SelectType=select/cons_tres             # 资源选择：跟踪 GPU（GRES）必须用 cons_tres
SelectTypeParameters=CR_Core_Memory     # 按核+内存分配，防内存超卖
DefMemPerCPU=1800                       # 不写 --mem 时按核给内存（否则默认占满整节点）；CPU 节点 15000/8 取 1800
GresTypes=gpu                           # GRES 类型名是 gpu，不是 nvidia

# === 会计：slurmctld → slurmdbd → MariaDB（都在 head） ===
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=rs-atl1-0
AccountingStoragePort=6819              # 须与 slurmdbd.conf 的 DbdPort 一致

# === 节点定义 ===
# RealMemory 是可用内存 MiB，留 ~500MB 余量（写太大会被 cgroup OOM 杀）
# Gres=gpu:1 格式 <name>[:<型号>]:<数量>，第二字段是型号（如 h200）不是厂商
# ⚠️ NodeName 必须写显式节点名，不能用方括号 hostlist（rs-atl1-[1-2]）：
#    slurmd 按自己的主机名匹配时不认 hostlist，会 fatal
#    "Unable to determine this slurmd's NodeName"（slurmctld 倒是认，极具迷惑性）
NodeName=rs-atl1-1 CPUs=8 RealMemory=15000 Sockets=1 CoresPerSocket=8 ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-atl1-2 CPUs=8 RealMemory=15000 Sockets=1 CoresPerSocket=8 ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-atl1-h200x1-1 CPUs=24 RealMemory=240000 Sockets=1 CoresPerSocket=24 ThreadsPerCore=1 Gres=gpu:1 State=UNKNOWN

# === 分区 ===
# 分区参数（Nodes/MaxTime/Default）写在 PartitionName 同一行
PartitionName=cpu Nodes=rs-atl1-1,rs-atl1-2 Default=YES MaxTime=24:00:00
PartitionName=gpu Nodes=rs-atl1-h200x1-1 DefMemPerCPU=9500 MaxTime=24:00:00   # GPU 节点 240000/24≈10000，取 9500
```

**`cgroup.conf`**（4 台，cgroup v2）：

```
CgroupPlugin=cgroup/v2    # 本机 /sys/fs/cgroup 是 cgroup2fs
ConstrainCores=yes        # 作业独占绑定的核
ConstrainRAMSpace=yes     # 作业内存超申请量只杀作业自己（所以上面 RealMemory 要留余量）
ConstrainDevices=yes      # 按 GRES 限制作业可访问的设备（GPU）；依赖 gres.conf 的 File=
```

**`gres.conf`**（**只放 head + GPU 节点**；CPU 节点上放它，slurmd 会去校验不存在的 `/dev/nvidia0`，直接 fatal）：

```
NodeName=rs-atl1-h200x1-1 Name=gpu File=/dev/nvidia0
```

- `Name=gpu` 是 GRES **类型名**，必须与 `GresTypes` / `Gres=` 一致（不是 nvidia），写错报 `Invalid GRES configured on node ...`；
- gpu 类型**必须给 `File=`**（把 GRES 对应到设备文件）；
- **设备隔离不是自动的**：要让作业只能访问分到的卡，需在 cgroup.conf 开 `ConstrainDevices=yes`（man 默认 no，上面已开）。实测：开启后不申请 GPU 的作业 `nvidia-smi -L` 报 `No devices found`；**但管不到 docker 容器**——docker 守护进程在作业 cgroup 之外，未申请 GPU 的作业里 `docker run --gpus all` 仍能用 H200（实测），见第 6 节；
- **`AutoDetect=nvml` 在 Ubuntu 的包里不可用**（实测：包内只有 gpu_generic / gpu_nrt / gpu_rsmi 插件，没有 gpu_nvml），所以必须显式写 `File=`。

**`slurmdbd.conf`**（仅 head，会计用；不配集群也能跑，只是 `sacct`/`sreport` 没历史）：

```
DbdPort=6819                          # 23.11 参数名（旧名 SlurmdbdPort 不认识）
AuthType=auth/munge
StorageType=accounting_storage/mysql  # 下划线写法
StorageHost=localhost
StorageUser=slurm
StoragePass=slurm2026                 # 测试用；生产请换强密码
StorageLoc=slurm_acct_db
SlurmUser=slurm
```

> slurmdbd.conf 里**没有** `StateSaveLocation` / `CryptoType` 这两个参数，写了会在日志里报 `unrecognized key`。

**分发**：

```bash
for h in $ALL; do scp slurm.conf cgroup.conf root@$h:/etc/slurm/; done
scp gres.conf root@$HEAD:/etc/slurm/
scp gres.conf root@$GPU:/etc/slurm/
scp slurmdbd.conf root@$HEAD:/etc/slurm/
ssh root@$HEAD 'chown slurm:slurm /etc/slurm/slurmdbd.conf && chmod 600 /etc/slurm/slurmdbd.conf'   # 否则 slurmdbd 拒绝启动

# 校验各节点配置一致（slurm.conf、cgroup.conf 的哈希应完全相同；Slurm 也会比对哈希并告警）
for h in $ALL; do ssh root@$h 'echo $(hostname) $(md5sum /etc/slurm/slurm.conf /etc/slurm/cgroup.conf | cut -c1-8)'; done
```

### 3.6 会计库（仅 head）

MariaDB 只被本机 slurmdbd 访问（账号 `'slurm'@'localhost'`，不暴露到 VPC）。库名/账号/密码必须与 slurmdbd.conf 一致：

```bash
ssh root@$HEAD '
  systemctl enable --now mariadb
  mysql <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS "slurm"@"localhost" IDENTIFIED BY "slurm2026";
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO "slurm"@"localhost";
FLUSH PRIVILEGES;
SQL
  mkdir -p /var/lib/slurm/slurmdbd && chown slurm:slurm /var/lib/slurm/slurmdbd'
```

数据在 head 本地盘 `/var/lib/mysql`，不在 NFS——生产环境请定期 `mysqldump`（链路与取舍见 concepts.md"会计数据库"）。

### 3.7 启动服务

```bash
# head：先 dbd 后 ctld（启用会计时 slurmctld 要连 slurmdbd）
ssh root@$HEAD 'systemctl enable --now slurmdbd && systemctl enable --now slurmctld'
# 计算节点：slurmd 启动后自动向 slurmctld 注册
for h in $COMPUTE; do ssh root@$h 'systemctl enable --now slurmd'; done
```

之后改配置：分发文件 → head 上 `scontrol reconfigure`，不必重启（见第 4 节）。

### 3.8 验证

在 head 上执行（`ssh root@$HEAD`）：

```bash
sinfo -N -l                              # 3 个节点都应 idle：cpu 分区 2 台 + gpu 分区 1 台；down 则看下方排错
scontrol show node rs-atl1-h200x1-1      # Gres=gpu:1、State=IDLE
srun -N1 --ntasks=1 hostname             # 单节点（默认 cpu 分区）
srun -N2 --ntasks=2 hostname             # 多节点：两台各返回自己的主机名
srun -p gpu --gpus=1 sh -c 'echo CUDA_VISIBLE_DEVICES=$CUDA_VISIBLE_DEVICES; nvidia-smi --query-gpu=name,memory.total,driver_version --format=csv'
squeue                                   # 应为空（测试作业都已结束）
sacct -X --start=now-1hour -o JobID,JobName,Partition,AllocTRES%30,State   # 作业历史
```

> `sacct` 写库有延迟：刚跑完立刻查可能是空的（实测 20 秒内出现），等一会再查。
> `--gpus=1` 才对：23.11 里旧的短参数 `--gpu=` 已移除（报 "option is ambiguous"）；sbatch 里用 `#SBATCH --gpus-per-node=1`。
> 没有 `scontrol purge` 这个命令，别照旧教程敲。

**实测输出（2026-11-14）**：

```
$ sinfo
PARTITION AVAIL  TIMELIMIT  NODES  STATE NODELIST
cpu*         up 1-00:00:00      2   idle rs-atl1-[1-2]
gpu          up 1-00:00:00      1   idle rs-atl1-h200x1-1

$ srun -N2 --ntasks=2 hostname
rs-atl1-2
rs-atl1-1

$ srun -p gpu --gpus=1 sh -c 'echo CUDA_VISIBLE_DEVICES=$CUDA_VISIBLE_DEVICES; nvidia-smi --query-gpu=name,memory.total,driver_version --format=csv'
CUDA_VISIBLE_DEVICES=0
name, memory.total [MiB], driver_version
NVIDIA H200, 143771 MiB, 580.196.07
```

### 排错

slurmd 注册不上：compute 上看 `journalctl -u slurmd`，head 上看 `journalctl -u slurmctld`。按出现频率：

| 现象 | 原因与处理 |
|---|---|
| 注册失败 / 认证报错 | 经典三件套：MUNGE key 不一致（用 3.4 的跨节点验证）、时钟漂移、主机名解析不一致 |
| `fatal: Unable to determine this slurmd's NodeName` | slurm.conf 的 NodeName 用了方括号 hostlist，改成显式节点名 |
| `Invalid GRES configured on node ...` | gres.conf 的 `Name=` 与 `Gres=`/`GresTypes` 类型名不一致（都应是 gpu），或 gpu 类型缺 `File=` |
| `You are running with a database but ... no TRES` | 启用了会计但 slurmdbd 没起来；先 dbd 后 ctld |
| `can not load PMIx library` | 漏装 `libpmix2t64` |
| `unrecognized key: ...` | 参数名是旧教程的；对照 concepts.md"版本脉络"的差异表 |

## 4. 日常运维

### 改配置

**先分发、再通知**：`scontrol reconfigure` 不分发文件，只是让 slurmctld 通知各 slurmd 重读**本机**文件（机制见 concepts.md"scontrol reconfigure"）。

```bash
for h in $ALL; do scp slurm.conf root@$h:/etc/slurm/; done
ssh root@$HEAD 'scontrol reconfigure'
```

加/删节点、分区和绝大多数参数用 reconfigure 即可；man 页标注需重启的参数（如 `SelectType`）重启 slurmctld。`systemctl restart slurmd` **实测不会杀在跑的作业**（23.11.4：重启后作业仍 RUNNING、进程仍在），但重启期间节点会短暂不响应，别一次重启多台。

### 增加节点

老节点**不需要重启任何服务**，在跑的作业不受影响：

1. **新节点入群**（一次性）：按 3.1 装包（跑容器的加 `docker.io`）、3.2 对时、2 的 NFS 挂载；
2. **所有节点的 /etc/hosts 都加新节点一行**（含老节点）；
3. 3.4 同步 MUNGE key 并做跨节点验证；
4. 推 `slurm.conf` + `cgroup.conf`；GPU 节点另推 `gres.conf`，且**同步修改 head 上的 gres.conf**；
5. **新节点上建好全部提交用户且 UID 一致**（如 rshue 1001），否则作业调度过去会失败；
6. slurm.conf 加一行显式节点名的 `NodeName=...` 并加进分区，分发到**所有节点**（否则老节点刷"配置不一致"告警）；
7. `ssh root@$HEAD 'scontrol reconfigure'`，然后 `ssh root@<新节点> 'systemctl enable --now slurmd'`；
8. `sinfo` 看新节点 idle，`srun -N1 --time=1:00 hostname` 跑几次应能落到新节点。

## 5. 普通用户与容器化

用户日常动线（登录 head、脚本放 NFS、sbatch/squeue/scancel/sacct）见 concepts.md"用户视角"；容器选型见"GPU Job 执行方式"。以下是本集群的当前状态，重建时照做。

### 普通用户 rshue（4 台同建，同 UID 1001）

提交用户必须**在所有节点存在且 UID 一致**（slurmd 要 setuid 成提交者运行）。密码不需要，登录走 SSH 密钥。

```bash
for h in $ALL; do ssh root@$h 'id rshue >/dev/null 2>&1 || useradd -m -u 1001 rshue'; done

# 至少 head 配密钥（<公钥> 换成实际公钥）
ssh root@$HEAD '
  mkdir -p /home/rshue/.ssh && echo "<公钥>" >> /home/rshue/.ssh/authorized_keys
  chown -R rshue:rshue /home/rshue/.ssh && chmod 700 /home/rshue/.ssh && chmod 600 /home/rshue/.ssh/authorized_keys'
```

NFS 顶级目录 `/mnt/nfs-atl1-vpc-rs/rshue` 由 rshue 自建（见第 2 节，别用 root 代建）。会计库**不会**自动登记用户（实测：rshue 的作业有记录但 Account 为空，`sacctmgr list users` 仍只有 root）；作业照常能跑、能 `sacct -u rshue` 查，要做配额/准入才需手动 `sacctmgr add`（见 concepts.md"会计库"）。

### 容器（docker 路线）

```bash
# 2 台 CPU 节点：docker.io 已在 3.1 装好并自启；补用户组
for h in $CPU_NODES; do ssh root@$h 'usermod -aG docker rshue && docker run --rm hello-world | head -3'; done

# GPU 节点：docker 29.1.3 + nvidia-container-toolkit 镜像预装，rshue 已在 docker 组。
# Docker 29 原生支持 --gpus，不需要 nvidia-ctk runtime 注册（docker info 里只有 runc 是正常的）：
ssh root@$GPU 'docker run --rm --gpus all nvidia/cuda:12.6.3-base-ubuntu22.04 \
  nvidia-smi --query-gpu=name,memory.total,driver_version --format=csv'
# 实测: NVIDIA H200, 143771 MiB, 580.196.07
```

> **作业里的 docker 权限**：23.11 默认由 head 解析用户组再下发，而 head 上没有 docker 组，导致 ssh 登录能用 docker、经 Slurm 提交的作业却 `permission denied ... docker.sock`（2026-11-14 实测）。**已通过 slurm.conf 的 `LaunchParameters=disable_send_gids` 解决**（第 3.5 节已含）：各节点本地解析，作业里带该节点自己的 docker 组（实测 114/114/112，GID 不一致无所谓），`docker run` 直接可用，不需要 `sg docker`。代价：每个节点都必须有全部提交用户（本来就是硬要求）。
>
> ⚠️ **docker 容器基本不受 Slurm 资源限制**（实测）：`--mem=1G` 的作业里容器占 3G 无事、`-c1` 的作业里容器跑到 ≈400% CPU、未申请 GPU 也能 `--gpus all`；而且 **`scancel` 后容器会残留**（实测 45 秒后仍在运行），作业脚本需用 `trap ... docker stop` 兜底（写法见 concepts.md 第 5 节）。`--mem` 要留余量；镜像每节点各拉一份，`/var/lib/docker` 放本地盘不要放 NFS。细节见 concepts.md"docker 路线下 Slurm 管不到什么"。

## 6. 已知问题与建议

2026-11-14 复核时发现的事项及处理状态（**第 1、3、4、5 项已在在线集群处理并验证**，第 3 节的配置即当前线上配置）：

1. ✅ **已解决｜不加 `--mem` 的作业占满整节点内存**：原先没设 `DefMemPerCPU`，单核作业 `AllocTRES` 是 `mem=15000M` / `mem=240000M`。现已设全局 `DefMemPerCPU=1800`、gpu 分区 `DefMemPerCPU=9500`，实测不写 `--mem` 时 CPU 作业 `mem=1800M`（`-n2` 为 3600M）、GPU 作业 `mem=9500M`。
2. **会计库残留旧集群 `cpu-hpc`**：集群曾叫 `cpu-hpc`，改名 `rs-hpc` 后旧记录还在（`sacctmgr list cluster` 可见两条）。无害；要清理：`sacctmgr delete cluster Name=cpu-hpc`（会连带删掉该集群的历史数据，确认没用再执行）。
3. ✅ **已解决｜在线 slurm.conf 带废弃的 `CryptoType=crypto/munge`**：已从 4 台删除，`scontrol show config` 无此项，日志无新错误。
4. ✅ **已解决（有边界）｜GPU 设备没有 cgroup 隔离**：已开 `ConstrainDevices=yes`（4 台同步，计算节点已重启 slurmd 生效）。实测：不申请 GPU 的作业 `nvidia-smi -L` → `No devices found`；`--gpus=1` → 看到 1 块、`CUDA_VISIBLE_DEVICES=0`；docker 模板作业仍正常。**边界：管不到 docker 容器**——未申请 GPU 的作业里 `docker run --gpus all` 仍能用卡（守护进程在作业 cgroup 之外）。要堵住需限制谁能用 docker，或改走 apptainer。
5. ✅ **已解决｜普通用户经 Slurm 提交的作业里没有 docker 组**：原因是 slurmctld 在 head 上解析组后下发；已设 `LaunchParameters=disable_send_gids`（4 台同步，`scontrol reconfigure` 生效，无需重启服务）。实测作业里 `id` 含各节点本地 docker 组，GPU 作业与两台 CPU 节点的 `docker run` 都直接可用。统一各节点 docker 组 GID 与给 head 加 docker 组**都不需要**，也未做。
6. **slurmdbd 密码是示例值 `slurm2026`**：仅限本机 localhost 访问，测试集群可接受；生产务必换。
7. **会计库无备份**：数据在 head 本地盘，head 磁盘损坏则历史全丢；生产建议定期 `mysqldump`。
8. **slurmctld 日志有 `Configured MailProg is invalid`**：未装邮件程序（`MailProg` 默认 `/bin/mail`），仅影响 `--mail-type` 通知，无其他影响。要用邮件通知时装 `mailutils` 或设 `MailProg`。
9. **docker 作业取消后容器残留、且容器不受 `--mem` / `-c` 约束**：实测 `scancel` 后容器仍在运行；容器内存/CPU/GPU 均不受作业限制。已验证的缓解：脚本里 `trap ... docker stop` + 后台 `wait`（concepts.md 第 5 节）。根本解法是限制 docker 使用者或迁 apptainer（未验证）。多用户前处理。

## 复核记录

2026-11-14 在在线集群上实测过的内容（只读为主，唯一的写操作是几个测试作业）：

- 4 节点 `slurm.conf` / `cgroup.conf` 哈希完全一致；gres.conf 仅在 head + GPU 节点存在 ✓
- 3 台计算节点跨节点 MUNGE 验票（head 签、节点验）均 `Success (0)` ✓
- `sinfo`：cpu 分区 rs-atl1-[1-2]、gpu 分区 rs-atl1-h200x1-1 均 idle ✓
- `srun -N2` 落到两台 CPU 节点；`srun -p gpu --gpus=1` 见 `CUDA_VISIBLE_DEVICES=0` 与 H200 ✓
- `sacct` 能查到上述作业（有写库延迟，立刻查为空，20 秒后出现）✓
- NFS：fstab 条目与 `df` 500G 一致；slurmdbd.conf 权限 `600 slurm:slurm` ✓
- GPU 节点：docker 29.1.3，rshue（1001）在 docker 组 ✓
- 文档里新写的 shell 手法在不改线上状态的前提下测过：hosts 的 heredoc 经 ssh 传递、key 管道中转（落到临时文件后 md5 与源一致）、建库 SQL 幂等重放、NFS 段重放为 no-op ✓。**未在线上实际重放**的是"替换 MUNGE key 并 restart"和"建节点/装包"这类会改动在线服务的步骤
- 重启 slurmd 不杀作业；会计库不自动登记用户；`AutoDetect=nvml` 不可用（无 gpu_nvml 插件）；GPU 设备未被 cgroup 隔离；作业里缺 docker 组——**均已在本文修正/列入第 6 节**（过程见 concepts.md 末尾"验证记录"）
- **配置更新（2026-11-14）**：`ConstrainDevices=yes` + `DefMemPerCPU` + 删 `CryptoType` 已分发到 4 台（哈希一致；变更前备份在各节点 `/etc/slurm/*.bak-20261114-100152`），head `scontrol reconfigure`、3 台计算节点逐台重启 slurmd，节点全部 idle、"配置不一致"告警归零。验证项见第 6 节第 1、3、4 项 ✓
- **docker 组（2026-11-14）**：加 `LaunchParameters=disable_send_gids`（变更前备份 `/etc/slurm/slurm.conf.bak-20261114-100809`），4 台分发、head `scontrol reconfigure`，节点 idle、哈希一致。验证：rshue 经 srun 的组在 3 台计算节点上分别含本地 docker 组（114/114/112）；不带 `sg` 的 sbatch 模板在 GPU 节点 `docker run --gpus "device=$CUDA_VISIBLE_DEVICES"` 见 H200；两台 CPU 节点 `docker run hello-world` 均成功；未申请 GPU 的宿主机进程仍 `No devices found` ✓
- **docker 与资源限制（2026-11-14）**：实测宿主机进程受 `--mem` / `-c` / GPU 限制，docker 容器不受；`scancel` 后容器残留，trap + `docker stop` 可清理。过程与数据见 concepts.md 末尾验证记录；测试产物（容器、镜像、脚本）已按名字清理。
- `scontrol purge` 不存在、`CryptoType` 在 23.11 无效——**已在本文修正**
