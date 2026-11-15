# 自建 Slurm 集群（DO nyc2：4 CPU + 3×H100） <a id="top"></a>

在 DigitalOcean nyc2 区域从零搭一套自管 Slurm：1 个 head、3 个 CPU 计算节点、3 个 H100 GPU 节点，共享 DO 托管 NFS。本文是**可复现的重建手册**：按顺序执行代码块即可得到同一套集群，第 8 节的验收脚本用来确认结果。

- **状态**：2026-11-14 创建并验证，2026-11-15 按本文重写并对线上集群核对（见文末"复现边界与验证记录"）。
- **相关文档**：[basic-3-8vcpu-3-h100-concepts.md](basic-3-8vcpu-3-h100-concepts.md)（原理与选型：MUNGE / cgroup / GRES / root squash / 容器边界 / 版本差异）。

## 复现总览 <a id="overview"></a>

| 步骤 | 章节 | 小节 | 说明 |
|---|---|---|---|
| 准备操作机与变量 | [0](#s0) | [0.1 资源清单](#s0-1) · [0.2 env.sh](#s0-2) | 操作机 = nuc；所有命令都在 nuc 上执行 |
| 创建 7 台 droplet | [1](#s1) | | 新建 7 台机器；不用了按[第 9 节](#s9)拆除 |
| 挂载 NFS | [2](#s2) | [2.1 挂载](#s2-1) · [2.2 跨节点验证](#s2-2) | 使用已有的共享盘 `rs-nyc2-slurm` |
| 装包 / 对时 / hosts / MUNGE / 配置 / 会计库 / 启动 | [3](#s3) | [3.1 装包](#s3-1) · [3.2 对时](#s3-2) · [3.3 hosts](#s3-3) · [3.4 MUNGE key](#s3-4) · [3.5 配置](#s3-5) · [3.6 会计库](#s3-6) · [3.7 启动](#s3-7) · [3.8 验证](#s3-8) · [排错](#s3-trouble) | 各步幂等，可重复执行 |
| Python / PyTorch / OpenMPI / Docker | [4](#s4) | | 版本已钉住 |
| 日常运维、增加节点 | [5](#s5) | | 备查 |
| 普通用户 | [6](#s6) | | |
| 已知问题 | [7](#s7) | | |
| **验收脚本** | **[8](#s8)** | [8.1 脚本](#s8-1) · [8.2 配置对账](#s8-2) | 全 PASS 才算复现成功 |
| 拆除 | [9](#s9) | | 会销毁机器，危险操作，需人工确认 |
| 复现边界与验证记录 | [附](#boundary) | | 哪些步骤实际执行过、哪些没有 |

**怎么用本文**：

- 本文所有命令都在**本文件所在目录**（文档目录）下执行，路径一律用相对路径；代码块**按章节顺序**执行；每个新 shell 先 `cd` 到文档目录，再 `source rs-nyc2-conf/env.sh`（0.2 节）；
- 凡是 `for h in ...; do ssh ...` 的循环，ssh 必须带 `-n`（`$SSH` 已带），否则 ssh 会吃掉脚本的标准输入，循环只跑第一轮；只有**真的要给远端喂 stdin** 的那一端（管道的接收侧、或 `<<EOF` 喂脚本）才用不带 `-n` 的 `$SSHI`；管道的**发送侧**仍用 `$SSH`，否则它会吃掉调用方（终端、脚本、heredoc）的标准输入；
- 凭证只放 `doctl` 的登录态或环境变量，**不要写进任何文件**（包括笔记和脚本）。

## 0. 约定与变量 <a id="s0"></a>

### 0.1 资源清单（2026-11-14 那次构建的快照） <a id="s0-1"></a>

| 机器 | 内网 IP | 公网 IP | 规格 | 角色 |
|---|---|---|---|---|
| rs-nyc2-0 | 10.100.0.8 | 162.243.125.116 | s-8vcpu-16gb-amd | head：slurmctld + slurmdbd + MariaDB |
| rs-nyc2-8vcpu-1 | 10.100.0.9 | 162.243.45.28 | s-8vcpu-16gb-amd | CPU compute |
| rs-nyc2-8vcpu-2 | 10.100.0.10 | 162.243.59.168 | s-8vcpu-16gb-amd | CPU compute |
| rs-nyc2-8vcpu-3 | 10.100.0.11 | 192.241.242.24 | s-8vcpu-16gb-amd | CPU compute |
| rs-nyc2-h100x1-1 | 10.100.0.4 | 162.243.217.239 | gpu-h100x1-80gb（20 vCPU / 240GB / 1×H100 80GB） | GPU compute（slurmd + GRES） |
| rs-nyc2-h100x1-2 | 10.100.0.5 | 162.243.77.61 | gpu-h100x1-80gb | GPU compute |
| rs-nyc2-h100x1-3 | 10.100.0.6 | 107.170.26.224 | gpu-h100x1-80gb | GPU compute |

**IP 只是快照**，重建后会变，所以本文**不写死 IP**，一律由 `doctl` 按名字查（0.2 节）。其余固定资源：

| 项 | 值 |
|---|---|
| 区域 / VPC | nyc2 / `9e47a3ea-b74e-48cd-94a5-cb505cbc90b5`（`default-nyc2`，10.100.0.0/20） |
| tag | `rs-test` |
| SSH key | id `55531023` |
| 镜像（slug / ID） | CPU/head：`ubuntu-24-04-x64` / `252242095`；GPU：`gpu-h100x1-base` / `252254616`（NVIDIA AI/ML Ready，驱动 + docker + toolkit 预装）。ID 会随 DO 更新镜像而变，slug 总是解析到当前镜像；ID 为 2026-11-15 `doctl compute image get` 实查 |
| 操作机 | nuc；`~/.ssh/config` 里 `Host *` 指定 `IdentityFile ~/.ssh/********`、`User root`、`IdentitiesOnly yes` |
| 集群名 | `rs-nyc2-hpc`（**一开始就起好**，事后改名麻烦，见 3.5） |

**软件版本（钉住的实测值）**：Ubuntu 24.04.5（kernel 6.8.0-147）、Slurm 23.11.4、MUNGE 0.5.15、PyTorch 2.15.0（CPU `+cpu` / GPU `+cu132`）、numpy 1.26.4、OpenMPI 4.1.6、Docker 29.1.3、GPU 驱动 580.196.07（CUDA 13.1）。apt 源的包版本会随时间更新，复现时若版本漂移，以第 8 节验收脚本的期望值为准再调整。

### 0.2 变量文件 `env.sh` <a id="s0-2"></a>

在文档目录下写到 `rs-nyc2-conf/`（其中 `conf/slurmdbd.conf` 含数据库密码，已在本地 `.gitignore` 里忽略，**不要提交**）。`env.sh` 里的 `WORK` 由**它自己所在的位置**推出（绝对路径，与当前目录、后续 `cd` 都无关），文档里之后的 `$WORK/...` 就指这个目录，**没有任何写死的路径**：

```bash
mkdir -p rs-nyc2-conf
cat > rs-nyc2-conf/env.sh <<'EOF'
export WORK=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)    # = env.sh 所在目录
export REGION=nyc2 TAG=rs-test
export VPC=9e47a3ea-b74e-48cd-94a5-cb505cbc90b5
export SSHKEY=55531023
export HEAD_NAME=rs-nyc2-0
export CPU_NAMES="rs-nyc2-8vcpu-1 rs-nyc2-8vcpu-2 rs-nyc2-8vcpu-3"
export GPU_NAMES="rs-nyc2-h100x1-1 rs-nyc2-h100x1-2 rs-nyc2-h100x1-3"
export COMPUTE_NAMES="$CPU_NAMES $GPU_NAMES"
export ALL_NAMES="$HEAD_NAME $COMPUTE_NAMES"
export DBPASS=${DBPASS:-slurm2026}      # 测试值；生产请换强密码（见第 7 节）

# $SSH：带 -n，普通单条命令、以及管道的发送侧；$SSHI：不带 -n，仅用于需要给远端喂 stdin 的一侧（管道接收侧 / heredoc）
export SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=8 -o StrictHostKeyChecking=accept-new"
export SSHI="ssh -o BatchMode=yes -o ConnectTimeout=8 -o StrictHostKeyChecking=accept-new"

# 按名字查 IP（droplet 创建后才有）
pub()  { doctl compute droplet list --tag-name $TAG --format Name,PublicIPv4  --no-header | awk -v n="$1" '$1==n{print $2}'; }
priv() { doctl compute droplet list --tag-name $TAG --format Name,PrivateIPv4 --no-header | awk -v n="$1" '$1==n{print $2}'; }
ips()  { for n in "$@"; do pub "$n"; done | tr '\n' ' '; }
export HEAD=$(pub $HEAD_NAME)
export CPU_NODES=$(ips $CPU_NAMES)
export GPU_NODES=$(ips $GPU_NAMES)
export COMPUTE="$CPU_NODES $GPU_NODES"      # 所有跑作业的节点（公网 IP）
export ALL="$HEAD $COMPUTE"                 # 全部 7 台（公网 IP）

# NFS 挂载信息（给定的输入）
export NFS_HOST=10.100.0.12
export NFS_PATH=/35310957/d0effffa-7098-4ee2-a498-80810845ea0a
EOF
source rs-nyc2-conf/env.sh
```

> `doctl` 必须已登录（`doctl auth list` 有 `default (current)`）。droplet 还没建时 `$HEAD` 等为空，属正常。

[↑ 返回目录](#top)

## 1. 创建机器 <a id="s1"></a>

用 `doctl` 创建（与最初用 REST API 创建的参数等价）。按名字判断已存在则跳过，所以可重复执行：

```bash
create() {   # 用法: create <name> <size> <image-slug>
  doctl compute droplet list --tag-name $TAG --format Name --no-header | grep -qx "$1" && { echo "skip $1 (exists)"; return; }
  doctl compute droplet create "$1" --region $REGION --size "$2" --image "$3" \
    --vpc-uuid $VPC --ssh-keys $SSHKEY --tag-name $TAG --wait \
    --format ID,Name,PublicIPv4,PrivateIPv4 --no-header
}

create rs-nyc2-0        s-8vcpu-16gb-amd ubuntu-24-04-x64
for i in 1 2 3; do create rs-nyc2-8vcpu-$i s-8vcpu-16gb-amd ubuntu-24-04-x64; done
for i in 1 2 3; do create rs-nyc2-h100x1-$i gpu-h100x1-80gb gpu-h100x1-base; done

source "$WORK/env.sh"        # 重新取 IP
# 等 7 台都能 ssh（首次连接自动接受主机指纹）
for h in $ALL; do until $SSH root@$h true 2>/dev/null; do sleep 5; done; echo "$h up"; done
```

- 镜像用 **slug** 而不是数字 ID：数字 ID 会随 DO 更新而变（最初用的是 `252242095` = Ubuntu 24.04、`252254616` = NVIDIA AI/ML Ready 镜像），slug 总是解析到当前镜像；
- **GPU 节点是 AI/ML 镜像**（驱动、docker、nvidia-container-toolkit、CUDA 13.1 预装）；**CPU/head 是纯 Ubuntu 24.04**；
- 这 7 台**没有挂云防火墙**（`doctl compute firewall list` 里没有覆盖它们的规则）、`ufw` inactive、iptables 全 ACCEPT，所以 VPC 内的 6817/6818/6819 等端口不用额外放行。若你的账号策略会给新 droplet 自动挂防火墙，需放行 VPC 内全部 TCP；
- 7 台均 `PermitRootLogin yes`、`PasswordAuthentication no`，只能用 SSH key 登录。

[↑ 返回目录](#top)

## 2. NFS <a id="s2"></a>

用 **DO 托管 NFS**（同 VPC，无需自建 server，**不要**装 `nfs-kernel-server`），7 台只配客户端。

本文使用已有的共享盘 `rs-nyc2-slurm`：同 VPC、500 GiB、NFS4、访问点开启 root squash（见下方"多用户与权限"）。服务端地址和 export 路径是给定的输入，写在 `env.sh` 的 `NFS_HOST` / `NFS_PATH`（当前为 `10.100.0.12` 和 `/35310957/d0effffa-7098-4ee2-a498-80810845ea0a`）。

### 2.1 7 台挂载 <a id="s2-1"></a>

挂载点统一 `/mnt/rs-nyc2-slurm`。幂等：fstab 已有条目则不重复写。

```bash
for h in $ALL; do $SSH root@$h "
  DEBIAN_FRONTEND=noninteractive apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq nfs-common
  mkdir -p /mnt/rs-nyc2-slurm
  grep -q rs-nyc2-slurm /etc/fstab || echo '$NFS_HOST:$NFS_PATH /mnt/rs-nyc2-slurm nfs _netdev,nofail,x-systemd.automount,x-systemd.idle-timeout=600,nconnect=8,vers=4.1 0 0' >> /etc/fstab
  systemctl daemon-reload && mount -a
  ls /mnt/rs-nyc2-slurm >/dev/null; df -h /mnt/rs-nyc2-slurm | tail -1      # 应显示 500G
"; done
```

fstab 选项：`_netdev,nofail` 等网络就绪再挂、失败不阻塞开机；`x-systemd.automount` 按需挂载，600 秒无访问自动卸载（刚开机 `df` 可能看不到，访问一下目录就出现，上面命令里的 `ls` 就是为此）；`nconnect=8` 多连接提升吞吐（DO 官方推荐，`vers=4.1` 才支持）。

### 2.2 跨节点验证 <a id="s2-2"></a>

一台写、另一台读；再抽查带宽（测完删）：

```bash
W=$(echo $CPU_NODES | cut -d' ' -f1)      # 写：CPU 节点 1
R=$(echo $GPU_NODES | cut -d' ' -f2)      # 读：GPU 节点 2
G=$(echo $GPU_NODES | cut -d' ' -f1)      # 带宽写：GPU 节点 1
C=$(echo $CPU_NODES | cut -d' ' -f3)      # 带宽读：CPU 节点 3
$SSH root@$W "echo \"\$(hostname) \$(date)\" > /mnt/rs-nyc2-slurm/test.txt"
$SSH root@$R 'cat /mnt/rs-nyc2-slurm/test.txt'                      # 应读到上面写的内容
$SSH root@$G 'dd if=/dev/zero of=/mnt/rs-nyc2-slurm/bw.bin bs=1M count=512 oflag=direct 2>&1 | tail -1'
$SSH root@$C 'dd if=/mnt/rs-nyc2-slurm/bw.bin of=/dev/null bs=1M iflag=direct 2>&1 | tail -1'
$SSH root@$G 'rm -f /mnt/rs-nyc2-slurm/bw.bin /mnt/rs-nyc2-slurm/test.txt'
```

**实测（2026-11-14）**：7 台全部挂载 500G；跨节点读写正常；顺序写 ~287 MB/s、读 ~326 MB/s。

**多用户与权限（root squash）**：root 在 NFS 上被降为 nobody（root 建的文件属主是 nobody，且 root 也无法 chown），所以**每个用户用自己的身份登录后自建顶级目录**（`/mnt/rs-nyc2-slurm/<user>`），别用 root 代建；前提是各节点同名用户 UID 一致，属主才能跨节点正确识别（机制详解见 basic-3-8vcpu-3-h100-concepts.md 第 6 节）。

> 用途：sbatch 脚本、作业数据、`--output` 日志都放这里。**家目录 `/home/<user>` 是各节点本地盘、互相独立**，放家目录会"提交成功但 compute 找不到文件"。

[↑ 返回目录](#top)

## 3. Slurm 集群 <a id="s3"></a>

Ubuntu 24.04 apt 源的 Slurm **23.11.4** + MUNGE 0.5.15，cgroup v2。总流程：**装包 → 对时 → hosts → 同步 MUNGE key → 生成并分发配置 → 建会计库 → 启动 → 验证**。唯一的跨机器依赖是 MUNGE key（3.4），其余各步各机器相互独立。

### 3.1 装包 <a id="s3-1"></a>

| 角色 | 包 |
|---|---|
| head | `chrony munge slurmctld slurmdbd mariadb-server libpmix2t64` |
| CPU compute ×3 | `chrony munge slurmd slurm-client libpmix2t64 docker.io openmpi-bin libopenmpi-dev python3-pip python3-dev` |
| GPU compute ×3 | `chrony munge slurmd slurm-client libpmix2t64 openmpi-bin libopenmpi-dev python3-pip python3-dev`（docker、nvidia-container-toolkit、CUDA toolkit 镜像预装） |

```bash
APT='DEBIAN_FRONTEND=noninteractive apt-get install -y -qq'
$SSH root@$HEAD "apt-get update -qq && $APT chrony munge slurmctld slurmdbd mariadb-server libpmix2t64"
for h in $CPU_NODES; do $SSH root@$h "apt-get update -qq && $APT chrony munge slurmd slurm-client libpmix2t64 docker.io openmpi-bin libopenmpi-dev python3-pip python3-dev"; done
for h in $GPU_NODES; do $SSH root@$h "apt-get update -qq && $APT chrony munge slurmd slurm-client libpmix2t64 openmpi-bin libopenmpi-dev python3-pip python3-dev"; done
```

两个包名坑（Ubuntu 24.04 实测）：无 **`munge-tools` 包**（那是 RHEL 的叫法，`munge`/`unmunge` 都在 `munge` 包里）；**`libpmix2t64` 必须另装**——PMIx 是 Slurm 起作业步骤的进程管理/启动接口（slurmstepd 内嵌 PMIx server），守护进程是运行时 dlopen 加载它的（`ldd` 里看不到），apt 依赖不跟踪，漏装则 slurmctld 报 `can not load PMIx library`、`srun` 起不了作业步骤。包名里 `2` 是 `libpmix.so.2` 的 soname，`t64` 是 Ubuntu 64 位 time_t 过渡后缀。`openmpi-bin + libopenmpi-dev` 提供 mpirun/mpicc；PyTorch 见第 4 节。

**`slurm-client` 必须装在计算节点上**：`sbatch` 脚本是由 slurmd 复制到计算节点、在第一个分到的节点上执行的，脚本里的 `srun`、`scontrol` 等命令在**计算节点**上被调用。`slurmd` 包本身不带这些命令、也不依赖 `slurm-client`；它们在 `slurm-client` 包里，head 上是被 `slurmctld` 依赖而自动装上的（`dpkg -S /usr/bin/scontrol` 显示属于 `slurm-client`），所以最初只有 head 有。漏装的现象：脚本报 `scontrol: command not found`，作业秒退、退出码 127。它没有守护进程，装完不用重启任何服务，命令按本机 `/etc/slurm/slurm.conf` 找 head 并用 MUNGE 认证，不需要额外配置。原因分析见 `basic-3-8vcpu-3-h100-concepts.md` 第 1 节。

### 3.2 时间同步（7 台） <a id="s3-2"></a>

```bash
for h in $ALL; do $SSH root@$h 'systemctl disable --now systemd-timesyncd 2>/dev/null; systemctl enable --now chrony'; done
```

安装 chrony（3.1）时 apt 通常已经把 `systemd-timesyncd` 顶掉，所以这里的 `disable` 可能报单元不存在，已静默（`2>/dev/null`），无害。

### 3.3 /etc/hosts（7 台，内网 IP） <a id="s3-3"></a>

Slurm 与 MUNGE 都按**主机名**互相找（`SlurmctldHost=rs-nyc2-0`、各 `NodeName=...`），droplet 之间没有内网 DNS，所以把"主机名 → 内网 IP"写进每台的 /etc/hosts。**7 台都要写、内容一致**：slurmd 靠主机名找控制器，任何一台解析不到（或解析错）就注册/通信失败。用内网 IP 而非公网 IP：VPC 内网免费低延迟，走公网计流量费。

行内容由 `doctl` 现查生成（IP 不写死）。命令里开头的 grep 是幂等守卫（写过就跳过），**必须锚定行首的内网 IP + 节点名**：

> ⚠️ **AI/ML 镜像和 Ubuntu 镜像的 /etc/hosts 都预置了 `127.0.1.1 <本机主机名>`**：不带锚点的 `grep -q <节点名>` 守卫会被这行短路、整段不写入（本集群建 hosts 时实际发生过一次）。

```bash
HOSTS_BLOCK=$(for n in $ALL_NAMES; do echo "$(priv $n)  $n"; done)
P=$(priv rs-nyc2-h100x1-1)
for h in $ALL; do $SSH root@$h "
  grep -q '^${P//./\\.}  rs-nyc2-h100x1-1' /etc/hosts || cat >> /etc/hosts <<'EOF'
$HOSTS_BLOCK
EOF"; done
```

### 3.4 同步 MUNGE key <a id="s3-4"></a>

所有节点必须用**同一份** `/etc/munge/munge.key`。head 的 key 首次启动 munge 时自动生成；droplet 之间没有互相 ssh 的密钥，由操作机中转——**用管道直接流转，key 不落地到操作机磁盘**：

```bash
$SSH root@$HEAD 'systemctl enable --now munge'   # 确保在跑并开机自启（key 此时已生成）

for h in $COMPUTE; do
  $SSH root@$HEAD 'cat /etc/munge/munge.key' | $SSHI root@$h '
    cat > /etc/munge/munge.key
    chown munge:munge /etc/munge/munge.key && chmod 400 /etc/munge/munge.key
    systemctl enable munge && systemctl restart munge'
done
```

- 属主/权限不对 munge 拒绝启动；
- 用 `restart` 而非 `enable --now`：munge 若已带着自己生成的 key 在跑，不重启就不会加载新 key；
- 发送侧用 `$SSH`（带 `-n`），接收侧必须用 `$SSHI`（不带 `-n`）：接收侧要读管道里的 key。

**验证必须跨节点**——只做本机 `munge | unmunge` 只能证明本机自洽，查不出 key 不一致：

```bash
for h in $COMPUTE; do
  printf "%s: " "$h"; $SSH root@$HEAD 'munge -n' | $SSHI root@$h 'unmunge | grep STATUS'   # 每行应 Success (0)
done
```

实测 6/6 `Success (0)`。

### 3.5 生成并分发配置 <a id="s3-5"></a>

23.11 经典布局：`slurm.conf` 每台都要有，没有 `common.conf`（网上"23.11 起 slurmd 不读 slurm.conf"的说法不适用于这个版本）。

下面这一块在操作机的 `$WORK/conf/` 里**生成** 4 个文件，内容与线上**逐字节一致**（第 8.2 节验证过）。解释性注释都放在代码块外，因为注释会改变文件哈希：

```bash
mkdir -p "$WORK/conf" && cd "$WORK/conf"

cat > slurm.conf <<'EOF'
ClusterName=rs-nyc2-hpc
SlurmUser=slurm
AuthType=auth/munge
SlurmctldHost=rs-nyc2-0
SlurmctldPort=6817
SlurmdPort=6818
StateSaveLocation=/var/lib/slurm/slurmctld
SlurmdSpoolDir=/var/lib/slurm/slurmd
ProctrackType=proctrack/cgroup
TaskPlugin=task/affinity,task/cgroup
ReturnToService=2
LaunchParameters=disable_send_gids
SchedulerType=sched/backfill
SelectType=select/cons_tres
SelectTypeParameters=CR_Core_Memory
DefMemPerCPU=1800
GresTypes=gpu
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=rs-nyc2-0
AccountingStoragePort=6819
NodeName=rs-nyc2-8vcpu-1 CPUs=8 RealMemory=15000 Sockets=1 CoresPerSocket=8 ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-nyc2-8vcpu-2 CPUs=8 RealMemory=15000 Sockets=1 CoresPerSocket=8 ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-nyc2-8vcpu-3 CPUs=8 RealMemory=15000 Sockets=1 CoresPerSocket=8 ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-nyc2-h100x1-1 CPUs=20 RealMemory=240000 Sockets=1 CoresPerSocket=20 ThreadsPerCore=1 Gres=gpu:1 State=UNKNOWN
NodeName=rs-nyc2-h100x1-2 CPUs=20 RealMemory=240000 Sockets=1 CoresPerSocket=20 ThreadsPerCore=1 Gres=gpu:1 State=UNKNOWN
NodeName=rs-nyc2-h100x1-3 CPUs=20 RealMemory=240000 Sockets=1 CoresPerSocket=20 ThreadsPerCore=1 Gres=gpu:1 State=UNKNOWN
PartitionName=cpu Nodes=rs-nyc2-8vcpu-1,rs-nyc2-8vcpu-2,rs-nyc2-8vcpu-3 Default=YES MaxTime=24:00:00
PartitionName=gpu Nodes=rs-nyc2-h100x1-1,rs-nyc2-h100x1-2,rs-nyc2-h100x1-3 DefMemPerCPU=11500 MaxTime=24:00:00
EOF

cat > cgroup.conf <<'EOF'
CgroupPlugin=cgroup/v2
ConstrainCores=yes
ConstrainRAMSpace=yes
ConstrainDevices=yes
EOF

cat > gres.conf <<'EOF'
NodeName=rs-nyc2-h100x1-1 Name=gpu File=/dev/nvidia0
NodeName=rs-nyc2-h100x1-2 Name=gpu File=/dev/nvidia0
NodeName=rs-nyc2-h100x1-3 Name=gpu File=/dev/nvidia0
EOF

cat > slurmdbd.conf <<EOF
DbdPort=6819
AuthType=auth/munge
StorageType=accounting_storage/mysql
StorageHost=localhost
StorageUser=slurm
StoragePass=$DBPASS
StorageLoc=slurm_acct_db
SlurmUser=slurm
EOF
chmod 600 slurmdbd.conf
```

**分发**：

```bash
cd "$WORK/conf"
for h in $ALL; do scp -q slurm.conf cgroup.conf root@$h:/etc/slurm/; done
for h in $HEAD $GPU_NODES; do scp -q gres.conf root@$h:/etc/slurm/; done          # CPU 节点上不要放
scp -q slurmdbd.conf root@$HEAD:/etc/slurm/
$SSH root@$HEAD 'chown slurm:slurm /etc/slurm/slurmdbd.conf && chmod 600 /etc/slurm/slurmdbd.conf'   # 否则 slurmdbd 拒绝启动
# 校验：slurm.conf/cgroup.conf 7 台哈希一致；gres.conf 仅在 head+GPU 节点
for h in $ALL; do $SSH root@$h 'md5sum /etc/slurm/slurm.conf /etc/slurm/cgroup.conf | cut -c1-8 | tr "\n" " "; ls /etc/slurm/gres.conf 2>/dev/null || echo no-gres'; done
```

**参数说明**（这些原本是配置里的注释）：

| 配置项 | 说明 |
|---|---|
| `ClusterName` | 事后改名会触发 `CLUSTER NAME MISMATCH`：需删 `/var/lib/slurm/slurmctld/clustername` 再重启 slurmctld，且会计库会残留旧集群记录——一开始就起好 |
| `LaunchParameters=disable_send_gids` | 各节点本地解析用户组：默认由 head 解析后下发，head 没有 docker 组会让作业里缺组（见 basic-3-8vcpu-3-h100-concepts.md 第 5 节） |
| `NodeName` | **必须写显式节点名**，不能用方括号 hostlist（`rs-nyc2-8vcpu-[1-3]`）：slurmd 按自己的主机名匹配时不认 hostlist，会 fatal `Unable to determine this slurmd's NodeName`（slurmctld 倒是认，极具迷惑性） |
| `RealMemory` | 可用内存 MiB，留 ~500MB 余量（写太大会被 cgroup OOM 杀）。CPU 节点 16GB→15000，GPU 节点 240GB→240000 |
| `DefMemPerCPU` | 取"可用内存/核数"留点余量：CPU 15000/8≈1875 取 **1800**；gpu 分区 240000/20=12000 取 **11500**（写在 `PartitionName=gpu` 同一行） |
| 分区参数 | `Nodes/MaxTime/Default/DefMemPerCPU` 都写在 `PartitionName` 同一行 |
| `ConstrainDevices=yes` | GPU 设备可见性隔离（man 默认 no，不写等于没开）：按 GRES 给作业 cgroup 写设备白名单，白名单外 `/dev/nvidia*` 打开即 EPERM；只管宿主机进程，管不到 docker 容器（机制/边界见 basic-3-8vcpu-3-h100-concepts.md 第 4、5 节） |
| `CryptoType` | 23.11 已无此参数，slurm.conf 里也别写 |

**`gres.conf`** 要点：

- `Name=gpu` 是 GRES **类型名**，必须与 `GresTypes` / `Gres=` 一致（不是 `nvidia`），写错报 `Invalid GRES configured on node ...`；
- gpu 类型**必须给 `File=`**；`Gres=` 格式 `<name>[:<型号>]:<数量>`，第二字段是型号（如 `h100`）不是厂商；
- **`AutoDetect=nvml` 在 Ubuntu 的包里不可用**（实测：包内只有 `gpu_generic` / `gpu_nrt` / `gpu_rsmi` 插件，没有 `gpu_nvml`），所以必须显式写 `File=`；
- gres.conf 由 slurmctld 用来建立集群 GPU 清单、GPU 节点的 slurmd 用来校验本机设备——**head 上也必须有**，CPU 节点上**不要放**（slurmd 会校验不存在的 `/dev/nvidia0` 直接 fatal）。

**`slurmdbd.conf`** 要点：`DbdPort`（旧名 `SlurmdbdPort` 不认识）、`StorageType` 用下划线写法；**没有** `StateSaveLocation` / `CryptoType`，写了会在日志里报 `unrecognized key`。

### 3.6 会计库（仅 head） <a id="s3-6"></a>

MariaDB 只被本机 slurmdbd 访问（账号 `'slurm'@'localhost'`，3306 不暴露到 VPC）。库名/账号/密码必须与 slurmdbd.conf 一致：

```bash
$SSHI root@$HEAD "bash -s" <<EOF
systemctl enable --now mariadb
mysql <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS 'slurm'@'localhost' IDENTIFIED BY '$DBPASS';
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO 'slurm'@'localhost';
FLUSH PRIVILEGES;
SQL
mkdir -p /var/lib/slurm/slurmdbd && chown slurm:slurm /var/lib/slurm/slurmdbd
EOF
```

数据在 head 本地盘 `/var/lib/mysql`，不在 NFS——head 磁盘坏了历史全丢，生产环境定期 `mysqldump`（链路与取舍见 basic-3-8vcpu-3-h100-concepts.md 第 7 节）。不配会计集群也能跑，只是 `sacct`/`sreport` 没历史。

> **23.11 的会计表名带集群名前缀**——是 `rs-nyc2-hpc_job_table`、`rs-nyc2-hpc_step_table` 这类，**不是**旧版的 `job`/`step`。直接 SQL 前先 `SHOW TABLES FROM slurm_acct_db` 看实际表名。

### 3.7 启动服务 <a id="s3-7"></a>

```bash
$SSH root@$HEAD 'systemctl enable --now slurmdbd && sleep 2 && systemctl enable --now slurmctld'   # 先 dbd 后 ctld
for h in $COMPUTE; do $SSH root@$h 'systemctl enable --now slurmd'; done
```

### 3.8 验证（head 上执行） <a id="s3-8"></a>

```bash
$SSH root@$HEAD 'sinfo -N -l; scontrol show node rs-nyc2-h100x1-1 | grep -E "Gres=|State="'
$SSH root@$HEAD 'srun -N1 --ntasks=1 hostname'
$SSH root@$HEAD 'srun -N3 -p cpu --ntasks=3 hostname'          # 多节点：三台各返回自己的主机名
$SSH root@$HEAD 'srun -p gpu --gpus=1 nvidia-smi -L'           # 申请 1 块：应见 1 块 H100
$SSH root@$HEAD 'srun -p gpu -N1 nvidia-smi -L'                # 不申请 GPU：应 "No devices found."（ConstrainDevices 生效的负向验证）
$SSH root@$HEAD 'squeue; sacct -X --start=now-1hour -o JobID,JobName,Partition,AllocTRES%30,State'
```

一次性的全量验收见第 8 节（脚本化、全 PASS 才算成功）。

**实测输出（2026-11-14）**：

```
$ sinfo
PARTITION AVAIL  TIMELIMIT  NODES  STATE NODELIST
cpu*         up 1-00:00:00      3   idle rs-nyc2-8vcpu-[1-3]
gpu          up 1-00:00:00      3   idle rs-nyc2-h100x1-[1-3]
$ srun -p gpu -N1 nvidia-smi -L          # 不申请 GPU 的作业
No devices found.
$ srun -p gpu -N1 --gpus=1 nvidia-smi -L # 申请 1 块
GPU 0: NVIDIA H100 80GB HBM3 (UUID: GPU-...)
```

> ⚠️ **`srun cmd args` 不经 shell**：参数直接 execve，`$VAR` 不展开。要变量展开就包一层 `sh -c '...'`；sbatch 脚本里天然有 shell 不受影响。
> `sacct` 写库有 ~20 秒延迟：刚跑完立刻查可能为空。
> 版本细节：`--gpus=` 才对，旧的短参数 `--gpu=` 在 23.11 已移除（报 "option is ambiguous"）；**没有 `scontrol purge` 这个命令**。
> **GPU 设备隔离双向验证**：`nvidia-smi` 走 NVML 枚举、**不认 `CUDA_VISIBLE_DEVICES`**，所以"不申请 GPU 的作业看不到卡"是 `ConstrainDevices=yes` 的 cgroup 设备白名单拦的，不是环境变量的君子协定；`scontrol show config` 里的格式是 `ConstrainDevices = yes`（等号两边有空格），grep 别写死紧贴的 `=`。

### 排错 <a id="s3-trouble"></a>

slurmd 注册不上：compute 上看 `journalctl -u slurmd`，head 上看 `journalctl -u slurmctld`。按出现频率：

| 现象 | 原因与处理 |
|---|---|
| 注册失败 / 认证报错 | 经典三件套：MUNGE key 不一致（用 3.4 的跨节点验证）、时钟漂移（chrony）、主机名解析不一致（/etc/hosts） |
| `fatal: Unable to determine this slurmd's NodeName` | slurm.conf 的 NodeName 用了方括号 hostlist，改成显式节点名 |
| `Invalid GRES configured on node ...` | gres.conf 的 `Name=` 与 `Gres=`/`GresTypes` 类型名不一致（都应是 `gpu`），或 gpu 类型缺 `File=` |
| `You are running with a database but ... no TRES` | 启用了会计但 slurmdbd 没起来；先 dbd 后 ctld |
| `can not load PMIx library` | 漏装 `libpmix2t64` |
| `unrecognized key: ...` | 参数名是旧教程的；对照 basic-3-8vcpu-3-h100-concepts.md 第 10 节的 23.11 差异表 |

[↑ 返回目录](#top)

## 4. 软件环境（Python / PyTorch / OpenMPI / Docker） <a id="s4"></a>

目标：CPU 与 GPU 节点都能直接跑 Python、PyTorch、MPI 任务，也能跑容器任务。

| 软件 | CPU 节点 ×3 | GPU 节点 ×3 |
|---|---|---|
| Python 3.12 | 系统预装 + `python3-pip python3-dev` | 同左 |
| PyTorch 2.15.0 | CPU 版（pytorch.org cpu index） | CUDA 版（PyPI 默认 wheel，自带 CUDA 运行时，驱动 580 兼容） |
| OpenMPI 4.1.6 | `openmpi-bin libopenmpi-dev` | 同左 |
| Docker 29.1.3 | `docker.io` | 镜像预装 + nvidia-container-toolkit；CUDA 13.1 toolkit（nvcc） |

```bash
# 基础库（6 台）
for h in $COMPUTE; do $SSH root@$h 'DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-numpy'; done

# PyTorch（版本钉 2.15.0。PEP 668：系统 Python 需 --break-system-packages；
# --ignore-installed typing_extensions：Debian 装的 typing-extensions 无 RECORD，pip 卸不掉会直接报错，6 台全中招）
for h in $CPU_NODES; do $SSH root@$h 'pip3 install -q --break-system-packages --root-user-action=ignore --ignore-installed typing_extensions "torch==2.15.0" --index-url https://download.pytorch.org/whl/cpu'; done
for h in $GPU_NODES; do $SSH root@$h 'pip3 install -q --break-system-packages --root-user-action=ignore --ignore-installed typing_extensions "torch==2.15.0"'; done

# 验证：CPU 节点 "2.15.0+cpu False"，GPU 节点 "2.15.0+cu132 True"
for h in $COMPUTE; do $SSH root@$h 'python3 -c "import torch; print(torch.__version__, torch.cuda.is_available())"'; done
```

- **MPI 用法**：作业里用 `srun -N<n> -n<m> 程序`（Slurm 自带 launcher，不依赖 OpenMPI）；OpenMPI 提供 `mpirun`/`mpicc`（编译 MPI 程序、单机调试）。root 直接跑 `mpirun` 需 `--allow-run-as-root`，普通用户无此问题；
- **容器用法**：CPU 节点作业里直接 `docker run`；GPU 节点 `srun -p gpu --gpus=1 sh -c 'docker run --rm --gpus device=$CUDA_VISIBLE_DEVICES <镜像> ...'`（Docker 29 原生支持 `--gpus`，不需要 nvidia-ctk runtime 注册）；
- **已知边界**（实测细节见 basic-3-8vcpu-3-h100-concepts.md 第 5 节）：docker 容器**基本不受**作业 `--mem`/`-c`/GPU 限制，`scancel` 后**容器残留**（作业脚本用 `trap ... docker stop` + 后台 `wait` 兜底）；镜像每节点各拉一份，`/var/lib/docker` 放本地盘不要放 NFS；

[↑ 返回目录](#top)

## 5. 日常运维 <a id="s5"></a>

### 常用命令速查

**状态与作业**（head 上，除注明外）：

```bash
sinfo -N -l                          # 各节点：idle / alloc* / drain* / down*（* = 有作业在跑）
scontrol ping                        # 守护进程存活
squeue                               # 自己的作业
squeue -u root,rshue                 # 多用户：名字逗号分隔；`sinfo -R` 按节点看（含所有用户）
scontrol show node rs-nyc2-h100x1-1  # 单节点详情：Gres、State、drain 原因
sacct -X --start=now-1day -o JobID,User,JobName,Partition,AllocTRES%28,State,Elapsed   # 作业历史（root 看全部）
```

**作业管理**：

```bash
sbatch /mnt/rs-nyc2-slurm/<user>/jobs/train.sh    # 提交（脚本放 NFS，各节点读得到）
salloc -p gpu --gpus=1 -t 1:00:00                 # 交互式
scancel 42                                        # 取消（docker 作业注意容器残留，见 basic-3-8vcpu-3-h100-concepts.md 第 5 节）
scontrol hold 42 && scontrol release 42           # 暂停 / 恢复排队中的作业
scontrol update jobid=42 time=2:00:00             # 给作业延时
```

**日志**：`journalctl -u slurmctld -e`（head）、`journalctl -u slurmdbd -e`（head）、`journalctl -u slurmd -e`（对应计算节点）。

**节点维护**：

```bash
scontrol update nodename=rs-nyc2-8vcpu-1 state=drain reason="upgrade"    # 排空：新作业不再调度，在跑作业继续
scontrol update nodename=rs-nyc2-8vcpu-1 state=resume                    # 恢复
systemctl restart slurmd    # 在节点上；实测不杀作业，重启期间短暂失联，别一次多台
# 整集群停/起顺序：停 = slurmd(各节点) → slurmctld → slurmdbd；起 = 反过来（dbd 先于 ctld）
```

**跨节点体检**（"三件套"排查用）：

```bash
$SSH root@$HEAD 'munge -n' | $SSHI root@<node> 'unmunge | grep STATUS'   # MUNGE 验票，应 Success (0)
$SSH root@<node> 'chronyc tracking | grep "System time"'                  # 时钟漂移，实测微秒级
$SSH root@<node> 'getent hosts rs-nyc2-0'                                 # 主机名解析（head 自身会先出 127.0.1.1，无害）
```

**存储与容器清理**：`df -h /mnt/rs-nyc2-slurm`（共享盘 500G）；`docker ps -a --filter status=exited`（scancel 后检查孤儿容器）；`docker system df`。

> 坑：**`squeue -u all` / `sacct -u all` 在 23.11 都不可用**（报 `Invalid user: all`），多用户要逗号分隔列出名字，或用 `sinfo -R`。

### 改配置

**先分发、再通知**：`scontrol reconfigure` 不分发文件，只是让 slurmctld 通知各 slurmd 重读**本机**文件（机制见 basic-3-8vcpu-3-h100-concepts.md 第 8 节）。改 `$WORK/conf/slurm.conf` 后：

```bash
cd "$WORK/conf"
for h in $ALL; do scp -q slurm.conf root@$h:/etc/slurm/; done
$SSH root@$HEAD 'scontrol reconfigure'
```

加/删节点、分区和绝大多数参数用 reconfigure 即可；man 页标注需重启的参数（如 `SelectType`）要重启 slurmctld。`systemctl restart slurmd` 实测不会杀在跑的作业，但重启期间节点会短暂不响应，别一次重启多台。

### 增加节点

老节点**不需要重启任何服务**，在跑的作业不受影响：

1. **新节点入群**（一次性）：建机器（第 1 节）、按 3.1 装包（跑容器的加 `docker.io`）、3.2 对时、2.1 NFS 挂载；
2. **所有节点的 /etc/hosts 都加新节点一行**（含老节点，注意 3.3 的锚定守卫写法）；
3. 按 3.4 同步 MUNGE key 并做跨节点验证；
4. 改 `$WORK/conf/slurm.conf`（加一行显式节点名的 `NodeName=...` 并加进分区），推 `slurm.conf` + `cgroup.conf` 到**所有节点**（否则老节点刷"配置不一致"告警）；GPU 节点另改 `gres.conf`（新节点一行），推到 head 和 GPU 节点；
5. **新节点上建好全部提交用户且 UID 一致**（见第 6 节），否则作业调度过去会失败；
6. `$SSH root@$HEAD 'scontrol reconfigure'`，然后 `$SSH root@<新节点> 'systemctl enable --now slurmd'`；
7. `sinfo` 看新节点 idle，`srun -N1 --time=1:00 hostname` 跑几次应能落到新节点；
8. 同步更新 `env.sh` 里的节点名列表。

[↑ 返回目录](#top)

## 6. 普通用户 <a id="s6"></a>

提交用户必须**在所有节点存在且 UID 一致**（作业调度后 slurmd 要 setuid 成提交者运行，解析不到 UID 作业直接失败）。密码不需要，登录走 SSH 密钥。以 `rshue`（UID 1001）为例：

```bash
# 1. 7 台同建，同 UID
for h in $ALL; do $SSH root@$h 'id rshue >/dev/null 2>&1 || useradd -m -u 1001 -s /bin/bash rshue'; done

# 2. 要跑容器的节点加 docker 组（docker 组 ≈ root，多用户前想清楚谁能加；head 不需要）
for h in $COMPUTE; do $SSH root@$h 'usermod -aG docker rshue'; done

# 3. 只在 head 配公钥。PUB 取自操作机上 root 所用密钥导出的公钥（也可换成别的公钥）
PUB=$(ssh-keygen -y -f ~/.ssh/********)
$SSH root@$HEAD "
  mkdir -p /home/rshue/.ssh && touch /home/rshue/.ssh/authorized_keys
  grep -qF '$PUB' /home/rshue/.ssh/authorized_keys || echo '$PUB' >> /home/rshue/.ssh/authorized_keys
  chown -R rshue:rshue /home/rshue/.ssh && chmod 700 /home/rshue/.ssh && chmod 600 /home/rshue/.ssh/authorized_keys"

# 4. NFS 顶级目录：必须以 rshue 身份登录后自己建（root squash，别用 root 代建）
$SSH rshue@$HEAD 'mkdir -p /mnt/rs-nyc2-slurm/rshue/jobs && ls -ld /mnt/rs-nyc2-slurm/rshue'
```

**当前状态（2026-11-15 已执行）**：

- `rshue` 已在 7 台创建；6 台计算节点已加入 `docker` 组；公钥只装在 head；
- 公钥取自操作机 nuc 上 root 所用密钥 `~/.ssh//********)` 导出的公钥，即 **nuc 的 root 与 rshue 共用同一把密钥**；其他机器要以 rshue 登录 head，需另行追加公钥（head sshd 已禁用密码登录）；
- `/mnt/rs-nyc2-slurm/rshue` 已**以 rshue 身份登录 head 后创建**（属主 rshue，权限 775；不是 root 代建）。**登录不会自动建 NFS 目录**：家目录是各节点本地盘；NFS 目录必须由用户本人创建；
- 登录入口：`ssh -i ~/.ssh/******** rshue@<head 公网 IP>`，只登 head。

补充：

- 会计库**不会**自动登记用户（作业照常能跑、`sacct -u rshue` 能查，但 `sacctmgr list users` 只有 root、Account 为空）；要做配额/公平份额/强制准入才需手动 `sacctmgr add`（见 basic-3-8vcpu-3-h100-concepts.md 第 7 节）；
- 集群已开 `LaunchParameters=disable_send_gids`，作业在各节点本地解析 docker 组（各节点 docker 组 GID 不一致无所谓，head 也不用加 docker 组，见 basic-3-8vcpu-3-h100-concepts.md 第 5 节）；
- 用户日常动线（只登 head、脚本放 NFS、sbatch/squeue/scancel/sacct）见 basic-3-8vcpu-3-h100-concepts.md 第 9 节。

[↑ 返回目录](#top)

## 7. 已知问题与建议 <a id="s7"></a>

本集群当前状态（均为测试集群可接受、生产须处理）：

1. **slurmdbd 密码是示例值 `slurm2026`**：仅限本机 localhost 访问，测试可接受；生产务必换强密码（`export DBPASS=$(openssl rand -hex 16)` 后再执行 3.5 / 3.6，并另行安全保存）；
2. **会计库无备份**：数据在 head 本地盘，head 磁盘损坏则历史全丢；生产定期 `mysqldump`；
3. **slurmctld 日志有 `Configured MailProg is invalid`**：未装邮件程序，仅影响 `--mail-type` 通知；要用邮件通知时装 `mailutils` 或设 `MailProg`；
4. **docker 容器不受 Slurm 资源限制、取消后残留**：多用户共用前处理——限制谁能用 docker，或迁 apptainer（按文档推断，未实测）；
5. **GPU 隔离管不到 docker**：`ConstrainDevices=yes` 只管宿主机进程，未申请 GPU 的作业里 `docker run --gpus all` 仍能用卡（同第 4 条的解法）；
6. **slurmdbd 日志有 3 条标准 "error" 行**（均无害、服务正常）：`Unable to open pidfile /run/slurmdbd.pid: Permission denied`、`lacks DbdHost parameter, using 'localhost'`、`Database settings not recommended values: innodb_buffer_pool_size innodb_lock_wait_timeout`；
7. **nuc 的 root 与 rshue 共用同一把 SSH 密钥**（第 6 节）。

[↑ 返回目录](#top)

## 8. 验收脚本 <a id="s8"></a>

### 8.1 脚本 <a id="s8-1"></a>

**只读、可重复执行**（`srun` 的几个测试作业会产生几条会计记录）。全部 PASS 才算复现成功。写到 `$WORK/verify-cluster.sh`：

```bash
cat > "$WORK/verify-cluster.sh" <<'VEOF'
#!/bin/bash
# 用法: bash <本文件所在目录>/verify-cluster.sh（env.sh 按本脚本自身位置找，不依赖当前目录）
source "$(dirname "$0")/env.sh"
CPU_TORCH="2.15.0+cpu False"; GPU_TORCH="2.15.0+cu132 True"
ok=0; bad=0
chk() {   # chk <描述> <期望> <实际>
  local got; got=$(printf '%s' "$3" | tr -s ' \n' ' ' | sed 's/^ //; s/ *$//')
  if [ "$got" = "$2" ]; then echo "PASS  $1"; ok=$((ok+1)); else echo "FAIL  $1   期望[$2] 实际[$got]"; bad=$((bad+1)); fi; }
on() { $SSH root@"$1" "$2" 2>&1; }

for n in $ALL_NAMES; do
  ip=$(pub $n)
  chk "$n 主机名" "$n" "$(on $ip hostname)"
  chk "$n munge/chrony active" "active active" "$(on $ip 'systemctl is-active munge chrony')"
  chk "$n NFS 500G" "500G" "$(on $ip 'ls /mnt/rs-nyc2-slurm >/dev/null; df -h --output=size /mnt/rs-nyc2-slurm | tail -1 | tr -d " "')"
  chk "$n hosts 7 行" "7" "$(on $ip 'grep -cE "^10\.100\.0\.[0-9]+ +rs-nyc2-" /etc/hosts')"
  chk "$n slurm 版本" "slurm-wlm 23.11.4" "$(on $ip '(slurmctld -V 2>/dev/null || slurmd -V)')"
  chk "$n rshue UID" "1001" "$(on $ip 'id -u rshue')"
done
chk "head 服务" "active active active" "$(on $HEAD 'systemctl is-active mariadb slurmdbd slurmctld')"
for ip in $COMPUTE; do chk "$ip slurmd active" "active" "$(on $ip 'systemctl is-active slurmd')"; done

chk "slurm.conf 7 台一致" "1" "$(for ip in $ALL; do on $ip 'md5sum < /etc/slurm/slurm.conf'; done | sort -u | wc -l)"
chk "cgroup.conf 7 台一致" "1" "$(for ip in $ALL; do on $ip 'md5sum < /etc/slurm/cgroup.conf'; done | sort -u | wc -l)"
chk "munge.key 7 台一致" "1" "$(for ip in $ALL; do on $ip 'md5sum < /etc/munge/munge.key'; done | sort -u | wc -l)"
chk "gres.conf 仅 head+GPU" "yes yes yes yes no no no" "$(for ip in $HEAD $GPU_NODES $CPU_NODES; do on $ip 'test -f /etc/slurm/gres.conf && echo yes || echo no'; done)"
chk "slurmdbd.conf 权限" "600 slurm:slurm" "$(on $HEAD 'stat -c "%a %U:%G" /etc/slurm/slurmdbd.conf')"
chk "MUNGE 跨节点验票 6/6" "6" "$(for ip in $COMPUTE; do $SSH root@$HEAD 'munge -n' | $SSHI root@$ip 'unmunge | grep -c "Success (0)"'; done | awk '{s+=$1} END{print s}')"

chk "sinfo 6 节点 idle" "6" "$(on $HEAD 'sinfo -h -N -t idle | wc -l')"
chk "Constrain 三项" "ConstrainCores = yes ConstrainDevices = yes ConstrainRAMSpace = yes" "$(on $HEAD 'scontrol show config | grep -E "^Constrain(Cores|Devices|RAMSpace)"')"
chk "disable_send_gids" "LaunchParameters = disable_send_gids" "$(on $HEAD 'scontrol show config | grep ^LaunchParameters')"
chk "会计表名带集群前缀" "rs-nyc2-hpc_job_table" "$(on $HEAD 'mysql -N -e "SHOW TABLES FROM slurm_acct_db" | grep job_table')"
chk "srun 跨 3 个 CPU 节点" "rs-nyc2-8vcpu-1 rs-nyc2-8vcpu-2 rs-nyc2-8vcpu-3" "$(on $HEAD 'srun -p cpu -N3 -n3 hostname | sort')"
chk "GPU 作业见 1 块 H100" "GPU 0: NVIDIA H100 80GB HBM3" "$(on $HEAD 'srun -p gpu --gpus=1 nvidia-smi -L | sed "s/ (UUID.*//"')"
chk "未申请 GPU 看不到卡" "No devices found." "$(on $HEAD 'srun -p gpu -N1 nvidia-smi -L')"

for n in $CPU_NAMES; do chk "$n torch" "$CPU_TORCH" "$(on $(pub $n) 'python3 -c "import torch; print(torch.__version__, torch.cuda.is_available())"')"; done
for n in $GPU_NAMES; do chk "$n torch" "$GPU_TORCH" "$(on $(pub $n) 'python3 -c "import torch; print(torch.__version__, torch.cuda.is_available())"')"; done

chk "rshue 登录 head" "rshue" "$($SSH rshue@$HEAD whoami 2>&1)"
chk "rshue 作业里有 docker 组" "1" "$($SSH rshue@$HEAD 'srun -p gpu --gpus=1 sh -c "id -nG | grep -c docker"' 2>&1)"
chk "rshue 的 NFS 目录属主" "rshue" "$($SSH rshue@$HEAD 'stat -c %U /mnt/rs-nyc2-slurm/rshue' 2>&1)"

echo; echo "PASS=$ok FAIL=$bad"; [ "$bad" -eq 0 ]
VEOF
bash "$WORK/verify-cluster.sh"
```

### 8.2 配置文件的逐字节对账 <a id="s8-2"></a>

3.5 生成的 4 个文件应与线上**完全一致**（`diff` 无输出即一致）：

```bash
cd "$WORK/conf"
for f in slurm.conf cgroup.conf; do $SSH root@$HEAD "cat /etc/slurm/$f" | diff - $f && echo "$f 一致"; done
$SSH root@$HEAD 'cat /etc/slurm/gres.conf'      | diff - gres.conf      && echo "gres.conf 一致"
$SSH root@$HEAD 'cat /etc/slurm/slurmdbd.conf'  | diff - slurmdbd.conf  && echo "slurmdbd.conf 一致"
```

[↑ 返回目录](#top)

## 9. 拆除 <a id="s9"></a>

> ⚠️ **破坏性操作，会销毁这 7 台机器及其本地盘上的数据，不可恢复。执行前必须人工确认。** 本节命令**没有**执行过。

```bash
doctl compute droplet list --tag-name $TAG --format ID,Name,PublicIPv4 --no-header    # 先看清楚会删什么
doctl compute droplet delete --tag-name $TAG                                           # 交互确认后删除 7 台
```

重建时从第 1 节重新开始；IP 会变，但本文不写死它，`env.sh` 会重新取。

[↑ 返回目录](#top)

## 复现边界与验证记录 <a id="boundary"></a>

**哪些是实际重跑过的，哪些没有**（避免把"推导"当成"已验证"）：

| 内容 | 状态 |
|---|---|
| 第 1 节创建 droplet | **未执行**（会新建机器）。已核对：`doctl compute droplet create` 用到的 9 个 flag 全部存在于 `--help`；size slug `gpu-h100x1-80gb` 存在；镜像 slug 解析结果与最初的数字 ID 一致（`ubuntu-24-04-x64` = 252242095，`gpu-h100x1-base` = 252254616） |
| 2.1、2.2、3.1、3.2、3.3、3.5（分发）、3.6、3.7、3.8、4、6 | **已对线上集群实际执行**（本次重写后）。这些步骤都是幂等的，线上状态保持不变；3.3 另在临时文件上验证了"初始只有 `127.0.1.1` 行"时的写入与二次执行 |
| 3.4 MUNGE key 分发 | **未对线上执行**（会重启各节点的 munge）。其中"跨节点验票"部分由第 8 节脚本执行，6/6 通过；分发管道的发送侧/接收侧写法按 stdin 规则修过，未实跑 |
| 3.5 配置文件生成 | 已执行；生成的 4 个文件与线上**逐字节一致**（8.2） |
| 第 8 节验收脚本 | 已对线上执行：**71 项全部 PASS**。另做了两项自检：① 把期望值改错后脚本报 17 条 FAIL、退出码 1（脚本能发现问题）；② 脚本跑完后调用方的标准输入完好（不吃 stdin） |
| 第 9 节拆除 | **未执行**。已核对 `doctl compute droplet delete --tag-name` 存在 |
| 整套流程在空白环境上从头重跑 | **没有做**。因此"从零复现"这一点只做到了：每一步的命令可执行且幂等、配置逐字节对账、有验收脚本；第 1、3.4 的写入类动作未在空白环境验证 |

**历史验证记录（2026-11-14）**：

- 7 节点包按角色装齐；chrony active；hosts 7 行内网映射
- MUNGE 跨节点验票 6/6 Success；配置文件哈希一致，gres.conf 仅 head+GPU 节点
- slurmdbd/slurmctld/slurmd 全部 active；`sinfo` 6 节点 idle
- CPU：`srun -N3` 三节点并行 OK；`srun -N2 -n4` 跨节点 4 进程 OK；`mpirun -np 4` OK；作业内 `docker run hello-world` OK
- GPU：`srun --gpus=1` 见 `CUDA_VISIBLE_DEVICES=0` + H100 80GB；作业内 docker `--gpus device=$CUDA_VISIBLE_DEVICES` 见 H100
- GPU 设备隔离双向补测：不申请 GPU 的作业 `nvidia-smi -L` → `No devices found.`；`--gpus=1` → 只看到分到的 1 块 H100
- 会计：`sacct` 作业全部落库，`AllocTRES` 显示 `DefMemPerCPU` 生效（cpu 单核 `mem=1800M`、gpu `mem=11500M`）
- PyTorch 2.15.0：CPU×3 装 `+cpu` 版、GPU×3 装 `+cu132` 版（`torch.cuda.is_available()=True`、识别 H100、CUDA matmul 通过）；Slurm 作业内 CPU/GPU 的 `import torch` 均通过
- 装 torch 的坑：`--break-system-packages` 不够，须加 `--ignore-installed typing_extensions`

**补装 slurm-client（2026-11-15）**：project1 首次运行时 sbatch 脚本在计算节点上报 `scontrol: command not found`，查明计算节点只装了 `slurmd`；已在 6 台计算节点补装 `slurm-client`（23.11.4-1.2ubuntu5），第 3.1 节装包表同步更新。验证：6 台 `which srun sbatch scontrol squeue` 均有、slurmd 仍 active；`rshue` 在计算节点上 `scontrol ping` 为 UP。第 8 节验收脚本**没有**检查这一项（未改动，原结果 71 项 PASS 不变）。

**rshue 用户创建与验证（2026-11-15）**：创建前 7 台均无该用户、`ssh rshue@head` 报 `Permission denied (publickey)`；按第 6 节创建后：7 台 `id rshue` 均为 `uid=1001(rshue) gid=1001(rshue)`；rshue 免密登录 head 成功，`sinfo`/`squeue` 正常；`srun -p cpu hostname` 落到 rs-nyc2-8vcpu-1；`srun -p gpu --gpus=1` 作业内 `id` 含 `112(docker)`、`docker ps` 正常、`nvidia-smi -L` 见 1 块 H100（`disable_send_gids` 生效）；`/mnt/rs-nyc2-slurm/rshue` 以 rshue 身份登录后创建成功。

**本次验收结果（2026-11-15，重写后）**：

- 变量：`env.sh` 由 `doctl` 动态取到的 7 个公网/内网 IP 与 0.1 节快照完全一致；
- 配置：3.5 生成的 `slurm.conf` / `cgroup.conf` / `gres.conf` / `slurmdbd.conf` 与线上逐字节一致；
- 验收：`verify-cluster.sh` **PASS=71 FAIL=0**；
- 本次重写发现并修掉的问题：① 原文档的 `scp slurm.conf` 没有说明文件从哪来，现改为 heredoc 生成；② IP、NFS 的 host/路径写死，现改为动态查询；③ 管道发送侧的 ssh 不带 `-n` 会吃掉调用方 stdin（验收脚本跑完后调用方后续命令丢失，由此发现）；④ 3.2 的 `disable systemd-timesyncd` 在 chrony 装好后会报单元不存在，已静默；⑤ pip 以 root 运行的 6 条警告，已加 `--root-user-action=ignore`；⑥ 原文档没有拆除步骤和验收脚本。

[↑ 返回目录](#top)
