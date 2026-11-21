# 自建 HPC 集群（DO nyc2：1 head + 3 CPU） <a id="top"></a>

在 DigitalOcean nyc2 区域搭一套多节点测试环境：1 个 head、3 个 CPU 计算节点，共 4 台同规格机器。集群用来测试 OpenMPI、mpi4py、PMIx、Slurm 等多个框架——Slurm 只是其中之一，不是整套环境的归属。

- **状态**：2026-11-19 创建机器；NFS、OpenMPI、mpi4py、PMIx、Slurm、PyTorch 分布式与容器形态于 2026-11-20 配置并实测，实测结果随各节标注。
- **写法**：按"可复现"标准——代码块按章节顺序执行即可得到同一套环境；踩过的坑与实测数据都写进对应章节。本文所有脚本、程序与作业输出镜像在 [basic-hpc/](basic-hpc/)（NFS 上 `/mnt/rs-nyc2-slurm/hpc/` 的仓库副本）。
- **后续**：多用户、GPU（GRES）等主题随实验追加。

| 章 | 内容 |
|---|---|
| [0 约定与变量](#s0) | 机器清单、变量、执行约定、软件清单 |
| [1 创建机器](#s1) | droplet 创建、登录与防火墙、验证 |
| [2 NFS](#s2) | DO 托管 NFS 挂载、root squash 与目录约定 |
| [3 OpenMPI](#s3) | 装包、前置三个坑、eth1 钉绑、hostfile、三个程序（hello / AllReduce / ping-pong）、运行内幕、orted、两层分工 |
| [4 mpi4py](#s4) | 系统包安装、ping-pong 与 C 版对照 |
| [5 PMIx](#s5) | wire-up 概念、集群里的 PMIx 线索、原生 PMIx 程序（C 与 Python）、ORTE 键集边界 |
| [6 Slurm](#s6) | 装包与对时、MUNGE key、配置与会计库、启动验证、Docker 与 PyTorch CPU |
| [7 Slurm 实验](#s7) | srun 裸用（不涉 MPI）、`srun --mpi=pmix`（第 5 章 A/B 兑现）、Slurm 里跑 mpirun、mpirun vs srun 仲裁对比、四种方式对比与建议 |
| [8 PyTorch 分布式](#s8) | 3 节点 AllReduce 1 GiB（gloo）；同一份代码的多种启动方式（srun 直起 / torchrun / ssh+torchrun）与记账粒度对比；`file://` 会合 |
| [9 容器形态](#s9) | 同一 AllReduce 进 docker 容器跑：镜像准备、`--network host` 与环境转发、与 host 的差异分析（cgroup 失效 / 记账 / 分发模型） |

## 0. 约定与变量 <a id="s0"></a>

| 机器 | 内网 IP | 公网 IP | 规格 | 角色 |
|---|---|---|---|---|
| rs-nyc2-hpc-0 | 10.100.0.8 | 162.243.84.193 | s-4vcpu-8gb-amd | head：登录 / 管理入口 |
| rs-nyc2-hpc-1 | 10.100.0.9 | 162.243.49.175 | s-4vcpu-8gb-amd | compute |
| rs-nyc2-hpc-2 | 10.100.0.10 | 162.243.104.15 | s-4vcpu-8gb-amd | compute |
| rs-nyc2-hpc-3 | 10.100.0.15 | 192.241.167.205 | s-4vcpu-8gb-amd | compute |

所有命令从一台"操作机"（本文是 nuc）用 root 通过公网 IP ssh 执行。先把变量定义好，后文直接引用：

```bash
HEAD=162.243.84.193
COMPUTE="162.243.49.175 162.243.104.15 192.241.167.205"
ALL="$HEAD $COMPUTE"
```

约定：

- IP 是 2026-11-19 创建时的快照，重建后会变，用 `doctl compute droplet list | grep rs-nyc2-hpc` 按名字重查再更新变量；
- 凡是 `for h in ...; do ssh ...` 的循环，ssh 必须带 `-n`——否则 ssh 会吃掉循环的标准输入，第二轮就断了；只有真的要给远端喂 stdin 的一侧（管道接收端、heredoc）不用 `-n`；
- `DIGITALOCEAN_ACCESS_TOKEN` 等凭证只放环境变量或 doctl 登录态，**不要写进仓库里的任何文件**（包括笔记、脚本）。

### 0.1 软件清单（截至 2026-11-20 实测版本）

| 软件 | 版本 | 装在哪 | 分步安装 |
|---|---|---|---|
| Ubuntu | 24.04.5（kernel 6.8.0-149-generic） | 4 台 | [1](#s1) |
| `nfs-common` | apt 当前版 | 4 台 | [2](#s2) |
| `openmpi-bin` / `libopenmpi-dev` | Open MPI **4.1.6** | 4 台 | [3.1](#s3) |
| `libpmix2t64` | PMIx **5.0.1a1**（Standard 4.2） | 4 台，装 openmpi 时作为**依赖自动带上** | 3.1 附带 |
| `libpmix-dev` / `libpmix-bin` | 5.0.1 | 4 台 | [5.2](#s5) |
| `python3-mpi4py` / `python3-numpy` | mpi4py **3.1.5** / numpy **1.26.4** | 4 台 | [4.1](#s4) |
| `python3-pmix` | 5.0.1（需补 `.pth`，见 5.5） | 4 台 | [5.5](#s5) |
| `slurm-client` / `slurmctld` / `slurmdbd` / `slurmd` | Slurm **23.11.4** | 4 台 / head / head / compute | [6.1](#s6) |
| `munge` / `chrony` | 0.5.15 / apt 当前版 | 4 台 | [6.1](#s6) |
| `mariadb-server` | 10.11.14 | head | [6.1](#s6) |
| `docker.io` | 29.1.3 | compute | [6.1](#s6) |
| torch（pip，CPU 源） | **2.15.0+cpu** | compute | [6.5](#s6) |

一次性装齐（重复实验时直接用；`libpmix2t64` 会作为依赖自动装上）：

```bash
for h in $ALL; do ssh -n root@$h 'apt-get update -qq && apt-get install -y \
  nfs-common openmpi-bin libopenmpi-dev libpmix-dev libpmix-bin \
  python3-mpi4py python3-numpy python3-pmix slurm-client chrony munge
  EGG=$(ls -d /usr/lib/python3/dist-packages/pypmix-*.egg | head -1)
  grep -qF "$EGG" /usr/lib/python3/dist-packages/pypmix.pth 2>/dev/null || echo "$EGG" > /usr/lib/python3/dist-packages/pypmix.pth'; done
ssh -n root@$HEAD 'apt-get install -y slurmctld slurmdbd mariadb-server'
for h in $COMPUTE; do ssh -n root@$h 'apt-get install -y slurmd docker.io python3-pip
  pip3 install --break-system-packages --ignore-installed --upgrade typing_extensions >/dev/null
  pip3 install --break-system-packages --index-url https://download.pytorch.org/whl/cpu torch numpy >/dev/null'; done
```

除软件包外，集群上还有这些**配置态**（按对应章节重做即可）：NFS 挂载（第 2 章 fstab）、`/etc/hosts` 主机名映射与 hpc-0 的节点间 SSH 免密（3.2）、`/etc/openmpi/openmpi-mca-params.conf` 的 eth1 钉绑（3.3）、MUNGE key 同步与 Slurm 三份配置（6.2 / 6.3）。

---

[↑ 返回目录](#top)

## 1. 创建机器 <a id="s1"></a>

4 台放同一个 VPC（内网互通），打同一个 tag 方便批量管理：

```bash
create() {   # 用法: create <name> <region> <size> <image-id>
  curl -sS -X POST "https://api.digitalocean.com/v2/droplets" \
    -H "Authorization: Bearer ${DIGITALOCEAN_ACCESS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"name\":\"$1\",\"region\":\"$2\",\"size\":\"$3\",\"image\":$4,
         \"vpc_uuid\":\"9e47a3ea-b74e-48cd-94a5-cb505cbc90b5\",
         \"ssh_keys\":[55531023],\"tags\":[\"rs-test\"]}"
}
create rs-nyc2-hpc-0 nyc2 s-4vcpu-8gb-amd 255376831   # Ubuntu 24.04
create rs-nyc2-hpc-1 nyc2 s-4vcpu-8gb-amd 255376831
create rs-nyc2-hpc-2 nyc2 s-4vcpu-8gb-amd 255376831
create rs-nyc2-hpc-3 nyc2 s-4vcpu-8gb-amd 255376831

doctl compute droplet list | grep rs-nyc2-hpc     # 等 4 台都 active，记下 IP
```

- **VPC**：`9e47a3ea-b74e-48cd-94a5-cb505cbc90b5`（nyc2，10.100.0.0/20），节点间内网互通；
- **镜像**：ID `255376831` = `ubuntu-24-04-x64` 当前的快照，ID 会随 DO 更新而变，复现时用 `doctl compute image get ubuntu-24-04-x64` 取最新；
- **SSH key**：id `55531023`（操作机公钥），创建时注入，droplet 一起来就能 `ssh root@`；4 台均 `PermitRootLogin yes`、`PasswordAuthentication no`，只能密钥登录；
- **防火墙**：`ufw` inactive；云防火墙 `rs-access-from-home` 挂在这 4 台上，入站放行 `10.0.0.0/8`（VPC 内网互访）和操作机公网 IP。⚠️ 只放行公网 IP 时节点间互访会全断（NFS 除外），原因见 3.2。

**验证（2026-11-19 实查）**：4 台 active、均可 ssh；Ubuntu 24.04.5 LTS（kernel 6.8.0-149-generic），每台 4 vCPU / 7941 MiB 内存 / 154 GB 本地盘：

```bash
for h in $ALL; do ssh -n root@$h 'echo "$(hostname): $(lsb_release -ds) $(uname -r), vcpu=$(nproc)"'; done
# rs-nyc2-hpc-0: Ubuntu 24.04.5 LTS 6.8.0-149-generic, vcpu=4   （4 台同）
```

---

[↑ 返回目录](#top)

## 2. NFS <a id="s2"></a>

用 **DO 托管 NFS**（同 VPC，无需自建 server，**不要**装 `nfs-kernel-server`），4 台只配客户端。

| 项 | 值 |
|---|---|
| 服务端（VPC 内网 IP） | 10.100.0.12 |
| Export 路径 | `/35310957/d0effffa-7098-4ee2-a498-80810845ea0a` |
| 容量 | 500 GB |
| 挂载点（4 台统一） | `/mnt/rs-nyc2-slurm` |

```bash
# 每台执行一次（幂等：fstab 已有条目则不重复写）
for h in $ALL; do ssh -n root@$h '
  apt-get update -qq && apt-get install -y nfs-common
  mkdir -p /mnt/rs-nyc2-slurm
  grep -q rs-nyc2-slurm /etc/fstab || echo "10.100.0.12:/35310957/d0effffa-7098-4ee2-a498-80810845ea0a /mnt/rs-nyc2-slurm nfs _netdev,nofail,x-systemd.automount,x-systemd.idle-timeout=600,nconnect=8,vers=4.1 0 0" >> /etc/fstab
  systemctl daemon-reload && mount -a
  ls /mnt/rs-nyc2-slurm/ >/dev/null      # 触发 automount（按需挂载，mount -a 后 df 可能还看不到）
  df -h /mnt/rs-nyc2-slurm | tail -1      # 应显示 500G
'; done
```

fstab 选项：`_netdev,nofail` 等网络就绪再挂、失败不阻塞开机；`x-systemd.automount` 按需挂载，600 秒无访问自动卸载（所以刚开机 `df` / `mount` 里可能看不到挂载，访问一下目录就出现）；`nconnect=8` 对同一挂载点开 8 条并发 TCP 连接，提高吞吐；`vers=4.1` 协议版本。

**验证（2026-11-20 实测）**：

```bash
# 跨节点读写：一台写、另一台读
ssh -n root@162.243.49.175 'echo "$(hostname) $(date)" > /mnt/rs-nyc2-slurm/test.txt'
ssh -n root@162.243.104.15 'cat /mnt/rs-nyc2-slurm/test.txt'
# rs-nyc2-hpc-1 Fri Nov 20 01:52:16 UTC 2026
```

- 4 台 `df` 均显示 500G；跨节点互写互读正常（测完删掉 test.txt）；
- 顺序写 ~184 MB/s、读 ~439 MB/s（`dd` 1 GiB 实测）；
- 重启 hpc-3 后自动挂载正常（开机后访问目录即触发挂载，`df` 恢复 500G）。

### 2.1 root squash 与目录约定

DO 托管 NFS 开了 **root squash**：root 在 NFS 上写出的文件属主是 `nobody`(65534)，且 root **无法 chown**（`Operation not permitted`，实测）。共享盘根目录是 777，正确模式是**每个用户/每套集群自建自己的顶级目录**，不要把文件直接丢根目录。盘上现有顶级目录：`rshue`（属主 1001）、`hpc/`（本集群的 hostfile、MPI 测试程序等，root 建的、属主 nobody）。

- 管理员别用 root 代建用户目录（属主会是 nobody）；root 只往 NFS 放"公共只读"内容，或干脆不放；
- 跨节点正确识别属主的前提是各节点同名用户 **UID 一致**。

> 用途：测试脚本、数据、日志都放这里，4 台看到同一份；多节点作业的程序和数据从共享盘分发（mpirun 要求各节点在相同路径看到同一个二进制），不用逐台拷贝。

---

[↑ 返回目录](#top)

## 3. OpenMPI <a id="s3"></a>

OpenMPI 在这套集群里是分布式任务的**启动与协调层**：`mpirun` 通过 ssh 把进程铺到各节点、给进程编号（rank）、建立节点间通信。后面 mpi4py、PMIx、Slurm 的测试都以它为基础。

### 3.1 装包（4 台）

```bash
for h in $ALL; do ssh -n root@$h 'apt-get update -qq && apt-get install -y openmpi-bin libopenmpi-dev'; done
```

- `openmpi-bin` 是运行时工具（`mpirun` / `mpicc`），`libopenmpi-dev` 是头文件和库（编译 MPI 程序用）；实测装出 **Open MPI 4.1.6**；
- **每个目标节点都要装**：mpirun 在远端起进程，远端必须有 MPI 运行时——ssh 只能执行远程命令，起 rank、建通信要靠远端的运行时。

### 3.2 前置三件事：hosts、防火墙、节点间 SSH

这三个都实测踩过坑，缺一个 mpirun 就挂死：

**1. `/etc/hosts`（4 台）**。DO 默认把主机名指到 `127.0.1.1`，且节点间没有 DNS。mpirun 的守护进程（orted）按**主机名**互连，全连到回环地址上，表现为 mpirun 无输出、不报错、杀不掉。修复：删掉 `127.0.1.1` 行，4 台统一把主机名指到 VPC 内网 IP：

```bash
for h in $ALL; do ssh -n root@$h 'sed -i "/^127\.0\.1\.1/d" /etc/hosts
grep -q rs-nyc2-hpc-0 /etc/hosts || cat >> /etc/hosts <<EOF
10.100.0.8  rs-nyc2-hpc-0
10.100.0.9  rs-nyc2-hpc-1
10.100.0.10 rs-nyc2-hpc-2
10.100.0.15 rs-nyc2-hpc-3
EOF
hostname -i'; done      # 每台应回自己的内网 IP
```

**2. 云防火墙**。`rs-access-from-home` 挂在这 4 台上，若只放行操作机公网 IP，**VPC 内网互访全被 DROP**：节点间 ssh / ping 都不通；NFS 却正常——连接由节点**主动发起**（出站全放行），回程属于已建立连接，不碰入站规则。所以"挂了 NFS 还能用"不能证明内网互通。现规则已放行 `tcp 任意端口 ← 10.0.0.0/8`，节点互访正常。

**3. 节点间 SSH 免密（从 hpc-0 发起）**。mpirun 靠 ssh 铺进程；公钥放进 4 台 root 的 authorized_keys，hpc-0 的 known_hosts 预填内网 IP **和主机名**（hostfile 用主机名时，mpirun 的 ssh 同样要验主机 key，漏了这步报 `Host key verification failed`）。

密钥在 **hpc-0 上生成，私钥不离开 hpc-0**；分发由操作机 nuc 中转——nuc 先从 hpc-0 读出**公钥**文本，再逐台写进各节点的 authorized_keys（中转的只是公钥，本来就不是秘密）。运行时与 nuc 无关：mpirun 在 hpc-0 上直接 ssh 各节点（走 VPC 内网 eth1），nuc 只在登录集群时当跳板。

```bash
# hpc-0 生成密钥；公钥经 nuc 中转，下发到 4 台（含自己）
PUB=$(ssh -n root@$HEAD '[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519 >/dev/null; cat ~/.ssh/id_ed25519.pub')
for h in $ALL; do ssh -n root@$h "mkdir -p ~/.ssh && chmod 700 ~/.ssh; grep -qF '$PUB' ~/.ssh/authorized_keys 2>/dev/null || echo '$PUB' >> ~/.ssh/authorized_keys"; done

# hpc-0 预填 known_hosts（IP + 主机名各一份），并验证免密
ssh -n root@$HEAD '
for n in 10.100.0.8 10.100.0.9 10.100.0.10 10.100.0.15 rs-nyc2-hpc-0 rs-nyc2-hpc-1 rs-nyc2-hpc-2 rs-nyc2-hpc-3; do
  ssh-keyscan -t ed25519 $n >> ~/.ssh/known_hosts 2>/dev/null
done
for n in rs-nyc2-hpc-0 rs-nyc2-hpc-1 rs-nyc2-hpc-2 rs-nyc2-hpc-3; do ssh -n root@$n hostname; done'
```

> **当前边界：多节点 mpirun 只能从 hpc-0 发起**。免密是单向的（hpc-0 → 其余 3 台）：ssh 私钥和 known_hosts 预填都只在 hpc-0 上，其余 3 台没有。换到 hpc-1 上发起会卡在 ssh。**单节点作业不受限**——`mpirun -np 4 ./hello` 不指定其他节点时进程全在本机，不需要 ssh，任何一台都能跑。要支持从任意节点发起，需做成全互联：每台生成密钥、公钥互相分发、known_hosts 每台预填。

### 3.3 多宿主：把 MPI 钉在 eth1（4 台）

节点有 eth0（公网）+ eth1（VPC）两张网卡。mpirun 广播自己的回连地址时**公网 IP 排第一**（`tcp://162.243.84.193,10.13.0.11,10.100.0.8:44449`），远端 orted 回连公网地址被云防火墙挡住 → mpirun 挂死。解决：MPI 只用 eth1，写进系统级配置：

```bash
for h in $ALL; do ssh -n root@$h 'f=/etc/openmpi/openmpi-mca-params.conf
[ -n "$(tail -c1 $f)" ] && echo >> $f                          # ⚠️ 该文件默认结尾无换行，先补，否则追加会拼到上一行
grep -q "^oob_tcp_if_include" $f || echo "oob_tcp_if_include = eth1" >> $f   # 运行时控制通道（mpirun↔orted）
grep -q "^btl_tcp_if_include" $f || echo "btl_tcp_if_include = eth1" >> $f'; done   # MPI 消息通道（rank↔rank）
```

> 排障时可用 `pgrep -af orted` 看 orted 命令行里的 `orte_hnp_uri`，确认回连地址用的是哪个网卡的 IP。中途被 kill 的 mpirun 会留下残留 orted，`pkill -9 orted` 清掉再重试。

### 3.4 hostfile 与跨节点验证

hostfile 放 NFS 的**集群专属子目录** `/mnt/rs-nyc2-slurm/hpc/`（不要把文件直接丢共享盘根目录——root squash 下属主是 nobody，和用户目录混在一起容易出问题），`slots=4` 对应每台 4 vCPU：

```bash
ssh -n root@$HEAD 'mkdir -p /mnt/rs-nyc2-slurm/hpc && cat > /mnt/rs-nyc2-slurm/hpc/hostfile <<EOF
rs-nyc2-hpc-0 slots=4
rs-nyc2-hpc-1 slots=4
rs-nyc2-hpc-2 slots=4
rs-nyc2-hpc-3 slots=4
EOF
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root hostname'   # root 跑 mpirun 必须带 --allow-run-as-root
```

`-np` 超过单机 slots 时的分配策略（实测）：

```bash
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 8 hostname
# 默认 by slot：填满 hpc-0 的 4 个再上 hpc-1（4+4 落两台）

mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 8 --map-by node hostname
# by node：每节点轮转铺开，8 个进程落 4 台各 2 个
```

### 3.5 第一个程序：hello

源码放 NFS、在 NFS 上编译——mpirun 要求**所有节点在相同路径**能看到同一个二进制，共享盘正好解决：

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/hello.c */
#include <mpi.h>
#include <stdio.h>
int main(int argc, char **argv) {
    char name[MPI_MAX_PROCESSOR_NAME]; int len, rank, size;
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);      // 进程编号
    MPI_Comm_size(MPI_COMM_WORLD, &size);      // 总进程数
    MPI_Get_processor_name(name, &len);       // 所在节点主机名
    printf("Hello from rank %d/%d on %s\n", rank, size, name);
    MPI_Finalize();
    return 0;
}
```

```bash
ssh -n root@$HEAD 'mpicc /mnt/rs-nyc2-slurm/hpc/mpi/hello.c -o /mnt/rs-nyc2-slurm/hpc/mpi/hello && \
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 8 --map-by node /mnt/rs-nyc2-slurm/hpc/mpi/hello'
```

> mpirun 的参数是**在发起节点（hpc-0）上解析**的，二进制写绝对路径即可，各远端节点在相同路径（NFS）执行；先 `cd` 进目录再用 `./hello` 相对路径也行，本文统一用绝对路径。

实测输出（2026-11-20，`--map-by node`，8 进程落 4 台各 2 个）：

```
Hello from rank 0/8 on rs-nyc2-hpc-0
Hello from rank 4/8 on rs-nyc2-hpc-0
Hello from rank 1/8 on rs-nyc2-hpc-1
Hello from rank 5/8 on rs-nyc2-hpc-1
Hello from rank 2/8 on rs-nyc2-hpc-2
Hello from rank 6/8 on rs-nyc2-hpc-2
Hello from rank 3/8 on rs-nyc2-hpc-3
Hello from rank 7/8 on rs-nyc2-hpc-3
```

### 3.6 第二个程序：AllReduce（真正的集合通信）

hello 只有本地查询；这个例子才真正动用 **MPI 数据面**：4 个 rank（每节点 1 个）各贡献 1 GiB 的 float 数组，`MPI_Allreduce` 求和后**每个 rank 都拿到完整的 1 GiB 结果**。

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/allreduce.c */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define NBYTES (1UL << 30)              /* 1 GiB */
#define NFLOAT (NBYTES / sizeof(float)) /* 2^28 个 float */

int main(int argc, char **argv) {
    int rank, size, bad = 0;
    float *send = malloc(NBYTES), *recv = malloc(NBYTES);
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);
    for (long i = 0; i < NFLOAT; i++) send[i] = 1.0f;   /* 每个 rank 贡献 1.0 */
    memset(recv, 0, NBYTES);
    MPI_Barrier(MPI_COMM_WORLD);                         /* 对齐起跑线 */
    double t0 = MPI_Wtime();
    MPI_Allreduce(send, recv, NFLOAT, MPI_FLOAT, MPI_SUM, MPI_COMM_WORLD);
    double dt = MPI_Wtime() - t0;
    for (long i = 0; i < NFLOAT; i++) if (recv[i] != (float)size) { bad = 1; break; }
    if (rank == 0) {
        double algbw = NBYTES / dt / 1e9;                       /* 算法带宽 */
        double busbw = 2.0 * (size - 1) / size * algbw;         /* 总线带宽 */
        printf("AllReduce SUM 1GiB float x %d ranks: %.3f s | algbw %.2f GB/s | busbw %.2f GB/s | %s\n",
               size, dt, algbw, busbw, bad ? "WRONG" : "checksum OK");
    }
    free(send); free(recv);
    MPI_Finalize();
    return 0;
}
```

```bash
mpicc /mnt/rs-nyc2-slurm/hpc/mpi/allreduce.c -o /mnt/rs-nyc2-slurm/hpc/mpi/allreduce

# 跨节点：4 rank，每节点 1 个
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 4 --map-by node \
  /mnt/rs-nyc2-slurm/hpc/mpi/allreduce
# 对照：节点内 2 rank（为什么不是 4 个，见下方 OOM 说明）
mpirun --allow-run-as-root -np 2 /mnt/rs-nyc2-slurm/hpc/mpi/allreduce
```

实测（2026-11-20，跨节点复跑两次一致）：

```
AllReduce SUM 1GiB float x 4 ranks: 10.595 s | algbw 0.10 GB/s | busbw 0.15 GB/s | checksum OK   # 跨节点
AllReduce SUM 1GiB float x 2 ranks:  0.646 s | algbw 1.66 GB/s | busbw 1.66 GB/s | checksum OK   # 节点内
```

怎么读这些数：

- **checksum OK**：每个元素都是 4 个 1.0f 之和 = 4.0，结果正确；
- **algbw / busbw**：algbw = 数据量 ÷ 时间（单 rank 视角）；busbw = `2(p-1)/p × algbw`（NCCL 约定的总线带宽，反映每根网线上的实际流量）。和**网络带宽**对比要用 busbw：0.15 GB/s ≈ 1.2 Gbps——瓶颈就是 VPC 内网，MPI 库和 CPU 都远没到极限；
- **节点内快 10 倍**：同节点 rank 走共享内存通道（不走 eth1），0.65 s 完成；
- ⚠️ **OOM 教训（实测）**：每个 rank 要 send + recv **两份 buffer**（2 GiB）。节点内跑 4 rank = 8 GiB > 本机 7.9 GiB，直接被 OOM killer 杀掉（`exited on signal 9 (Killed)`）——跨节点没问题则是因为每节点只住 1 个 rank。设计大 buffer 测试时先算 `2 × buffer × 每节点 rank 数`。

> 用哪个集合算法（ring / tree 等）由 MPI 库按消息大小和 rank 数自选（大消息通常 ring），本文不深究、未验证。

### 3.7 第三个程序：点对点 Send / Recv（ping-pong）

AllReduce 是"拼好的"集合操作；它脚下踩的是**点对点消息**。这个例子把点对点拆开看：2 个节点，rank 0 发 1 GiB 给 rank 1（去程），rank 1 校验后**原样打回**（回程），rank 0 再校验——一个来回（ping-pong）：

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/pingpong.c */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>

#define NBYTES (1UL << 30)              /* 1 GiB */
#define NFLOAT (NBYTES / sizeof(float)) /* 2^28 个 float */

int main(int argc, char **argv) {
    int rank, bad = 0, bad_remote = 0;
    float *buf = malloc(NBYTES);
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    for (long i = 0; i < NFLOAT; i++) buf[i] = 7.0f;   /* 任意约定值 */

    MPI_Barrier(MPI_COMM_WORLD);      /* 对齐起跑线 */
    double t0 = MPI_Wtime();
    if (rank == 0) {
        MPI_Send(buf, NFLOAT, MPI_FLOAT, 1, 42, MPI_COMM_WORLD);                     /* 0 → 1：发 1 GiB */
        MPI_Recv(buf, NFLOAT, MPI_FLOAT, 1, 43, MPI_COMM_WORLD, MPI_STATUS_IGNORE);  /* 收回 */
        for (long i = 0; i < NFLOAT; i++) if (buf[i] != 7.0f) { bad = 1; break; }     /* 校验回程 */
        MPI_Recv(&bad_remote, 1, MPI_INT, 1, 44, MPI_COMM_WORLD, MPI_STATUS_IGNORE); /* 对端校验结果 */
    } else {
        MPI_Recv(buf, NFLOAT, MPI_FLOAT, 0, 42, MPI_COMM_WORLD, MPI_STATUS_IGNORE);  /* 收 1 GiB */
        for (long i = 0; i < NFLOAT; i++) if (buf[i] != 7.0f) { bad = 1; break; }    /* 校验去程 */
        MPI_Send(buf, NFLOAT, MPI_FLOAT, 0, 43, MPI_COMM_WORLD);                    /* 原样打回 */
        MPI_Send(&bad, 1, MPI_INT, 0, 44, MPI_COMM_WORLD);                           /* 汇报校验 */
    }
    double dt = MPI_Wtime() - t0;
    if (rank == 0)
        printf("ping-pong 1GiB x 2 (2 ranks): %.3f s | 单向带宽 %.2f GB/s | %s\n",
               dt, 2.0 * NBYTES / dt / 1e9, (bad || bad_remote) ? "WRONG" : "checksum OK");
    free(buf);
    MPI_Finalize();
    return 0;
}
```

```bash
mpicc /mnt/rs-nyc2-slurm/hpc/mpi/pingpong.c -o /mnt/rs-nyc2-slurm/hpc/mpi/pingpong
# -np 2 --map-by node：各取 hostfile 前两个节点各 1 个 rank，正好 2 节点
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 2 --map-by node \
  /mnt/rs-nyc2-slurm/hpc/mpi/pingpong
```

实测（2026-11-20，跑两次一致）：

```
ping-pong 1GiB x 2 (2 ranks): 9.585 s | 单向带宽 0.22 GB/s | checksum OK
ping-pong 1GiB x 2 (2 ranks): 9.535 s | 单向带宽 0.23 GB/s | checksum OK
```

要点：

- **消息配对**：`MPI_Recv` 靠 `(来源, tag, 通信域)` 三元组匹配消息（42 = 数据去程、43 = 数据回程、44 = 校验结果），收发两侧约定一致才能配上；`MPI_STATUS_IGNORE` 表示不关心返回状态（来源、实际字节数等）；
- **大消息的阻塞 Send 是"约会"（rendezvous）语义**：发送方等接收方贴出匹配的 Recv 才真正搬数据——所以两侧先 `MPI_Barrier` 对齐，计时才有意义（📖 通用行为，未单独验证）；
- **带宽读数**：往返搬 2×1 GiB，单向带宽 = `2×NBYTES/dt` ≈ 0.22 GB/s（≈1.8 Gbps），略高于 AllReduce 的 busbw 0.15 GB/s——单流点对点是这条内网上限的更直接度量，AllReduce 的 ring 在其上还要叠加多段转发；
- ⚠️ 初学易错（实测踩过）：`MPI_Send` 有 **6 个参数**（最后一个是通信域 `MPI_COMM_WORLD`，别漏），`MPI_Recv` 有 **7 个**（还多一个出参 status）——漏了编译器直接报 `too few arguments`。

### 3.8 运行之后发生了什么

3.5 那条 `mpirun --hostfile ... -np 8 --map-by node .../hello` 从回车到退出，内部大致分六步：

1. **解析与分配**：hpc-0 上的 mpirun 读 hostfile（4 节点 × slots=4 = 16 槽），要起 8 个进程；`--map-by node` 决定铺法——按节点轮转：rank 0/4 → hpc-0、1/5 → hpc-1、2/6 → hpc-2、3/7 → hpc-3（对照 3.5 实测输出）；
2. **铺守护进程**：mpirun 对 hostfile 里的每个节点发起 `ssh root@rs-nyc2-hpc-N orted ...`，在远端起 ORTE 守护进程 orted——一个节点一个，命令行里带着集群拓扑（`orte_node_regex`）、mpirun 的回连地址（`orte_hnp_uri`，被 `oob_tcp_if_include` 钉在 eth1）。发起节点例外：mpirun 自己兼任（主控角色，HNP），本地进程不另起 orted。新节点也可由已连上的 orted 代为拉起（`--tree-spawn`，树形展开）；
3. **orted 回连**：各节点 orted 沿 eth1 连回 mpirun，形成控制树；
4. **fork 应用进程**：mpirun 下发指令，各节点的 orted fork 并 exec 二进制——路径是 NFS 绝对路径，每台都在相同位置看到同一个文件；应用进程通过**本地管道**（不走网络）与所在节点的 orted 通信；
5. **MPI_Init**：每个进程从 orted 拿到自己的 rank、size、所在节点，进程间经 btl 通道（tcp，被 `btl_tcp_if_include` 钉在 eth1）建立数据连接，`MPI_COMM_WORLD` 组建完成；hello 里 `MPI_Comm_rank` / `MPI_Get_processor_name` 读的就是这些。这一步的**底层是 PMIx**：MPI 库在 `MPI_Init` 内部经自己的 PMIx client 连 orted 的 PMIx server 拿到这些信息（完整调用链见 5.2）；
6. **输出回传与收尾**：各 rank 的 stdout 不直接连终端，而是 rank → 本地 orted → mpirun → 你的终端（I/O 转发，所以远端进程的 printf 能按序出现在发起处）；`MPI_Finalize` 后进程退出，orted 清理并退出，mpirun 关掉 ssh 会话、返回退出码。

> ssh 只负责**把 orted 放到节点上**这一下；之后 orted 与 mpirun、进程与进程的通信都走 eth1 上的 TCP 直连，不再经过 ssh。这也是为什么 3.2 的防火墙与 hosts、3.3 的 eth1 钉绑，缺一不可。

### 3.9 orted 是什么

**orted = OpenMPI 的节点守护进程**（ORTE = Open Run-Time Environment，OpenMPI 4.x 的运行时层；OpenMPI 5 起被 PRRTE / prted 取代），即 mpirun 派驻在每个节点的"本地代理"。创建与生命周期见 3.8 第 2 步：**动态创建、跟作业走**——启动那一刻由 ssh 拉起（或 mpirun 兼任）、作业结束退出；唯一的静态部分是二进制本身（无常驻服务、不监听端口）。mpirun 被强杀后留下的残留 orted 要 `pkill -9 orted` 清理。

职责与边界：

- **控制面 + I/O**：在本地 fork/exec 应用进程并注入 rank/size 等环境（`-mca ess env`）；收集本地 rank 的 stdout/stderr 发回 mpirun（远端 printf 能出现在终端的原因）；监控本地进程、上报退出码、传递信号；连回 mpirun 形成控制树并中转消息；
- **rank 之间的数据不经过它**：集合通信、点对点消息由进程直走 btl 通道（eth1）。orted 是控制通道——这也是 `oob_tcp_if_include`（mpirun↔orted）和 `btl_tcp_if_include`（rank↔rank）要分别设的原因；
- `pgrep -af orted` 看到的命令行就是它的"身份信息"：`ess_base_jobid`（作业号）、`ess_base_vpid`（第几个守护进程）、`orte_node_regex`（全部节点拓扑）、`orte_hnp_uri`（回连 mpirun 的地址）；
- 对照第 6 章的 slurmd：那是**常驻的 systemd 服务**（开机自启、监听端口），srun 铺进程不需要 ssh。

### 3.10 两层分工：协调 vs 通信

mpirun 路线覆盖的只是下面两层中的第一层，别混为一谈：

| 层 | 谁在做 | 内容 |
|---|---|---|
| **启动与协调**（控制面） | mpirun → orted | fork 进程、分配 rank/size、注入环境、转发 I/O、管进程生死 |
| **MPI 通信**（数据面） | rank 进程**内部**的 MPI 库 | 点对点消息（btl/eth1），以及在它之上拼出来的集合通信算法（ring、tree 等） |

- **集合通信不是 mpirun/orted 提供的**：Allreduce、Bcast 等由各 rank 进程内的 MPI 库在 rank↔rank 通道上自行执行算法，mpirun 不参与数据面——作业跑起来后它只负责收输出、等退出；
- 严格说 hello 例子里**没有**集合通信：`MPI_Comm_rank` / `MPI_Comm_size` / `MPI_Get_processor_name` 都是本地查询，不产生跨进程消息。它的全流程 = 协调 + I/O 转发 + 收尾；
- 本集群测的集合通信（含后面 mpi4py 的）都走这条 **MPI 数据面**；GPU 通信库（RCCL/NCCL 等）不在本文范围。

---

[↑ 返回目录](#top)

## 4. mpi4py <a id="s4"></a>

mpi4py 是 MPI 标准的 Python 绑定，**底层就是第 3 章装的 OpenMPI**——同一个 `mpirun`、同一套 hostfile、同一份 eth1 的 mca 配置，直接可用。用系统 Python（apt 包装，不建虚拟环境）。

### 4.1 装包（4 台）

```bash
for h in $ALL; do ssh -n root@$h 'apt-get update -qq && apt-get install -y python3-mpi4py python3-numpy'; done
```

- ⚠️ 实测坑：`python3-mpi4py` 对 `python3-numpy` 只是 **Recommends** 不会自动装，只装前者 import numpy 直接报 `No module named 'numpy'`——两个一起装；
- 导入写法是 `from mpi4py import MPI`（`import mpi4py` 不会自动带出 `MPI` 子模块）；
- 实测版本（4 台一致）：mpi4py **3.1.5**、numpy **1.26.4**、OpenMPI **4.1.6**（绑定的是 apt 源同一个 OpenMPI）。

### 4.2 ping-pong（与 C 版对照）

`/mnt/rs-nyc2-slurm/hpc/mpi/pingpong.py`，逻辑与 3.7 的 `pingpong.c` 逐行对应：

```python
#!/usr/bin/env python3
"""mpi4py 版 ping-pong：与 pingpong.c 等价，2 节点各 1 rank，1 GiB 往返"""
import numpy as np
from mpi4py import MPI

NBYTES = 1 << 30                       # 1 GiB
NFLOAT = NBYTES // 4                   # 2^28 个 float32

comm = MPI.COMM_WORLD
rank = comm.Get_rank()

buf = np.full(NFLOAT, 7.0, dtype=np.float32)   # 任意约定值

comm.Barrier()                          # 对齐起跑线
t0 = MPI.Wtime()
if rank == 0:
    comm.Send(buf, dest=1, tag=42)                      # 0 → 1：发 1 GiB（大写 Send：直接搬 buffer）
    comm.Recv(buf, source=1, tag=43)                    # 收回
    bad = bool(np.any(buf != 7.0))                      # 校验回程
    bad_remote = comm.recv(source=1, tag=44)            # 对端校验结果（小写 recv：走 pickle）
elif rank == 1:
    comm.Recv(buf, source=0, tag=42)                    # 收 1 GiB
    bad = bool(np.any(buf != 7.0))                      # 校验去程
    comm.Send(buf, dest=0, tag=43)                      # 原样打回
    comm.send(bad, dest=0, tag=44)                      # 汇报校验（小写 send：一个 Python 对象）
dt = MPI.Wtime() - t0
if rank == 0:
    bw = 2 * NBYTES / dt / 1e9
    print(f"ping-pong 1GiB x 2 (2 ranks): {dt:.3f} s | 单向带宽 {bw:.2f} GB/s | "
          + ("checksum OK" if not (bad or bad_remote) else "WRONG"))
```

```bash
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 2 --map-by node \
  python3 /mnt/rs-nyc2-slurm/hpc/mpi/pingpong.py
```

实测（2026-11-20，跑两次一致）：

```
ping-pong 1GiB x 2 (2 ranks): 9.069 s | 单向带宽 0.24 GB/s | checksum OK
ping-pong 1GiB x 2 (2 ranks): 9.066 s | 单向带宽 0.24 GB/s | checksum OK
```

要点：

- **大小写是两套 API**：`comm.Send/Recv`（大写）走 buffer 协议，numpy 数组的字节直接进 MPI，**零序列化**——大数据量必须用这套；`comm.send/recv`（小写）把任意 Python 对象 pickle 后再传，方便但慢，只适合小控制消息（例子里 tag 44 的校验标志）。大消息误用小写版会把 1 GiB pickle 一遍；
- **性能与 C 版同量级**：0.24 GB/s vs C 版 0.22 GB/s——单条大消息的场景里 Python 的解释器开销摊薄后可忽略，瓶颈仍是网络；
- 其余概念与 C 版一一对应：`(source, tag, comm)` 配对、Barrier 对齐、`MPI.Wtime()` 计时。

---

[↑ 返回目录](#top)

## 5. PMIx <a id="s5"></a>

### 5.1 概念：wire-up 问题，以及 PMIx 是什么

**wire-up 问题**。3.5 的 hello 里，每个进程都能说出自己是 rank 几、总共几个进程——但想想这些信息从哪来：进程是 4 台机器上被 ssh 铺出来的，谁负责告诉每个进程"你是 2 号、一共 8 个、别人在哪"？这就是 **wire-up**（接线）：把编号、规模、对端信息在启动时分发下去，让进程们能互相找到。更进一步的 wire-up 还要交换对端地址（rank 间 btl 通道的接法，3.8 第 5 步）。

**为什么需要 PMIx**。先分清两件事：mpirun/orted 做的是**进程管理**（铺进程、绑核、盯生死、报退出码），不做**资源管理**。`-np` 只是进程数；hostfile 的 `slots` 确实是资源信息，但在 mpirun 手里只做**摆放算术**：`--map-by` 按槽铺进程、`-np` 超过 slots 总量时拒绝启动（`--oversubscribe` 除外）。它是手写的容量描述——不查实况（slots=8 写在 4 vCPU 机器上发现不了）、不记账（另一个 mpirun 正占着这些槽，这个 mpirun 不知道）、不强制（没有 cgroup，超卖等 OOM killer 收场）；节点 down 了也不迁作业。**资源管理的标志不是配置里有没有资源数字，而是有没有唯一的、记账的、强制的分配器**——那正是 RM 的位置。没有 RM 的代价，本集群全付过：

- 进程靠 ssh 铺——免密、known_hosts、防火墙放行、回连地址（第 3 章前置三件事的根源都是这一条），**作业进程需要集群登录凭证才能跑起来**；
- 资源无人仲裁——两个 mpirun 互不知晓，没有记账、限额、排队，`-np 4` 直接把 8 GB 节点打成 OOM（3.6 实测）；也没有 cgroup 隔离，超卖了只能等 OOM killer 动手；
- 每套 MPI 自带私有启动器（OpenMPI 的 ORTE、MPICH 的 Hydra……），每个 RM 要逐个适配，N×M 份胶水；PMIx 把"拿编号、交换 wire-up 信息"标准化后变 **N+M**——RM 实现一次 server，所有会说 PMIx 的库直接插；
- ORTE 是私有实现，标准键集不全（5.4 实测 `PMIX_JOB_SIZE` 缺失），OpenMPI 5 已将其换成 PRRTE。

PMIx 本身只解决"集成标准"这一条，但它是关键一条：**RM（Slurm）当 server、MPI 库当 client** 的分工由此成立，RM 的四个职能——分配、仲裁、隔离（cgroup 限额）、作业生命周期——才有人扛。

**PMIx**（Process Management Interface for Exascale）就是干这个的标准 API + 参考实现，把三方接在一起：

| 角色 | 是谁 | 干什么 |
|---|---|---|
| **client** | 进程里的通信库（MPI 库、mpi4py，或任何程序自己） | 调 `PMIx_Init` 连上 server，查 / 存键值 |
| **server** | 启动器 / 资源管理器（本章：orted；下一章：Slurm 的 `mpi_pmix` 插件） | 铺进程时注入联系方式（环境变量），托管键值存储，协调 Fence |
| **tool** | 调试器、监控等 | 第三方观察 / 控制作业 |

PMIx 自己只是**标准 + 参考实现（libpmix 库）**，不"运行"任何东西；一套活的环境由两侧集成拼成：**server 侧**（负责铺进程的那个东西）和 **client 侧**（进程内会说 PMIx 的库）。两个精确化：server 不必是完整 RM——只要能铺进程就行，orted 就是反例（没有任何 RM 职能的启动器，照样当了 server，只是标准键集不全，见 5.4）；client 也不限于 MPI 库——任何程序都能直接 `PMIx_Init`（5.3 的 pmix_hello 没链接 MPI）。所谓 N+M 由此落地：每个启动器写**一次** server 集成，每个库写**一次** client 集成，两边就都通了。

核心原语（正好对应 5.3 实验代码的顺序）：

- `PMIx_Init` —— 连上本节点的 server，拿到自己的 namespace（作业）和 rank；
- `PMIx_Get` 标准键 —— 向 server 要 `PMIX_JOB_SIZE`（作业进程数）、`PMIX_HOSTNAME`（所在主机）等，**这些不用用户传，server 铺进程时就知道**；
- `PMIx_Put` + `PMIx_Commit` —— 把自己的键值写进作业级 KVS（键值存储，namespace + rank 定位）；
- `PMIx_Fence` —— 全员栅栏 + 数据交换：所有人到齐、提交的数据互相可见；
- `PMIx_Get` 对端键 —— 取其他 rank 提交的数据；
- `PMIx_Finalize` —— 退出。

两条边界，别混：

- **PMIx 是控制面的启动接线，不是数据通道**：它搬的是小键值（编号、地址、环境），集合通信的大块数据仍走 3.10 的 MPI 数据面；
- **PMIx ≠ PMPI**（后者是 MPI 性能分析接口）≠ PMI/PMI2（两个旧标准，Slurm 生态里 `--mpi=pmi2` 就是老接口；PMIx 是它们的继任者）。

版本规则一句话：**client 版本不能比 server 新**（本集群 client、server 同为 5.0.1，无此问题）。OMPI 5.x 把运行时换成了 PRRTE + 独立 PMIx，结构不同，本文是 4.1.x 的 ORTE 结构。

### 5.2 观察：这套集群里 PMIx 已经在哪

**1. OpenMPI 本来就链着系统 libpmix**。Ubuntu 的 OMPI 构建时带 `--with-pmix=/usr/lib/x86_64-linux-gnu/pmix2`——用**外部系统库**，通过 `ext3x` 组件加载（`ompi_info` 可见 `MCA pmix: flux / isolated / ext3x`；`libpmix2t64` 是装 `openmpi-bin` 时作为依赖自动带上的）。而 ORTE 自己内置 PMIx **server**（源码树里有 `orte/orted/pmix/`）。

**orted 的 PMIx 能力是"够用就好"的部分实现**，实测支持面：环境注入（`PMIX_RANK` / `PMIX_NAMESPACE` / `PMIX_SERVER_URI*`）、client 连接（Init）、标准键查询（`UNIV_SIZE` / `HOSTNAME`）、`Put`/`Commit`/`Fence`、KVS `Get` 全环（5.3）——OMPI 自家的 MPI 客户端只需要"拿编号 + 交换 btl 地址"这点功能，够用；但**标准键集不全**（`PMIX_JOB_SIZE` 等 NOT_FOUND，见 5.4）。一个佐证：orted 命令行 `-mca pmix "^s1,s2,cray,isolated"` 里的排除清单——s1/s2 是 **PMI1/PMI2 兼容组件**（老接线标准）、cray 是 Cray 系统适配。ORTE 的 pmix 框架同时装着**新旧两代接线标准**的适配组件，按环境挑用：它是"启动器需要的最小接线工具箱"，不是完整的 PMIx 实现。

**2. 版本**（2026-11-20 实查）：

```
$ dpkg-query -W libpmix2t64        # 系统库
5.0.1-4.1build1
$ pmix_info | head -4               # libpmix-bin 的工具
                 Package: PMIx username@hostname Distribution
                    PMIX: 5.0.1a1
           PMIX Standard: 4.2
```

**3. mpirun 给每个应用进程注入的 PMIx 环境变量**（`mpirun --allow-run-as-root -np 2 env | grep ^PMI`，实测）：

```
PMIX_SERVER_URI2=1061093376.0;tcp4://127.0.0.1:47549   # server 的联系地址
PMIX_SERVER_URI21=...  PMIX_SERVER_URI3=...  PMIX_SERVER_URI31=...  PMIX_SERVER_URI4=...
PMIX_NAMESPACE=1061093377                              # 作业的 namespace
PMIX_RANK=0                                             # 本进程的 rank（每进程不同）
PMIX_VERSION=5.0.1a1
PMIX_GDS_MODULE=shmem,hash                             # 数据存储方式（共享内存 + 哈希）
PMIX_HOSTNAME / PMIX_SECURITY_MODE / PMIX_SYSTEM_TMPDIR ...
```

注意两点：

- server 一次广播了 **v2.1 / v3 / v4 多种协议版本的 URI**（`URI2/21/3/31/4/41`）——兼容不同版本的 client 来连；
- 这套环境变量就是**身份的注入通道**，机制分两步：**注入（fork 前）**——orted / mpirun 把身份写进应用进程环境（`PMIX_RANK`、`PMIX_NAMESPACE`、`PMIX_SERVER_URI*`；MPI 程序环境里还并存 OMPI 老风格变量 `OMPI_COMM_WORLD_RANK`、`OMPI_MCA_orte_*`，OMPI 4.1 正处在"ORTE 私有机制 → PMIx"的过渡带上）；**读取（进程内）**——原生 PMIx 客户端（5.3 的 pmix_hello）自己调 `PMIx_Init`，rank 第一手来自环境变量，更丰富的信息（`UNIV_SIZE`、`HOSTNAME`、对端 KVS）走 PMIx 协议查询；MPI 程序则由 **MPI 库在 `MPI_Init` 内部代劳**（OMPI 经 ext3x 组件做同样的事），再把结果包装成 `MPI_Comm_rank` 递给应用。MPI 程序的完整调用链——client 精确说是 **MPI 库**，mpi4py 只是触发者（纯绑定层，无运行时）：

  ```
  python3 → mpi4py → 第一次碰 MPI.COMM_WORLD 触发 MPI_Init（libmpi，OpenMPI）
          → OPAL 运行时 → pmix 框架选 ext3x 组件 → PMIx_Init → 连本地 server（orted/HNP）
  ```

  每步都有实证：verbose 能看到 `MPI_Init` 期间的 `PMIx_client put` / `fencenb`，连接走 `PMIX_SERVER_URI`（127.0.0.1）。由此，5.5 的程序里一个进程先后有**两个 PMIx client 上下文**——pyclient（显式）和 MPI 库的（`MPI_Init` 时隐式）——共用同一个 libpmix、连同一个 server，init 引用计数所以不冲突。注意：**"MPI_Init 内部当 PMIx client"是 OMPI 的实现选择，不是 MPI 标准的要求**（OMPI 4.x 经 ORTE/ext3x，OMPI 5 换 PRRTE 后仍走 PMIx，MPICH 系走自己的路径）。

```bash
for h in $ALL; do ssh -n root@$h 'apt-get install -y libpmix-dev libpmix-bin >/dev/null'; done   # 头文件 + pmix_info/pps 等工具
```

### 5.3 实验：原生 PMIx 程序（不经过 MPI）

写一个**只调 PMIx API** 的程序：Init → Get 标准键 → Put/Commit → Fence → 取下一个 rank 的数据。它不链接 MPI，专门验证上面这套机制：

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello.c */
#include <pmix.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* 原生 PMIx 程序：不用 MPI，直接走 PMIx API 拿编号、交换数据。
   进程总数优先取标准键 PMIX_JOB_SIZE；ORTE server 不提供它（5.4 实测），
   退回 argv[1]。到 Slurm 下重跑同一二进制，看标准键是否可用（A/B）。 */
int main(int argc, char **argv) {
    pmix_proc_t myproc, peer;
    pmix_value_t value, *val = NULL;
    pmix_status_t rc;
    char msg[160];
    const char *src = "";
    int npeers = 0;

    rc = PMIx_Init(&myproc, NULL, 0);               /* 连上本节点的 PMIx server */
    if (rc != PMIX_SUCCESS) {
        fprintf(stderr, "PMIx_Init failed: %s\n", PMIx_Error_string(rc));
        return 1;
    }

    if (PMIx_Get(&myproc, PMIX_JOB_SIZE, NULL, 0, &val) == PMIX_SUCCESS) {
        npeers = val->data.uint32; PMIX_VALUE_RELEASE(val); src = "PMIX_JOB_SIZE";
    } else if (argc > 1) {
        npeers = atoi(argv[1]); src = "argv[1]";
    }
    if (npeers <= 0) { fprintf(stderr, "拿不到进程总数，用法: %s <nprocs>\n", argv[0]); return 1; }

    rc = PMIx_Get(&myproc, PMIX_HOSTNAME, NULL, 0, &val);
    if (rc == PMIX_SUCCESS) {
        snprintf(msg, sizeof(msg), "hello from rank %d on %s", myproc.rank, val->data.string);
        PMIX_VALUE_RELEASE(val);
    } else {
        snprintf(msg, sizeof(msg), "hello from rank %d", myproc.rank);
    }
    printf("%s (job size %d from %s)\n", msg, npeers, src);

    /* Put 自己的数据 → Commit → Fence（全员栅栏 + 数据交换） */
    value.type = PMIX_STRING;
    value.data.string = msg;
    PMIx_Put(PMIX_GLOBAL, "greeting", &value);      /* 写进作业级 KVS */
    PMIx_Commit();
    rc = PMIx_Fence(NULL, 0, NULL, 0);
    if (rc != PMIX_SUCCESS) {
        fprintf(stderr, "rank %d fence failed: %s\n", myproc.rank, PMIx_Error_string(rc));
        return 1;
    }

    /* 取"下一个 rank"放的 greeting，连成一个环 */
    peer = myproc;
    peer.rank = (myproc.rank + 1) % npeers;
    rc = PMIx_Get(&peer, "greeting", NULL, 0, &val);
    if (rc == PMIX_SUCCESS)
        printf("rank %d got: %s\n", myproc.rank, val->data.string);
    else
        printf("rank %d: get peer failed: %s\n", myproc.rank, PMIx_Error_string(rc));

    PMIx_Finalize(NULL, 0);
    return 0;
}
```

编译注意：Debian 把 libpmix 放在版本化目录里，**头文件不在标准路径**（实测坑：直接 `#include <pmix.h>` 报 `No such file or directory`）：

```bash
gcc -I/usr/lib/x86_64-linux-gnu/pmix2/include \
    /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello.c -o /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello -lpmix
```

三种跑法（2026-11-20 实测）：

```bash
# 1) 脱离 mpirun 单独跑：没有 server，预期失败 —— PMIx client 必须有 server
$ /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello
PMIx_Init failed: PMIX_ERR_UNREACH

# 2) 单节点 2 进程（进程数用 argv 传入，原因见 5.4）
$ mpirun --allow-run-as-root -np 2 /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello 2
hello from rank 0 on rs-nyc2-hpc-0 (job size 2 from argv[1])
hello from rank 1 on rs-nyc2-hpc-0 (job size 2 from argv[1])
rank 0 got: hello from rank 1 on rs-nyc2-hpc-0
rank 1 got: hello from rank 0 on rs-nyc2-hpc-0

# 3) 跨节点 4 进程（每节点 1 个），环 0→1→2→3→0 全部成功
$ mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 4 --map-by node \
    /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello 4
hello from rank 0 on rs-nyc2-hpc-0 (job size 4 from argv[1])
hello from rank 1 on rs-nyc2-hpc-1 (job size 4 from argv[1])
hello from rank 2 on rs-nyc2-hpc-2 (job size 4 from argv[1])
hello from rank 3 on rs-nyc2-hpc-3 (job size 4 from argv[1])
rank 0 got: hello from rank 1 on rs-nyc2-hpc-1
rank 1 got: hello from rank 2 on rs-nyc2-hpc-2
rank 2 got: hello from rank 3 on rs-nyc2-hpc-3
rank 3 got: hello from rank 0 on rs-nyc2-hpc-0
```

**全部按预期工作**：`PMIx_Init` 连上 server 拿到 namespace/rank；`PMIX_HOSTNAME` 的 Get 成功——**编号分发本身就是 PMIx 干的**，3.5 的 hello 能拿到 rank/size，脚下就是这套调用；Put/Commit/Fence 正常，rank 环上的 Get 全部成功——ORTE 的 server 对第三方原生客户端的 **KVS 全环语义可用**（进程总数的取法有个键语义坑，见 5.4）。

本实验的 server / client 对照：

| 角色 | 是谁 |
|---|---|
| **client** | 每个 pmix_hello 进程——链系统 libpmix、自己调 `PMIx_Init`，不经 MPI 库 |
| **server（发起节点）** | mpirun 自己（HNP）——本地进程不另起 orted；`PMIX_SERVER_URI4=...tcp4://127.0.0.1:47549` 的监听者就是它 |
| **server（远端节点）** | 3.8 第 2 步"作业启动那一刻经 ssh 拉起"的 orted |

注意 `PMIX_SERVER_URI` 是**本机回环地址**：每个 server 只服务自己节点上的进程，client 永远连 localhost；节点间的 KVS 汇聚（Fence）由 server 之间走 oob（eth1）完成。到 Slurm 章节重跑同一个二进制时：**client 不变，server 换成 `mpi_pmix` 插件**——正好做 A/B 对照。

### 5.4 边界：ORTE 的键集

两个实测事实（探针 `/mnt/rs-nyc2-slurm/hpc/mpi/pmix_keys.c`，源码附后）：

```
$ mpirun --allow-run-as-root -np 2 /mnt/rs-nyc2-slurm/hpc/mpi/pmix_keys
pmix.job.size      -> PMIX_ERR_NOT_FOUND
pmix.univ.size     = 4                    # ← -np 2 单节点，却是 4 = 该节点槽数
pmix.local.size    -> PMIX_ERR_NOT_FOUND
pmix.max.size      -> PMIX_ERR_NOT_FOUND
pmix.job.napps     -> PMIX_ERR_NOT_FOUND
pmix.lpeers        -> PMIX_ERR_NOT_FOUND

$ mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 4 --map-by node \
    /mnt/rs-nyc2-slurm/hpc/mpi/pmix_keys
pmix.univ.size     = 16                   # 4 节点 × 4 槽
```

- **`PMIX_UNIV_SIZE` = 分配的总槽位数**（单节点 4、跨 4 节点 16），不是本作业进程数——别拿它当进程数用；
- **ORTE 不提供 `PMIX_JOB_SIZE`**（取进程数的标准键）：OMPI 自家进程拿进程数走 ORTE 私有环境变量 `OMPI_MCA_orte_ess_num_procs`（5.2），不经 PMIx。所以 5.3 的程序用 `argv[1]` 兜底、`PMIX_JOB_SIZE` 优先。

除此之外，ORTE 对第三方客户端的 Put/Commit/Fence/Get 全环实测可用（5.3）。

> 去向：Slurm 章节用 `srun --mpi=pmix` 重跑 pmix_hello 和 pmix_keys——server 换成 `mpi_pmix` 插件（链系统 libpmix，同为 5.0.1），看它是否提供 `PMIX_JOB_SIZE`：若是，同一二进制的输出会自动从 `from argv[1]` 变成 `from PMIX_JOB_SIZE`。这也是 PMIx 的主业场景：**RM（Slurm）当 server，MPI 程序当 client**，取代 ssh 铺进程 + 环境变量接线的整套 ORTE 机制。

pmix_keys.c（探针源码）：

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/pmix_keys.c */
#include <pmix.h>
#include <stdio.h>

int main(void) {
    pmix_proc_t myproc;
    pmix_value_t *val = NULL;
    PMIx_Init(&myproc, NULL, 0);
    if (myproc.rank == 0) {
        const char *keys[] = {PMIX_JOB_SIZE, PMIX_UNIV_SIZE, PMIX_LOCAL_SIZE,
                              PMIX_MAX_PROCS, PMIX_JOB_NUM_APPS, PMIX_LOCAL_PEERS};
        for (unsigned i = 0; i < sizeof(keys)/sizeof(*keys); i++) {
            pmix_status_t rc = PMIx_Get(&myproc, keys[i], NULL, 0, &val);
            if (rc == PMIX_SUCCESS)
                { printf("%-18s = %u\n", keys[i], val->data.uint32); PMIX_VALUE_RELEASE(val); }
            else printf("%-18s -> %s\n", keys[i], PMIx_Error_string(rc));
        }
    }
    PMIx_Finalize(NULL, 0);
    return 0;
}
```

另注：`libpmix-bin` 提供的 `pmix_info` / `pps` / `plookup` 等工具是观察 PMIx 生态的现成入口；Python 绑定的实现见 5.5。

### 5.5 Python 实现：PMIx 分发参数，MPI 执行 ping-pong

让 MPI **真的用上** PMIx 的信息——应用层桥接：ping-pong 的参数（buffer 大小、轮数）只有 rank 0 知道，**不经 `MPI_Bcast`、经 PMIx KVS 分发**（Put/Commit/Fence/Get），所有 rank 取到参数后按它执行 MPI ping-pong。这正是 RM 分发控制信息的形态——Slurm 章节里 srun 的分配结果就是这么到达进程的。

装包（⚠️ 实测坑：Debian 把 python3-pmix 装进 egg 目录但**没把它加进 sys.path**，直接 `import pmix` 报 ModuleNotFoundError——补一个 `.pth` 修复）：

```bash
for h in $ALL; do ssh -n root@$h 'apt-get install -y python3-pmix
  EGG=$(ls -d /usr/lib/python3/dist-packages/pypmix-*.egg | head -1)
  grep -qF "$EGG" /usr/lib/python3/dist-packages/pypmix.pth 2>/dev/null || echo "$EGG" > /usr/lib/python3/dist-packages/pypmix.pth'; done
```

pypmix 的 API 速记（`PMIxClient` 类，实测）：`init([])` 返回 `(rc, {'nspace','rank'})`；`get(proc, key, [])` 返回 `(rc, {'value','val_type'})`；`put(PMIX_GLOBAL, key, {'value','val_type'})`；`commit()` 无参；`fence([], [])`。键常量是 **bytes**，且注意 `PMIX_HOSTNAME = b'pmix.hname'`——不是想当然的 `pmix.hostname`。

`/mnt/rs-nyc2-slurm/hpc/mpi/pingpong_pmix.py`：

```python
#!/usr/bin/env python3
"""PMIx 控制面驱动 MPI 数据面：2 节点各 1 rank。

ping-pong 的参数（buffer 大小、轮数）只有 rank 0 知道，
经 PMIx KVS 分发（Put/Commit/Fence/Get，不经 MPI_Bcast），
所有 rank 取到参数后按它执行 MPI ping-pong。

MPI 库自己不读应用的 KVS（它在 MPI_Init 里只换自己的 btl 端点），
"让 MPI 用上 PMIx 的结果"靠程序桥接：Get 到的值直接喂给后续的
MPI 调用——桥接点共三处，代码里标了【桥接】。
"""
import numpy as np
import pmix
from mpi4py import MPI

# ---------- 控制面：PMIx 分发参数 ----------
pyclient = pmix.PMIxClient()
rc, proc = pyclient.init([])
assert rc == 0, pyclient.error_string(rc)

if proc["rank"] == 0:                                   # 只有 rank 0 知道参数
    rc = pyclient.put(pmix.PMIX_GLOBAL, "pingpong.nbytes",
                      {"value": 1 << 30, "val_type": pmix.PMIX_UINT32})
    assert rc == 0, pyclient.error_string(rc)
    rc = pyclient.put(pmix.PMIX_GLOBAL, "pingpong.rounds",
                      {"value": 2, "val_type": pmix.PMIX_UINT32})
    assert rc == 0, pyclient.error_string(rc)
rc = pyclient.commit()
assert rc == 0, pyclient.error_string(rc)
rc = pyclient.fence([], [])                             # 全员栅栏 + KVS 交换
assert rc == 0, pyclient.error_string(rc)

# ⚠️ Put 的数据挂在调用者（rank 0）名下，取的时候必须指 rank 0，
#    用自己的 rank 去取会 PMIX_ERR_TIMEOUT（见下文要点）
cfgsrc = {"nspace": proc["nspace"], "rank": 0}
rc, v = pyclient.get(cfgsrc, "pingpong.nbytes", [])    # 每个 rank 各自取参数
assert rc == 0, pyclient.error_string(rc)
NBYTES = v["value"]                                     # PMIx 的结果进入程序变量
rc, v = pyclient.get(cfgsrc, "pingpong.rounds", [])
assert rc == 0, pyclient.error_string(rc)
ROUNDS = v["value"]                                     # 同上
print(f"rank {proc['rank']}: config from PMIx KVS: nbytes={NBYTES}, rounds={ROUNDS}")

# ---------- 数据面：MPI ping-pong（按 PMIx 分发的参数执行）----------
comm = MPI.COMM_WORLD
rank = comm.Get_rank()

buf = np.full(NBYTES // 4, 7.0, dtype=np.float32)  # 【桥接 1】PMIx 取回的 NBYTES 决定
                                                  #   MPI 要搬运的数据量（不经 MPI_Bcast）

bad = False
t_total = 0.0
for r in range(ROUNDS):                           # 【桥接 2】PMIx 取回的 ROUNDS 决定轮数
    comm.Barrier()
    t0 = MPI.Wtime()
    if rank == 0:
        comm.Send(buf, dest=1, tag=42)           # 【桥接 3】这条 MPI 消息的长度 = len(buf)，
        comm.Recv(buf, source=1, tag=43)         #   其源头就是 PMIx KVS 里的 pingpong.nbytes
        bad |= bool(np.any(buf != 7.0))
        bad_remote = comm.recv(source=1, tag=44)
    elif rank == 1:
        comm.Recv(buf, source=0, tag=42)
        bad |= bool(np.any(buf != 7.0))
        comm.Send(buf, dest=0, tag=43)
        comm.send(bad, dest=0, tag=44)
    t_total += MPI.Wtime() - t0

if rank == 0:
    bw = 2 * NBYTES * ROUNDS / t_total / 1e9       # 带宽计算用的也是 PMIx 来的两个参数
    print(f"MPI ping-pong {NBYTES/2**30:.0f}GiB x {ROUNDS} rounds: {t_total:.3f} s | "
          f"单向带宽 {bw:.2f} GB/s | " + ("checksum OK" if not (bad or bad_remote) else "WRONG"))

pyclient.finalize([])
```

```bash
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 2 --map-by node \
  python3 /mnt/rs-nyc2-slurm/hpc/mpi/pingpong_pmix.py
```

实测（2026-11-20）：

```
rank 0: config from PMIx KVS: nbytes=1073741824, rounds=2
rank 1: config from PMIx KVS: nbytes=1073741824, rounds=2
MPI ping-pong 1GiB x 2 rounds: 18.813 s | 单向带宽 0.23 GB/s | checksum OK
```

要点：

- **MPI 库不会读应用的 KVS，桥接由应用完成**。KVS 是公共的——整个作业一个存储，应用和 MPI 库 Put 的键都在里面；但**读不读是各 client 自己的事**：MPI 库在 `MPI_Init` 期间经自己的 PMIx client 拿 rank、换 btl 端点（证据：`mpirun --mca pmix_base_verbose 20` 跑纯 mpi4py 程序，能看到 `PMIx_client put` / `fencenb`，全程没有我们任何代码），它只认 OMPI 内部约定的那些键，应用 Put 的 `pingpong.nbytes` 它不枚举、不消费。根本原因在标准层面：**MPI 标准不知道 PMIx 存在**，PMIx 只是库实现内部的接线机制——所以应用信息进 MPI 只有一条通道：程序 Get 出来当普通变量、作为参数传进 MPI 调用（代码里的三处【桥接】）；
- ⚠️ **Put 的数据挂在调用者的 rank 名下**（PMIx KVS 语义）：rank 0 Put 的 `pingpong.nbytes` 在 rank 0 名下，别的 rank 要用 `get({"nspace":..., "rank": 0}, key, ...)` 去取——实测用**自己的** rank 去取别人 Put 的 key，报 `PMIX_ERR_TIMEOUT`（不是 NOT_FOUND）；
- **两层共存于同一进程**：python 绑定和 MPI 库都是 PMIx client，共用同一个 libpmix（5.0.1）——init/finalize 在库内是引用计数的，先后两次 init 不冲突；顺序上先做 PMIx 部分、再碰 `MPI.COMM_WORLD`（mpi4py 惰性初始化），`pyclient.finalize` 放最后；
- **数据面结果与纯 mpi4py 版一致**（0.23 GB/s）——参数经 PMIx 分发不改变 MPI 通信路径本身。

---

[↑ 返回目录](#top)

## 6. Slurm <a id="s6"></a>

Slurm 是这套集群缺的那个 **RM**：资源管理（分配、仲裁、cgroup 隔离、作业生命周期）+ 兼职 PMIx server（`mpi_pmix` 插件，5.1 那张分工表的兑现）。hpc-0 当 head（slurmctld + slurmdbd + MariaDB，不跑作业），hpc-1/2/3 当 compute（slurmd）。单用户（root）阶段，不建普通用户。实测版本：**Slurm 23.11.4**、MUNGE 0.5.15、MariaDB 10.11、Docker 29.1.3。`/etc/hosts` 沿用 3.2 的主机名映射，Slurm 直接可用。本章只管搭建；使用侧实验见第 7 章。

### 6.1 装包与对时（4 台）

```bash
for h in $ALL; do ssh -n root@$h 'apt-get update -qq && apt-get install -y chrony munge slurm-client
  systemctl disable --now systemd-timesyncd && systemctl enable --now chrony'; done
ssh -n root@$HEAD 'apt-get install -y slurmctld slurmdbd mariadb-server'
for h in $COMPUTE; do ssh -n root@$h 'apt-get install -y slurmd docker.io python3-pip'; done
```

- **4 台都装 slurm-client**：任何节点都能 `sinfo` / `squeue` / `sacct` 查看信息；
- **chrony 必须先对时**：MUNGE 票据只活 300 秒，时钟漂几秒认证就失败；先停 `systemd-timesyncd` 避免两个 NTP 客户端打架；
- docker.io 只装 compute（head 不跑作业不用装）；PyTorch 不在 noble 的 apt 源里，CPU 版走 pip（6.5）。

### 6.2 MUNGE key（跨节点一致）

所有节点必须同一份 `/etc/munge/munge.key`。head 首次启动自动生成；分发经 nuc 管道中转（key 不落地 nuc 磁盘）：

```bash
ssh -n root@$HEAD 'systemctl enable --now munge'      # 首次启动生成 key
for h in $COMPUTE; do
  ssh -n root@$HEAD 'cat /etc/munge/munge.key' | ssh root@$h '
    cat > /etc/munge/munge.key
    chown munge:munge /etc/munge/munge.key && chmod 400 /etc/munge/munge.key   # 属主/权限不对 munge 拒绝启动
    systemctl enable munge >/dev/null && systemctl restart munge'            # restart 才加载新 key
done

# 验证必须跨节点（head 签、各节点验）——本机 munge|unmunge 查不出 key 不一致
for h in $COMPUTE; do printf "%s: " $h; ssh -n root@$HEAD 'munge -n' | ssh root@$h 'unmunge | grep STATUS'; done
```

实测 3 台全 `STATUS: Success (0)`。

### 6.3 配置

23.11 是经典布局：**slurm.conf 每台都要有**（slurmctld 和 slurmd 都读本机文件），4 台内容一致。在 head 上写好后分发：

```bash
cat > /etc/slurm/slurm.conf <<EOF
ClusterName=rs-nyc2-hpc
SlurmUser=slurm
AuthType=auth/munge
SlurmctldHost=rs-nyc2-hpc-0
SlurmctldPort=6817
SlurmdPort=6818
StateSaveLocation=/var/lib/slurm/slurmctld
SlurmdSpoolDir=/var/lib/slurm/slurmd
ProctrackType=proctrack/cgroup
TaskPlugin=task/affinity,task/cgroup
ReturnToService=2                       # 节点故障恢复后自动回 idle
SchedulerType=sched/backfill
SelectType=select/cons_tres
SelectTypeParameters=CR_Core_Memory     # 按核+内存分配，防内存超卖
DefMemPerCPU=1800                       # 不写 --mem 时按核给内存（7500/4 取整）
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=rs-nyc2-hpc-0
AccountingStoragePort=6819
NodeName=rs-nyc2-hpc-1 CPUs=4 RealMemory=7500 Sockets=1 CoresPerSocket=4 ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-nyc2-hpc-2 CPUs=4 RealMemory=7500 Sockets=1 CoresPerSocket=4 ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-nyc2-hpc-3 CPUs=4 RealMemory=7500 Sockets=1 CoresPerSocket=4 ThreadsPerCore=1 State=UNKNOWN
PartitionName=cpu Nodes=rs-nyc2-hpc-1,rs-nyc2-hpc-2,rs-nyc2-hpc-3 Default=YES MaxTime=24:00:00
EOF
for h in $COMPUTE; do scp -q /etc/slurm/slurm.conf /etc/slurm/cgroup.conf root@$h:/etc/slurm/; done
```

要点：`ClusterName` 事后改名要删 state 文件且会计库残留旧记录——一开始起好；`RealMemory=7500`（实际 7941 MiB，留余量，写太大 cgroup 会杀作业）；**NodeName 必须显式节点名**（方括号 hostlist 会让 slurmd fatal）；head 不进分区不跑作业。

`cgroup.conf`（4 台，cgroup v2——本机 `/sys/fs/cgroup` 是 cgroup2fs）：

```
CgroupPlugin=cgroup/v2
ConstrainCores=yes        # 作业独占绑定的核
ConstrainRAMSpace=yes     # 内存超申请量只杀作业自己
```

`slurmdbd.conf`（**仅 head**，属主 slurm:slurm、600，否则 slurmdbd 拒绝启动；密码为测试值）：

```
DbdPort=6819                          # 须与 slurm.conf 的 AccountingStoragePort 一致
AuthType=auth/munge
StorageType=accounting_storage/mysql
StorageHost=localhost                 # MariaDB 只被本机 slurmdbd 访问，不暴露 VPC
StorageUser=slurm
StoragePass=hpc2026
StorageLoc=slurm_acct_db
SlurmUser=slurm
```

MariaDB 建库（幂等，库名/账号/密码与 slurmdbd.conf 一致）：

```bash
ssh -n root@$HEAD 'systemctl enable --now mariadb && mysql <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS "slurm"@"localhost" IDENTIFIED BY "hpc2026";
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO "slurm"@"localhost";
FLUSH PRIVILEGES;
SQL
mkdir -p /var/lib/slurm/slurmdbd && chown slurm:slurm /var/lib/slurm/slurmdbd'
```

### 6.4 启动与验证

```bash
# head：先 dbd 后 ctld（启用会计时 slurmctld 要连 slurmdbd）
ssh -n root@$HEAD 'systemctl enable --now slurmdbd && systemctl enable --now slurmctld'
for h in $COMPUTE; do ssh -n root@$h 'systemctl enable --now slurmd'; done
```

顺手认识 compute 节点上的**一对守护进程**：

- **slurmd**：常驻服务（systemd 开机自启、监听 6818、向 slurmctld 注册本节点资源）——它是 Slurm 在每台机器上的"触手"，但**不直接跑用户的任务**；
- **slurmstepd**：slurmd 为**每个作业步动态 fork** 的进程，进程名 `slurmstepd: [作业.步]`，作业步结束即退出。任务进程的日常全由它打点：fork/exec 任务并注入 `SLURM_*` 环境（7.1 实测 50 个）、执行 cgroup 限额（6.5 的核绑定、7.4 的超内存只杀作业）、回传 I/O（srun 的输出、sbatch 的 `-o` 落盘——7.3 的输出路径坑正是它写的）。它是 Slurm 版的 orted（3.9）：**随作业走的动态代理**。两者最大的差别在拉起方式——**orted 是"ssh 铺"的**：mpirun 在 head 上对每个目标节点开一次 ssh 会话、在远端执行 `ssh root@<节点> orted ...` 把守护进程拉起来（所以 mpirun 需要 SSH 免密、known_hosts、防火墙放行 22 端口——3.2 前置三件事的根源；**作业的启动凭证 = 集群的登录凭证**，head 的私钥必须能进所有节点）；**slurmstepd 是本机 fork 的**：slurmd 常驻在每台节点上，收到 slurmctld 经 6817/6818 下发的指令后直接 fork，**作业启动不需要任何登录凭证**——钥匙留在 RM 体系里，这就是 5.1 说的"凭证留在 RM 手里"的具体形态。

实测（2026-11-20）：

```
$ sinfo
PARTITION AVAIL  TIMELIMIT  NODES  STATE NODELIST
cpu*         up 1-00:00:00      3   idle rs-nyc2-hpc-[1-3]

$ srun -N3 --ntasks=3 hostname | sort
rs-nyc2-hpc-1
rs-nyc2-hpc-2
rs-nyc2-hpc-3
```

会计库工作正常，`sacct -X -o JobID,JobName,Partition,NNodes,State,Elapsed` 能查到每个作业的状态与时长（含测试中 CANCELLED / FAILED 的记录）。

### 6.5 Docker 与 PyTorch CPU

**Docker**（仅 compute；root 作业直接可用 docker.sock，单用户阶段无权限问题）：

```
$ srun -N1 --ntasks=1 docker run --rm hello-world    # 作业里拉起容器，成功（exit 0）
```

**PyTorch CPU**：不在 noble 的 apt 源里，走 pip 官方 CPU 源（系统 Python、不建虚拟环境，与 mpi4py 同一解释器）。⚠️ 实测坑：pip 无法卸载 Debian 打包的 `typing_extensions`（`Cannot uninstall ... RECORD file not found`）——先 `--ignore-installed` 装新版（装到 /usr/local 遮蔽系统版）再装 torch；numpy 用 apt 的 1.26.4 已满足依赖、不动它：

```bash
for h in $COMPUTE; do ssh -n root@$h '
  pip3 install --break-system-packages --ignore-installed --upgrade typing_extensions >/dev/null
  pip3 install --break-system-packages --index-url https://download.pytorch.org/whl/cpu torch numpy'; done
```

实测版本：**torch 2.15.0+cpu**（3 台一致，`cuda: False`）。验证（2026-11-20，srun 里）：

```
$ srun -N1 --ntasks=1 python3 /mnt/rs-nyc2-slurm/hpc/torch_test.py   # 2000×2000 matmul
torch 2.15.0+cpu | matmul 2000x2000: 0.23s | sum=104829.0

$ srun -N3 --ntasks=3 --mpi=pmix python3 -c "..."    # torch + mpi4py 同一作业
rank 0: torch 2.15.0+cpu, threads 1
rank 1: torch 2.15.0+cpu, threads 1
rank 2: torch 2.15.0+cpu, threads 1
```

注意 `threads 1`：每任务默认分 1 CPU，affinity/cgroup 让 torch 只看到自己的核——**资源隔离在起作用**（要吃满节点用 `--cpus-per-task=4`，此时 torch 会看到 4 线程）。

---

[↑ 返回目录](#top)

## 7. Slurm 实验 <a id="s7"></a>

第 6 章只管把集群搭起来；本章是使用侧的实验，按**从简到繁**排序：7.1 srun 裸用（不涉 MPI 的并行）→ 7.2 `srun --mpi=pmix`（MPI 程序，兑现第 5 章的 A/B 钩子）→ 7.3 Slurm 里跑 mpirun（兼容老脚本的模式）→ 7.4 mpirun vs srun（两种启动器的全面对账）。

先交代本章通篇在用的**资源申请三个维度**：

| 参数 | 管什么 | 不写时的默认 |
|---|---|---|
| `-N` / `--nodes` | **资源面**：作业占几个节点 | 按需 |
| `--ntasks` | **进程面**：启动几个任务（进程） | 1 |
| `--cpus-per-task` | 每个任务分几个 CPU | 1（6.5 里 torch 只见 1 线程的原因） |

常见组合（本文实测用过的）：`-N1 --ntasks=1`＝挑 1 台跑 1 条命令（docker / torch 验证）；`-N2 --ntasks=2`、`-N3 --ntasks=3`＝每节点 1 进程（跨节点）；`-N1 --ntasks=4`＝单节点多进程。tasks 多于节点数会自动摊到节点上（`-N1 --ntasks=4` 是 1 台 4 个进程）；另一种写法是 `--ntasks-per-node=N`（每节点固定 N 个）。

### 7.1 srun 裸用：不涉 MPI 的并行

`--mpi=pmix` 只为 MPI 库的接线存在。**不需要 MPI 通信的程序，srun 裸用就是完整方案**——进程铺放、身份注入、I/O 回传、生命周期它本来就管：

```
$ srun -N2 --ntasks=2 bash -c 'echo "procid=$SLURM_PROCID nodeid=$SLURM_NODEID node=$SLURMD_NODENAME nnodes=$SLURM_NNODES"' | sort
procid=0 nodeid=0 node=rs-nyc2-hpc-1 nnodes=2
procid=1 nodeid=1 node=rs-nyc2-hpc-2 nnodes=2
```

身份照样注入——但**全程零 PMIx 参与**：没有 server、没有 `PMIX_*` 环境变量、程序也不调 PMIx API，身份走 Slurm 自己的通道——slurmstepd fork 任务时直接写 `SLURM_*` 环境变量。实测对照（`env | grep -c`）：裸用 0 个 `PMIX_*` + 50 个 `SLURM_*`；`--mpi=pmix` 才多出 14 个 `PMIX_*`（且 `SLURM_*` 仍在——两者并存）。7.2 的 direct-launch 报错正是这个原因：裸用时 OMPI 的 PMIx client 找不到任何可连的 server。用它做"手工 wire-up"（`/mnt/rs-nyc2-slurm/hpc/env_wireup.py`，**零 MPI**：`SLURM_PROCID` 当 rank、`SLURM_JOB_NODELIST` 找 master、裸 TCP 通信）：

```
$ srun -N3 --ntasks=3 python3 /mnt/rs-nyc2-slurm/hpc/env_wireup.py
rank 0 on rs-nyc2-hpc-1: listening
rank 0 on rs-nyc2-hpc-1: got: hello from rank 1 on rs-nyc2-hpc-2
rank 0 on rs-nyc2-hpc-1: got: hello from rank 2 on rs-nyc2-hpc-3
```

这就是 torch.distributed `env://` 初始化模式的雏形（`SLURM_PROCID` 定 rank、首节点当 master），也是参数扫描类作业的常态。

什么时候需要什么：

| 程序类型 | 需要的东西 |
|---|---|
| 进程独立（参数扫描、每任务自足） | srun 裸用 |
| 自带 TCP/gloo/NCCL 通信（torch 等） | srun 裸用 + SLURM_* 环境变量（如上） |
| 调 `MPI_Init` 的程序（MPI 库要接线） | **必须** `srun --mpi=pmix`（不带则 direct-launch 报错，7.2） |
| 原生 PMIx 程序 | `srun --mpi=pmix`（server 就是它提供的） |

### 7.2 srun --mpi=pmix：第 5 章 A/B 的兑现

Slurm 的 MPI 插件（`srun --mpi=list`）：`none` / `pmi2` / `cray_shasta` / `pmix`，具体版本 **pmix_v5**——与系统 libpmix 5.0.1 对上。用第 5 章的两个二进制做 A/B（client 不变、server 从 orted 换成 `mpi_pmix` 插件）：

**键集 A/B**（`srun --mpi=pmix pmix_keys`，对照 5.4 的 ORTE 结果）：

- `PMIX_JOB_SIZE`：**Slurm 也不提供**（NOT_FOUND）——两个 server 都不给，取进程数靠 argv 或环境变量 `SLURM_NTASKS`；
- `PMIX_UNIV_SIZE`：Slurm 下 = **任务数**（`-N1 --ntasks=2` → 2、`-N3 --ntasks=3` → 3）；ORTE 下 = **总槽位数**（5.4）。同一个标准键、两个 server 各自定义——"标准"只保证键名，值由 server 实现。

**KVS 环的竞态（实测重要发现）**：`srun -N3 --ntasks=3 --mpi=pmix pmix_hello 3` 跑 KVS 环，非确定性竞态——总有 rank 的 `PMIx_Get` 永久挂起（gdb 显示卡在 `PMIx_Get` 的 futex 等待），复跑两次挂的 rank 不同。原因：Slurm 的 pmix server 的 Fence **不做全量数据聚合**，Fence 之后 Get 远端数据走按需拉取（direct modex）——如果被查的进程此时已退出，请求无人应答，**不报错、不超时**。对照版（Get 前全员 `sleep(3)`，保证查询时对端都活着）全环成功。教训：原生 PMIx 程序要自己保证"查询时对端还在"（如先 barrier）。MPI 程序不受影响——它的 wire-up 发生在 MPI_Init，全员必然存活。

**server 到底跑在哪（实测）**：`mpi_pmix_v5.so` 是插件（共享库），不是服务——被 dlopen 进**宿主进程**，宿主是 **slurmstepd**（6.4 介绍过：slurmd 为每个作业步动态 fork 的代理，随步生灭）。取证：跑一个带 PMIx 的作业，从它的环境取 `PMIX_SERVER_URI4`，在所在节点上查谁监听那个端口——

```
$ ss -tlnp | grep 50131
LISTEN  127.0.0.1:50131  users:(("slurmstepd",pid=18253,fd=14))
$ ps -o cmd -p 18253        → slurmstepd: [30.0]           # job 30 的 step 0
$ grep mpi_pmix /proc/18253/maps
/usr/lib/x86_64-linux-gnu/slurm-wlm/mpi_pmix_v5.so          # 插件 dlopen 进 slurmstepd
```

注意 `PMIX_SERVER_URI4=pmix-server.18253;...` 里的 **18253 就是这个 slurmstepd 的 PID**——server 名字直接编码宿主。这与 3.9 的 orted **完全同构**：都是"随作业走的动态守护进程承载 PMIx server"，区别只在拉起方式——orted 由启动器经 ssh 铺、slurmstepd 由本机常驻的 slurmd fork，**不需要任何 ssh**。

**MPI 程序全部工作**（同一二进制、无 mpirun、无 orted、无 ssh——wire-up 全由 slurmd 侧的 `mpi_pmix` 完成）：

```
$ srun -N3 --ntasks=3 --mpi=pmix /mnt/rs-nyc2-slurm/hpc/mpi/hello | sort
Hello from rank 0/3 on rs-nyc2-hpc-1
Hello from rank 1/3 on rs-nyc2-hpc-2
Hello from rank 2/3 on rs-nyc2-hpc-3

$ srun -N2 --ntasks=2 --mpi=pmix /mnt/rs-nyc2-slurm/hpc/mpi/pingpong
ping-pong 1GiB x 2 (2 ranks): 9.940 s | 单向带宽 0.22 GB/s | checksum OK

$ srun -N2 --ntasks=2 --mpi=pmix python3 /mnt/rs-nyc2-slurm/hpc/mpi/pingpong.py
ping-pong 1GiB x 2 (2 ranks): 9.139 s | 单向带宽 0.23 GB/s | checksum OK
```

带宽与 mpirun/ORTE 路线持平（0.22–0.24 GB/s）——换启动器不动数据面。

对照：**不带 `--mpi` 直接跑 OMPI 程序会失败**：

```
[rs-nyc2-hpc-1:16359] OPAL ERROR: Unreachable in file ext3x_client.c at line 111
The application appears to have been direct launched using "srun",
but OMPI was not built with SLURM's PMI support and therefore cannot execute...
```

OMPI 程序经 srun 必须带 `--mpi=pmix`（报错文案里的 "PMI support" 是老说法，实际走的是 PMIx）。

### 7.3 Slurm 里跑 mpirun

常见模式：作业脚本里写 `mpirun` 而不是 `srun`（老习惯，或需要 OMPI 特有参数）。本集群实测：**能跑，机制比想象的多一层**——OMPI 编译带 `--with-slurm`（5.2），在 Slurm 环境里有两件事发生：

**1. 分配感知**：mpirun 读 Slurm 的分配（`SLURM_NODELIST` 等），不用写 hostfile。这里用的是 `salloc`——三种提交方式之一：**申请资源、然后用这份分配跑指定命令**（对照 `srun` 直接创建作业步、`sbatch` 提交脚本排队；`salloc` 不带命令则给一个交互 shell）。注意：命令在**提交节点**上执行——mpirun 跑在 head（hpc-0），**不是**在分配的第一个节点上；命令退出时分配自动释放：

```
$ salloc -N2 mpirun --allow-run-as-root -np 2 --map-by node /mnt/rs-nyc2-slurm/hpc/mpi/hello
Hello from rank 0/2 on rs-nyc2-hpc-1
Hello from rank 1/2 on rs-nyc2-hpc-2
```

这次作业也产生了 orted step（`sacct -j 24`：`24.0` 名为 **orted、跨 2 节点**）——mpirun 在 head 上，分配的 hpc-1/2 对它**都是**远端，两个 orted 都要铺。

**2. 铺进程不走 ssh，走 srun**（`plm:slurm` 组件，可用组件：rsh / isolated / slurm；两种场景都选了它）。sbatch 的脚本在**分配的第一个节点**上执行（本例 hpc-1——输出第一行"batch 脚本运行在"就是证据），mpirun 就在这里跑：本节点的 rank 它自己 fork（HNP 兼任），只有 hpc-2 的 orted 要"铺"，由 **srun 在作业内拉起**（`27.0` 只 1 节点；对照 salloc 例的 `24.0` 跨 2 节点）。sbatch 例是"不走 ssh"的铁证——hpc-1→hpc-2 的 ssh 本就不通（3.2 单向边界），作业却成功了：

```bash
#!/bin/bash
#SBATCH -N2 --ntasks-per-node=1
#SBATCH -J mpirun-test
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out     # ⚠️ 输出必须指到 NFS，见下
echo "batch 脚本运行在: $(hostname)"
mpirun --allow-run-as-root -np 2 --map-by node /mnt/rs-nyc2-slurm/hpc/mpi/hello
```

```
$ sbatch mpirun_in_slurm.sbatch && (等作业跑完)
$ cat /mnt/rs-nyc2-slurm/hpc/slurm-27.out
batch 脚本运行在: rs-nyc2-hpc-1
Hello from rank 0/2 on rs-nyc2-hpc-1
Hello from rank 1/2 on rs-nyc2-hpc-2

$ sacct -j 27 -n -o JobID%10,JobName%10,State%11,NNodes
        27  mpirun-te+   COMPLETED        2
  27.batch       batch   COMPLETED        1
      27.0       orted   COMPLETED        1     ← 名字就叫 orted 的 job step：远端
                                                  orted 是 srun 拉的，不是 ssh
```

⚠️ **输出路径坑（实测）**：`sbatch` 的 `-o` 路径在**执行节点**上解释——不写就默认 `slurm-<id>.out` 落在第一个 compute 节点的 `/root`（本地盘），head 上找不到；输出要落共享存储（如上指到 NFS）。

两种起法怎么选：**`srun --mpi=pmix` 是推荐路线**（wire-up 全在 slurmd 侧、无嵌套、记账到 task 粒度）；**`mpirun` in Slurm 不推荐，仅作遗留兼容**——代价是双重管理层（Slurm 一层、ORTE 一层，控制链 `mpirun → orted →（srun 拉的）orted`）、记账退化为黑盒（sacct 里只剩一个叫 "orted" 的 step，内部几个 rank 用了多少资源 Slurm 不知道）、scancel 沿长链传播容易清不干净，且 OMPI 5 已把 ORTE 换成 PRRTE、这条路线随版本漂移。另外注意它在我们这里没要 ssh 是因为 Debian 的 OMPI 带 `--with-slurm`（`plm:slurm`）；不带这个构建的 OMPI 在 Slurm 里跑 mpirun 需要 ssh 全互联——3.2 的凭证问题整个回来。还用它的理由基本只剩遗留脚本和个别 OMPI 特有调优。

### 7.4 mpirun vs srun：资源仲裁的体验对比

同一组竞争条件（同时提交两个跨节点 ping-pong、超内存进程、从 compute 节点发起），看两种启动器的行为差异。单跑基准：0.22 GB/s。

**A）mpirun 双开：立即互踩，无记录**

```
$（两个 mpirun -np 2 --map-by node pingpong 同时后台发起）
[job1] ping-pong 1GiB x 2 (2 ranks): 15.059 s | 单向带宽 0.14 GB/s
[job2] ping-pong 1GiB x 2 (2 ranks): 17.437 s | 单向带宽 0.12 GB/s
```

两个作业落在同一对节点上同时开跑，带宽互相拖到 0.14/0.12；不排队、不记账、不留痕。

**B）srun 双开：按 CPU/内存记账——但带宽不记账**

```
$（两个 srun -N2 --ntasks=2 --mpi=pmix pingpong 同时发起，默认模式）
[srun1] ... 12.678 s | 0.17 GB/s
[srun2] ... 13.509 s | 0.16 GB/s
```

没排队——每个作业只申请 1 CPU/节点（AllocTRES `cpu=2,mem=3600M`），4 核节点装得下两个作业，Slurm **合法地**共享调度了它们；带宽照样互相踩。**Slurm 记账的是 CPU/内存，不记账网络带宽**——要独占节点用 `--exclusive`：

```
$（两个 srun -N2 --exclusive ... 同时发起）
squeue：job 20 RUNNING（rs-nyc2-hpc-[1-2]）；job 21 PD（Resources）
[srun1] ... 9.817 s | 0.22 GB/s        # 独占，满带宽
[srun2] srun: job 21 queued and waiting for resources
         ... 9.678 s | 0.22 GB/s       # 前一个完成才开跑，同样满带宽
```

**C）内存超卖：cgroup 只杀作业自己**

```
$ srun -N1 --mem=500M python3 -c "a = bytearray(2_000_000_000)"
srun: error: rs-nyc2-hpc-1: task 0: Out Of Memory
slurmstepd-rs-nyc2-hpc-1: Detected 1 oom_kill event in StepId=22.0

$ sacct -X -o JobID,State,ExitCode,AllocTRES%35 | tail -1
22  OUT_OF_MEMORY  0:125  billing=1,cpu=1,mem=500M,node=1
```

超申请量被 cgroup 干净杀掉（明确诊断 + 会计留痕）。mpirun 侧的对照是 3.6 的 OOM killer——无差别收割，看谁倒霉。

**D）发起位置**：hpc-1 上发 mpirun → `Host key verification failed`（3.2 的单向 ssh 边界）；发 srun → 正常（走 6817 找控制器，不依赖 ssh）。

| | mpirun | srun |
|---|---|---|
| 双开作业 | 立即同节点互踩（0.14/0.12） | 按 CPU/内存仲裁：装得下就共享（0.17/0.16）、`--exclusive` 排队串行（各 0.22） |
| 超内存 | OOM killer 无差别杀（3.6） | cgroup 只杀该作业，sacct 留 `OUT_OF_MEMORY` |
| 发起位置 | 仅 hpc-0 | 任何装了 client 的节点 |
| 记账 | 无 | sacct 留 billing / cpu / mem / state |

带宽本身三条路线持平（0.22 GB/s）——数据面不认启动器（3.10 两层分工的直接验证）。

### 7.5 四种方式对比与建议

| 方式 | 控制链 | 适用场景 | 资源管理与记账 | 建议 |
|---|---|---|---|---|
| `mpirun`（第 3 章路线） | mpirun →（ssh 铺）orted → rank | 没有 RM 的环境；理解机制的基线 | **无**：作业互踩（7.4A）、超内存 OOM 无差别杀（3.6）、零记账 | 集群上不作日常用途 |
| `srun` 裸用（7.1） | srun → slurmstepd → 任务 | 进程独立的参数扫描；自带 TCP/gloo 通信的程序（torch `env://`，7.1） | Slurm 全管；身份走 `SLURM_*` 环境变量 | **非 MPI 程序首选** |
| `srun --mpi=pmix`（7.2） | srun → slurmstepd（内嵌 PMIx server）→ MPI rank | MPI 程序（含 mpi4py）、原生 PMIx 程序 | Slurm 全管 + 记账到 task 粒度 | **MPI 程序的推荐路线** |
| Slurm 里跑 `mpirun`（7.3） | salloc/sbatch → mpirun → orted →（srun 拉的）rank | 遗留脚本、OMPI 特有调优 | 记账退化为黑盒（只剩一个 "orted" step） | **不推荐**，仅遗留兼容 |

两点补充：

- **提交方式与上表正交**：`srun` / `salloc` / `sbatch`（7.3）是提交的三个入口，方式那列才是"怎么把进程铺到节点上"——比如 sbatch 脚本里写 `srun --mpi=pmix ...` 就是"第四行的方式 + 第三种提交"的组合，也是 sbatch 作业的推荐写法；
- 四种方式的**数据面全部持平**（0.22 GB/s，7.4）——选型只关乎控制面：谁仲裁资源、谁记账、凭证在哪、排障链多长。

---

[↑ 返回目录](#top)

## 8. PyTorch 分布式 <a id="s8"></a>

7.5 那张表里"自带 TCP/gloo 通信（torch）→ **srun 裸用 + SLURM_* 环境变量**"这一行，本章用真实 PyTorch 程序兑现。主线实验：**3 节点 AllReduce 1 GiB（gloo 后端）**；围绕它考察启动方式——同一份代码跑通**三种形态**（srun 直起 / torchrun / ssh + torchrun），贯穿始终的是一个**环境契约**：谁启动我，谁就把 `RANK` / `WORLD_SIZE` / `MASTER_ADDR` 放进环境，`init_process_group` 的 `env://` 就是契约的读入点。全程不经 MPI、不经 PMIx（7.5 表第 2 行）。

### 8.1 三个节点 AllReduce（gloo，srun 直起）

`/mnt/rs-nyc2-slurm/hpc/torch_allreduce.py`——与 3.6 的 MPI 版 AllReduce 同构：3 个 rank 各贡献 1 GiB float32（全 1.0），求和后校验每个元素 = 3.0，报告 algbw / busbw：

```python
#!/usr/bin/env python3
"""torch 分布式 AllReduce：3 节点各 1 进程，gloo 后端，env:// 初始化（不用 torchrun）。

身份与 master 全部来自 SLURM_* 环境变量（7.1 的手工 wire-up 模式）：
  RANK        ← SLURM_PROCID
  WORLD_SIZE  ← SLURM_NTASKS
  MASTER_ADDR ← SLURM_JOB_NODELIST 的第一个节点（/etc/hosts 已指向 VPC 内网 IP）
"""
import os
import subprocess
import time

import torch
import torch.distributed as dist

rank = int(os.environ["SLURM_PROCID"])
world = int(os.environ["SLURM_NTASKS"])
first = subprocess.check_output(                      # 分配的第一个节点 = 会合点
    ["scontrol", "show", "hostnames", os.environ["SLURM_JOB_NODELIST"]], text=True).split()[0]

os.environ.setdefault("RANK", str(rank))
os.environ.setdefault("WORLD_SIZE", str(world))
os.environ.setdefault("MASTER_ADDR", first)
os.environ.setdefault("MASTER_PORT", "29500")

dist.init_process_group(backend="gloo", init_method="env://")
assert dist.get_world_size() == world

n = 1 << 28                                  # 2^28 个 float32 = 1 GiB
t = torch.ones(n, dtype=torch.float32)       # 每个 rank 贡献 1.0

dist.barrier()                               # 对齐起跑线
t0 = time.perf_counter()
dist.all_reduce(t)                           # SUM
dt = time.perf_counter() - t0

ok = bool(torch.all(t == world))             # 每个元素应为 3.0
if rank == 0:
    algbw = n * 4 / dt / 1e9
    busbw = 2 * (world - 1) / world * algbw
    print(f"torch gloo AllReduce 1GiB x {world} ranks: {dt:.3f} s | algbw {algbw:.2f} GB/s | "
          f"busbw {busbw:.2f} GB/s | " + ("checksum OK" if ok else "WRONG"))
dist.destroy_process_group()
```

`/mnt/rs-nyc2-slurm/hpc/torch_allreduce.sbatch`——**不带 `--mpi=pmix`**（不是 MPI 程序，gloo 自己通信，7.5 表第 2 行）：

```bash
#!/bin/bash
#SBATCH -J torch-ar
#SBATCH -N3 --ntasks-per-node=1
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out
srun python3 /mnt/rs-nyc2-slurm/hpc/torch_allreduce.py
```

从 head 上运行（两种入口，进程铺放完全一样——提交方式与启动方式正交，7.5）。注意 sbatch 版的执行链：**batch 脚本（连同里面的 srun 命令本身）跑在分配的第一个节点上**，srun 不亲自去别的节点——它联系 slurmctld 建作业步，由**各节点的 slurmstepd** fork python3（每节点 1 个，`SLURM_PROCID` 0/1/2）；会计里能看到这两层：`44.batch` 1 节点（脚本）、`44.0` 3 节点（python3 步）：

```bash
sbatch /mnt/rs-nyc2-slurm/hpc/torch_allreduce.sbatch   # 提交，作业号会回显
squeue                                                 # 看状态（约 30 秒内跑完）
cat /mnt/rs-nyc2-slurm/hpc/slurm-<作业号>.out          # 看输出（在 NFS 上，head 直接读）

# 或者不落 sbatch，交互直跑（结果打在终端）：
srun -N3 --ntasks-per-node=1 python3 /mnt/rs-nyc2-slurm/hpc/torch_allreduce.py
```

实测（2026-11-20，sbatch 提交两次一致；会计记录 `billing=3,cpu=3,mem=5400M,node=3`——3 任务 × DefMemPerCPU 1800M）：

```
torch gloo AllReduce 1GiB x 3 ranks: 6.931 s | algbw 0.15 GB/s | busbw 0.21 GB/s | checksum OK
torch gloo AllReduce 1GiB x 3 ranks: 6.761 s | algbw 0.16 GB/s | busbw 0.21 GB/s | checksum OK
```

要点：

- **与 7.1 的 env_wireup 同一模式、换了实现**：会合从手写 socket listen 换成 `init_process_group(env://)` 里的 MASTER_ADDR 会合（torch 内部同样是 TCP store），通信从裸 TCP 换成 gloo 的集合算法——**引导机制的思想不变**：身份来自启动器注入的环境，对端地址在会合后交换；
- **没设 `GLOO_SOCKET_IFNAME` 也能通**：gloo 解析 MASTER_ADDR（主机名）拿到的是 eth1 的内网 IP——因为 3.2 把主机名指向了 VPC 内网地址。若主机名解析到回环或公网口，才需要 `GLOO_SOCKET_IFNAME=eth1`；
- **带宽与 MPI 版同量级**：busbw 0.21 GB/s vs 3.6 的 MPI AllReduce 0.15 GB/s（rank 数不同：3 vs 4，不严格可比，但都在 VPC 上限附近）——数据面依然不认"是谁在通信"（gloo 和 MPI btl 一样是 rank 间直连，3.10 两层分工在 torch 语境下同样成立：Slurm/环境变量管接线，gloo 管数据）；
- **这个形态不需要 torchrun**：srun 已经把进程铺到各节点并注入了 SLURM_* 身份，`env://` 直连是最薄路径。生产里更常见的"每节点一个 torchrun"形态（本机进程发射 + 弹性会合）在 8.2 用同一份代码实测。

### 8.2 同一份代码的两种启动方式

**命题**：Python 代码可以启动器无关——不绑定 Slurm 也能被 torchrun 启动。做法是把身份来源写成**环境契约**：谁启动我，谁就把 `RANK` / `WORLD_SIZE` / `MASTER_ADDR` 放进环境（torchrun 自己会设；srun 不设，从 `SLURM_*` 推导）；`init_process_group` 默认的 `env://` 读的就是这三样，它就是可移植层。

`/mnt/rs-nyc2-slurm/hpc/torch_allreduce_univ.py`——在 8.1 的代码上只改了开头：把环境推导收进 `setup_env()`，程序主体（tensor、all_reduce、计时、校验）完全相同，打印行前多一个 `[launcher=...]` 标记。差异部分：

```python
def setup_env():
    """环境契约的实现：torchrun 已设好就直接用；否则从 SLURM_* 推导。"""
    if all(k in os.environ for k in ("RANK", "WORLD_SIZE", "MASTER_ADDR")):
        return "torchrun"                     # torchrun（或手工）已经设好
    assert "SLURM_PROCID" in os.environ, "既没有 torchrun 环境也没有 SLURM 环境"
    first = subprocess.check_output(          # 分配的第一个节点 = 会合点
        ["scontrol", "show", "hostnames", os.environ["SLURM_JOB_NODELIST"]], text=True).split()[0]
    os.environ["RANK"] = os.environ["SLURM_PROCID"]
    os.environ["WORLD_SIZE"] = os.environ["SLURM_NTASKS"]
    os.environ.setdefault("MASTER_ADDR", first)
    os.environ.setdefault("MASTER_PORT", "29500")
    return "slurm"


launcher = setup_env()
dist.init_process_group(backend="gloo")       # env:// 是默认，读上面的三样
```

**方式①**（srun 直起，同 8.1）：

```bash
srun -N3 --ntasks-per-node=1 python3 /mnt/rs-nyc2-slurm/hpc/torch_allreduce_univ.py
[launcher=slurm]  torch gloo AllReduce 1GiB x 3 ranks: 6.854 s | algbw 0.16 GB/s | busbw 0.21 GB/s | checksum OK
```

**方式②**（sbatch + srun + torchrun——srun 只铺到"每节点一个 torchrun"，本机进程发射交给 torchrun，c10d 会合）。`/mnt/rs-nyc2-slurm/hpc/torch_allreduce_torchrun.sbatch`：

```bash
#!/bin/bash
#SBATCH -J torch-run
#SBATCH -N3 --ntasks-per-node=1
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out
FIRST=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
srun torchrun --nnodes=$SLURM_NNODES --nproc-per-node=1 \
     --rdzv-backend=c10d --rdzv-endpoint=$FIRST:29510 \
     /mnt/rs-nyc2-slurm/hpc/torch_allreduce_univ.py
```

```
$ sbatch /mnt/rs-nyc2-slurm/hpc/torch_allreduce_torchrun.sbatch &&（等作业跑完）
[launcher=torchrun] torch gloo AllReduce 1GiB x 3 ranks: 6.601 s | algbw 0.16 GB/s | busbw 0.22 GB/s | checksum OK
```

同一份代码两条路都通，带宽一致（0.21 / 0.22 GB/s）。但**记账粒度的差异在 sacct 里一目了然**：

| 作业 | 启动方式 | step 记录 | Slurm 眼里的任务 |
|---|---|---|---|
| 46 | ① srun 直起 | `46.0` 名为 **python3** | python3 进程**就是** Slurm 任务（记账、cgroup、信号都管到它） |
| 49 | ② torchrun | `49.0` 名为 **torchrun** | python3 是 torchrun 的子进程，**Slurm 看不见**——退化为黑盒 |

这就是 8.4 谱系表"每嵌一层启动器、管理粒度退一层"的实测版，也和 7.3 的 `27.0 orted` step 同构。

两个补充：

- ⚠️ **torchrun 只存在于 compute 节点**：torch 装在 hpc-1/2/3（6.5），head 上 `which torchrun` 找不到——但 `srun torchrun ...` 没问题，PATH 在**执行节点**上解析；
- 方式②里 torchrun 用 `--rdzv-backend=c10d --rdzv-endpoint=$FIRST:29510` 做**动态会合**（先到的先登记，rank 按到达顺序分配）；方式①里是我们自己把 MASTER_ADDR 指到首节点做**静态会合**——两种会合都服务于同一个 env 契约。

### 8.3 形态③：ssh + torchrun（无 RM）与 file:// 会合

**形态③**（8.4 谱系表第三行）：不经 Slurm——hpc-0 用 3.2 的单向 ssh 信任把 torchrun 铺到 compute。注意 torchrun 只在 compute 节点（8.2 的坑），所以 rdzv 指向 **hpc-1** 而非发起机 hpc-0：

```bash
for n in rs-nyc2-hpc-1 rs-nyc2-hpc-2 rs-nyc2-hpc-3; do
  ssh -n root@$n "cd /mnt/rs-nyc2-slurm/hpc && torchrun --nnodes=3 --nproc-per-node=1 \
    --rdzv-backend=c10d --rdzv-endpoint=rs-nyc2-hpc-1:29510 torch_allreduce_univ.py" &
done; wait

[launcher=torchrun] torch gloo AllReduce 1GiB x 3 ranks: 6.493 s | algbw 0.17 GB/s | busbw 0.22 GB/s | checksum OK
```

Slurm 全程无感知（squeue 空、sacct 无新记录）——同一份代码的第三条路。代价与收益同 mpirun 路线（第 3 章）：零排队、零记账、零隔离，进程铺放靠 ssh 凭证——"启动器嵌套"换成了"根本没有 RM"。

**加餐：`file://` 会合**——torch 的 init_method 家族里唯一还没出场的一个：会合点是 **NFS 上的一个文件**（文件锁当共享 KVS），不经 MASTER_ADDR、不经 TCP 会合。`/mnt/rs-nyc2-slurm/hpc/torch_allreduce_file.py` 的关键行：

```python
rank = int(os.environ["SLURM_PROCID"])          # file:// 不分配 rank，身份仍来自启动器
dist.init_process_group(backend="gloo",
                        init_method="file:///mnt/rs-nyc2-slurm/hpc/rdzv_file",
                        rank=rank, world_size=3)
```

⚠️ 实测坑：不给 `rank` 直接报 `rank parameter missing`——`file://` 只把"共享 KVS 在哪"从 TCP store 换成 NFS 文件，**rank 还是要启动器给**（环境契约不缩水）。运行前删旧文件（首个连接者负责创建）：

```bash
rm -f /mnt/rs-nyc2-slurm/hpc/rdzv_file
srun -N3 --ntasks=3 python3 /mnt/rs-nyc2-slurm/hpc/torch_allreduce_file.py

[file://] torch gloo AllReduce 1GiB x 3 ranks: 6.825 s | algbw 0.16 GB/s | busbw 0.21 GB/s | checksum OK
```

至此 torch 的 init_method 家族出场齐了三种：`env://`（8.1/8.2，要 MASTER_ADDR 会合）、`file://`（要共享盘，rank 显式给）、`tcp://`（env:// 的显式地址版，同族）。

### 8.4 小结：启动形态谱系

只看"谁铺进程"，共三种形态，本章用同一份代码全部实测：

| 形态 | 谁铺进程 | 会合谁做 | 实测（同一份代码） | Slurm 记账粒度 |
|---|---|---|---|---|
| ① srun 直起 + `env://`（8.1/8.2） | Slurm 到**每个进程** | 程序自己（静态 MASTER_ADDR） | `[launcher=slurm]` 6.85 s / 0.21 GB/s | 每进程（`46.0 python3`） |
| ② 每节点一个 torchrun（8.2） | Slurm 到**节点**，本机进程由 torchrun 发射 | torchrun（c10d 动态会合） | `[launcher=torchrun]` 6.60 s / 0.22 GB/s | 黑盒（`49.0 torchrun`，python 是其子进程） |
| ③ ssh + torchrun，无 RM（8.3） | ssh 铺 torchrun | torchrun（c10d） | `[launcher=torchrun]` 6.49 s / 0.22 GB/s | 无（squeue 空、sacct 无记录） |

三条收束：

- **三件事（身份、会合、通信）在哪种形态下都不变**，变的只是谁做、做到哪一层；每往里嵌一层启动器，外层的管理粒度就退一层——7.5 那张表的规律在 torch 语境下的重演；
- **环境契约是可移植层的全部**：谁启动我，谁把 `RANK` / `WORLD_SIZE` / `MASTER_ADDR` 放进环境（torchrun 自己设；srun 从 `SLURM_*` 推导；`file://` 只换"共享 KVS 在哪"，rank 仍要启动器给——8.3 的坑证明了契约不缩水）；
- **数据面四种跑法全部 0.21–0.22 GB/s**，与第 3/7 章 MPI 三条路线持平——3.10 的两层分工经受住了所有启动形态的检验。

---

[↑ 返回目录](#top)

## 9. 容器形态 <a id="s9"></a>

前面所有形态里，"程序"靠 NFS 共享分发、"环境"靠 apt/pip 装在节点上。容器把**程序 + 环境整体打包成镜像**——分发模型变了，但启动方式的规则不变：还是那一份 univ 脚本（8.2），进容器跑，与 host 对照。

### 9.1 镜像准备

`/mnt/rs-nyc2-slurm/hpc/docker/Dockerfile`（NFS 上，各节点就地构建）：

```dockerfile
FROM python:3.12-slim
RUN pip install --no-cache-dir torch numpy --index-url https://download.pytorch.org/whl/cpu
```

```bash
for h in $COMPUTE; do ssh -n root@$h 'docker build -q -t torch-cpu /mnt/rs-nyc2-slurm/hpc/docker/'; done
```

- 镜像在各节点**本地盘**（`/var/lib/docker`），不共享——实测 1.42 GB × 3 台；
- ⚠️ 实测同一 Dockerfile 三台构建出的 **digest 不同**（pip 产物非逐位确定）；真实集群用 registry 固定分发（push 一次、各节点 pull 同一 digest），本集群省掉 registry、各建一份；
- 实测注记：首次构建的 Dockerfile 少写了 numpy（torch 启动时警告 `Failed to initialize NumPy`，脚本不依赖它所以照跑）——上文 Dockerfile 已补上，按此复现无此警告。

### 9.2 容器里跑同一个 AllReduce

`/mnt/rs-nyc2-slurm/hpc/torch_docker.sbatch`——三个**容器特有**的处理都注在脚本里：

```bash
#!/bin/bash
#SBATCH -J torch-docker
#SBATCH -N3 --ntasks=3
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out
# 三个容器特有的处理：
#   --network host  —— 容器共享宿主机网络栈（bridge 的 NAT 下，MASTER_ADDR 会合端口不可达）
#   -e SLURM_PROCID  —— 不带值的 -e 从 docker client 环境"转发"该变量；client 是 srun 的
#                       task，所以每个容器拿到的是自己那个 task 的 PROCID
#   MASTER_ADDR 在脚本层算好传入 —— 容器里没有 scontrol（univ 脚本的推导分支用不了）
FIRST=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
srun docker run --rm --network host \
  -v /mnt/rs-nyc2-slurm:/mnt/rs-nyc2-slurm \
  -e SLURM_PROCID -e SLURM_NTASKS -e MASTER_ADDR=$FIRST -e MASTER_PORT=29500 \
  torch-cpu sh -c 'export RANK=$SLURM_PROCID WORLD_SIZE=$SLURM_NTASKS; \
                   exec python3 /mnt/rs-nyc2-slurm/hpc/torch_allreduce_univ.py'
```

实测（2026-11-20，sbatch 提交）：

```
[launcher=torchrun] torch gloo AllReduce 1GiB x 3 ranks: 6.790 s | algbw 0.16 GB/s | busbw 0.21 GB/s | checksum OK
```

要点：

- **性能与 host 完全一致**（host 版 6.5–6.9 s / 0.21–0.22 GB/s）——`--network host` 下容器共享宿主机网络栈，gloo 的数据路径一点没变；
- **环境契约照常成立**，只是注入路径多绕了 docker 一道：`srun 注入 task 环境 → docker client → -e 转发 → 容器内 sh -c 映射成 RANK/WORLD_SIZE/MASTER_ADDR`；
- `--network host` 是**必需**的，不是优化：bridge 网络的 NAT 下，MASTER_ADDR 会合端口在容器内监听、外部不可达——会合直接失败。这是 HPC 容器的标准做法。

### 9.3 与 host 的差异分析

**1. cgroup：容器在 Slurm 的资源控制之外（结构性）**

两棵不相交的 cgroup 树（实测，起个作业读任务的 `/proc/<pid>/cgroup` 即得）：

```
Slurm 任务：  /system.slice/<节点>_slurmstepd.scope/job_55/step_0/user/task_0   ← host 进程住这
docker 容器：/system.slice/docker-<id>.scope                                    ← 容器住这
             （容器内 /proc/self/cgroup 显示 0::/ —— 它有自己的 cgroup namespace）
```

行为验证（对照 7.4C）：`srun --mem=500M` 里跑 2G 分配——host 版被 cgroup 干净杀掉（`OUT_OF_MEMORY`）；**容器版 2G 分配成功、作业 COMPLETED**，会计照记 `mem=500M`——**记账成了谎言**。原因：Slurm 的限额只作用于它的 task（docker CLI），容器进程是 dockerd 的孩子、在另一棵树上；`--cpus-per-task`、cgroup.conf 的 Constrain* 同理全部失效。

**2. 记账粒度：再退一层**

`56.0` 名为 **docker**——python 是容器的进程、容器是 dockerd 的进程，Slurm 连进程名都看不见。与 7.3 的 `orted`、8.2 的 `torchrun` 是同一模式，**启动器嵌到了第三层**。

**3. 分发模型：从"共享文件系统"变成"镜像"**

host 形态：程序在 NFS（改文件即更新）、环境在节点（apt/pip）；容器形态：**程序 + 环境整体打包**——更新 = 重建/重拉镜像，每节点一份本地盘（1.42 GB × 3）。收益是环境隔离与可复现（host 的 torch 与镜像里的可以不同版本互不干扰）；代价是分发、存储、以及上面两条管理边界的丢失。

**收束**：容器改变的是**环境与分发**，不改变启动方式的规则——srun 仍铺到"每节点一个 docker run"（8.4 谱系表形态② 的变体）、容器内程序仍吃环境契约、数据面依然 0.21 GB/s。在 8.4 的谱系上再加一列"容器化"，规律不变：**每嵌一层，外层管理粒度退一层**——这次换来的对价是环境隔离。

---

[↑ 返回目录](#top)
