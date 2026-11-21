# 自建 Slurm 集群（MI325x8 + B300x8，RoCE） <a id="top"></a>

在 DO 上搭一套异构 GPU 集群：1 个 head + 1 个 CPU 节点（atl1）、2 台 AMD MI325x8、2 台 NVIDIA B300x8（均 sfo2），共 6 台。目标是把 **RoCE fabric**（每节点 8 张以上 mlx5 NIC）用起来，并在此之上跑 Slurm 与分布式训练。

- **写法**：按"可复现"标准——代码块按章节顺序执行即可得到同一套环境；实测数据随节标注；踩过的坑与失败现场都写进对应章节。
- **状态**（按时间顺序）：
  - **11-20**：创建 5 台、eth1 互通验证、RoCE fabric——MI325 双机 7/8 链路（eth5 损坏）、B300 node1 15/15、**node2 RDMA 不可用**（宿主机不在 fabric 上，HTTP 400）。
  - **11-21**：共享存储（Spaces `rs-hpc`@sfo2 + rclone + `/mnt/ds` 挂载，6 台）；Slurm 23.11.4（cpu/amd/nvidia 三分区）+ Docker + PyTorch（cu / cu132 / rocm7.2 三种 wheel）；RDMA 必做项（memlock unlimited、`srun --mpi=pmix`）；追加 rs-hpc-cpu-1（atl1）；GPU↔网卡 NUMA rail 实测（第 5 章）。
  - **11-21（续）**：16 GiB AllReduce 三组对照——AMD fabric RDMA **163.23 GB/s**、AMD eth1 3.36、B300 eth1 1.47（第 6 章）；两实验同机并发。
  - **11-21（续二）**：容器形态——逐项修复四要素后 **162.43 GB/s 追平宿主机基线**（第 7 章）。
  - **后续**：nccl-tests 基线、topology.conf（第 8 章触发条件）、B300 fabric 实验、分布式训练。

| 章 | 内容 |
|---|---|
| [0 约定与变量](#s0) | 机器清单、变量、执行约定 |
| [1 创建机器与基础网络](#s1) | droplet 创建、系统/硬件清点、eth1 连通性、RoCE fabric（1.4 汇总：b300x8-2 RDMA 不可用） |
| [2 共享存储](#s2) | DO Spaces（bucket `rs-hpc`@sfo2）、rclone remote（6 台）、挂载 `/mnt/ds`、验证 |
| [3 Slurm 集群](#s3) | 装包、对时、hosts/跨区域路由、MUNGE、配置（三分区 + GRES）、会计库、启动、验证、RDMA 必做项（memlock + PMIx） |
| [4 PyTorch](#s4) | 宿主机 venv（cu / cu132 / rocm7.2 三种 wheel）、节点直测与 Slurm 隔离验证 |
| [5 资源管理与分配](#s5) | CPU/MEM/GPU/RDMA 四类资源的管理方式、NUMA 亲和（含实测 GPU↔网卡 rail 数据） |
| [6 PyTorch AllReduce 实验](#s6) | 16 GiB × 8 rank：AMD fabric RDMA（163）vs AMD eth1（3.4）vs B300 eth1（1.5）vs 同机并发；机制与坑清单 |
| [7 容器形态 AllReduce](#s7) | docker 透传 GPU+RDMA 的四要素、9→162 GB/s 调查全程、追平宿主机基线 |
| [8 topology.conf](#s8) | 拓扑感知调度：当前为何不配、扩容后怎么写、触发条件 |

## 0. 约定与变量 <a id="s0"></a>

| 机器 | 区域 | 内网 IP | 公网 IP | 规格 | 角色 |
|---|---|---|---|---|---|
| rs-hpc-head | atl1 | 10.128.16.3 | 134.199.203.123 | s-8vcpu-16gb-amd | head：登录 / 管理入口 |
| rs-hpc-cpu-1 | atl1 | 10.128.16.4 | 134.199.203.254 | s-8vcpu-16gb-amd | compute（CPU） |
| rs-hpc-mn-mi325x8-1 | sfo2 | 10.120.0.3 | 159.89.152.154 | gpu-mi325x8-2048gb-fabric-contracted | compute（AMD MI325 × 8） |
| rs-hpc-mn-mi325x8-2 | sfo2 | 10.120.0.5 | 178.128.190.204 | gpu-mi325x8-2048gb-fabric-contracted | compute（AMD MI325 × 8） |
| rs-hpc-mn-b300x8-1 | sfo2 | 10.120.0.11 | 165.227.22.38 | gpu-b300x8-2304gb-fabric-contracted | compute（NVIDIA B300 × 8） |
| rs-hpc-mn-b300x8-2 | sfo2 | 10.120.0.12 | 178.128.0.175 | gpu-b300x8-2304gb-fabric-contracted | compute（NVIDIA B300 × 8；**RDMA 不可用**，见 1.3） |

所有命令从一台"操作机"用 root 通过公网 IP ssh 执行。先把变量定义好，后文直接引用：

```bash
HEAD=134.199.203.123
CPU="134.199.203.254"
MI325="159.89.152.154 178.128.190.204"
B300="165.227.22.38 178.128.0.175"
GPU="$MI325 $B300"
ALL="$HEAD $CPU $GPU"
```

约定：

- IP 是 2026-11-20 创建时的快照，重建后会变，用 `doctl compute droplet list | grep rs-hpc` 按名字重查再更新变量；
- 凡是 `for h in ...; do ssh ...` 的循环，ssh 必须带 `-n`——否则 ssh 会吃掉循环的标准输入，第二轮就断了；
- `DIGITALOCEAN_ACCESS_TOKEN` 等凭证只放环境变量或 doctl 登录态，**不要写进仓库里的任何文件**；
- head、cpu-1 在 atl1（同一个 VPC，10.128.16.0/20 内互通），GPU 节点在 sfo2（VPC 10.120.0.0/20）——两个区域经 **VPC Peering** 内网互通（RTT ~90–100 ms，见 3.3）；GPU 节点之间同 VPC 互通（~1 ms）。

## 1. 创建机器与基础网络 <a id="s1"></a>

本章四步：创建 droplet（1.0）→ 系统与硬件清点 → eth1 连通性（1.1）→ RoCE fabric 配置（1.2 AMD / 1.3 B300），1.4 汇总。

### 1.0 创建

GPU droplet 用 `fabric-contracted` 规格，且**必须指定 `server`**（物理机预分配，不是随机调度）；创建后 IP 记入第 0 章表格：

```bash
create() {   # 用法: create <name> <region> <size> <image-id>
  curl -sS -X POST "https://api.digitalocean.com/v2/droplets" \
    -H "Authorization: Bearer ${DIGITALOCEAN_ACCESS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"name\":\"$1\",\"region\":\"$2\",\"size\":\"$3\",\"image\":$4,
         \"ssh_keys\":[55531023],\"tags\":[\"rs-test\"]}"
}
gpu() {      # 用法: gpu <server> <name> <size> <image-id>（多一个物理机预分配参数）
  curl -sS -X POST "https://api.digitalocean.com/v2/droplets" \
    -H "Authorization: Bearer ${DIGITALOCEAN_ACCESS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d @- <<JSON
{"server":"$1","name":"$2","region":"sfo2","size":"$3","image":$4,
 "ssh_keys":[55531023],"tags":["rs-test"]}
JSON
}
create rs-hpc-head atl1 s-8vcpu-16gb-amd 255376831
create rs-hpc-cpu-1  atl1 s-8vcpu-16gb-amd 255376831
gpu sfo2node2313 rs-hpc-mn-mi325x8-1 gpu-mi325x8-2048gb-fabric-contracted 252246858
gpu sfo2node2327 rs-hpc-mn-mi325x8-2 gpu-mi325x8-2048gb-fabric-contracted 252246858
gpu sfo2node2325 rs-hpc-mn-b300x8-1  gpu-b300x8-2304gb-fabric-contracted 252259884
gpu sfo2node2423 rs-hpc-mn-b300x8-2  gpu-b300x8-2304gb-fabric-contracted 252259884

doctl compute droplet list | grep rs-hpc     # 等 6 台都 active，IP 记入第 0 章表格
```

- **镜像**：head 用 `ubuntu-24-04-x64` 当时的快照；MI325 节点用 DO 的 **Ubuntu AMD AI/ML Ready Image**、B300 节点用 **Ubuntu NVIDIA AI/ML Ready with NVLink**（驱动预装，免自装 ROCm/CUDA）；image id 会随 DO 更新而变，复现时用 `doctl compute image list --public` 按名字重查；
- **SSH key**：id `55531023`（操作机公钥），创建时注入，droplet 一起来就能 `ssh root@`。

**验证（2026-11-20/21 实查）**：6 台 active、均可 ssh：

```bash
for h in $ALL; do ssh -n root@$h 'echo "$(hostname): $(lsb_release -ds) $(uname -r), vcpu=$(nproc), mem=$(free -h | awk "/Mem:/{print \$2}")"'; done
# rs-hpc-head:        Ubuntu 24.04.5 LTS 6.8.0-149-generic, vcpu=8,   mem=15Gi
# rs-hpc-cpu-1:       Ubuntu 24.04.5 LTS 6.8.0-149-generic, vcpu=8,   mem=15Gi
# rs-hpc-mn-mi325x8-1: Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=160, mem=1.2Ti
# rs-hpc-mn-mi325x8-2: Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=160, mem=1.2Ti
# rs-hpc-mn-b300x8-1:  Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=224, mem=3.4Ti
# rs-hpc-mn-b300x8-2:  Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=224, mem=3.4Ti
```

GPU 与网卡清点（RoCE fabric 的本钱，1.2 / 1.3 的起点）：

```bash
ssh -n root@165.227.22.38 'nvidia-smi --query-gpu=name --format=csv,noheader | sort | uniq -c'
#       8 NVIDIA B300 SXM6 AC            # B300 节点：8 GPU

ssh -n root@159.89.152.154 'rocm-smi --showproductname --csv | tail -n +2 | wc -l'
# 8                                    # MI325 节点：8 GPU（gfx942，MI300/MI325 同代）

for h in $GPU; do ssh -n root@$h 'ls /sys/class/net | grep -v -e lo -e docker0 | while read e; do
  echo "$e $(ethtool -i $e 2>/dev/null | awk "/^driver/{print \$2}") $(cat /sys/class/net/$e/operstate)"; done'; done
# MI325 节点：eth0/eth1 virtio_net up；eth2..eth9 共 8 张 mlx5_core，全部 down（未配 fabric）
# B300  节点：eth0/eth1 virtio_net up；eth2..eth17 共 16 张 mlx5_core，全部 down（未配 fabric）
```

- **eth0**（公网）/ **eth1**（VPC）是 virtio 虚拟网卡，mlx5 是直通到虚机的物理 RoCE 网卡——**创建后默认全是 down**（无 IP、无 MTU 配置），1.2 / 1.3 用 netplan 把 fabric 拉起来。

### 1.1 eth1（VPC）连通性验证

4 台 GPU 节点同一 VPC，eth1 互 ping 应全通（`-I eth1` 强制走 VPC 口，不走公网）：

```bash
for h in $GPU; do ssh -n root@$h 'for t in 10.120.0.3 10.120.0.5 10.120.0.11 10.120.0.12; do
  ping -c 2 -W 2 -I eth1 -q $t >/dev/null && echo "$t OK" || echo "$t FAIL"; done'; done
```

实测（2026-11-20）：**16/16 全 OK**，跨节点 RTT 0.5–1.7 ms（MI325 ↔ B300 同样无差异）。

⚠️ **坑**：初次实测 ping 全 FAIL——云防火墙入站只放行了 `tcp ← 10.0.0.0/8`，**没放行 ICMP**（只允许 10.0.0.0/24 和两个单点，10.120.0.x 不在其中）。此时 TCP 实际是通的（可用 `bash -c "cat </dev/null >/dev/tcp/<内网IP>/22"` 验证）——**"ping 不通"≠"网络不通"，先分清协议再下结论**。修复：给防火墙入站加 `icmp ← 10.0.0.0/8`。

### 1.2 RoCE fabric 配置（2 台 AMD）

mlx5 直通网卡默认 down，用 netplan 逐口配 IP + MTU 4200 拉起来。IP 约定：**每张网卡一个 /24**（192.168.52–59.0/24，对应 eth2–eth9），mi325x8-1 用 .101、mi325x8-2 用 .102。配置文件 [advanced/90-roce-fabric-node1.yaml](advanced/90-roce-fabric-node1.yaml) / [advanced/90-roce-fabric-node2.yaml](advanced/90-roce-fabric-node2.yaml)（两者只差 IP 末段）：

```bash
scp -q advanced/90-roce-fabric-node1.yaml root@159.89.152.154:/etc/netplan/90-roce-fabric.yaml   # mi325x8-1
scp -q advanced/90-roce-fabric-node2.yaml root@178.128.190.204:/etc/netplan/90-roce-fabric.yaml # mi325x8-2
for h in $MI325; do ssh -n root@$h 'chmod 600 /etc/netplan/90-roce-fabric.yaml && netplan apply'; done
```

验证（从 node1 逐口 ping 对端同网段的 .102）：

```bash
ssh -n root@159.89.152.154 'for n in 2 3 4 5 6 7 8 9; do
  ping -c 3 -W 2 -q -I eth$n 192.168.$((n+50)).102 >/dev/null && echo "eth$n OK" || echo "eth$n FAIL"; done'
```

实测（2026-11-20）：**7/8 条链路通**，RTT 0.12–0.16 ms，全部 8 口 MTU 4200、operstate up（mlx5 400Gbps）。

- **eth5（192.168.55.0/24）一对不通**：双侧 L1 均 up（400G、LINK_UP），但双向零流量、node2 侧 RX 计数为 0（连组播都收不到）——问题在 fabric/接线侧，不是系统配置。当前边界：MI325 之间可用 fabric 链路为 eth2/3/4/6/7/8/9 共 7 条。

### 1.3 RoCE fabric 配置（2 台 B300）：node1 成功，node2 RDMA 不可用

B300 节点用 DO 官方的 rail-optimized fabric 方案（[advanced/gen-netplan.sh](advanced/gen-netplan.sh)）：从 metadata 端点拿本机 NIC 清单，生成 VRF + 每口一个 fd02::/64 IPv6 地址 + 到叶交换机（`::2`）的 on-link 汇总路由，写入 `/etc/netplan/90-rdma.yaml` 并 apply——**IP 由 metadata 按 GUID 下发，不手写**：

```bash
for h in $B300; do scp -q advanced/gen-netplan.sh root@$h:/root/gen-netplan.sh; done
for h in $B300; do ssh -n root@$h 'bash /root/gen-netplan.sh && chmod 600 /etc/netplan/90-rdma.yaml'; done
```

**b300x8-1 ✅**：配出 15 条 fabric NIC（eth2–4、eth6–17，每口一个 VRF）。eth5 不在其中（metadata 未下发）、mlx5_16–19 无 netdev 被跳过——16 张 mlx5 不是全接 fabric。验证（逐口 ping6 叶侧下一跳）：

```bash
ssh -n root@165.227.22.38 'for e in eth2 eth3 eth4 eth6 eth7 eth8 eth9 eth10 eth11 eth12 eth13 eth14 eth15 eth16 eth17; do
  hop=$(ip -o addr show $e | awk "/fd02/{print \$4}" | sed "s/::1\/64/::2/")
  ping -6 -c 2 -W 2 -q -I $e $hop >/dev/null && echo "$e OK" || echo "$e FAIL"; done'
```

实测（2026-11-20）：**15/15 全 OK**（到各自叶交换机）。

**b300x8-2 ❌ RDMA NIC 不可用**：metadata 端点返回 **HTTP 400 "hypervisor is not on a rail-optimized GPU fabric"**（重试一致）——宿主机（sfo2node2423）不在 GPU fabric 上，脚本按设计拒绝配置，系统层面无解。当前边界：**B300 的 fabric 只有 b300x8-1 单机可用**；b300x8-2 节点间通信只能走 VPC（eth1）。

### 1.4 小结：fabric 状态

| 节点 | fabric 状态 | 说明 |
|---|---|---|
| mi325x8-1 | ✅ 7/8 | eth5 一对不通（L1 up 但零流量，fabric/接线侧） |
| mi325x8-2 | ✅ 7/8 | 同上；可用口 eth2/3/4/6/7/8/9 |
| b300x8-1 | ✅ 15/15 | 全部到叶交换机通（metadata 方案，eth5/部分 mlx5 本就不接 fabric） |
| b300x8-2 | ❌ 0 | **RDMA 不可用**：宿主机不在 fabric 上（HTTP 400），只能走 VPC |

两种方案的取舍：MI325 用**手写 IPv4 /24**（每口一个网段、点对点直连假设）；B300 用 **DO 官方 metadata 方案**（VRF + fd02:: IPv6 + 叶侧路由，IP 按 GUID 下发）——后者是 rail-optimized fabric 的正确形态，AMD 节点若也在 fabric 元数据覆盖范围内应优先用它。

---

[↑ 返回目录](#top)

## 2. 共享存储（DO Spaces） <a id="s2"></a>

用 **DO Spaces**（S3 兼容对象存储）当共享存储：bucket `rs-hpc`（已存在，sfo2 区域，与 GPU 节点同城，端点 RTT ~2 ms）。访问层用 rclone（apt 装，`lsd` / `cat` / `rcat` / `copy` / `sync` 即够用）；remote 名 `ds`，命令形如 `ds:rs-hpc/<path>`；再挂成本地目录 `/mnt/ds`（systemd 管理）。定位：放数据集、模型、日志等大文件；**不是 POSIX 文件系统**（2.3 末的边界）。

### 2.1 配置 rclone remote（6 台同一份）

key 从操作机环境变量注入节点，只进节点的 `rclone.conf`（600），**不写进仓库里的任何文件**：

```bash
for h in $ALL; do ssh -n root@$h "apt-get install -y rclone >/dev/null && mkdir -p /root/.config/rclone && umask 077
printf '%s\n' '[ds]
type = s3
provider = DigitalOcean
access_key_id = $AWS_ACCESS_KEY_ID
secret_access_key = $AWS_SECRET_ACCESS_KEY
region = sfo2
endpoint = https://sfo2.digitaloceanspaces.com
bucket_acl = private' > /root/.config/rclone/rclone.conf
chmod 600 /root/.config/rclone/rclone.conf
rclone listremotes"; done        # 每台应输出 ds:
```

（先在操作机 `source ~/.do-spaces-credentials` 再执行——`$AWS_*` 在操作机本地展开后随 ssh 命令串传走，远端不需要环境变量。）

### 2.2 remote 验证（2026-11-21 实测全通）

```bash
ssh -n root@134.199.203.123 'rclone lsd ds: | grep rs-hpc'          # 列 bucket
echo "hello from $(hostname) $(date -u)" | rclone rcat ds:rs-hpc/_test-head.txt   # 在各节点同理
rclone cat ds:rs-hpc/_test-head.txt
```

实测：head 写 → mi325x8-1 读、反写 → b300x8-1 读、反写 → head 读，内容逐级一致（测试文件已清理）。

### 2.3 挂载 `/mnt/ds`（rclone mount，6 台）

任何一台写文件，其他台几秒内可读。装 fuse3（防御性：内核 fuse 内置、`/dev/fuse` 通常已由 udev 建好；保留这步为别的镜像兜底）+ systemd 服务：

```bash
for h in $ALL; do ssh -n root@$h 'apt-get install -y fuse3 >/dev/null
  mkdir -p /mnt/ds
  cat > /etc/systemd/system/rclone-ds.service <<UNIT
[Unit]
Description=rclone mount ds:rs-hpc -> /mnt/ds
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/bin/rclone mount ds:rs-hpc /mnt/ds --vfs-cache-mode writes --vfs-write-back 1s --dir-cache-time 5s --umask 022 --allow-non-empty --log-level INFO
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload && systemctl enable --now rclone-ds'; done
```

- `--vfs-cache-mode writes`：写缓存，文件关闭后分块上传；`--vfs-write-back 1s`：关闭文件 1 秒后开始上传；`--dir-cache-time 5s`：读端目录列表 5 秒刷新——"别的机器多快看到新文件"的主因（合计 ~2–6 s）。

**验证（2026-11-21 实测）**：6 台 `systemctl is-active rclone-ds` 全 active、`mount | grep /mnt/ds` 各 1 条 fuse.rclone 挂载；跨机器可见性——6 台各写 `/mnt/ds/quick-$(hostname).txt`，12 s 后任一台能看到全部 6 个文件、跨节点读回内容一致（测试文件已清理）。

手工测试命令（在任一节点上执行；2026-11-21 实测全通，测试文件已清理）：

```bash
# 1) 挂载与服务状态（每台应 active + 1 条 fuse.rclone）
systemctl is-active rclone-ds
mount | grep /mnt/ds
# ds:rs-hpc on /mnt/ds type fuse.rclone (rw,nosuid,nodev,relatime,user_id=0,group_id=0)

# 2) 跨节点可见性：A 台写 → 等 ~2–7 s → B 台读（write-back 1s + 目录缓存 5s 的合计）
echo "hi from $(hostname) $(date -u)" > /mnt/ds/t1.txt     # A 台
cat /mnt/ds/t1.txt                                          # B 台，内容应一致

# 3) 目录列表 + bucket 对象数/总大小（remote 视角，绕过挂载缓存）
ls /mnt/ds/
rclone size ds:rs-hpc

# 4) 大文件顺序写读（dd 的"完成"只代表写进本地 VFS 缓存，上传在后台）
dd if=/dev/zero of=/mnt/ds/dd-test.bin bs=1M count=512
rclone cat ds:rs-hpc/dd-test.bin | wc -c    # 上传完后远端读，应回 536870912

# 清理
rm /mnt/ds/t1.txt /mnt/ds/dd-test.bin
```

边界（与对象存储的本性一致）：

- **没有跨机器文件锁**：挂载目录不是分布式文件系统，多台并发写同一个文件会互相覆盖；约定"一个文件一台机器写"；
- 小读写每次都是一次 S3 请求，批量搬大数据用 `rclone copy` / `sync`（2.1 的 remote 直连），不走挂载路径；4) 里 dd 的带宽读数（实测 ~1.3 GB/s）是 **VFS 缓存速度，不是 S3 上传带宽**——真实上传速率看 `journalctl -u rclone-ds`。

---

[↑ 返回目录](#top)

## 3. Slurm 集群 <a id="s3"></a>

> **状态**：3.1–3.7 已于 2026-11-21 全部执行并验证通过（6 台 23.11.4，cpu / amd / nvidia 三分区 idle，GRES 与 cgroup 设备隔离、memlock、PMIx 实测正常）。

角色与分区：

| 机器 | 角色 | 规格 | 分区 |
|---|---|---|---|
| rs-hpc-head | head：slurmctld + slurmdbd + MariaDB | 8C / 16GB | — |
| rs-hpc-cpu-1 | CPU compute | 8C / 16GB | cpu |
| rs-hpc-mn-mi325x8-1/2 | GPU compute（AMD MI325 ×8） | 160C / 1.2TB | amd |
| rs-hpc-mn-b300x8-1/2 | GPU compute（NVIDIA B300 ×8） | 224C / 3.4TB | nvidia |

按 GPU 厂商分分区（amd / nvidia）：作业镜像依赖 ROCm 或 CUDA 栈，混分区 `--gpus` 无从选择。**跨区域**：slurmctld 在 atl1，GPU 节点在 sfo2，RTT ~90–100 ms——低频协议不受影响；跨区 srun 启动 ~0.6 s 量级，通信密集型作业同分区（同区域）内跑。

总流程：装包 → 对时 → hosts → MUNGE key → 配置分发 → 会计库 → 启动 → 验证 → RDMA 必做项。

### 3.1 装包

| 角色 | 包 |
|---|---|
| head | `chrony munge slurmctld slurmdbd mariadb-server libpmix2t64` |
| cpu-1 / MI325×2 | `chrony munge slurmd slurm-client libpmix2t64 docker.io`（AMD 镜像**没有**预装 docker，实测确认） |
| B300×2 | `chrony munge slurmd slurm-client libpmix2t64`（镜像预装 docker 29.1.3 + nvidia-container-toolkit，实测确认） |

```bash
ssh -n root@$HEAD 'apt-get update -qq && apt-get install -y chrony munge slurmctld slurmdbd mariadb-server libpmix2t64'
ssh -n root@134.199.203.254 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64 docker.io'
for h in $MI325; do ssh -n root@$h 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64 docker.io'; done
for h in $B300;  do ssh -n root@$h 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64'; done
```

- 两个包名坑（24.04 实测通用）：**没有 `munge-tools` 包**；**`libpmix2t64` 必须另装**——不装 slurmctld 报 `can not load PMIx library`，`srun` 起不了步骤；
- 6 台版本必须一致（实测均 23.11.4）；装完 munge 自动 active、slurmd 为 failed（没有 slurm.conf，正常，3.5 后拉起）。

### 3.2 对时（6 台）

MUNGE 票据只活 300 秒，时钟漂几秒认证就失败：

```bash
for h in $ALL; do ssh -n root@$h 'systemctl disable --now systemd-timesyncd; systemctl enable --now chrony'; done
```

### 3.3 /etc/hosts 与跨区域路由

MUNGE 与 Slurm 按主机名识别节点，各机器解析结果必须一致；跨区域经 **VPC Peering**（atl1↔sfo2，`doctl vpcs peerings list` 可查）走内网 IP：

```bash
for h in $ALL; do ssh -n root@$h 'cp --update=none /etc/hosts /etc/hosts.bak-pre-slurm; sed -i "/^127\.0\.1\.1 /d" /etc/hosts
grep -q rs-hpc-mn-b300x8-2 /etc/hosts || cat >> /etc/hosts <<EOF
10.128.16.3  rs-hpc-head
10.128.16.4  rs-hpc-cpu-1
10.120.0.3   rs-hpc-mn-mi325x8-1
10.120.0.5   rs-hpc-mn-mi325x8-2
10.120.0.11  rs-hpc-mn-b300x8-1
10.120.0.12  rs-hpc-mn-b300x8-2
EOF
getent hosts rs-hpc-head rs-hpc-mn-b300x8-1'; done
```

⚠️ **坑（实测）**：DO 自动下发的跨区域路由 `10.0.0.0/8 via <eth1 网关>` **不在 netplan 里**——跑过 `netplan apply`（1.2/1.3 的 fabric 配置）的节点会被冲掉这条路由，跨区域全断（同 VPC 内网不受影响，所以 sfo2 节点互 ping 正常、head ping 不通才发现）。修复：持久化到 netplan（受影响节点各一份）后重新 apply：

```bash
for h in $MI325 165.227.22.38; do ssh -n root@$h 'cat > /etc/netplan/91-vpc-route.yaml <<EOF
network:
  version: 2
  ethernets:
    eth1:
      routes:
      - to: "10.0.0.0/8"
        via: 10.120.0.1
EOF
chmod 600 /etc/netplan/91-vpc-route.yaml && netplan apply'; done
```

验证：head ↔ GPU 节点互 ping 通（实测 RTT ~90–100 ms）。

### 3.4 同步 MUNGE key

所有节点同一份 `/etc/munge/munge.key`，操作机管道中转（key 不落操作机磁盘）：

```bash
ssh -n root@$HEAD 'systemctl enable --now munge'
for h in $CPU $MI325 $B300; do
  ssh -n root@$HEAD 'cat /etc/munge/munge.key' | ssh root@$h 'cat > /etc/munge/munge.key
    chown munge:munge /etc/munge/munge.key && chmod 400 /etc/munge/munge.key
    systemctl restart munge'      # 注意接收端 ssh 不要带 </dev/null——stdin 是 key 本身
done
# 跨节点验票（head 签、各节点验），每行应 Success (0)
for h in $CPU $MI325 $B300; do
  printf "%s: " $h; ssh -n root@$HEAD 'munge -n' | ssh root@$h 'unmunge | grep STATUS'
done
```

### 3.5 配置（写一份、分发全部）

4 个文件：`slurm.conf` + `cgroup.conf`（6 台相同）、`gres.conf`（**head + 4 GPU 节点**，CPU 节点放了会 fatal）、`slurmdbd.conf`（仅 head）。

`slurm.conf` 要点（完整文件见 [advanced/slurm/](advanced/slurm/)）：

```
ClusterName=rs-hpc-adv            # 事后改名要清 state 与会计库，一开始起好
SlurmctldHost=rs-hpc-head         # /etc/hosts 里的主机名（3.3）
LaunchParameters=disable_send_gids  # 节点本地解析用户组（docker 组）
PropagateResourceLimitsExcept=MEMLOCK  # memlock 不从提交者传播（RDMA 必做，3.7）
SelectType=select/cons_tres        # 跟踪 GRES 必须 cons_tres
GresTypes=gpu                      # 类型名是 gpu，不是 nvidia/amd
AccountingStorageTRES=gres/gpu     # sacct 记录 GPU
AccountingStorageHost=rs-hpc-head  # 会计：ctld → dbd → MariaDB 都在 head

# 节点（实测拓扑；RealMemory 留余量防 cgroup OOM；NodeName 必须显式，不能方括号 hostlist）
NodeName=rs-hpc-cpu-1        CPUs=8   RealMemory=15000  Sockets=1 CoresPerSocket=8   ThreadsPerCore=1
NodeName=rs-hpc-mn-mi325x8-1 CPUs=160 RealMemory=1250000 Sockets=2 CoresPerSocket=80  ThreadsPerCore=1 Gres=gpu:8
NodeName=rs-hpc-mn-mi325x8-2 CPUs=160 RealMemory=1250000 Sockets=2 CoresPerSocket=80  ThreadsPerCore=1 Gres=gpu:8
NodeName=rs-hpc-mn-b300x8-1  CPUs=224 RealMemory=3500000 Sockets=2 CoresPerSocket=112 ThreadsPerCore=1 Gres=gpu:8
NodeName=rs-hpc-mn-b300x8-2 CPUs=224 RealMemory=3500000 Sockets=2 CoresPerSocket=112 ThreadsPerCore=1 Gres=gpu:8

# 分区（GPU 分区 DefMemPerCPU 覆盖全局：1250000/160≈7500、3500000/224≈15000）
PartitionName=cpu    Nodes=rs-hpc-cpu-1 Default=YES MaxTime=24:00:00
PartitionName=amd    Nodes=rs-hpc-mn-mi325x8-1,rs-hpc-mn-mi325x8-2 DefMemPerCPU=7500 MaxTime=24:00:00
PartitionName=nvidia Nodes=rs-hpc-mn-b300x8-1,rs-hpc-mn-b300x8-2     DefMemPerCPU=15000 MaxTime=24:00:00
```

`cgroup.conf`（6 台，cgroup v2）：

```
CgroupPlugin=cgroup/v2
ConstrainCores=yes       # 作业独占绑定的核
ConstrainRAMSpace=yes    # 内存超申请量只杀作业自己
ConstrainDevices=yes     # 按 GRES 限制设备可见性
```

`gres.conf` 的两类写法（每卡一行；**GPU 实测拓扑**：0–3 在 socket0、4–7 在 socket1）：

- **B300**：`NodeName=rs-hpc-mn-b300x8-1 Name=gpu File=/dev/nvidia0 Cores=0-111`（nvidia0–3 用 0-111，nvidia4–7 用 112-223，两台同理）；
- **MI325**：`File=/dev/dri/renderD129 Cores=0-79 Flags=amd_gpu_env`——**必须带 `File=`**（写数量会被忽略、节点 INVAL+DRAIN）；render 设备映射查法 `ls -l /dev/dri/by-path | grep -E '0000:(83|8b|93|9b|a3|ab|b3|bb):00.0-render'`（bus 来自 `rocm-smi --showbus`）→ renderD129,137,145,153（socket0）、161,169,177,185（socket1）；`Flags=amd_gpu_env` 让 Slurm 注入 `ROCR_VISIBLE_DEVICES`。注意 MI325 上 renderD 有 50+ 个（另有 XCP 平台设备），只取 GPU 的 8 个。

`slurmdbd.conf`（仅 head，属主 slurm:slurm、600）：

```
DbdPort=6819
AuthType=auth/munge
StorageType=accounting_storage/mysql
StorageHost=localhost
StorageUser=slurm
StoragePass=rs-hpc-adv-2026
StorageLoc=slurm_acct_db
SlurmUser=slurm
```

分发与一致性校验：

```bash
for h in $ALL; do scp -q slurm.conf cgroup.conf root@$h:/etc/slurm/; done
for h in $HEAD $GPU; do scp -q gres.conf root@$h:/etc/slurm/; done      # head + 4 GPU 节点
scp -q slurmdbd.conf root@$HEAD:/etc/slurm/
ssh -n root@$HEAD 'chown slurm:slurm /etc/slurm/slurmdbd.conf && chmod 600 /etc/slurm/slurmdbd.conf'
for h in $ALL; do ssh -n root@$h 'echo $(hostname) $(md5sum /etc/slurm/slurm.conf | cut -c1-8)'; done   # 6 台应同
```

### 3.6 会计库、启动、验证

```bash
# 会计库（仅 head；库名/账号/密码与 slurmdbd.conf 一致）
ssh -n root@$HEAD 'systemctl enable --now mariadb
mysql <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS "slurm"@"localhost" IDENTIFIED BY "rs-hpc-adv-2026";
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO "slurm"@"localhost";
FLUSH PRIVILEGES;
SQL
mkdir -p /var/lib/slurm/slurmdbd && chown slurm:slurm /var/lib/slurm/slurmdbd
systemctl enable --now slurmdbd && systemctl enable --now slurmctld'   # 先 dbd 后 ctld
for h in $CPU $MI325 $B300; do ssh -n root@$h 'systemctl enable --now slurmd'; done
```

验证（2026-11-21 实测）：

```
$ sinfo
PARTITION AVAIL  TIMELIMIT  NODES  STATE NODELIST
cpu*         up 1-00:00:00      1   idle rs-hpc-cpu-1
amd          up 1-00:00:00      2   idle rs-hpc-mn-mi325x8-[1-2]
nvidia       up 1-00:00:00      2   idle rs-hpc-mn-b300x8-[1-2]

$ scontrol show node rs-hpc-mn-b300x8-1 | grep Gres          # GPU 节点均 gpu:8(S:0-1)
$ srun -p nvidia --gpus=2 sh -c 'echo $CUDA_VISIBLE_DEVICES; nvidia-smi -L | head -2' </dev/null
CUDA_VISIBLE_DEVICES=0,1
$ srun -p amd --gpus=2 sh -c 'echo $ROCR_VISIBLE_DEVICES' </dev/null
ROCR_VISIBLE_DEVICES=0,1
```

- AMD 节点注入的是 `ROCR_VISIBLE_DEVICES`（`HIP_`/`HSA_` 为空）；
- 经 `ssh root@$HEAD bash -s` 喂脚本时每个 srun 要加 `</dev/null`（srun 吃 stdin）；
- 改 gres.conf / 节点定义要重启 slurmctld 与 slurmd（reconfigure 不够）。

### 3.7 RDMA 作业的两项必做：memlock 与 PMIx

本集群有真实 RoCE 网卡，RDMA 作业（NCCL / MPI 注册内存）起不来的头两个原因是 memlock 太小和 PMIx 缺库（原理见 [rdma-concepts.md](rdma-concepts.md) 第 4 章）。两处都配：

**1) memlock——缺一不可的两级**：slurmd 的 `LimitMEMLOCK` 是继承基线；`PropagateResourceLimitsExcept=MEMLOCK` 防止提交者的值覆写它。

```bash
# a. slurmd drop-in（5 台 compute），然后重启 slurmd（不会杀在跑的作业）
for h in $CPU $MI325 $B300; do ssh -n root@$h 'mkdir -p /etc/systemd/system/slurmd.service.d
cat > /etc/systemd/system/slurmd.service.d/memlock.conf <<EOF
[Service]
LimitMEMLOCK=infinity
EOF
systemctl daemon-reload && systemctl restart slurmd && systemctl show slurmd -p LimitMEMLOCK'; done
# 每台应输出 LimitMEMLOCK=infinity

# b. slurm.conf 加一行（全 6 台分发后 scontrol reconfigure）——已含在 3.5 的 slurm.conf 摘要里
PropagateResourceLimitsExcept=MEMLOCK
```

**2) PMIx**：`libpmix2t64` 已在 3.1 装齐，验证启动路线可用。

**验证（2026-11-21 实测全通）**：

```
$ srun -p cpu -n1 bash -c 'ulimit -l' </dev/null          # cpu / amd / nvidia 三个分区均 unlimited
unlimited
$ srun -p nvidia -N2 --ntasks=2 --mpi=pmix --gpus=2 bash -c 'echo $PMIX_NAMESPACE $PMIX_RANK' </dev/null
task 0 on rs-hpc-mn-b300x8-1: slurm.pmix.15.0 0          # 跨节点 step 正常创建、PMIx 环境注入
task 1 on rs-hpc-mn-b300x8-2: slurm.pmix.15.0 1
$ srun -p amd -N2 --ntasks=2 --mpi=pmix --gpus=2 ...      # amd 分区同样通过
```

- `PMIX_NAMESPACE=slurm.pmix.<作业>.<step>`、`PMIX_RANK` 与 `SLURM_PROCID` 一致——与 [pmix-concepts.md](pmix-concepts.md) 第 6 章的 slurmstepd 内嵌服务端形态一致；
- 未做：真实 MPI 程序（节点未装 OpenMPI）、`nccl-tests` 跨 fabric 基线、`topology.conf` 拓扑感知调度（见第 8 章）。

---

[↑ 返回目录](#top)

## 4. PyTorch（宿主机 venv） <a id="s4"></a>

> **状态**：2026-11-21 于 5 台计算节点安装并验证。直接装宿主机独立 venv（不放 `/mnt/ds`——S3 挂载小文件慢，不适合放 Python 环境）。

### 4.1 版本选择

| 节点 | 分区 | 版本 | wheel 来源 | venv |
|---|---|---|---|---|
| cpu-1 | cpu | `2.15.0+cpu` | `https://download.pytorch.org/whl/cpu` | `/opt/torch-2.15.0` |
| B300×2 | nvidia | `2.15.0+cu132`（CUDA 13.2） | PyPI 默认源（Linux x86_64 默认 wheel 即 cu132 构建） | `/opt/torch-2.15.0` |
| MI325×2 | amd | `2.14.1+rocm7.2`（HIP 7.2.53211） | `https://download.pytorch.org/whl/rocm7.2` | `/opt/torch-2.14.1` |

- **AMD 不是 2.15.0**：官方尚无 2.15.0 的 ROCm wheel，rocm7.2 源最新 2.14.1；节点驱动是 amdgpu-dkms 7.1.3，wheel 自带 7.2 用户态库，**实测可用**（MI325 与 MI300X 同为 gfx942，rocm7.2 wheel 直接支持）；
- NVIDIA 驱动 580.196.07 + cu132 wheel，实测可用；
- 以后升级先查源：`pip index versions torch --index-url https://download.pytorch.org/whl/<cpu|cu132|rocm7.2>`。

### 4.2 安装与验证

```bash
# 5 台 compute 各建 venv（Python 3.12，PEP 668 要 venv；镜像未带 ensurepip 的先装 python3.12-venv）
install() {   # 用法: install <venv> <pip 参数...>
  v=$1; shift
  python3 -m venv $v && $v/bin/pip install -q --upgrade pip && $v/bin/pip install -q "$@"
}
ssh -n root@134.199.203.254 "$(declare -f install); install /opt/torch-2.15.0 torch==2.15.0 --index-url https://download.pytorch.org/whl/cpu"
for h in $B300;  do ssh -n root@$h "$(declare -f install); install /opt/torch-2.15.0 torch==2.15.0"; done                    # PyPI 默认源（cu132）
for h in $MI325; do ssh -n root@$h "$(declare -f install); install /opt/torch-2.14.1 torch==2.14.1 --index-url https://download.pytorch.org/whl/rocm7.2"; done
```

验证一（节点直测，4096×4096 matmul 逐卡）：cpu `2.15.0+cpu` 8 线程 OK；MI325×2 `hip 7.2.53211`、各 8 张卡 matmul 全 OK；B300×2 `cuda 13.2`、各 8 张 B300 matmul 全 OK。

验证二（Slurm 作业里，cgroup 设备隔离在 torch 层同样生效）：

```
$ srun -p nvidia --gpus=2 /opt/torch-2.15.0/bin/python -c 'import torch; print(torch.cuda.device_count())' </dev/null
2                                        # 只看到分到的卡
$ srun -p nvidia -n1     /opt/torch-2.15.0/bin/python -c '...' </dev/null
0                                        # 不申请 GPU：0 张（amd 分区同理，用 /opt/torch-2.14.1）
$ sacct -X -o JobID,Partition,AllocTRES%40,State | tail -3
2   nvidia  billing=1,cpu=1,gres/gpu=2,mem=15000M,node=1  COMPLETED
3   amd     billing=1,cpu=1,gres/gpu=2,mem=7500M,node=1   COMPLETED
```

使用：作业里写完整解释器路径，脚本/数据放 `/mnt/ds`，**两个分区环境不同**（CUDA 与 ROCm 不混用），按分区选 venv；没装 numpy（torch 不依赖；那个 `device=torch.device("cpu")` 告警的解读见 6.7-8）。

---

[↑ 返回目录](#top)

## 5. 资源管理与分配：CPU / MEM / GPU / RDMA 与 NUMA 亲和 <a id="s5"></a>

> 本章是本集群"怎么申请资源、谁能管到哪一层"的总账。原理出处：GRES / cgroup / NUMA 见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 1–4 章，RDMA 见 [rdma-concepts.md](rdma-concepts.md)；带"实测"的均为 2026-11-21 在本集群跑出的。

### 5.1 总览：四类资源，两种管法

| 资源 | Slurm 怎么管 | 申请写法 | 越界后果 |
|---|---|---|---|
| **CPU** | 记账 + cgroup `cpuset` 强制（`ConstrainCores`） | `--cpus-per-task` / `--cpus-per-gpu` | 进程调度不到别的核（不报错） |
| **MEM** | 记账 + cgroup `memory.max` 强制（`ConstrainRAMSpace`） | `--mem`（默认按核：`DefMemPerCPU`） | 回收后 OOM kill，只杀本作业 |
| **GPU** | GRES 记账 + cgroup 设备白名单强制（`ConstrainDevices`） | `--gpus` / `--gpus-per-node` / `--gpus-per-task` | open 设备文件被拒（EPERM），nvidia-smi `No devices found` |
| **RDMA** | **不做 GRES**：整机独占随节点走，选卡交给 NCCL/UCX | `--gpus-per-node=8` 或 `--exclusive` | 无隔离——依赖"整机独占"的约定 |

三条总原则（实测贯穿验证过）：

- **cgroup 只限制、不选择**：给哪些核/卡是调度器（`cons_tres`）算的，cgroup 负责强制；`task/affinity` 再做作业内部的绑定；
- **环境变量是软约定，cgroup 是硬隔离**：`CUDA_/ROCR_VISIBLE_DEVICES` 用户可以 unset，但设备文件 open 不了就是用不了；
- **RDMA 的分工**：Slurm 管"放到哪台机器 + 运行环境（memlock/PMIx，3.7）"，"走哪块网卡"由 NCCL 按 PCIe 拓扑自选（5.5）。

### 5.2 CPU：申请维度与核绑定

| 申请 | 含义 | 默认 |
|---|---|---|
| `--ntasks` / `--ntasks-per-node` | 进程面：起几个任务 | 1 |
| `--cpus-per-task` (`-c`) | 每任务几个核 | 1 |
| `--cpus-per-gpu` | 每 GPU 配几个核（GPU 作业推荐写法） | — |

- 每分区 `DefMemPerCPU`：cpu=1800 / amd=7500 / nvidia=15000——**内存随核走**，要大内存要么加核要么显式 `--mem`；
- 多 GPU 作业的推荐组合（保证核跟卡同 socket）：`--gpus=N --cpus-per-gpu=K --gres-flags=enforce-binding`。

实测（amd 分区，`--gpus=2 --cpus-per-gpu=4`）：

| 选项 | 分到的卡（open renderD） | 分到的核 |
|---|---|---|
| 默认 | renderD129, 137（socket0） | 0-7（socket0，碰巧同 NUMA） |
| `--gres-flags=enforce-binding` | renderD161, 169（socket1） | **80-87（socket1）**——卡和核强制同 NUMA |

nvidia 分区同理（`enforce-binding` 后核 112-119 配 numa1 的物理卡；注意 `CUDA_VISIBLE_DEVICES=0,1` 是 **cgroup 内相对编号**，不代表物理 0/1 号卡——验证用 `nvidia-smi` 或 open 设备文件）。

### 5.3 MEM：默认值、硬限与 NUMA 绑定

- 不写 `--mem` 时按核分配（`DefMemPerCPU` × 核数），`sacct` 的 `AllocTRES` 可核对；显式 `--mem` 覆盖；
- `memory.max` 写在作业 cgroup 层（`...slurmstepd.scope/job_<id>/`），**不在 task 叶子层**（叶子读是 `max`，别被骗——[cgroup-concepts](cgroup-concepts.md) 与实测一致）；超限 OOM 只杀本作业（`OUT_OF_MEMORY`，`sacct` 留痕）；
- **cgroup 不管内存放在哪个 NUMA**：`cpuset.mems` 不收窄，要内存跟核同 NUMA 必须显式 `--mem-bind=local`。实测（amd）：

| 选项 | `numactl --show` |
|---|---|
| 默认 | `policy: default`，`membind: 0 1`（未绑定） |
| `--mem-bind=local` | `policy: bind`，`membind: 1`（跟核同 NUMA） |

### 5.4 GPU：GRES 全链路（两层隔离）

配置三处：`slurm.conf`（`GresTypes=gpu` + 节点行 `Gres=gpu:8`）→ `gres.conf`（每卡一行 `File=` + `Cores=` + `Flags`，见 3.5）→ `cgroup.conf`（`ConstrainDevices=yes`）。运行时两层：

| 层 | 手段 | 性质 |
|---|---|---|
| 便利层 | `CUDA_VISIBLE_DEVICES` / `ROCR_VISIBLE_DEVICES`（由 `Flags=` 决定） | 软约定：可在作业内 unset/改小，**改不出分到的范围** |
| 强制层 | cgroup 设备白名单（eBPF，按 `File=` 的 major:minor） | 只放行分到的卡；不申请 GPU 的作业 `No devices found` |

申请语义：`--gpus=N`（作业总量）/ `--gpus-per-node` / `--gpus-per-task`；任务↔卡映射用 `--gpus-per-task=1`（一任务一卡，物理隔离）或 `--gpu-bind=map_gpu:...`（显式重排）。记账要 `AccountingStorageTRES=gres/gpu`（3.5 已配，`sacct` 的 `AllocTRES` 实测含 `gres/gpu=N`）。

### 5.5 RDMA：整机独占 + NCCL 自选（本集群的 rail 数据）

网卡**不进 gres.conf**（官方无网卡示例、隔离无权威资料，见 [rdma-concepts.md](rdma-concepts.md) 第 5 章）；多节点作业整机独占（`--gpus-per-node=8` 或 `--exclusive`），每 GPU 用哪块网卡由 NCCL 按 PCIe 拓扑选。本集群实测的 GPU↔网卡亲和（NCCL 自选的依据）：

**B300（nvidia-smi topo -m 实测）**：GPU 间 NV18 全互联；rail 完美对齐——

| NUMA | GPU | fabric 网卡 | PXB 最近对（每 GPU 两块） |
|---|---|---|---|
| 0 | GPU0–3 | mlx5_0–7 = eth2–9 | GPU0↔NIC0,1、GPU1↔NIC2,3、GPU2↔NIC4,5、GPU3↔NIC6,7 |
| 1 | GPU4–7 | mlx5_8–15 = eth10–17 | GPU4↔NIC8,9、GPU5↔NIC10,11、GPU6↔NIC12,13、GPU7↔NIC14,15 |

**MI325（sysfs numa_node 实测）**：

| NUMA | GPU（bus） | fabric 网卡 | 备注 |
|---|---|---|---|
| 0 | GPU0–3（83/8b/93/9b） | mlx5_0–3 = eth2–5 | ⚠️ **eth5 一对损坏（1.2）**——socket0 实际可用 rail 只有 eth2/3/4 三条 |
| 1 | GPU4–7（a3/ab/b3/bb） | mlx5_4–7 = eth6–9 | 4 条全可用 |

作业脚本只做约束不做选择：`NCCL_IB_HCA=mlx5_0,...`（或 `^` 排除坏卡）、rail-optimized 网络设 `NCCL_CROSS_NIC=0`；MI325 上可排除损坏的对应 HCA。**未做**：跨 fabric 的 `nccl-tests` 基线、`NCCL_IB_GID_INDEX`（RoCE 场景按 GID 表实测；第 6 章实验已用 3 = RoCE v2）。

### 5.6 NUMA 亲和：四环一张表

目标是**同一个任务的核、内存、GPU、网卡四者同 NUMA**；前两环 Slurm 能管（`Cores=` + `enforce-binding` + `--mem-bind=local`，实测见 5.2/5.3），后一环 Slurm 不管（NCCL 按 PCIe 拓扑，5.5）：

| 环 | 机制 | 本集群状态 |
|---|---|---|
| CPU ↔ GPU | `gres.conf` 的 `Cores=` + `--gres-flags=enforce-binding` | ✅ 已配（3.5），实测生效 |
| CPU ↔ MEM | `--mem-bind=local` | ✅ 选项可用，按作业显式加 |
| GPU ↔ 网卡 | NCCL 按 PCIe 拓扑自选（`PXB` 最近） | ✅ 硬件 rail 已实测（5.5），无需配置 |
| 节点 ↔ 节点 | `topology.conf` + `TopologyPlugin=topology/tree` + `--switches` | ❌ 未做——当前规模无调度收益，什么时候做、怎么写见[第 8 章](#s8) |

多 GPU 作业模板（两个分区通用）：

```bash
srun -p <amd|nvidia> --gpus-per-node=8 --cpus-per-gpu=<K> \
      --gres-flags=enforce-binding --mem-bind=local <程序>
```

### 5.7 边界（谁管不到）

- **docker 容器**：容器进程在 dockerd 的 cgroup 树里，CPU/MEM/GPU 限制全部失效（[medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 6 章实测，本集群第 7 章实测其带宽维度）；单用户 root 阶段无碍，多用户前要么收回 docker 权限要么迁 apptainer；
- **RDMA 带宽公平性**：cgroup 无网络带宽控制器，整机独占 + 网络侧 QoS（`NCCL_IB_TC` 约定）；
- **GPU 显存/算力份额**：cgroup 管不了（`dmem` 需驱动接入且本内核没有），显存超了是 CUDA OOM 不是 cgroup 杀进程。

---

[↑ 返回目录](#top)

## 6. PyTorch AllReduce 实验：16 GiB × 8 rank，fabric RDMA vs eth1 TCP <a id="s6"></a>

> **状态**：2026-11-21 四组实验全部实测通过（AMD fabric 作业 27 / AMD eth1 作业 28 / B300 eth1 作业 35 / 同机并发 作业 38+39）。第 5 章的 rail 数据（GPU 4–7 ↔ eth6–9 同 socket1）在 fabric 组兑现。
>
> **本章结构**：6.1 实验矩阵 → 6.2–6.3 三个脚本（程序 / sbatch 模板与差异）→ 6.4 机制（6.4.1 启动链 / 6.4.2 变量名 / 6.4.3 socket 与 GRES 索引）→ 6.5 核实方法 → 6.6 结果 → 6.7 坑清单 → 6.8 B300 归因 → 6.9 并发。日志：本地保留 10 份核心证据（[advanced/hpc/logs/](advanced/hpc/logs/)，清单见其 README），全量 20 份在 head 的 `/mnt/ds/hpc/logs/`。

### 6.1 实验矩阵

同一个测量程序（[advanced/hpc/torch_allreduce_roce.py](advanced/hpc/torch_allreduce_roce.py)）、同一启动形态（sbatch → srun 每节点一个 torchrun → 静态会合）、同一数据量（每 rank 16 GiB float32 AllReduce SUM），**只换跨节点传输层和 GPU 所在 socket**——单变量对照：

| # | 分组 | 作业 | 分区 | 物理 GPU（socket） | 跨节点传输 | 想回答的问题 |
|---|---|---|---|---|---|---|
| ① | AMD fabric | 27 | amd | 4–7（socket1） | 4×400G RoCE rail（mlx5_4–7 = eth6–9，TC=104） | fabric 的真实带宽？rail 数据兑现多少？ |
| ② | AMD eth1 | 28 | amd | 0–3（socket0） | eth1 VPC TCP（`NCCL_IB_DISABLE=1`） | 对照：传输层贡献了多少？ |
| ③ | B300 eth1 | 35 | nvidia | 0–3（socket0） | eth1 VPC TCP（`"=eth1"` 精确匹配） | B300 对的跨节点实际上限？ |
| ④ | ① + ② 同机并发 | 38/39 | amd | 各占一个 socket | 各自同上 | 两实验可否同机并发、代价？ |

### 6.2 测量程序（全文）

四组共用，唯一入口 `/mnt/ds/hpc/torch_allreduce_roce.py`。要点：**启动器无关**（身份全来自 torchrun 注入的环境契约）、**计时前后必须 `synchronize`**（CUDA 异步）、**校验**（全 1 张量求和应得 world_size）：

```python
#!/usr/bin/env python3
"""跨节点 AllReduce 基线测量程序（四组实验共用）。"""
import os, time
import torch
import torch.distributed as dist

# ---------- 1. 身份：环境契约（torchrun 注入，每进程各不相同） ----------
rank  = int(os.environ["RANK"])           # 全局 rank：0..7
world = int(os.environ["WORLD_SIZE"])     # 总进程数：8
local = int(os.environ["LOCAL_RANK"])     # 本节点内编号：0..3
torch.cuda.set_device(local)             # 每进程绑自己分到的那张卡（不绑会全抢 cuda:0）

# ---------- 2. 组网：nccl 后端（AMD 上实际是 RCCL，API 同名） ----------
dist.init_process_group(backend="nccl")  # env:// 会合：MASTER_ADDR/PORT 由 sbatch 算好传入

# ---------- 3. 数据：16 GiB 全 1 张量，驻留显存 ----------
n = 1 << 32                              # 2^32 个 float32 = 16 GiB
t = torch.ones(n, dtype=torch.float32, device="cuda")

# ---------- 4. 计时：barrier 对齐 + synchronize（缺一不可） ----------
# all_reduce 返回只代表 kernel 已提交；不同步会测出 0.000 s 假带宽（实测踩过 67740 GB/s）
dist.barrier(); torch.cuda.synchronize()
t0 = time.perf_counter()
dist.all_reduce(t)                       # SUM：每元素应 = 8.0
torch.cuda.synchronize()
dt = time.perf_counter() - t0

# ---------- 5. 校验与报告（只让 rank 0 打一行） ----------
ok    = bool(torch.all(t == world))
algbw = n * 4 / dt / 1e9                 # 算法带宽（单 rank 视角）
busbw = 2 * (world - 1) / world * algbw  # 总线带宽——与网络线速对比用这个
if rank == 0:
    print(f"torch nccl AllReduce 16GiB x {world} ranks: {dt:.3f} s | "
          f"algbw {algbw:.2f} GB/s | busbw {busbw:.2f} GB/s | "
          + ("checksum OK" if ok else "WRONG"), flush=True)
dist.destroy_process_group()
```

### 6.3 sbatch 模板与三组差异

模板全文见 [advanced/hpc/amd_allreduce_fabric.sbatch](advanced/hpc/amd_allreduce_fabric.sbatch)（注释最全），另两份只改标注的差异行：[amd_allreduce_eth1.sbatch](advanced/hpc/amd_allreduce_eth1.sbatch)、[b300_allreduce_eth1.sbatch](advanced/hpc/b300_allreduce_eth1.sbatch)。骨架：

```bash
#SBATCH -p amd                          # 分区决定节点池（amd=MI325 对 / nvidia=B300 对）
#SBATCH -N2 --ntasks-per-node=1          # 2 节点、每节点 1 个 srun 任务（= 1 个 torchrun）
#SBATCH --gpus-per-node=4 --cpus-per-gpu=8
#SBATCH --gres-flags=enforce-binding     # 强制"卡与核同 socket"（gres.conf 的 Cores= 生效）
#SBATCH --mem-bind=local                 # 内存绑到核所在 NUMA——四环对齐的最后一环
#SBATCH -o /mnt/ds/hpc/logs/%x-%j.out    # 日志放共享存储，head 直接看

# —— NCCL 传输层：实验的全部变量都在这几个环境变量（三组的差异见下表） ——
export NCCL_DEBUG=INFO                   # 核实"真的走了 RoCE/TCP"靠这行日志
export MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))   # 同机并发错开端口（坑，见 6.7-6）

# 第一步：核实物理卡（open 探测 renderD / nvidia-smi -L）——"分到哪几张"的凭据
srun bash -c '...探测...'                # AMD：逐个 open renderD129..185；B300：nvidia-smi -L

# 第二步：srun 每节点起一个 torchrun（静态会合）
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
MASTER_ADDR=$(getent hosts "$FIRST" | awk '{print $1}')   # 会合点 = 分配首节点的 VPC IP
srun bash -c 'exec <torchrun 路径> --nnodes=$SLURM_NNODES --nproc-per-node=4 \
  --node-rank=$SLURM_NODEID --master-addr=$MASTER_ADDR --master-port=$MASTER_PORT \
  /mnt/ds/hpc/torch_allreduce_roce.py'    # --node-rank 要每节点各自求值，所以套 bash -c 单引号
```

两个 `srun` 各干什么（都在本作业已分到的资源内建 step，不重新排队）：

**第一个 srun：物理卡探针（只读，1 秒退出）**。打印这个作业实际拿到的东西——落点、物理卡、相对编号、核，为结果留下"测的到底是什么"的凭据：

| 代码片段 | 作用 |
|---|---|
| `for r in 129 137 ... 185` | 遍历 MI325 的 8 个 GPU 设备文件（129/137/145/153 = GPU 0-3 socket0，161/169/177/185 = GPU 4-7 socket1） |
| `(exec 3<>/dev/dri/renderD$r)` | **真正 open**：能开 = cgroup 白名单放行（分到了），EPERM = 没分到。`ls` 看得到不代表开得了，环境变量又只是相对编号——open 是唯一可靠的物理凭据 |
| `echo [$SLURM_NODEID] ... ROCR=... 物理=$g 核=...` | 一行汇总：节点号、Slurm 注入的相对编号、**实际分到的物理卡清单**、本任务绑的核（可读出 socket 落点） |

没有这一步，"分到哪 4 张"要靠事后猜：Slurm 不能点名 GPU、socket 是核选择的副产品（6.4.3），跑之前不可知——对照实验（socket1 卡配 socket1 rail）就不成立。B300 版换成 `nvidia-smi -L`（带 UUID）同理。

**第二个 srun：铺 torchrun（正式测量）**。每节点起一个 torchrun，本机再 spawn 4 个 worker；`--node-rank=$SLURM_NODEID` 必须每个节点各自求值（所以套 `bash -c` 单引号）；静态会合参数（`--master-addr/port`）由脚本上一步算好、经环境传入。

三组的差异行：

| 环境变量 | ① AMD fabric | ② AMD eth1 | ③ B300 eth1 |
|---|---|---|---|
| `NCCL_IB_DISABLE` | （不设） | `1` | `1` |
| `NCCL_IB_HCA` | `mlx5_4,mlx5_5,mlx5_6,mlx5_7`（socket1 的 4 条 rail） | — | — |
| `NCCL_IB_GID_INDEX` | `3`（RoCE v2，sysfs gids 实查） | — | — |
| `NCCL_CROSS_NIC` / `NCCL_IB_TC` | `0` / `104`（团队约定） | — | — |
| `NCCL_SOCKET_IFNAME` | `eth1`（仅 bootstrap） | `eth1` | **`"=eth1"`（= 精确匹配，坑见 6.7-4）** |
| `NCCL_MIN/MAX_NCHANNELS` | — | — | `16`（对照实验用，实测不改变结果） |
| torchrun 路径 | `/opt/torch-2.14.1`（rocm） | 同① | `/opt/torch-2.15.0`（cu132） |

### 6.4 GPU 选择信息怎么到达 worker（机制，三小节）

torchrun 本身**对 GPU 一无所知**——它只继承环境、注入身份契约；GPU 的选择/隔离/编号是三层各司其职。

#### 6.4.1 六步链与三层分工

```
Slurm 调度器（cons_tres）
   │  ① 挑节点：-p amd 圈定节点池，-N2 + --gpus-per-node=4 + enforce-binding 挑出 2 台 × 4 卡
   │  ② cgroup 设备白名单（ConstrainDevices）：只放行分到的 4 个设备文件
   │     （renderD161/169/177/185 或 /dev/nvidia0-3），其余 open 即拒——强制层
   ▼
slurmstepd fork srun 任务时注入环境变量
   │  ③ ROCR_VISIBLE_DEVICES=0,1,2,3（AMD，来自 Flags=amd_gpu_env）
   │     CUDA_VISIBLE_DEVICES=0,1,2,3（NVIDIA）——软约定层
   │     ⚠️ 这里的 0,1,2,3 是"白名单内重新编号"，不是物理卡号
   │     变量名→映射 写死在 gres_gpu.so 插件里（strings 实证，下表），Flags= 只决定注入哪一组
   ▼
srun → bash -c 'exec torchrun ...'
   │  ④ torchrun 继承整个环境（srun 默认 --export=ALL），自己只注入身份契约：
   │     RANK / WORLD_SIZE / LOCAL_RANK（每 worker 一份）——不碰 GPU
   ▼
worker 进程（torch_allreduce_roce.py）
   │  ⑤ torch.cuda.set_device(LOCAL_RANK)：LOCAL_RANK 0..3 → 逻辑设备 0..3
   ▼
CUDA/ROCm 运行时
      ⑥ 按 VISIBLE_DEVICES 枚举设备：cgroup 只放行 4 张卡，运行时"看得见的
         设备 0-3"就是分到的那 4 张——枚举顺序 = gres.conf 里 File= 的顺序
         （renderD161→0、169→1、177→2、185→3）
```

| 层 | 谁做的 | 性质 |
|---|---|---|
| 选哪些卡 | Slurm 调度器（`--gpus-per-node` + `enforce-binding` + gres.conf 的 `Cores=`） | 唯一的"选择" |
| 让进程看到哪几张 | cgroup 设备白名单（open 层拒绝，5.4 强制层） | **强制**——越界 open 不了 |
| 怎么编号 | `*_VISIBLE_DEVICES`（Slurm 注入）+ `LOCAL_RANK`（torchrun 注入）+ `set_device`（程序） | **软约定**，让编号好用 |

#### 6.4.2 变量名从哪来（Flags= 与插件映射表）

**slurmstepd 怎么知道注入哪个变量名**：名字→变量的映射表**编译期写死在 gpu GRES 插件（`gres_gpu.so`）里**，跟着各厂商自己的约定走；gres.conf 的 `Flags=` 只决定注入**哪一组**（不写 Flags 则四组全设，程序只认自己那家——B300 节点就是这么配的）。实证（MI325 节点上 `strings` 插件二进制）：

```
$ strings /usr/lib/x86_64-linux-gnu/slurm-wlm/gres_gpu.so | grep -E "VISIBLE|AFFINITY|ORDINAL"
CUDA_VISIBLE_DEVICES      ← Flags=nvidia_gpu_env
ROCR_VISIBLE_DEVICES      ← Flags=amd_gpu_env
ZE_AFFINITY_MASK          ← Flags=intel_gpu_env
GPU_DEVICE_ORDINAL       ← Flags=opencl_env
```

也解释了第 3 章选 `Flags=amd_gpu_env` 的原因：映射表里 AMD 那组是 `ROCR_VISIBLE_DEVICES`（ROC **Runtime** 的缩写，不是 `ROCM_` 也不存在 `ROCM_VISIBLE_DEVICES`——写错没人认）；显式写 Flags 只注入这一组，避免无效变量。

由此推出一个读日志的要点：**torchrun 环境里的 `ROCR=0,1,2,3` 和它注入的 `LOCAL_RANK=0..3` 都是白名单内相对编号**——`cudaDev 1` 不等于物理 GPU 1；物理身份要靠 NCCL init 行的 `busId`（PCIe 总线号）对回 5.5 的表（fabric 组 cudaDev 1 = busId ab000 = 物理 GPU 5），或 6.5 的 open/`nvidia-smi -L` 探测。

#### 6.4.3 谁选的 socket、"GPU 4-7" 又是谁认的

**socket 是谁选的？** Slurm 没有"选 socket"的开关——它是"先选核、再配卡"的副产品（medium-heterogeneous-concepts.md 1.5.1 实测）：

1. **先选核**：`cons_tres` 按 best-fit 拿**编号最低的空闲核**（`--gpus-per-node=4 --cpus-per-gpu=8` = 每节点 32 核：节点全空拿 0-31，socket0 的核被先提的作业占走就拿 80-111）；
2. **再配卡**：按 gres.conf 的 `Cores=` 挑与核同 socket 的 GPU——默认只是**偏好**（凑不齐会跨 socket），`--gres-flags=enforce-binding` 才强制一致。

本集群三个实验的 socket 落点由此完全可解释：eth1 组先提 → 空闲核 0-31（socket0）→ enforce-binding 给 GPU 0-3；fabric 组后提 → socket0 核已被占 → 80-111（socket1）→ GPU 4-7（**6.9 的"提交顺序即选座"本质：改的是核的落点，socket 随核而定**）。用户侧能施加影响的手段全是间接的：提交顺序/占位作业、`--sockets-per-node=1`（要求核只从一个 socket 拿，最接近"选 socket"的官方开关，但仍不能指定哪个）、`--nodelist`/drain（把某 socket 的核变"非空闲"）。

**"分到 GPU 4/5/6/7"的精确机制：分配单位是 GRES 索引，设备文件由 gres.conf 翻译**。"GPU 4/5/6/7"这个人类编号在 Slurm 的链路里不存在，三层各认各的：

| 层 | 认什么 | 谁做的 |
|---|---|---|
| 调度 | **GRES 索引**：gres.conf 里每个 `File=` 按行序隐含 index 0–7（第 5 行 = index 4）；核落 socket1 + `Cores=80-159` + enforce-binding → 选中 **index 4–7** | slurmctld（只做索引记账，`AllocTRES gres/gpu=4`） |
| 执行 | 把 index 4–7 翻译成 **设备文件** `renderD161/169/177/185` → 砌 cgroup 白名单（4 个 major:minor）→ 注入 `ROCR_VISIBLE_DEVICES=0,1,2,3`（分到的卡在白名单内**重新编号**，不是 4,5,6,7） | slurmd/slurmstepd（读本机 gres.conf） |
| 物理身份 | renderD161 = bus a3:00.0 = "GPU 5"（人类叫法） | 只在 gres.conf 的 `File=` 和探针输出两头存在 |

两个由此而来的注意点：① **index 会变**——它只是 gres.conf 的行序，调整行序（或增删卡）后"index 4"就是另一张物理卡，脚本不要依赖 index；② **`File=` 写错文件，隔离就开错门**（白名单匹配的是设备文件不是"卡"）——3.5 强调 MI325 必须在 50+ 个 renderD 里挑对物理卡的原因。

### 6.5 实测与核实方法（2026-11-21）

每个作业的三类凭据（防"数字对但没测到想测的东西"）：

1. **物理卡**：AMD 组 open 探测、B300 组 `nvidia-smi -L`（`CUDA/ROCR_VISIBLE_DEVICES` 是作业内相对编号，分不出物理卡）；
2. **传输路径**：`NCCL_DEBUG=INFO` 的两行——`NET/IB : Using ...RoCE`（真走了 fabric）或 `NET/Socket : Using ...`（真走了 TCP）；
3. **结果**：`checksum OK`（每元素 = 8）。

读日志时的一个易误判项：每个日志开头都有两行 `Failed to initialize NumPy ... device=torch.device("cpu")` 告警——**与实验数据的位置无关**（解读见 6.7-8）。张量确实在 GPU 的凭据是：NCCL init 行的 `cudaDev/nvmlDev/busId`（busId = GPU 的 PCIe 总线号，可对照 5.5 表）、机内通道 `via P2P/IPC`（只有 device 张量才走 GPU 间互联；CPU 张量会走 SHM）——且 `nccl` 后端遇到 CPU 张量会在 all_reduce 直接报错，跑不到出结果那步。

fabric 组（作业 27）的完整凭据链：

```
[0] mi325x8-1: ROCR=0,1,2,3 物理= renderD161 renderD169 renderD177 renderD185 核=80-111   # GPU 4-7、socket1
[1] mi325x8-2: 同上
NCCL INFO NCCL_IB_TC set by environment to 104.
NCCL INFO NET/IB : Using [0]mlx5_4:1/RoCE [1]mlx5_5:1/RoCE [2]mlx5_6:1/RoCE [3]mlx5_7:1/RoCE
torch nccl AllReduce 16GiB x 8 ranks: 0.184 s | algbw 93.28 GB/s | busbw 163.23 GB/s | checksum OK
```

### 6.6 结果对照

| | ① AMD fabric | ② AMD eth1 | ③ B300 eth1 |
|---|---|---|---|
| 作业号 | 27（无 TC 对照 25：116.87） | 28 | 35（复跑 40–44：1.36–1.69） |
| NCCL 传输 | `NET/IB`：4×RoCE rail | `NET/Socket`：eth1 | `NET/Socket`：eth1 |
| 16 GiB 耗时 | 0.184 s | 8.950 s | 20.403 s |
| **busbw** | **163.23 GB/s**（≈1.3 Tbps，4×400G 近线速） | **3.36 GB/s**（≈27 Gbps） | **1.47 GB/s**（≈12 Gbps） |
| checksum | OK | OK | OK |

- ① vs ② 的 **~49 倍差距全部来自传输层**：两组机内 rank 间都走 P2P/IPC、程序与 GPU 相同——单变量成立；
- ③ 的 1.47 显著低于 ②：iperf3 短时裸 TCP 两对虽同为 25.5 Gbps，但 sfo2 实验室网络的长流量实际吞吐受环境制约——调查与结论见 6.8；
- **内存环对照（作业 30/31）**：两组加 `--mem-bind=local` 重跑，fabric 163.05 / eth1 3.33 GB/s——**这组 AllReduce 对内存 NUMA 不敏感**（16 GiB 驻留显存，host 内存只承担 NCCL 控制缓冲）；模板仍保留 `--mem-bind=local`（对数据加载类负载有意义、无代价）。

### 6.7 坑清单（全部实测）

| # | 坑 | 现象 | 修法 |
|---|---|---|---|
| 1 | **异步计时** | 0.000 s / 67740 GB/s 假带宽 | `all_reduce` 前后 `torch.cuda.synchronize()` |
| 2 | **Slurm 不能点名 GPU** | 要 GPU 4–7，调度器给了 0–3 | 占位作业先占走 socket0（`--wrap "sleep 600"` + 同样 4 卡 enforce-binding），或先提 eth1 组当"占位"（见 6.9）；物理卡探测行是核实凭据 |
| 3 | **环境变量是相对编号** | `CUDA/ROCR_VISIBLE_DEVICES=0,1` 分不出物理卡 | open renderD / `nvidia-smi -L` / UUID，或 NCCL init 行的 busId 对 5.5 表（见 6.4.2） |
| 4 | **`NCCL_SOCKET_IFNAME` 匹配语义** | B300 上裸写 `eth1` 前缀带上 eth10–17 → VRF 口 `bind failed`（作业 32）；`^` 排除也是前缀匹配且列表 ~16 项后失效 | **`"=eth1"`（= 前缀精确匹配）**；`==` 反而 invalid usage |
| 5 | **NCCL 通道变量名** | `NCCL_NCHANNELS` 不被识别（日志无 set-by-env 行） | 正名是 `NCCL_MIN_NCHANNELS` / `NCCL_MAX_NCHANNELS` |
| 6 | **会合端口撞车** | 两作业同机并发，后到者 `EADDRINUSE`（作业 37） | `MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))` |
| 7 | **RCCL iommu 告警** | 每次运行告警 `Missing "iommu=pt"` | 宿主机内核参数、虚机内不可改；未观察到 hang，记录在案 |
| 8 | **NumPy 告警误读** | 日志开头 `Failed to initialize NumPy ... device=torch.device("cpu")` | 无害：venv 没装 numpy 的告警，`cpu` 是 torch 内部函数的参数、与数据位置无关；张量在 GPU 的凭据见 6.5（cudaDev/busId、P2P/IPC 行）；venv 补装 numpy 即消除告警 |

### 6.8 B300 1.47 GB/s 的归因调查（复跑 + 裸 TCP 对照）

不是偶发异常（复跑 5 次稳定），调查过程与修正后的结论如下：

| 检查 | AMD 对（RCCL） | B300 对（NCCL 2.30） | 结论 |
|---|---|---|---|
| 复跑稳定性 | 3.33 / 3.35 / 3.36 / 3.41（4 次） | 1.36 / 1.43 / 1.47 / 1.61 / 1.69（5 次） | 两组都稳定，B300 稳定在一半 |
| iperf3 8 流 | 25.5 Gbps | **25.5 Gbps** | 裸 TCP 完全一样——网络不是变量 |
| iperf3 单流 | 18.2 Gbps | **20.5 Gbps** | B300 对单流甚至更快 |
| NCCL socket 通道数 | 16（RCCL 默认） | 8；`NCCL_MIN/MAX_NCHANNELS=16` 强制后仍 1.36 | **通道数不是瓶颈**（坑：变量名是 `NCCL_MIN/MAX_NCHANNELS`，`NCCL_NCHANNELS` 不被识别） |
| gloo 对照（1 rank/节点） | — | busbw 0.58 GB/s（单流量级正常） | 非 GPU 侧瓶颈 |

结论（2026-11-21 修正）：**B300 对的低带宽与网络环境相关**——sfo2 走的是实验室网络，该环境下 B300 对的 eth1 实际可用带宽低于 iperf3 表面值（25.5 Gbps 是裸 TCP 短时表现；NCCL 长流量下的实际吞吐受环境制约）。上文"差异在 NCCL 与 RCCL 实现"是当时排除法得到的**候选解释，不作定论**，调查数据保留备查。实际建议不变：**B300 跨节点要快只能给 b300x8-2 换宿主机上 fabric（1.3 的边界）**——eth1 是它当前唯一跨节点通道，~1.5 GB/s 是该通道的实测可用上限。

### 6.9 两个 AMD 实验同机并发（作业 38/39，脚本复跑 45/46）

①②用不重叠的 GPU 和核（两个 socket 各 4 卡 + 32 核），可同机并发。**提交顺序即选座**：先提 eth1 组拿走 socket0，fabric 组自然落到 socket1 的 4–7——用真作业替代占位技巧（6.7-2 的升级版）。整个流程固化在 [advanced/hpc/amd_allreduce_concurrent.sh](advanced/hpc/amd_allreduce_concurrent.sh)（head 上 `bash /mnt/ds/hpc/amd_allreduce_concurrent.sh` 一条命令完成：顺序提交 → 等待 → 汇总时间区间与结果），其核心是提交间隔：

```bash
ETH=$(cd $D && sbatch --parsable amd_allreduce_eth1.sbatch)   # 先提：默认拿 socket0（GPU 0-3）
sleep 4     # 关键间隔：等第一笔分配落定，第二笔才会被"挤"到 socket1
FAB=$(cd $D && sbatch --parsable amd_allreduce_fabric.sbatch) # 后提：只剩 socket1（GPU 4-7）
```

实测（两次，均真并发——sacct 时间区间重叠 ~12 s）：

| 组 | 物理 GPU / 核 | 首跑（38/39） | 脚本复跑（45/46） |
|---|---|---|---|
| eth1 | renderD129–153 / 0-31（socket0） | 8.821 s，busbw **3.41 GB/s** | 9.940 s，busbw **3.02 GB/s** |
| fabric | renderD161–185 / 80-111（socket1） | 0.254 s，busbw **118.17 GB/s** | 0.264 s，busbw **114.01 GB/s** |

- eth1 组与单独跑（3.36）持平；**fabric 组从单独跑的 163 稳定降到 114–118 GB/s**（约 -30%，两次并发复现）——两组虽分属两个 socket，TCP 收发仍与 fabric 共享整机 PCIe/内存控制器；
- 结论：**两实验可稳定同机并发，fabric 带宽的并发衰减（约三成）是唯一代价**。

---

[↑ 返回目录](#top)

## 7. 容器形态的 AMD fabric AllReduce（docker 透传 GPU + RDMA） <a id="s7"></a>

> **状态**：2026-11-21 实测通过——**容器形态最终 busbw 162.43 GB/s，与宿主机基线（163.23）持平**（作业 72，checksum OK）。路上依次定位并修复了四个问题（通道塌缩、`--privileged`、ROCR 相对编号、cpuset 限核），调查全程见 7.3。这是第 6 章实验①的容器版；也是 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 6 章"容器绕过 Slurm 管理"在带宽维度的实测。

### 7.1 传递方式：GPU + RDMA 怎么进容器

参照 DO 的多节点 GPU 测试文档（mi350x8/mi325x8，与本集群 MI325 同硬件——其 `NCCL_IB_GID_INDEX=3` 与我们 sysfs 实查值互相印证）：

| 传递什么 | 参数 | 说明 |
|---|---|---|
| GPU 计算 | `--device=/dev/kfd --device=/dev/dri` + `--group-add video` | 全量传 8 张卡的设备文件，**用 ROCR 选卡**（见下）——只传分到的 4 张会让 NCCL 拓扑检测看不到完整 xgmi 图 |
| **选哪 4 张卡** | `-e ROCR_VISIBLE_DEVICES=<物理枚举序>` | **必须用物理索引**（如 4,5,6,7），由探针从 renderD 翻译；Slurm 注入的相对编号 0,1,2,3 在无 cgroup 的容器里会指向物理 GPU 0–3（作业 66 实测，socket 全配错） |
| RDMA | `--device=/dev/infiniband` + `--privileged` | verbs 入口全目录；**缺 privileged 时 RDMA 注册内存报 `ibv_reg_mr_iova2 Invalid argument`**（作业 50） |
| 网络栈 | `--network host` | RoCE 的 GID/可达性都在宿主网络栈上——功能必需而非优化 |
| IPC/共享内存 | `--ipc host --shm-size 16G` | RCCL 跨进程缓冲 |
| 通道数 | `-e NCCL_MIN/MAX_NCHANNELS=16` | **容器里 NCCL 默认只建 2 条通道**（宿主 16）——不传只剩 1/19 带宽 |
| 身份契约 | `-e MASTER_ADDR/PORT -e SLURM_NNODES -e SLURM_NODEID` | 不带值的 `-e` 从 docker client（= srun 任务）环境转发 |
| 核 | **不传 `--cpuset-cpus`** | ⚠️ 实测把容器限在作业的 32 核里带宽直接腰斩（88 vs 162，作业 70/72 对照）——容器内 NCCL 比宿主形态更吃核；见 7.3 未解项 |

脚本：[advanced/hpc/amd_allreduce_fabric_docker_venv.sbatch](advanced/hpc/amd_allreduce_fabric_docker_venv.sbatch)（最终形态）；[amd_allreduce_fabric_docker.sbatch](advanced/hpc/amd_allreduce_fabric_docker.sbatch)（官方镜像自带 torch 2.7.1 版）。结构仍是两步 srun：探针（物理卡 + NUMA 推导 + **renderD→物理索引翻译**）→ 容器内 torchrun（静态会合，同第 6 章）。镜像：两台各 pull `rocm/pytorch:rocm7.2.2_...`（39.4 GB × 2，本地盘不共享）；torch 用宿主 venv 挂进容器（`-v /opt/torch-2.14.1`）——容器自带 ROCm 用户态、内核驱动永远来自宿主。

### 7.2 凭据链（作业 72，最终形态）

```
[0/1] 物理= renderD161 169 177 185 核=80-111                    # 探针：GPU 4-7、socket1（同宿主实验）
cudaDev 0 nvmlDev 4 busId a3000                                # 容器内：逻辑 0 = 物理 GPU 4（nvmlDev/busId 可核）
NCCL INFO NET/IB : Using [0]mlx5_4:1/RoCE ... [3]mlx5_7:1/RoCE  # RDMA 真通（verbs 在容器内可用）
torch nccl AllReduce 16GiB x 8 ranks: 0.185 s | busbw 162.43 GB/s | checksum OK
```

### 7.3 调查全程：从 9 GB/s 到 162 GB/s

| # | 运行 | 作业 | busbw | 结论 |
|---|---|---|---|---|
| 1 | Slurm + 宿主机（第 6 章实验①，绑定齐全） | 27 | **163.23** | 基线 |
| 2 | ssh + torchrun 宿主机（无 Slurm 无绑定） | — | 130.99 | Slurm 绑定是增益（+20%），不是特权来源 |
| 3 | ssh + 容器 + torchrun（全量设备 + ROCR=物理 4-7，无核限制） | — | 161.71 | **容器本身不亏**——证明问题在 Slurm×容器交互 |
| 4 | Slurm + 容器（镜像 torch 2.7.1，无 privileged） | 50 | FAILED | `ibv_reg_mr_iova2 Invalid argument` → 补 `--privileged`（作业 52：9.00） |
| 5 | 同上换宿主 venv torch | 54 | 8.46 | 排除 torch/RCCL 版本 |
| 6 | + `--cpuset-cpus` 透传 | 56 | 8.51 | 无效果（当时主因未明） |
| 7 | + `NCCL_MIN/MAX_NCHANNELS=16` | 58 | 42.99（5×） | **主因①：通道塌缩**——容器默认 2 条（`Channel 00/02`）宿主 16 条 |
| 8 | + `--cpuset-mems`（探针推导） | 64 | 44.34 | 无效果（复检发现该跑 mems 实为空值，此前"边际提升"结论不成立，已更正） |
| 9 | 改全量 `--device=/dev/dri` 但 ROCR 仍传相对编号 | 66 | 43.43 | **主因②：ROCR 相对编号**——容器无 cgroup，0,1,2,3 指向物理 GPU 0–3，socket 全配错（nvmlDev 0 而非 4 可证） |
| 10 | 探针翻译物理索引，ROCR=4,5,6,7 | 70 | **88.06** | 物理卡配对（nvmlDev 4 ✅）——带宽翻倍但未到顶 |
| 11 | 去掉 `--cpuset-cpus`（诊断跑，容器用满 160 核） | 72 | **162.43** | **主因③：核限制**——容器内 NCCL 比宿主形态更吃核，限在作业 32 核内带宽腰斩 |

**未解项**：主因③的机制（为什么宿主机进程被限同样的 32 核能跑 163、容器内不行）未深究——疑与容器内 P2P 路径差异（xgmi 检测不完整，日志 P2P 行 24 vs 228）导致更多数据走 CPU 暂存有关。工程结论明确：**容器形态不传 cpuset**；代价是容器可能超出作业的核分配——单用户集群可接受（与 medium-concepts 第 6 章"容器不受 Slurm 管"一致），多用户需重新评估。

### 7.4 结论与坑

| 结论 | 内容 |
|---|---|
| 容器路线**追平宿主机** | 162.43 vs 163.23 GB/s——GPU+RDMA 透传方案成立，无固有带宽代价 |
| 四个必要配置 | `--privileged`（RDMA 注册）、物理索引 ROCR、`NCCL_MIN/MAX_NCHANNELS=16`、**不传 cpuset**——缺任何一个掉一截（9 → 43 → 88 → 162 的阶梯就是证据） |
| **路线定位** | docker 手工透传是**云上自建/单用户集群的务实路线**，不是 HPC 生产主流——主流是 Apptainer（HPC 事实标准）与 Pyxis+Enroot（AI 集群主流），两者容器进程都在作业内、Slurm 限制天然生效，不需要本章这套透传；docker 路线的价值是环境一致性与本集群当前唯一可用（medium-concepts 6.2 查证过：pyxis/apptainer 未装），且 docker 组 ≈ root、多用户即越权 |
| 边界 | 容器不受 Slurm cgroup 管：设备门靠 ROCR（软）+ docker（可整传）；核/内存的 Slurm 绑定**不能**照搬进容器（cpuset 反而有害）；**迁 apptainer/pyxis 的验收标准**：同实验跑出 ≥163 且不需要本章的透传清单 |

坑（追加，编号接 6.7）：

| # | 坑 | 修法 |
|---|---|---|
| 9 | 续行符后写注释断行，镜像名拼坏（`invalid reference format`，作业 48） | 注释单独成行 |
| 10 | 缺 `--privileged` 时 `ibv_reg_mr_iova2 Invalid argument`（作业 50） | 补 `--privileged`（根因未深究） |
| 11 | 容器内 NCCL 通道塌缩（2 vs 16） | `NCCL_MIN/MAX_NCHANNELS=16` |
| 12 | ROCR 传 Slurm 相对编号 → 容器里指向物理 0–3（作业 66） | 探针把 renderD 翻译成物理枚举序再传 |
| 13 | `--cpuset-cpus` 把容器限在作业核内 → 带宽腰斩（作业 70/72） | 容器形态不传 cpuset；多用户前重新评估 |
| 14 | `--cpuset-mems` 不能从作业环境推导（Slurm 不收窄 Mems_allowed） | 从探针反推（renderD161+ ⇒ mems 1）；且实测 mems 对本实验无影响 |

---

[↑ 返回目录](#top)

## 8. topology.conf：拓扑感知调度在本集群怎么用 <a id="s8"></a>

> **状态**：未配置。本章是决策依据与预置方案——**当前规模配了没有收益、nvidia 分区甚至有害**（8.2）；触发条件出现后按 8.3 落地。

### 8.1 它解决什么问题

多节点作业的通信性能取决于节点之间隔几跳交换机：同 leaf 最快，跨 leaf 要经上层、可能被收敛比卡住。Slurm 默认把节点当一维数组按 best-fit 挑空闲节点，**不知道网络结构**。三个配置件配合：

| 件 | 作用 |
|---|---|
| `slurm.conf`：`TopologyPlugin=topology/tree` | 启用树形拓扑 |
| `topology.conf` | 声明层级：`SwitchName=<leaf> Nodes=<节点>`，上层 `SwitchName=<名> Switches=<下层>`（官方建议只写 leaf + 一个顶层） |
| 作业：`--switches=<N>[@等待秒]` | 限制跨几个 leaf、最多等多久；环境变量 `SLURM_TOPOLOGY_ADDR` 告诉作业自己挂在哪个 leaf 下 |

原理详见 [rdma-concepts.md](rdma-concepts.md) 第 6 章。

### 8.2 当前集群为什么"不配"（由实测数据推出）

topology 只在有**选择空间**时起作用——"挑哪几台"才有"挑同 leaf"的问题：

| 分区 | 节点 | 多节点作业 | topology 影响 |
|---|---|---|---|
| amd | mi325x8-1/2 | `-N2` = 必然全用两台 | 无可选择，写了恒真 |
| nvidia | b300x8-1/2 | 同上 | 同上 |

更关键的是 nvidia 分区**配了有害**：b300x8-2 不在 fabric 上（1.3，宿主机 HTTP 400）——如果 `topology.conf` 只把 b300x8-1 归到 fabric leaf，`-N2` 作业因"没有共同上层交换机"**直接起不来**（要救就得 `TopologyParam=TopoOptional`，等于绕开约束）。MI325 的 7 条链路是逐对直连网段（每 NIC 一个 /24，RTT 0.12 ms，未见实物 leaf），"leaf" 只是逻辑分组——再配一个也是形式。

### 8.3 触发条件与届时写法

两个触发条件，任一出现再配：

1. **b300x8-2 换到 fabric 宿主机**（它才有 leaf 归属，nvidia 分区的多节点作业获得 rail 感知）；
2. **任一分区加第 3 台节点**（出现"挑哪两台"，`--switches=1` 才有约束力）。

届时的写法（用第 5 章实测的 fabric 数据）：

```
# topology.conf —— leaf 命名与 5.5 的 rail 对应
SwitchName=amd-fab    Nodes=rs-hpc-mn-mi325x8-1,rs-hpc-mn-mi325x8-2   # MI325 对：7 条直连 rail
SwitchName=nvidia-fab Nodes=rs-hpc-mn-b300x8-1,rs-hpc-mn-b300x8-2   # （b300x8-2 上 fabric 后才成立）
SwitchName=rs-top     Switches=amd-fab,nvidia-fab                     # 唯一顶层（官方建议形态）
```

```
# slurm.conf 增加一行（其余不动）
TopologyPlugin=topology/tree
```

落地后的验证（[rdma-concepts.md](rdma-concepts.md) 第 8 节清单 #8）：

```bash
# 作业里核对：SLURM_TOPOLOGY_ADDR 应与实际 leaf 一致
srun -p amd -N2 --switches=1 bash -c 'echo $SLURM_TOPOLOGY_ADDR $SLURM_TOPOLOGY_ADDR_PATTERN'
# 效果验证：--switches=1 的作业应稳定拿到同 leaf 节点对；人为制造不对称（如 drain 一台）时
# 应看到作业 PENDING（Topology 原因）而不是跨 leaf 硬跑
```

### 8.4 小结

| 问题 | 答案 |
|---|---|
| 现在配不配 | **不配**：每分区 2 台无选择空间；nvidia 配了会让 -N2 作业起不来 |
| 什么时候配 | b300x8-2 上 fabric，或任何分区加到 ≥3 台 |
| 怎么配 | 8.3 的三件套；leaf 命名对齐 5.5 的 rail 数据 |
| 配完验证什么 | `SLURM_TOPOLOGY_ADDR`、`--switches=1` 的作业落点、drain 一台后的排队行为 |

---

[↑ 返回目录](#top)
