# 自建 Slurm 集群（跨区域：ATL1+SFO2+NYC2，异构：AMD + NVIDIA） <a id="top"></a>

<!-- toc:start -->
**目录**

- [1. 创建机器](#s1)
  - [1.1 创建 droplet](#s2)
  - [1.2 VPC](#s3)
  - [1.3 验证（2026-11-15 实测）](#s4)
- [2. 建立共享存储](#s5)
  - [2.1 安装 rclone（4 台）](#s6)
  - [2.2 配置 rclone remote（ds，4 台）](#s7)
  - [2.3 简单测试（手工可跑）](#s8)
  - [2.4 挂载（rclone mount，4 台）](#s9)
- [3. Slurm 集群](#s10)
  - [3.1 装包](#s11)
  - [3.2 时间同步（4 台）](#s12)
  - [3.3 /etc/hosts（4 台）](#s13)
  - [3.4 同步 MUNGE key](#s14)
  - [3.5 Slurm 配置（写一份、分发到全部节点）](#s15)
  - [3.6 会计库（仅 head）](#s16)
  - [3.7 启动服务](#s17)
  - [3.8 验证](#s18)
  - [3.9 执行时验证清单（AMD 相关）](#s19)
- [4. 在计算节点（host）上安装 PyTorch](#s20)
  - [4.1 版本与 wheel 来源](#s21)
  - [4.2 安装步骤](#s22)
  - [4.3 验证（2026-11-15 实测）](#s23)
  - [4.4 在作业里使用](#s24)
- [附录：验证命令的原始输出](#appendix)
<!-- toc:end -->

## 1. 创建机器 <a id="s1"></a>

4 台跨 3 个区域：atl1 两台 CPU、nyc2 一台 H100、sfo2 一台 MI300X×8，打同一个 tag `rs-test` 方便批量管理。所有命令从一台"操作机"（本文是 nuc）执行。`DIGITALOCEAN_ACCESS_TOKEN` 只放环境变量，**不要写进仓库里的任何文件**（包括笔记、脚本）。

| 机器 | 区域 | 内网 IP（eth1） | 公网 IP | 规格 | 角色 |
|---|---|---|---|---|---|
| rs-atl1-0 | atl1 | 10.128.16.2 | 165.245.131.109 | s-8vcpu-16gb-amd | head |
| rs-atl1-8vcpu-1 | atl1 | 10.128.16.3 | 129.212.184.73 | s-8vcpu-16gb-amd | compute |
| rs-nyc2-h100x1-1 | nyc2 | 10.100.0.13 | 162.243.215.52 | gpu-h100x1-80gb | GPU compute（NVIDIA） |
| rs-sfo2-mi300x8-1 | sfo2 | 10.120.0.3 | 159.65.99.3 | gpu-mi300x8-1536gb | GPU compute（AMD MI300X×8） |

[↑ 返回目录](#top)

### 1.1 创建 droplet <a id="s2"></a>

```bash
create() {   # 用法: create <name> <region> <size> <image-id>
  curl -sS -X POST "https://api.digitalocean.com/v2/droplets" \
    -H "Authorization: Bearer ${DIGITALOCEAN_ACCESS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"name\":\"$1\",\"region\":\"$2\",\"size\":\"$3\",\"image\":$4,
         \"ssh_keys\":[55531023],\"tags\":[\"rs-test\"]}"
}
create rs-atl1-0        atl1 s-8vcpu-16gb-amd 252242095     # Ubuntu 24.04
create rs-atl1-8vcpu-1  atl1 s-8vcpu-16gb-amd 252242095
create rs-nyc2-h100x1-1 nyc2 gpu-h100x1-80gb  252254616     # NVIDIA AI/ML Ready 镜像（驱动 + docker + toolkit 预装）

# MI300X 是 contracted fleet，需多带 "server" 字段钉住 fleet 里的机器编号（公开 API 接受该字段，实测可建）
curl -isS -X POST "https://api.digitalocean.com/v2/droplets" \
  -H "Authorization: Bearer ${DIGITALOCEAN_ACCESS_TOKEN}" \
  -H "Content-Type: application/json" \
  -d @- <<JSON
{
  "server": "sfo2node2308",
  "name": "rs-sfo2-mi300x8-1",
  "region": "sfo2",
  "size": "gpu-mi300x8-1536gb",
  "image": 252246858,             # AMD AI/ML Ready 镜像（驱动 + ROCm 预装）
  "ssh_keys": [55531023],
  "tags": ["rs-test"]
}
JSON

doctl compute droplet list | grep -E 'rs-sfo2-mi300x8-1|rs-nyc2-h100x1-1|rs-atl1'   # 等 4 台都 active，记下 IP
```

- 镜像 ID 会随 DO 更新而变，用 `doctl compute image list --public | grep -E 'ubuntu-24|NVIDIA|AMD'` 取最新（2026-11-15 实测值：Ubuntu 24.04 = 252242095、NVIDIA AI/ML = 252254616、AMD AI/ML = 252246858）；
- GPU 节点的驱动由 AI/ML 镜像预装，不用另装：H100 为 580.196.07（`nvidia-smi` 实测）。

[↑ 返回目录](#top)

### 1.2 VPC <a id="s3"></a>

上面的创建命令**没有传 `vpc_uuid`**——DO 会把机器放进该区域的**默认 VPC**（2026-11-15 实测落点）：

| 区域 | 落到的 VPC | 备注 |
|---|---|---|
| atl1 | `0024df6a-c379-4221-b290-c332115a834b` | 两台同 VPC，内网互通（实测 ping 通） |
| nyc2 | `9e47a3ea-b74e-48cd-94a5-cb505cbc90b5` | |
| sfo2 | `996966ce-4eb8-4ed5-9bf2-7ff1688b5825` | |

- 要放进指定 VPC 必须在 API 里显式传 `vpc_uuid`；
- **3 个 VPC 之间已开 VPC Peering**（两两全互联，DO 支持跨区域 VPC Peering）：3 个区域的私有网组成一个域，4 台机器的内网 IP 互达（实测见 1.3）：

```bash
doctl vpcs peerings list    # 3 条：atl1↔nyc2、atl1↔sfo2、nyc2↔sfo2，均 ACTIVE
```

[↑ 返回目录](#top)

### 1.3 验证（2026-11-15 实测） <a id="s4"></a>

4 台均 `active`、公网 IP ssh 可达；GPU 实测：

- H100：`nvidia-smi` → `NVIDIA H100 80GB HBM3, 81559 MiB, 580.196.07`
- MI300X：`rocm-smi` 见 8 卡（DID 0x74b5，NPS1/SPX，单卡功耗上限 750W）；整机 160 核、~1.9 TB 内存（192 GB × 8）

**网络**：eth0 = 公网口（DO 另配一个内网 10.x/16 地址，fabric 用）、eth1 = VPC 私有口。**4 台经 eth1 两两互 ping 对端内网 IP 全通，0% 丢包**：

| 链路 | RTT（实测） |
|---|---|
| rs-atl1-0 ↔ rs-atl1-8vcpu-1（同区域同 VPC） | ~0.5 ms |
| atl1 ↔ nyc2 | ~22 ms |
| atl1 ↔ sfo2 | ~58 ms |
| nyc2 ↔ sfo2 | ~76 ms（sfo2→nyc2 实测） |

跨区域内网 IP 也能 ping 通的原因：**3 个 VPC 已用 VPC Peering 互联**（见 1.2），且 DO 在每台 droplet 自动装了一条路由（rs-atl1-0 上 `ip route` 实测）：

```
10.0.0.0/8 via 10.128.16.1 dev eth1
```

即整个 10/8 段（含其他区域的内网 IP）都从 eth1 的 VPC 网关出去，由 DO 骨干网经 Peering 路由到对端 VPC。同区域同 VPC 仍是最低延迟（0.5 ms）；跨区域的 Slurm 调度 / IO 要按 22–76 ms RTT 预估。

[↑ 返回目录](#top)

## 2. 建立共享存储 <a id="s5"></a>

本章用 rclone 搭 4 台都能访问的共享存储（4 台装同一版本，配置文件在 `/root/.config/rclone/rclone.conf`）。

[↑ 返回目录](#top)

### 2.1 安装 rclone（4 台） <a id="s6"></a>

官方 .deb，装完即删，顺带建好配置目录：

```bash
for ip in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do
  ssh root@$ip '
    curl -Lk "https://downloads.rclone.org/v1.76.0/rclone-v1.76.0-linux-amd64.deb" -o rclone-v1.76.0-linux-amd64.deb && \
    dpkg -i rclone-v1.76.0-linux-amd64.deb && \
    rm rclone-v1.76.0-linux-amd64.deb && \
    mkdir -p /root/.config/rclone && \
    rclone version'    # 每台应输出 rclone v1.76.0
done
```

- 版本固定 1.76.0，换版本时替换 URL 与文件名（2026-11-15 实测 4 台安装成功）；
- `curl -k` 跳过证书校验（官方下载域名，去掉亦可）；`.deb` 装完删除，只留 `/usr/bin/rclone`。

[↑ 返回目录](#top)

### 2.2 配置 rclone remote（ds，4 台） <a id="s7"></a>

remote 指向 **DO Spaces（atl1 区域）**：remote 名 `ds`，bucket 名 `rs-slurm`（两者独立，命令形如 `ds:rs-slurm/<path>`），4 台同一份配置，文件权限 600：

```bash
# 两个 key 从环境变量读（先在操作机 export，取自 DO 控制台 Spaces → Access Keys；未 export 会写进空值）
# 真实 key 只进机器的 rclone.conf，不写进文档/仓库
conf="[ds]
type = s3
provider = DigitalOcean
access_key_id = $AWS_ACCESS_KEY_ID
secret_access_key = $AWS_SECRET_ACCESS_KEY
region = atl1
endpoint = https://atl1.digitaloceanspaces.com
bucket_acl = private"

for ip in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do
  ssh root@$ip "umask 077; printf '%s\n' '$conf' > /root/.config/rclone/rclone.conf && chmod 600 /root/.config/rclone/rclone.conf"
done
```

- 验证（2026-11-15 实测 4 台均通过）：`rclone listremotes` → `ds:`；`rclone lsd ds:` 能列出 bucket（证明 key 有效），区域内已有 `rs-slurm` bucket；
- 功能测试的原始命令见 2.3（2026-11-15 实测全通：写读回环 + 跨区域互写互读，测试文件已清理）；
- bucket 在 atl1 区域，nyc2 / sfo2 的机器跨区域访问它（RTT ~22 / 58 ms，见 1.3）。

[↑ 返回目录](#top)

### 2.3 简单测试（手工可跑） <a id="s8"></a>

以下命令**在对应机器上执行**（已 ssh 登录该机器，或经操作机 `ssh root@<ip> '<命令>'` 包一层）：

**rs-atl1-0**：bucket 概览 + 写读回环

```bash
rclone size ds:rs-slurm    # 对象数 / 总大小（小 bucket 秒回；对象多时该命令要遍历，慢）
echo "hello from $(hostname) $(date -u)" | rclone rcat ds:rs-slurm/_test-$(hostname).txt   # 写入
rclone cat ds:rs-slurm/_test-$(hostname).txt    # 读回，应与写入内容一致
rclone ls ds:rs-slurm/                          # 应看到 ~50 字节的测试文件
```

**rs-sfo2-mi300x8-1**：写入一个跨区域测试文件

```bash
echo "cross-region write from $(hostname) $(date -u)" | rclone rcat ds:rs-slurm/_test-cross.txt
```

**rs-nyc2-h100x1-1 和 rs-atl1-8vcpu-1**：各读一次，内容应与 sfo2 写入的一致

```bash
rclone cat ds:rs-slurm/_test-cross.txt
```

**rs-atl1-0**：清理测试文件

```bash
rclone deletefile ds:rs-slurm/_test-rs-atl1-0.txt
rclone deletefile ds:rs-slurm/_test-cross.txt
rclone ls ds:rs-slurm/ | wc -l    # 清完应为 0
```

[↑ 返回目录](#top)

### 2.4 挂载（rclone mount，4 台） <a id="s9"></a>

bucket 挂成本地目录 `/mnt/ds`（systemd 管理：开机自启、挂掉自动拉起）。任何一台写文件，其他几台几秒内可读。

**1) 装 fuse3（4 台）**

```bash
for ip in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do
  ssh root@$ip 'apt-get update -qq && apt-get install -y fuse3'
done
```

- 为什么装：`rclone mount` 是 FUSE 用户态文件系统，需要内核 fuse + `/dev/fuse` 设备节点 + libfuse3。Ubuntu 24.04 内核 fuse **内置**、本镜像 `/dev/fuse` 开机即由 udev 建好（实测 19:19 已存在）、rclone 官方二进制**静态链接**（libfuse3 已编入）——所以在本镜像上这步是**防御性**的，`/dev/fuse` 已存在时可跳过；保留它是为别的镜像兜底（无该包且无 `/dev/fuse` 时 mount 会失败）。

**2) systemd 服务（4 台同一份）**

```bash
for ip in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do
  ssh root@$ip '
    mkdir -p /mnt/ds
    cat > /etc/systemd/system/rclone-ds.service <<UNIT
[Unit]
Description=rclone mount ds:rs-slurm -> /mnt/ds
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/bin/rclone mount ds:rs-slurm /mnt/ds --vfs-cache-mode writes --vfs-write-back 1s --dir-cache-time 5s --umask 022 --allow-non-empty --log-level INFO
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT
    systemctl daemon-reload && systemctl enable --now rclone-ds'
done
```

- `--vfs-cache-mode writes`：写缓存，文件关闭后分块上传；
- `--vfs-write-back 1s`：关闭文件 1 秒后开始上传（默认 5s，调小让别的机器更快看到）；
- `--dir-cache-time 5s`：读端目录列表 5 秒刷新一次（"多快可见"的主因，要更快可降到 2s）；
- rclone 1.76 **没有** `rclone config rename` 子命令，改 remote 名直接编辑 rclone.conf 的 `[名字]` 行。

**3) 验证**

```bash
systemctl is-active rclone-ds    # active
mount | grep /mnt/ds             # ds:rs-slurm on /mnt/ds type fuse.rclone (rw,...)
ls /mnt/ds
```

**4) 跨机器可见性测试（手工可跑）**

```bash
# 每台各写一个文件（在对应机器上，或经操作机 ssh）
echo "from $(hostname) $(date -u)" > /mnt/ds/quick-$(hostname).txt
# ~12s 后，任意一台上应看到 4 个文件且内容正确
ls /mnt/ds
cat /mnt/ds/quick-rs-sfo2-mi300x8-1.txt
# 测完清理（任一台）
rm /mnt/ds/quick-*.txt
```

实测（2026-11-15）：4 台写 4 个文件，12 s 后 4 台全部可见、跨区域读回内容一致；计时测试（读端先起 1s 粒度的轮询、写端随后写入）sfo2 / nyc2 均在**写入后 ~4–6 s** 看到新文件（= 1s write-back + ≤5s 目录缓存 + 跨区域 RTT）。

- **没有跨机器文件锁**：挂载目录不是分布式文件系统，多台并发写同一个文件会互相覆盖；约定"一个文件一台机器写"；
- 挂载上的文件读写性能受 S3 API 限制（每次小读写 = 一次 S3 请求），批量搬大数据直接用 `rclone copy` / `rclone sync` 更高效。

[↑ 返回目录](#top)

## 3. Slurm 集群 <a id="s10"></a>

> **状态**：3.1–3.8 已于 2026-11-15 全部执行并验证通过（4 台 23.11.4，三个分区 idle，cpu / nvidia / amd 作业与会计均正常）。执行中发现 4 处与初稿不符，已在对应小节改正：AMD `gres.conf` 必须带 `File=`（3.5）、AMD 节点拓扑为 2×80（3.5）、`/etc/hosts` 要删 `127.0.1.1` 行（3.3）、`srun` 会吃 stdin（3.8）。3.9 清单已逐项更新。

> 本章只写操作；GPU 与 Slurm 的集成原理（GRES、`File=`、cgroup 隔离、NUMA、AutoDetect、NVIDIA/AMD 差异）见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md)。

Ubuntu 24.04 apt 源的 Slurm **23.11.4** + MUNGE 0.5.15，cgroup v2，经典布局（`slurm.conf` 每台都要有，**没有 `common.conf`**——"23.11 起 slurmd 不读 slurm.conf"的说法不适用于这个版本）。

角色与分区：

| 机器 | 角色 | 规格 | 分区 |
|---|---|---|---|
| rs-atl1-0 | head：slurmctld + slurmdbd + MariaDB | 8C / 16GB | — |
| rs-atl1-8vcpu-1 | CPU compute | 8C / 16GB | cpu |
| rs-nyc2-h100x1-1 | GPU compute（NVIDIA H100 80GB ×1） | 20C / 240GB | nvidia |
| rs-sfo2-mi300x8-1 | GPU compute（AMD MI300X ×8） | 160C / 1.9TB | amd |

按 GPU 厂商分两个分区（nvidia / amd）：作业镜像依赖 CUDA 或 ROCm 栈，混在一个分区里 `--gpus` 无从选择。

> **跨区域说明**：slurmctld 在 atl1，两台 GPU 节点距离 22 / 58 ms。调度、注册这类低频协议不受影响；**作业步骤启动、`sacct` 查询、多节点 MPI 通信**会比同区域慢。通信密集型多节点作业优先放同区域（nvidia 与 amd 分区跨区，本来就组不了多节点 GPU 作业）。
>
> **作业脚本与数据**：sbatch 脚本由 slurmctld 通过协议直接传给 slurmd，**不需要共享存储**；`--output` 日志与作业数据放 `/mnt/ds`（第 2 章，4 台可见）。

总流程：装包 → 对时 → hosts → 同步 MUNGE key → 写配置并分发 → 建会计库 → 启动 → 验证。唯一的跨机器依赖是共享 MUNGE key（3.4），其余各步相互独立，可并行。

[↑ 返回目录](#top)

### 3.1 装包 <a id="s11"></a>

| 角色 | 命令 |
|---|---|
| head | `apt-get install -y chrony munge slurmctld slurmdbd mariadb-server libpmix2t64` |
| CPU compute | `apt-get install -y chrony munge slurmd libpmix2t64 docker.io` |
| CPU compute / AMD GPU compute | `apt-get install -y chrony munge slurmd slurm-client libpmix2t64 docker.io`（AMD 镜像**没有**预装 docker，实测确认） |
| NVIDIA GPU compute | `apt-get install -y chrony munge slurmd slurm-client libpmix2t64`（镜像预装 docker 29.1.3 + nvidia-container-toolkit，实测确认） |

```bash
ssh root@165.245.131.109 'apt-get update -qq && apt-get install -y chrony munge slurmctld slurmdbd mariadb-server libpmix2t64'
for h in 129.212.184.73 159.65.99.3; do ssh root@$h 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64 docker.io'; done
ssh root@162.243.215.52 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64'
```

- `slurmctld` 只装 head；`slurmd` 只装跑作业的节点；`slurmdbd` + `mariadb-server` 是会计（3.6）；`chrony`/`munge` 4 台都要；
- `slurm-client`（sbatch / srun / sinfo / squeue / sacct 等客户端命令）**3 台计算节点都要显式装**——实测 `slurmd` 并不依赖它（只依赖 `slurm-wlm-basic-plugins` + `munge`），不装节点上就没有提交/查询命令；head 经 `slurmctld` 的依赖自动带上；
- `docker.io` 装 CPU 节点与 AMD 节点（AMD 镜像没预装 docker，2026-11-15 实测确认：无二进制、无 dpkg 记录）；NVIDIA 节点已预装，不装；
- 包会自动创建 `munge` / `slurm` 系统用户，不用手动建；
- 两个包名坑（Ubuntu 24.04 实测通用）：**没有 `munge-tools` 包**（`munge`/`unmunge` 都在 `munge` 包里）；**`libpmix2t64` 必须另装**——不装 slurmctld 报 `can not load PMIx library`，`srun` 起不了步骤；
- **4 台版本必须一致**：装完各查 `slurmd -V` / `slurmctld -V` 应为 23.11.4（2026-11-15 实测：4 台含两台 AI/ML 镜像均为 23.11.4，munge 0.5.15）；
- 安装副作用（2026-11-15 实测）：`munge` 装完自动 active；head 的 `slurmctld`/`slurmdbd` 保持 inactive（包不自动拉起）；计算节点 `slurmd` 为 **failed**（还没有 slurm.conf、注册不了，正常，3.7 分发配置后 `enable --now` 拉起）；`slurmdbd -V` 要等 slurmdbd.conf 存在后才不报错。

[↑ 返回目录](#top)

### 3.2 时间同步（4 台） <a id="s12"></a>

MUNGE 票据只活 300 秒，时钟漂几秒就可能认证失败。

```bash
for h in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do ssh root@$h 'systemctl disable --now systemd-timesyncd; systemctl enable --now chrony'; done
for h in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do ssh root@$h 'echo $(hostname): $(chronyc tracking | grep "System time")'; done   # 微秒~毫秒级
```

先停 `systemd-timesyncd`，避免两个 NTP 客户端互相干扰。

[↑ 返回目录](#top)

### 3.3 /etc/hosts（4 台） <a id="s13"></a>

> 实测（2026-11-15）：4 台默认都有一行 `127.0.1.1 <本机主机名>`，会让每台机器把**自己的名字解析成回环**、与别的机器看到的内网 IP 不一致，违反下面"解析结果必须一致"的要求。追加内网映射后，要**删掉这一行**（先备份）：
> ```bash
> for h in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do ssh root@$h 'cp --update=none /etc/hosts /etc/hosts.bak-pre-slurm; sed -i "/^127\.0\.1\.1 /d" /etc/hosts'; done
> ```
> 验证：4 台上 `getent hosts rs-atl1-0 rs-atl1-8vcpu-1 rs-nyc2-h100x1-1 rs-sfo2-mi300x8-1` 都应只返回内网 IP。

用内网 IP（跨区域经 VPC Peering 可达，见 1.2）。MUNGE 与 Slurm 都按主机名识别节点，**各机器解析结果必须一致**：

```bash
for h in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do ssh root@$h 'grep -q rs-sfo2-mi300x8-1 /etc/hosts || cat >> /etc/hosts <<EOF
10.128.16.2  rs-atl1-0
10.128.16.3  rs-atl1-8vcpu-1
10.100.0.13  rs-nyc2-h100x1-1
10.120.0.3   rs-sfo2-mi300x8-1
EOF'; done
```

[↑ 返回目录](#top)

### 3.4 同步 MUNGE key <a id="s14"></a>

所有节点必须用**同一份** `/etc/munge/munge.key`。droplet 之间没有互相 ssh 的密钥，由操作机中转——**管道直接流转，key 不落地到操作机磁盘**：

```bash
# head 上 munge 的 key 是首次启动时自动生成的；确保它在跑并开机自启
ssh root@165.245.131.109 'systemctl enable --now munge'

for h in 129.212.184.73 159.65.99.3 162.243.215.52; do
  ssh root@165.245.131.109 'cat /etc/munge/munge.key' | ssh root@$h '
    cat > /etc/munge/munge.key
    chown munge:munge /etc/munge/munge.key && chmod 400 /etc/munge/munge.key   # 属主/权限不对 munge 拒绝启动
    systemctl enable munge && systemctl restart munge'    # 用 restart：munge 若已带自己生成的 key 在跑，不重启不加载新 key
done
```

**验证必须跨节点**——只做本机 `munge | unmunge` 只能证明本机自洽，查不出 key 不一致：

```bash
# head 签票据，各节点验票；每行都应是 Success (0)
for h in 129.212.184.73 159.65.99.3 162.243.215.52; do
  printf "%s: " $h; ssh root@165.245.131.109 'munge -n' | ssh root@$h 'unmunge | grep STATUS'
done
```

失败按序排查：key 是否一致（`md5sum`）→ 权限是否 400、属主是否 munge → 时钟是否漂移 → 主机名解析。

[↑ 返回目录](#top)

### 3.5 Slurm 配置（写一份、分发到全部节点） <a id="s15"></a>

4 个文件：`slurm.conf` + `cgroup.conf`（4 台相同）、`gres.conf`（**仅 head + 2 GPU 节点**）、`slurmdbd.conf`（仅 head）。

**`slurm.conf`**（4 台内容相同）：

```
ClusterName=rs-hpc                  # 事后改名会触发 "CLUSTER NAME MISMATCH"，一开始就起好
SlurmUser=slurm
AuthType=auth/munge                 # 23.11 已无 CryptoType 参数，别写
SlurmctldHost=rs-atl1-0
SlurmctldPort=6817
SlurmdPort=6818

# 状态目录（Debian 包预建、slurm 属主；别用 /var/spool，slurm 用户无权建目录）
StateSaveLocation=/var/lib/slurm/slurmctld
SlurmdSpoolDir=/var/lib/slurm/slurmd

ProctrackType=proctrack/cgroup
TaskPlugin=task/affinity,task/cgroup
ReturnToService=2
LaunchParameters=disable_send_gids  # 各节点本地解析用户组（head 无 docker 组，否则作业里缺 docker 组）
SchedulerType=sched/backfill
SelectType=select/cons_tres         # 跟踪 GPU（GRES）必须用 cons_tres
SelectTypeParameters=CR_Core_Memory
DefMemPerCPU=1800                   # cpu 分区：15000/8 取 1800；GPU 节点按分区覆盖（见下）
GresTypes=gpu                       # GRES 类型名是 gpu，不是 nvidia/amd

# 会计：slurmctld → slurmdbd → MariaDB（都在 head）
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageHost=rs-atl1-0
AccountingStoragePort=6819          # 须与 slurmdbd.conf 的 DbdPort 一致
AccountingStorageTRES=gres/gpu        # 让 sacct / sreport 记录 GPU（默认不记）；改后要重启 slurmctld，只对之后的作业生效（原理见 concepts 1.6）

# 节点（RealMemory 留 ~2% 余量防 cgroup OOM；NodeName 必须显式节点名，不能用方括号 hostlist）
NodeName=rs-atl1-8vcpu-1     CPUs=8   RealMemory=15000   Sockets=1 CoresPerSocket=8   ThreadsPerCore=1 State=UNKNOWN
NodeName=rs-nyc2-h100x1-1    CPUs=20  RealMemory=240000  Sockets=1 CoresPerSocket=20  ThreadsPerCore=1 Gres=gpu:1 State=UNKNOWN
NodeName=rs-sfo2-mi300x8-1   CPUs=160 RealMemory=1920000 Sockets=2 CoresPerSocket=80  ThreadsPerCore=1 Gres=gpu:8 State=UNKNOWN   # 实测 2 路×80 核（slurmd -C），写 1×160 会告警 "Node reconfigured socket/core boundaries"

# 分区（参数写同一行；GPU 分区 DefMemPerCPU 覆盖全局：240000/20、1920000/160 均 ≈12000，取 11000）
PartitionName=cpu    Nodes=rs-atl1-8vcpu-1    Default=YES MaxTime=24:00:00
PartitionName=nvidia Nodes=rs-nyc2-h100x1-1   DefMemPerCPU=11000 MaxTime=24:00:00
PartitionName=amd    Nodes=rs-sfo2-mi300x8-1  DefMemPerCPU=11000 MaxTime=24:00:00
```

**`cgroup.conf`**（4 台，cgroup v2）：

```
CgroupPlugin=cgroup/v2
ConstrainCores=yes        # 作业独占绑定的核
ConstrainRAMSpace=yes     # 内存超申请量只杀作业自己
ConstrainDevices=yes      # 按 GRES 限制可访问的设备（NVIDIA、AMD 节点都有效，见下）
```

`ConstrainDevices` 在 NVIDIA 和 AMD 节点上都有效（实测，原理与 open 实测表见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 3.6）；`/dev/dri/card*` 不受限、容器不受限，也在那里说明。

**`gres.conf`**（**只放 head + 2 GPU 节点**；CPU 节点上放它 slurmd 会去校验不存在的设备直接 fatal）：

```
NodeName=rs-nyc2-h100x1-1 Name=gpu File=/dev/nvidia0
# AMD：每张卡一行，File 递增；Cores 必须按整个 socket 列（GPU 0-3 在 socket0，4-7 在 socket1）；Flags=amd_gpu_env 显式用 ROCR_VISIBLE_DEVICES
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD129 Cores=0-79   Flags=amd_gpu_env
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD137 Cores=0-79   Flags=amd_gpu_env
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD145 Cores=0-79   Flags=amd_gpu_env
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD153 Cores=0-79   Flags=amd_gpu_env
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD161 Cores=80-159 Flags=amd_gpu_env
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD169 Cores=80-159 Flags=amd_gpu_env
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD177 Cores=80-159 Flags=amd_gpu_env
NodeName=rs-sfo2-mi300x8-1 Name=gpu File=/dev/dri/renderD185 Cores=80-159 Flags=amd_gpu_env
```

- 原理见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 第 3 章：`File=` 必需（3.3）、NUMA 与 `Cores=`（3.7）、`Flags=amd_gpu_env`（3.5）、`AutoDetect` 取舍（3.8）；
- NVIDIA 节点：`File=/dev/nvidia0`；该 apt 包没有 nvml 插件，只能显式写；
- AMD 节点：**必须带 `File=`**，写数量（`Name=gpu:8` / `Count=8`）会被忽略、节点 `INVAL+DRAIN`。8 张物理卡的设备文件是 `renderD129,137,145,153,161,169,177,185`，查法：`ls -l /dev/dri/by-path | grep -E '0000:(83|8b|93|9b|a3|ab|b3|bb):00.0-render'`（总线号来自 `rocm-smi --showbus`）；
- 每张卡的 NUMA：`cat /sys/bus/pci/devices/0000:<bus>:00.0/numa_node`；生效后 `scontrol show node` 应为 `Gres=gpu:8(S:0-1)`；
- 改完 gres.conf / 节点定义要**重启** slurmctld 与 slurmd（`reconfigure` 不够），被置 INVAL 的节点再 `scontrol update nodename=... state=resume`；
- 写错类型名/数量报 `Invalid GRES configured on node ...`。

**`slurmdbd.conf`**（仅 head）：

```
DbdPort=6819                          # 23.11 参数名（旧名 SlurmdbdPort 不认识）
AuthType=auth/munge
StorageType=accounting_storage/mysql  # 下划线写法
StorageHost=localhost
StorageUser=slurm
StoragePass=slurm-acct-2026           # 测试用；生产请换强密码
StorageLoc=slurm_acct_db
SlurmUser=slurm
```

> 这个文件**没有** `StateSaveLocation` / `CryptoType` 参数，写了报 `unrecognized key`。

**分发**：

```bash
for h in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do scp slurm.conf cgroup.conf root@$h:/etc/slurm/; done
for h in 165.245.131.109 159.65.99.3 162.243.215.52; do scp gres.conf root@$h:/etc/slurm/; done    # head + 2 GPU 节点
scp slurmdbd.conf root@165.245.131.109:/etc/slurm/
ssh root@165.245.131.109 'chown slurm:slurm /etc/slurm/slurmdbd.conf && chmod 600 /etc/slurm/slurmdbd.conf'   # 否则 slurmdbd 拒绝启动

# 校验一致性（slurm.conf / cgroup.conf 的哈希 4 台应相同；Slurm 也会比对并告警）
for h in 165.245.131.109 129.212.184.73 159.65.99.3 162.243.215.52; do ssh root@$h 'echo $(hostname) $(md5sum /etc/slurm/slurm.conf /etc/slurm/cgroup.conf | cut -c1-8)'; done
```

[↑ 返回目录](#top)

### 3.6 会计库（仅 head） <a id="s16"></a>

MariaDB 只被本机 slurmdbd 访问（账号 `'slurm'@'localhost'`，不暴露到 VPC），库名/账号/密码必须与 slurmdbd.conf 一致：

```bash
ssh root@165.245.131.109 '
  systemctl enable --now mariadb
  mysql <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS "slurm"@"localhost" IDENTIFIED BY "slurm-acct-2026";
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO "slurm"@"localhost";
FLUSH PRIVILEGES;
SQL
  mkdir -p /var/lib/slurm/slurmdbd && chown slurm:slurm /var/lib/slurm/slurmdbd'
```

数据在 head 本地盘 `/var/lib/mysql`（不在 `/mnt/ds`）——生产环境定期 `mysqldump`。

[↑ 返回目录](#top)

### 3.7 启动服务 <a id="s17"></a>

```bash
# head：先 dbd 后 ctld（启用会计时 slurmctld 要连 slurmdbd）
ssh root@165.245.131.109 'systemctl enable --now slurmdbd && systemctl enable --now slurmctld'
# 计算节点：slurmd 启动后自动向 slurmctld 注册
for h in 129.212.184.73 159.65.99.3 162.243.215.52; do ssh root@$h 'systemctl enable --now slurmd'; done
```

之后改配置：先分发文件 → head 上 `scontrol reconfigure`，不必重启。

[↑ 返回目录](#top)

### 3.8 验证 <a id="s18"></a>

在 head 上执行：

```bash
# 注意：经 `ssh root@head bash -s` 喂脚本时，每个 srun 要加 `</dev/null`，否则 srun 会吃掉 stdin 里脚本的剩余部分，后面的命令不执行
sinfo -N -l                              # 3 个节点 idle：cpu / nvidia / amd 分区各 1
scontrol show node rs-nyc2-h100x1-1      # Gres=gpu:1、State=IDLE
scontrol show node rs-sfo2-mi300x8-1     # Gres=gpu:8、State=IDLE
srun -p cpu -N1 --ntasks=1 hostname
srun -p nvidia --gpus=1 sh -c 'echo CUDA_VISIBLE_DEVICES=$CUDA_VISIBLE_DEVICES; nvidia-smi --query-gpu=name,memory.total --format=csv'
srun -p amd --gpus=1 sh -c 'echo HSA_VISIBLE_DEVICES=$HSA_VISIBLE_DEVICES; rocm-smi | head -12'
squeue                                   # 应为空
sacct -X --start=now-1hour -o JobID,JobName,Partition,AllocTRES%60,State
```

- **实测（2026-11-15）**：`sinfo` 3 节点 idle；cpu `srun hostname` 正常；nvidia `--gpus=1` → `CUDA_VISIBLE_DEVICES=0`、`nvidia-smi -L` 见 H100；amd `--gpus=2` → `ROCR_VISIBLE_DEVICES=0,1`、`--gpus=8` → `0..7` 且 `rocm-smi` 见 8 张；跨区 srun 启动 ~0.6 s；`sacct` 记录全部作业，`sacctmgr show cluster` 见 `rs-hpc`；加 `AccountingStorageTRES=gres/gpu` 后（2026-11-15 实测）`--gpus=3` 的作业 `AllocTRES` 含 `gres/gpu=3`，nvidia `--gpus=1` 含 `gres/gpu=1`，不申请 GPU 的作业不含。AMD 节点的变量是 `ROCR_VISIBLE_DEVICES`（`HIP_`/`HSA_VISIBLE_DEVICES` 为空）；
- 3 台计算节点各查一次 `command -v sbatch srun sinfo sacct`，应都有输出（slurm-client，3.1）；
- `--gpus=1` 才对：23.11 里旧短参数 `--gpu=` 已移除（报 "option is ambiguous"）；sbatch 里用 `#SBATCH --gpus-per-node=1`；
- 没有 `scontrol purge` 这个命令；
- `sacct` 写库有延迟（十几秒），刚跑完立刻查可能是空的。

**排错**（compute 上 `journalctl -u slurmd`，head 上 `journalctl -u slurmctld`）：

| 现象 | 原因与处理 |
|---|---|
| 注册失败 / 认证报错 | 经典三件套：MUNGE key 不一致（3.4 跨节点验证）、时钟漂移、主机名解析不一致 |
| `fatal: Unable to determine this slurmd's NodeName` | slurm.conf 的 NodeName 用了方括号 hostlist，改显式节点名 |
| `Invalid GRES configured on node ...` | gres.conf 的类型名/数量与 `Gres=`/`GresTypes` 不一致（都应是 gpu） |
| `You are running with a database but ... no TRES` | 启用了会计但 slurmdbd 没起来；先 dbd 后 ctld |
| `can not load PMIx library` | 漏装 `libpmix2t64` |
| `unrecognized key: ...` | 参数名是旧教程的，对照 23.11 man 页 |
| slurmd 注册被拒 / 行为异常 | 两端 Slurm 版本不一致（GPU 镜像的 apt 版本，3.9 清单 #5） |

[↑ 返回目录](#top)

### 3.9 执行时验证清单（AMD 相关） <a id="s19"></a>

1. ✅ **AMD GRES**（已验证 2026-11-15）：必须 `File=/dev/dri/renderD[...]`（见 3.5，原理见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 3.3）；生效后 `Gres=gpu:8`；
2. ✅ **GRES 数量一致性**（已验证）：修正 `File=` 后两端无 mismatch，节点 resume 后 idle；
3. ✅ **可见设备变量与隔离**（已验证；`Flags=amd_gpu_env`、`Cores=` 已加入 gres.conf）：AMD 用 `ROCR_VISIBLE_DEVICES`（`--gpus=2` → `0,1`），cgroup 设备隔离有效；原理与边界（容器、card 节点）见 [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) 3.6、3.5；
4. **作业里的 docker 组**（⚠️ 未真正验证：本次用 root 提交，`id -nG` 只有 root，需用普通用户重测）：`LaunchParameters=disable_send_gids` 后验证 3 台计算节点作业里 `id` 含本地 docker 组（两台 GPU 镜像的 docker 现状已确认：NVIDIA 预装 29.1.3 + nvidia-container-toolkit；AMD **无** docker，3.1 的 `docker.io` 已覆盖）；AMD 节点容器里用 GPU（rocm `--device /dev/kfd --device /dev/dri` 或 container toolkit）在容器化章节单独验证；
5. ✅ ~~4 台 Slurm 版本一致~~ **已验证（2026-11-15）**：4 台（含两台 AI/ML 镜像）apt 源版本均 23.11.4；
6. ✅ **跨区域步骤启动延迟**（已验证）：`srun -p amd` 启动 ~0.6 s，可接受。

其他实测发现：slurmctld 日志有 `Configured MailProg is invalid`（未装邮件程序，不影响使用；需要邮件通知时再配 `MailProg`）。

[↑ 返回目录](#top)

## 4. 在计算节点（host）上安装 PyTorch <a id="s20"></a>

> **状态**：已于 2026-11-15 在 3 台计算节点安装并验证。**注意 AMD 节点装的是 2.14.1，不是 2.15.0**：截至本日 PyTorch 官方没有任何 2.15.0 的 ROCm wheel（见 4.1）。

直接装在宿主机上（不是容器），每台一份，放进独立 venv；不放 `/mnt/ds`（S3 挂载，大量小文件读取很慢，也不适合放 Python 环境）。

[↑ 返回目录](#top)

### 4.1 版本与 wheel 来源 <a id="s21"></a>

| 节点 | 分区 | 装的版本 | 安装目录 | wheel 来源 |
|---|---|---|---|---|
| rs-atl1-8vcpu-1 | cpu | `2.15.0+cpu` | `/opt/torch-2.15.0` | `https://download.pytorch.org/whl/cpu` |
| rs-nyc2-h100x1-1 | nvidia | `2.15.0+cu132`（CUDA 13.2、cuDNN 9.26） | `/opt/torch-2.15.0` | PyPI 默认源（Linux x86_64 的默认 wheel 就是 cu132 构建） |
| rs-sfo2-mi300x8-1 | amd | `2.14.1+rocm7.2`（HIP 7.2.53211） | `/opt/torch-2.14.1` | `https://download.pytorch.org/whl/rocm7.2` |

为什么 AMD 不是 2.15.0（2026-11-15 用 `pip index versions torch --index-url ...` 逐个源查）：

| 源 | 最新 torch |
|---|---|
| `cpu` | 2.15.0 |
| `cu132` | 2.15.0 |
| `cu130` / `cu126` | 2.14.1 |
| `rocm7.2` | **2.14.1** |
| `rocm7.1` | 2.13.0 |
| `rocm7.0` / `rocm6.4` | 2.10.0 / 2.9.1 |
| `rocm7.3` 及以上 | 不存在 |

- PyPI 默认的 2.15.0 是 **CUDA** 构建，AMD 上不能用；要装 2.15.0 只能等官方发布 ROCm wheel，或在节点上从源码编译（本次未做）；
- 选 `rocm7.2` 而不是与驱动同版本的 `rocm7.1`（2.13.0）：版本最接近 2.15.0。节点上装的是 ROCm **7.1.3**（`amdgpu-dkms 7.1.3`），wheel 自带 ROCm 7.2 的用户态库，**实测可用**（见 4.3）；
- 同理，NVIDIA 节点驱动是 580.196.07，而 wheel 是 CUDA 13.2，**实测可用**；
- 以后升级先查源里有没有目标版本：`pip index versions torch --index-url https://download.pytorch.org/whl/<cpu|cu132|rocm7.2>`。

[↑ 返回目录](#top)

### 4.2 安装步骤 <a id="s22"></a>

Ubuntu 24.04 的系统 Python 是 3.12，且 PEP 668 禁止直接 `pip install`，所以用 venv。节点上默认没有 `python3.12-venv`，需要先装（3 台都装了，会连带 `python3-pip-whl`、`python3-setuptools-whl`）：

```bash
# 每台节点，以 root 执行（cpu 节点示例；NVIDIA 节点去掉 --index-url；AMD 节点见下表）
python3 -c 'import ensurepip' 2>/dev/null || { apt-get update -qq && apt-get install -y -qq python3.12-venv; }
python3 -m venv /opt/torch-2.15.0
/opt/torch-2.15.0/bin/pip install --upgrade pip
/opt/torch-2.15.0/bin/pip install torch==2.15.0 --index-url https://download.pytorch.org/whl/cpu
```

| 节点 | venv 目录 | 安装命令 |
|---|---|---|
| cpu | `/opt/torch-2.15.0` | `pip install torch==2.15.0 --index-url https://download.pytorch.org/whl/cpu` |
| nvidia | `/opt/torch-2.15.0` | `pip install torch==2.15.0`（走 PyPI 默认源，会连带装 `nvidia-*-cu13`、`triton` 等 CUDA 库，约数 GB） |
| amd | `/opt/torch-2.14.1` | `pip install torch==2.14.1 --index-url https://download.pytorch.org/whl/rocm7.2`（连带 `triton-rocm`） |

- 三台的 `/` 盘分别有 307 GB / 680 GB / 2.0 TB 可用，不用担心空间；
- 没装 numpy：torch 不依赖它，`import torch` 会有 `Failed to initialize NumPy: No module named 'numpy'` 的警告，**不影响 torch 本身**；要用 numpy 的代码再 `pip install numpy`；
- 没有加进 `PATH`，要用请写完整路径：`/opt/torch-2.15.0/bin/python`（AMD 是 `/opt/torch-2.14.1/bin/python`）。

[↑ 返回目录](#top)

### 4.3 验证（2026-11-15 实测） <a id="s23"></a>

**在节点上直接验证**（在 nuc 上执行；脚本经 stdin 送到各节点，用各自的 venv 运行）：

```bash
cat > /tmp/verify_torch.py <<'PY'
import torch

print("torch      :", torch.__version__)
print("cuda       :", torch.version.cuda, "| hip:", torch.version.hip)
print("available  :", torch.cuda.is_available(), "| devices:", torch.cuda.device_count())
if torch.cuda.is_available():
    for i in range(torch.cuda.device_count()):
        a = torch.randn(4096, 4096, device=f"cuda:{i}")
        b = a @ a
        torch.cuda.synchronize(i)
        print(f"gpu {i}      : {torch.cuda.get_device_name(i)} | matmul ok: {bool(torch.isfinite(b).all())}")
else:
    a = torch.randn(2000, 2000)
    print("cpu threads:", torch.get_num_threads(), "| matmul ok:", bool(torch.isfinite(a @ a).all()))
PY

for spec in "rs-atl1-8vcpu-1 129.212.184.73 /opt/torch-2.15.0" \
            "rs-nyc2-h100x1-1 162.243.215.52 /opt/torch-2.15.0" \
            "rs-sfo2-mi300x8-1 159.65.99.3 /opt/torch-2.14.1"; do
  set -- $spec
  echo "=== $1 ($2)  $3"
  ssh root@$2 "$3/bin/python -W ignore -" < /tmp/verify_torch.py
done
```

| 节点 | 结果 |
|---|---|
| cpu | `torch 2.15.0+cpu`，`cuda: None`，8 线程，矩阵乘法正常 |
| nvidia | `torch 2.15.0+cu132`，`cuda 13.2`，`cudnn 92600`，`available: True`，`NVIDIA H100 80GB HBM3`，GPU 矩阵乘法正常 |
| amd | `torch 2.14.1+rocm7.2`，`hip 7.2.53211`，`available: True`，8 张 `AMD Instinct MI300X VF`，GPU 矩阵乘法正常 |

**通过 Slurm 作业验证**（与第 3 章的隔离一致；在 head 上执行）：

```bash
Q='import torch; n=torch.cuda.device_count(); print(torch.__version__, "| gpus visible:", n, "|", [torch.cuda.get_device_name(i) for i in range(n)][:1])'

srun -p cpu    -n1       /opt/torch-2.15.0/bin/python -W ignore -c "$Q" </dev/null   # 2.15.0+cpu, 0
srun -p nvidia --gpus=1  /opt/torch-2.15.0/bin/python -W ignore -c "$Q" </dev/null   # 2.15.0+cu132, 看到 1 张 H100
srun -p nvidia -n1       /opt/torch-2.15.0/bin/python -W ignore -c "$Q" </dev/null   # 不申请 GPU：0 张
srun -p amd    --gpus=2  /opt/torch-2.14.1/bin/python -W ignore -c "$Q" </dev/null   # 2.14.1+rocm7.2, 看到 2 张
srun -p amd    -n1       /opt/torch-2.14.1/bin/python -W ignore -c "$Q" </dev/null   # 不申请 GPU：0 张
```

即 torch 只能看到作业分到的卡，不申请 GPU 时看到 0 张（cgroup 设备隔离在 PyTorch 层面同样生效）。

[↑ 返回目录](#top)

### 4.4 在作业里使用 <a id="s24"></a>

```bash
#!/bin/bash
#SBATCH -p nvidia
#SBATCH --gpus=1
/opt/torch-2.15.0/bin/python train.py     # amd 分区改用 /opt/torch-2.14.1/bin/python
```

- 脚本和数据放 `/mnt/ds`（4 台可见，见第 2 章）；解释器在各节点本地，**路径固定**，不要把 venv 复制到 `/mnt/ds` 当共享环境；
- 想固定同一个入口，可在各节点建软链接（如 `/opt/torch -> /opt/torch-2.15.0`），本次未做；
- **两个分区的 Python 环境不同**（CUDA 与 ROCm 不能混用），作业脚本要按分区选解释器。

[↑ 返回目录](#top)

## 附录：验证命令的原始输出 <a id="appendix"></a>

在 head（`rs-atl1-0`）上直接执行的原始输出，未做删改（输出内嵌的时间戳为集群 UTC 时间；获取时 3 个计算节点均为 IDLE，无运行中作业）。可对照第 3 章的配置与 [3.8 验证](#s18) 的期望值：AMD 节点 `Gres=gpu:8(S:0-1)`（卡按 socket 绑定，3.5）、GPU 分区 `DefMemPerCPU=11000`（3.5）、cgroup 设备隔离开关（A.4 的 `ConstrainDevices`）。

### A.1 `sinfo` <a id="ap1"></a>

```
PARTITION AVAIL  TIMELIMIT  NODES  STATE NODELIST
cpu*         up 1-00:00:00      1   idle rs-atl1-8vcpu-1
nvidia       up 1-00:00:00      1   idle rs-nyc2-h100x1-1
amd          up 1-00:00:00      1   idle rs-sfo2-mi300x8-1
```

```
# sinfo -N -l
Mon Nov 16 04:41:15 2026
NODELIST           NODES PARTITION       STATE CPUS    S:C:T MEMORY TMP_DISK WEIGHT AVAIL_FE REASON
rs-atl1-8vcpu-1        1      cpu*        idle 8       1:8:1  15000        0      1   (null) none
rs-nyc2-h100x1-1       1    nvidia        idle 20     1:20:1 240000        0      1   (null) none
rs-sfo2-mi300x8-1      1       amd        idle 160    2:80:1 192000        0      1   (null) none
```

### A.2 `scontrol show node`（各节点） <a id="ap2"></a>

```
# scontrol show node rs-atl1-8vcpu-1
NodeName=rs-atl1-8vcpu-1 Arch=x86_64 CoresPerSocket=8
   CPUAlloc=0 CPUEfctv=8 CPUTot=8 CPULoad=0.00
   AvailableFeatures=(null)
   ActiveFeatures=(null)
   Gres=(null)
   NodeAddr=rs-atl1-8vcpu-1 NodeHostName=rs-atl1-8vcpu-1 Version=23.11.4
   OS=Linux 6.8.0-147-generic #147-Ubuntu SMP PREEMPT_DYNAMIC Thu Sep 24 11:33:16 UTC 2026
   RealMemory=15000 AllocMem=0 FreeMem=13096 Sockets=1 Boards=1
   State=IDLE ThreadsPerCore=1 TmpDisk=0 Weight=1 Owner=N/A MCS_label=N/A
   Partitions=cpu
   BootTime=2026-11-15T19:19:03 SlurmdStartTime=2026-11-16T00:26:28
   LastBusyTime=2026-11-16T01:17:01 ResumeAfterTime=None
   CfgTRES=cpu=8,mem=15000M,billing=8
   AllocTRES=
   CapWatts=n/a
   CurrentWatts=0 AveWatts=0
   ExtSensorsJoules=n/a ExtSensorsWatts=0 ExtSensorsTemp=n/a
```

```
# scontrol show node rs-nyc2-h100x1-1
NodeName=rs-nyc2-h100x1-1 Arch=x86_64 CoresPerSocket=20
   CPUAlloc=0 CPUEfctv=20 CPUTot=20 CPULoad=0.00
   AvailableFeatures=(null)
   ActiveFeatures=(null)
   Gres=gpu:1
   NodeAddr=rs-nyc2-h100x1-1 NodeHostName=rs-nyc2-h100x1-1 Version=23.11.4
   OS=Linux 6.8.0-147-generic #147-Ubuntu SMP PREEMPT_DYNAMIC Thu Sep 24 11:33:16 UTC 2026
   RealMemory=240000 AllocMem=0 FreeMem=229597 Sockets=1 Boards=1
   State=IDLE ThreadsPerCore=1 TmpDisk=0 Weight=1 Owner=N/A MCS_label=N/A
   Partitions=nvidia
   BootTime=2026-11-15T19:36:42 SlurmdStartTime=2026-11-16T00:26:28
   LastBusyTime=2026-11-16T01:17:06 ResumeAfterTime=None
   CfgTRES=cpu=20,mem=240000M,billing=20,gres/gpu=1
   AllocTRES=
   CapWatts=n/a
   CurrentWatts=0 AveWatts=0
   ExtSensorsJoules=n/a ExtSensorsWatts=0 ExtSensorsTemp=n/a
```

```
# scontrol show node rs-sfo2-mi300x8-1
NodeName=rs-sfo2-mi300x8-1 Arch=x86_64 CoresPerSocket=80
   CPUAlloc=0 CPUEfctv=160 CPUTot=160 CPULoad=0.07
   AvailableFeatures=(null)
   ActiveFeatures=(null)
   Gres=gpu:8(S:0-1)
   NodeAddr=rs-sfo2-mi300x8-1 NodeHostName=rs-sfo2-mi300x8-1 Version=23.11.4
   OS=Linux 6.8.0-147-generic #147-Ubuntu SMP PREEMPT_DYNAMIC Thu Sep 24 11:33:16 UTC 2026
   RealMemory=1920000 AllocMem=0 FreeMem=1883241 Sockets=2 Boards=1
   State=IDLE ThreadsPerCore=1 TmpDisk=0 Weight=1 Owner=N/A MCS_label=N/A
   Partitions=amd
   BootTime=2026-11-15T19:20:39 SlurmdStartTime=2026-11-16T00:26:28
   LastBusyTime=2026-11-16T04:30:26 ResumeAfterTime=None
   CfgTRES=cpu=160,mem=1875G,billing=160,gres/gpu=8
   AllocTRES=
   CapWatts=n/a
   CurrentWatts=0 AveWatts=0
   ExtSensorsJoules=n/a ExtSensorsWatts=0 ExtSensorsTemp=n/a
```

### A.3 `scontrol show partitions` <a id="ap3"></a>

```
PartitionName=cpu
   AllowGroups=ALL AllowAccounts=ALL AllowQos=ALL
   AllocNodes=ALL Default=YES QoS=N/A
   DefaultTime=NONE DisableRootJobs=NO ExclusiveUser=NO GraceTime=0 Hidden=NO
   MaxNodes=UNLIMITED MaxTime=1-00:00:00 MinNodes=0 LLN=NO MaxCPUsPerNode=UNLIMITED MaxCPUsPerSocket=UNLIMITED
   Nodes=rs-atl1-8vcpu-1
   PriorityJobFactor=1 PriorityTier=1 RootOnly=NO ReqResv=NO OverSubscribe=NO
   OverTimeLimit=NONE PreemptMode=OFF
   State=UP TotalCPUs=8 TotalNodes=1 SelectTypeParameters=NONE
   JobDefaults=(null)
   DefMemPerNode=UNLIMITED MaxMemPerNode=UNLIMITED
   TRES=cpu=8,mem=15000M,node=1,billing=8

PartitionName=nvidia
   AllowGroups=ALL AllowAccounts=ALL AllowQos=ALL
   AllocNodes=ALL Default=NO QoS=N/A
   DefaultTime=NONE DisableRootJobs=NO ExclusiveUser=NO GraceTime=0 Hidden=NO
   MaxNodes=UNLIMITED MaxTime=1-00:00:00 MinNodes=0 LLN=NO MaxCPUsPerNode=UNLIMITED MaxCPUsPerSocket=UNLIMITED
   Nodes=rs-nyc2-h100x1-1
   PriorityJobFactor=1 PriorityTier=1 RootOnly=NO ReqResv=NO OverSubscribe=NO
   OverTimeLimit=NONE PreemptMode=OFF
   State=UP TotalCPUs=20 TotalNodes=1 SelectTypeParameters=NONE
   JobDefaults=(null)
   DefMemPerCPU=11000 MaxMemPerNode=UNLIMITED
   TRES=cpu=20,mem=240000M,node=1,billing=20,gres/gpu=1

PartitionName=amd
   AllowGroups=ALL AllowAccounts=ALL AllowQos=ALL
   AllocNodes=ALL Default=NO QoS=N/A
   DefaultTime=NONE DisableRootJobs=NO ExclusiveUser=NO GraceTime=0 Hidden=NO
   MaxNodes=UNLIMITED MaxTime=1-00:00:00 MinNodes=0 LLN=NO MaxCPUsPerNode=UNLIMITED MaxCPUsPerSocket=UNLIMITED
   Nodes=rs-sfo2-mi300x8-1
   PriorityJobFactor=1 PriorityTier=1 RootOnly=NO ReqResv=NO OverSubscribe=NO
   OverTimeLimit=NONE PreemptMode=OFF
   State=UP TotalCPUs=160 TotalNodes=1 SelectTypeParameters=NONE
   JobDefaults=(null)
   DefMemPerCPU=11000 MaxMemPerNode=UNLIMITED
   TRES=cpu=160,mem=1875G,node=1,billing=160,gres/gpu=8
```

### A.4 `scontrol show config` <a id="ap4"></a>

```
Configuration data as of 2026-11-16T04:40:49
AccountingStorageBackupHost = (null)
AccountingStorageEnforce = none
AccountingStorageHost   = rs-atl1-0
AccountingStorageExternalHost = (null)
AccountingStorageParameters = (null)
AccountingStoragePort   = 6819
AccountingStorageTRES   = cpu,mem,energy,node,billing,fs/disk,vmem,pages,gres/gpu,gres/gpumem,gres/gpuutil
AccountingStorageType   = accounting_storage/slurmdbd
AccountingStorageUser   = N/A
AccountingStoreFlags    = (null)
AcctGatherEnergyType    = (null)
AcctGatherFilesystemType = (null)
AcctGatherInterconnectType = (null)
AcctGatherNodeFreq      = 0 sec
AcctGatherProfileType   = (null)
AllowSpecResourcesUsage = No
AuthAltTypes            = (null)
AuthAltParameters       = (null)
AuthInfo                = (null)
AuthType                = auth/munge
BatchStartTimeout       = 10 sec
BcastExclude            = /lib,/usr/lib,/lib64,/usr/lib64
BcastParameters         = (null)
BOOT_TIME               = 2026-11-16T00:26:27
BurstBufferType         = (null)
CliFilterPlugins        = (null)
ClusterName             = rs-hpc
CommunicationParameters = (null)
CompleteWait            = 0 sec
CoreSpecPlugin          = (null)
CpuFreqDef              = Unknown
CpuFreqGovernors        = OnDemand,Performance,UserSpace
CredType                = cred/munge
DebugFlags              = (null)
DefMemPerCPU            = 1800
DependencyParameters    = (null)
DisableRootJobs         = No
EioTimeout              = 60
EnforcePartLimits       = NO
Epilog                  = (null)
EpilogMsgTime           = 2000 usec
EpilogSlurmctld         = (null)
ExtSensorsType          = (null)
ExtSensorsFreq          = 0 sec
FairShareDampeningFactor = 1
FederationParameters    = (null)
FirstJobId              = 1
GetEnvTimeout           = 2 sec
GresTypes               = gpu
GpuFreqDef              = (null)
GroupUpdateForce        = 1
GroupUpdateTime         = 600 sec
HASH_VAL                = Match
HealthCheckInterval     = 0 sec
HealthCheckNodeState    = ANY
HealthCheckProgram      = (null)
InactiveLimit           = 0 sec
InteractiveStepOptions  = --interactive --preserve-env --pty $SHELL
JobAcctGatherFrequency  = 30
JobAcctGatherType       = (null)
JobAcctGatherParams     = (null)
JobCompHost             = localhost
JobCompLoc              = (null)
JobCompParams           = (null)
JobCompPort             = 0
JobCompType             = (null)
JobCompUser             = root
JobContainerType        = (null)
JobDefaults             = (null)
JobFileAppend           = 0
JobRequeue              = 1
JobSubmitPlugins        = (null)
KillOnBadExit           = 0
KillWait                = 30 sec
LaunchParameters        = disable_send_gids
Licenses                = (null)
LogTimeFormat           = iso8601_ms
MailDomain              = (null)
MailProg                = /bin/mail
MaxArraySize            = 1001
MaxBatchRequeue         = 5
MaxDBDMsgs              = 20012
MaxJobCount             = 10000
MaxJobId                = 67043328
MaxMemPerNode           = UNLIMITED
MaxNodeCount            = 3
MaxStepCount            = 40000
MaxTasksPerNode         = 512
MCSPlugin               = (null)
MCSParameters           = (null)
MessageTimeout          = 10 sec
MinJobAge               = 300 sec
MpiDefault              = (null)
MpiParams               = (null)
MULTIPLE_SLURMD         = Yes
NEXT_JOB_ID             = 175
NodeFeaturesPlugins     = (null)
OverTimeLimit           = 0 min
PluginDir               = /usr/lib/x86_64-linux-gnu/slurm-wlm
PlugStackConfig         = (null)
PowerParameters         = (null)
PowerPlugin             = (null)
PreemptMode             = OFF
PreemptParameters       = (null)
PreemptType             = (null)
PreemptExemptTime       = 00:00:00
PrEpParameters          = (null)
PrEpPlugins             = prep/script
PriorityParameters      = (null)
PrioritySiteFactorParameters = (null)
PrioritySiteFactorPlugin = (null)
PriorityDecayHalfLife   = 7-00:00:00
PriorityCalcPeriod      = 00:05:00
PriorityFavorSmall      = No
PriorityFlags           =
PriorityMaxAge          = 7-00:00:00
PriorityUsageResetPeriod = NONE
PriorityType            = priority/multifactor
PriorityWeightAge       = 0
PriorityWeightAssoc     = 0
PriorityWeightFairShare = 0
PriorityWeightJobSize   = 0
PriorityWeightPartition = 0
PriorityWeightQOS       = 0
PriorityWeightTRES      = (null)
PrivateData             = none
ProctrackType           = proctrack/cgroup
Prolog                  = (null)
PrologEpilogTimeout     = 65534
PrologSlurmctld         = (null)
PrologFlags             = (null)
PropagatePrioProcess    = 0
PropagateResourceLimits = ALL
PropagateResourceLimitsExcept = (null)
RebootProgram           = (null)
ReconfigFlags           = (null)
RequeueExit             = (null)
RequeueExitHold         = (null)
ResumeFailProgram       = (null)
ResumeProgram           = (null)
ResumeRate              = 300 nodes/min
ResumeTimeout           = 60 sec
ResvEpilog              = (null)
ResvOverRun             = 0 min
ResvProlog              = (null)
ReturnToService         = 2
SchedulerParameters     = (null)
SchedulerTimeSlice      = 30 sec
SchedulerType           = sched/backfill
ScronParameters         = (null)
SelectType              = select/cons_tres
SelectTypeParameters    = CR_CORE_MEMORY
SlurmUser               = slurm(64030)
SlurmctldAddr           = (null)
SlurmctldDebug          = info
SlurmctldHost[0]        = rs-atl1-0
SlurmctldLogFile        = (null)
SlurmctldPort           = 6817
SlurmctldSyslogDebug    = (null)
SlurmctldPrimaryOffProg = (null)
SlurmctldPrimaryOnProg  = (null)
SlurmctldTimeout        = 120 sec
SlurmctldParameters     = (null)
SlurmdDebug             = info
SlurmdLogFile           = (null)
SlurmdParameters        = (null)
SlurmdPidFile           = /run/slurmd.pid
SlurmdPort              = 6818
SlurmdSpoolDir          = /var/lib/slurm/slurmd
SlurmdSyslogDebug       = (null)
SlurmdTimeout           = 300 sec
SlurmdUser              = root(0)
SlurmSchedLogFile       = (null)
SlurmSchedLogLevel      = 0
SlurmctldPidFile        = /run/slurmctld.pid
SLURM_CONF              = /etc/slurm/slurm.conf
SLURM_VERSION           = 23.11.4
SrunEpilog              = (null)
SrunPortRange           = 0-0
SrunProlog              = (null)
StateSaveLocation       = /var/lib/slurm/slurmctld
SuspendExcNodes         = (null)
SuspendExcParts         = (null)
SuspendExcStates        = (null)
SuspendProgram          = (null)
SuspendRate             = 60 nodes/min
SuspendTime             = INFINITE
SuspendTimeout          = 30 sec
SwitchParameters        = (null)
SwitchType              = (null)
TaskEpilog              = (null)
TaskPlugin              = task/cgroup,task/affinity
TaskPluginParam         = (null type)
TaskProlog              = (null)
TCPTimeout              = 2 sec
TmpFS                   = /tmp
TopologyParam           = (null)
TopologyPlugin          = topology/default
TrackWCKey              = No
TreeWidth               = 16
UsePam                  = No
UnkillableStepProgram   = (null)
UnkillableStepTimeout   = 60 sec
VSizeFactor             = 0 percent
WaitTime                = 0 sec
X11Parameters           = (null)

Cgroup Support Configuration:
AllowedRAMSpace         = 100.0%
AllowedSwapSpace        = 0.0%
CgroupMountpoint        = /sys/fs/cgroup
CgroupPlugin            = cgroup/v2
ConstrainCores          = yes
ConstrainDevices        = yes
ConstrainRAMSpace       = yes
ConstrainSwapSpace      = no
EnableControllers       = no
IgnoreSystemd           = no
IgnoreSystemdOnFailure  = no
MaxRAMPercent           = 100.0%
MaxSwapPercent          = 100.0%
MemorySwappiness        = (null)
MinRAMSpace             = 30 MB

MPI Plugins Configuration:
PMIxCliTmpDirBase       = (null)
PMIxCollFence           = (null)
PMIxDebug               = 0
PMIxDirectConn          = yes
PMIxDirectConnEarly     = no
PMIxDirectConnUCX       = no
PMIxDirectSameArch      = no
PMIxEnv                 = (null)
PMIxFenceBarrier        = no
PMIxNetDevicesUCX       = (null)
PMIxTimeout             = 300
PMIxTlsUCX              = (null)

Slurmctld(primary) at rs-atl1-0 is UP
```

### A.5 `squeue` 与 `scontrol ping` <a id="ap5"></a>

```
# squeue
             JOBID PARTITION     NAME     USER ST       TIME  NODES NODELIST(REASON)
```

```
# scontrol ping
Slurmctld(primary) at rs-atl1-0 is UP
```

[↑ 返回目录](#top)
