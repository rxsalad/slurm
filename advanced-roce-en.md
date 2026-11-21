# Self-built Slurm Cluster (MI325x8 + B300x8, RoCE) <a id="top"></a>

Build a heterogeneous GPU cluster on DO: 1 head + 1 CPU node (atl1), 2× AMD MI325x8, 2× NVIDIA B300x8 (all sfo2), 6 machines in total. The goal is to put the **RoCE fabric** (8+ mlx5 NICs per node) to work, and run Slurm and distributed training on top of it.

- **Style**: "reproducible" standard — executing the code blocks in chapter order yields the same environment; measured data is annotated in place; pitfalls and failure records are written into the corresponding sections.
- **Status** (chronological):
  - **11-20**: created 5 machines, verified eth1 connectivity, RoCE fabric — MI325 pair 7/8 links (eth5 dead), B300 node1 15/15, **node2 RDMA unavailable** (hypervisor not on fabric, HTTP 400).
  - **11-21**: shared storage (Spaces `rs-hpc`@sfo2 + rclone + `/mnt/ds` mount, 6 machines); Slurm 23.11.4 (cpu/amd/nvidia partitions) + Docker + PyTorch (cu / cu132 / rocm7.2 wheels); RDMA must-dos (memlock unlimited, `srun --mpi=pmix`); added rs-hpc-cpu-1 (atl1); GPU↔NIC NUMA rail mapping measured (Chapter 5).
  - **11-21 (cont.)**: 16 GiB AllReduce in three groups — AMD fabric RDMA **163.23 GB/s**, AMD eth1 3.36, B300 eth1 1.47 (Chapter 6); both AMD experiments concurrently on the same machines.
  - **11-21 (cont. 2)**: container form — after fixing four essentials one by one, **162.43 GB/s matches the bare-metal baseline** (Chapter 7).
  - **TODO**: nccl-tests baseline, topology.conf (Chapter 8 trigger conditions), B300 fabric experiments, distributed training.

| Ch. | Contents |
|---|---|
| [0 Conventions and variables](#s0) | Machine list, variables, execution conventions |
| [1 Machine creation and base network](#s1) | droplet creation, system/hardware inventory, eth1 connectivity, RoCE fabric (1.4 summary: b300x8-2 RDMA unavailable) |
| [2 Shared storage](#s2) | DO Spaces (bucket `rs-hpc`@sfo2), rclone remote (6 machines), mounting `/mnt/ds`, verification |
| [3 Slurm cluster](#s3) | Packages, time sync, hosts/cross-region routing, MUNGE, config (3 partitions + GRES), accounting, start, verification, RDMA must-dos (memlock + PMIx) |
| [4 PyTorch](#s4) | Host venvs (cu / cu132 / rocm7.2 wheels), direct node tests and Slurm isolation verification |
| [5 Resource management and allocation](#s5) | How CPU/MEM/GPU/RDMA are managed, NUMA affinity (with measured GPU↔NIC rail data) |
| [6 PyTorch AllReduce experiments](#s6) | 16 GiB × 8 ranks: AMD fabric RDMA (163) vs AMD eth1 (3.4) vs B300 eth1 (1.5) vs concurrent on the same machines; mechanisms and pitfall list |
| [7 Container-form AllReduce](#s7) | Docker version with GPU+RDMA passthrough: four essentials, the 9→162 GB/s investigation, matching bare metal |
| [8 topology.conf](#s8) | Topology-aware scheduling: why not now, how to write it after scaling, trigger conditions |

## 0. Conventions and variables <a id="s0"></a>

| Machine | Region | Private IP | Public IP | Size | Role |
|---|---|---|---|---|---|
| rs-hpc-head | atl1 | 10.128.16.3 | 134.199.203.123 | s-8vcpu-16gb-amd | head: login / management entry |
| rs-hpc-cpu-1 | atl1 | 10.128.16.4 | 134.199.203.254 | s-8vcpu-16gb-amd | compute (CPU) |
| rs-hpc-mn-mi325x8-1 | sfo2 | 10.120.0.3 | 159.89.152.154 | gpu-mi325x8-2048gb-fabric-contracted | compute (AMD MI325 × 8) |
| rs-hpc-mn-mi325x8-2 | sfo2 | 10.120.0.5 | 178.128.190.204 | gpu-mi325x8-2048gb-fabric-contracted | compute (AMD MI325 × 8) |
| rs-hpc-mn-b300x8-1 | sfo2 | 10.120.0.11 | 165.227.22.38 | gpu-b300x8-2304gb-fabric-contracted | compute (NVIDIA B300 × 8) |
| rs-hpc-mn-b300x8-2 | sfo2 | 10.120.0.12 | 178.128.0.175 | gpu-b300x8-2304gb-fabric-contracted | compute (NVIDIA B300 × 8; **RDMA unavailable**, see 1.3) |

All commands are executed as root over public-IP ssh from an "operator machine". Define the variables first; the rest of the document references them directly:

```bash
HEAD=134.199.203.123
CPU="134.199.203.254"
MI325="159.89.152.154 178.128.190.204"
B300="165.227.22.38 178.128.0.175"
GPU="$MI325 $B300"
ALL="$HEAD $CPU $GPU"
```

Conventions:

- The IPs are a snapshot from 2026-11-20 and will change after rebuild; re-check with `doctl compute droplet list | grep rs-hpc` and update the variables;
- Any `for h in ...; do ssh ...` loop must use `ssh -n` — otherwise ssh consumes the loop's stdin and the second iteration breaks;
- Credentials such as `DIGITALOCEAN_ACCESS_TOKEN` live only in environment variables or doctl login state, **never in any file in the repository**;
- head and cpu-1 are in atl1 (same VPC, 10.128.16.0/20), GPU nodes in sfo2 (VPC 10.120.0.0/20) — the two regions interconnect via **VPC Peering** (RTT ~90–100 ms, see 3.3); GPU nodes interconnect within the sfo2 VPC (~1 ms).

## 1. Machine creation and base network <a id="s1"></a>

Four steps: create droplets (1.0) → system and hardware inventory → eth1 connectivity (1.1) → RoCE fabric config (1.2 AMD / 1.3 B300), summarized in 1.4.

### 1.0 Creation

GPU droplets use the `fabric-contracted` size and **must specify `server`** (physical machine pre-allocation, not random scheduling); record the IPs into the Chapter 0 table after creation:

```bash
create() {   # usage: create <name> <region> <size> <image-id>
  curl -sS -X POST "https://api.digitalocean.com/v2/droplets" \
    -H "Authorization: Bearer ${DIGITALOCEAN_ACCESS_TOKEN}" \
    -H "Content-Type: application/json" \
    -d "{\"name\":\"$1\",\"region\":\"$2\",\"size\":\"$3\",\"image\":$4,
         \"ssh_keys\":[55531023],\"tags\":[\"rs-test\"]}"
}
gpu() {      # usage: gpu <server> <name> <size> <image-id> (one extra physical machine parameter)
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

doctl compute droplet list | grep rs-hpc     # wait until all 6 are active; record IPs in the Chapter 0 table
```

- **Images**: head uses the then-current `ubuntu-24-04-x64` snapshot; MI325 nodes use DO's **Ubuntu AMD AI/ML Ready Image**, B300 nodes use **Ubuntu NVIDIA AI/ML Ready with NVLink** (drivers pre-installed, no manual ROCm/CUDA install); image ids drift as DO updates — re-check with `doctl compute image list --public` by name when reproducing;
- **SSH key**: id `55531023` (operator machine public key), injected at creation; `ssh root@` works as soon as the droplet is up.

**Verification (checked 2026-11-20/21)**: 6 machines active, all ssh-able:

```bash
for h in $ALL; do ssh -n root@$h 'echo "$(hostname): $(lsb_release -ds) $(uname -r), vcpu=$(nproc), mem=$(free -h | awk "/Mem:/{print \$2}")"'; done
# rs-hpc-head:        Ubuntu 24.04.5 LTS 6.8.0-149-generic, vcpu=8,   mem=15Gi
# rs-hpc-cpu-1:       Ubuntu 24.04.5 LTS 6.8.0-149-generic, vcpu=8,   mem=15Gi
# rs-hpc-mn-mi325x8-1: Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=160, mem=1.2Ti
# rs-hpc-mn-mi325x8-2: Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=160, mem=1.2Ti
# rs-hpc-mn-b300x8-1:  Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=224, mem=3.4Ti
# rs-hpc-mn-b300x8-2:  Ubuntu 24.04.5 LTS 6.8.0-147-generic, vcpu=224, mem=3.4Ti
```

GPU and NIC inventory (the capital for RoCE fabric; the starting point of 1.2 / 1.3):

```bash
ssh -n root@165.227.22.38 'nvidia-smi --query-gpu=name --format=csv,noheader | sort | uniq -c'
#       8 NVIDIA B300 SXM6 AC            # B300 nodes: 8 GPUs

ssh -n root@159.89.152.154 'rocm-smi --showproductname --csv | tail -n +2 | wc -l'
# 8                                    # MI325 nodes: 8 GPUs (gfx942, same generation as MI300/MI325)

for h in $GPU; do ssh -n root@$h 'ls /sys/class/net | grep -v -e lo -e docker0 | while read e; do
  echo "$e $(ethtool -i $e 2>/dev/null | awk "/^driver/{print \$2}") $(cat /sys/class/net/$e/operstate)"; done'; done
# MI325 nodes: eth0/eth1 virtio_net up; eth2..eth9 = 8× mlx5_core, all down (fabric not configured)
# B300  nodes: eth0/eth1 virtio_net up; eth2..eth17 = 16× mlx5_core, all down (fabric not configured)
```

- **eth0** (public) / **eth1** (VPC) are virtio virtual NICs; the mlx5 devices are physical RoCE NICs passed through to the VM — **all down by default after creation** (no IP, no MTU config); 1.2 / 1.3 bring the fabric up with netplan.

### 1.1 eth1 (VPC) connectivity verification

The 4 GPU nodes share a VPC; eth1 mutual ping should pass (`-I eth1` forces the VPC interface, not the public one):

```bash
for h in $GPU; do ssh -n root@$h 'for t in 10.120.0.3 10.120.0.5 10.120.0.11 10.120.0.12; do
  ping -c 2 -W 2 -I eth1 -q $t >/dev/null && echo "$t OK" || echo "$t FAIL"; done'; done
```

Measured (2026-11-20): **16/16 all OK**, cross-node RTT 0.5–1.7 ms (MI325 ↔ B300 no different).

⚠️ **Pitfall**: the first measurement showed all pings FAIL — the cloud firewall inbound allowed `tcp ← 10.0.0.0/8` but **not ICMP** (only 10.0.0.0/24 and two single hosts; 10.120.0.x not included). TCP was in fact working (verify with `bash -c "cat </dev/null >/dev/tcp/<private-IP>/22"`) — **"ping fails" ≠ "network is down"; distinguish protocols before concluding**. Fix: add `icmp ← 10.0.0.0/8` to the firewall inbound.

### 1.2 RoCE fabric config (2 AMD machines)

The mlx5 NICs are down by default; bring them up with netplan, one IP per port + MTU 4200. IP convention: **one /24 per NIC** (192.168.52–59.0/24, mapping to eth2–eth9), mi325x8-1 uses .101, mi325x8-2 uses .102. Config files [advanced/90-roce-fabric-node1.yaml](advanced/90-roce-fabric-node1.yaml) / [advanced/90-roce-fabric-node2.yaml](advanced/90-roce-fabric-node2.yaml) (differ only in the last IP octet):

```bash
scp -q advanced/90-roce-fabric-node1.yaml root@159.89.152.154:/etc/netplan/90-roce-fabric.yaml   # mi325x8-1
scp -q advanced/90-roce-fabric-node2.yaml root@178.128.190.204:/etc/netplan/90-roce-fabric.yaml # mi325x8-2
for h in $MI325; do ssh -n root@$h 'chmod 600 /etc/netplan/90-roce-fabric.yaml && netplan apply'; done
```

Verification (from node1, ping the peer's .102 on each port's subnet):

```bash
ssh -n root@159.89.152.154 'for n in 2 3 4 5 6 7 8 9; do
  ping -c 3 -W 2 -q -I eth$n 192.168.$((n+50)).102 >/dev/null && echo "eth$n OK" || echo "eth$n FAIL"; done'
```

Measured (2026-11-20): **7/8 links pass**, RTT 0.12–0.16 ms, all 8 ports MTU 4200, operstate up (mlx5 400Gbps).

- **eth5 (192.168.55.0/24) pair is dead**: both sides L1 up (400G, LINK_UP) but zero traffic both directions, node2-side RX counter 0 (not even multicast) — the problem is fabric/cabling-side, not system config. Current boundary: usable MI325 fabric links are eth2/3/4/6/7/8/9, 7 in total.

### 1.3 RoCE fabric config (2 B300 machines): node1 succeeds, node2 RDMA unavailable

B300 nodes use DO's official rail-optimized fabric approach ([advanced/gen-netplan.sh](advanced/gen-netplan.sh)): fetch this machine's NIC list from the metadata endpoint, generate a VRF + one fd02::/64 IPv6 address per port + an on-link summary route to the leaf switch (`::2`), write it into `/etc/netplan/90-rdma.yaml` and apply — **IPs are issued by metadata keyed on GUID, never hand-written**:

```bash
for h in $B300; do scp -q advanced/gen-netplan.sh root@$h:/root/gen-netplan.sh; done
for h in $B300; do ssh -n root@$h 'bash /root/gen-netplan.sh && chmod 600 /etc/netplan/90-rdma.yaml'; done
```

**b300x8-1 ✅**: 15 fabric NICs configured (eth2–4, eth6–17, one VRF each). eth5 is not among them (metadata did not issue it), and mlx5_16–19 have no netdev and were skipped — not all 16 mlx5 NICs connect to the fabric. Verification (ping6 each port's leaf next hop):

```bash
ssh -n root@165.227.22.38 'for e in eth2 eth3 eth4 eth6 eth7 eth8 eth9 eth10 eth11 eth12 eth13 eth14 eth15 eth16 eth17; do
  hop=$(ip -o addr show $e | awk "/fd02/{print \$4}" | sed "s/::1\/64/::2/")
  ping -6 -c 2 -W 2 -q -I $e $hop >/dev/null && echo "$e OK" || echo "$e FAIL"; done'
```

Measured (2026-11-20): **15/15 all OK** (to their respective leaf switches).

**b300x8-2 ❌ RDMA NICs unavailable**: the metadata endpoint returns **HTTP 400 "hypervisor is not on a rail-optimized GPU fabric"** (consistent across retries) — the hypervisor (sfo2node2423) is not on the GPU fabric; the script refuses to configure by design, and there is no system-level fix. Current boundary: **only b300x8-1 of the B300 fabric is usable**; b300x8-2's inter-node traffic can only use the VPC (eth1).

### 1.4 Summary: fabric status

| Node | Fabric status | Notes |
|---|---|---|
| mi325x8-1 | ✅ 7/8 | eth5 pair dead (L1 up but zero traffic, fabric/cabling-side) |
| mi325x8-2 | ✅ 7/8 | same; usable ports eth2/3/4/6/7/8/9 |
| b300x8-1 | ✅ 15/15 | all reach the leaf switch (metadata approach; eth5/some mlx5 simply not on the fabric) |
| b300x8-2 | ❌ 0 | **RDMA unavailable**: hypervisor not on the fabric (HTTP 400); VPC only |

On the two approaches: MI325 uses **hand-written IPv4 /24** (one subnet per port, point-to-point assumption); B300 uses the **DO official metadata approach** (VRF + fd02:: IPv6 + leaf-side routing, IPs issued by GUID) — the latter is the correct shape for a rail-optimized fabric, and should be preferred for AMD nodes if they are covered by fabric metadata.

---

[↑ Back to TOC](#top)

## 2. Shared storage (DO Spaces) <a id="s2"></a>

Use **DO Spaces** (S3-compatible object storage) as shared storage: bucket `rs-hpc` (already exists, sfo2 region, same city as the GPU nodes, endpoint RTT ~2 ms). Access layer is rclone (apt package; `lsd` / `cat` / `rcat` / `copy` / `sync` suffice); the remote is named `ds`, commands look like `ds:rs-hpc/<path>`; then mount it as `/mnt/ds` (systemd-managed). Positioning: large files — datasets, models, logs; **not a POSIX filesystem** (boundary at the end of 2.3).

### 2.1 Configure the rclone remote (identical on 6 machines)

Keys are injected from operator-machine environment variables into the nodes, going only into each node's `rclone.conf` (600), **never written into any repository file**:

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
rclone listremotes"; done        # each machine should print ds:
```

(Run `source ~/.do-spaces-credentials` on the operator machine first — `$AWS_*` expands locally and travels inside the ssh command string; the remote side needs no environment variables.)

### 2.2 Remote verification (measured 2026-11-21, all passed)

```bash
ssh -n root@134.199.203.123 'rclone lsd ds: | grep rs-hpc'          # list buckets
echo "hello from $(hostname) $(date -u)" | rclone rcat ds:rs-hpc/_test-head.txt   # likewise on other nodes
rclone cat ds:rs-hpc/_test-head.txt
```

Measured: head writes → mi325x8-1 reads and writes back → b300x8-1 reads and writes back → head reads; contents consistent at each step (test files cleaned up).

### 2.3 Mounting `/mnt/ds` (rclone mount, 6 machines)

A file written on any machine becomes readable on the others within seconds. Install fuse3 (defensive: kernel fuse is built in, `/dev/fuse` is usually created by udev; keep the step as a fallback for other images) + a systemd unit:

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

- `--vfs-cache-mode writes`: write caching, files are chunk-uploaded after close; `--vfs-write-back 1s`: upload starts 1 s after close; `--dir-cache-time 5s`: directory listings refresh every 5 s — the dominant factor in "how fast other machines see new files" (total ~2–6 s).

**Verification (measured 2026-11-21)**: 6 machines all `active` for `rclone-ds`, `mount | grep /mnt/ds` shows one fuse.rclone mount each; cross-machine visibility — 6 machines each write `/mnt/ds/quick-$(hostname).txt`, after 12 s any machine sees all 6 files with correct contents (test files cleaned up).

Manual test commands (run on any node; measured 2026-11-21, all passed, test files cleaned up):

```bash
# 1) Mount and service status (each machine: active + 1 fuse.rclone line)
systemctl is-active rclone-ds
mount | grep /mnt/ds
# ds:rs-hpc on /mnt/ds type fuse.rclone (rw,nosuid,nodev,relatime,user_id=0,group_id=0)

# 2) Cross-node visibility: write on A -> wait ~2-7 s -> read on B (write-back 1s + dir cache 5s)
echo "hi from $(hostname) $(date -u)" > /mnt/ds/t1.txt     # on A
cat /mnt/ds/t1.txt                                          # on B, contents must match

# 3) Directory listing + bucket object count/total size (remote view, bypassing mount cache)
ls /mnt/ds/
rclone size ds:rs-hpc

# 4) Large sequential write/read (dd "done" only means it hit the local VFS cache; upload is background)
dd if=/dev/zero of=/mnt/ds/dd-test.bin bs=1M count=512
rclone cat ds:rs-hpc/dd-test.bin | wc -c    # after upload, remote read should return 536870912

# Cleanup
rm /mnt/ds/t1.txt /mnt/ds/dd-test.bin
```

Boundaries (consistent with the nature of object storage):

- **No cross-machine file locking**: the mount is not a distributed filesystem; concurrent writes to the same file from multiple machines overwrite each other; convention: "one file, one writer machine";
- Every small read/write is an S3 request; bulk data movement uses `rclone copy` / `sync` (the 2.1 remote directly), not the mount path; the dd throughput number in step 4 (measured ~1.3 GB/s) is **VFS cache speed, not S3 upload bandwidth** — see `journalctl -u rclone-ds` for real upload rates.

---

[↑ Back to TOC](#top)

## 3. Slurm cluster <a id="s3"></a>

> **Status**: 3.1–3.7 fully executed and verified on 2026-11-21 (6 machines on 23.11.4; cpu / amd / nvidia partitions idle; GRES and cgroup device isolation, memlock, PMIx verified).

Roles and partitions:

| Machine | Role | Specs | Partition |
|---|---|---|---|
| rs-hpc-head | head: slurmctld + slurmdbd + MariaDB | 8C / 16GB | — |
| rs-hpc-cpu-1 | CPU compute | 8C / 16GB | cpu |
| rs-hpc-mn-mi325x8-1/2 | GPU compute (AMD MI325 ×8) | 160C / 1.2TB | amd |
| rs-hpc-mn-b300x8-1/2 | GPU compute (NVIDIA B300 ×8) | 224C / 3.4TB | nvidia |

Partitions split by GPU vendor (amd / nvidia): job images depend on the ROCm or CUDA stack, and `--gpus` cannot select across a mixed partition. **Cross-region**: slurmctld is in atl1, GPU nodes in sfo2, RTT ~90–100 ms — low-frequency protocols are unaffected; cross-region srun startup is on the order of ~0.6 s; communication-heavy jobs should run within one partition (one region).

Overall flow: packages → time sync → hosts → MUNGE key → config distribution → accounting DB → start → verify → RDMA must-dos.

### 3.1 Packages

| Role | Packages |
|---|---|
| head | `chrony munge slurmctld slurmdbd mariadb-server libpmix2t64` |
| cpu-1 / MI325×2 | `chrony munge slurmd slurm-client libpmix2t64 docker.io` (the AMD image does **not** pre-install docker, verified) |
| B300×2 | `chrony munge slurmd slurm-client libpmix2t64` (image pre-installs docker 29.1.3 + nvidia-container-toolkit, verified) |

```bash
ssh -n root@$HEAD 'apt-get update -qq && apt-get install -y chrony munge slurmctld slurmdbd mariadb-server libpmix2t64'
ssh -n root@134.199.203.254 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64 docker.io'
for h in $MI325; do ssh -n root@$h 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64 docker.io'; done
for h in $B300;  do ssh -n root@$h 'apt-get update -qq && apt-get install -y chrony munge slurmd slurm-client libpmix2t64'; done
```

- Two package-name pitfalls (24.04, verified): **there is no `munge-tools` package**; **`libpmix2t64` must be installed separately** — without it slurmctld reports `can not load PMIx library` and `srun` cannot create steps;
- All 6 machines must be the same version (all 23.11.4 measured); after install munge auto-activates, slurmd is failed (no slurm.conf yet — normal, brought up after 3.5).

### 3.2 Time sync (6 machines)

MUNGE tickets live only 300 seconds; a few seconds of clock drift breaks authentication:

```bash
for h in $ALL; do ssh -n root@$h 'systemctl disable --now systemd-timesyncd; systemctl enable --now chrony'; done
```

### 3.3 /etc/hosts and cross-region routing

MUNGE and Slurm identify nodes by hostname, and every machine must resolve them identically; cross-region traffic goes over private IPs via **VPC Peering** (atl1↔sfo2; `doctl vpcs peerings list`):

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

⚠️ **Pitfall (measured)**: DO's auto-provisioned cross-region route `10.0.0.0/8 via <eth1 gateway>` is **not in netplan** — any node that has run `netplan apply` (the 1.2/1.3 fabric config) loses the route and cross-region connectivity breaks completely (same-VPC traffic is unaffected, which is why sfo2 nodes still pinged each other and only head↔GPU failed). Fix: persist into netplan (one file per affected node) and re-apply:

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

Verification: head ↔ GPU nodes ping each other (measured RTT ~90–100 ms).

### 3.4 Syncing the MUNGE key

All nodes share one `/etc/munge/munge.key`; the operator machine relays it via a pipe (the key never lands on the operator's disk):

```bash
ssh -n root@$HEAD 'systemctl enable --now munge'
for h in $CPU $MI325 $B300; do
  ssh -n root@$HEAD 'cat /etc/munge/munge.key' | ssh root@$h 'cat > /etc/munge/munge.key
    chown munge:munge /etc/munge/munge.key && chmod 400 /etc/munge/munge.key
    systemctl restart munge'      # note: the receiving ssh must NOT have </dev/null — stdin IS the key
done
# Cross-node ticket verification (head signs, each node verifies); every line should be Success (0)
for h in $CPU $MI325 $B300; do
  printf "%s: " $h; ssh -n root@$HEAD 'munge -n' | ssh root@$h 'unmunge | grep STATUS'
done
```

### 3.5 Configuration (write once, distribute everywhere)

4 files: `slurm.conf` + `cgroup.conf` (identical on 6 machines), `gres.conf` (**head + 4 GPU nodes**; fatal on CPU nodes), `slurmdbd.conf` (head only).

Key lines of `slurm.conf` (full files in [advanced/slurm/](advanced/slurm/)):

```
ClusterName=rs-hpc-adv            # renaming later requires clearing state and the accounting DB; pick it now
SlurmctldHost=rs-hpc-head         # the hostname from /etc/hosts (3.3)
LaunchParameters=disable_send_gids  # resolve user groups locally on nodes (docker group)
PropagateResourceLimitsExcept=MEMLOCK  # memlock not propagated from the submitter (RDMA must-do, 3.7)
SelectType=select/cons_tres        # cons_tres required to track GRES
GresTypes=gpu                      # the type name is gpu, not nvidia/amd
AccountingStorageTRES=gres/gpu     # record GPUs in sacct
AccountingStorageHost=rs-hpc-head  # accounting: ctld -> dbd -> MariaDB, all on head

# Nodes (measured topology; RealMemory leaves headroom against cgroup OOM; NodeName must be explicit, no hostlist brackets)
NodeName=rs-hpc-cpu-1        CPUs=8   RealMemory=15000  Sockets=1 CoresPerSocket=8   ThreadsPerCore=1
NodeName=rs-hpc-mn-mi325x8-1 CPUs=160 RealMemory=1250000 Sockets=2 CoresPerSocket=80  ThreadsPerCore=1 Gres=gpu:8
NodeName=rs-hpc-mn-mi325x8-2 CPUs=160 RealMemory=1250000 Sockets=2 CoresPerSocket=80  ThreadsPerCore=1 Gres=gpu:8
NodeName=rs-hpc-mn-b300x8-1  CPUs=224 RealMemory=3500000 Sockets=2 CoresPerSocket=112 ThreadsPerCore=1 Gres=gpu:8
NodeName=rs-hpc-mn-b300x8-2 CPUs=224 RealMemory=3500000 Sockets=2 CoresPerSocket=112 ThreadsPerCore=1 Gres=gpu:8

# Partitions (GPU partitions override global DefMemPerCPU: 1250000/160~=7500, 3500000/224~=15000)
PartitionName=cpu    Nodes=rs-hpc-cpu-1 Default=YES MaxTime=24:00:00
PartitionName=amd    Nodes=rs-hpc-mn-mi325x8-1,rs-hpc-mn-mi325x8-2 DefMemPerCPU=7500 MaxTime=24:00:00
PartitionName=nvidia Nodes=rs-hpc-mn-b300x8-1,rs-hpc-mn-b300x8-2     DefMemPerCPU=15000 MaxTime=24:00:00
```

`cgroup.conf` (6 machines, cgroup v2):

```
CgroupPlugin=cgroup/v2
ConstrainCores=yes       # jobs are confined to their allocated cores
ConstrainRAMSpace=yes    # exceeding the memory request kills only the job itself
ConstrainDevices=yes     # device visibility restricted per GRES
```

The two styles in `gres.conf` (one line per GPU; **measured GPU topology**: 0–3 on socket0, 4–7 on socket1):

- **B300**: `NodeName=rs-hpc-mn-b300x8-1 Name=gpu File=/dev/nvidia0 Cores=0-111` (nvidia0–3 use 0-111, nvidia4–7 use 112-223; same on both machines);
- **MI325**: `File=/dev/dri/renderD129 Cores=0-79 Flags=amd_gpu_env` — **`File=` is mandatory** (count-only entries are ignored and the node goes INVAL+DRAIN); render node mapping: `ls -l /dev/dri/by-path | grep -E '0000:(83|8b|93|9b|a3|ab|b3|bb):00.0-render'` (buses from `rocm-smi --showbus`) → renderD129,137,145,153 (socket0), 161,169,177,185 (socket1); `Flags=amd_gpu_env` makes Slurm inject `ROCR_VISIBLE_DEVICES`. Note MI325 has 50+ renderD nodes (XCP platform devices among them) — take only the 8 GPU ones.

`slurmdbd.conf` (head only, owner slurm:slurm, 600):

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

Distribution and consistency check:

```bash
for h in $ALL; do scp -q slurm.conf cgroup.conf root@$h:/etc/slurm/; done
for h in $HEAD $GPU; do scp -q gres.conf root@$h:/etc/slurm/; done      # head + 4 GPU nodes
scp -q slurmdbd.conf root@$HEAD:/etc/slurm/
ssh -n root@$HEAD 'chown slurm:slurm /etc/slurm/slurmdbd.conf && chmod 600 /etc/slurm/slurmdbd.conf'
for h in $ALL; do ssh -n root@$h 'echo $(hostname) $(md5sum /etc/slurm/slurm.conf | cut -c1-8)'; done   # all 6 identical
```

### 3.6 Accounting DB, startup, verification

```bash
# Accounting DB (head only; DB name/account/password match slurmdbd.conf)
ssh -n root@$HEAD 'systemctl enable --now mariadb
mysql <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS "slurm"@"localhost" IDENTIFIED BY "rs-hpc-adv-2026";
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO "slurm"@"localhost";
FLUSH PRIVILEGES;
SQL
mkdir -p /var/lib/slurm/slurmdbd && chown slurm:slurm /var/lib/slurm/slurmdbd
systemctl enable --now slurmdbd && systemctl enable --now slurmctld'   # dbd before ctld
for h in $CPU $MI325 $B300; do ssh -n root@$h 'systemctl enable --now slurmd'; done
```

Verification (measured 2026-11-21):

```
$ sinfo
PARTITION AVAIL  TIMELIMIT  NODES  STATE NODELIST
cpu*         up 1-00:00:00      1   idle rs-hpc-cpu-1
amd          up 1-00:00:00      2   idle rs-hpc-mn-mi325x8-[1-2]
nvidia       up 1-00:00:00      2   idle rs-hpc-mn-b300x8-[1-2]

$ scontrol show node rs-hpc-mn-b300x8-1 | grep Gres          # GPU nodes: gpu:8(S:0-1)
$ srun -p nvidia --gpus=2 sh -c 'echo $CUDA_VISIBLE_DEVICES; nvidia-smi -L | head -2' </dev/null
CUDA_VISIBLE_DEVICES=0,1
$ srun -p amd --gpus=2 sh -c 'echo $ROCR_VISIBLE_DEVICES' </dev/null
ROCR_VISIBLE_DEVICES=0,1
```

- AMD nodes get `ROCR_VISIBLE_DEVICES` injected (`HIP_`/`HSA_` are empty);
- When feeding a script via `ssh root@$HEAD bash -s`, every srun needs `</dev/null` (srun consumes stdin);
- Changing gres.conf / node definitions requires restarting slurmctld and slurmd (reconfigure is not enough).

### 3.7 The two RDMA must-dos: memlock and PMIx

This cluster has real RoCE NICs; the top two reasons RDMA jobs (NCCL / MPI memory registration) fail to start are small memlock and missing PMIx (principles in [rdma-concepts.md](rdma-concepts.md) Chapter 4). Configure both:

**1) memlock — the two-level chain, both required**: slurmd's `LimitMEMLOCK` is the inheritance baseline; `PropagateResourceLimitsExcept=MEMLOCK` prevents the submitter's value from overwriting it.

```bash
# a. slurmd drop-in (5 compute machines), then restart slurmd (does not kill running jobs)
for h in $CPU $MI325 $B300; do ssh -n root@$h 'mkdir -p /etc/systemd/system/slurmd.service.d
cat > /etc/systemd/system/slurmd.service.d/memlock.conf <<EOF
[Service]
LimitMEMLOCK=infinity
EOF
systemctl daemon-reload && systemctl restart slurmd && systemctl show slurmd -p LimitMEMLOCK'; done
# every machine should print LimitMEMLOCK=infinity

# b. one line in slurm.conf (distribute to all 6, then scontrol reconfigure) — already in the 3.5 summary
PropagateResourceLimitsExcept=MEMLOCK
```

**2) PMIx**: `libpmix2t64` was installed in 3.1; verify the launch path works.

**Verification (measured 2026-11-21, all passed)**:

```
$ srun -p cpu -n1 bash -c 'ulimit -l' </dev/null          # unlimited on all three partitions
unlimited
$ srun -p nvidia -N2 --ntasks=2 --mpi=pmix --gpus=2 bash -c 'echo $PMIX_NAMESPACE $PMIX_RANK' </dev/null
task 0 on rs-hpc-mn-b300x8-1: slurm.pmix.15.0 0          # cross-node step created, PMIx env injected
task 1 on rs-hpc-mn-b300x8-2: slurm.pmix.15.0 1
$ srun -p amd -N2 --ntasks=2 --mpi=pmix --gpus=2 ...      # amd partition passes too
```

- `PMIX_NAMESPACE=slurm.pmix.<job>.<step>`, `PMIX_RANK` matches `SLURM_PROCID` — consistent with the slurmstepd-embedded server shape in [pmix-concepts.md](pmix-concepts.md) Chapter 6;
- Not done: a real MPI program (OpenMPI not installed), `nccl-tests` cross-fabric baseline, `topology.conf` (see Chapter 8).

---

[↑ Back to TOC](#top)

## 4. PyTorch (host venvs) <a id="s4"></a>

> **Status**: installed and verified on the 5 compute machines on 2026-11-21. Installed into host venvs (not `/mnt/ds` — the S3 mount is slow with many small files and unsuitable for Python environments).

### 4.1 Version selection

| Node | Partition | Version | Wheel source | venv |
|---|---|---|---|---|
| cpu-1 | cpu | `2.15.0+cpu` | `https://download.pytorch.org/whl/cpu` | `/opt/torch-2.15.0` |
| B300×2 | nvidia | `2.15.0+cu132` (CUDA 13.2) | PyPI default (the default Linux x86_64 wheel is the cu132 build) | `/opt/torch-2.15.0` |
| MI325×2 | amd | `2.14.1+rocm7.2` (HIP 7.2.53211) | `https://download.pytorch.org/whl/rocm7.2` | `/opt/torch-2.14.1` |

- **AMD is not 2.15.0**: no official 2.15.0 ROCm wheel exists yet; rocm7.2 tops at 2.14.1; the node driver is amdgpu-dkms 7.1.3 while the wheel bundles 7.2 userspace — **verified working** (MI325 is gfx942 like MI300X, directly supported by the rocm7.2 wheel);
- NVIDIA driver 580.196.07 + cu132 wheel, verified working;
- Before future upgrades check the source: `pip index versions torch --index-url https://download.pytorch.org/whl/<cpu|cu132|rocm7.2>`.

### 4.2 Installation and verification

```bash
# One venv per compute machine (Python 3.12, PEP 668 requires venv; install python3.12-venv first if ensurepip is missing)
install() {   # usage: install <venv> <pip args...>
  v=$1; shift
  python3 -m venv $v && $v/bin/pip install -q --upgrade pip && $v/bin/pip install -q "$@"
}
ssh -n root@134.199.203.254 "$(declare -f install); install /opt/torch-2.15.0 torch==2.15.0 --index-url https://download.pytorch.org/whl/cpu"
for h in $B300;  do ssh -n root@$h "$(declare -f install); install /opt/torch-2.15.0 torch==2.15.0"; done                    # PyPI default (cu132)
for h in $MI325; do ssh -n root@$h "$(declare -f install); install /opt/torch-2.14.1 torch==2.14.1 --index-url https://download.pytorch.org/whl/rocm7.2"; done
```

Verification 1 (direct on nodes, 4096×4096 matmul per GPU): cpu `2.15.0+cpu` 8 threads OK; MI325×2 `hip 7.2.53211`, all 8 GPUs matmul OK on each; B300×2 `cuda 13.2`, all 8 B300s matmul OK on each.

Verification 2 (inside Slurm jobs — cgroup device isolation holds at the torch level too):

```
$ srun -p nvidia --gpus=2 /opt/torch-2.15.0/bin/python -c 'import torch; print(torch.cuda.device_count())' </dev/null
2                                        # sees only the allocated GPUs
$ srun -p nvidia -n1     /opt/torch-2.15.0/bin/python -c '...' </dev/null
0                                        # without requesting GPUs: 0 (amd partition likewise, /opt/torch-2.14.1)
$ sacct -X -o JobID,Partition,AllocTRES%40,State | tail -3
2   nvidia  billing=1,cpu=1,gres/gpu=2,mem=15000M,node=1  COMPLETED
3   amd     billing=1,cpu=1,gres/gpu=2,mem=7500M,node=1   COMPLETED
```

Usage: write the full interpreter path in jobs; scripts/data on `/mnt/ds`; **the two partitions have different environments** (CUDA vs ROCm don't mix), pick the venv per partition; numpy is not installed (torch doesn't need it; see 6.7-8 for the meaning of the `device=torch.device("cpu")` warning).

---

[↑ Back to TOC](#top)

## 5. Resource management and allocation: CPU / MEM / GPU / RDMA and NUMA affinity <a id="s5"></a>

> This chapter is the ledger of "how to request resources and which layer manages what" on this cluster. Principles: GRES / cgroup / NUMA in [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) Chapters 1–4, RDMA in [rdma-concepts.md](rdma-concepts.md); everything marked "measured" was run on this cluster on 2026-11-21.

### 5.1 Overview: four resource kinds, two management styles

| Resource | How Slurm manages it | Request syntax | On violation |
|---|---|---|---|
| **CPU** | accounting + cgroup `cpuset` enforcement (`ConstrainCores`) | `--cpus-per-task` / `--cpus-per-gpu` | processes simply don't get scheduled on other cores (no error) |
| **MEM** | accounting + cgroup `memory.max` enforcement (`ConstrainRAMSpace`) | `--mem` (default per-core: `DefMemPerCPU`) | reclaim then OOM kill; only the job dies |
| **GPU** | GRES accounting + cgroup device whitelist enforcement (`ConstrainDevices`) | `--gpus` / `--gpus-per-node` / `--gpus-per-task` | device open rejected (EPERM); nvidia-smi `No devices found` |
| **RDMA** | **not a GRES**: whole-machine exclusivity comes with the node; NIC choice left to NCCL/UCX | `--gpus-per-node=8` or `--exclusive` | no isolation — relies on the whole-machine exclusivity convention |

Three governing principles (validated by the measurements throughout):

- **cgroup restricts, it does not choose**: which cores/GPUs go to a job is decided by the scheduler (`cons_tres`); cgroup enforces; `task/affinity` then binds inside the job;
- **Environment variables are a soft convention; cgroup is hard isolation**: users can unset `CUDA_/ROCR_VISIBLE_DEVICES`, but if the device file can't be opened, it can't be used;
- **RDMA's division of labor**: Slurm decides "which machines the job lands on + the runtime environment (memlock/PMIx, 3.7)"; "which NIC carries traffic" is NCCL's choice by PCIe topology (5.5).

### 5.2 CPU: request dimensions and core binding

| Request | Meaning | Default |
|---|---|---|
| `--ntasks` / `--ntasks-per-node` | process plane: how many tasks | 1 |
| `--cpus-per-task` (`-c`) | cores per task | 1 |
| `--cpus-per-gpu` | cores per GPU (recommended for GPU jobs) | — |

- Per-partition `DefMemPerCPU`: cpu=1800 / amd=7500 / nvidia=15000 — **memory follows cores**; want more memory, add cores or set `--mem` explicitly;
- Recommended combination for multi-GPU jobs (cores on the same socket as GPUs): `--gpus=N --cpus-per-gpu=K --gres-flags=enforce-binding`.

Measured (amd partition, `--gpus=2 --cpus-per-gpu=4`):

| Flags | GPUs allocated (open renderD) | Cores allocated |
|---|---|---|
| default | renderD129, 137 (socket0) | 0-7 (socket0, same NUMA by luck) |
| `--gres-flags=enforce-binding` | renderD161, 169 (socket1) | **80-87 (socket1)** — GPU and cores forced onto the same NUMA |

The nvidia partition behaves the same (with `enforce-binding`, cores 112-119 pair with the numa1 physical GPUs; note `CUDA_VISIBLE_DEVICES=0,1` is a **relative index inside the cgroup**, not physical GPUs 0/1 — verify with `nvidia-smi` or by opening device files).

### 5.3 MEM: default, hard limit, NUMA binding

- Without `--mem`, memory is allocated per core (`DefMemPerCPU` × cores); check with `sacct` `AllocTRES`; explicit `--mem` overrides;
- `memory.max` is written at the job's cgroup level (`...slurmstepd.scope/job_<id>/`), **not at the task leaf** (the leaf reads `max` — don't be fooled; consistent with [cgroup-concepts](cgroup-concepts.md) and measurement); exceeding it OOM-kills only the job (`OUT_OF_MEMORY`, recorded in sacct);
- **cgroup does not pin memory to a NUMA node**: `cpuset.mems` is not narrowed; making memory follow cores requires explicit `--mem-bind=local`. Measured (amd):

| Flags | `numactl --show` |
|---|---|
| default | `policy: default`, `membind: 0 1` (unbound) |
| `--mem-bind=local` | `policy: bind`, `membind: 1` (same NUMA as cores) |

### 5.4 GPU: the GRES chain (two-layer isolation)

Three config points: `slurm.conf` (`GresTypes=gpu` + node lines `Gres=gpu:8`) → `gres.conf` (one line per GPU: `File=` + `Cores=` + `Flags`, see 3.5) → `cgroup.conf` (`ConstrainDevices=yes`). Two layers at runtime:

| Layer | Mechanism | Nature |
|---|---|---|
| Convenience | `CUDA_VISIBLE_DEVICES` / `ROCR_VISIBLE_DEVICES` (decided by `Flags=`) | soft convention: can be unset/shrunk inside the job, **cannot exceed the allocation** |
| Enforcement | cgroup device whitelist (eBPF, keyed on `File=` major:minor) | only allocated GPUs pass; jobs without a GPU request see `No devices found` |

Request semantics: `--gpus=N` (job total) / `--gpus-per-node` / `--gpus-per-task`; task↔GPU mapping via `--gpus-per-task=1` (one task one GPU, physically isolated) or `--gpu-bind=map_gpu:...` (explicit remap). Accounting requires `AccountingStorageTRES=gres/gpu` (configured in 3.5; `sacct` `AllocTRES` measured to include `gres/gpu=N`).

### 5.5 RDMA: whole-machine exclusivity + NCCL self-selection (this cluster's rail data)

NICs **do not go into gres.conf** (no official NIC example; isolation has no authoritative documentation — [rdma-concepts.md](rdma-concepts.md) Chapter 6); multi-node jobs take whole machines (`--gpus-per-node=8` or `--exclusive`), and which NIC each GPU uses is NCCL's PCIe-topology choice. The measured GPU↔NIC affinity on this cluster (the basis for NCCL's choice):

**B300 (measured via nvidia-smi topo -m)**: NV18 full mesh among GPUs; rails align perfectly —

| NUMA | GPUs | Fabric NICs | Nearest PXB pairs (two NICs per GPU) |
|---|---|---|---|
| 0 | GPU0–3 | mlx5_0–7 = eth2–9 | GPU0↔NIC0,1, GPU1↔NIC2,3, GPU2↔NIC4,5, GPU3↔NIC6,7 |
| 1 | GPU4–7 | mlx5_8–15 = eth10–17 | GPU4↔NIC8,9, GPU5↔NIC10,11, GPU6↔NIC12,13, GPU7↔NIC14,15 |

**MI325 (measured via sysfs numa_node)**:

| NUMA | GPUs (bus) | Fabric NICs | Notes |
|---|---|---|---|
| 0 | GPU0–3 (83/8b/93/9b) | mlx5_0–3 = eth2–5 | ⚠️ **the eth5 pair is dead (1.2)** — socket0 has only 3 usable rails: eth2/3/4 |
| 1 | GPU4–7 (a3/ab/b3/bb) | mlx5_4–7 = eth6–9 | all 4 usable |

Job scripts only constrain, never choose: `NCCL_IB_HCA=mlx5_0,...` (or `^` exclude the dead NIC); on rail-optimized networks set `NCCL_CROSS_NIC=0`; on MI325 the dead NIC's HCA can be excluded. **Not done**: cross-fabric `nccl-tests` baseline; `NCCL_IB_GID_INDEX` for other RoCE setups (the Chapter 6 experiments used 3 = RoCE v2).

### 5.6 NUMA affinity: the four links in one table

The goal is **cores, memory, GPU and NIC of the same task all on the same NUMA node**; the first two links Slurm manages (`Cores=` + `enforce-binding` + `--mem-bind=local`, measured in 5.2/5.3), the last one it does not (NCCL by PCIe topology, 5.5):

| Link | Mechanism | Status on this cluster |
|---|---|---|
| CPU ↔ GPU | gres.conf `Cores=` + `--gres-flags=enforce-binding` | ✅ configured (3.5), verified by measurement |
| CPU ↔ MEM | `--mem-bind=local` | ✅ available; set explicitly per job |
| GPU ↔ NIC | NCCL self-selects by PCIe topology (`PXB` nearest) | ✅ hardware rails measured (5.5); no config needed |
| node ↔ node | `topology.conf` + `TopologyPlugin=topology/tree` + `--switches` | ❌ not done — no scheduling benefit at current scale; when and how in [Chapter 8](#s8) |

Multi-GPU job template (both partitions):

```bash
srun -p <amd|nvidia> --gpus-per-node=8 --cpus-per-gpu=<K> \
      --gres-flags=enforce-binding --mem-bind=local <program>
```

### 5.7 Boundaries (who cannot reach what)

- **docker containers**: container processes live in dockerd's cgroup tree; CPU/MEM/GPU limits all fail (measured in [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) Chapter 6; this cluster measures the bandwidth dimension in Chapter 7); harmless in the single-user root phase; before going multi-user either revoke docker access or move to apptainer;
- **RDMA bandwidth fairness**: cgroup has no network bandwidth controller; whole-machine exclusivity + network-side QoS (the `NCCL_IB_TC` convention);
- **GPU VRAM/compute share**: cgroup cannot manage it (`dmem` needs driver integration and this kernel lacks it); exceeding VRAM is a CUDA OOM, not a cgroup kill.

---

[↑ Back to TOC](#top)

## 6. PyTorch AllReduce experiments: 16 GiB × 8 ranks, fabric RDMA vs eth1 TCP <a id="s6"></a>

> **Status**: all four experiment groups measured and passing on 2026-11-21 (AMD fabric job 27 / AMD eth1 job 28 / B300 eth1 job 35 / concurrent-on-same-machines jobs 38+39). Chapter 5's rail data (GPU 4–7 ↔ eth6–9 on socket1) is realized in the fabric group.
>
> **Chapter structure**: 6.1 experiment matrix → 6.2–6.3 the three scripts (program / sbatch template and differences) → 6.4 mechanisms (6.4.1 launch chain / 6.4.2 variable names / 6.4.3 sockets and GRES indices) → 6.5 verification method → 6.6 results → 6.7 pitfall list → 6.8 B300 attribution → 6.9 concurrency. Logs: 10 core pieces of evidence kept locally ([advanced/hpc/logs/](advanced/hpc/logs/), list in its README); the full 20 on head at `/mnt/ds/hpc/logs/`.

### 6.1 Experiment matrix

One measurement program ([advanced/hpc/torch_allreduce_roce.py](advanced/hpc/torch_allreduce_roce.py)), one launch shape (sbatch → one torchrun per node via srun → static rendezvous), one data size (16 GiB float32 AllReduce SUM per rank), **varying only the inter-node transport and which socket the GPUs are on** — a single-variable comparison:

| # | Group | Job | Partition | Physical GPUs (socket) | Inter-node transport | Question |
|---|---|---|---|---|---|---|
| ① | AMD fabric | 27 | amd | 4–7 (socket1) | 4×400G RoCE rails (mlx5_4–7 = eth6–9, TC=104) | real fabric bandwidth? how much of the rail data pays off? |
| ② | AMD eth1 | 28 | amd | 0–3 (socket0) | eth1 VPC TCP (`NCCL_IB_DISABLE=1`) | control: how much does the transport layer contribute? |
| ③ | B300 eth1 | 35 | nvidia | 0–3 (socket0) | eth1 VPC TCP (`"=eth1"` exact match) | the B300 pair's real inter-node ceiling? |
| ④ | ① + ② concurrent | 38/39 | amd | one socket each | as above | can both run on the same machines, and at what cost? |

### 6.2 The measurement program (full listing)

Shared by all four groups; sole entry point `/mnt/ds/hpc/torch_allreduce_roce.py`. Key points: **launcher-agnostic** (identity comes entirely from the environment contract injected by torchrun), **`synchronize` around timing is mandatory** (CUDA is async), **checksum** (an all-ones tensor summed must equal world size):

```python
#!/usr/bin/env python3
"""Cross-node AllReduce baseline measurement program (shared by four experiment groups)."""
import os, time
import torch
import torch.distributed as dist

# ---------- 1. Identity: the environment contract (injected by torchrun, differs per process) ----------
rank  = int(os.environ["RANK"])           # global rank: 0..7
world = int(os.environ["WORLD_SIZE"])     # total processes: 8
local = int(os.environ["LOCAL_RANK"])     # intra-node index: 0..3
torch.cuda.set_device(local)             # bind each process to its own GPU (else all pile onto cuda:0)

# ---------- 2. Group setup: nccl backend (RCCL on AMD, same API name) ----------
dist.init_process_group(backend="nccl")  # env:// rendezvous: MASTER_ADDR/PORT computed by the sbatch script

# ---------- 3. Data: a 16 GiB all-ones tensor, resident in VRAM ----------
n = 1 << 32                              # 2^32 float32s = 16 GiB
t = torch.ones(n, dtype=torch.float32, device="cuda")

# ---------- 4. Timing: barrier alignment + synchronize (both mandatory) ----------
# all_reduce returning only means the kernel was submitted; without sync you measure 0.000 s fake
# bandwidth (actually hit this: 67740 GB/s)
dist.barrier(); torch.cuda.synchronize()
t0 = time.perf_counter()
dist.all_reduce(t)                       # SUM: every element should be 8.0
torch.cuda.synchronize()
dt = time.perf_counter() - t0

# ---------- 5. Check and report (only rank 0 prints one line) ----------
ok    = bool(torch.all(t == world))
algbw = n * 4 / dt / 1e9                 # algorithm bandwidth (single-rank view)
busbw = 2 * (world - 1) / world * algbw  # bus bandwidth — compare against network line rate with this
if rank == 0:
    print(f"torch nccl AllReduce 16GiB x {world} ranks: {dt:.3f} s | "
          f"algbw {algbw:.2f} GB/s | busbw {busbw:.2f} GB/s | "
          + ("checksum OK" if ok else "WRONG"), flush=True)
dist.destroy_process_group()
```

### 6.3 The sbatch template and the three-group differences

Full template in [advanced/hpc/amd_allreduce_fabric.sbatch](advanced/hpc/amd_allreduce_fabric.sbatch) (most heavily commented); the other two differ only in the marked lines: [amd_allreduce_eth1.sbatch](advanced/hpc/amd_allreduce_eth1.sbatch), [b300_allreduce_eth1.sbatch](advanced/hpc/b300_allreduce_eth1.sbatch). Skeleton:

```bash
#SBATCH -p amd                          # the partition picks the node pool (amd=MI325 pair / nvidia=B300 pair)
#SBATCH -N2 --ntasks-per-node=1          # 2 nodes, 1 srun task per node (= 1 torchrun)
#SBATCH --gpus-per-node=4 --cpus-per-gpu=8
#SBATCH --gres-flags=enforce-binding     # force GPU and cores onto the same socket (gres.conf Cores=)
#SBATCH --mem-bind=local                 # memory bound to the cores' NUMA — the last of the four links
#SBATCH -o /mnt/ds/hpc/logs/%x-%j.out    # logs on shared storage, readable from head

# —— NCCL transport: all experimental variables live in these env vars (differences in the table below) ——
export NCCL_DEBUG=INFO                   # the two lines that prove "it really went RoCE/TCP"
export MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))   # stagger ports for same-machine concurrency (pitfall, 6.7-6)

# Step 1: verify the physical GPUs (open-probe renderD / nvidia-smi -L) — evidence of "which ones we got"
srun bash -c '...probe...'                # AMD: open each of renderD129..185; B300: nvidia-smi -L

# Step 2: one torchrun per node via srun (static rendezvous)
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
MASTER_ADDR=$(getent hosts "$FIRST" | awk '{print $1}')   # rendezvous = allocated first node's VPC IP
srun bash -c 'exec <torchrun path> --nnodes=$SLURM_NNODES --nproc-per-node=4 \
  --node-rank=$SLURM_NODEID --master-addr=$MASTER_ADDR --master-port=$MASTER_PORT \
  /mnt/ds/hpc/torch_allreduce_roce.py'    # --node-rank must be evaluated per node, hence the bash -c single quotes
```

What the two `srun`s do (both create steps within the job's allocation, without re-queueing):

**The first srun: the physical-GPU probe (read-only, exits in 1 s)**. Prints what the job actually got — placement, physical GPUs, relative indices, cores — leaving evidence of "what was really measured":

| Code fragment | Purpose |
|---|---|
| `for r in 129 137 ... 185` | iterate the 8 MI325 GPU device files (129/137/145/153 = GPUs 0-3 socket0, 161/169/177/185 = GPUs 4-7 socket1) |
| `(exec 3<>/dev/dri/renderD$r)` | **actually open**: success = cgroup whitelist allowed it (allocated); EPERM = not allocated. `ls` showing the file proves nothing; env vars are relative indices — open is the only reliable physical evidence |
| `echo [$SLURM_NODEID] ... ROCR=... 物理=$g 核=...` | one summary line: node id, Slurm-injected relative indices, **the list of physical GPUs actually allocated**, the cores bound to this task (reveals socket placement) |

Without this step, "which 4 we got" would be a post-hoc guess: Slurm cannot name GPUs, and the socket is a byproduct of core selection (6.4.3), unknowable before the run — the controlled experiment (socket1 GPUs with socket1 rails) would be unfounded. The B300 version uses `nvidia-smi -L` (with UUIDs) for the same reason.

**The second srun: lay down torchrun (the actual measurement)**. One torchrun per node, spawning 4 workers each; `--node-rank=$SLURM_NODEID` must be evaluated on each node (hence `bash -c` single quotes); the static rendezvous parameters (`--master-addr/port`) are computed one step earlier and passed through the environment.

The difference lines of the three groups:

| Env var | ① AMD fabric | ② AMD eth1 | ③ B300 eth1 |
|---|---|---|---|
| `NCCL_IB_DISABLE` | (unset) | `1` | `1` |
| `NCCL_IB_HCA` | `mlx5_4,mlx5_5,mlx5_6,mlx5_7` (socket1's 4 rails) | — | — |
| `NCCL_IB_GID_INDEX` | `3` (RoCE v2, checked in sysfs gids) | — | — |
| `NCCL_CROSS_NIC` / `NCCL_IB_TC` | `0` / `104` (team convention) | — | — |
| `NCCL_SOCKET_IFNAME` | `eth1` (bootstrap only) | `eth1` | **`"=eth1"` (= exact match; pitfall in 6.7-4)** |
| `NCCL_MIN/MAX_NCHANNELS` | — | — | `16` (for the comparison; measured to not change the result) |
| torchrun path | `/opt/torch-2.14.1` (rocm) | same as ① | `/opt/torch-2.15.0` (cu132) |

### 6.4 How GPU-selection information reaches the worker (mechanisms, three subsections)

torchrun itself **knows nothing about GPUs** — it only inherits the environment and injects the identity contract; GPU selection/isolation/numbering is a division of labor across three layers.

#### 6.4.1 The six-step chain and the three-layer split

```
Slurm scheduler (cons_tres)
   │  ① Node selection: -p amd bounds the node pool; -N2 + --gpus-per-node=4 + enforce-binding
   │     pick 2 machines × 4 GPUs
   │  ② cgroup device whitelist (ConstrainDevices): only the 4 allocated device files pass
   │     (renderD161/169/177/185 or /dev/nvidia0-3); everything else is rejected at open — enforcement layer
   ▼
slurmstepd injects environment variables when forking the srun task
   │  ③ ROCR_VISIBLE_DEVICES=0,1,2,3 (AMD, from Flags=amd_gpu_env)
   │     CUDA_VISIBLE_DEVICES=0,1,2,3 (NVIDIA) — soft-convention layer
   │     ⚠️ these 0,1,2,3 are renumbered inside the whitelist, not physical GPU indices
   │     the name→variable mapping is compiled into the gres_gpu.so plugin (strings-verified below);
   │     Flags= only decides which group is injected
   ▼
srun → bash -c 'exec torchrun ...'
   │  ④ torchrun inherits the whole environment (srun defaults to --export=ALL) and injects only
   │     the identity contract: RANK / WORLD_SIZE / LOCAL_RANK (one set per worker) — no GPU involvement
   ▼
worker process (torch_allreduce_roce.py)
   │  ⑤ torch.cuda.set_device(LOCAL_RANK): LOCAL_RANK 0..3 → logical device 0..3
   ▼
CUDA/ROCm runtime
      ⑥ Device enumeration honors VISIBLE_DEVICES: the cgroup lets only 4 GPUs through, so the
         "visible devices 0-3" are exactly the allocated four — enumeration order = the order
         of File= lines in gres.conf (renderD161→0, 169→1, 177→2, 185→3)
```

| Layer | Who does it | Nature |
|---|---|---|
| Which GPUs to pick | Slurm scheduler (`--gpus-per-node` + `enforce-binding` + gres.conf `Cores=`) | the only "choice" |
| Which GPUs are visible | cgroup device whitelist (open-level rejection, 5.4 enforcement layer) | **mandatory** — no access beyond the allocation |
| How they are numbered | `*_VISIBLE_DEVICES` (Slurm) + `LOCAL_RANK` (torchrun) + `set_device` (program) | **soft convention**, to make numbering usable |

#### 6.4.2 Where the variable names come from (Flags= and the plugin mapping table)

**How does slurmstepd know which variable name to inject**: the name→variable mapping table is **compiled into the gpu GRES plugin (`gres_gpu.so`)**, following each vendor's own convention; gres.conf's `Flags=` only decides **which group** is injected (without Flags, all four groups are set, and programs only read their own — that's how the B300 nodes are configured). Evidence (running `strings` on the plugin binary on an MI325 node):

```
$ strings /usr/lib/x86_64-linux-gnu/slurm-wlm/gres_gpu.so | grep -E "VISIBLE|AFFINITY|ORDINAL"
CUDA_VISIBLE_DEVICES      ← Flags=nvidia_gpu_env
ROCR_VISIBLE_DEVICES      ← Flags=amd_gpu_env
ZE_AFFINITY_MASK          ← Flags=intel_gpu_env
GPU_DEVICE_ORDINAL       ← Flags=opencl_env
```

This also explains why Chapter 3 chose `Flags=amd_gpu_env`: the AMD group in the mapping table is `ROCR_VISIBLE_DEVICES` (ROC **Runtime**, not `ROCM_` — `ROCM_VISIBLE_DEVICES` does not exist; misspelling it means nobody reads it); setting Flags explicitly injects only that group, avoiding dead variables.

This yields a log-reading tip: **`ROCR=0,1,2,3` in torchrun's environment and the `LOCAL_RANK=0..3` it injects are both whitelist-relative indices** — `cudaDev 1` is not physical GPU 1; physical identity comes from the `busId` on the NCCL init line (PCIe bus number) matched back to the 5.5 table (fabric group cudaDev 1 = busId ab000 = physical GPU 5), or the 6.5 open / `nvidia-smi -L` probes.

#### 6.4.3 Who chooses the socket, and who even recognizes "GPU 4-7"

**Who chooses the socket?** Slurm has no "pick a socket" switch — it is a byproduct of "pick cores first, then match GPUs" (measured in medium-heterogeneous-concepts.md 1.5.1):

1. **Cores first**: `cons_tres` takes the **lowest-numbered free cores** by best-fit (`--gpus-per-node=4 --cpus-per-gpu=8` = 32 cores per node: 0-31 on an idle machine; 80-111 once socket0's cores are taken by an earlier job);
2. **Then GPUs**: pick GPUs on the same socket as the cores per gres.conf `Cores=` — by default this is only a **preference** (it will cross sockets if it must); `--gres-flags=enforce-binding` makes it strict.

This fully explains the socket placements of the three experiments: the eth1 group submits first → free cores 0-31 (socket0) → enforce-binding gives GPUs 0-3; the fabric group submits second → socket0 cores taken → 80-111 (socket1) → GPUs 4-7 (**the essence of "submission order is seat selection" in 6.9: what changes is where the cores land; the socket follows**). The levers users have are all indirect: submission order/placeholder jobs, `--sockets-per-node=1` (cores from one socket only — the closest official knob to "choose a socket", but still cannot pick which), `--nodelist`/drain (make one socket's cores non-free).

**The precise mechanism of "being allocated GPUs 4/5/6/7": the unit of allocation is the GRES index, and gres.conf translates it to device files.** The human numbering "GPU 4/5/6/7" does not exist anywhere in Slurm's chain — three layers each recognize their own:

| Layer | What it recognizes | Who does it |
|---|---|---|
| Scheduling | **GRES indices**: each `File=` line in gres.conf implies index 0–7 by line order (5th line = index 4); cores on socket1 + `Cores=80-159` + enforce-binding → **indices 4–7** selected | slurmctld (index accounting only, `AllocTRES gres/gpu=4`) |
| Execution | translate indices 4–7 into **device files** renderD161/169/177/185 → build the cgroup whitelist (4 major:minor) → inject `ROCR_VISIBLE_DEVICES=0,1,2,3` (**renumbered within the whitelist**, not 4,5,6,7) | slurmd/slurmstepd (reads local gres.conf) |
| Physical identity | renderD161 = bus a3:00.0 = "GPU 5" (human name) | exists only at the two ends: gres.conf's `File=` and the probe output |

Two corollaries: ① **indices shift** — an index is just a line number in gres.conf; reorder lines (or add/remove GPUs) and "index 4" is a different physical GPU — never depend on indices in scripts; ② **a wrong `File=` builds the isolation wall in the wrong place** (the whitelist matches device files, not "GPUs") — the reason 3.5 stresses picking the right physical renderDs among MI325's 50+ render nodes.

### 6.5 Measurement and verification method (2026-11-21)

Three kinds of evidence per job (against "the numbers look right but the wrong thing was measured"):

1. **Physical GPUs**: open-probe on AMD, `nvidia-smi -L` on B300 (`CUDA/ROCR_VISIBLE_DEVICES` are job-relative indices, useless for physical identity);
2. **Transport path**: the `NCCL_DEBUG=INFO` lines — `NET/IB : Using ...RoCE` (really went through the fabric) or `NET/Socket : Using ...` (really went through TCP);
3. **Result**: `checksum OK` (every element = 8).

One common misread when scanning logs: every log opens with two lines of `Failed to initialize NumPy ... device=torch.device("cpu")` warnings — **unrelated to where the experiment data lives** (interpretation in 6.7-8). Evidence that the tensors really are on GPU: `cudaDev/nvmlDev/busId` on the NCCL init line (busId = the GPU's PCIe bus number, matchable against the 5.5 table), and in-node channels `via P2P/IPC` (only device tensors take the GPU interconnect; CPU tensors would take SHM) — and the `nccl` backend errors out on CPU tensors at all_reduce, never reaching the result.

The fabric group's (job 27) complete evidence chain:

```
[0] mi325x8-1: ROCR=0,1,2,3 物理= renderD161 renderD169 renderD177 renderD185 核=80-111   # GPUs 4-7, socket1
[1] mi325x8-2: same
NCCL INFO NCCL_IB_TC set by environment to 104.
NCCL INFO NET/IB : Using [0]mlx5_4:1/RoCE [1]mlx5_5:1/RoCE [2]mlx5_6:1/RoCE [3]mlx5_7:1/RoCE
torch nccl AllReduce 16GiB x 8 ranks: 0.184 s | algbw 93.28 GB/s | busbw 163.23 GB/s | checksum OK
```

### 6.6 Results

| | ① AMD fabric | ② AMD eth1 | ③ B300 eth1 |
|---|---|---|---|
| Job | 27 (no-TC control 25: 116.87) | 28 | 35 (reruns 40–44: 1.36–1.69) |
| NCCL transport | `NET/IB`: 4×RoCE rails | `NET/Socket`: eth1 | `NET/Socket`: eth1 |
| 16 GiB time | 0.184 s | 8.950 s | 20.403 s |
| **busbw** | **163.23 GB/s** (≈1.3 Tbps, near line rate on 4×400G) | **3.36 GB/s** (≈27 Gbps) | **1.47 GB/s** (≈12 Gbps) |
| checksum | OK | OK | OK |

- The **~49× gap** between ① and ② comes entirely from the transport layer: both groups move in-node ranks over P2P/IPC with identical program and GPUs — the single variable holds;
- ③'s 1.47 is well below ②: iperf3 short-lived raw TCP measures the same 25.5 Gbps on both pairs, but sustained throughput on the sfo2 lab network is constrained by the environment — the investigation and conclusion are in 6.8;
- **Memory-link control (jobs 30/31)**: both groups rerun with `--mem-bind=local` — fabric 163.05 / eth1 3.33 GB/s — **this AllReduce is insensitive to memory NUMA** (the 16 GiB lives in VRAM; host memory carries only NCCL control buffers); the template keeps `--mem-bind=local` (it matters for data-loading-style host hot paths, and costs nothing).

### 6.7 Pitfall list (all measured)

| # | Pitfall | Symptom | Fix |
|---|---|---|---|
| 1 | **Async timing** | 0.000 s / 67740 GB/s fake bandwidth | `torch.cuda.synchronize()` around `all_reduce` |
| 2 | **Slurm cannot name GPUs** | asked for GPUs 4–7, got 0–3 | a placeholder job takes socket0 first (`--wrap "sleep 600"` + same 4-GPU enforce-binding), or submit the eth1 group first as the "placeholder" (see 6.9); the probe line is the verification |
| 3 | **Env vars are relative indices** | `CUDA/ROCR_VISIBLE_DEVICES=0,1` doesn't identify physical GPUs | open renderD / `nvidia-smi -L` / UUID, or match the NCCL init line's busId against the 5.5 table (see 6.4.2) |
| 4 | **`NCCL_SOCKET_IFNAME` matching semantics** | bare `eth1` on B300 prefix-matches eth10–17 → VRF ports `bind failed` (job 32); `^` exclusion is also prefix-matching and the list silently truncates after ~16 entries | **`"=eth1"` (the `=` prefix is exact match)**; `==` is invalid usage |
| 5 | **NCCL channel variable name** | `NCCL_NCHANNELS` is not recognized (no set-by-env line in the log) | the correct names are `NCCL_MIN_NCHANNELS` / `NCCL_MAX_NCHANNELS` |
| 6 | **Rendezvous port collision** | two jobs on the same machines; the second gets `EADDRINUSE` (job 37) | `MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))` |
| 7 | **RCCL iommu warning** | every run warns `Missing "iommu=pt"` | host-kernel parameter, unfixable inside the VM; no hang observed; on record |
| 8 | **Misreading the NumPy warning** | log opens with `Failed to initialize NumPy ... device=torch.device("cpu")` | harmless: the venv lacks numpy; `cpu` is an argument of an internal torch function, unrelated to data placement; GPU-residency evidence in 6.5 (cudaDev/busId, P2P/IPC lines); installing numpy in the venv silences it |

### 6.8 The B300 1.47 GB/s attribution investigation (reruns + raw-TCP control)

Not a transient anomaly (5 stable reruns); the investigation and the corrected conclusion:

| Check | AMD pair (RCCL) | B300 pair (NCCL 2.30) | Conclusion |
|---|---|---|---|
| Rerun stability | 3.33 / 3.35 / 3.36 / 3.41 (4 runs) | 1.36 / 1.43 / 1.47 / 1.61 / 1.69 (5 runs) | both stable; B300 steadily at half |
| iperf3, 8 streams | 25.5 Gbps | **25.5 Gbps** | raw TCP identical — the network is not the variable |
| iperf3, single stream | 18.2 Gbps | **20.5 Gbps** | the B300 pair is even faster single-stream |
| NCCL socket channels | 16 (RCCL default) | 8; forcing `NCCL_MIN/MAX_NCHANNELS=16` still 1.36 | **channel count is not the bottleneck** (pitfall: the names are `NCCL_MIN/MAX_NCHANNELS`; `NCCL_NCHANNELS` is not recognized) |
| gloo control (1 rank/node) | — | busbw 0.58 GB/s (normal single-stream magnitude) | not GPU-side |

Conclusion (corrected 2026-11-21): **the B300 pair's low bandwidth is related to the network environment** — sfo2 runs on a lab network; the B300 pair's sustained eth1 throughput falls below the iperf3 figure (25.5 Gbps is short-lived raw TCP; sustained NCCL throughput is environment-constrained). The earlier "difference is in the NCCL vs RCCL implementations" was a **candidate explanation obtained by elimination, not a conclusion**; the investigation data is kept for reference. The practical recommendation stands: **for fast B300 inter-node traffic, b300x8-2 must be moved to a fabric hypervisor (the 1.3 boundary)** — eth1 is its only inter-node path today, and ~1.5 GB/s is that path's measured usable ceiling.

### 6.9 Both AMD experiments concurrently on the same machines (jobs 38/39, scripted rerun 45/46)

① and ② use non-overlapping GPUs and cores (4 GPUs + 32 cores on each socket) and can run on the same machines. **Submission order is seat selection**: submit the eth1 group first to take socket0, and the fabric group lands naturally on socket1's 4–7 — a real job replacing the placeholder trick (the upgrade of 6.7-2). The whole flow is captured in [advanced/hpc/amd_allreduce_concurrent.sh](advanced/hpc/amd_allreduce_concurrent.sh) (on head: `bash /mnt/ds/hpc/amd_allreduce_concurrent.sh` does submit-in-order → wait → summarize time spans and results); its core is the submission gap:

```bash
ETH=$(cd $D && sbatch --parsable amd_allreduce_eth1.sbatch)   # first: takes socket0 (GPUs 0-3)
sleep 4     # the key gap: let the first allocation land before the second is pushed to socket1
FAB=$(cd $D && sbatch --parsable amd_allreduce_fabric.sbatch) # second: only socket1 left (GPUs 4-7)
```

Measured (twice, both truly concurrent — sacct time spans overlap ~12 s):

| Group | Physical GPUs / cores | First run (38/39) | Scripted rerun (45/46) |
|---|---|---|---|
| eth1 | renderD129–153 / 0-31 (socket0) | 8.821 s, busbw **3.41 GB/s** | 9.940 s, busbw **3.02 GB/s** |
| fabric | renderD161–185 / 80-111 (socket1) | 0.254 s, busbw **118.17 GB/s** | 0.264 s, busbw **114.01 GB/s** |

- The eth1 group matches its solo run (3.36); **the fabric group drops from the solo 163 to a stable 114–118 GB/s** (about -30%, reproduced in both concurrent runs) — the two groups sit on separate sockets, but the TCP traffic still shares the machine's PCIe/memory controllers with the fabric;
- Conclusion: **both experiments run stably on the same machines concurrently; the ~30% fabric degradation is the only cost**.

---

[↑ Back to TOC](#top)

## 7. Container-form AMD fabric AllReduce (docker passthrough of GPU + RDMA) <a id="s7"></a>

> **Status**: measured and passing on 2026-11-21 — the container form finally reaches **busbw 162.43 GB/s, on par with the bare-metal baseline (163.23)** (job 72, checksum OK). Four problems were located and fixed along the way (channel collapse, `--privileged`, relative ROCR indices, cpuset core confinement); the full investigation is in 7.3. This is the container version of Chapter 6 experiment ①, and the bandwidth-dimension measurement of "containers bypass Slurm management" from [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) Chapter 6.

### 7.1 How GPU + RDMA get into the container

Following DO's multi-node GPU testing document (mi350x8/mi325x8 — same MI325 hardware as this cluster; its `NCCL_IB_GID_INDEX=3` cross-validates our sysfs finding):

| What is passed | Parameters | Notes |
|---|---|---|
| GPU compute | `--device=/dev/kfd --device=/dev/dri` + `--group-add video` | pass all 8 GPUs' device files and **select with ROCR** (below) — passing only the 4 allocated ones leaves NCCL's topology detection without the full xgmi graph |
| **Which 4 GPUs** | `-e ROCR_VISIBLE_DEVICES=<physical enumeration order>` | **must use physical indices** (e.g. 4,5,6,7), translated from renderD by the probe; Slurm's relative 0,1,2,3 points at physical GPUs 0–3 inside a cgroup-less container (job 66, sockets fully mismatched) |
| RDMA | `--device=/dev/infiniband` + `--privileged` | the whole verbs directory; **without privileged, RDMA memory registration fails with `ibv_reg_mr_iova2 Invalid argument`** (job 50) |
| Network stack | `--network host` | RoCE's GIDs/reachability live on the host stack — functional necessity, not an optimization |
| IPC / shared memory | `--ipc host --shm-size 16G` | RCCL inter-process buffers |
| Channel count | `-e NCCL_MIN/MAX_NCHANNELS=16` | **inside a container NCCL builds only 2 channels by default** (16 on bare metal) — omitting this leaves 1/19 of the bandwidth |
| Identity contract | `-e MASTER_ADDR/PORT -e SLURM_NNODES -e SLURM_NODEID` | value-less `-e` forwards from the docker client's (= srun task's) environment |
| Cores | **do not pass `--cpuset-cpus`** | ⚠️ confining the container to the job's 32 cores halves the bandwidth (88 vs 162, jobs 70/72) — in-container NCCL is hungrier for cores than the bare-metal form; see the open item in 7.3 |

Scripts: [advanced/hpc/amd_allreduce_fabric_docker_venv.sbatch](advanced/hpc/amd_allreduce_fabric_docker_venv.sbatch) (final form); [amd_allreduce_fabric_docker.sbatch](advanced/hpc/amd_allreduce_fabric_docker.sbatch) (the stock-image torch 2.7.1 version). Structure is still two srun steps: probe (physical GPUs + NUMA inference + **renderD→physical-index translation**) → torchrun inside the container (static rendezvous, as in Chapter 6). Image: `docker pull rocm/pytorch:rocm7.2.2_...` on both MI325s (39.4 GB × 2, local disk, not shared); torch is the host venv bind-mounted into the container (`-v /opt/torch-2.14.1`) — the container brings its own ROCm userspace; the kernel driver always comes from the host.

### 7.2 Evidence chain (job 72, final form)

```
[0/1] 物理= renderD161 169 177 185 核=80-111                    # probe: GPUs 4-7, socket1 (as the bare-metal run)
cudaDev 0 nvmlDev 4 busId a3000                                # inside the container: logical 0 = physical GPU 4 (nvmlDev/busId verify)
NCCL INFO NET/IB : Using [0]mlx5_4:1/RoCE ... [3]mlx5_7:1/RoCE  # RDMA really works (verbs usable in-container)
torch nccl AllReduce 16GiB x 8 ranks: 0.185 s | busbw 162.43 GB/s | checksum OK
```

### 7.3 The full investigation: from 9 GB/s to 162 GB/s

| # | Run | Job | busbw | Conclusion |
|---|---|---|---|---|
| 1 | Slurm + bare metal (Chapter 6 ①, fully bound) | 27 | **163.23** | baseline |
| 2 | ssh + torchrun on bare metal (no Slurm, no binding) | — | 130.99 | Slurm's binding is a +20% gain, not the source of privilege |
| 3 | ssh + container + torchrun (all devices + physical ROCR 4-7, no core confinement) | — | 161.71 | **the container itself loses nothing** — the problem is in the Slurm×container interaction |
| 4 | Slurm + container (image torch 2.7.1, no privileged) | 50 | FAILED | `ibv_reg_mr_iova2 Invalid argument` → add `--privileged` (job 52: 9.00) |
| 5 | same, host-venv torch | 54 | 8.46 | rules out the torch/RCCL version |
| 6 | + `--cpuset-cpus` passthrough | 56 | 8.51 | no effect (root cause not yet known) |
| 7 | + `NCCL_MIN/MAX_NCHANNELS=16` | 58 | 42.99 (5×) | **cause ①: channel collapse** — container default 2 channels (`Channel 00/02`) vs 16 on bare metal |
| 8 | + `--cpuset-mems` (probe-inferred) | 64 | 44.34 | no effect (on review this run's mems was actually empty; the earlier "marginal gain" conclusion is retracted) |
| 9 | full `--device=/dev/dri` but ROCR still relative | 66 | 43.43 | **cause ②: relative ROCR indices** — no cgroup in the container, so 0,1,2,3 point at physical GPUs 0–3; sockets fully mismatched (nvmlDev 0 instead of 4 proves it) |
| 10 | probe translates to physical indices, ROCR=4,5,6,7 | 70 | **88.06** | GPUs correctly paired (nvmlDev 4 ✅) — doubled but not yet at parity |
| 11 | drop `--cpuset-cpus` (diagnostic run; container uses all 160 cores) | 72 | **162.43** | **cause ③: core confinement** — in-container NCCL is hungrier for cores; confining it to the job's 32 cores halves bandwidth |

**Open item**: the mechanism of cause ③ (why bare-metal processes confined to the same 32 cores still hit 163 while the container does not) was not pursued — suspected to relate to the different in-container P2P path (incomplete xgmi detection; 24 vs 228 P2P log lines) pushing more data through CPU staging. The engineering conclusion is clear: **do not pass cpuset in the container form**; the cost is that the container may exceed the job's core allocation — acceptable for a single-user cluster (consistent with medium-concepts Chapter 6 "containers are outside Slurm's control"); re-evaluate before going multi-user.

### 7.4 Conclusions and pitfalls

| Conclusion | Content |
|---|---|
| The container route **matches bare metal** | 162.43 vs 163.23 GB/s — the GPU+RDMA passthrough scheme works, with no inherent bandwidth cost |
| Four required configurations | `--privileged` (RDMA registration), physical-index ROCR, `NCCL_MIN/MAX_NCHANNELS=16`, **no cpuset** — each missing one costs a step (the 9 → 43 → 88 → 162 ladder is the proof) |
| **Positioning of this route** | docker manual passthrough is the **pragmatic route for self-built cloud / single-user clusters**, not the HPC production mainstream — the mainstream is Apptainer (the de-facto HPC standard) and Pyxis+Enroot (the AI-cluster mainstream); both run container processes inside the job, Slurm's limits apply natively, and none of this chapter's passthrough is needed; the docker route's value is environment consistency plus being the only option currently installed here (verified in medium-concepts 6.2: pyxis/apptainer absent), and docker group ≈ root — multi-user means privilege escalation |
| Boundaries | containers are outside Slurm's cgroup: the device gate is ROCR (soft) + docker (can pass everything); Slurm's core/memory bindings **cannot** be copied into the container (cpuset is actively harmful); **acceptance criteria for migrating to apptainer/pyxis**: the same experiment must reach ≥163 without this chapter's passthrough list |

Pitfalls (numbering continues 6.7):

| # | Pitfall | Fix |
|---|---|---|
| 9 | a comment after a line-continuation backslash breaks the line and mangles the image name (`invalid reference format`, job 48) | comments on their own lines |
| 10 | without `--privileged`, `ibv_reg_mr_iova2 Invalid argument` (job 50) | add `--privileged` (root cause not pursued) |
| 11 | NCCL channel collapse inside containers (2 vs 16) | `NCCL_MIN/MAX_NCHANNELS=16` |
| 12 | passing Slurm's relative ROCR → points at physical 0–3 in the container (job 66) | have the probe translate renderD to physical enumeration order |
| 13 | `--cpuset-cpus` confines the container to the job's cores → halved bandwidth (jobs 70/72) | don't pass cpuset in the container form; re-evaluate before multi-user |
| 14 | `--cpuset-mems` cannot be derived from the job environment (Slurm does not narrow Mems_allowed) | infer from the probe (renderD161+ ⇒ mems 1); and measured to not matter for this experiment |

---

[↑ Back to TOC](#top)

## 8. topology.conf: how topology-aware scheduling would be used here <a id="s8"></a>

> **Status**: not configured. This chapter is the decision record and the pre-staged plan — **at the current scale configuring it brings no benefit and would actively harm the nvidia partition** (8.2); once a trigger condition is met, implement per 8.3.

### 8.1 What problem it solves

Multi-node job communication performance depends on how many switch hops separate nodes: same-leaf is fastest; crossing leaves goes through the upper layer with higher latency and possible oversubscription. By default Slurm treats nodes as a flat array and picks by best fit — **it knows nothing about the network structure**. Three pieces work together:

| Piece | Role |
|---|---|
| `slurm.conf`: `TopologyPlugin=topology/tree` | enables the tree topology |
| `topology.conf` | declares the hierarchy: `SwitchName=<leaf> Nodes=<nodes>`, upper level `SwitchName=<name> Switches=<lower>` (official advice: just leaves + one top switch) |
| Jobs: `--switches=<N>[@wait]` | limit how many leaves a job may span and how long to wait; the env var `SLURM_TOPOLOGY_ADDR` tells the job which leaf it is under |

Principles in [rdma-concepts.md](rdma-concepts.md) Chapter 7.

### 8.2 Why "don't configure" on this cluster (derived from measured data)

Topology only matters when there is **room to choose** — "which machines to pick" is what makes "pick the same leaf" a question:

| Partition | Nodes | Multi-node jobs | topology effect |
|---|---|---|---|
| amd | mi325x8-1/2 | `-N2` always uses both | nothing to choose; a tautology |
| nvidia | b300x8-1/2 | same | same |

More critically, on the nvidia partition **configuring it is harmful**: b300x8-2 is not on the fabric (1.3, hypervisor HTTP 400) — if `topology.conf` puts only b300x8-1 on a fabric leaf, `-N2` jobs **fail to start outright** for "no common upper switch" (the rescue is `TopologyParam=TopoOptional`, which defeats the constraint). And MI325's 7 links are pairwise direct subnets (one /24 per NIC, RTT 0.12 ms, no physical leaf observed) — "leaf" there is only a logical grouping; configuring one is a formality.

### 8.3 Trigger conditions and the eventual configuration

Two trigger conditions — configure when either is met:

1. **b300x8-2 moves to a fabric hypervisor** (it gains a leaf; nvidia-partition multi-node jobs get rail awareness);
2. **any partition gains a 3rd node** ("which two to pick" appears; `--switches=1` gains force).

The eventual files (using Chapter 5's measured fabric data):

```
# topology.conf —— leaf names aligned with the 5.5 rails
SwitchName=amd-fab    Nodes=rs-hpc-mn-mi325x8-1,rs-hpc-mn-mi325x8-2   # MI325 pair: 7 direct rails
SwitchName=nvidia-fab Nodes=rs-hpc-mn-b300x8-1,rs-hpc-mn-b300x8-2   # (only valid once b300x8-2 is on fabric)
SwitchName=rs-top     Switches=amd-fab,nvidia-fab                     # the single top switch (official shape)
```

```
# one line added to slurm.conf (nothing else changes)
TopologyPlugin=topology/tree
```

Post-deployment verification (rdma-concepts.md checklist item #8):

```bash
# inside a job: SLURM_TOPOLOGY_ADDR should match the actual leaf
srun -p amd -N2 --switches=1 bash -c 'echo $SLURM_TOPOLOGY_ADDR $SLURM_TOPOLOGY_ADDR_PATTERN'
# effect check: --switches=1 jobs should consistently land on the same-leaf pair; with an artificial
# asymmetry (e.g. drain one machine) jobs should PENDING (Topology reason), not run across leaves
```

### 8.4 Summary

| Question | Answer |
|---|---|
| Configure now? | **No**: 2 nodes per partition leaves no room to choose; on nvidia it would break -N2 jobs |
| When? | b300x8-2 gets fabric, or any partition reaches ≥3 nodes |
| How? | the three pieces in 8.3; leaf names aligned with the 5.5 rail data |
| Verify what afterwards? | `SLURM_TOPOLOGY_ADDR`, the placement of `--switches=1` jobs, queuing behavior after draining one node |

---

[↑ Back to TOC](#top)
