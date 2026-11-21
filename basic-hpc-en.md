# Self-built HPC Cluster (DO nyc2: 1 head + 3 CPU) <a id="top"></a>

> English edition of [basic-hpc.md](basic-hpc.md) — the canonical, most up-to-date version. Same cluster, same experiments; code listings are identical to the originals in [basic-hpc/](basic-hpc/) except that comments are translated for readability.

A multi-node test environment in the DigitalOcean nyc2 region: 1 head node and 3 CPU compute nodes, 4 identical machines in total. The cluster exists to test multiple frameworks — OpenMPI, mpi4py, PMIx, Slurm and friends — where Slurm is just one of them, not the owner of the whole environment.

- **Status**: machines created 2026-11-19; NFS, OpenMPI, mpi4py, PMIx, Slurm, PyTorch distributed and the container form configured and measured on 2026-11-20. Measurements are dated where they appear.
- **Approach**: written to be *reproducible* — executing the code blocks in chapter order reproduces the same environment; every pitfall and measured number is recorded in the chapter where it happened. All scripts, programs and job outputs are mirrored in [basic-hpc/](basic-hpc/) (the repository copy of `/mnt/rs-nyc2-slurm/hpc/` on the NFS share).
- **Future**: multi-user, GPU (GRES) topics to be appended as experiments happen.

| Ch. | Contents |
|---|---|
| [0 Conventions and variables](#s0) | machine list, variables, execution conventions, software inventory |
| [1 Creating the machines](#s1) | droplet creation, login and firewall, verification |
| [2 NFS](#s2) | managed NFS mount, root squash and directory conventions |
| [3 OpenMPI](#s3) | packages, three prerequisite pitfalls, eth1 pinning, hostfile, three programs (hello / AllReduce / ping-pong), launch internals, orted, the two-layer split |
| [4 mpi4py](#s4) | system packages, ping-pong compared with the C version |
| [5 PMIx](#s5) | the wire-up concept, PMIx traces already in the cluster, native PMIx programs (C and Python), ORTE key-set boundary |
| [6 Slurm](#s6) | packages and time sync, MUNGE key, configuration and accounting DB, startup verification, Docker and PyTorch CPU |
| [7 Slurm experiments](#s7) | bare srun (no MPI), `srun --mpi=pmix` (chapter 5's A/B fulfilled), mpirun inside Slurm, mpirun vs srun arbitration, four approaches compared and recommended |
| [8 PyTorch distributed](#s8) | 3-node AllReduce 1 GiB (gloo); the same code under multiple launch methods (direct srun / torchrun / ssh+torchrun) with accounting granularity compared; `file://` rendezvous |
| [9 Container form](#s9) | the same AllReduce inside a docker container: image preparation, `--network host` and environment forwarding, differences vs host (cgroup escape / accounting / distribution model) |

## 0. Conventions and variables <a id="s0"></a>

| Machine | Private IP | Public IP | Size | Role |
|---|---|---|---|---|
| rs-nyc2-hpc-0 | 10.100.0.8 | 162.243.84.193 | s-4vcpu-8gb-amd | head: login / management entry |
| rs-nyc2-hpc-1 | 10.100.0.9 | 162.243.49.175 | s-4vcpu-8gb-amd | compute |
| rs-nyc2-hpc-2 | 10.100.0.10 | 162.243.104.15 | s-4vcpu-8gb-amd | compute |
| rs-nyc2-hpc-3 | 10.100.0.15 | 192.241.167.205 | s-4vcpu-8gb-amd | compute |

All commands are executed as root over public-IP ssh from an "operator machine" (nuc in this document). Define the variables first; the rest of the document references them:

```bash
HEAD=162.243.84.193
COMPUTE="162.243.49.175 162.243.104.15 192.241.167.205"
ALL="$HEAD $COMPUTE"
```

Conventions:

- The IPs are a snapshot from 2026-11-19; they change on rebuild — re-query with `doctl compute droplet list | grep rs-nyc2-hpc` by name and update the variables;
- In any `for h in ...; do ssh ...` loop, ssh must carry `-n` — otherwise ssh consumes the loop's stdin and the second iteration never runs; only the side that genuinely feeds stdin to the remote (the receiving end of a pipe, or a heredoc) omits `-n`;
- Credentials such as `DIGITALOCEAN_ACCESS_TOKEN` live only in environment variables or the doctl login state — **never inside any file in this repository** (notes and scripts included).

### 0.1 Software inventory (measured versions as of 2026-11-20)

| Software | Version | Installed on | Step-by-step |
|---|---|---|---|
| Ubuntu | 24.04.5 (kernel 6.8.0-149-generic) | all 4 | [1](#s1) |
| `nfs-common` | current apt | all 4 | [2](#s2) |
| `openmpi-bin` / `libopenmpi-dev` | Open MPI **4.1.6** | all 4 | [3.1](#s3) |
| `libpmix2t64` | PMIx **5.0.1a1** (Standard 4.2) | all 4, **pulled in automatically** as a dependency of openmpi | comes with 3.1 |
| `libpmix-dev` / `libpmix-bin` | 5.0.1 | all 4 | [5.2](#s5) |
| `python3-mpi4py` / `python3-numpy` | mpi4py **3.1.5** / numpy **1.26.4** | all 4 | [4.1](#s4) |
| `python3-pmix` | 5.0.1 (needs a `.pth` fix, see 5.5) | all 4 | [5.5](#s5) |
| `slurm-client` / `slurmctld` / `slurmdbd` / `slurmd` | Slurm **23.11.4** | all 4 / head / head / compute | [6.1](#s6) |
| `munge` / `chrony` | 0.5.15 / current apt | all 4 | [6.1](#s6) |
| `mariadb-server` | 10.11.14 | head | [6.1](#s6) |
| `docker.io` | 29.1.3 | compute | [6.1](#s6) |
| torch (pip, CPU index) | **2.15.0+cpu** | compute | [6.5](#s6) |

Install everything at once (for re-running experiments; `libpmix2t64` arrives as a dependency):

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

Beyond packages, the cluster carries this **configuration state** (redo the corresponding chapters to rebuild it): the NFS mount (chapter 2 fstab), `/etc/hosts` hostname mapping and hpc-0's inter-node passwordless SSH (3.2), the eth1 pinning in `/etc/openmpi/openmpi-mca-params.conf` (3.3), and the MUNGE key sync plus the three Slurm configs (6.2 / 6.3).

---

[↑ Back to TOC](#top)

## 1. Creating the machines <a id="s1"></a>

All 4 droplets go into the same VPC (private-network connectivity) and share one tag for bulk management:

```bash
create() {   # usage: create <name> <region> <size> <image-id>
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

doctl compute droplet list | grep rs-nyc2-hpc     # wait until all 4 are active, note the IPs
```

- **VPC**: `9e47a3ea-b74e-48cd-94a5-cb505cbc90b5` (nyc2, 10.100.0.0/20), private connectivity between nodes;
- **Image**: ID `255376831` is the current snapshot of `ubuntu-24-04-x64`; IDs change as DO updates images — on rebuild, fetch the current one with `doctl compute image get ubuntu-24-04-x64`;
- **SSH key**: id `55531023` (the operator's public key), injected at creation, so `ssh root@` works the moment the droplet is up; all 4 run `PermitRootLogin yes` and `PasswordAuthentication no` — key-only login;
- **Firewall**: `ufw` inactive; the cloud firewall `rs-access-from-home` is attached to all 4 machines, allowing inbound from `10.0.0.0/8` (VPC-internal traffic) and the operator's public IP. ⚠️ With only the public IPs allowed, inter-node traffic is completely dead (NFS excepted) — see 3.2 for why.

**Verification (checked 2026-11-19)**: 4 machines active and ssh-able; Ubuntu 24.04.5 LTS (kernel 6.8.0-149-generic), each with 4 vCPUs / 7941 MiB RAM / 154 GB local disk:

```bash
for h in $ALL; do ssh -n root@$h 'echo "$(hostname): $(lsb_release -ds) $(uname -r), vcpu=$(nproc)"'; done
# rs-nyc2-hpc-0: Ubuntu 24.04.5 LTS 6.8.0-149-generic, vcpu=4   (same on all 4)
```

---

[↑ Back to TOC](#top)

## 2. NFS <a id="s2"></a>

Use the **DO managed NFS** (same VPC, no self-hosted server needed — do **not** install `nfs-kernel-server`); all 4 machines are clients only.

| Item | Value |
|---|---|
| Server (VPC private IP) | 10.100.0.12 |
| Export path | `/35310957/d0effffa-7098-4ee2-a498-80810845ea0a` |
| Capacity | 500 GB |
| Mount point (uniform on all 4) | `/mnt/rs-nyc2-slurm` |

```bash
# once per machine (idempotent: skip the fstab line if already present)
for h in $ALL; do ssh -n root@$h '
  apt-get update -qq && apt-get install -y nfs-common
  mkdir -p /mnt/rs-nyc2-slurm
  grep -q rs-nyc2-slurm /etc/fstab || echo "10.100.0.12:/35310957/d0effffa-7098-4ee2-a498-80810845ea0a /mnt/rs-nyc2-slurm nfs _netdev,nofail,x-systemd.automount,x-systemd.idle-timeout=600,nconnect=8,vers=4.1 0 0" >> /etc/fstab
  systemctl daemon-reload && mount -a
  ls /mnt/rs-nyc2-slurm/ >/dev/null      # trigger the automount (on-demand; df may not show it right after mount -a)
  df -h /mnt/rs-nyc2-slurm | tail -1      # should show 500G
'; done
```

fstab options: `_netdev,nofail` wait for the network and never block boot; `x-systemd.automount` mounts on demand and unmounts after 600 idle seconds (so right after boot, `df` / `mount` may not list it — touch the directory and it appears); `nconnect=8` opens 8 parallel TCP connections per mount for throughput; `vers=4.1` is the protocol version.

**Verification (measured 2026-11-20)**:

```bash
# cross-node read/write: one node writes, another reads
ssh -n root@162.243.49.175 'echo "$(hostname) $(date)" > /mnt/rs-nyc2-slurm/test.txt'
ssh -n root@162.243.104.15 'cat /mnt/rs-nyc2-slurm/test.txt'
# rs-nyc2-hpc-1 Fri Nov 20 01:52:16 UTC 2026
```

- `df` shows 500G on all 4; cross-node read/write works (delete test.txt afterwards);
- sequential write ~184 MB/s, read ~439 MB/s (measured with `dd`, 1 GiB);
- after rebooting hpc-3 the mount comes back automatically (touching the directory triggers it, `df` shows 500G again).

### 2.1 root squash and directory conventions

The managed NFS runs **root squash**: files written by root are owned by `nobody` (65534), and root **cannot chown** (`Operation not permitted`, measured). The share root is mode 777; the correct pattern is **each user / each cluster keeps its own top-level directory** — never drop files into the root. Current top-level directories: `rshue` (owner 1001) and `hpc/` (this cluster's hostfile, MPI test programs etc., created by root, owned by nobody).

- Admins should not create user directories as root (ownership would be nobody); root puts only "public read-only" content on the share, or nothing at all;
- Correct cross-node ownership requires the **same UID** for the same user on every node.

> Purpose: test scripts, data and logs live here, identical on all 4 machines; multi-node jobs distribute programs and data via the share (mpirun requires the same binary at the same path on every node) instead of copying to each node.

---

[↑ Back to TOC](#top)

## 3. OpenMPI <a id="s3"></a>

In this cluster OpenMPI is the **launch-and-coordination layer** of distributed workloads: `mpirun` spreads processes across nodes over ssh, assigns rank numbers, and sets up inter-node communication. Everything afterwards — mpi4py, PMIx, Slurm — builds on it.

### 3.1 Installing packages (all 4 machines)

```bash
for h in $ALL; do ssh -n root@$h 'apt-get update -qq && apt-get install -y openmpi-bin libopenmpi-dev'; done
```

- `openmpi-bin` provides the runtime tools (`mpirun` / `mpicc`), `libopenmpi-dev` the headers and libraries (for compiling MPI programs); measured: **Open MPI 4.1.6**;
- **Every target node needs it**: mpirun starts processes remotely, and the remote side must have an MPI runtime — ssh can only execute remote commands; creating ranks and wiring communication is the remote runtime's job.

### 3.2 Three prerequisites: hosts, firewall, inter-node SSH

All three were hit in practice; missing any one of them and mpirun hangs:

**1. `/etc/hosts` (all 4 machines)**. DO points the hostname at `127.0.1.1` by default, and there is no DNS between nodes. mpirun's daemon (orted) interconnects **by hostname**, so everything lands on the loopback address — mpirun produces no output, no error, and cannot be killed. Fix: delete the `127.0.1.1` line and point hostnames at the VPC private IPs uniformly on all 4 machines:

```bash
for h in $ALL; do ssh -n root@$h 'sed -i "/^127\.0\.1\.1/d" /etc/hosts
grep -q rs-nyc2-hpc-0 /etc/hosts || cat >> /etc/hosts <<EOF
10.100.0.8  rs-nyc2-hpc-0
10.100.0.9  rs-nyc2-hpc-1
10.100.0.10 rs-nyc2-hpc-2
10.100.0.15 rs-nyc2-hpc-3
EOF
hostname -i'; done      # each machine should answer with its own private IP
```

**2. The cloud firewall**. `rs-access-from-home` is attached to all 4 machines; if it allowed only the operator's public IP, **all VPC-internal traffic is DROPped**: inter-node ssh / ping dead — yet NFS keeps working, because connections are **initiated outbound** by the node (egress fully allowed) and the replies belong to established connections, never touching inbound rules. "NFS still works" therefore proves nothing about internal connectivity. The rules now allow `tcp any port ← 10.0.0.0/8`, and inter-node traffic is fine.

**3. Inter-node passwordless SSH (initiated from hpc-0)**. mpirun spreads processes via ssh; the public key goes into root's authorized_keys on all 4 machines, and hpc-0's known_hosts is pre-populated with the private IPs **and the hostnames** (when the hostfile uses hostnames, mpirun's ssh also verifies host keys — skip this and you get `Host key verification failed`).

The key is **generated on hpc-0 and never leaves it**; distribution is relayed by the operator machine nuc — nuc reads the **public key** text from hpc-0 and writes it into each node's authorized_keys (only the public key transits nuc, and it was never a secret). Runtime has nothing to do with nuc: mpirun on hpc-0 ssh'es the nodes directly (over the VPC-private eth1); nuc is only the jump host for logging in.

```bash
# generate the key on hpc-0; the public key is relayed via nuc to all 4 (including itself)
PUB=$(ssh -n root@$HEAD '[ -f ~/.ssh/id_ed25519 ] || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519 >/dev/null; cat ~/.ssh/id_ed25519.pub')
for h in $ALL; do ssh -n root@$h "mkdir -p ~/.ssh && chmod 700 ~/.ssh; grep -qF '$PUB' ~/.ssh/authorized_keys 2>/dev/null || echo '$PUB' >> ~/.ssh/authorized_keys"; done

# pre-populate known_hosts on hpc-0 (IPs and hostnames), then verify passwordless login
ssh -n root@$HEAD '
for n in 10.100.0.8 10.100.0.9 10.100.0.10 10.100.0.15 rs-nyc2-hpc-0 rs-nyc2-hpc-1 rs-nyc2-hpc-2 rs-nyc2-hpc-3; do
  ssh-keyscan -t ed25519 $n >> ~/.ssh/known_hosts 2>/dev/null
done
for n in rs-nyc2-hpc-0 rs-nyc2-hpc-1 rs-nyc2-hpc-2 rs-nyc2-hpc-3; do ssh -n root@$n hostname; done'
```

> **Current boundary: multi-node mpirun can only be launched from hpc-0.** The trust is one-directional (hpc-0 → the other 3): the ssh private key and the pre-populated known_hosts exist only on hpc-0. Launching from hpc-1 would hang at the ssh step. **Single-node jobs are unaffected** — `mpirun -np 4 ./hello` with no other nodes keeps all processes local, needs no ssh, and runs on any machine. Supporting launches from any node requires a full mesh: generate keys everywhere, cross-distribute the public keys, and pre-populate known_hosts on every machine.

### 3.3 Multi-homed: pin MPI to eth1 (all 4 machines)

Each node has two NICs: eth0 (public) + eth1 (VPC). When mpirun advertises its callback address, **the public IP comes first** (`tcp://162.243.84.193,10.13.0.11,10.100.0.8:44449`); the remote orted calls back to the public address, the cloud firewall drops it → mpirun hangs. Fix: MPI uses eth1 only, written into the system-wide config:

```bash
for h in $ALL; do ssh -n root@$h 'f=/etc/openmpi/openmpi-mca-params.conf
[ -n "$(tail -c1 $f)" ] && echo >> $f                          # ⚠️ the file has no trailing newline by default — add one first, or the append glues onto the last line
grep -q "^oob_tcp_if_include" $f || echo "oob_tcp_if_include = eth1" >> $f   # runtime control channel (mpirun↔orted)
grep -q "^btl_tcp_if_include" $f || echo "btl_tcp_if_include = eth1" >> $f'; done   # MPI message channel (rank↔rank)
```

> When debugging, `pgrep -af orted` shows orted's command line, including `orte_hnp_uri` — check which NIC's IP the callback address uses. A mpirun killed mid-flight leaves orphaned orteds behind; `pkill -9 orted` clears them before retrying.

### 3.4 hostfile and cross-node verification

The hostfile lives in the cluster's **dedicated subdirectory** on NFS, `/mnt/rs-nyc2-slurm/hpc/` (do not drop files into the share root — under root squash they are owned by nobody, and mixing them with user directories invites trouble); `slots=4` matches the 4 vCPUs per machine:

```bash
ssh -n root@$HEAD 'mkdir -p /mnt/rs-nyc2-slurm/hpc && cat > /mnt/rs-nyc2-slurm/hpc/hostfile <<EOF
rs-nyc2-hpc-0 slots=4
rs-nyc2-hpc-1 slots=4
rs-nyc2-hpc-2 slots=4
rs-nyc2-hpc-3 slots=4
EOF
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root hostname'   # running mpirun as root requires --allow-run-as-root
```

Placement strategy when `-np` exceeds one machine's slots (measured):

```bash
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 8 hostname
# default, by slot: fill hpc-0's 4 slots, then hpc-1 (4+4 across two machines)

mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 8 --map-by node hostname
# by node: round-robin across nodes, 8 processes land 2 per machine on all 4
```

### 3.5 First program: hello

Source on NFS, compiled on NFS — mpirun requires **the same binary at the same path on every node**, which the shared filesystem provides:

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/hello.c */
#include <mpi.h>
#include <stdio.h>
int main(int argc, char **argv) {
    char name[MPI_MAX_PROCESSOR_NAME]; int len, rank, size;
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);      // process rank
    MPI_Comm_size(MPI_COMM_WORLD, &size);      // total number of processes
    MPI_Get_processor_name(name, &len);       // hostname of this node
    printf("Hello from rank %d/%d on %s\n", rank, size, name);
    MPI_Finalize();
    return 0;
}
```

```bash
ssh -n root@$HEAD 'mpicc /mnt/rs-nyc2-slurm/hpc/mpi/hello.c -o /mnt/rs-nyc2-slurm/hpc/mpi/hello && \
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 8 --map-by node /mnt/rs-nyc2-slurm/hpc/mpi/hello'
```

> mpirun resolves its arguments **on the launching node (hpc-0)**; absolute binary paths work, and every remote node executes it at the same path (NFS). `cd`-ing into the directory and using `./hello` also works — this document consistently uses absolute paths.

Measured output (2026-11-20, `--map-by node`, 8 processes at 2 per machine across 4):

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

### 3.6 Second program: AllReduce (real collective communication)

hello only does local queries; this example actually exercises the **MPI data plane**: 4 ranks (one per node) each contribute a 1 GiB float array, and after `MPI_Allreduce` sums them, **every rank holds the full 1 GiB result**.

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/allreduce.c */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define NBYTES (1UL << 30)              /* 1 GiB */
#define NFLOAT (NBYTES / sizeof(float)) /* 2^28 floats */

int main(int argc, char **argv) {
    int rank, size, bad = 0;
    float *send = malloc(NBYTES), *recv = malloc(NBYTES);
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);
    for (long i = 0; i < NFLOAT; i++) send[i] = 1.0f;   /* each rank contributes 1.0 */
    memset(recv, 0, NBYTES);
    MPI_Barrier(MPI_COMM_WORLD);                         /* align the start line */
    double t0 = MPI_Wtime();
    MPI_Allreduce(send, recv, NFLOAT, MPI_FLOAT, MPI_SUM, MPI_COMM_WORLD);
    double dt = MPI_Wtime() - t0;
    for (long i = 0; i < NFLOAT; i++) if (recv[i] != (float)size) { bad = 1; break; }
    if (rank == 0) {
        double algbw = NBYTES / dt / 1e9;                       /* algorithm bandwidth */
        double busbw = 2.0 * (size - 1) / size * algbw;         /* bus bandwidth */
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

# cross-node: 4 ranks, one per node
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 4 --map-by node \
  /mnt/rs-nyc2-slurm/hpc/mpi/allreduce
# control: 2 ranks inside one node (why not 4 — see the OOM note below)
mpirun --allow-run-as-root -np 2 /mnt/rs-nyc2-slurm/hpc/mpi/allreduce
```

Measured (2026-11-20, cross-node repeat runs agree):

```
AllReduce SUM 1GiB float x 4 ranks: 10.595 s | algbw 0.10 GB/s | busbw 0.15 GB/s | checksum OK   # cross-node
AllReduce SUM 1GiB float x 2 ranks:  0.646 s | algbw 1.66 GB/s | busbw 1.66 GB/s | checksum OK   # in-node
```

How to read these numbers:

- **checksum OK**: every element is the sum of four 1.0f = 4.0, the result is correct;
- **algbw / busbw**: algbw = data volume ÷ time (a single rank's point of view); busbw = `2(p-1)/p × algbw` (the bus-bandwidth convention from NCCL, reflecting actual traffic per wire). Compare against **network bandwidth** using busbw: 0.15 GB/s ≈ 1.2 Gbps — the bottleneck is the VPC network; the MPI library and the CPUs are nowhere near their limits;
- **in-node is 10× faster**: same-node ranks use the shared-memory transport (not eth1), finishing in 0.65 s;
- ⚠️ **OOM lesson (measured)**: each rank needs send + recv, **two buffers** (2 GiB). Four ranks in one node = 8 GiB > the machine's 7.9 GiB, and the OOM killer kills them outright (`exited on signal 9 (Killed)`) — cross-node works precisely because only one rank lives per node. For large-buffer tests, compute `2 × buffer × ranks-per-node` first.

> Which collective algorithm (ring / tree / ...) the MPI library picks depends on message size and rank count (ring for large messages, usually) — not examined or verified here.

### 3.7 Third program: point-to-point Send / Recv (ping-pong)

AllReduce is a "pre-assembled" collective; underneath it are **point-to-point messages**. This example takes point-to-point apart: 2 nodes, rank 0 sends 1 GiB to rank 1 (outbound), rank 1 verifies and **sends it back** (return), rank 0 verifies again — one round trip (ping-pong):

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/pingpong.c */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>

#define NBYTES (1UL << 30)              /* 1 GiB */
#define NFLOAT (NBYTES / sizeof(float)) /* 2^28 floats */

int main(int argc, char **argv) {
    int rank, bad = 0, bad_remote = 0;
    float *buf = malloc(NBYTES);
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    for (long i = 0; i < NFLOAT; i++) buf[i] = 7.0f;   /* arbitrary agreed value */

    MPI_Barrier(MPI_COMM_WORLD);      /* align the start line */
    double t0 = MPI_Wtime();
    if (rank == 0) {
        MPI_Send(buf, NFLOAT, MPI_FLOAT, 1, 42, MPI_COMM_WORLD);                     /* 0 → 1: send 1 GiB */
        MPI_Recv(buf, NFLOAT, MPI_FLOAT, 1, 43, MPI_COMM_WORLD, MPI_STATUS_IGNORE);  /* receive it back */
        for (long i = 0; i < NFLOAT; i++) if (buf[i] != 7.0f) { bad = 1; break; }     /* verify the return trip */
        MPI_Recv(&bad_remote, 1, MPI_INT, 1, 44, MPI_COMM_WORLD, MPI_STATUS_IGNORE); /* peer's verification */
    } else {
        MPI_Recv(buf, NFLOAT, MPI_FLOAT, 0, 42, MPI_COMM_WORLD, MPI_STATUS_IGNORE);  /* receive 1 GiB */
        for (long i = 0; i < NFLOAT; i++) if (buf[i] != 7.0f) { bad = 1; break; }    /* verify the outbound trip */
        MPI_Send(buf, NFLOAT, MPI_FLOAT, 0, 43, MPI_COMM_WORLD);                    /* send it back unchanged */
        MPI_Send(&bad, 1, MPI_INT, 0, 44, MPI_COMM_WORLD);                           /* report verification */
    }
    double dt = MPI_Wtime() - t0;
    if (rank == 0)
        printf("ping-pong 1GiB x 2 (2 ranks): %.3f s | one-way bandwidth %.2f GB/s | %s\n",
               dt, 2.0 * NBYTES / dt / 1e9, (bad || bad_remote) ? "WRONG" : "checksum OK");
    free(buf);
    MPI_Finalize();
    return 0;
}
```

```bash
mpicc /mnt/rs-nyc2-slurm/hpc/mpi/pingpong.c -o /mnt/rs-nyc2-slurm/hpc/mpi/pingpong
# -np 2 --map-by node: one rank on each of the hostfile's first two nodes — exactly 2 nodes
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 2 --map-by node \
  /mnt/rs-nyc2-slurm/hpc/mpi/pingpong
```

Measured (2026-11-20, two runs agree):

```
ping-pong 1GiB x 2 (2 ranks): 9.585 s | one-way bandwidth 0.22 GB/s | checksum OK
ping-pong 1GiB x 2 (2 ranks): 9.535 s | one-way bandwidth 0.23 GB/s | checksum OK
```

Key points:

- **Message matching**: `MPI_Recv` matches messages by the triple `(source, tag, communicator)` (42 = data outbound, 43 = data return, 44 = verification); both sides must agree on the convention; `MPI_STATUS_IGNORE` means the status (source, actual byte count, ...) is not wanted;
- **Blocking Send on large messages has rendezvous semantics**: the sender does not hand 1 GiB to the MPI library and return — it waits until the receiver posts a matching Recv before the data moves; that is why both sides `MPI_Barrier` first, so the timing means anything (📖 general behavior, not separately verified);
- **Reading the bandwidth**: 2×1 GiB moved round-trip, one-way = `2×NBYTES/dt` ≈ 0.22 GB/s (≈1.8 Gbps), slightly above AllReduce's busbw 0.15 GB/s — single-stream point-to-point is the most direct measure of this network's ceiling, while AllReduce's ring adds multi-hop forwarding on top;
- ⚠️ Beginner trap (hit in practice): `MPI_Send` has **6 parameters** (the last is the communicator `MPI_COMM_WORLD` — don't forget it) and `MPI_Recv` has **7** (plus the status out-parameter) — omit one and the compiler reports `too few arguments`.

### 3.8 What happens after you press Enter

The `mpirun --hostfile ... -np 8 --map-by node .../hello` from 3.5, from Enter to exit, roughly six steps:

1. **Parse and place**: mpirun on hpc-0 reads the hostfile (4 nodes × slots=4 = 16 slots) and starts 8 processes; `--map-by node` decides the layout — round-robin by node: rank 0/4 → hpc-0, 1/5 → hpc-1, 2/6 → hpc-2, 3/7 → hpc-3 (compare the measured output in 3.5);
2. **Spread the daemons**: mpirun issues `ssh root@rs-nyc2-hpc-N orted ...` to every node in the hostfile, starting the ORTE daemon orted there — one per node, carrying the cluster topology (`orte_node_regex`) and mpirun's callback address (`orte_hnp_uri`, pinned to eth1 by `oob_tcp_if_include`) on its command line. The launching node is the exception: mpirun plays that role itself (HNP), no separate orted for local processes. Already-connected orteds may also pull in new nodes (`--tree-spawn`, tree-shaped expansion);
3. **orteds call back**: each node's orted connects back to mpirun over eth1, forming the control tree;
4. **Fork the application**: mpirun issues instructions; each node's orted forks and execs the binary — the path is an NFS absolute path, identical on every machine; application processes talk to their local orted over a **local pipe** (not the network);
5. **MPI_Init**: each process obtains its rank, size and node from the PMIx server (via the MPI library's built-in PMIx client — see the full chain in 5.2), and processes establish data connections through the btl transport (tcp, pinned to eth1 by `btl_tcp_if_include`); `MPI_COMM_WORLD` comes together — what hello's `MPI_Comm_rank` / `MPI_Get_processor_name` read is exactly this;
6. **Output and teardown**: each rank's stdout does not connect to your terminal directly — it flows rank → local orted → mpirun → your terminal (I/O forwarding, which is why remote printf output appears in order at the launch site); after `MPI_Finalize` the processes exit, orted cleans up and exits, and mpirun closes the ssh sessions and returns the exit code.

> ssh only does the one job of **placing orted on the nodes**; everything afterwards — orted↔mpirun, process↔process — is direct TCP over eth1, never ssh again. That is why the firewall and hosts of 3.2 and the eth1 pinning of 3.3 are all non-negotiable.

### 3.9 What is orted

**orted = OpenMPI's per-node daemon** (ORTE = Open Run-Time Environment, OpenMPI 4.x's runtime layer; replaced by PRRTE / prted in OpenMPI 5), mpirun's "local agent" on every node. Creation and lifecycle are step 2 of 3.8: **created dynamically, lives and dies with the job** — pulled up by ssh at launch (or hosted by mpirun itself), exits when the job ends; the only static part is the binary itself (no resident service, no listening port). A mpirun killed mid-flight leaves orphaned orteds — clean them with `pkill -9 orted`.

Duties and boundary:

- **Control plane + I/O**: fork/exec the local application processes and inject rank/size and friends into their environment (`-mca ess env`); collect the local ranks' stdout/stderr back to mpirun (why remote printf reaches your terminal); monitor local processes, report exit codes, relay signals; connect back to mpirun forming the control tree and relay messages;
- **Rank-to-rank data never passes through it**: collectives and point-to-point messages go directly over the btl transport (eth1). orted is the control channel — which is exactly why `oob_tcp_if_include` (mpirun↔orted) and `btl_tcp_if_include` (rank↔rank) are set separately;
- `pgrep -af orted` shows its "identity card": `ess_base_jobid` (job id), `ess_base_vpid` (which daemon), `orte_node_regex` (full node topology), `orte_hnp_uri` (callback address to mpirun);
- Compare with slurmd in chapter 6: that is a **resident systemd service** (enabled at boot, listening on a port), and srun spreads processes without ssh.

### 3.10 The two-layer split: coordination vs communication

The mpirun route covers only the first of the two layers below — do not conflate them:

| Layer | Who | What |
|---|---|---|
| **Launch and coordination** (control plane) | mpirun → orted | fork processes, assign rank/size, inject environment, forward I/O, manage process life and death |
| **MPI communication** (data plane) | the MPI library **inside** each rank process | point-to-point messages (btl/eth1) and the collective algorithms assembled on top (ring, tree, ...) |

- **Collectives are not provided by mpirun/orted**: Allreduce, Bcast and friends are algorithms executed by each rank's own MPI library over rank↔rank channels; mpirun takes no part in the data plane — once the job runs, it only collects output and waits for exit;
- Strictly speaking hello contains **no** collective: `MPI_Comm_rank` / `MPI_Comm_size` / `MPI_Get_processor_name` are local queries that generate no inter-process messages. Its full lifecycle = coordination + I/O forwarding + teardown;
- Every collective measured in this cluster (mpi4py included) uses this **MPI data plane**; GPU communication libraries (RCCL/NCCL etc.) are out of scope.

---

[↑ Back to TOC](#top)

## 4. mpi4py <a id="s4"></a>

mpi4py is the Python binding of the MPI standard, and **its foundation is exactly the OpenMPI installed in chapter 3** — the same `mpirun`, the same hostfile, the same eth1 MCA configuration; it just works. System Python (apt packages, no virtual environment).

### 4.1 Installing packages (all 4 machines)

```bash
for h in $ALL; do ssh -n root@$h 'apt-get update -qq && apt-get install -y python3-mpi4py python3-numpy'; done
```

- ⚠️ Measured pitfall: `python3-mpi4py` only **Recommends** `python3-numpy` and does not pull it in; installing only the former makes `import numpy` fail with `No module named 'numpy'` — install both together;
- Import as `from mpi4py import MPI` (plain `import mpi4py` does not bring out the `MPI` submodule);
- Measured versions (identical on all 4): mpi4py **3.1.5**, numpy **1.26.4**, OpenMPI **4.1.6** (bound to the same apt OpenMPI).

### 4.2 ping-pong (compared with the C version)

`/mnt/rs-nyc2-slurm/hpc/mpi/pingpong.py`, line-for-line equivalent of `pingpong.c` from 3.7:

```python
#!/usr/bin/env python3
"""mpi4py ping-pong: equivalent to pingpong.c, 1 rank per node on 2 nodes, 1 GiB round trip"""
import numpy as np
from mpi4py import MPI

NBYTES = 1 << 30                       # 1 GiB
NFLOAT = NBYTES // 4                   # 2^28 float32

comm = MPI.COMM_WORLD
rank = comm.Get_rank()

buf = np.full(NFLOAT, 7.0, dtype=np.float32)   # arbitrary agreed value

comm.Barrier()                          # align the start line
t0 = MPI.Wtime()
if rank == 0:
    comm.Send(buf, dest=1, tag=42)                      # 0 → 1: send 1 GiB (capital Send: raw buffer move)
    comm.Recv(buf, source=1, tag=43)                    # receive it back
    bad = bool(np.any(buf != 7.0))                      # verify the return trip
    bad_remote = comm.recv(source=1, tag=44)            # peer's verification (lowercase recv: pickled)
elif rank == 1:
    comm.Recv(buf, source=0, tag=42)                    # receive 1 GiB
    bad = bool(np.any(buf != 7.0))                      # verify the outbound trip
    comm.Send(buf, dest=0, tag=43)                      # send it back unchanged
    comm.send(bad, dest=0, tag=44)                      # report verification (lowercase send: a Python object)
dt = MPI.Wtime() - t0
if rank == 0:
    bw = 2 * NBYTES / dt / 1e9
    print(f"ping-pong 1GiB x 2 (2 ranks): {dt:.3f} s | one-way bandwidth {bw:.2f} GB/s | "
          + ("checksum OK" if not (bad or bad_remote) else "WRONG"))
```

```bash
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 2 --map-by node \
  python3 /mnt/rs-nyc2-slurm/hpc/mpi/pingpong.py
```

Measured (2026-11-20, two runs agree):

```
ping-pong 1GiB x 2 (2 ranks): 9.069 s | one-way bandwidth 0.24 GB/s | checksum OK
ping-pong 1GiB x 2 (2 ranks): 9.066 s | one-way bandwidth 0.24 GB/s | checksum OK
```

Key points:

- **Upper/lowercase are two APIs**: `comm.Send/Recv` (capitalized) use the buffer protocol — numpy's bytes go straight into MPI, **zero serialization**; big data must use this set. `comm.send/recv` (lowercase) pickle arbitrary Python objects — convenient but slow, only fit for small control messages (the tag-44 verification flag in the example). Using the lowercase version on a large message would pickle the whole 1 GiB;
- **Performance is in the same league as C**: 0.24 GB/s vs the C version's 0.22 — with a single large message, Python's interpreter overhead amortizes away; the bottleneck remains the network;
- Everything else maps one-to-one to the C version: `(source, tag, comm)` matching, barrier alignment, `MPI.Wtime()` timing.

---

[↑ Back to TOC](#top)

## 5. PMIx <a id="s5"></a>

### 5.1 Concepts: the wire-up problem, and what PMIx is

**The wire-up problem.** In 3.5's hello, every process can say which rank it is and how many there are — but think about where that information comes from: the processes were spread over 4 machines by ssh; who tells each process "you are number 2 of 8, and where the others are"? That is **wire-up**: distributing rank, size and peer information at launch so the processes can find each other. Wire-up further includes exchanging peer addresses (how rank-to-rank btl channels connect — step 5 of 3.8).

**Why PMIx is needed.** First separate two things: mpirun/orted do **process management** (spread processes, bind cores, watch life and death, report exit codes), not **resource management**. `-np` is just a process count; the hostfile's `slots` is indeed resource information, but in mpirun's hands it is only **placement arithmetic**: `--map-by` fills slots, and `-np` beyond the total slots is rejected (except with `--oversubscribe`). It is a hand-written capacity description — it does not check reality (slots=8 on a 4-vCPU machine goes unnoticed), keeps no books (another mpirun occupying those slots is invisible to this one), enforces nothing (no cgroups; oversubscription ends with the OOM killer); a dead node does not migrate jobs either. **The hallmark of resource management is not whether resource numbers appear in a config, but whether a single, bookkeeping, enforcing allocator exists** — that is exactly where the RM sits. This cluster paid every price of having no RM:

- processes spread via ssh — passwordless keys, known_hosts, firewall allowances, callback addresses (the root of chapter 3's three prerequisites is this one), **a job needs the cluster's login credentials just to run**;
- no arbitration — two mpiruns know nothing of each other; no accounting, no limits, no queueing; `-np 4` OOMs the 8 GB node outright (measured in 3.6), and without cgroup isolation the OOM killer is the only referee;
- every MPI ships its own private launcher (OpenMPI's ORTE, MPICH's Hydra, ...), and every RM must adapt to each — N×M glue; PMIx standardizes "get your rank, exchange wire-up info" into **N+M** — an RM implements the server once, and every PMIx-speaking library plugs in;
- ORTE is a private implementation with an incomplete standard key set (measured in 5.4: `PMIX_JOB_SIZE` missing), and OpenMPI 5 already replaced it with PRRTE.

PMIx itself only solves the "integration standard" piece — but it is the critical piece: the division of labor **RM (Slurm) as server, MPI library as client** becomes possible, and the RM's four duties — allocation, arbitration, isolation (cgroup limits), job lifecycle — finally have an owner.

**PMIx** (Process Management Interface for Exascale) is the standard API + reference implementation that does this, wiring three parties together:

| Role | Who | Does what |
|---|---|---|
| **client** | the communication library inside a process (MPI library, mpi4py, or any program itself) | call `PMIx_Init` to reach the server, query / store keys |
| **server** | the launcher / resource manager (this chapter: orted; next chapter: Slurm's `mpi_pmix` plugin) | inject contact info at process placement (environment variables), host the key-value store, coordinate Fence |
| **tool** | debuggers, monitors, etc. | third-party observation / control of jobs |

PMIx itself is just a **standard + reference implementation (the libpmix library)** and "runs" nothing; a living environment is assembled from two integrations: the **server side** (whatever spreads the processes) and the **client side** (the PMIx-speaking library inside processes). Two precisions: the server need not be a full RM — anything that can spread processes qualifies, and orted is the counterexample (a launcher with zero RM duties that nevertheless serves as a PMIx server, just with an incomplete key set — see 5.4); the client is not limited to MPI libraries — any program can call `PMIx_Init` directly (5.3's pmix_hello links no MPI). This is what N+M means in practice: every launcher writes its server integration **once**, every library writes its client integration **once**, and everything interoperates.

Core primitives (in the exact order of 5.3's experiment code):

- `PMIx_Init` — connect to the local server, get your namespace (job) and rank;
- `PMIx_Get` on standard keys — ask the server for `PMIX_JOB_SIZE` (job process count), `PMIX_HOSTNAME` (local hostname), etc.; **the user passes none of these — the server knows them when it places processes**;
- `PMIx_Put` + `PMIx_Commit` — write your own key-values into the job-level KVS (key-value store, addressed by namespace + rank);
- `PMIx_Fence` — barrier + data exchange: everyone arrives, committed data becomes mutually visible;
- `PMIx_Get` on peer keys — read what other ranks committed;
- `PMIx_Finalize` — leave.

Two boundaries, do not conflate:

- **PMIx is the control plane's launch wiring, not a data channel**: it moves small key-values (ranks, addresses, environment); the bulk data of collectives still flows through the MPI data plane of 3.10;
- **PMIx ≠ PMPI** (the latter is MPI's profiling interface) ≠ PMI/PMI2 (two older standards; `--mpi=pmi2` in the Slurm world is the old interface — PMIx is their successor).

Version rule in one sentence: **a client must not be newer than its server** (here both are 5.0.1, so the question is moot). OpenMPI 5.x swapped the runtime to PRRTE + standalone PMIx — a different structure; this document covers the 4.1.x ORTE layout.

### 5.2 Observations: where PMIx already hides in this cluster

**1. OpenMPI already links the system libpmix**. Ubuntu's OMPI build carries `--with-pmix=/usr/lib/x86_64-linux-gnu/pmix2` — it uses the **external system library**, loaded via the `ext3x` component (`ompi_info` shows `MCA pmix: flux / isolated / ext3x`; `libpmix2t64` arrives automatically as a dependency of `openmpi-bin`). And ORTE embeds a PMIx **server** of its own (the source tree contains `orte/orted/pmix/`).

**orted's PMIx capability is a "good-enough" partial implementation**; measured support: environment injection (`PMIX_RANK` / `PMIX_NAMESPACE` / `PMIX_SERVER_URI*`), client connection (Init), standard-key queries (`UNIV_SIZE` / `HOSTNAME`), `Put`/`Commit`/`Fence`, full KVS `Get` ring (5.3) — OMPI's own MPI clients only need "get rank + exchange btl addresses", which suffices; but the **standard key set is incomplete** (`PMIX_JOB_SIZE` and friends return NOT_FOUND — see 5.4). One piece of evidence: orted's command line carries `-mca pmix "^s1,s2,cray,isolated"` — an exclusion list in which s1/s2 are the **PMI1/PMI2 compatibility components** (the old wiring standards) and cray adapts to Cray systems. ORTE's pmix framework carries adapter components for **both generations of wiring standards** and picks per environment: it is a "minimal wiring toolbox for launchers", not a complete PMIx implementation.

**2. Versions** (checked 2026-11-20):

```
$ dpkg-query -W libpmix2t64        # system library
5.0.1-4.1build1
$ pmix_info | head -4               # a libpmix-bin tool
                 Package: PMIx username@hostname Distribution
                    PMIX: 5.0.1a1
           PMIX Standard: 4.2
```

**3. The PMIx environment variables mpirun injects into every application process** (`mpirun -np 2 env | grep ^PMI`, measured):

```
PMIX_SERVER_URI2=1061093376.0;tcp4://127.0.0.1:47549   # the server's contact address
PMIX_SERVER_URI21=...  PMIX_SERVER_URI3=...  PMIX_SERVER_URI31=...  PMIX_SERVER_URI4=...
PMIX_NAMESPACE=1061093377                              # the job's namespace
PMIX_RANK=0                                             # this process's rank (differs per process)
PMIX_VERSION=5.0.1a1
PMIX_GDS_MODULE=shmem,hash                             # data storage (shared memory + hash)
PMIX_HOSTNAME / PMIX_SECURITY_MODE / PMIX_SYSTEM_TMPDIR ...
```

Two notes:

- the server broadcasts URIs for **v2.1 / v3 / v4 protocol versions at once** (`URI2/21/3/31/4/41`) — so that clients of different versions can connect;
- these environment variables are the **identity injection channel**, a two-step mechanism: **injection (before fork)** — orted / mpirun write identity into the application environment (`PMIX_RANK`, `PMIX_NAMESPACE`, `PMIX_SERVER_URI*`; MPI programs additionally see the old-style OMPI variables `OMPI_COMM_WORLD_RANK`, `OMPI_MCA_orte_*` — OMPI 4.1 sits in the "ORTE-private → PMIx" transition); **read (inside the process)** — a native PMIx client (5.3's pmix_hello) calls `PMIx_Init` itself, with rank coming first-hand from the environment and richer information (`UNIV_SIZE`, `HOSTNAME`, peer KVS) queried over the PMIx protocol; MPI programs have the **MPI library do it inside `MPI_Init`** (OMPI does the same via its ext3x component) and hand the results to the application as `MPI_Comm_rank`. The full call chain of an MPI program — precisely speaking, the client is the **MPI library**, with mpi4py merely the trigger (a pure binding layer, no runtime of its own):

  ```
  python3 → mpi4py → first touch of MPI.COMM_WORLD triggers MPI_Init (libmpi, OpenMPI)
          → OPAL runtime → pmix framework picks the ext3x component → PMIx_Init → local server (orted/HNP)
  ```

  Every step has evidence: verbose shows `PMIx_client put` / `fencenb` during `MPI_Init`, and the connection follows `PMIX_SERVER_URI` (127.0.0.1). Consequently the program in 5.5 has **two PMIx client contexts** in one process — the pyclient (explicit) and the MPI library's (implicit at `MPI_Init`) — sharing one libpmix and one server, with init being reference-counted so they do not conflict. Note: **"MPI_Init acting as a PMIx client" is OMPI's implementation choice, not an MPI-standard requirement** (OMPI 4.x via ORTE/ext3x; OMPI 5 still goes through PMIx after switching to PRRTE; the MPICH family takes its own path).

```bash
for h in $ALL; do ssh -n root@$h 'apt-get install -y libpmix-dev libpmix-bin >/dev/null'; done   # headers + tools like pmix_info/pps
```

---

[↑ Back to TOC](#top)

### 5.3 Experiment: a native PMIx program (no MPI)

Write a program that **only calls the PMIx API**: Init → Get standard keys → Put/Commit → Fence → fetch the next rank's data. It links no MPI and exists purely to verify the mechanism:

```c
/* /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello.c */
#include <pmix.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* A native PMIx program: no MPI, straight to the PMIx API for identity and data exchange.
   Process count prefers the standard key PMIX_JOB_SIZE; the ORTE server does not provide it
   (measured, 5.4), so fall back to argv[1]. Re-run the same binary under Slurm later to see
   whether the standard key becomes available (A/B). */
int main(int argc, char **argv) {
    pmix_proc_t myproc, peer;
    pmix_value_t value, *val = NULL;
    pmix_status_t rc;
    char msg[160];
    const char *src = "";
    int npeers = 0;

    rc = PMIx_Init(&myproc, NULL, 0);               /* connect to this node's PMIx server */
    if (rc != PMIX_SUCCESS) {
        fprintf(stderr, "PMIx_Init failed: %s\n", PMIx_Error_string(rc));
        return 1;
    }

    if (PMIx_Get(&myproc, PMIX_JOB_SIZE, NULL, 0, &val) == PMIX_SUCCESS) {
        npeers = val->data.uint32; PMIX_VALUE_RELEASE(val); src = "PMIX_JOB_SIZE";
    } else if (argc > 1) {
        npeers = atoi(argv[1]); src = "argv[1]";
    }
    if (npeers <= 0) { fprintf(stderr, "no process count; usage: %s <nprocs>\n", argv[0]); return 1; }

    rc = PMIx_Get(&myproc, PMIX_HOSTNAME, NULL, 0, &val);
    if (rc == PMIX_SUCCESS) {
        snprintf(msg, sizeof(msg), "hello from rank %d on %s", myproc.rank, val->data.string);
        PMIX_VALUE_RELEASE(val);
    } else {
        snprintf(msg, sizeof(msg), "hello from rank %d", myproc.rank);
    }
    printf("%s (job size %d from %s)\n", msg, npeers, src);

    /* Put own data → Commit → Fence (all-hands barrier + data exchange) */
    value.type = PMIX_STRING;
    value.data.string = msg;
    PMIx_Put(PMIX_GLOBAL, "greeting", &value);      /* write into the job-level KVS */
    PMIx_Commit();
    rc = PMIx_Fence(NULL, 0, NULL, 0);
    if (rc != PMIX_SUCCESS) {
        fprintf(stderr, "rank %d fence failed: %s\n", myproc.rank, PMIx_Error_string(rc));
        return 1;
    }

    /* fetch the "next rank's" greeting, forming a ring */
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

Compilation note: Debian parks libpmix in a versioned directory, so the **headers are not on the standard path** (measured pitfall: plain `#include <pmix.h>` reports `No such file or directory`):

```bash
gcc -I/usr/lib/x86_64-linux-gnu/pmix2/include \
    /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello.c -o /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello -lpmix
```

Three ways to run it (measured 2026-11-20):

```bash
# 1) run standalone, outside mpirun: no server, expected failure — a PMIx client needs a server
$ /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello
PMIx_Init failed: PMIX_ERR_UNREACH

# 2) 2 processes on one node (process count via argv, reason in 5.4)
$ mpirun --allow-run-as-root -np 2 /mnt/rs-nyc2-slurm/hpc/mpi/pmix_hello 2
hello from rank 0 on rs-nyc2-hpc-0 (job size 2 from argv[1])
hello from rank 1 on rs-nyc2-hpc-0 (job size 2 from argv[1])
rank 0 got: hello from rank 1 on rs-nyc2-hpc-0
rank 1 got: hello from rank 0 on rs-nyc2-hpc-0

# 3) 4 processes across nodes (one per node), ring 0→1→2→3→0 fully successful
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

**Everything works as expected**: `PMIx_Init` reaches the server and gets namespace/rank; the `PMIX_HOSTNAME` Get succeeds — **rank distribution itself is PMIx at work**, and the rank/size that 3.5's hello obtains stands on exactly these calls; Put/Commit/Fence behave, and the Gets around the ring all succeed — ORTE's server provides the **full KVS ring semantics to third-party native clients** (the process-count lookup has a key-semantics trap, see 5.4).

This experiment's server / client correspondence:

| Role | Who |
|---|---|
| **client** | every pmix_hello process — links the system libpmix, calls `PMIx_Init` itself, no MPI library involved |
| **server (launching node)** | mpirun itself (HNP) — no separate orted for local processes; it is the listener behind `PMIX_SERVER_URI4=...tcp4://127.0.0.1:47549` |
| **server (remote nodes)** | the orted "pulled up by ssh at job start" from step 2 of 3.8 |

Note that `PMIX_SERVER_URI` is a **loopback address**: each server serves only the processes on its own node, and clients always connect to localhost; cross-node KVS aggregation (Fence) happens between servers over the oob (eth1). When the Slurm chapters re-run this same binary: **the client stays unchanged, the server becomes the `mpi_pmix` plugin** — a ready-made A/B comparison.

### 5.4 Boundary: ORTE's key set

Two measured facts (probe `/mnt/rs-nyc2-slurm/hpc/mpi/pmix_keys.c`, source below):

```
$ mpirun --allow-run-as-root -np 2 /mnt/rs-nyc2-slurm/hpc/mpi/pmix_keys
pmix.job.size      -> PMIX_ERR_NOT_FOUND
pmix.univ.size     = 4                    # ← -np 2 on one node, yet 4 = the node's slot count
pmix.local.size    -> PMIX_ERR_NOT_FOUND
pmix.max.size      -> PMIX_ERR_NOT_FOUND
pmix.job.napps     -> PMIX_ERR_NOT_FOUND
pmix.lpeers        -> PMIX_ERR_NOT_FOUND

$ mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 4 --map-by node \
    /mnt/rs-nyc2-slurm/hpc/mpi/pmix_keys
pmix.univ.size     = 16                   # 4 nodes × 4 slots
```

- **`PMIX_UNIV_SIZE` = the total number of allocated slots** (4 on one node, 16 across 4) — not this job's process count; do not use it as one;
- **ORTE does not provide `PMIX_JOB_SIZE`** (the standard key for process count): OMPI's own processes get the count from the ORTE-private environment variable `OMPI_MCA_orte_ess_num_procs` (5.2), bypassing PMIx. Hence 5.3's program falls back to `argv[1]` with `PMIX_JOB_SIZE` tried first.

Beyond these, ORTE's Put/Commit/Fence/Get ring for third-party clients works fully (5.3).

> Where this leads: the Slurm chapters re-run pmix_hello and pmix_keys with `srun --mpi=pmix` — the server becomes the `mpi_pmix` plugin (linked against the system libpmix, also 5.0.1) — to see whether it provides `PMIX_JOB_SIZE`; if it does, the same binary's output flips from `from argv[1]` to `from PMIX_JOB_SIZE` automatically. This is also PMIx's day job: **the RM (Slurm) as server, MPI programs as clients**, replacing the entire ORTE machinery of ssh-spread processes + environment-variable wiring.

pmix_keys.c (probe source):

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

Side note: `libpmix-bin` ships ready-made observation tools (`pmix_info` / `pps` / `plookup`); the Python binding appears in 5.5.

### 5.5 Python implementation: PMIx distributes parameters, MPI executes the ping-pong

Make MPI **actually consume** PMIx data — application-level bridging: the ping-pong parameters (buffer size, rounds) are known only to rank 0 and are distributed **through the PMIx KVS, not `MPI_Bcast`** (Put/Commit/Fence/Get); every rank fetches them and runs the MPI ping-pong accordingly. This is exactly the shape of RM-distributed control information — how srun's allocation results reach processes in the Slurm chapters.

Packages (⚠️ measured pitfall: Debian installs python3-pmix into an egg directory but **never adds it to sys.path**, so plain `import pmix` reports ModuleNotFoundError — fix with a `.pth`):

```bash
for h in $ALL; do ssh -n root@$h 'apt-get install -y python3-pmix
  EGG=$(ls -d /usr/lib/python3/dist-packages/pypmix-*.egg | head -1)
  grep -qF "$EGG" /usr/lib/python3/dist-packages/pypmix.pth 2>/dev/null || echo "$EGG" > /usr/lib/python3/dist-packages/pypmix.pth'; done
```

pypmix API cheat sheet (class `PMIxClient`, measured): `init([])` returns `(rc, {'nspace','rank'})`; `get(proc, key, [])` returns `(rc, {'value','val_type'})`; `put(PMIX_GLOBAL, key, {'value','val_type'})`; `commit()` takes no arguments; `fence([], [])`. Key constants are **bytes**, and note `PMIX_HOSTNAME = b'pmix.hname'` — not the intuitive `pmix.hostname`.

`/mnt/rs-nyc2-slurm/hpc/mpi/pingpong_pmix.py`:

```python
#!/usr/bin/env python3
"""PMIx control plane driving the MPI data plane: 1 rank per node on 2 nodes.

The ping-pong parameters (buffer size, rounds) are known only to rank 0 and are
distributed via the PMIx KVS (Put/Commit/Fence/Get, no MPI_Bcast); every rank
fetches them and runs the MPI ping-pong accordingly.

The MPI library never reads the application's KVS (during MPI_Init it only
exchanges its own btl endpoints), so "making MPI use PMIx results" is done by
the program: values from Get are fed directly into subsequent MPI calls —
three bridge points, marked [BRIDGE] in the code.
"""
import numpy as np
import pmix
from mpi4py import MPI

# ---------- control plane: PMIx distributes parameters ----------
pyclient = pmix.PMIxClient()
rc, proc = pyclient.init([])
assert rc == 0, pyclient.error_string(rc)

if proc["rank"] == 0:                                   # only rank 0 knows the parameters
    rc = pyclient.put(pmix.PMIX_GLOBAL, "pingpong.nbytes",
                      {"value": 1 << 30, "val_type": pmix.PMIX_UINT32})
    assert rc == 0, pyclient.error_string(rc)
    rc = pyclient.put(pmix.PMIX_GLOBAL, "pingpong.rounds",
                      {"value": 2, "val_type": pmix.PMIX_UINT32})
    assert rc == 0, pyclient.error_string(rc)
rc = pyclient.commit()
assert rc == 0, pyclient.error_string(rc)
rc = pyclient.fence([], [])                             # all-hands barrier + KVS exchange
assert rc == 0, pyclient.error_string(rc)

# ⚠️ Put data is filed under the caller's (rank 0's) name — you must ask as rank 0;
#    asking under your own rank yields PMIX_ERR_TIMEOUT (see key points below)
cfgsrc = {"nspace": proc["nspace"], "rank": 0}
rc, v = pyclient.get(cfgsrc, "pingpong.nbytes", [])    # every rank fetches the parameters
assert rc == 0, pyclient.error_string(rc)
NBYTES = v["value"]                                     # PMIx results enter program variables
rc, v = pyclient.get(cfgsrc, "pingpong.rounds", [])
assert rc == 0, pyclient.error_string(rc)
ROUNDS = v["value"]                                     # same
print(f"rank {proc['rank']}: config from PMIx KVS: nbytes={NBYTES}, rounds={ROUNDS}")

# ---------- data plane: MPI ping-pong (driven by PMIx-distributed parameters) ----------
comm = MPI.COMM_WORLD
rank = comm.Get_rank()

buf = np.full(NBYTES // 4, 7.0, dtype=np.float32)  # [BRIDGE 1] the PMIx-fetched NBYTES decides
                                                  #   how much data MPI moves (no MPI_Bcast)

bad = False
t_total = 0.0
for r in range(ROUNDS):                           # [BRIDGE 2] the PMIx-fetched ROUNDS decides the count
    comm.Barrier()
    t0 = MPI.Wtime()
    if rank == 0:
        comm.Send(buf, dest=1, tag=42)           # [BRIDGE 3] this MPI message's length = len(buf),
        comm.Recv(buf, source=1, tag=43)         #   whose origin is pingpong.nbytes in the PMIx KVS
        bad |= bool(np.any(buf != 7.0))
        bad_remote = comm.recv(source=1, tag=44)
    elif rank == 1:
        comm.Recv(buf, source=0, tag=42)
        bad |= bool(np.any(buf != 7.0))
        comm.Send(buf, dest=0, tag=43)
        comm.send(bad, dest=0, tag=44)
    t_total += MPI.Wtime() - t0

if rank == 0:
    bw = 2 * NBYTES * ROUNDS / t_total / 1e9       # the bandwidth math also uses the two PMIx-sourced parameters
    print(f"MPI ping-pong {NBYTES/2**30:.0f}GiB x {ROUNDS} rounds: {t_total:.3f} s | "
          f"one-way bandwidth {bw:.2f} GB/s | " + ("checksum OK" if not (bad or bad_remote) else "WRONG"))

pyclient.finalize([])
```

```bash
mpirun --hostfile /mnt/rs-nyc2-slurm/hpc/hostfile --allow-run-as-root -np 2 --map-by node \
  python3 /mnt/rs-nyc2-slurm/hpc/mpi/pingpong_pmix.py
```

Measured (2026-11-20):

```
rank 0: config from PMIx KVS: nbytes=1073741824, rounds=2
rank 1: config from PMIx KVS: nbytes=1073741824, rounds=2
MPI ping-pong 1GiB x 2 rounds: 18.813 s | one-way bandwidth 0.23 GB/s | checksum OK
```

Key points:

- **The MPI library never reads the application's KVS; the application does the bridging.** The KVS is public — one store per job, holding keys Put by both the application and the MPI library — but **what gets read is each client's own business**: during `MPI_Init` the MPI library uses its own PMIx client to get its rank and exchange btl endpoints (evidence: `mpirun --mca pmix_base_verbose 20` on a pure mpi4py program shows `PMIx_client put` / `fencenb`, with none of our code involved); it recognizes only the keys OMPI agrees on internally and neither enumerates nor consumes the application's `pingpong.nbytes`. The root cause sits at the standards level: **the MPI standard does not know PMIx exists** — PMIx is wiring inside the library implementation. Hence there is exactly one channel for application data to influence MPI: the program Gets it out as ordinary variables and passes it into MPI calls (the three [BRIDGE] points in the code);
- ⚠️ **Put data is filed under the caller's rank** (PMIx KVS semantics): the `pingpong.nbytes` Put by rank 0 lives under rank 0, and other ranks must `get({"nspace":..., "rank": 0}, key, ...)` — measured, asking under **your own** rank for a key someone else Put yields `PMIX_ERR_TIMEOUT` (not NOT_FOUND);
- **Two layers coexist in one process**: the Python binding and the MPI library are both PMIx clients sharing one libpmix (5.0.1) — init/finalize are reference-counted inside the library, so two inits do not conflict; order: PMIx part first, then touch `MPI.COMM_WORLD` (mpi4py initializes lazily), `pyclient.finalize` last;
- **The data-plane result matches the pure-mpi4py version** (0.23 GB/s) — distributing parameters via PMIx does not change the MPI communication path itself.

---

[↑ Back to TOC](#top)

## 6. Slurm <a id="s6"></a>

Slurm is the **RM** this cluster was missing: resource management (allocation, arbitration, cgroup isolation, job lifecycle) plus a part-time PMIx server (the `mpi_pmix` plugin — the payoff of the division-of-labor table in 5.1). hpc-0 is the head (slurmctld + slurmdbd + MariaDB, runs no jobs); hpc-1/2/3 are compute (slurmd). Single-user (root) stage — no ordinary users yet. Measured versions: **Slurm 23.11.4**, MUNGE 0.5.15, MariaDB 10.11, Docker 29.1.3. `/etc/hosts` reuses the hostname mapping from 3.2, so Slurm works out of the box. This chapter is build only; usage-side experiments are chapter 7.

### 6.1 Packages and time sync (all 4 machines)

```bash
for h in $ALL; do ssh -n root@$h 'apt-get update -qq && apt-get install -y chrony munge slurm-client
  systemctl disable --now systemd-timesyncd && systemctl enable --now chrony'; done
ssh -n root@$HEAD 'apt-get install -y slurmctld slurmdbd mariadb-server'
for h in $COMPUTE; do ssh -n root@$h 'apt-get install -y slurmd docker.io python3-pip'; done
```

- **slurm-client on all 4 machines**: every node can run `sinfo` / `squeue` / `sacct`;
- **chrony first — time sync is mandatory**: MUNGE tickets live 300 seconds; a few seconds of clock drift breaks authentication; stop `systemd-timesyncd` first so two NTP clients don't fight;
- docker.io goes on compute only (the head runs no jobs); PyTorch is not in noble's apt archive — the CPU build comes from pip (6.5).

### 6.2 MUNGE key (identical across nodes)

Every node must carry the same `/etc/munge/munge.key`. The head generates one at first start; distribution is relayed through nuc as a pipe (the key never lands on nuc's disk):

```bash
ssh -n root@$HEAD 'systemctl enable --now munge'      # first start generates the key
for h in $COMPUTE; do
  ssh -n root@$HEAD 'cat /etc/munge/munge.key' | ssh root@$h '
    cat > /etc/munge/munge.key
    chown munge:munge /etc/munge/munge.key && chmod 400 /etc/munge/munge.key   # wrong owner/mode and munge refuses to start
    systemctl enable munge >/dev/null && systemctl restart munge'            # restart to load the new key
done

# verification must be cross-node (head signs, each node verifies) — local munge|unmunge cannot detect mismatched keys
for h in $COMPUTE; do printf "%s: " $h; ssh -n root@$HEAD 'munge -n' | ssh root@$h 'unmunge | grep STATUS'; done
```

Measured: all 3 compute nodes report `STATUS: Success (0)`.

### 6.3 Configuration

23.11 uses the classic layout: **every machine needs slurm.conf** (both slurmctld and slurmd read the local file), identical on all 4. Write it on the head and distribute:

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
ReturnToService=2                       # nodes auto-return to idle after recovery
SchedulerType=sched/backfill
SelectType=select/cons_tres
SelectTypeParameters=CR_Core_Memory     # allocate by core+memory, prevent memory oversubscription
DefMemPerCPU=1800                       # default memory per core when --mem is omitted (7500/4)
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

Notes: renaming `ClusterName` later means deleting state files and leaves stale records in the accounting DB — pick it right the first time; `RealMemory=7500` (actual 7941 MiB — leave headroom, an oversized value makes the cgroup kill jobs); **NodeName must be an explicit hostname** (bracketed hostlists make slurmd fatal); the head is not in any partition and runs no jobs.

`cgroup.conf` (all 4 machines, cgroup v2 — `/sys/fs/cgroup` on these hosts is cgroup2fs):

```
CgroupPlugin=cgroup/v2
ConstrainCores=yes        # jobs get their bound cores exclusively
ConstrainRAMSpace=yes     # exceeding the requested memory kills only the job itself
```

`slurmdbd.conf` (**head only**, owner slurm:slurm, mode 600 — otherwise slurmdbd refuses to start; test password):

```
DbdPort=6819                          # must match AccountingStoragePort in slurm.conf
AuthType=auth/munge
StorageType=accounting_storage/mysql
StorageHost=localhost                 # MariaDB is reached only by the local slurmdbd, never exposed to the VPC
StorageUser=slurm
StoragePass=hpc2026
StorageLoc=slurm_acct_db
SlurmUser=slurm
```

Create the database (idempotent; names/credentials must match slurmdbd.conf):

```bash
ssh -n root@$HEAD 'systemctl enable --now mariadb && mysql <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS "slurm"@"localhost" IDENTIFIED BY "hpc2026";
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO "slurm"@"localhost";
FLUSH PRIVILEGES;
SQL
mkdir -p /var/lib/slurm/slurmdbd && chown slurm:slurm /var/lib/slurm/slurmdbd'
```

### 6.4 Starting and verification

```bash
# head: dbd before ctld (with accounting enabled, slurmctld connects to slurmdbd)
ssh -n root@$HEAD 'systemctl enable --now slurmdbd && systemctl enable --now slurmctld'
for h in $COMPUTE; do ssh -n root@$h 'systemctl enable --now slurmd'; done
```

Measured (2026-11-20):

```
$ sinfo
PARTITION AVAIL  TIMELIMIT  NODES  STATE NODELIST
cpu*         up 1-00:00:00      3   idle rs-nyc2-hpc-[1-3]

$ srun -N3 --ntasks=3 hostname | sort
rs-nyc2-hpc-1
rs-nyc2-hpc-2
rs-nyc2-hpc-3
```

The accounting DB works: `sacct -X -o JobID,JobName,Partition,NNodes,State,Elapsed` returns state and duration for every job (including the CANCELLED / FAILED records from testing).

While at it, meet the **pair of daemons** on the compute nodes:

- **slurmd**: the resident service (systemd-enabled at boot, listening on 6818, registering local resources with slurmctld) — Slurm's "tentacle" on each machine, but it **never runs user tasks itself**;
- **slurmstepd**: the process slurmd **forks dynamically for each job step**, named `slurmstepd: [job.step]`, dying with the step. It handles the task's daily business: fork/exec tasks and inject the `SLURM_*` environment (50 of them, measured in 7.1), enforce cgroup limits (the core pinning in 6.5, the memory-limit kill in 7.4), and forward I/O (srun output, sbatch `-o` files — the output-path trap in 7.3 is its doing). It is Slurm's orted (3.9). The biggest difference is how they are pulled up — **orted is "ssh-spread"**: mpirun, on the head, opens one ssh session per target node and executes `ssh root@<node> orted ...` there (hence mpirun needs passwordless SSH, known_hosts, and port 22 in the firewall — the common root of chapter 3's prerequisites; **a job's launch credentials are the cluster's login credentials**, the head's private key must open every node); **slurmstepd is forked locally**: slurmd resides on every node, receives the slurmctld's instructions over 6817/6818 and forks directly — **starting a job needs no login credentials at all**. The keys stay inside the RM; that is 5.1's "credentials stay with the RM" made concrete.

### 6.5 Docker and PyTorch CPU

**Docker** (compute only; root jobs use docker.sock directly — no permission issues at the single-user stage):

```
$ srun -N1 --ntasks=1 docker run --rm hello-world    # launching a container inside a job succeeds (exit 0)
```

**PyTorch CPU**: not in noble's apt archive, so pip with the official CPU index (system Python, no virtualenv, same interpreter as mpi4py). ⚠️ Measured pitfall: pip cannot uninstall Debian's `typing_extensions` (`Cannot uninstall ... RECORD file not found`) — first install a newer one with `--ignore-installed` (it lands in /usr/local and shadows the system copy), then install torch; apt's numpy 1.26.4 already satisfies the dependency and is left alone:

```bash
for h in $COMPUTE; do ssh -n root@$h '
  pip3 install --break-system-packages --ignore-installed --upgrade typing_extensions >/dev/null
  pip3 install --break-system-packages --index-url https://download.pytorch.org/whl/cpu torch numpy'; done
```

Measured version: **torch 2.15.0+cpu** (identical on all 3, `cuda: False`). Verification (2026-11-20, inside srun):

```
$ srun -N1 --ntasks=1 python3 /mnt/rs-nyc2-slurm/hpc/torch_test.py   # 2000×2000 matmul
torch 2.15.0+cpu | matmul 2000x2000: 0.23s | sum=104829.0

$ srun -N3 --ntasks=3 --mpi=pmix python3 -c "..."    # torch + mpi4py in one job
rank 0: torch 2.15.0+cpu, threads 1
rank 1: torch 2.15.0+cpu, threads 1
rank 2: torch 2.15.0+cpu, threads 1
```

Note `threads 1`: each task gets 1 CPU by default, and affinity/cgroups make torch see only its own cores — **resource isolation at work** (use `--cpus-per-task=4` to fill a node, and torch will see 4 threads).

---

[↑ Back to TOC](#top)

<!-- CONTINUE-7 -->
