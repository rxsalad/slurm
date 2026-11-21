# Master Concepts: All Key Knowledge for Self-built Slurm/GPU Clusters <a id="top"></a>

> **Positioning**: the synthesis of all cluster documents in this repo (basic-hpc / medium-heterogeneous / advanced-roce) and all `*-concepts.md` files. Read this one first — each point is a short paragraph stating the conclusion; jump to the deep documents for full derivations, commands, and measured data (every point cites its source).
>
> **Evidence conventions**: ✅ measured on a real cluster (source in parentheses); 📖 general behavior / official docs; ⚠️ known pitfall.

<!-- toc:start -->
**Contents**

- [0. Knowledge map (which document for which topic)](#s0)
- [1. Cluster architecture and Slurm components](#s1)
- [2. The resource-management model: "select-restrict-bind" and the four resource kinds](#s2)
- [3. GRES and GPU management](#s3)
- [4. cgroup: turning allocations into kernel enforcement](#s4)
- [5. NUMA affinity: aligning the four links](#s5)
- [6. The job-launch spectrum (AI/ML)](#s6)
- [7. PMIx and MPI](#s7)
- [8. Networking and RDMA](#s8)
- [9. Shared storage](#s9)
- [10. Containers](#s10)
- [11. Master pitfall index (cross-document)](#s11)
- [12. Future experiment recommendations and mainstream not-yet-done items](#s12)
<!-- toc:end -->

## 0. Knowledge map <a id="s0"></a>

| Topic | Deep document | Contents |
|---|---|---|
| cgroup basics (Slurm-independent) | [cgroup-concepts.md](cgroup-concepts.md) | hands-on v2: cpuset/cpu.max/memory/pids/device eBPF |
| GRES / cgroup / GPU vendors / NUMA / container bypass | [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) | the most systematic principles doc |
| RDMA management | [rdma-concepts.md](rdma-concepts.md) | Approach A, memlock, NCCL parameters, topology, RDMA in containers |
| PMIx | [pmix-concepts.md](pmix-concepts.md) | wire-up, key sets, launcher variable tables |
| sbatch/srun lifecycle, the four MPI creation paths, AI/ML launch | [basic-concepts.md](basic-concepts.md) | the finest job-side view |
| Slurm architecture/MUNGE/23.11 version archaeology | [basic-3-8vcpu-3-h100-concepts.md](basic-3-8vcpu-3-h100-concepts.md) | components and version differences |
| Cluster practice (CPU cluster) | [basic-hpc.md](basic-hpc.md) | full OpenMPI/mpi4py/PMIx/Slurm chain |
| Cluster practice (heterogeneous GPU cluster) | [advanced-roce.md](advanced-roce.md) | RoCE fabric, AllReduce comparisons, container passthrough (newest, fullest) |
| Pyxis + Enroot (the mainstream container route) | [pyxis-enroot-concepts.md](pyxis-enroot-concepts.md) | principles: in-tree processes, why image conversion, core sensitivity |
| Cluster practice (Pyxis+Enroot deployment & acceptance) | [advanced-roce-2.md](advanced-roce-2.md) | deployment, all four docker essentials disproven, 163.28 acceptance, pitfalls 16-21 |

[↑ Back to TOC](#top)

## 1. Cluster architecture and Slurm components <a id="s1"></a>

| Component | Runs on | Role | Key facts |
|---|---|---|---|
| slurmctld | head | scheduling decisions, node/job state, the single "brain" | finds nodes by hostname; compares config hashes cluster-wide |
| slurmdbd + MariaDB | head | accounting (job history) | start dbd before ctld; users are not auto-registered as associations |
| slurmd | every compute node | node agent: accepts jobs, builds cgroups, forks slurmstepd | a resident systemd service |
| slurmstepd | per node, forked per job step | fork/exec tasks, injects SLURM_*, enforces cgroups, relays I/O | **Slurm's orted**: lives and dies with the job, no SSH involved; the PMIx server is also embedded here |
| slurm-client | **all** machines | srun/sbatch/scontrol/squeue etc. | ⚠️ slurmd does not depend on it — skip it and nodes have no submit commands |
| MUNGE | all | inter-node authentication | the key never expires, tickets live 300 s — only **cross-node ticket verification** catches key mismatches; when distributing the key the receiving ssh must not carry `</dev/null` |
| chrony | all | time sync | a few seconds of drift breaks MUNGE |

Classic layout (23.11.4): `slurm.conf` on every machine, identical content (no configless, no common.conf); `gres.conf` only on head + GPU nodes; `slurmdbd.conf` head only, mode 600. Versions must match cluster-wide. (basic-3-8vcpu-3-h100-concepts 1/2/10)

[↑ Back to TOC](#top)

## 2. The resource-management model: "select-restrict-bind" and the four resource kinds <a id="s2"></a>

**The master model (one line covers everything)**:

| Step | Who | Examples |
|---|---|---|
| **Select** | the scheduler (cons_tres) | which cores/GPUs/memory — `--gpus`, `--cpus-per-gpu`, `--mem`, `enforce-binding` |
| **Restrict** | cgroup (kernel-enforced) | cpuset.cpus / memory.max / device whitelists |
| **Bind** | task/affinity (inside the job) | `--cpu-bind`, `--mem-bind`, program set_device |

cgroup **restricts, it never selects**; environment variables (`*_VISIBLE_DEVICES`) are a **soft convention**, cgroup is **hard isolation** — unsetting them cannot exceed the allocation; if the device won't open, it can't be used. (✅ medium-concepts 3.6.1, advanced-roce 6.4)

**The four resource kinds in one table** (advanced-roce 5.1):

| Resource | How managed | Request | On violation |
|---|---|---|---|
| CPU | cpuset enforced | `--cpus-per-task/gpu` | never scheduled on other cores (silently) |
| MEM | memory.max enforced | `--mem` (default DefMemPerCPU follows cores) | OOM kills only the job; recorded in sacct |
| GPU | GRES + device whitelist | `--gpus*` | open EPERM / `No devices found` |
| RDMA | **not a GRES**: whole-machine exclusivity + NCCL self-selection | `--gpus-per-node=8` / `--exclusive` | no isolation — by convention |

- ⚠️ `memory.max` is written at the `job_<id>` level, **not at the task leaf** (the leaf reads `max`);
- ⚠️ `cpuset.mems` is not narrowed — making memory follow cores requires explicit `--mem-bind=local`;
- Multi-GPU job template: `--gpus-per-node=N --cpus-per-gpu=K --gres-flags=enforce-binding --mem-bind=local`.

[↑ Back to TOC](#top)

## 3. GRES and GPU management <a id="s3"></a>

- **Three config points**: `slurm.conf` (GresTypes=gpu + node lines Gres=gpu:8) → `gres.conf` (one line per GPU: `File=` + `Cores=` + `Flags`) → `cgroup.conf` (ConstrainDevices=yes);
- ⚠️ **`File=` is mandatory**: without it GPU entries are ignored and the node goes INVAL+DRAIN — it is also the object of the cgroup whitelist (medium-concepts 3.3);
- ⚠️ **AMD**: an MI300/MI325 has 50+ renderD nodes (XCP platform devices among them); the 8 physical GPUs must be picked out (by-path + rocm-smi --showbus); `Flags=amd_gpu_env` injects only `ROCR_VISIBLE_DEVICES` (R-O-C-R = ROC Runtime; `ROCM_VISIBLE_DEVICES` **does not exist**);
- **The name→variable mapping table is compiled into `gres_gpu.so`** (verifiable with strings); Flags= decides which group is injected; without Flags all four groups are set and each program reads its own (✅ advanced-roce 6.4.2);
- **The unit of allocation is the GRES index** (= gres.conf line order); gres.conf translates it to device files. The human name "GPU 4/5/6/7" does not exist anywhere in Slurm's chain — **indices shift with line order; never depend on them in scripts** (✅ advanced-roce 6.4.3);
- **GPUs cannot be named**: the count is exact, but which ones is the scheduler's choice; the socket is a byproduct of "pick cores first, then match GPUs" (cores = lowest-numbered free cores). For a specific socket use a **placeholder job / submission order**, `--sockets-per-node=1`, or drain; core-GPU socket alignment comes from `enforce-binding` (by default Cores= is only a preference) (✅ medium-concepts 1.5.1, advanced-roce 6.4.3);
- task↔GPU mapping: `--gpus-per-task=1` (one task, one GPU) or `--gpu-bind=map_gpu:...`;
- accounting requires explicit `AccountingStorageTRES=gres/gpu`; only affects jobs started afterwards;
- Ubuntu packaging: **no gpu_nvml plugin** — NVIDIA must use explicit `File=`; AutoDetect=nvml unavailable; gpu_rsmi exists (we use explicit config for both).

[↑ Back to TOC](#top)

## 4. cgroup: turning allocations into kernel enforcement <a id="s4"></a>

- Without it, Slurm's allocation is mere accounting: a 4-core job can fork 24 threads and eat the whole machine (basic-3-8vcpu... 3);
- v2 operations are file reads/writes: mkdir = create group, write `memory.max` = set limit, write a PID to `cgroup.procs` = join; **child groups cannot exceed parents**; the "internal processes" rule; device control is eBPF with no file interface (cgroup-concepts throughout);
- Slurm's tree: `/sys/fs/cgroup/system.slice/<node>_slurmstepd.scope/job_<id>/step_*/user/task_*`; the eBPF program is named `Slurm_Cgroup_v2`, attached at the job and user levels;
- **Device isolation must be verified by actually opening**: `ls` showing a device ≠ being able to open it; on AMD, a job without a GPU request is denied `/dev/kfd` and all renderD; getting a GPU releases kfd with it; `/dev/dri/card*` is always allowed (not used for compute) (✅ medium-concepts 3.6);
- What cgroup cannot manage: GPU VRAM/compute share (VRAM overrun is a CUDA OOM, not a cgroup kill), network bandwidth (RDMA bypasses the kernel stack; fairness is network-side QoS), **container processes** (dockerd's children live on another tree, see §10).

[↑ Back to TOC](#top)

## 5. NUMA affinity: aligning the four links <a id="s5"></a>

The goal: **cores, memory, GPU and NIC of the same task all on the same NUMA node** (crossing sockets costs a hop).

| Link | Mechanism | Status |
|---|---|---|
| CPU↔GPU | gres.conf `Cores=` + `enforce-binding` | ✅ manageable |
| CPU↔MEM | `--mem-bind=local` | ✅ optional; off by default |
| GPU↔NIC | **not Slurm's job** — NCCL by PCIe topology (the nearest `PXB` pairs in `nvidia-smi topo -m`) | hardware decides |
| node↔node | topology.conf + tree + `--switches` (configure only **when there is room to choose**, see §8) | scale-dependent |

How to check topology: GPU via `cat /sys/bus/pci/devices/<bus>/numa_node`; cores via `lscpu`. Measured (advanced-roce 5.5): B300 has perfect rails (GPU0-3↔eth2-9 numa0, GPU4-7↔eth10-17 numa1); MI325 has symmetric direct rails (GPU4-7↔eth6-9). ⚠️ VMs may hide NUMA (on clusters where nvidia nodes report numa=-1, affinity talk is meaningless); measured AllReduce is insensitive to memory NUMA (16 GiB lives in VRAM), but data-loading workloads do care. (medium-concepts 4, advanced-roce 5.5/6.6)

[↑ Back to TOC](#top)

## 6. The job-launch spectrum (AI/ML) <a id="s6"></a>

**Four layers**: ① resource request (#SBATCH lines) → ② process launching (srun/torchrun/mpirun) → ③ numbering and rendezvous (the environment contract) → ④ runtime environment (host/container).

**The environment contract is the entire portability layer**: `RANK / WORLD_SIZE / LOCAL_RANK / MASTER_ADDR / MASTER_PORT` — whoever launches injects them (torchrun sets its own; srun does not, and the program derives from `SLURM_*`: `RANK←SLURM_PROCID`, `WORLD_SIZE←SLURM_NTASKS`, master = first node). Programs that read only these standard variables are launcher- and platform-portable.

| Method | Control chain | Fits | Recommendation |
|---|---|---|---|
| **bare srun** | srun→slurmstepd→task | independent processes (parameter sweeps); programs with their own TCP/gloo/NCCL | **first choice for non-MPI** |
| **srun direct + env://** | same; one process per task | the thinnest path for torch.distributed | accounting down to the process |
| **srun + torchrun** (one per node) | Slurm to the node; locally by torchrun | elastic rendezvous / fault restart | accounting degrades to a black box (step named torchrun) |
| **srun --mpi=pmix** | PMIx server embedded in slurmstepd | MPI programs, native PMIx programs | **first choice for MPI** |
| mpirun inside sbatch | salloc/sbatch→mpirun→orted | legacy scripts | **not recommended**: double management, accounting black box, ranks invisible |
| ssh + torchrun/mpirun | no RM | environments without a scheduler | zero queueing/accounting/isolation; credentials = login credentials |

**Two iron laws** (basic-hpc 3.10/8.4, verified repeatedly in advanced-roce 6):
1. **Every launcher layer you nest degrades the outer layer's management granularity by one** (orted/torchrun/docker are all black-box steps);
2. **The data plane does not care about the launcher**: AllReduce busbw is identical across all methods (~163/161/130 GB/s) — the choice is purely about the control plane.

How GPU-selection information reaches the worker (six-step chain): the scheduler picks GPUs → cgroup whitelist → slurmstepd injects `*_VISIBLE_DEVICES` (**relative indices** within the whitelist) → torchrun injects only the RANK contract → the program does set_device(LOCAL_RANK) → the runtime enumerates by whitelist. Physical identity comes from busId / the open probe, not environment variables. (✅ advanced-roce 6.4.1)

[↑ Back to TOC](#top)

## 7. PMIx and MPI <a id="s7"></a>

- **The wire-up problem**: once processes are scattered, "who am I, how many are we, where are the peers" can only be injected by whoever scattered them — all MPI implementations bootstrap the same way; torchrun's MASTER_ADDR rendezvous is a **parallel, unrelated** mechanism;
- PMIx = the wiring standard + reference library: **the RM is the server (embedded in slurmstepd/orted, one per node, on localhost), the MPI library is the client**; after fence the data plane connects directly and PMIx exits;
- Deep vs shallow integration: `srun --mpi=pmix` (Slurm manages every rank) vs mpirun (Slurm sees only orted); **PyTorch/NCCL never touch PMIx** — `srun python train.py` has zero PMIX_* variables;
- ⚠️ key-set pitfalls: `PMIX_JOB_SIZE` is provided by neither ORTE nor Slurm; `PMIX_UNIV_SIZE` is one key with two meanings (ORTE = total slots, Slurm = task count); under mpirun `SLURM_PROCID` is not the MPI rank — use `PMIX_RANK` uniformly;
- ⚠️ KVS pitfalls: Put data is filed under the calling rank (Get must name the right rank); Slurm's fence does not do full aggregation — **querying a dead process's data hangs forever without an error** (barrier first to keep peers alive);
- ⚠️ `libpmix2t64` must be installed explicitly (Slurm dlopens it; apt dependencies don't track it; installing openmpi pulls it automatically — either covers it); version rule: client must not be newer than server. (pmix-concepts throughout, basic-hpc 5/7)

[↑ Back to TOC](#top)

## 8. Networking and RDMA <a id="s8"></a>

**Mainstream Approach A**: NICs stay out of gres.conf, jobs take whole machines, NIC choice goes to NCCL (by PCIe topology; `NCCL_IB_HCA` constrains but does not choose) — ✅ measured 163 GB/s near line rate proves it works.

**Two must-dos on the Slurm side**:
1. **memlock, a two-level chain, both required**: slurmd drop-in `LimitMEMLOCK=infinity` (the inheritance baseline) + `slurm.conf` `PropagateResourceLimitsExcept=MEMLOCK` (prevents the submitter's overwrite; the submitter's shell value is MemTotal/8, machine-dependent and unreliable); verify with `ulimit -l` = unlimited inside a job;
2. **PMIx** (to keep the `srun --mpi=pmix` path available, see §7).

**NCCL parameter essentials and pitfalls** (rdma-concepts 5, advanced-roce 6.7):

| Parameter | Essentials |
|---|---|
| `NCCL_IB_HCA` | restrict/exclude (`^`); on RoCE set `NCCL_IB_GID_INDEX` (check sysfs gid_attrs/types; RoCE v2 measured = 3) |
| `NCCL_CROSS_NIC=0` | rail-optimized networks: each rank keeps its NIC |
| `NCCL_IB_TC=104` | team convention: RDMA traffic class, set on every NCCL run |
| ⚠️ `NCCL_SOCKET_IFNAME` | **prefix matching**! `eth1` also matches eth10-17 (fabric ports) → bind failed; `^` exclusion is also prefix-based and silently truncates after ~16 entries; **`"=eth1"` is the exact match** |
| ⚠️ channel count | correct names `NCCL_MIN/MAX_NCHANNELS` (`NCCL_NCHANNELS` is not recognized); inside containers the default collapses to 2 channels (16 on bare metal) |
| ⚠️ timing | NCCL is async — wrap with `torch.cuda.synchronize()` or get fake bandwidth |

**Topology-aware scheduling** (topology.conf + tree + `--switches`): Slurm's core value in multi-node RDMA, but ⚠️ **configure only with room to choose (≥3 nodes/partition); it is actively harmful when some nodes are off the fabric** (jobs with no common upper switch fail to start outright). (rdma-concepts 7, advanced-roce 8)

**Two fabric-config shapes** (advanced-roce 1.2/1.3): hand-written IPv4 /24 (point-to-point, simple clusters) vs the metadata approach (VRF + fd02:: + leaf routing, the correct rail-optimized shape); ⚠️ DO's `10.0.0.0/8` cross-region route is not in netplan — `netplan apply` wipes it; persist it.

[↑ Back to TOC](#top)

## 9. Shared storage <a id="s9"></a>

- Object storage (DO Spaces) + rclone: positioned as the **large-file access layer** (copy/sync/mount), not a POSIX filesystem — **no cross-machine file locking** (convention: one file, one writer), small reads/writes are S3 requests, don't put Python environments on it;
- rclone mount parameters decide cross-machine visibility latency: write-back 1s + dir-cache 5s ≈ 2–6 s;
- NFS root squash: only root is squashed (privilege claims), regular UIDs pass through; admins must not build user directories as root (owner becomes nobody); cross-node ownership requires same name and same UID.

[↑ Back to TOC](#top)

## 10. Containers <a id="s10"></a>

**The essence**: cgroup membership is a property of processes — whether container processes are descendants of the job decides if limits apply. docker (children of dockerd) **bypasses everything**: CPU/MEM/GPU limits fail, and after scancel containers are orphaned (mitigate with trap+wait+docker stop). (✅ medium-concepts 6)

**The four essentials of docker GPU+RDMA passthrough** (✅ advanced-roce 7; measured 162 GB/s matching bare-metal 163):

| Essential | Missing it causes |
|---|---|
| `--privileged` | RDMA memory registration fails: `ibv_reg_mr_iova2 Invalid argument` |
| `*_VISIBLE_DEVICES` with **physical indices** (probe-translated) | relative indices point at physical 0-3; sockets fully mismatched |
| `NCCL_MIN/MAX_NCHANNELS=16` | channels collapse to 2; 1/19 of the bandwidth |
| **do not pass `--cpuset-cpus`** | confining to the job's cores halves the bandwidth (in-container NCCL is hungrier for cores) |

Plus: `--device=/dev/kfd` `/dev/dri` `/dev/infiniband`, `--network host` (RoCE GIDs/reachability live on the host stack — functional necessity), `--ipc host --shm-size`, `-e` forwarding of the identity contract (value-less `-e` forwards from the client environment), ⚠️ no comments after line-continuation backslashes.

**Route positioning (✅ accepted, roce-2)**: docker manual passthrough = the pragmatic route for self-built cloud / single-user clusters (**now demoted to fallback**); the mainstream route **Pyxis+Enroot is deployed and has passed acceptance** — the same experiment reached **163.28 GB/s** matching the baseline, with **none of the four essentials needed** (`--privileged` is a docker-namespace artifact, not an RDMA requirement; relative indices are naturally correct; channels don't collapse; memlock is inherited) and zero scancel orphans. Newly measured variable: **in-container NCCL is hungrier for cores than bare metal** — 32 cores loses 29%, 80 cores restores full bandwidth (`--cpus-per-gpu=20` is the MI325 enforce-binding cap); the essential difference from docker is "**restrictable, yet also explicitly relaxable**". (✅ advanced-roce-2)

[↑ Back to TOC](#top)

## 11. Master pitfall index (cross-document, ordered by hit probability) <a id="s11"></a>

| # | Pitfall | One-line fix | Source |
|---|---|---|---|
| 1 | `127.0.1.1 <hostname>` makes each machine resolve itself to loopback | delete the line; point /etc/hosts at private IPs uniformly | basic 3.x |
| 2 | "ping fails" ≠ "network down" | distinguish protocols: cloud firewalls often allow tcp but not icmp | advanced-roce 1.1 |
| 3 | `netplan apply` wipes DO's 10/8 cross-region route | persist 91-vpc-route.yaml | advanced-roce 3.3 |
| 4 | sbatch output paths resolve on the exec node | point `-o` at shared storage | basic-hpc 7.3 |
| 5 | compute nodes missing slurm-client (scontrol/srun) | install explicitly; the sbatch script runs on compute | basic-3-8vcpu 1 |
| 6 | GPU jobs missing `File=` in gres.conf | AMD: the right physical renderDs; NVIDIA: /dev/nvidiaN | medium-concepts 3.3 |
| 7 | MUNGE key distribution with `</dev/null` on the receiving ssh | stdin IS the key; don't redirect | advanced-roce 3.4 |
| 8 | `NCCL_SOCKET_IFNAME` prefix matching | `"=eth1"` for exact match | advanced-roce 6.7-4 |
| 9 | NCCL async timing fake bandwidth | wrap with synchronize | advanced-roce 6.7-1 |
| 10 | rendezvous port hardcoded 29500 | `$((29500 + SLURM_JOB_ID % 100))` | advanced-roce 6.7-6 |
| 11 | CUDA_VISIBLE_DEVICES is a relative index | physical identity via busId / open / nvidia-smi -L | medium-concepts 3.6 |
| 12 | containers outside the job cgroup (limits fail + scancel orphans) | the passthrough list or migrate to apptainer; trap+docker stop | medium-concepts 6 |
| 13 | dd on the mount measures VFS cache speed | real upload rates in journalctl | advanced-roce 2.3 |
| 14 | srun eats stdin (when feeding a script via bash -s) | add `</dev/null` to every srun | basic-concepts 3.8 |
| 15 | comments after a `\` continuation | comments on their own lines | advanced-roce 7.4-9 |
| 16 | adding a plugstack include to slurm.conf → **all 5 slurmd fail to start** | Slurm auto-reads sysconfdir/plugstack.conf; slurm.conf needs zero changes | advanced-roce-2 1.4 |
| 17 | building pyxis on a machine with mismatched headers | build on head with `libslurm-dev` (spank.h is not in plugins-dev); distribute the binary cluster-wide | advanced-roce-2 1.2 |
| 18 | `--cpus-per-gpu` exceeding the socket core range + enforce-binding → forever PENDING | MI325 cap is 20 (socket range is 80 cores) | advanced-roce-2 4.3 |
| 19 | running a comparison without a placeholder job → lands on the wrong socket yet looks successful | always check the probe line first (physical GPUs / cores / HCA on the same socket) | advanced-roce-2 4.3 |

[↑ Back to TOC](#top)

## 12. Future experiment recommendations and mainstream not-yet-done items <a id="s12"></a>

### 12.1 Experiments worth running (by value)

| # | Experiment | Why / prerequisites | Acceptance criteria |
|---|---|---|---|
| 1 | **move b300x8-2 to a fabric hypervisor** | its biggest weakness: only eth1 inter-node (~1.5 GB/s); after the move the nvidia partition gains rail awareness | 1.3's metadata stops returning 400; B300 fabric AllReduce compared against the amd group |
| 2 | **nccl-tests baseline** (all_reduce_perf etc.) | the industry-standard tool, more comparable externally than hand-written programs; also verifies `srun --mpi=pmix` with a real MPI program (install openmpi) | runs + records single-node/cross-node baselines |
| 3 | **raw RDMA baseline per rail** (ib_write_bw) | NCCL's 163 GB/s is an aggregate; the impact of the dead eth5 (socket0 down to 3 rails) needs decomposition | a per-rail bandwidth table; locate the dead pair's impact |
| 4 | **topology.conf** (once trigger conditions are met) | when b300x8-2 gets fabric or any partition reaches a 3rd node | SLURM_TOPOLOGY_ADDR matches the leaf; after draining one node jobs queue with a Topology reason |
| 5 | **real distributed training workload** (DDP/FSDP) | AllReduce is a synthetic baseline; real workloads add data loading (a host-memory hot path where `--mem-bind=local` may then matter) | throughput curves + per-partition comparison |
| 6 | checkpoint + `--signal=B:USR1@N` + `--requeue` | the standard fault-tolerance setup for long training jobs | checkpoint before timeout; resume after requeue |
| 7 | **Pyxis on the nvidia partition (B300)** | the amd partition is accepted; B300 has no fabric pair, so use the eth1 group to validate the mechanism first (core cap at 112 cores/socket TBD) | compare against the bare-metal eth1 baseline (1.47) |

### 12.2 Mainstream practices not yet adopted (engineering backlog)

| Area | Mainstream practice | Current state / recommendation |
|---|---|---|
| **Multi-user** | regular users + same name/UID on all nodes + sacctmgr associations + `AccountingStorageEnforce=associations` + quotas | all-root single user; before multi-user: create users, revoke docker access (docker group ≈ root), follow medium-concepts 6.6's checklist |
| **Containers** | Apptainer / Pyxis+Enroot (processes inside the job) | **Pyxis+Enroot deployed and accepted** (roce-2, the default route); docker demoted to fallback; the B300-partition comparison is not done (12.1-7) |
| **Image distribution** | a private registry (push once, pull the same digest everywhere) | docker images pulled manually (39.4 GB × 2) + pyxis `.sqsh` converted locally (28.4 GB × 2); with more nodes a registry becomes mandatory, with per-node enroot import of the same copy |
| **Accounting backups** | periodic mysqldump (data lives on head's local disk) | none yet; head disk failure = history lost |
| **MUNGE key rotation** | regenerate and redistribute on node retirement / compliance events | no rotation record on this cluster |
| **AutoDetect** | nvml/rsmi auto-inventory of GPUs | the Ubuntu package lacks gpu_nvml (NVIDIA: explicit only); AMD could try rsmi (we use explicit) |
| **Prolog/Epilog** | pre-job hooks / post-job cleanup (container orphans) | none; worth adding on the pyxis route (cleans `--container-name` rootfs caches, roce-2 5) |
| **Monitoring** | node_exporter/GPU exporters + alerting | none (outside Slurm's scope; add with scale) |
| **Startup ordering** | guard against IB ports activating slower than slurmd | untested (rdma-concepts 9 #9); rebooting one node verifies it |
| **RDMA tuning** | NCCL_IB_QPS_PER_CONNECTION / NCCL_P2P_CHUNKSIZE tuned per hardware | not done; see the DO document's advice for "measured below theoretical" |

[↑ Back to TOC](#top)
