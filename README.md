# Self-built Slurm HPC Clusters on DigitalOcean: Practice Notes & Reproduction Handbooks

Complete notes and scripts for building self-managed Slurm clusters from scratch on DigitalOcean droplets (head + CPU/GPU compute nodes), attaching shared storage, installing PyTorch / MPI / Docker, and running measured multi-node PyTorch **AllReduce** tests (gloo / NCCL / RCCL) — including a RoCE-fabric heterogeneous cluster (AMD MI325x8 + NVIDIA B300x8). Every document is written to the "reproducible" standard: executing the code blocks in order yields the same cluster; measured results and verification records are included in the text.

- **Environment**: Ubuntu 24.04, Slurm 23.11.4 (apt), MUNGE, cgroup v2, PyTorch 2.15, OpenMPI, Docker, Pyxis+Enroot
- **Operating model**: all cluster operations run from a single operator machine (this repo's host) over ssh
- **Credentials convention**: tokens such as `DIGITALOCEAN_ACCESS_TOKEN` live only in `doctl` login state or environment variables — **never in any file in this repository**
- **Document languages**: this repository mixes Chinese and English. **Bilingual documents (one CN + one EN, maintained in pairs)** are only three pairs — `concepts` (the master summary), `basic-hpc` (the CPU-cluster handbook), and `advanced-roce` (the RoCE-cluster handbook); English versions carry the `-en` suffix. **All other documents (the cluster handbooks, the seven deep-dive concept docs, and the project docs) are in Chinese only.** READMEs are split by language: this file is English, [README-CN.md](README-CN.md) is Chinese

## Contents

### Start here

| Document | Description |
|---|---|
| [concepts.md](concepts.md) / [concepts-en.md](concepts-en.md) (CN/EN) | **Master knowledge summary** — all key points from every concepts doc and cluster handbook in one place; read this first, deep-dive via its citations. Includes the pitfall index and the future-experiment / engineering backlog |

### 1. Cluster-building handbooks (how to build)

| Document | Cluster shape | Notes |
|---|---|---|
| [basic-atl1-2-8vcpu-1-h200.md](basic-atl1-2-8vcpu-1-h200.md) | DO atl1: 1 head + 2 CPU + 1×H200 | the first cluster (4 machines): single region, single vendor, the simplest full flow — good for onboarding |
| [basic-3-8vcpu-3-h100.md](basic-3-8vcpu-3-h100.md) | DO nyc2: 1 head + 3 CPU + 3×H100 | reproducible rebuild handbook (7 machines): variables file + idempotent steps + acceptance script ([rs-nyc2-conf/verify-cluster.sh](rs-nyc2-conf/verify-cluster.sh)); reproduction succeeds only when all checks PASS |
| [basic-hpc.md](basic-hpc.md) / [basic-hpc-en.md](basic-hpc-en.md) (CN/EN) | DO nyc2: 1 head + 3 CPU | the full experiment chain without GPU-management overhead: NFS → OpenMPI → mpi4py → PMIx (native clients, A/B against Slurm) → Slurm → srun/torchrun/mpirun arbitration → PyTorch distributed → containers |
| [medium-heterogeneous.md](medium-heterogeneous.md) | cross-region ATL1+SFO2+NYC2: CPU + H100 + MI300X×8 | cross-region heterogeneous cluster (4 machines); rclone mount over DO Spaces; MI300X contracted-fleet creation and the AMD verification checklist |
| [advanced-roce.md](advanced-roce.md) / [advanced-roce-en.md](advanced-roce-en.md) (CN/EN) | cross-region ATL1+SFO2: 1 head + 1 CPU + 2×AMD MI325x8 + 2×NVIDIA B300x8 | **RoCE-fabric heterogeneous cluster (6 machines)**: rail-optimized fabric (both hand-written /24 and DO's metadata approach), Slurm with GRES/NUMA, RDMA must-dos (memlock + PMIx), 16 GiB AllReduce comparisons (fabric RDMA 163 vs eth1 3.4/1.5 GB/s), concurrent-on-same-machines, and the docker GPU+RDMA passthrough investigation (9→162 GB/s) |
| [advanced-roce-2.md](advanced-roce-2.md) | same cluster | **Pyxis+Enroot deployment & acceptance on the RoCE cluster**: enroot 4.2.1 + pyxis 0.24.0 install (build pitfalls), `dockerd://` image conversion, all four docker essentials disproven, the same AllReduce at 163.28 GB/s with zero passthrough, the core-count sensitivity finding (32 cores -29%, 80 cores full), scancel/sacct governance checks, pitfalls 16-21 |

### 2. Principles & notes (why it's done this way)

| Document | Contents |
|---|---|
| [basic-3-8vcpu-3-h100-concepts.md](basic-3-8vcpu-3-h100-concepts.md) | Slurm cluster concepts: architecture, MUNGE, cgroup v2, GRES, root squash, container boundaries, 23.11 version archaeology |
| [medium-heterogeneous-concepts.md](medium-heterogeneous-concepts.md) | heterogeneous-cluster principles: GRES three elements, `--gres` vs `--gpus`, scheduling & allocation, NUMA alignment, device isolation, docker bypassing limits (measured) |
| [cgroup-concepts.md](cgroup-concepts.md) | cgroup hands-on: restricting a process with commands (v1/v2, common controllers, limit-verification pitfalls) |
| [basic-concepts.md](basic-concepts.md) | application-deployment concepts & measured notes: gloo/NCCL backends, NIC selection and env vars (two pitfalls), the sbatch/srun lifecycle, four MPI creation paths, AI/ML launch methods, containerized GPU jobs |
| [pmix-concepts.md](pmix-concepts.md) | PMIx: the wire-up problem, client/server architecture, PMI-1/2→PMIx, Slurm integration depth, launcher variable tables |
| [rdma-concepts.md](rdma-concepts.md) | how Slurm manages RDMA (IB/RoCE): the mainstream approach (whole-machine exclusivity + NCCL self-selection), memlock two-level config, NCCL parameter pitfalls, topology-aware scheduling (when it helps and when it's harmful), RDMA in containers (measured) |
| [pyxis-enroot-concepts.md](pyxis-enroot-concepts.md) | the Pyxis+Enroot container route: containers are just a filesystem (in-tree processes), why images must be converted (OCI layers vs squashfs), SPANK, the docker comparison with measured acceptance, core-count sensitivity |

### 3. Test projects (code + docs + measured logs)

Each project directory contains job scripts (`.sbatch`), test programs, a submit wrapper, and `logs/` with the real output from the cluster at the time.

| Project | Document | Contents |
|---|---|---|
| [project1/](project1/) | [basic-project1.md](basic-project1.md) | CPU-node PyTorch all_reduce bandwidth (gloo), 1/2/3-node scales |
| [project2/](project2/) | [basic-project2.md](basic-project2.md) | GPU-node PyTorch all_reduce (NCCL, srun-launched, multi-node H100) |
| [project2-1/](project2-1/) | [basic-project2-1.md](basic-project2-1.md) | NCCL all_reduce via torchrun, compared against project2 |
| [project2-2/](project2-2/) | [basic-project2-2.md](basic-project2-2.md) | MPI-style launching (mpirun vs srun --mpi=pmix), with a minimal MPI program and negative tests |
| [project3/](project3/) | [basic-project3.md](basic-project3.md) | containerized NCCL all_reduce on GPU nodes (docker), with the "Slurm can't manage containers" boundary discussion |
| [project10/](project10/) | [medium-project10.md](medium-project10.md) | 2-GPU AllReduce on AMD nodes (RCCL) with GPU/CPU-core/memory-NUMA alignment |
| [advanced/hpc/](advanced/hpc/) | [advanced-roce.md](advanced-roce.md) ch. 6–7 + [advanced-roce-2.md](advanced-roce-2.md) ch. 4 | the 16 GiB AllReduce suite (fabric RDMA / eth1 TCP / B300), the concurrent-run wrapper, the docker passthrough and pyxis sbatch variants, and `logs/` (13 core evidence files with a README mapping each to its chapter) |

Generic usage for the project docs: put the scripts on shared storage (NFS or an rclone mount), log into head, and submit with `sbatch`; see each document's "quick start" section.

### 4. Config & tools

| Directory | Contents |
|---|---|
| [rs-nyc2-conf/](rs-nyc2-conf/) | the nyc2 cluster (basic-3-8vcpu-3-h100.md): `env.sh` variables, `verify-cluster.sh` acceptance script, `conf/` (slurm.conf etc.; `slurmdbd.conf` contains a DB password and is git-ignored) |
| [medium-conf/](medium-conf/) | Slurm configs for the cross-region heterogeneous cluster: `slurm.conf` / `slurmdbd.conf` / `gres.conf` / `cgroup.conf` |
| [advanced/](advanced/) | the RoCE cluster (advanced-roce.md): fabric netplan templates + `gen-netplan.sh`, `slurm/` (the four Slurm configs), `hpc/` (AllReduce suite + docker variants + curated logs) |
| [backup/](backup/) | old versions of documents and scripts (git-ignored, not distributed) |

## Usage notes

1. **Execution convention**: all commands in the handbooks run from **this directory** (the repo root) with relative paths; execute code blocks in chapter order; documents that need variables have an `env.sh` to `source` first (see each document's "conventions and variables" section).
2. **Snapshots expire**: the private/public IPs and image IDs in the documents are snapshots from build time. IPs change after a rebuild (look them up by droplet name with `doctl`); image IDs drift as DO updates (resolve the current image by slug).
3. **Dangerous operations**: the "teardown" sections destroy droplets — a manual confirmation is required before running them (e.g. basic-3-8vcpu-3-h100.md section 9).
4. **Logs are real outputs**: `project*/logs/` and `advanced/hpc/logs/` hold the actual results measured on the corresponding clusters; job ids and some values will differ on re-run.
5. **Version drift**: apt package versions update over time; if versions drift during reproduction, treat each handbook's acceptance-script expectations as the source of truth and adjust.

## License

[MIT](LICENSE)
