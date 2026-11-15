#!/bin/bash
# =====================================================================
# 作业脚本：在 N 个 GPU 节点上各起 1 个容器（每容器用该节点的 1 张 H100），做 NCCL all_reduce 带宽测试。
# 不要直接用 bash 执行，要交给 Slurm 提交，节点数用 -N 指定：
#     sbatch -N 2 allreduce.sbatch
# 一般由 run_all.sh 调用（它先拉镜像，再依次提交 N=1、2、3）。
#
# 与 project2/allreduce.sbatch（直接在宿主机上跑）的差别只有最后的启动命令：
#     project2：  srun python3 allreduce_bench.py
#     project3：  srun ./docker_run.sh            （docker_run.sh 在每个节点上 docker run，在容器里跑同一份 Python 程序）
# 资源申请、MASTER_ADDR、NCCL 设置完全相同，所以两边的带宽结果可以直接对比。
#
# 重要：docker 路线下，Slurm 对容器的约束只是"记账"，不是"强制"（basic-3-8vcpu-3-h100-concepts.md 第 5 节，实测）：
#   - --mem / --cpus-per-task 限制不到容器（docker 守护进程在作业 cgroup 之外）；
#   - 不申请 GPU 的作业里 docker run --gpus all 仍能看到 H100；所以必须把 Slurm 分的卡显式传给 docker（docker_run.sh 做了）；
#   - scancel 后容器可能残留；docker_run.sh 用 trap + docker stop 清理。
# =====================================================================

#SBATCH --job-name=allreduce-ctr
#SBATCH --partition=gpu
#SBATCH --nodes=1               # 默认值，提交时的 -N 会覆盖
#SBATCH --ntasks-per-node=1     # 每节点 1 个任务（= 1 个容器）
#SBATCH --gpus-per-node=1       # 必须申请 GPU：Slurm 靠它分配并设置 CUDA_VISIBLE_DEVICES，docker_run.sh 靠它决定给容器哪块卡
#SBATCH --cpus-per-task=8       # 只用于记账与调度，限制不到容器
#SBATCH --mem=32G               # 同上
#SBATCH --time=00:30:00         # 运行时间上限；超时 Slurm 给任务发 TERM，docker_run.sh 会 docker stop 容器
#SBATCH --output=logs/allreduce-%j.out

set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

# ---------- MASTER_ADDR：rank 0 所在节点的内网 IP（与 project2 相同，原因见那里的注释） ----------
# 容器用 --network=host，与宿主机共用网络，所以容器里也能直接用这个内网 IP。
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
export MASTER_ADDR=$(awk -v n="$FIRST" '$1 !~ /^127\./ && $2 == n {print $1; exit}' /etc/hosts)
export MASTER_PORT=$((20000 + SLURM_JOB_ID % 20000))

# ---------- NCCL 与线程设置（与 project2 相同；由 docker run -e 传进容器） ----------
export NCCL_SOCKET_IFNAME=eth1
export NCCL_IB_TC=104           # 约定：任何 NCCL 运行都设，并在结果里写明
export NCCL_DEBUG=${NCCL_DEBUG:-WARN}
export OMP_NUM_THREADS=8

# ---------- 镜像 ----------
# 默认镜像在 docker_run.sh 里（pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime）。换镜像：
#     IMAGE=<镜像> sbatch -N 2 allreduce.sbatch        （要先在每个节点上拉好，见 pull.sbatch）
# 提交时的环境变量默认会带进作业，这里不用额外处理。

# ---------- 用 srun 在所有节点上各起一个 docker_run.sh ----------
#   --gpus-per-node=1      在 step 里把 GPU 申请再写一遍，不依赖继承规则（与 project2 相同），
#                          这样每个任务的环境里才有 CUDA_VISIBLE_DEVICES；
#   --kill-on-bad-exit=1   任一任务非 0 退出，立刻终止其余任务（Slurm 会给它们发 TERM，docker_run.sh 据此停容器）。
# docker_run.sh 把 SLURM_PROCID / SLURM_NTASKS / SLURM_LOCALID 翻译成 RANK / WORLD_SIZE / LOCAL_RANK，
# 用 docker run 在容器里启动 allreduce_bench.py（与 project2-1、project2-2 的同一份程序，一字未改）。
srun --gpus-per-node=1 --kill-on-bad-exit=1 "$SLURM_SUBMIT_DIR/docker_run.sh"
