#!/bin/bash
# ============================================================================
# 实验③（B300 eth1 组）：nvidia 分区版的实验②。
#   节点：b300x8-1 / -2   GPU：物理 0/1/2/3（socket0 默认首选）
#   跨节点传输：eth1 TCP——b300x8-2 的宿主机不在 fabric 上（1.3），eth1 本来就是
#   这对节点唯一的跨节点通道，本实验量出它的实际上限（~1.5 GB/s，见 6.8 归因）。
# 其余注释见 amd_allreduce_fabric.sbatch（结构相同）。
# ============================================================================
#SBATCH -J b300-ar-eth1
#SBATCH -p nvidia                    # B300 两台；torch venv 用 CUDA 版（/opt/torch-2.15.0）
#SBATCH -N2 --ntasks-per-node=1
#SBATCH --gpus-per-node=4 --cpus-per-gpu=8
#SBATCH --gres-flags=enforce-binding --mem-bind=local
#SBATCH -t 20:00
#SBATCH -o /mnt/ds/hpc/logs/%x-%j.out

# ---------------- NCCL 传输层 ----------------
export NCCL_IB_DISABLE=1             # 禁用 RDMA（本组没有可用的跨节点 RDMA）
export NCCL_SOCKET_IFNAME="=eth1"    # ⚠️ "=" 前缀 = 精确匹配，只选 eth1。
                                     # B300 的 fabric 口叫 eth10-17：裸写 eth1 是前缀匹配，会把它们
                                     # 全带上 → VRF 口 bind 失败（作业 32 的失败根因）；
                                     # ^ 排除法也是前缀匹配（eth1 会把自己排掉）且条目数超 ~16 项失效。
export NCCL_MIN_NCHANNELS=16 NCCL_MAX_NCHANNELS=16   # 对照实验用：强制通道数与 RCCL 相同
                                     #（实测不改变带宽；1.5 GB/s 归因于 sfo2 实验室网络环境，见 6.8）
export NCCL_DEBUG=INFO

export MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))   # 同机并发错开端口

# ---------------- 第一步：核实物理卡（NVIDIA 版探测） ----------------
# nvidia-smi -L 只列出 cgroup 放行的卡（带 UUID，可对照物理编号）；CUDA_VISIBLE_DEVICES
# 是作业内相对编号，分不出物理卡。
srun bash -c 'echo "[$SLURM_NODEID] $(hostname): CUDA=$CUDA_VISIBLE_DEVICES $(nvidia-smi -L | paste -sd" ") 核=$(taskset -cp $$ | sed "s/.*: //")"'

# ---------------- 第二步：srun 铺 torchrun，静态会合 ----------------
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
MASTER_ADDR=$(getent hosts "$FIRST" | awk '{print $1}')
export MASTER_ADDR
srun bash -c 'exec /opt/torch-2.15.0/bin/torchrun \
  --nnodes=$SLURM_NNODES --nproc-per-node=4 \
  --node-rank=$SLURM_NODEID --master-addr=$MASTER_ADDR --master-port=$MASTER_PORT \
  /mnt/ds/hpc/torch_allreduce_roce.py'
