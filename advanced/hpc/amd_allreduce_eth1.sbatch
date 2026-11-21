#!/bin/bash
# ============================================================================
# 实验②（eth1 对照组）：与实验①（fabric 组）完全相同的程序、GPU 数、启动方式，
# 只有跨节点传输不同——禁用 RDMA，NCCL 走 eth1（VPC TCP）。
#   GPU：物理 0/1/2/3（socket0，Slurm 默认首选，无需占位）
# 设计意图：单变量对照——fabric 组的 163 GB/s 里有多少来自"传输层"就靠这组量出来。
# 其余注释见 amd_allreduce_fabric.sbatch（结构完全相同）。
# ============================================================================
#SBATCH -J amd-ar-eth1
#SBATCH -p amd
#SBATCH -N2 --ntasks-per-node=1
#SBATCH --gpus-per-node=4 --cpus-per-gpu=8
#SBATCH --gres-flags=enforce-binding --mem-bind=local
#SBATCH -t 20:00
#SBATCH -o /mnt/ds/hpc/logs/%x-%j.out

# ---------------- NCCL 传输层：对照组只有两个变量 ----------------
export NCCL_IB_DISABLE=1             # 禁用 IB/RDMA——跨节点只剩 TCP 一条路（本实验的核心开关）
export NCCL_SOCKET_IFNAME=eth1       # 通信与 bootstrap 都走 VPC eth1
                                     #（MI325 上 eth1 无前缀歧义；B300 上要写 "=eth1"，见 b300 版注释）
export NCCL_DEBUG=INFO               # 核实"真的走的是 NET/Socket"靠这行日志

export MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))   # 同机并发错开端口（见 fabric 版注释）

# ---------------- 第一步：核实物理卡 ----------------
srun bash -c 'g=""; for r in 129 137 145 153 161 169 177 185; do
  (exec 3<>/dev/dri/renderD$r) 2>/dev/null && g="$g renderD$r"; done
  echo "[$SLURM_NODEID] $(hostname): ROCR=$ROCR_VISIBLE_DEVICES 物理=$g 核=$(taskset -cp $$ | sed "s/.*: //")"'

# ---------------- 第二步：srun 铺 torchrun，静态会合 ----------------
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
MASTER_ADDR=$(getent hosts "$FIRST" | awk '{print $1}')
export MASTER_ADDR
srun bash -c 'exec /opt/torch-2.14.1/bin/torchrun \
  --nnodes=$SLURM_NNODES --nproc-per-node=4 \
  --node-rank=$SLURM_NODEID --master-addr=$MASTER_ADDR --master-port=$MASTER_PORT \
  /mnt/ds/hpc/torch_allreduce_roce.py'
