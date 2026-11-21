#!/bin/bash
# ============================================================================
# 实验⑥（pyxis+enroot 容器组）：第 7 章实验⑤（docker 透传）的同题替代——同一测量
# 程序、同一 GPU/socket 选择、同一 NCCL 参数，程序跑在 Pyxis+Enroot 容器里。
#   目的：验收 advanced-roce 7.4 的迁移标准——"同实验 ≥163 GB/s 且不需要透传清单"。
#
# 与 docker 版的本质差异：容器进程在 slurmstepd 作业进程树内 →
#   - cgroup 设备白名单直接生效：不用 --device 传设备文件、不用探针把 renderD 翻译成
#     物理索引（Slurm 注入的相对编号 ROCR 在 cgroup 内枚举出来就是分到的卡）
#   - ulimit（memlock）从 slurmd 继承：不用 --privileged / --ulimit
#   - 网络在宿主栈：不用 --network host
# 探针保留为证据（核物理卡与核落点），但不再生成 docker 参数。
# ============================================================================
#SBATCH -J amd-ar-pyxis1
#SBATCH -p amd
#SBATCH -N2 --ntasks-per-node=1
#SBATCH --gpus-per-node=4 --cpus-per-gpu=8
#SBATCH --gres-flags=enforce-binding --mem-bind=local
#SBATCH -t 30:00
#SBATCH -o /mnt/ds/hpc/logs/%x-%j.out

# NCCL 参数与第 6/7 章 fabric 组完全一致（环境变量随作业继承进容器，无需 -e 逐个转发）
export MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))
export NCCL_IB_HCA=mlx5_4,mlx5_5,mlx5_6,mlx5_7
export NCCL_IB_GID_INDEX=3 NCCL_CROSS_NIC=0 NCCL_IB_TC=104
export NCCL_SOCKET_IFNAME=eth1 NCCL_DEBUG=INFO

# ---------------- 第一步：探针——物理卡凭据（open 探测，纯证据，不再生成容器参数） ----------------
srun bash -c 'p=""; for r in 129 137 145 153 161 169 177 185; do
  (exec 3<>/dev/dri/renderD$r) 2>/dev/null && p="$p renderD$r"; done
  echo "[$SLURM_NODEID] $(hostname): ROCR=$ROCR_VISIBLE_DEVICES 物理=$p 核=$(taskset -cp $$ | sed "s/.*: //")"'

# ---------------- 第二步：srun 每节点起一个 enroot 容器，内跑 torchrun ----------------
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
MASTER_ADDR=$(getent hosts "$FIRST" | awk '{print $1}')
export MASTER_ADDR

srun --container-image=/root/rocm-torch.sqsh \
     --container-name=ar-pyxis-$SLURM_JOB_ID \
     --container-mounts=/opt/torch-2.14.1:/opt/torch-2.14.1,/mnt/ds/hpc:/work \
     --container-workdir=/work \
     bash -c 'exec /opt/torch-2.14.1/bin/torchrun \
       --nnodes=$SLURM_NNODES --nproc-per-node=4 \
       --node-rank=$SLURM_NODEID --master-addr=$MASTER_ADDR --master-port=$MASTER_PORT \
       /work/torch_allreduce_roce.py'
