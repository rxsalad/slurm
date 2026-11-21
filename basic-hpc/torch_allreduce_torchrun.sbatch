#!/bin/bash
#SBATCH -J torch-run
#SBATCH -N3 --ntasks-per-node=1
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out
# 形态 ②：srun 只铺到"每节点一个 torchrun"，本机进程发射交给 torchrun（c10d 会合）
FIRST=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
srun torchrun --nnodes=$SLURM_NNODES --nproc-per-node=1 \
     --rdzv-backend=c10d --rdzv-endpoint=$FIRST:29510 \
     /mnt/rs-nyc2-slurm/hpc/torch_allreduce_univ.py
