#!/bin/bash
# 单节点 2 张 MI300X 的 all_reduce，GPU、CPU 核、内存对齐到同一个 NUMA。提交：sbatch /mnt/ds/project10/allreduce.sbatch
#SBATCH --job-name=allreduce
#SBATCH --partition=amd
#SBATCH --nodes=1
#SBATCH --ntasks=2                     # 2 个进程，各用 1 张 GPU
#SBATCH --gpus=2                       # 必须申请；不申请的作业看不到 GPU（ConstrainDevices）
#SBATCH --cpus-per-task=8
#SBATCH --sockets-per-node=1           # NUMA 对齐 ①：核只取自一个 socket（本机 1 个 socket = 1 个 NUMA）
#SBATCH --gres-flags=enforce-binding   # NUMA 对齐 ②：GPU 必须和核同 socket，凑不齐就排队
#SBATCH --mem=64G
#SBATCH --time=00:30:00
#SBATCH --output=/mnt/ds/project10/logs/allreduce-%j.out

set -euo pipefail
cd /mnt/ds/project10

export MASTER_ADDR=127.0.0.1                           # 单节点，进程组的会合地址用本机
export MASTER_PORT=$((20000 + SLURM_JOB_ID % 20000))   # 每个作业一个端口
export NCCL_SOCKET_IFNAME=eth1
export NCCL_IB_TC=104                                  # 约定：每次运行都设，并在结果里写明
export OMP_NUM_THREADS=8

# NUMA 对齐 ③：--cpu-bind=cores 把每个进程钉在自己的核上；--mem-bind=local 让内存分配在进程所在的 NUMA
# --gpus 和 --cpus-per-task 在 srun 里再写一遍，不依赖从 sbatch 继承
srun --gpus=2 --cpus-per-task=8 --cpu-bind=cores --mem-bind=local --kill-on-bad-exit=1 \
     /opt/torch-2.14.1/bin/python allreduce.py
