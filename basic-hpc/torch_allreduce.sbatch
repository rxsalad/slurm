#!/bin/bash
#SBATCH -J torch-ar
#SBATCH -N3 --ntasks-per-node=1
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out
# 3 节点各 1 进程；gloo 自己通信，不需要 --mpi=pmix（不是 MPI 程序）
srun python3 /mnt/rs-nyc2-slurm/hpc/torch_allreduce.py
