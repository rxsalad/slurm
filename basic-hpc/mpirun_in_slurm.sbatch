#!/bin/bash
#SBATCH -N2 --ntasks-per-node=1
#SBATCH -J mpirun-test
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out
echo "batch 脚本运行在: $(hostname)"
mpirun --allow-run-as-root -np 2 --map-by node /mnt/rs-nyc2-slurm/hpc/mpi/hello
