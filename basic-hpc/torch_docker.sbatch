#!/bin/bash
#SBATCH -J torch-docker
#SBATCH -N3 --ntasks=3
#SBATCH -o /mnt/rs-nyc2-slurm/hpc/slurm-%j.out
# 容器形态：srun 铺到"每节点一个 docker run"，容器里跑 8.2 的 univ 脚本。
# 三个容器特有的处理：
#   --network host  —— 容器共享宿主机网络栈（bridge 的 NAT 下，MASTER_ADDR 会合端口不可达）
#   -e SLURM_PROCID  —— 不带值的 -e 从 docker client 环境"转发"该变量；client 是 srun 的
#                       task，所以每个容器拿到的是自己那个 task 的 PROCID
#   MASTER_ADDR 在脚本层算好传入 —— 容器里没有 scontrol（8.2 的脚本依赖它）
FIRST=$(scontrol show hostnames $SLURM_JOB_NODELIST | head -n1)
srun docker run --rm --network host \
  -v /mnt/rs-nyc2-slurm:/mnt/rs-nyc2-slurm \
  -e SLURM_PROCID -e SLURM_NTASKS -e MASTER_ADDR=$FIRST -e MASTER_PORT=29500 \
  torch-cpu sh -c 'export RANK=$SLURM_PROCID WORLD_SIZE=$SLURM_NTASKS; \
                   exec python3 /mnt/rs-nyc2-slurm/hpc/torch_allreduce_univ.py'
