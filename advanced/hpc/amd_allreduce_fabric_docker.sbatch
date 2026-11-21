#!/bin/bash
# ============================================================================
# 实验⑤（fabric 容器组）：第 6 章实验①的容器形态——同一测量程序、同一 GPU/socket
# 选择（物理 4/5/6/7）、同一 NCCL 参数，只是程序跑在 rocm/pytorch 官方镜像里。
#   目的：对照宿主机形态（163 GB/s），验证"GPU + RDMA 透传给容器"这条路可用、代价多少。
#
# 传递方式（参照 DO 的 mi350x8/mi325x8 多节点测试文档 + medium-concepts 第 6 章透传技巧）：
#   GPU：  --device=/dev/kfd + 作业分到的 4 个 renderD（从探针结果动态生成，
#          不放行未分到的卡——容器不受 Slurm cgroup 约束，必须自己管门）+ --group-add video
#   RDMA： --device=/dev/infiniband（uverbs/rdma_cm 等 verbs 入口）+ --network host
#          （RoCE 的 GID/可达性都在宿主网络栈上，bridge 模式下 GID 指向容器内不存在的地址）
#   其余：--ipc host --shm-size（RCCL 跨进程共享内存）；--privileged：实测缺它时 RDMA 注册内存
#         报 ibv_reg_mr_iova2 Invalid argument（作业 50），参照文档补上；生产再评估去除
#   注意：不带值的 -e 从 docker client（= srun 任务）环境转发变量；续行符后不能写注释（会断行）
# ============================================================================
#SBATCH -J amd-ar-docker
#SBATCH -p amd
#SBATCH -N2 --ntasks-per-node=1
#SBATCH --gpus-per-node=4 --cpus-per-gpu=8
#SBATCH --gres-flags=enforce-binding --mem-bind=local
#SBATCH -t 30:00
#SBATCH -o /mnt/ds/hpc/logs/%x-%j.out

export MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))

# ---------------- 第一步：探针——本作业分到的物理卡（并生成 docker --device 列表） ----------------
# g 列出能 open 的 renderD（= cgroup 白名单 = 本作业分到的卡）；RDRAM_LIST 同时喂给 docker。
srun bash -c 'g=""; for r in 129 137 145 153 161 169 177 185; do
  (exec 3<>/dev/dri/renderD$r) 2>/dev/null && g="$g --device=/dev/dri/renderD$r" && p="$p renderD$r"; done
  echo "[$SLURM_NODEID] $(hostname): ROCR=$ROCR_VISIBLE_DEVICES 物理=$p 核=$(taskset -cp $$ | sed "s/.*: //")"
  echo "$g" > /tmp/gpu-devs.$SLURM_JOB_ID'      # 每节点各自生成本机的设备列表

# ---------------- 第二步：srun 每节点起一个容器，内跑 torchrun ----------------
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
MASTER_ADDR=$(getent hosts "$FIRST" | awk '{print $1}')
export MASTER_ADDR

srun bash -c 'DEVS=$(cat /tmp/gpu-devs.$SLURM_JOB_ID)
exec docker run --rm \
  --device=/dev/kfd $DEVS \
  --device=/dev/infiniband \
  --group-add video \
  --network host --ipc host --shm-size 16G \
  --cap-add=SYS_PTRACE --security-opt seccomp=unconfined --privileged \
  -v /mnt/ds/hpc:/work -w /work \
  -e ROCR_VISIBLE_DEVICES -e MASTER_ADDR -e MASTER_PORT \
  -e SLURM_NNODES -e SLURM_NODEID \
  -e NCCL_IB_HCA=mlx5_4,mlx5_5,mlx5_6,mlx5_7 \
  -e NCCL_IB_GID_INDEX=3 -e NCCL_CROSS_NIC=0 -e NCCL_IB_TC=104 \
  -e NCCL_SOCKET_IFNAME=eth1 -e NCCL_DEBUG=INFO \
  rocm/pytorch:rocm7.2.2_ubuntu24.04_py3.12_pytorch_release_2.7.1 \
  bash -c "rocm-smi --showuniqueid --csv 2>/dev/null | wc -l; exec torchrun \
    --nnodes=\$SLURM_NNODES --nproc-per-node=4 \
    --node-rank=\$SLURM_NODEID --master-addr=\$MASTER_ADDR --master-port=\$MASTER_PORT \
    /work/torch_allreduce_roce.py"'
