#!/bin/bash
# ============================================================================
# 实验①（fabric 组）：AMD 2 节点 × 8 rank 的 16 GiB AllReduce，NCCL 走 RoCE。
#   GPU：物理 4/5/6/7（socket1）   RDMA：eth6-9 = mlx5_4-7（socket1 的 4 条 fabric）
# 与实验②（eth1 组）共用同一个测量程序，只有 NCCL 传输层不同——单变量对照。
# ============================================================================
#SBATCH -J amd-ar-fab                 # 作业名（日志文件名 %x 用它）
#SBATCH -p amd                        # 分区：两台 MI325（-p amd 自动圈定节点池）
#SBATCH -N2 --ntasks-per-node=1        # 2 个节点、每节点 1 个 srun 任务（= 1 个 torchrun）
#SBATCH --gpus-per-node=4             # 每节点 4 张卡（8 rank ÷ 2 节点）
#SBATCH --cpus-per-gpu=8              # 每卡配 8 核（NCCL 进程线程 + 数据加载余量）
#SBATCH --gres-flags=enforce-binding  # 强制"卡与核同 socket"（gres.conf 的 Cores= 生效）
#SBATCH --mem-bind=local              # 内存也绑到核所在 NUMA——四环对齐的最后一环
#SBATCH -t 20:00                      # 时限（含排队后运行不超过 20 分钟）
#SBATCH -o /mnt/ds/hpc/logs/%x-%j.out # 日志：作业名-作业号.out，放共享存储 head 直接看

# ---------------- NCCL 传输层：本实验的全部"实验变量"都在这几个环境变量 ----------------
export NCCL_IB_HCA=mlx5_4,mlx5_5,mlx5_6,mlx5_7   # 只允许 socket1 的 4 块 fabric 网卡（eth6-9，
                                                 # 与 GPU 4-7 同 NUMA；不写则 NCCL 可能把流量
                                                 # 走到损坏的 eth5 对应 HCA 或跨 NUMA）
export NCCL_IB_GID_INDEX=3          # RoCE 场景选 GID：3 = 本口 IPv6 fd02 表里的 RoCE v2 项
                                    #（查法：cat /sys/class/infiniband/mlx5_4/ports/1/gid_attrs/types/*）
export NCCL_CROSS_NIC=0             # rail-optimized：一个 rank 全程固定用一块网卡（默认 2 允许换）
export NCCL_IB_TC=104               # 团队约定：RDMA 流量类型 104（交换机侧 QoS 识别用），任何 NCCL 运行都设
export NCCL_SOCKET_IFNAME=eth1      # bootstrap/store 走 VPC（MI325 的 fabric 口是 eth2-9，eth1 前缀无歧义）
export NCCL_DEBUG=INFO              # 打印 NET/IB、HCA 选择——核实"真的走了 RoCE"就靠这行日志

# 会合端口：两个实验同机并发时写死 29500 会 EADDRINUSE（实测作业 37），按作业号错开
export MASTER_PORT=$((29500 + SLURM_JOB_ID % 100))

# ---------------- 第一步：核实物理卡（实验诚信的关键，见 6.5 的坑②） ----------------
# Slurm 不能点名 GPU——"分到 4/5/6/7"要靠占位作业（或先提 eth1 组占走 socket0）实现，
# 作业开头用 open 探测打印实际分到的物理 renderD 与核，跑完核对日志。
# 注：MI325 的 renderD129/137/145/153 = GPU 0-3（socket0），161/169/177/185 = GPU 4-7（socket1）。
srun bash -c 'g=""; for r in 129 137 145 153 161 169 177 185; do
  (exec 3<>/dev/dri/renderD$r) 2>/dev/null && g="$g renderD$r"; done
  echo "[$SLURM_NODEID] $(hostname): ROCR=$ROCR_VISIBLE_DEVICES 物理=$g 核=$(taskset -cp $$ | sed "s/.*: //")"'

# ---------------- 第二步：srun 铺 torchrun（每节点 1 个），静态会合 ----------------
# MASTER_ADDR 取分配的首节点内网 IP（/etc/hosts 已指向 VPC 地址，getent 解析）。
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
MASTER_ADDR=$(getent hosts "$FIRST" | awk '{print $1}')
export MASTER_ADDR

# --node-rank 必须在每个节点上各自求值（$SLURM_NODEID），所以套 bash -c 单引号；
# torchrun 的环境契约：它给每个 worker 注入 RANK/WORLD_SIZE/LOCAL_RANK（程序读这些）。
srun bash -c 'exec /opt/torch-2.14.1/bin/torchrun \
  --nnodes=$SLURM_NNODES --nproc-per-node=4 \
  --node-rank=$SLURM_NODEID --master-addr=$MASTER_ADDR --master-port=$MASTER_PORT \
  /mnt/ds/hpc/torch_allreduce_roce.py'
