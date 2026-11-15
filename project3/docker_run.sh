#!/bin/bash
# =====================================================================
# 每个节点上由 srun 起一份：在容器里运行 allreduce_bench.py。
#
# 这个脚本做三件事（容器化后，Slurm 管不到的部分要靠它补）：
#   1. 翻译层：把 Slurm 给的变量（SLURM_PROCID 等）翻译成 allreduce_bench.py 认的标准变量
#      （RANK / WORLD_SIZE / LOCAL_RANK），通过 docker run -e 传进容器；
#   2. 用 docker run 起容器，并把 Slurm 分到的那块 GPU 显式传给 docker；
#   3. 清理：作业被 scancel 或超时时，容器不会随作业 cgroup 一起消失（docker 守护进程在作业 cgroup 之外），
#      所以要捕获 TERM，主动 docker stop。
#
# 由 allreduce.sbatch 里的 srun 调用，不要手动运行。环境变量 IMAGE 指定镜像（默认见下）。
# 每个参数的来由见 basic-project3.md 第 3 节。
# =====================================================================
set -eu

IMAGE="${IMAGE:-pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime}"

# Slurm 分到的 GPU 编号。docker 守护进程不受作业的设备隔离（ConstrainDevices）约束：
# 不显式指定的话，docker run --gpus all 能看到节点上所有 GPU，包括别人作业的。所以必须把 Slurm 分的那块传给 docker。
: "${CUDA_VISIBLE_DEVICES:?错误：没有 CUDA_VISIBLE_DEVICES，说明作业没有向 Slurm 申请到 GPU（缺 --gpus-per-node？）}"

# 镜像必须已经在本节点上（每个节点各存一份）。没有的话直接报错，不要在作业里悄悄拉几个 GB。
if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  echo "错误：本节点没有镜像 $IMAGE ，请先运行 pull.sbatch（sbatch -N 3 pull.sbatch）" >&2
  exit 2
fi

# 容器名带作业号和 rank，便于 docker stop 精确定位，也便于排查残留容器。
name="allreduce-${SLURM_JOB_ID}-${SLURM_PROCID}"

# 被 scancel / 超时终止时，Slurm 会给本脚本发 TERM；脚本收到后停掉容器，不留残留。
# 只有容器放在后台、脚本用 wait 等它，bash 才会在等待期间及时执行 trap（前台命令跑完之前不执行）。
stopped=0
trap 'stopped=1; docker stop -t 5 "$name" >/dev/null 2>&1 || true' TERM INT

echo "[docker_run] host=$(hostname) name=$name image=$IMAGE GPU=$CUDA_VISIBLE_DEVICES RANK=$SLURM_PROCID WORLD_SIZE=$SLURM_NTASKS LOCAL_RANK=$SLURM_LOCALID MASTER=${MASTER_ADDR:-?}:${MASTER_PORT:-?}" >&2

# docker run 的参数：
#   --rm                    容器退出后自动删除；
#   --name                  见上；
#   --gpus "device=…"       只给容器 Slurm 分的那块卡（本集群 Docker 29 内置 --gpus，不需要注册 nvidia runtime）；
#   --network=host          容器与宿主机共用网络。多节点 NCCL 靠节点间的内网（eth1）通信，MASTER_ADDR 也是宿主机的内网 IP，
#                           用默认的桥接网络就连不上；
#   --ipc=host              共享宿主机的 IPC / 共享内存（NCCL 和 PyTorch 的常规要求）；
#   --ulimit memlock=-1 …   取消锁定内存和栈大小的限制（NCCL 的常规建议；本集群走 TCP，没有做"不加会怎样"的对照）；
#   -v 项目目录:/work:ro    把项目目录（在 NFS 上，各节点都有）只读挂进容器；容器里的 root 对 NFS 只读，不会写出 root 属主的文件；
#   -e RANK=…               翻译层：Slurm 变量 → 标准变量。-e 后面带值的是在这里（宿主机、每个任务各自）求值的；
#   -e NAME（不带值）        把本脚本环境里已有的同名变量原样传进容器（MASTER_*、NCCL_* 等由 allreduce.sbatch 导出）。
docker run --rm --name "$name" \
  --gpus "device=$CUDA_VISIBLE_DEVICES" \
  --network=host --ipc=host \
  --ulimit memlock=-1 --ulimit stack=67108864 \
  -v "$SLURM_SUBMIT_DIR":/work:ro -w /work \
  -e RANK="$SLURM_PROCID" -e WORLD_SIZE="$SLURM_NTASKS" -e LOCAL_RANK="$SLURM_LOCALID" \
  -e MASTER_ADDR -e MASTER_PORT \
  -e NCCL_SOCKET_IFNAME -e NCCL_IB_TC -e NCCL_DEBUG -e OMP_NUM_THREADS \
  "$IMAGE" python allreduce_bench.py &
pid=$!

# 等容器结束。wait 的返回值就是 docker run 的退出码（docker run 会把容器里程序的退出码传出来），
# 直接作为本脚本的退出码，srun 据此判断成败。
set +e
wait "$pid"
rc=$?
if [ "$stopped" = 1 ]; then
  wait "$pid" 2>/dev/null     # 被信号打断过：等 docker run 真正退出
  exit 143
fi
exit $rc
