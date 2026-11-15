#!/bin/bash
# =====================================================================
# 在 3 个 GPU 节点上各拉一份镜像（每个节点各存一份，镜像在各节点的本地盘 /var/lib/docker 里）。
#     sbatch pull.sbatch                       （默认镜像）
#     IMAGE=<镜像> sbatch pull.sbatch          （换镜像）
# 一般由 run_all.sh 先提交它；之后的测试作业不会在作业里拉镜像（缺镜像时 docker_run.sh 直接报错）。
# docker pull 是幂等的：镜像已经在本节点时很快返回。镜像约 3.3 GB，首次拉取需要几十秒到几分钟。
# 不使用 GPU，所以没有申请 GPU。
# =====================================================================

#SBATCH --job-name=pull-image
#SBATCH --partition=gpu
#SBATCH --nodes=3               # 全部 3 个 GPU 节点
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G
#SBATCH --time=00:30:00
#SBATCH --output=logs/pull-%j.out

set -euo pipefail
cd "$SLURM_SUBMIT_DIR"

IMAGE="${IMAGE:-pytorch/pytorch:2.15.0-cuda13.2-cudnn9-runtime}"
echo "拉取镜像：$IMAGE  节点：$SLURM_JOB_NODELIST"

# srun 在每个节点各起一个任务，任务就是 docker pull。作业里能用 docker，是因为 slurm.conf 里设了
# LaunchParameters=disable_send_gids，作业带的是各节点本地的 docker 组（basic-3-8vcpu-3-h100-concepts.md 第 5 节）。
srun docker pull "$IMAGE"

# 拉完后各节点打印镜像 ID 和大小，便于核对三个节点的镜像一致。
srun bash -c 'echo "$(hostname): $(docker image inspect "$0" --format "{{.Id}} {{.Size}} bytes")"' "$IMAGE"
