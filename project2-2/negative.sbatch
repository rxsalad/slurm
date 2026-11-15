#!/bin/bash
# =====================================================================
# 反面例子：本集群**不支持**的三种发起方式。它们**预期失败**，作业本身仍以 0 退出（失败是预期的结果）。
#     sbatch -N 2 negative.sbatch
# 用途：把失败的现象和报错原因留成可复现的记录。探测作业（2026-11-15）中它们的结果是：
#   - srun --mpi=pmi2   → 报错 "OMPI was not built with SLURM's PMI support"
#   - srun（不带 --mpi） → 同样的报错
#   - mpirun 经 ssh     → "Permission denied (publickey)"（节点之间没有免密 ssh）
# =====================================================================

#SBATCH --job-name=mpi-negative
#SBATCH --partition=gpu
#SBATCH --nodes=2
#SBATCH --ntasks-per-node=1
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G
#SBATCH --time=00:10:00
#SBATCH --output=logs/negative-%j.out

set -uo pipefail
cd "$SLURM_SUBMIT_DIR"
mpicc -O2 -o hello_mpi hello_mpi.c || { echo "编译失败"; exit 1; }
export OMPI_MCA_btl_tcp_if_include=eth1 OMPI_MCA_oob_tcp_if_include=eth1

run() {                         # 只记录退出码，不判成败：这三种本来就预期失败
  echo; echo "##### $1"; shift
  timeout 90 "$@" 2>&1; echo "[exit=$?]"
}

# 1. PMI2：Slurm 提供 PMI2 服务，但 Open MPI 编译时没带 PMI2 客户端（编译参数里没有 --with-pmi）
run "1. srun --mpi=pmi2（预期失败）" srun --mpi=pmi2 ./hello_mpi

# 2. 不带 --mpi：没有任何服务提供接线，Open MPI 发现被 srun 直接启动却找不到 PMI，直接退出
run "2. srun 不带 --mpi（预期失败）" srun ./hello_mpi

# 3. mpirun 经 ssh（plm rsh）：要求节点之间免密 ssh。BatchMode=yes 让它在没有密钥时立刻失败，而不是等密码；
#    关闭 known_hosts 检查，避免在 rshue 的 ~/.ssh/known_hosts 里留下记录
HOSTS=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | sed 's/$/:1/' | paste -sd,)
run "3. mpirun 经 ssh（预期失败）" mpirun --mca plm rsh \
    --mca plm_rsh_args "-o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null" \
    --host "$HOSTS" -np "$SLURM_NTASKS" ./hello_mpi

echo; echo "（以上三种预期失败；作业以 0 退出）"
exit 0
