#!/bin/bash
# =====================================================================
# 翻译层：把"MPI 体系"设置的变量，翻译成 allreduce_bench.py 需要的 torchrun 标准变量，然后启动它。
#
# allreduce_bench.py（与 project2-1 完全相同的一份拷贝）只认 RANK / WORLD_SIZE / LOCAL_RANK /
# MASTER_ADDR / MASTER_PORT。mpirun 和 srun --mpi=pmix 起进程时设的是别的名字，所以在两者之间放这一个小脚本：
# 换发起方式，只改这里，不改 Python 程序。
#
# 翻译规则（"谁设了就用谁"，先 Open MPI 的，再 PMIx / Slurm 的）：
#   RANK        OMPI_COMM_WORLD_RANK        mpirun 设；
#               PMIX_RANK                   mpirun 和 srun --mpi=pmix 都设（探测作业里实测）。
#               注意不能用 SLURM_PROCID：mpirun 下它是启动 orted 的那个任务的编号，两个 rank 都是 0。
#   WORLD_SIZE  OMPI_COMM_WORLD_SIZE        mpirun 设；
#               SLURM_NTASKS                srun 设（PMIx 没有直接给总数的变量）。
#   LOCAL_RANK  OMPI_COMM_WORLD_LOCAL_RANK  mpirun 设；
#               SLURM_LOCALID               srun 设。
# MASTER_ADDR / MASTER_PORT 不在这里算：由 bench.sbatch 导出，再经 mpirun -x 或 srun 的默认继承传进来。
# =====================================================================
set -eu

export RANK="${OMPI_COMM_WORLD_RANK:-${PMIX_RANK:?缺少 rank：既没有 OMPI_COMM_WORLD_RANK 也没有 PMIX_RANK，不是由 mpirun 或 srun --mpi=pmix 启动的}}"
export WORLD_SIZE="${OMPI_COMM_WORLD_SIZE:-${SLURM_NTASKS:?缺少总进程数：既没有 OMPI_COMM_WORLD_SIZE 也没有 SLURM_NTASKS}}"
export LOCAL_RANK="${OMPI_COMM_WORLD_LOCAL_RANK:-${SLURM_LOCALID:?缺少本地编号：既没有 OMPI_COMM_WORLD_LOCAL_RANK 也没有 SLURM_LOCALID}}"

# 一行翻译记录，写进日志，方便核对（每个 rank 一行）
echo "[mpi_env] host=$(hostname) RANK=$RANK WORLD_SIZE=$WORLD_SIZE LOCAL_RANK=$LOCAL_RANK MASTER=${MASTER_ADDR:-?}:${MASTER_PORT:-?}" >&2

# exec：让本脚本被 python3 替换，这样启动器看到的退出码就是 Python 程序的退出码
exec python3 "$(dirname "$0")/allreduce_bench.py"
