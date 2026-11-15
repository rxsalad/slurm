#!/bin/bash
# =====================================================================
# 第一部分：用两种受支持的方式发起同一个最小 MPI 程序，对比各自设了哪些"我是第几个"变量。
#     sbatch -N 2 hello.sbatch        （一般由 run_all.sh 调用）
#
# 同一个作业里依次做：
#   1. mpirun    —— mpirun 通过 Slurm（plm slurm）在每个节点起一个 orted 守护进程，再由它们起 rank；
#   2. srun --mpi=pmix —— srun 直接起 rank，每个 rank 是一个 Slurm 任务，靠 slurmstepd 里内嵌的 PMIx 服务接线。
# 原理见 basic-concepts.md 第 3 节；每一步的退出码都会打印，任何一步失败，整个作业以非 0 退出。
#
# 本程序不用 GPU，所以没有申请 GPU。
# =====================================================================

#SBATCH --job-name=mpi-hello
#SBATCH --partition=gpu
#SBATCH --nodes=2               # 默认值，提交时的 -N 会覆盖
#SBATCH --ntasks-per-node=1     # 每节点 1 个 rank
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G
#SBATCH --time=00:10:00
#SBATCH --output=logs/hello-%j.out

set -uo pipefail                # 不用 -e：某一种方式失败时，后面的方式还要继续试
cd "$SLURM_SUBMIT_DIR"

# 编译：mpicc 是 Open MPI 的编译器包装。计算节点上有（head 上没有），所以在作业里编译。
mpicc -O2 -o hello_mpi hello_mpi.c || { echo "编译失败"; exit 1; }
export HELLO_ENV=1              # 让程序额外列出各 rank 的 PMIX_* 等变量

# Open MPI 的网卡：与 gloo / NCCL 一样，指定内网网卡 eth1。探测作业里不设也能跑通（2 节点），
# 这里设上是预防（3 节点、多 rank 时未测）。
export OMPI_MCA_btl_tcp_if_include=eth1
export OMPI_MCA_oob_tcp_if_include=eth1

fail=0
run() {                         # run "标题" 命令...：打印标题、运行（最多 90 秒）、打印退出码
  echo; echo "##### $1"; shift
  timeout 90 "$@" 2>&1; rc=$?
  echo "[exit=$rc]"
  [ $rc -eq 0 ] || fail=$((fail + 1))
}

# 方式 1：mpirun。-np 总 rank 数；--map-by ppr:1:node 每节点放 1 个 rank。
# 想看 mpirun 到底怎么去其他节点起进程（它调用的 srun 命令、参数）：提交时设 PLM_VERBOSE=1，
#     PLM_VERBOSE=1 sbatch -N 3 hello.sbatch
# 这会给 mpirun 加上 --mca plm_base_verbose 10，把进程发起模块（plm）的过程打印到日志里。输出很长，平时不开。
MPIRUN_EXTRA=""
[ -n "${PLM_VERBOSE:-}" ] && MPIRUN_EXTRA="--mca plm_base_verbose 10"
run "1. mpirun" mpirun $MPIRUN_EXTRA -np "$SLURM_NTASKS" --map-by ppr:1:node ./hello_mpi

# 方式 2：srun --mpi=pmix。不需要 -np，rank 数就是 srun 的任务数（--ntasks-per-node × 节点数）。
run "2. srun --mpi=pmix" srun --mpi=pmix ./hello_mpi

echo; echo "失败的方式数：$fail"
exit $fail
