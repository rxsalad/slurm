#!/bin/bash
# =====================================================================
# 作用：依次提交 5 个作业，覆盖 project2-2 的全部内容（串行，不互相干扰）：
#     hello  N=2、N=3   第一部分：mpirun 与 srun --mpi=pmix 发起最小 MPI 程序
#     bench  N=2、N=3   第二部分：两种方式发起 NCCL 的 allreduce_bench.py（经 mpi_env.sh 翻译变量）
#     negative N=2      反面例子：pmi2、不带 --mpi、ssh 三种预期失败的方式
# 用法：在 Host 上执行   bash run_all.sh
# 每个作业的输出在 logs/<hello|bench|negative>-<作业号>.out。
# =====================================================================

cd "$(dirname "$0")"
mkdir -p logs

prev=""
submit() {                      # submit <脚本> <节点数>：串行提交（--dependency=afterany 等上一个作业结束，不管成败）
  prev=$(sbatch --parsable ${prev:+--dependency=afterany:$prev} -N "$2" "$1")
  echo "$1 N=$2 jobid=$prev"
}

submit hello.sbatch 2
submit hello.sbatch 3
submit bench.sbatch 2
submit bench.sbatch 3
submit negative.sbatch 2

echo "查看: squeue ;  结果: cat logs/<hello|bench|negative>-<jobid>.out"
