#!/bin/bash
# =====================================================================
# 作用：依次提交 3 个作业，分别申请 1、2、3 个 GPU 节点，各用 torchrun 发起一次 NCCL all_reduce 测试。
# 用法：在 Host 上执行   bash run_all.sh
#       想看 NCCL 的详细日志（确认传输层等）：   NCCL_DEBUG=INFO bash run_all.sh
#
# 这个脚本只负责"提交"，提交完立刻返回，作业由 Slurm 排队、分配节点后再执行：
#     run_all.sh  --sbatch-->  allreduce.sbatch  --srun-->  torchrun  -->  allreduce_bench.py
#     （本文件）               （作业脚本）                 （每节点 1 个）    （测试程序，由 torchrun 起）
# 每个作业的输出在 logs/allreduce-<作业号>.out。
# 与 project2/run_all.sh 完全相同；区别在 allreduce.sbatch 里：用 srun + torchrun 发起，而不是 srun 直接起测试程序。
# =====================================================================

# 先切到本脚本所在的目录，这样后面的相对路径（allreduce.sbatch、logs/）从哪里调用都对。
# （bash 写法：$0 是本脚本路径，dirname 取目录部分；与 Slurm 无关，详见 project1/run_all.sh 的注释）
cd "$(dirname "$0")"

# 创建日志目录。必须在提交之前建好：目录不存在时作业会直接失败，而且没有任何日志可以排查。
mkdir -p logs

# prev 记录"上一个作业的作业号"。第一轮还没有上一个作业，所以先设为空。
prev=""

# 循环三次，n 依次取 1、2、3，对应申请的节点数（gpu 分区一共 3 台）。
for n in 1 2 3; do
  # sbatch [选项...] 脚本文件：
  #   -N $n                            申请 n 个节点，覆盖脚本里的 --nodes=1；
  #   --parsable                       只输出作业号，方便存进变量；
  #   --dependency=afterany:<作业号>   等上一个作业"结束"（不管成败）再开始，三个作业串行，
  #                                    不会同时占用网络，互相影响测量结果；
  #   ${prev:+...}                     bash 语法：prev 非空才展开；第一轮为空，--dependency 整个消失。
  prev=$(sbatch --parsable ${prev:+--dependency=afterany:$prev} -N $n allreduce.sbatch)
  echo "N=$n jobid=$prev"
done

# 提示后续怎么看：squeue 查看排队/运行状态；作业结束后，结果在对应的日志文件末尾。
echo "查看: squeue ;  结果: tail logs/allreduce-<jobid>.out"
