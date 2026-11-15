#!/bin/bash
# =====================================================================
# 作用：依次提交 3 个作业，分别申请 1、2、3 个 CPU 节点，各跑一次 all_reduce 测试。
# 用法：在 Host 上执行   bash run_all.sh
#
# 这个脚本只负责"提交"，提交完立刻返回，作业由 Slurm 排队、分配节点后再执行：
#     run_all.sh  --sbatch-->  allreduce.sbatch  --srun-->  allreduce_bench.py
#     （本文件）               （作业脚本）                 （测试程序）
# 每个作业的输出在 logs/allreduce-<作业号>.out。
# =====================================================================

# 先切到本脚本所在的目录，这样后面的相对路径（allreduce.sbatch、logs/）从哪里调用都对。
# 这一行是 bash 的写法，和 Slurm 无关：
#   $0          本脚本自己的路径（bash 自带变量）
#   dirname     取出路径中的目录部分（Linux 标准命令）
#   $(...)      命令替换，把括号里命令的输出当作值
# 对比：allreduce.sbatch 是交给 Slurm 执行的，Slurm 会把它复制到别处运行，那里的 $0 不再指向原目录，
# 所以 allreduce.sbatch 里改用 Slurm 提供的环境变量 SLURM_SUBMIT_DIR 来回到这个目录。
cd "$(dirname "$0")"

# 创建日志目录。必须在提交之前建好：作业脚本里写的是 --output=logs/allreduce-%j.out，
# 目录不存在时作业会直接失败，而且没有任何日志可以排查。
mkdir -p logs

# prev 记录"上一个作业的作业号"。第一轮还没有上一个作业，所以先设为空。
prev=""

# 循环三次，n 依次取 1、2、3，对应申请的节点数。
for n in 1 2 3; do
  # 下面这条命令的结构是：  sbatch [选项...] 脚本文件
  #   - 最后的 allreduce.sbatch 是"脚本文件名"（不是选项），是要提交的作业脚本；
  #   - 它前面都是选项：
  #       -N $n           申请 n 个节点。命令行上写了就以它为准，会覆盖脚本里 #SBATCH --nodes=1 的默认值，
  #                       所以同一个脚本可以通过 -N 1/2/3 跑出三种规模。
  #       --parsable      让 sbatch 只输出作业号（默认会输出 "Submitted batch job 123"），方便存进变量。
  #       --dependency=afterany:<作业号>
  #                       等指定作业"结束"（afterany：不管成功还是失败）后才开始本作业。
  #                       这样三个作业按顺序一个个跑，不会同时占用网络，互相影响测量结果。
  #       ${prev:+...}    bash 语法：prev 非空才展开成后面的内容。
  #                       第一轮 prev 为空，整个 --dependency 选项消失（第一个作业不用等任何作业）；
  #                       第二轮起 prev 是上一个作业号，就变成 --dependency=afterany:<上一个作业号>。
  # $(...) 把 sbatch 输出的作业号赋给 prev，供下一轮使用。
  prev=$(sbatch --parsable ${prev:+--dependency=afterany:$prev} -N $n allreduce.sbatch)
  echo "N=$n jobid=$prev"
done

# 提示后续怎么看：squeue 查看排队/运行状态；作业结束后，结果在对应的日志文件末尾。
echo "查看: squeue ;  结果: tail logs/allreduce-<jobid>.out"
