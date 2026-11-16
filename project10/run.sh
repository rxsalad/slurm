#!/bin/bash
# 在 head 上以 root 运行：提交 allreduce 作业，等它们结束，再打印状态和日志。
#   bash /mnt/ds/project10/run.sh        # 提交 1 个作业
#   bash /mnt/ds/project10/run.sh 4      # 同时提交 4 个（每个 2 张 GPU，8 张卡正好用完）
N=${1:-1}
cd /mnt/ds/project10

# 日志目录必须在提交前存在；刚创建的目录，共享存储要约 5 秒计算节点才看得见
[ -d logs ] || { mkdir logs; sleep 10; }

IDS=""
for ((k = 0; k < N; k++)); do IDS="$IDS $(sbatch --parsable allreduce.sbatch)"; done
echo "已提交作业:$IDS"

J=$(echo $IDS | tr ' ' ',')
while [ -n "$(squeue -h -j $J)" ]; do sleep 3; done     # 等所有作业结束
sleep 8                                                  # 日志在共享存储上，等目录缓存刷新

sacct -j $J -X -o JobID,State,ExitCode,Start,End,Elapsed
for id in $IDS; do
    echo "--- job $id"
    grep -vE "UserWarning|_conversion|^$" logs/allreduce-$id.out
done
