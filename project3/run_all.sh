#!/bin/bash
# =====================================================================
# 作用：先提交一个"拉镜像"的作业，再依次提交 3 个作业，分别申请 1、2、3 个 GPU 节点，各在容器里跑一次 NCCL all_reduce 测试。
# 用法：在 Host 上执行   bash run_all.sh
#       换镜像：        IMAGE=<镜像> bash run_all.sh
#       看 NCCL 日志：  NCCL_DEBUG=INFO bash run_all.sh
#
# 这个脚本只负责"提交"，提交完立刻返回，作业由 Slurm 排队、分配节点后再执行。四个作业的关系：
#
#   run_all.sh ──sbatch──▶ ① pull.sbatch        ──srun──▶ 在 3 个 GPU 节点上各 docker pull 一次
#              ──sbatch──▶ ② allreduce.sbatch -N 1 ┐
#              ──sbatch──▶ ③ allreduce.sbatch -N 2 ├─ 各自 srun ──▶ docker_run.sh ──docker run──▶ 容器里的 allreduce_bench.py
#              ──sbatch──▶ ④ allreduce.sbatch -N 3 ┘
#
# 四个作业用 --dependency=afterany 串行：①拉镜像在最前，②③④依次跑，不抢带宽、互不影响测量。
# 每个测试作业的输出在 logs/allreduce-<作业号>.out，拉镜像的输出在 logs/pull-<作业号>.out。
#
# 环境变量怎么传给各个作业：sbatch 默认把"提交时所在 shell 的环境"整个带进作业（--export=ALL）。
# 所以 `IMAGE=<镜像> bash run_all.sh` 里的 IMAGE、`NCCL_DEBUG=INFO bash run_all.sh` 里的 NCCL_DEBUG，
# 不需要在这里写任何转发代码，pull.sbatch、allreduce.sbatch、docker_run.sh 里直接读就行。
# =====================================================================

# 先切到本脚本所在的目录，这样后面的相对路径（pull.sbatch、allreduce.sbatch、logs/）从哪里调用都对。
# （bash 写法：$0 是本脚本路径，dirname 取目录部分；与 Slurm 无关）
cd "$(dirname "$0")"

# 创建日志目录。必须在提交之前建好：作业脚本里写的是 --output=logs/...，目录不存在时作业会直接失败，而且没有任何日志可以排查。
mkdir -p logs

# prev 记录"上一个作业的作业号"。第一次提交时还没有上一个作业，所以先设为空。
prev=""

# submit：提交一个作业，并让它等上一个作业结束后再开始。
#   用法：submit <脚本> [传给 sbatch 的其他选项...]
#   local script=$1; shift   第一个参数是脚本文件名；shift 之后，"$@" 就只剩其他选项（如 -N 2），原样交给 sbatch；
#   --parsable               让 sbatch 只输出作业号（默认会输出 "Submitted batch job 123"），存进 prev 供下一次使用；
#   --dependency=afterany:<上一个作业号>
#                            等上一个作业"结束"（不管成功还是失败）才开始本作业，所以四个作业串行；
#   ${prev:+...}             bash 语法：prev 非空才展开成后面的内容；第一次 prev 为空，整个 --dependency 选项消失；
#   为什么用 afterany 而不是 afterok：afterok 在上一个作业失败时，后面的作业会一直停在 PENDING
#                            （原因 DependencyNeverSatisfied），要手动 scancel；afterany 则无论如何都会继续，
#                            拉镜像失败时，后面的测试作业会因"本节点没有镜像"在 docker_run.sh 里立刻报错（退出码 2），现象更清楚。
submit() {
  local script=$1; shift
  prev=$(sbatch --parsable ${prev:+--dependency=afterany:$prev} "$@" "$script")
  echo "$script $* jobid=$prev"
}

# ---------------------------------------------------------------------
# ① 拉镜像：怎么做到"在所有 GPU 节点上各拉一份"
#
# run_all.sh 自己不拉镜像，只是提交 pull.sbatch。真正拉镜像的过程是：
#
#   1. pull.sbatch 的资源申请是 --partition=gpu --nodes=3 --ntasks-per-node=1。
#      gpu 分区一共只有 3 台节点（rs-nyc2-h100x1-[1-3]），所以"申请 3 个节点" = 申请了全部 GPU 节点。
#      Slurm 要等这 3 台都空闲才会启动这个作业（要么全部分到，要么继续排队）。
#      作业没有申请 GPU：拉镜像不需要，也就不会去抢 GPU。
#   2. 作业启动后，pull.sbatch 这个脚本只在第一个节点上运行（sbatch 的行为）。
#   3. 脚本里的 `srun docker pull "$IMAGE"` 才把命令"分发"到所有节点：
#      srun 在这个作业已分到的 3 个节点上各起 1 个任务（--ntasks-per-node=1），每个任务执行 docker pull。
#   4. 每个任务调用的是**本节点自己的** docker 守护进程，镜像下载并保存在**本节点的本地盘** /var/lib/docker 里。
#      镜像不会共享，所以必须在每个节点上各拉一次；3 个节点是**并发**拉取，互不等待。
#   5. 任务是以提交者（rshue）的身份运行的，能用 docker 是因为 rshue 在各节点的 docker 组里，
#      且 slurm.conf 设了 LaunchParameters=disable_send_gids，使作业带的是各节点本地的 docker 组
#      （见 basic-3-8vcpu-3-h100-concepts.md 第 5 节）。
#   6. 脚本最后再用一个 srun 在每个节点上打印 `docker image inspect` 的镜像 ID 和大小，便于核对 3 个节点的镜像一致。
#
# 实测（2026-11-15，作业 113）：3 个节点并发拉取，31 秒完成；sacct 里 113.0（docker）NTasks=3、节点 h100x1-[1-3]；
# 三个节点的镜像 ID 一致（sha256:924707fa…）。
#
# 这个做法的前提和局限：
#   - "所有 GPU 节点"靠的是 gpu 分区正好 3 台 + pull.sbatch 里写的 --nodes=3。以后分区里的节点增减，要同步改 pull.sbatch 的 --nodes；
#   - 如果有节点正被别的作业占着，拉镜像作业要等到 3 台都空闲才开始（所以把它放在最前面）；
#   - docker pull 是幂等的：镜像已经在某个节点上时，那个节点很快返回，不会重复下载；
#   - 想只在指定节点上拉，可以给 sbatch 加 --nodelist=<节点名>，并相应调整 --nodes。
# ---------------------------------------------------------------------
submit pull.sbatch

# ② ③ ④ 测试作业：分别申请 1、2、3 个节点。
#   -N $n  申请 n 个节点；命令行上写了就以它为准，覆盖 allreduce.sbatch 里 #SBATCH --nodes=1 的默认值，
#          所以同一个脚本可以跑出三种规模。
#   每个作业的 srun 会在分到的 n 个节点上各起一个 docker_run.sh，由它 docker run 起容器（镜像必须已经在节点上，所以排在 ① 之后）。
for n in 1 2 3; do
  submit allreduce.sbatch -N $n
done

# 提示后续怎么看：squeue 查看排队/运行状态；作业结束后，结果在对应的日志文件末尾。
echo "查看: squeue ;  结果: tail logs/allreduce-<jobid>.out"
