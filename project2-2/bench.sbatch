#!/bin/bash
# =====================================================================
# 第二部分：用 MPI 体系的两种方式，发起 project2-1 的 allreduce_bench.py（NCCL，不改一行 Python）。
#     sbatch -N 2 bench.sbatch        （一般由 run_all.sh 调用）
#
# 本脚本的目的是看清"任务是怎么被创建出来的"，不关注带宽。
#
# allreduce_bench.py 本身不是 MPI 程序（不调用 MPI_Init），GPU 之间的通信靠 NCCL；
# MPI 在这里只充当"启动器"，负责把进程起起来。两种启动方式：
#   方式 1  mpirun            —— 由 Open MPI 的 mpirun 通过 Slurm 起守护进程 orted，再由 orted 起 rank；
#   方式 2  srun --mpi=pmix   —— 由 srun 直接起 rank，每个 rank 就是一个 Slurm 任务。
# 两种方式设置的"我是第几个"变量名与 torchrun 不同，由 mpi_env.sh 翻译成 RANK / WORLD_SIZE / LOCAL_RANK，
# 再交给 allreduce_bench.py。下面逐段说明两种方式运行时，系统（Slurm、Open MPI）各自做了什么。
# 概念与原理见 basic-concepts.md 第 2、4 节；与 project2 / project2-1 相同的部分：申请 GPU、NCCL 设置、MASTER_ADDR 的算法。
# =====================================================================

# ---------------------------------------------------------------------
# 一、提交时：Slurm 做了什么（对 sbatch 作业都一样，详见 basic-concepts.md 第 2.3 节）
#   sbatch 把本脚本和下面的 #SBATCH 资源申请交给 head 上的 slurmctld，作业进入队列（PENDING）；
#   调度器在 gpu 分区挑出满足条件的节点后，作业变 RUNNING，并在**第一个节点**上执行本脚本。
#   这时 Slurm 里只有一个"批处理 step"（sacct 里的 .batch），本脚本里的命令都跑在这个 step 里。
#   后面的 mpirun / srun 都是在这个已有的分配里再创建新的 step，不会重新排队。
# ---------------------------------------------------------------------
#SBATCH --job-name=mpi-bench
#SBATCH --partition=gpu
#SBATCH --nodes=2               # 默认值，提交时的 -N 会覆盖
#SBATCH --ntasks-per-node=1     # 每节点 1 个 rank；它决定下面的 SLURM_NTASKS = 节点数
#SBATCH --gpus-per-node=1       # 必须申请 GPU（本集群开了 ConstrainDevices，不申请就看不到卡）
#SBATCH --cpus-per-task=8
#SBATCH --mem=32G
#SBATCH --time=00:30:00
#SBATCH --output=logs/bench-%j.out

set -uo pipefail                # 不用 -e：某一种方式失败时，后面的方式还要继续试
cd "$SLURM_SUBMIT_DIR"

# ---------- MASTER_ADDR：rank 0 所在节点的内网 IP（与 project2 相同，原因见那里的注释） ----------
# 这是 allreduce_bench.py 自己的会合地址（PyTorch 的 TCPStore），与 MPI 的"接线"（PMIx）是两回事：
# 两种启动方式只负责把进程起起来并告诉它们编号，进程之间怎么连上，由 NCCL / PyTorch 自己用 MASTER_ADDR 决定。
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
export MASTER_ADDR=$(awk -v n="$FIRST" '$1 !~ /^127\./ && $2 == n {print $1; exit}' /etc/hosts)
BASE_PORT=$((20000 + SLURM_JOB_ID % 20000))   # 两种方式各用一个端口（BASE_PORT 和 +1），避免第二次连到上一次残留的连接

# ---------- NCCL 与线程设置（与 project2 相同） ----------
export NCCL_SOCKET_IFNAME=eth1
export NCCL_IB_TC=104           # 约定：任何 NCCL 运行都设，并在结果里写明
export NCCL_DEBUG=${NCCL_DEBUG:-WARN}
export OMP_NUM_THREADS=8
# Open MPI 自己的网卡（它在 TCP 上做进程间的控制通信和接线）：指定内网网卡 eth1。
# 探测作业里 2 节点不设也能跑通，这里设上是预防（3 节点不设是否可行未测）。
export OMPI_MCA_btl_tcp_if_include=eth1
export OMPI_MCA_oob_tcp_if_include=eth1

fail=0
run() {                         # run "标题" 命令...：打印标题、运行（最多 5 分钟）、打印退出码
  echo; echo "##### $1"; shift
  timeout 300 "$@" 2>&1; rc=$?
  echo "[exit=$rc]"
  [ $rc -eq 0 ] || fail=$((fail + 1))
}

# =====================================================================
# 方式 1：mpirun
# =====================================================================
# 运行 mpirun 时，系统依次做了什么：
#   ① mpirun 本身就是批处理脚本里的一个普通进程，跑在第一个节点上。此刻 Slurm 没有创建任何新 step；
#      Slurm 并不认识 "mpirun"，它只知道批处理 step 里有个进程在跑。
#   ② mpirun 从 Slurm 作业的环境（SLURM_JOB_NODELIST 等）得知分到了哪些节点，再按 -np 和 --map-by ppr:1:node
#      决定"每个节点放 1 个 rank"。
#   ③ 其他节点上没有守护进程，mpirun 就调用 srun（不是 ssh：Open MPI 在 Slurm 作业里自动选 plm slurm，优先级 75，
#      高于 rsh 的 10），在**除第一个节点以外的节点**上各起一个 orted（Open MPI 的守护进程）。实测的命令（作业 108，3 节点）：
#          srun --ntasks-per-node=1 --kill-on-bad-exit --mpi=none --external-launcher --nodes=2
#               --nodelist=rs-nyc2-h100x1-2,rs-nyc2-h100x1-3 --ntasks=2 orted -mca ess "slurm" ...
#               -mca orte_hnp_uri "…;tcp://10.100.0.4:33735"       ← mpirun 的回连地址：第一个节点的内网 IP + 随机端口
#      这一步 Slurm 创建了一个新 step，sacct 里名字叫 orted（作业 108 的 108.0，NTasks=2；作业 102 是 NTasks=1）；
#      第一个节点上的 orted 功能由 mpirun 自己承担，不单独成 step。
#      这条 srun 的额外参数由下面的 OMPI_MCA_plm_slurm_args 追加。orted 起来后会连回 mpirun 报到（见 basic-concepts.md 4.5）。
#   ④ 每个节点上的 orted（以及第一个节点上的 mpirun）内嵌一个 PMIx 服务端，负责本节点 rank 的"接线"：
#      fork 出 rank 进程，设置 OMPI_COMM_WORLD_RANK / OMPI_COMM_WORLD_SIZE / PMIX_RANK 等环境变量，
#      rank 之间交换地址也由 Open MPI 自己完成。**Slurm 不参与这一步。**
#   ⑤ rank 就是 orted 的子进程，在 orted 那个 step 的 cgroup 里运行。Slurm 只看到 orted，看不到 rank：
#      没有按 rank 的记账，--kill-on-bad-exit 之类的 Slurm 选项管不到 rank。
#      因此 rank 环境里的 SLURM_* 是 orted 那个 step 的值（实测：3 节点时 rank 1 的 SLURM_NTASKS=1、SLURM_PROCID=0），
#      不是 MPI 作业的值——所以 mpi_env.sh 取 rank 和总数时用 OMPI_COMM_WORLD_* / PMIX_RANK，不用 SLURM_*。
#   ⑥ rank 都结束后，orted 退出，srun 那个 step 结束，mpirun 返回；rank 非 0 退出时 mpirun 通常会终止整个作业并返回非 0。
#
# 本命令里的几个参数：
#   -np $SLURM_NTASKS         总 rank 数 = 节点数；
#   --map-by ppr:1:node       每个节点放 1 个 rank；
#   -x VAR                    把环境变量带给**远端**节点上的 rank。mpirun 不保证转发全部环境，
#                             要用的变量（MASTER_ADDR、MASTER_PORT、NCCL_*、OMP_NUM_THREADS）逐个列出，这是标准写法；
#   OMPI_MCA_plm_slurm_args   第 ③ 步里 mpirun 调用的那条 srun 的额外参数。这里给它加上 --gpus-per-node=1：
#                             否则 orted 所在的 step 可能没有 GPU，而 rank 继承 orted 的设备权限，会看不到 GPU
#                             （与 project2 里 srun 要显式写 --gpus-per-node 是同一个原因）。
#                             已设置，实测中每个 rank 都看到了 H100；没有做"不设它"的对照，不知道是否必要。
#   "$PWD/mpi_env.sh"         用绝对路径，各节点上都能找到（目录在 NFS 上）。
export MASTER_PORT=$BASE_PORT
OMPI_MCA_plm_slurm_args="--gpus-per-node=1" \
run "1. mpirun" mpirun -np "$SLURM_NTASKS" --map-by ppr:1:node \
    -x MASTER_ADDR -x MASTER_PORT -x NCCL_SOCKET_IFNAME -x NCCL_IB_TC -x NCCL_DEBUG -x OMP_NUM_THREADS \
    "$PWD/mpi_env.sh"

# =====================================================================
# 方式 2：srun --mpi=pmix
# =====================================================================
# 运行 srun --mpi=pmix 时，系统依次做了什么：
#   ① srun 向 slurmctld 申请在**本作业已有的分配内**创建一个新 step，不排队（sacct 里的 .1，名字是被启动的
#      程序名 mpi_env.sh）。每个节点分到 --ntasks-per-node=1 个任务，总任务数 = 节点数。
#   ② --mpi=pmix 让 Slurm 加载 pmix 插件（本集群是 pmix_v5，`srun --mpi=list` 可见）：
#      每个节点的 slurmstepd 在本节点内嵌启动一个 PMIx 服务端，命名空间形如 slurm.pmix.<作业号>.<step号>，
#      目录在 /var/lib/slurm/slurmd/pmix.<作业号>.<step号>/（实测：作业 102）。
#      Slurm 把这个 step 的布局（总任务数、每个任务的 rank、节点列表）登记到服务端里。
#   ③ slurmstepd 为每个任务 fork 进程，设置 PMIX_RANK、PMIX_NAMESPACE、PMIX_SERVER_URI* 等变量
#      （同时仍有 SLURM_PROCID、SLURM_NTASKS、SLURM_LOCALID，值是**这个 step 的**，与 rank 一致）。
#      **每个 rank 就是一个 Slurm 任务**：sacct 里这个 step 的 NTasks = rank 数，
#      cgroup 隔离、按任务的记账、--kill-on-bad-exit 都直接管到每个 rank。
#   ④ 被起的进程是 mpi_env.sh，它翻译完变量后 exec 成 python3 allreduce_bench.py。
#      这个 Python 程序不是 MPI 程序，从不调用 MPI_Init，也就不会去连 PMIx 服务端；
#      服务端在这个 step 里空闲，step 结束时被清理。（这一段是按设计推断，实测只看到程序正常工作。）
#   ⑤ srun 默认把批处理脚本的环境整个带给任务，所以 MASTER_ADDR、NCCL_* 等不需要像 mpirun 那样用 -x 逐个列出。
#   ⑥ 所有任务结束后 step 结束，srun 的退出码是各任务退出码的最大值；
#      任一任务非 0 退出时，--kill-on-bad-exit=1 让 Slurm 立刻终止其余任务。
#
# 本命令里的参数：
#   --mpi=pmix           选择 pmix 插件（不加的话 Open MPI 程序会报 "OMPI was not built with SLURM's PMI support"；
#                        加 --mpi=pmi2 也会报同样的错，见 negative.sbatch）；
#   --gpus-per-node=1    在 step 里把 GPU 申请再写一遍，不依赖继承规则（与 project2 相同）；
#   --kill-on-bad-exit=1 任一任务非 0 退出就终止其余任务；
#   不需要 -np：rank 数就是 srun 的任务数。
export MASTER_PORT=$((BASE_PORT + 1))
run "2. srun --mpi=pmix" srun --mpi=pmix --gpus-per-node=1 --kill-on-bad-exit=1 "$PWD/mpi_env.sh"

# =====================================================================
# 两种方式的对比（实测依据见 basic-project2-2.md 第 3、7 节）
# =====================================================================
#                          mpirun                               srun --mpi=pmix
#   谁创建 rank 进程        orted（mpirun 经 srun 起的守护进程）   slurmstepd（Slurm 自己）
#   谁提供 PMIx 接线服务    Open MPI 内嵌（orted / mpirun）        slurmstepd 内嵌（pmix 插件）
#   Slurm 眼里有什么        批处理 step + 一个 orted step          批处理 step + 一个 step，每个 rank 一个任务
#   rank 的编号变量         OMPI_COMM_WORLD_RANK、PMIX_RANK        PMIX_RANK、SLURM_PROCID
#   rank 环境里的 SLURM_*   orted 那个 step 的值（不能用）          本 step 的值（与 rank 一致）
#   环境变量怎么传          -x 逐个列出                             默认整个带过去
#   某个 rank 失败          mpirun 终止整个作业（Slurm 管不到 rank） --kill-on-bad-exit=1 由 Slurm 终止其余任务
# 本脚本在同一个作业里先后跑这两种方式，两种方式的校验都通过才算成功；任何一种失败，作业以非 0 退出。

echo; echo "失败的方式数：$fail"
exit $fail
