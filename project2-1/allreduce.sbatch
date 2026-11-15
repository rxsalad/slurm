#!/bin/bash
# =====================================================================
# 作业脚本：在 N 个 GPU 节点上各起 1 个 torchrun（它再起 1 个 worker，用该节点的 1 张 H100），做 NCCL all_reduce 带宽测试。
# 不要直接用 bash 执行，要交给 Slurm 提交，节点数用 -N 指定：
#     sbatch -N 2 allreduce.sbatch
# 一般由 run_all.sh 调用（它依次提交 N=1、2、3）。
#
# 与 project2/allreduce.sbatch（srun 直接起测试程序）的差别只有最后的启动命令：
#     project2：  srun python3 allreduce_bench.py                 （每个任务就是一个 rank，rank 来自 SLURM_PROCID）
#     project2-1：srun ... torchrun ... allreduce_bench.py        （每个任务是一个 torchrun，rank 来自 torchrun 设的 RANK）
# 其余（资源申请、MASTER_ADDR、NCCL 环境变量）完全相同，所以两边的带宽结果可以直接对比。
# sbatch / srun 的分工、SLURM_* 变量的含义见 basic-concepts.md 第 3 节，这里不再重复。
# =====================================================================

#SBATCH --job-name=allreduce-tr
#SBATCH --partition=gpu         # GPU 分区（rs-nyc2-h100x1-[1-3]，每台 1 张 H100、20 vCPU、240GB 内存）
#SBATCH --nodes=1               # 节点数默认值，提交时的 -N 会覆盖它；gpu 分区只有 3 台，-N 4 以上会被拒绝
#SBATCH --ntasks-per-node=1     # 每个节点起 1 个进程（总进程数 = 节点数）
# 必须申请 GPU：本集群开了 ConstrainDevices，不申请的作业在节点上看不到任何 GPU（torch.cuda.is_available() 为 False）。
# --gpus-per-node=1 表示每个节点分 1 张卡。
#SBATCH --gpus-per-node=1
#SBATCH --cpus-per-task=8       # 每个进程 8 个核；NCCL 走 TCP 时，网络收发由 CPU 线程完成，不能只给 1 个核
#SBATCH --mem=32G               # 每节点内存；张量在显存里，主机内存只放 PyTorch/CUDA 运行时，32G 绰绰有余
#SBATCH --time=00:30:00         # 运行时间上限，超时 Slurm 会终止作业
# 日志文件：整个作业只有这一个日志文件，所有进程的输出都汇集写进它（详见 project1/allreduce.sbatch 的同名注释）：
#   - 每个 rank 启动时打印一行 "[rank N/总数] host=... gpu=... launcher=torchrun"，gpu= 能证明作业拿到了 GPU；
#   - 逐轮耗时和最后的结果表只由 rank 0 打印；
#   - %j 换成作业号；logs/ 目录必须事先存在（run_all.sh 会建），否则作业直接失败且没有日志。
#SBATCH --output=logs/allreduce-%j.out

set -euo pipefail               # 任何命令失败就退出；使用未定义变量报错

# 回到提交作业时所在的目录（Slurm 会把本脚本复制到别处执行，$0 不再指向原目录）。
cd "$SLURM_SUBMIT_DIR"

# ---------- 确定 MASTER_ADDR：rank 0 所在节点的内网 IP ----------
# 与 project1 相同：先用 scontrol 把节点列表展开、取第一个，再从 /etc/hosts 里取它的内网 IP。
# 不能直接写主机名：本机主机名会被解析成 127.0.1.1，别的节点连不上（见 basic-concepts.md 第 1.2 节）。
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
export MASTER_ADDR=$(awk -v n="$FIRST" '$1 !~ /^127\./ && $2 == n {print $1; exit}' /etc/hosts)
# 端口号：每个作业的作业号不同，端口也就不同，避免相邻两个作业撞端口。范围 20000~39999。
export MASTER_PORT=$((20000 + SLURM_JOB_ID % 20000))

# ---------- NCCL 与线程设置 ----------
export NCCL_SOCKET_IFNAME=eth1  # 让 NCCL 走内网网卡 eth1；不设时 eth0（公网）也是候选，会计流量费（见 basic-concepts.md 第 1.2 节）
export NCCL_IB_TC=104           # 约定：任何 NCCL 运行都设，并在结果里写明（本集群无 InfiniBand，实际不起作用）
# NCCL 日志级别：默认只报警告。想确认实际走的传输层（应出现 "Using network Socket"）时，提交时临时打开：
#     NCCL_DEBUG=INFO sbatch -N 2 allreduce.sbatch        （或 NCCL_DEBUG=INFO bash run_all.sh）
# 提交时的环境变量默认会带进作业，所以这里用 ${NCCL_DEBUG:-WARN}：没设就用 WARN。INFO 日志很长，平时别开。
export NCCL_DEBUG=${NCCL_DEBUG:-WARN}
export OMP_NUM_THREADS=8        # 与上面 --cpus-per-task=8 一致

# ---------- 用 srun 在每个节点上起 1 个 torchrun ----------
# 分工：srun 负责"每个节点起 1 个 torchrun"，torchrun 负责"在本节点起 worker 并设置 RANK 等环境变量"。
# torchrun 的参数：
#   --nnodes=$SLURM_JOB_NUM_NODES   总节点数（= 作业的 -N）；
#   --nproc-per-node=1              每节点 1 个 worker（本集群每节点只有 1 张 GPU）；
#   --node-rank="$SLURM_NODEID"     本节点是第几个节点（0、1、2…）。它在每个节点上的值不同，
#                                   Slurm 在 srun 启动任务时为每个任务单独设置 SLURM_NODEID；
#   --master-addr / --master-port   rank 0 所在节点的内网 IP 和端口，就是上面导出的 MASTER_ADDR / MASTER_PORT。
#                                   必须显式给出：不给的话 torchrun 会自己用主机名，而本机主机名解析成 127.0.1.1，
#                                   别的节点连不上（见 basic-concepts.md 第 1.2 节）。
# 这是"静态"会合方式：靠 node-rank 为 0 的节点承担协调，不用 --rdzv-backend=c10d。
# （c10d 会合需要判断"本机是不是会合地址所在的机器"，而本机主机名解析成 127.0.1.1，是否会判错没有测，所以不用。）
#
# 为什么要用 bash -c 包一层，而且命令放在单引号里：
#   $SLURM_NODEID 要在"每个节点上、每个任务启动之后"才求值。如果直接写在 sbatch 脚本里，
#   展开发生在第一个节点上的批处理 shell，所有节点都会拿到 0。放进单引号，sbatch 脚本不展开它，
#   原样交给 srun 启动的 bash -c，由各节点上的 bash 求值。
# exec 让 bash 被 torchrun 替换，这样 srun 看到的任务退出码就是 torchrun 的退出码。
#
# srun 的两个选项与 project2 相同：
#   --gpus-per-node=1      在 step 里把 GPU 申请再写一遍，不依赖继承规则；
#   --kill-on-bad-exit=1   任何一个任务（torchrun）以非 0 退出，立刻终止其余任务。
# torchrun 自己的失败处理：worker 崩溃时 torchrun 会终止本节点的 worker 并以非 0 退出；
# 默认 --max-restarts=0，不会自动重启。
srun --gpus-per-node=1 --kill-on-bad-exit=1 bash -c '
  exec torchrun --nnodes="$SLURM_JOB_NUM_NODES" --nproc-per-node=1 --node-rank="$SLURM_NODEID" \
       --master-addr="$MASTER_ADDR" --master-port="$MASTER_PORT" allreduce_bench.py'
