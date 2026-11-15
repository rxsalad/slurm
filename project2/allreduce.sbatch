#!/bin/bash
# =====================================================================
# 作业脚本：在 N 个 GPU 节点上各起 1 个进程（每进程用该节点的 1 张 H100），做 NCCL all_reduce 带宽测试。
# 不要直接用 bash 执行，要交给 Slurm 提交，节点数用 -N 指定：
#     sbatch -N 2 allreduce.sbatch
# 一般由 run_all.sh 调用（它依次提交 N=1、2、3）。
#
# 与 project1/allreduce.sbatch（CPU 版）的差别：分区、GPU 申请、通信库的环境变量、srun 的选项。
# sbatch / srun 的分工、SLURM_* 变量的含义见 basic-concepts.md 第 3 节，这里不再重复。
# =====================================================================

#SBATCH --job-name=allreduce-gpu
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
#   - 每个 rank 启动时打印一行 "[rank N/总数] host=... gpu=..."，gpu= 能证明作业确实拿到了 GPU；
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

# ---------- 用 srun 在所有节点上启动测试程序 ----------
# srun 在已申请到的节点上各起 1 个进程，进程编号 SLURM_PROCID、总数 SLURM_NTASKS 由 Slurm 注入。
# 两个选项：
#   --gpus-per-node=1      在 step 里把 GPU 申请再写一遍。作业已经有 GPU，srun 通常会继承，
#                          但这里显式写出，不依赖继承规则：漏了的话进程会看不到 GPU。
#   --kill-on-bad-exit=1   任何一个进程以非 0 退出，立刻终止其余进程。默认是不杀的：
#                          一个 rank 崩了，其余 rank 可能一直等它，直到 10 分钟的初始化/通信超时
#                          （见 basic-concepts.md 第 2.1、2.4 节）。
srun --gpus-per-node=1 --kill-on-bad-exit=1 python3 allreduce_bench.py
