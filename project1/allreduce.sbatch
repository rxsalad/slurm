#!/bin/bash
# =====================================================================
# 作业脚本：在 N 个 CPU 节点上各起 1 个进程，做 all_reduce 带宽测试。
# 不要直接用 bash 执行，要交给 Slurm 提交，节点数用 -N 指定：
#     sbatch -N 2 allreduce.sbatch
# 一般由 run_all.sh 调用（它依次提交 N=1、2、3）。
#
# 说明：
#   - 下面以 #SBATCH 开头的行是给 Slurm 看的资源申请，必须写在第一条可执行命令之前，否则被忽略。
#     命令行上的同名选项（如 -N）优先于这里的值。
#   - 脚本里用到的 SLURM_* 变量都是 Slurm 在作业运行时自动设置的，不用手动设。
# =====================================================================

#SBATCH --job-name=allreduce
#SBATCH --partition=cpu
#SBATCH --nodes=1               # 节点数默认值，提交时的 -N 会覆盖它
#SBATCH --ntasks-per-node=1     # 每个节点起 1 个进程（总进程数 = 节点数）
#SBATCH --cpus-per-task=8       # 每个进程 8 个核 = 整个节点
#SBATCH --mem=13G               # 每节点内存；节点可用约 15000MB，4GiB 张量加通信缓冲，13G 够用
#SBATCH --time=00:30:00         # 运行时间上限，超时 Slurm 会终止作业
# 日志文件：整个作业只有这一个日志文件，作业里所有进程的输出都汇集写进它，不是每个节点各一个：
#   - 标准输出和标准错误默认都写到这里（没有单独设置 --error），所以报错信息也在这个文件里；
#   - 每个进程（rank）启动时都会打印一行 "[rank N/总数] host=..."，共 N 行，先后顺序不固定；
#   - 逐轮耗时和最后的结果表只由 rank 0 打印，不会重复；
#   - %j 会被换成作业号，所以 run_all.sh 提交的 N=1、2、3 三个作业各有自己的文件，互不覆盖，
#     例如作业号 75 的日志是 logs/allreduce-75.out；作业号在 run_all.sh 提交时会打印出来；
#   - logs/ 目录必须事先存在（run_all.sh 会建），否则作业直接失败且没有日志。
#SBATCH --output=logs/allreduce-%j.out

set -euo pipefail               # 任何命令失败就退出；使用未定义变量报错

# 回到提交作业时所在的目录。
# SLURM_SUBMIT_DIR 由 Slurm 提供，值 = 执行 sbatch 时所在的目录。
# 必须这样做：Slurm 会把本脚本复制到别处执行，$0 和当前目录都不再是原目录，
# 不 cd 回来就找不到下面的 allreduce_bench.py。
cd "$SLURM_SUBMIT_DIR"

# ---------- 确定 MASTER_ADDR：rank 0 所在节点的地址 ----------
# SLURM_JOB_NODELIST 由 Slurm 提供，是分到的节点列表，格式压缩，如 "rs-nyc2-8vcpu-[1-3]"；
# scontrol show hostnames 把它展开成一行一个节点名，取第一个，它就是 rank 0 所在的节点。
FIRST=$(scontrol show hostnames "$SLURM_JOB_NODELIST" | head -n1)
# MASTER_ADDR 必须是 rank 0 的"内网 IP"，不能写主机名：
# 本机 /etc/hosts 里有一行 "127.0.1.1 <本机主机名>"，主机名会被解析成 127.0.1.1，别的节点就连不上
# （见 basic-concepts.md 第 1.2 节）。所以这里直接从 /etc/hosts 里找：
# 名字等于 $FIRST、且 IP 不以 127. 开头的那一行，取出它的 IP（形如 10.100.0.9）。
export MASTER_ADDR=$(awk -v n="$FIRST" '$1 !~ /^127\./ && $2 == n {print $1; exit}' /etc/hosts)
# 端口号：SLURM_JOB_ID 由 Slurm 提供（作业号）。每个作业的作业号不同，端口也就不同，
# 避免相邻两个作业撞端口。结果范围 20000~39999。
export MASTER_PORT=$((20000 + SLURM_JOB_ID % 20000))

# ---------- 通信与线程设置 ----------
export GLOO_SOCKET_IFNAME=eth1  # 必须：让 gloo 走内网网卡 eth1；不设会连接失败，或走公网
export OMP_NUM_THREADS=8        # PyTorch 使用的 CPU 线程数，与上面 --cpus-per-task=8 一致

# ---------- 用 srun 在所有节点上启动测试程序 ----------
# 先搞清楚 sbatch 和 srun 的分工：
#   - sbatch 负责"申请资源"：排队，分到节点后，只在第一个节点上把本脚本执行一遍；
#   - srun 负责"在已申请到的资源上启动进程"：它不会重新排队，直接用 sbatch 分到的那些节点。
# 不用 srun 的话，下面的 python3 只在第一个节点上起 1 个进程，其他节点空着，就没有跨节点通信了。
#
# 信息是怎么从 sbatch 传到 srun、再传到每个进程的，靠环境变量，分三类：
#   1) Slurm 在本脚本的环境里设置的分配信息：SLURM_JOB_ID（作业号）、SLURM_JOB_NODELIST（分到的节点）、
#      SLURM_NTASKS（总进程数）、SLURM_NTASKS_PER_NODE（每节点进程数）等。
#      srun 读这些变量，就知道自己属于哪个作业、要往哪些节点上起几个进程，所以 srun 后面不用再写 -N 3；
#   2) 本脚本上面自己 export 的：MASTER_ADDR、MASTER_PORT、GLOO_SOCKET_IFNAME、OMP_NUM_THREADS。
#      只设置一次，srun 启动的所有进程原样继承，每个进程看到的值都一样；
#   3) srun 启动每个进程时，Slurm 为这个进程单独设置的：SLURM_PROCID（它自己的编号，0、1、2……）。
#      每个进程各不相同，allreduce_bench.py 就靠它确定自己是第几个 rank，靠 SLURM_NTASKS 知道总数。
# 进程具体放在哪个节点，是 Slurm 按申请的资源决定的，不是靠环境变量指定；环境变量只是把信息告知进程。
# 另外，所有进程的输出都会被 Slurm 收集，写进上面 --output 指定的那一个日志文件。
srun python3 allreduce_bench.py
