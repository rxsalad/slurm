#!/bin/bash
# ============================================================================
# 实验④（并发组）：把实验②（eth1，GPU 0-3）和实验①（fabric，GPU 4-7）同机并发。
#
# 原理："提交顺序即选座"——Slurm 的 enforce-binding 只保证"卡核同 socket"、
# 选哪个 socket 由分配顺序决定：先提的作业拿默认首选的 socket0（GPU 0-3），
# 后提的只剩 socket1（GPU 4-7）可分。所以：
#   ① 先提交 eth1 组（拿 socket0）——它就是 fabric 组的"占位作业"；
#   ② 等 4 秒（让调度器完成第一笔分配）再提交 fabric 组；
#   ③ 两组互不抢 GPU/核，在两台 MI325 上真正同时运行（sacct 的 Start/End 可核对）。
#
# 用法：在 head 上执行  bash /mnt/ds/hpc/amd_allreduce_concurrent.sh
# 前置：两个 sbatch 的 MASTER_PORT 必须按作业号错开（已内置），否则后到者 EADDRINUSE。
# ============================================================================
set -euo pipefail
D=/mnt/ds/hpc

echo "[1/4] 提交 eth1 组（先提 → 默认拿 socket0 的 GPU 0-3）"
ETH=$(cd $D && sbatch --parsable amd_allreduce_eth1.sbatch)
echo "  eth1 组 = 作业 $ETH"

sleep 4     # 关键间隔：等第一笔分配落定，第二笔才会被"挤"到 socket1

echo "[2/4] 提交 fabric 组（后提 → 只剩 socket1 的 GPU 4-7）"
FAB=$(cd $D && sbatch --parsable amd_allreduce_fabric.sbatch)
echo "  fabric 组 = 作业 $FAB"

echo "[3/4] 等待两个作业结束..."
until [ "$(squeue -h -j $ETH,$FAB | wc -l)" = "0" ]; do sleep 5; done

echo "[4/4] 结果汇总（时间区间核对是否真并发）"
sacct -j $ETH,$FAB -X -o JobID%6,JobName%12,Start,End,State,Elapsed
echo "--- eth1 组 ---";  grep -E "物理=|AllReduce 16GiB" $D/logs/amd-ar-eth1-$ETH.out | head -3
echo "--- fabric 组 ---"; grep -E "物理=|AllReduce 16GiB" $D/logs/amd-ar-fab-$FAB.out | head -3
