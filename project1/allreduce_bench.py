#!/usr/bin/env python3
"""PyTorch all_reduce 带宽测试（CPU / gloo / TCP）。由 allreduce.sbatch 里的 srun 在每个节点各起一份。

流程：初始化进程组 → 依次对 1/2/4 GiB 的张量做 all_reduce（先预热、再计时）→ rank 0 打印结果。
rank / world_size 来自 Slurm 环境变量，MASTER_ADDR / MASTER_PORT / GLOO_SOCKET_IFNAME 由 allreduce.sbatch 导出。
"""
import os
import statistics
import time
from datetime import timedelta

import torch
import torch.distributed as dist

SIZES_GB = (1, 2, 4)   # 张量大小，单位 GiB（2^30 字节），float32
WARMUP = 2             # 每个大小先预热几次（不计入统计）
ITERS = 5              # 每个大小计时几次

rank = int(os.environ["SLURM_PROCID"])     # 本进程的全局编号
world = int(os.environ["SLURM_NTASKS"])    # 总进程数 = 节点数

# rank 0 在 MASTER_ADDR:MASTER_PORT 上监听，其余 rank 连过来，之后 gloo 两两建立 TCP 连接
dist.init_process_group(
    "gloo",
    init_method=f"tcp://{os.environ['MASTER_ADDR']}:{os.environ['MASTER_PORT']}",
    rank=rank, world_size=world, timeout=timedelta(minutes=10))
print(f"[rank {rank}/{world}] host={os.uname().nodename}", flush=True)

# 只按最大的大小分配一块 buffer，较小的大小取它的前缀，避免反复分配几 GiB 内存
buf = torch.empty(max(SIZES_GB) * 2**30 // 4, dtype=torch.float32)
expected = world * (world + 1) / 2         # rank r 填 r+1，求和后每个元素应为 1+2+...+W

rows = []
for gb in SIZES_GB:
    x = buf[: gb * 2**30 // 4]
    times = []
    for i in range(WARMUP + ITERS):
        x.fill_(rank + 1)                  # all_reduce 是就地求和，每轮重填；填充不计时
        dist.barrier()                     # 所有 rank 同时起跑
        t0 = time.perf_counter()
        dist.all_reduce(x)                 # 被测操作
        dt = torch.tensor([time.perf_counter() - t0], dtype=torch.float64)
        dist.all_reduce(dt, op=dist.ReduceOp.MAX)   # 一次的耗时取所有 rank 中最慢的
        if i >= WARMUP:
            times.append(dt.item())
        if rank == 0:
            print(f"  {gb}GiB {'warmup' if i < WARMUP else 'iter'} {i}: {dt.item():.3f}s", flush=True)
    ok = bool((x == expected).all())       # 最后一轮的结果校验
    avg = statistics.mean(times)
    algbw = gb * 2**30 / avg / 1e9                  # 算法带宽 GB/s = 字节数 / 耗时
    busbw = algbw * 2 * (world - 1) / world         # 总线带宽：ring all_reduce 每字节要走 2(N-1)/N 倍
    rows.append((gb, avg, min(times), algbw, busbw, ok))

if rank == 0:
    print(f"\n=== 结果：{world} 个节点，每节点 1 进程，gloo ===")
    print("   GiB   avg(s)  best(s)  algbw(GB/s)  busbw(GB/s)  check")
    for gb, avg, best, algbw, busbw, ok in rows:
        if world == 1:
            # 只有 1 个进程时 all_reduce 是空操作（没有任何数据收发），耗时约为 0，算出的带宽没有意义，不打印
            print(f"{gb:6d} {avg:8.3f} {best:8.3f} {'n/a':>12} {'n/a':>12}  {'OK' if ok else 'FAIL'}")
        else:
            print(f"{gb:6d} {avg:8.3f} {best:8.3f} {algbw:12.3f} {busbw:12.3f}  {'OK' if ok else 'FAIL'}")
    if world == 1:
        print("（1 个进程时 all_reduce 是空操作，没有通信，耗时和带宽无意义，请忽略；看 2 个及以上节点的结果）")

dist.barrier()
dist.destroy_process_group()
