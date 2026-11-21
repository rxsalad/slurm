#!/usr/bin/env python3
"""file:// 会合：会合点是 NFS 上的一个文件——不经 MASTER_ADDR/TCP store，也不经 torchrun。

rank 按到达 FileStore 的顺序分配（先到先得），world_size 显式给。
运行前删掉旧文件（首个连接者负责创建）。
"""
import os
import time

import torch
import torch.distributed as dist

WORLD = 3

rank = int(os.environ["SLURM_PROCID"])          # file:// 不分配 rank，身份仍来自启动器
dist.init_process_group(backend="gloo",
                        init_method="file:///mnt/rs-nyc2-slurm/hpc/rdzv_file",
                        rank=rank, world_size=WORLD)

assert dist.get_rank() == rank

n = 1 << 28                                  # 2^28 个 float32 = 1 GiB
t = torch.ones(n, dtype=torch.float32)       # 每个 rank 贡献 1.0

dist.barrier()                               # 对齐起跑线
t0 = time.perf_counter()
dist.all_reduce(t)                           # SUM
dt = time.perf_counter() - t0

ok = bool(torch.all(t == WORLD))             # 每个元素应为 3.0
if rank == 0:
    algbw = n * 4 / dt / 1e9
    busbw = 2 * (WORLD - 1) / WORLD * algbw
    print(f"[file://] torch gloo AllReduce 1GiB x {WORLD} ranks: {dt:.3f} s | "
          f"algbw {algbw:.2f} GB/s | busbw {busbw:.2f} GB/s | "
          + ("checksum OK" if ok else "WRONG"))
dist.destroy_process_group()
