#!/usr/bin/env python3
"""torch 分布式 AllReduce：3 节点各 1 进程，gloo 后端，env:// 初始化（不用 torchrun）。

身份与 master 全部来自 SLURM_* 环境变量（7.1 的手工 wire-up 模式）：
  RANK        ← SLURM_PROCID
  WORLD_SIZE  ← SLURM_NTASKS
  MASTER_ADDR ← SLURM_JOB_NODELIST 的第一个节点（/etc/hosts 已指向 VPC 内网 IP）
"""
import os
import subprocess
import time

import torch
import torch.distributed as dist

rank = int(os.environ["SLURM_PROCID"])
world = int(os.environ["SLURM_NTASKS"])
first = subprocess.check_output(                      # 分配的第一个节点 = 会合点
    ["scontrol", "show", "hostnames", os.environ["SLURM_JOB_NODELIST"]], text=True).split()[0]

os.environ.setdefault("RANK", str(rank))
os.environ.setdefault("WORLD_SIZE", str(world))
os.environ.setdefault("MASTER_ADDR", first)
os.environ.setdefault("MASTER_PORT", "29500")

dist.init_process_group(backend="gloo", init_method="env://")
assert dist.get_world_size() == world

n = 1 << 28                                  # 2^28 个 float32 = 1 GiB
t = torch.ones(n, dtype=torch.float32)       # 每个 rank 贡献 1.0

dist.barrier()                               # 对齐起跑线
t0 = time.perf_counter()
dist.all_reduce(t)                           # SUM
dt = time.perf_counter() - t0

ok = bool(torch.all(t == world))             # 每个元素应为 3.0
if rank == 0:
    algbw = n * 4 / dt / 1e9
    busbw = 2 * (world - 1) / world * algbw
    print(f"torch gloo AllReduce 1GiB x {world} ranks: {dt:.3f} s | algbw {algbw:.2f} GB/s | "
          f"busbw {busbw:.2f} GB/s | " + ("checksum OK" if ok else "WRONG"))
dist.destroy_process_group()
