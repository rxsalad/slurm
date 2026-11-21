#!/usr/bin/env python3
"""torch 分布式 AllReduce（启动器无关版）：3 节点各 1 进程，gloo 后端。

同一份代码支持两种启动方式（8.2）：
  ① srun 直起：torchrun 不在场，从 SLURM_* 推导身份
  ② torchrun：torchrun 自己设好 RANK / WORLD_SIZE / MASTER_ADDR

环境契约：谁启动我，谁就把这三样放进环境；env:// 初始化（默认）读的就是它们。
"""
import os
import subprocess
import time

import torch
import torch.distributed as dist


def setup_env():
    """环境契约的实现：torchrun 已设好就直接用；否则从 SLURM_* 推导。"""
    if all(k in os.environ for k in ("RANK", "WORLD_SIZE", "MASTER_ADDR")):
        return "torchrun"                     # torchrun（或手工）已经设好
    assert "SLURM_PROCID" in os.environ, "既没有 torchrun 环境也没有 SLURM 环境"
    first = subprocess.check_output(          # 分配的第一个节点 = 会合点
        ["scontrol", "show", "hostnames", os.environ["SLURM_JOB_NODELIST"]], text=True).split()[0]
    os.environ["RANK"] = os.environ["SLURM_PROCID"]
    os.environ["WORLD_SIZE"] = os.environ["SLURM_NTASKS"]
    os.environ.setdefault("MASTER_ADDR", first)
    os.environ.setdefault("MASTER_PORT", "29500")
    return "slurm"


launcher = setup_env()
dist.init_process_group(backend="gloo")       # env:// 是默认，读上面的三样

rank = dist.get_rank()
world = dist.get_world_size()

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
    print(f"[launcher={launcher}] torch gloo AllReduce 1GiB x {world} ranks: {dt:.3f} s | "
          f"algbw {algbw:.2f} GB/s | busbw {busbw:.2f} GB/s | "
          + ("checksum OK" if ok else "WRONG"))
dist.destroy_process_group()
