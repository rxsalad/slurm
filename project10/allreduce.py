#!/usr/bin/env python3
"""单节点 2 张 GPU 的 all_reduce（AMD MI300X，PyTorch 的 "nccl" 后端，底层是 RCCL），并检查 NUMA 是否对齐。

由 allreduce.sbatch 里的 srun 起 2 个进程，进程 i 用 GPU i。
流程：初始化 → 检查 NUMA 对齐（不对齐就退出码 3，不测量）→ 对 1/2/4 GiB 的张量做 all_reduce 并校验结果 → rank 0 打印带宽。
退出码：0 正常，1 结果校验失败，2 看不到足够的 GPU，3 NUMA 未对齐。
"""
import glob
import os
import re
import subprocess
import sys
import time
from datetime import timedelta

import torch
import torch.distributed as dist

SIZES_GIB = (1, 2, 4)    # 张量大小（float32），单位 GiB
WARMUP, ITERS = 2, 5     # 每个大小：先预热 2 次，再计时 5 次

rank = int(os.environ["SLURM_PROCID"])
world = int(os.environ["SLURM_NTASKS"])

if torch.cuda.device_count() < world:
    print(f"[rank {rank}] 错误：只看到 {torch.cuda.device_count()} 张 GPU，需要 {world} 张（作业是否申请了 --gpus=2？）",
          file=sys.stderr, flush=True)
    sys.exit(2)
torch.cuda.set_device(rank)
dev = torch.device("cuda", rank)
dist.init_process_group("nccl", init_method=f"tcp://{os.environ['MASTER_ADDR']}:{os.environ['MASTER_PORT']}",
                        rank=rank, world_size=world, timeout=timedelta(minutes=10), device_id=dev)


# ---------- NUMA 对齐检查：本进程的 GPU、CPU 核、内存绑定，必须在同一个 NUMA 节点 ----------
def cpu_list(s):                       # '0-3,8' -> {0,1,2,3,8}
    out = set()
    for part in s.strip().split(","):
        a, _, b = part.partition("-")
        out.update(range(int(a), int(b or a) + 1))
    return out


p = torch.cuda.get_device_properties(rank)
pci = f"{p.pci_domain_id:04x}:{p.pci_bus_id:02x}:{p.pci_device_id:02x}.0"
gpu_numa = int(open(f"/sys/bus/pci/devices/{pci}/numa_node").read())          # GPU 所在 NUMA；-1 表示未知
cpus = os.sched_getaffinity(0)                                                  # 本进程允许使用的核
cpu_numa = sorted(int(d.rsplit("node", 1)[1]) for d in glob.glob("/sys/devices/system/node/node[0-9]*")
                  if cpu_list(open(d + "/cpulist").read()) & cpus)              # 这些核分布在哪些 NUMA 上
mem_numa = [int(x) for x in re.search(r"^membind:\s*(.*)$", subprocess.run(
    ["numactl", "--show"], capture_output=True, text=True).stdout, re.M).group(1).split()]   # 内存绑定到哪些 NUMA

ok = gpu_numa >= 0 and cpu_numa == [gpu_numa] and mem_numa == [gpu_numa]
print(f"[rank {rank}] GPU {rank} pci={pci} numa={gpu_numa} | 核 {len(cpus)} 个 numa={cpu_numa} | 内存 membind={mem_numa} "
      f"→ {'对齐' if ok else '未对齐'}", flush=True)

# 两个 rank 还要在同一个 NUMA：用 all_reduce 比较两个 GPU 的 NUMA 号，并汇总各自的结果
v = torch.tensor([float(gpu_numa), -float(gpu_numa)], device=dev)
dist.all_reduce(v, op=dist.ReduceOp.MAX)                       # v[0]=最大 numa，-v[1]=最小 numa
same = bool(v[0] == -v[1])
f = torch.tensor([int(ok)], device=dev)
dist.all_reduce(f, op=dist.ReduceOp.MIN)                       # 任何一个 rank 未对齐，结果就是 0
aligned = same and bool(f.item())
if rank == 0:
    print(f"NUMA 对齐检查：{'OK' if aligned else 'FAIL'}（两张 GPU {'在同一个' if same else '不在同一个'} NUMA）；"
          f"NCCL_IB_TC={os.environ.get('NCCL_IB_TC')}", flush=True)
if not aligned:
    dist.destroy_process_group()
    sys.exit(3)

# ---------- all_reduce ----------
buf = torch.empty(max(SIZES_GIB) * 2**30 // 4, dtype=torch.float32, device=dev)     # 一块最大的 buffer，小的取前缀
expected = world * (world + 1) / 2                                                   # rank r 填 r+1，求和后每个元素应为 1+2
rows, all_ok = [], True
for gib in SIZES_GIB:
    x = buf[: gib * 2**30 // 4]
    times = []
    for i in range(WARMUP + ITERS):
        x.fill_(rank + 1)
        torch.cuda.synchronize()
        dist.barrier()                                  # 两个 rank 同时起跑
        torch.cuda.synchronize()
        t0 = time.perf_counter()
        dist.all_reduce(x)                              # 被测操作（就地求和）
        torch.cuda.synchronize()
        dt = torch.tensor([time.perf_counter() - t0], dtype=torch.float64, device=dev)
        dist.all_reduce(dt, op=dist.ReduceOp.MAX)       # 取两个 rank 中较慢的
        if i >= WARMUP:
            times.append(dt.item())
    ok_size = bool((x == expected).all())
    all_ok = all_ok and ok_size
    avg = sum(times) / len(times)
    algbw = gib * 2**30 / avg / 1e9                     # 算法带宽 GB/s
    rows.append((gib, avg, algbw, algbw * 2 * (world - 1) / world, ok_size))   # busbw = algbw × 2(N-1)/N

if rank == 0:
    print(f"\n=== {world} 张 GPU all_reduce（torch {torch.__version__}，hip {torch.version.hip}）===")
    print("   GiB   avg(s)  algbw(GB/s)  busbw(GB/s)  check")
    for gib, avg, algbw, busbw, ok_size in rows:
        print(f"{gib:6d} {avg:8.3f} {algbw:12.3f} {busbw:12.3f}  {'OK' if ok_size else 'FAIL'}")
dist.barrier()
dist.destroy_process_group()
sys.exit(0 if all_ok else 1)
