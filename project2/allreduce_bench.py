#!/usr/bin/env python3
"""PyTorch all_reduce 带宽测试（GPU / NCCL / TCP）。由 allreduce.sbatch 里的 srun 在每个节点各起一份。

流程：初始化进程组 → 依次对 1/2/4 GiB 的 GPU 张量做 all_reduce（先预热、再计时）→ rank 0 打印结果。
rank / world_size 来自 Slurm 环境变量，MASTER_ADDR / MASTER_PORT / NCCL_* 由 allreduce.sbatch 导出。

与 project1（CPU / gloo）的差别：
  - 张量放在 GPU 上，后端用 nccl；
  - CUDA 操作是异步的，计时前后都要 torch.cuda.synchronize()，否则量到的只是"提交操作"的时间；
  - 校验失败时以退出码 1 结束（project1 只在表里打印 FAIL，作业仍显示 COMPLETED）。
"""
import os
import statistics
import sys
import time
from datetime import timedelta

import torch
import torch.distributed as dist

SIZES_GB = (1, 2, 4)   # 张量大小，单位 GiB（2^30 字节），float32；与 project1 相同，便于对比
WARMUP = 2             # 每个大小先预热几次（不计入统计）
ITERS = 5              # 每个大小计时几次

rank = int(os.environ["SLURM_PROCID"])               # 本进程的全局编号
world = int(os.environ["SLURM_NTASKS"])              # 总进程数 = 节点数
local = int(os.environ.get("SLURM_LOCALID", "0"))    # 本进程在本节点上的编号；每节点 1 个进程，恒为 0

# 作业没申请到 GPU（忘了 --gpus-per-node）时，本节点看不到任何 GPU（cgroup 设备隔离，见 basic-3-8vcpu-3-h100.md）。
# 提前报错并以非 0 退出；allreduce.sbatch 的 srun 带了 --kill-on-bad-exit=1，其余 rank 会被一起终止，
# 不会傻等 10 分钟的初始化超时。
if not torch.cuda.is_available():
    print(f"[rank {rank}/{world}] 错误：看不到 GPU。作业是否申请了 --gpus-per-node=1，且在 gpu 分区上运行？",
          file=sys.stderr, flush=True)
    sys.exit(2)
torch.cuda.set_device(local)
dev = torch.device("cuda", local)

# rank 0 在 MASTER_ADDR:MASTER_PORT 上监听，其余 rank 连过来交换信息（TCPStore），
# 之后 NCCL 在各 GPU 之间建立通信连接（本集群无 InfiniBand，走 TCP socket）。
# device_id 让 NCCL 在这里就绑定设备，避免之后 barrier 时猜设备。
dist.init_process_group(
    "nccl",
    init_method=f"tcp://{os.environ['MASTER_ADDR']}:{os.environ['MASTER_PORT']}",
    rank=rank, world_size=world, timeout=timedelta(minutes=10), device_id=dev)
print(f"[rank {rank}/{world}] host={os.uname().nodename} gpu={torch.cuda.get_device_name(dev)}", flush=True)

if rank == 0:
    # 结果要写明 NCCL 的关键设置（NCCL_IB_TC 按约定每次都设）
    print(f"torch={torch.__version__} nccl={'.'.join(map(str, torch.cuda.nccl.version()))} "
          f"NCCL_IB_TC={os.environ.get('NCCL_IB_TC')} NCCL_SOCKET_IFNAME={os.environ.get('NCCL_SOCKET_IFNAME')} "
          f"NCCL_DEBUG={os.environ.get('NCCL_DEBUG')}", flush=True)

# 只按最大的大小在 GPU 上分配一块 buffer，较小的大小取它的前缀，避免反复分配几 GiB 显存
buf = torch.empty(max(SIZES_GB) * 2**30 // 4, dtype=torch.float32, device=dev)
expected = world * (world + 1) / 2         # rank r 填 r+1，求和后每个元素应为 1+2+...+W

rows = []
all_ok = True
for gb in SIZES_GB:
    x = buf[: gb * 2**30 // 4]
    times = []
    for i in range(WARMUP + ITERS):
        x.fill_(rank + 1)                  # all_reduce 是就地求和，每轮重填；填充不计时
        torch.cuda.synchronize()           # fill_ 是异步的，等它做完
        dist.barrier()                     # 所有 rank 同时起跑
        torch.cuda.synchronize()           # NCCL 的 barrier 也是异步提交，等它真正完成再开始计时
        t0 = time.perf_counter()
        dist.all_reduce(x)                 # 被测操作
        torch.cuda.synchronize()           # 等 GPU 上的 all_reduce 真正做完，再停表
        dt = torch.tensor([time.perf_counter() - t0], dtype=torch.float64, device=dev)
        dist.all_reduce(dt, op=dist.ReduceOp.MAX)   # 一次的耗时取所有 rank 中最慢的
        if i >= WARMUP:
            times.append(dt.item())
        if rank == 0:
            print(f"  {gb}GiB {'warmup' if i < WARMUP else 'iter'} {i}: {dt.item():.3f}s", flush=True)
    ok = bool((x == expected).all())       # 最后一轮的结果校验（在 GPU 上比较，取回一个布尔值）
    all_ok = all_ok and ok
    avg = statistics.mean(times)
    algbw = gb * 2**30 / avg / 1e9                  # 算法带宽 GB/s = 字节数 / 耗时
    busbw = algbw * 2 * (world - 1) / world         # 总线带宽：ring all_reduce 每字节要走 2(N-1)/N 倍
    rows.append((gb, avg, min(times), algbw, busbw, ok))

if rank == 0:
    print(f"\n=== 结果：{world} 个节点，每节点 1 张 GPU，nccl ===")
    print("   GiB   avg(s)  best(s)  algbw(GB/s)  busbw(GB/s)  check")
    for gb, avg, best, algbw, busbw, ok in rows:
        if world == 1:
            # 只有 1 个进程时 all_reduce 是空操作（没有任何数据收发），耗时约为 0，算出的带宽没有意义，不打印
            print(f"{gb:6d} {avg:8.3f} {best:8.3f} {'n/a':>12} {'n/a':>12}  {'OK' if ok else 'FAIL'}")
        else:
            print(f"{gb:6d} {avg:8.3f} {best:8.3f} {algbw:12.3f} {busbw:12.3f}  {'OK' if ok else 'FAIL'}")
    if world == 1:
        print("（1 个进程时 all_reduce 是空操作，没有通信，耗时和带宽无意义，请忽略；看 2 个及以上节点的结果）")
    if not all_ok:
        print("校验失败（check=FAIL）：进程将以退出码 1 结束，作业状态为 FAILED")

dist.barrier()
dist.destroy_process_group()
sys.exit(0 if all_ok else 1)               # 每个 rank 看到的结果相同，所以各自退出码一致
