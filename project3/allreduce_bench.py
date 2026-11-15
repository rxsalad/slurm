#!/usr/bin/env python3
"""PyTorch all_reduce 带宽测试（GPU / NCCL / TCP），平台无关版。

本程序不依赖任何调度器（Slurm、Kubernetes 等），它只读下面这些标准环境变量，由 torchrun（或等价的启动器）设置：
    RANK          本进程的全局编号        WORLD_SIZE    总进程数        LOCAL_RANK    本进程在本节点内的编号
    MASTER_ADDR   rank 0 的地址           MASTER_PORT   rank 0 的端口
NCCL 的行为由 NCCL_* 环境变量控制（NCCL_SOCKET_IFNAME、NCCL_IB_TC 等），也由外部设置，程序里不写死。
所以同一份代码可以在 Slurm（allreduce.sbatch 里 srun + torchrun）、Kubernetes（Pod 里跑 torchrun）等平台上运行；
平台相关的事——申请 GPU、算 MASTER_ADDR、设网卡变量、决定每节点起几个进程——都放在启动脚本里，不在这里。

测量部分与 project2/allreduce_bench.py 相同。流程：检查环境 → 初始化进程组 → 依次对 1/2/4 GiB 的 GPU 张量做
all_reduce（先预热、再计时）→ rank 0 打印结果。CUDA 操作是异步的，计时前后都要 torch.cuda.synchronize()；
校验失败时以退出码 1 结束。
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

# 启动器必须提供的环境变量；缺任何一个说明不是由 torchrun（或等价启动器）启动的
REQUIRED = ("RANK", "WORLD_SIZE", "LOCAL_RANK", "MASTER_ADDR", "MASTER_PORT")
missing = [n for n in REQUIRED if n not in os.environ]
if missing:
    print(f"错误：缺少环境变量 {missing}。本程序要由 torchrun（或能设置这些变量的启动器）启动。",
          file=sys.stderr, flush=True)
    sys.exit(2)

rank = int(os.environ["RANK"])             # 本进程的全局编号
world = int(os.environ["WORLD_SIZE"])      # 总进程数（本测试每节点 1 个，所以 = 节点数）
local = int(os.environ["LOCAL_RANK"])      # 本进程在本节点内的编号；每节点 1 个进程，恒为 0
launcher = "torchrun" if "TORCHELASTIC_RUN_ID" in os.environ else "other"   # torchrun 会设置这个变量

# 没分到 GPU（调度器没申请，或设备被隔离）时，torch 看不到任何 GPU。提前报错并以非 0 退出，
# 不要等到初始化超时（10 分钟）才失败。
if not torch.cuda.is_available():
    print(f"[rank {rank}/{world}] 错误：看不到 GPU，请检查是否向调度器申请了 GPU。", file=sys.stderr, flush=True)
    sys.exit(2)
torch.cuda.set_device(local)
dev = torch.device("cuda", local)

# env:// 表示从环境变量 MASTER_ADDR / MASTER_PORT 取 rank 0 的地址：rank 0 在那里监听，其余 rank 连过来交换信息
# （TCPStore），之后 NCCL 在各 GPU 之间建立通信连接。rank / world_size 也从环境变量（RANK / WORLD_SIZE）读，不必传参。
# device_id 让 NCCL 在这里就绑定设备，避免之后 barrier 时猜设备。
dist.init_process_group("nccl", init_method="env://", timeout=timedelta(minutes=10), device_id=dev)
print(f"[rank {rank}/{world}] host={os.uname().nodename} gpu={torch.cuda.get_device_name(dev)} launcher={launcher}",
      flush=True)

if rank == 0:
    # 结果要写明 NCCL 的关键设置（NCCL_IB_TC 按约定每次都设）
    print(f"torch={torch.__version__} nccl={'.'.join(map(str, torch.cuda.nccl.version()))} "
          f"NCCL_IB_TC={os.environ.get('NCCL_IB_TC')} NCCL_SOCKET_IFNAME={os.environ.get('NCCL_SOCKET_IFNAME')} "
          f"NCCL_DEBUG={os.environ.get('NCCL_DEBUG')} MASTER={os.environ.get('MASTER_ADDR')}:{os.environ.get('MASTER_PORT')}",
          flush=True)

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
    print(f"\n=== 结果：{world} 个 rank（每个 rank 1 张 GPU），nccl，launcher={launcher} ===")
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
