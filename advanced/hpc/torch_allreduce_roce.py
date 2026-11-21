#!/usr/bin/env python3
"""跨节点 AllReduce 基线测量程序（四组实验共用）。

实验设计见 advanced-roce.md 第 6 章：
  - 2 节点 × 每节点 torchrun 起 4 个 worker，共 8 个 rank；
  - 每个 rank 持有一块 16 GiB 的 float32 全 1 张量，做 all_reduce(SUM)；
  - 结果校验：每个元素都应等于 world_size（8 个 1.0 相加）；
  - 报告 algbw（算法带宽）与 busbw（总线带宽，NCCL 约定，与网络线速对比用 busbw）。

启动器无关：身份全部来自环境契约——torchrun 会给每个 worker 注入
RANK / WORLD_SIZE / LOCAL_RANK；程序不 import 任何 Slurm/GPU 编号假设。
NCCL 的传输选择（RDMA 走哪几块 HCA、还是 TCP 走哪块网卡）由 sbatch 注入的
NCCL_* 环境变量决定，本程序不感知。
"""
import os
import time

import torch
import torch.distributed as dist

# ---------- 1. 身份：从环境契约读入（torchrun 注入，每进程各不相同） ----------
rank = int(os.environ["RANK"])            # 全局 rank：0..7，跨节点连续编号
world = int(os.environ["WORLD_SIZE"])     # 总进程数：8
local = int(os.environ["LOCAL_RANK"])     # 本节点内编号：0..3

# 每个进程绑定"自己分到的那张卡"。LOCAL_RANK 是 torchrun 的节点内编号，
# 与 Slurm 分到的物理 GPU 一一对应（顺序由 CUDA/ROCR_VISIBLE_DEVICES 决定）。
# 不 set_device 的话，默认所有进程都抢 cuda:0。
torch.cuda.set_device(local)

# ---------- 2. 组网：env:// 契约会合（MASTER_ADDR/PORT 由 sbatch 算好传入） ----------
# backend="nccl"：在 AMD 节点上实际是 RCCL（ROCm 版 NCCL，API 同名），GPU 间集合通信走它。
dist.init_process_group(backend="nccl")

# ---------- 3. 数据：16 GiB 全 1 张量，驻留显存 ----------
n = 1 << 32                               # 2^32 个 float32 = 16 GiB
t = torch.ones(n, dtype=torch.float32, device="cuda")

# ---------- 4. 计时（两个关键点，缺一不可） ----------
# a) barrier：8 个 rank 对齐起跑线，否则先到的先发、时间测不准；
# b) synchronize：CUDA 是异步执行模型——all_reduce 返回只代表 kernel 已提交，
#    不代表跑完。前后不同步会测出 0.000 s 的假带宽（实测踩过：67740 GB/s）。
dist.barrier()
torch.cuda.synchronize()
t0 = time.perf_counter()
dist.all_reduce(t)                        # SUM：结果应全为 world（8 个 1.0 之和）
torch.cuda.synchronize()
dt = time.perf_counter() - t0

# ---------- 5. 校验与报告（只让 rank 0 打一行，避免 8 行重复） ----------
ok = bool(torch.all(t == world))          # 每个元素都应等于 8.0
algbw = n * 4 / dt / 1e9                  # 算法带宽：单 rank 视角的数据量/耗时
busbw = 2 * (world - 1) / world * algbw   # 总线带宽：反映每根"网线"上的实际流量
                                           # 与网络线速对比要用这个（ring 的实际流量放大系数）
if rank == 0:
    print(f"torch nccl AllReduce 16GiB x {world} ranks: {dt:.3f} s | "
          f"algbw {algbw:.2f} GB/s | busbw {busbw:.2f} GB/s | "
          + ("checksum OK" if ok else "WRONG"), flush=True)

dist.destroy_process_group()              # 收尾：断开进程组，rank 0 最后退出
