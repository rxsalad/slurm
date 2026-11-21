#!/usr/bin/env python3
"""mpi4py 版 ping-pong：与 pingpong.c 等价，2 节点各 1 rank，1 GiB 往返"""
import numpy as np
from mpi4py import MPI

NBYTES = 1 << 30                       # 1 GiB
NFLOAT = NBYTES // 4                   # 2^28 个 float32

comm = MPI.COMM_WORLD
rank = comm.Get_rank()

buf = np.full(NFLOAT, 7.0, dtype=np.float32)   # 任意约定值

comm.Barrier()                          # 对齐起跑线
t0 = MPI.Wtime()
if rank == 0:
    comm.Send(buf, dest=1, tag=42)                      # 0 → 1：发 1 GiB（大写 Send：直接搬 buffer）
    comm.Recv(buf, source=1, tag=43)                    # 收回
    bad = bool(np.any(buf != 7.0))                      # 校验回程
    bad_remote = comm.recv(source=1, tag=44)            # 对端校验结果（小写 recv：走 pickle）
elif rank == 1:
    comm.Recv(buf, source=0, tag=42)                    # 收 1 GiB
    bad = bool(np.any(buf != 7.0))                      # 校验去程
    comm.Send(buf, dest=0, tag=43)                      # 原样打回
    comm.send(bad, dest=0, tag=44)                      # 汇报校验（小写 send：一个 Python 对象）
dt = MPI.Wtime() - t0
if rank == 0:
    bw = 2 * NBYTES / dt / 1e9
    print(f"ping-pong 1GiB x 2 (2 ranks): {dt:.3f} s | 单向带宽 {bw:.2f} GB/s | "
          + ("checksum OK" if not (bad or bad_remote) else "WRONG"))
