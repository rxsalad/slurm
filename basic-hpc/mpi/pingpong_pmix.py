#!/usr/bin/env python3
"""PMIx 控制面驱动 MPI 数据面：2 节点各 1 rank。

ping-pong 的参数（buffer 大小、轮数）只有 rank 0 知道，
经 PMIx KVS 分发（Put/Commit/Fence/Get，不经 MPI_Bcast），
所有 rank 取到参数后按它执行 MPI ping-pong。

MPI 库自己不读应用的 KVS（它在 MPI_Init 里只换自己的 btl 端点），
"让 MPI 用上 PMIx 的结果"靠程序桥接：Get 到的值直接喂给后续的
MPI 调用——桥接点共三处，代码里标了【桥接】。
"""
import numpy as np
import pmix
from mpi4py import MPI

# ---------- 控制面：PMIx 分发参数 ----------
pyclient = pmix.PMIxClient()
rc, proc = pyclient.init([])
assert rc == 0, pyclient.error_string(rc)

if proc["rank"] == 0:                                   # 只有 rank 0 知道参数
    rc = pyclient.put(pmix.PMIX_GLOBAL, "pingpong.nbytes",
                      {"value": 1 << 30, "val_type": pmix.PMIX_UINT32})
    assert rc == 0, pyclient.error_string(rc)
    rc = pyclient.put(pmix.PMIX_GLOBAL, "pingpong.rounds",
                      {"value": 2, "val_type": pmix.PMIX_UINT32})
    assert rc == 0, pyclient.error_string(rc)
rc = pyclient.commit()
assert rc == 0, pyclient.error_string(rc)
rc = pyclient.fence([], [])                             # 全员栅栏 + KVS 交换
assert rc == 0, pyclient.error_string(rc)

# ⚠️ Put 的数据挂在调用者（rank 0）名下，取的时候必须指 rank 0，
#    用自己的 rank 去取会 PMIX_ERR_TIMEOUT（见文档 5.5）
cfgsrc = {"nspace": proc["nspace"], "rank": 0}
rc, v = pyclient.get(cfgsrc, "pingpong.nbytes", [])    # 每个 rank 各自取参数
assert rc == 0, pyclient.error_string(rc)
NBYTES = v["value"]                                     # PMIx 的结果进入程序变量
rc, v = pyclient.get(cfgsrc, "pingpong.rounds", [])
assert rc == 0, pyclient.error_string(rc)
ROUNDS = v["value"]                                     # 同上
print(f"rank {proc['rank']}: config from PMIx KVS: nbytes={NBYTES}, rounds={ROUNDS}")

# ---------- 数据面：MPI ping-pong（按 PMIx 分发的参数执行）----------
comm = MPI.COMM_WORLD
rank = comm.Get_rank()

buf = np.full(NBYTES // 4, 7.0, dtype=np.float32)  # 【桥接 1】PMIx 取回的 NBYTES 决定
                                                  #   MPI 要搬运的数据量（不经 MPI_Bcast）
bad = False
t_total = 0.0
for r in range(ROUNDS):                           # 【桥接 2】PMIx 取回的 ROUNDS 决定轮数
    comm.Barrier()
    t0 = MPI.Wtime()
    if rank == 0:
        comm.Send(buf, dest=1, tag=42)           # 【桥接 3】这条 MPI 消息的长度 = len(buf)，
        comm.Recv(buf, source=1, tag=43)         #   其源头就是 PMIx KVS 里的 pingpong.nbytes
        bad |= bool(np.any(buf != 7.0))
        bad_remote = comm.recv(source=1, tag=44)
    elif rank == 1:
        comm.Recv(buf, source=0, tag=42)
        bad |= bool(np.any(buf != 7.0))
        comm.Send(buf, dest=0, tag=43)
        comm.send(bad, dest=0, tag=44)
    t_total += MPI.Wtime() - t0

if rank == 0:
    bw = 2 * NBYTES * ROUNDS / t_total / 1e9       # 带宽计算用的也是 PMIx 来的两个参数
    print(f"MPI ping-pong {NBYTES/2**30:.0f}GiB x {ROUNDS} rounds: {t_total:.3f} s | "
          f"单向带宽 {bw:.2f} GB/s | " + ("checksum OK" if not (bad or bad_remote) else "WRONG"))

pyclient.finalize([])
