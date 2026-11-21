import os, socket, subprocess

# 不用 MPI/PMIx/mpirun：身份来自 SLURM_* 环境变量，通信用裸 TCP
procid = int(os.environ["SLURM_PROCID"])
nnodes = int(os.environ["SLURM_NNODES"])
myhost = os.environ["SLURMD_NODENAME"]                       # 本节点主机名（/etc/hosts 可解析）
first = subprocess.check_output(                             # 分配的第一个节点
    ["scontrol", "show", "hostnames", os.environ["SLURM_JOB_NODELIST"]], text=True).split()[0]

if procid == 0:
    srv = socket.socket()
    srv.bind((myhost, 9753)); srv.listen(4)
    print(f"rank 0 on {myhost}: listening", flush=True)
    for _ in range(nnodes - 1):
        conn, _ = srv.accept()
        print(f"rank 0 on {myhost}: got: {conn.recv(128).decode()}", flush=True)
        conn.close()
else:
    s = socket.create_connection((first, 9753), timeout=10)  # 跨节点连 rank 0
    s.sendall(f"hello from rank {procid} on {myhost}".encode())
    s.close()
