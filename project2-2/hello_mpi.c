/*
 * 最小 MPI 探测程序：看"MPI 任务是怎么被创建出来的"。
 *
 * 每个 rank 打印一行：MPI 自己的 rank/size、主机名、一次 MPI_Allreduce 的结果（校验用），
 * 以及各体系设置的"我是第几个"环境变量（OMPI_COMM_WORLD_RANK、PMIX_RANK、SLURM_PROCID），
 * 用来对比 mpirun 和 srun --mpi=pmix 到底各设了什么。
 * 设置环境变量 HELLO_ENV=1 时，每个 rank 还会列出自己环境里的 PMIX_* / OMPI_COMM_WORLD_* / 部分 SLURM_* 变量。
 *
 * 编译：mpicc -O2 -o hello_mpi hello_mpi.c
 * 不使用 GPU，也不依赖具体平台：rank 来自 MPI_Comm_rank，不读任何调度器的变量来决定逻辑。
 */
#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

extern char **environ;

static const char *e(const char *n) { const char *v = getenv(n); return v ? v : "-"; }

/* 只列我们关心的几类变量；先攒进一个缓冲区，最后一次性 printf，避免多个 rank 的输出交错 */
static int want(const char *kv) {
    return strncmp(kv, "PMIX_", 5) == 0 || strncmp(kv, "OMPI_COMM_WORLD_", 16) == 0 ||
           strncmp(kv, "SLURM_PROCID", 12) == 0 || strncmp(kv, "SLURM_LOCALID", 13) == 0 ||
           strncmp(kv, "SLURM_NODEID", 12) == 0 || strncmp(kv, "SLURM_NTASKS=", 13) == 0 ||
           strncmp(kv, "SLURM_STEP_ID", 13) == 0;
}

int main(int argc, char **argv) {
    MPI_Init(&argc, &argv);
    int r, s;
    MPI_Comm_rank(MPI_COMM_WORLD, &r);
    MPI_Comm_size(MPI_COMM_WORLD, &s);
    char host[256];
    gethostname(host, sizeof host);

    /* 每个 rank 贡献 r+1，求和应为 s(s+1)/2：能算对说明 rank 之间真的连通了 */
    double x = r + 1, y = 0;
    MPI_Allreduce(&x, &y, 1, MPI_DOUBLE, MPI_SUM, MPI_COMM_WORLD);

    printf("rank %d/%d host=%s allreduce=%g expect=%g %s | OMPI_RANK=%s PMIX_RANK=%s PMI_RANK=%s SLURM_PROCID=%s\n",
           r, s, host, y, s * (s + 1) / 2.0, (y == s * (s + 1) / 2.0) ? "OK" : "FAIL",
           e("OMPI_COMM_WORLD_RANK"), e("PMIX_RANK"), e("PMI_RANK"), e("SLURM_PROCID"));

    if (getenv("HELLO_ENV")) {
        static char buf[65536];
        int n = snprintf(buf, sizeof buf, "[rank %d] 环境变量：\n", r);
        for (char **p = environ; *p && n < (int)sizeof buf - 512; p++)
            if (want(*p)) n += snprintf(buf + n, sizeof buf - n, "[rank %d]   %s\n", r, *p);
        fputs(buf, stdout);
    }
    fflush(stdout);
    MPI_Finalize();
    return 0;
}
