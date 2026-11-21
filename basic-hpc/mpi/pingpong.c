#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>

#define NBYTES (1UL << 30)              /* 1 GiB */
#define NFLOAT (NBYTES / sizeof(float)) /* 2^28 个 float */

int main(int argc, char **argv) {
    int rank, bad = 0, bad_remote = 0;
    float *buf = malloc(NBYTES);
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    for (long i = 0; i < NFLOAT; i++) buf[i] = 7.0f;   /* 任意约定值 */

    MPI_Barrier(MPI_COMM_WORLD);      /* 对齐起跑线 */
    double t0 = MPI_Wtime();
    if (rank == 0) {
        MPI_Send(buf, NFLOAT, MPI_FLOAT, 1, 42, MPI_COMM_WORLD);                            /* 0 → 1：发 1 GiB */
        MPI_Recv(buf, NFLOAT, MPI_FLOAT, 1, 43, MPI_COMM_WORLD, MPI_STATUS_IGNORE);   /* 收回 */
        for (long i = 0; i < NFLOAT; i++) if (buf[i] != 7.0f) { bad = 1; break; }      /* 校验回程 */
        MPI_Recv(&bad_remote, 1, MPI_INT, 1, 44, MPI_COMM_WORLD, MPI_STATUS_IGNORE);   /* 对端的校验结果 */
    } else {
        MPI_Recv(buf, NFLOAT, MPI_FLOAT, 0, 42, MPI_COMM_WORLD, MPI_STATUS_IGNORE);   /* 收 1 GiB */
        for (long i = 0; i < NFLOAT; i++) if (buf[i] != 7.0f) { bad = 1; break; }     /* 校验去程 */
        MPI_Send(buf, NFLOAT, MPI_FLOAT, 0, 43, MPI_COMM_WORLD);                            /* 原样打回 */
        MPI_Send(&bad, 1, MPI_INT, 0, 44, MPI_COMM_WORLD);                                   /* 汇报校验 */
    }
    double dt = MPI_Wtime() - t0;
    if (rank == 0)
        printf("ping-pong 1GiB x 2 (2 ranks): %.3f s | 单向带宽 %.2f GB/s | %s\n",
               dt, 2.0 * NBYTES / dt / 1e9, (bad || bad_remote) ? "WRONG" : "checksum OK");
    free(buf);
    MPI_Finalize();
    return 0;
}
