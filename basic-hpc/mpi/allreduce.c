#include <mpi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define NBYTES (1UL << 30)              /* 1 GiB */
#define NFLOAT (NBYTES / sizeof(float)) /* 2^28 个 float */

int main(int argc, char **argv) {
    int rank, size, bad = 0;
    float *send = malloc(NBYTES), *recv = malloc(NBYTES);
    MPI_Init(&argc, &argv);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);
    for (long i = 0; i < NFLOAT; i++) send[i] = 1.0f;   /* 每个 rank 贡献 1.0 */
    memset(recv, 0, NBYTES);
    MPI_Barrier(MPI_COMM_WORLD);                         /* 对齐起跑线 */
    double t0 = MPI_Wtime();
    MPI_Allreduce(send, recv, NFLOAT, MPI_FLOAT, MPI_SUM, MPI_COMM_WORLD);
    double dt = MPI_Wtime() - t0;
    for (long i = 0; i < NFLOAT; i++) if (recv[i] != (float)size) { bad = 1; break; }
    if (rank == 0) {
        double algbw = NBYTES / dt / 1e9;                       /* 算法带宽 */
        double busbw = 2.0 * (size - 1) / size * algbw;         /* 总线带宽 */
        printf("AllReduce SUM 1GiB float x %d ranks: %.3f s | algbw %.2f GB/s | busbw %.2f GB/s | %s\n",
               size, dt, algbw, busbw, bad ? "WRONG" : "checksum OK");
    }
    free(send); free(recv);
    MPI_Finalize();
    return 0;
}
