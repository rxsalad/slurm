#include <pmix.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

/* 原生 PMIx 程序：不用 MPI，直接走 PMIx API 拿编号、交换数据。
   进程总数优先取标准键 PMIX_JOB_SIZE；ORTE server 不提供它（5.4 实测），
   退回 argv[1]。到 Slurm 下重跑同一二进制，看标准键是否可用（A/B）。 */
int main(int argc, char **argv) {
    pmix_proc_t myproc, peer;
    pmix_value_t value, *val = NULL;
    pmix_status_t rc;
    char msg[160];
    const char *src = "";
    int npeers = 0;

    rc = PMIx_Init(&myproc, NULL, 0);               /* 连上本节点的 PMIx server */
    if (rc != PMIX_SUCCESS) {
        fprintf(stderr, "PMIx_Init failed: %s\n", PMIx_Error_string(rc));
        return 1;
    }

    if (PMIx_Get(&myproc, PMIX_JOB_SIZE, NULL, 0, &val) == PMIX_SUCCESS) {
        npeers = val->data.uint32; PMIX_VALUE_RELEASE(val); src = "PMIX_JOB_SIZE";
    } else if (argc > 1) {
        npeers = atoi(argv[1]); src = "argv[1]";
    }
    if (npeers <= 0) { fprintf(stderr, "拿不到进程总数，用法: %s <nprocs>\n", argv[0]); return 1; }

    rc = PMIx_Get(&myproc, PMIX_HOSTNAME, NULL, 0, &val);
    if (rc == PMIX_SUCCESS) {
        snprintf(msg, sizeof(msg), "hello from rank %d on %s", myproc.rank, val->data.string);
        PMIX_VALUE_RELEASE(val);
    } else {
        snprintf(msg, sizeof(msg), "hello from rank %d", myproc.rank);
    }
    printf("%s (job size %d from %s)\n", msg, npeers, src);

    value.type = PMIX_STRING;
    value.data.string = msg;
    PMIx_Put(PMIX_GLOBAL, "greeting", &value);      /* 写进作业级 KVS */
    PMIx_Commit();
    rc = PMIx_Fence(NULL, 0, NULL, 0);               /* 全员栅栏 + 数据交换 */
    if (rc != PMIX_SUCCESS) {
        fprintf(stderr, "rank %d fence failed: %s\n", myproc.rank, PMIx_Error_string(rc));
        return 1;
    }

    sleep(3);    /* 全员先等 3 秒，确保查询时谁都没退出 */
    peer = myproc;
    peer.rank = (myproc.rank + 1) % npeers;          /* 取"下一个 rank"的 greeting 连成环 */
    rc = PMIx_Get(&peer, "greeting", NULL, 0, &val);
    if (rc == PMIX_SUCCESS)
        printf("rank %d got: %s\n", myproc.rank, val->data.string);
    else
        printf("rank %d: get peer failed: %s\n", myproc.rank, PMIx_Error_string(rc));

    PMIx_Finalize(NULL, 0);
    return 0;
}
