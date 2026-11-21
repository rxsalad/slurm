#include <pmix.h>
#include <stdio.h>

int main(void) {
    pmix_proc_t myproc;
    pmix_value_t *val = NULL;
    PMIx_Init(&myproc, NULL, 0);
    if (myproc.rank == 0) {
        const char *keys[] = {PMIX_JOB_SIZE, PMIX_UNIV_SIZE, PMIX_LOCAL_SIZE,
                              PMIX_MAX_PROCS, PMIX_JOB_NUM_APPS, PMIX_LOCAL_PEERS};
        for (unsigned i = 0; i < sizeof(keys)/sizeof(*keys); i++) {
            pmix_status_t rc = PMIx_Get(&myproc, keys[i], NULL, 0, &val);
            if (rc == PMIX_SUCCESS)
                { printf("%-18s = %u\n", keys[i], val->data.uint32); PMIX_VALUE_RELEASE(val); }
            else printf("%-18s -> %s\n", keys[i], PMIx_Error_string(rc));
        }
    }
    PMIx_Finalize(NULL, 0);
    return 0;
}
