/* Four ranks on a line. Pass rank, device matrix JSON and coordinator.
 * The two inner ranks forward without application payload storage.
 */
#include "jaccl_rs.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(expr) do { if ((expr) != JACCL_RS_OK) { \
    fprintf(stderr, "%s: %s\n", #expr, jaccl_rs_last_error()); return 1; \
} } while (0)

int main(int argc, char **argv) {
    if (argc != 4) return 2;
    const int rank = atoi(argv[1]);
    const int64_t timeout = 5000000000LL;
    const unsigned flags = JACCL_RS_ROUTED | JACCL_RS_MAPPED | JACCL_RS_ABORT_CHANNEL;
    jaccl_rs_group *group = NULL;
    CHECK(jaccl_rs_init(rank, argv[2], argv[3], flags, timeout, &group));
    if (jaccl_rs_size(group) != 4) return 2;

    const size_t n = 1048593;
    unsigned char *data = NULL;
    if (rank == 0 || rank == 3) {
        data = malloc(n);
        if (!data) return 1;
    }
    for (int src = 0; src <= 3; src += 3) {
        const int dst = 3 - src;
        if (rank == src) {
            for (size_t i = 0; i < n; ++i) data[i] = (unsigned char)(src + i + i / 4096);
            CHECK(jaccl_rs_send(group, data, n, dst, timeout));
        } else if (rank == dst) {
            memset(data, 0, n);
            CHECK(jaccl_rs_recv(group, data, n, src, timeout));
            for (size_t i = 0; i < n; ++i)
                if (data[i] != (unsigned char)(src + i + i / 4096)) return 1;
        } else {
            CHECK(jaccl_rs_forward(group, src, dst, n, timeout));
        }
    }
    free(data);

    int32_t value = rank + 1, all[4], sum;
    CHECK(jaccl_rs_all_gather(group, &value, sizeof(value), all, sizeof(all), timeout));
    for (int i = 0; i < 4; ++i)
        if (all[i] != i + 1) return 1;
    CHECK(jaccl_rs_all_reduce(group, JACCL_RS_I32, JACCL_RS_SUM, &value, 1, &sum, 1, timeout));
    if (sum != 10) return 1;
    CHECK(jaccl_rs_sum_scatter(group, JACCL_RS_I32, all, 4, &sum, 1, timeout));
    if (sum != 4 * value) return 1;
    CHECK(jaccl_rs_barrier(group, timeout));
    CHECK(jaccl_rs_close(group, timeout));
    printf("PASS rank %d\n", rank);
    return 0;
}
