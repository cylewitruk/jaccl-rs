/* Two-rank hardware check. Pass rank, devices JSON text, coordinator
 * address, and one of mesh, ring, channel, set, staging, staging-set. Compile without NDEBUG. */
#include "jaccl_rs.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static const int64_t limit = 8000000000LL;

/* Stop at the first failing call with its provider diagnostic. */
static void check(int32_t rc) {
    if (rc) {
        fprintf(stderr, "%d: %s\n", rc, jaccl_rs_last_error());
        exit(1);
    }
}

struct progress {
    size_t rank;
    size_t consumed[2];
};

/* Fill transport-owned storage directly with a rank-specific pattern. */
static int32_t produce(void *ctx, size_t offset, uint8_t *dst, size_t len) {
    const struct progress *p = ctx;
    for (size_t i = 0; i < len; ++i)
        dst[i] = (uint8_t)(offset + i + p->rank);
    return 0;
}

/* Verify rank-local offsets and read each byte before returning credit. */
static int32_t consume(void *ctx, size_t rank, size_t offset, const uint8_t *src, size_t len) {
    struct progress *p = ctx;
    assert(rank < 2 && offset == p->consumed[rank]);
    for (size_t i = 0; i < len; ++i)
        assert(src[i] == (uint8_t)(offset + i + rank));
    p->consumed[rank] += len;
    return 0;
}

/* Reject one chunk after the group has entered its wire protocol. */
static int32_t reject(void *ctx, size_t offset, uint8_t *dst, size_t len) {
    (void)ctx;
    (void)offset;
    (void)dst;
    (void)len;
    return -1;
}

/* Exercise direct callbacks, in-place and disjoint typed reductions. */
static void collectives(int rank, const char *json, const char *addr, uint32_t flags) {
    jaccl_rs_group *g = NULL;
    check(jaccl_rs_init(rank, json, addr, flags | JACCL_RS_MAPPED, limit, &g));
    assert(jaccl_rs_size(g) == 2);
    struct progress p = { .rank = (size_t)rank };
    const size_t n = 1572875;
    check(jaccl_rs_all_gather_with(g, n, &p, produce, consume, limit));
    assert(p.consumed[0] == n && p.consumed[1] == n);

    int32_t x[] = { rank, rank + 1, rank + 2, rank + 3 };
    int32_t y[4] = {0};
    assert(jaccl_rs_all_reduce(g, JACCL_RS_I32, JACCL_RS_MAX, x, 4, y, 3, limit)
           == JACCL_RS_ERR_INVALID);
    check(jaccl_rs_all_reduce(g, JACCL_RS_I32, JACCL_RS_MAX, x, 4, y, 4, limit));
    assert(y[0] == 1 && y[3] == 4);
    check(jaccl_rs_sum_scatter(g, JACCL_RS_I32, x, 4, y, 2, limit));
    assert(y[0] == 1 + 4 * rank && y[1] == 3 + 4 * rank);
    check(jaccl_rs_all_reduce(g, JACCL_RS_I32, JACCL_RS_SUM, x, 4, x, 4, limit));
    assert(x[0] == 1 && x[3] == 7);
    check(jaccl_rs_barrier(g, limit));
    assert(jaccl_rs_all_gather_with(g, SIZE_MAX, &p, produce, consume, limit)
           == JACCL_RS_ERR_INVALID);
    check(jaccl_rs_check(g));
    assert(jaccl_rs_all_gather_with(g, 1, &p, reject, consume, limit) == JACCL_RS_ERR_FAILED);
    assert(jaccl_rs_check(g) != JACCL_RS_OK);
    jaccl_rs_free(g);
}

/* Reuse the same registrations and lease across direct and segmented sends. */
static void messages(int rank, const char *json, const char *addr, int set, int staging) {
    jaccl_rs_channel *ch = NULL;
    jaccl_rs_channel_options opts = {
        .size = sizeof(opts), .reserved = JACCL_RS_MAPPED, .recv_slot_bytes = 8192
    };
    if (staging) opts.reserved |= JACCL_RS_MAPPED_STAGING;
    if (set) {
        const int32_t peer = 1 - rank;
        const jaccl_rs_channel_options *options[] = {&opts};
        check(jaccl_rs_channel_set_open(rank, json, addr, 1, 1, &peer, options, NULL,
                                        opts.reserved, limit, &ch));
    } else {
        check(jaccl_rs_channel_open(rank, json, addr, &opts, limit, &ch));
    }
    jaccl_rs_region *tx[2];
    assert(jaccl_rs_regions_new(ch, SIZE_MAX, 2, tx) == JACCL_RS_ERR_INVALID);
    assert(!tx[0] && !tx[1]);
    check(jaccl_rs_regions_new(ch, 16385, 2, tx));
#ifdef __linux__
    jaccl_rs_region *duplicate = tx[0];
    if (staging) {
        check(jaccl_rs_regions_new(ch, 1, 1, &duplicate));
        jaccl_rs_region_free(duplicate);
    } else {
        assert(jaccl_rs_regions_new(ch, 1, 1, &duplicate) == JACCL_RS_ERR_INVALID);
        assert(!duplicate);
    }
#endif
    jaccl_rs_lease *lease = jaccl_rs_lease_new();
    const size_t sizes[] = {1, 4032, 4033, 8128, 8129, 16385, 0, 7};
    jaccl_rs_view view;
    for (size_t i = 0; i < sizeof(sizes) / sizeof(*sizes); ++i) {
        size_t n = sizes[i];
        jaccl_rs_region *buf = tx[i % 2];
        uint8_t *data = NULL;
        check(jaccl_rs_region_data(buf, &data));
        memset(data, rank + 1, n);
        if (!rank) {
            uint64_t ticket = 0;
            check(jaccl_rs_region_post(ch, buf, n, i, 0, &ticket, i ? limit : 0));
            assert(ticket);
            check(jaccl_rs_lease_take(ch, lease, ticket, &view, limit));
            assert(!view.request);
        } else {
            check(jaccl_rs_lease_take(ch, lease, 0, &view, limit));
            assert(view.request);
            check(jaccl_rs_region_post(ch, buf, n, i, view.request, NULL, limit));
        }
        assert(jaccl_rs_region_data(buf, &data) == JACCL_RS_ERR_BUSY && !data);
        assert(view.tag == i && view.len == n && view.in_slot == (n <= 8128));
        for (size_t j = 0; j < n; ++j)
            assert(view.data[j] == 2 - rank);
        jaccl_rs_lease_release(lease);
        int rc = jaccl_rs_region_reclaim(ch, buf, 0);
        if (rc == JACCL_RS_ERR_WOULD_BLOCK)
            rc = jaccl_rs_region_reclaim(ch, buf, limit);
        check(rc);
    }
    jaccl_rs_lease_free(lease);
    jaccl_rs_region_free(tx[0]);
    jaccl_rs_region_free(tx[1]);
    check(jaccl_rs_channel_close(ch, limit));
}

/* Both ranks select the same protocol and coordinator. */
int main(int argc, char **argv) {
    if (argc != 5) return 2;
    int rank = atoi(argv[1]);
    int staging = !strcmp(argv[4], "staging") || !strcmp(argv[4], "staging-set");
    int set = !strcmp(argv[4], "set") || !strcmp(argv[4], "staging-set");
    if (set || staging || !strcmp(argv[4], "channel"))
        messages(rank, argv[2], argv[3], set, staging);
    else if (!strcmp(argv[4], "mesh") || !strcmp(argv[4], "ring"))
        collectives(rank, argv[2], argv[3], !strcmp(argv[4], "ring") ? JACCL_RS_PREFER_RING : 0);
    else return 2;
    printf("PASS %s rank %d\n", argv[4], rank);
    return 0;
}
