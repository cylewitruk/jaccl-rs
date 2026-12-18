/* A C client of jaccl_rs.h: checks the ABI without RDMA hardware. */

#include <stdio.h>
#include <string.h>

#include "jaccl_rs.h"

#define CHECK(condition)                                                                   \
    do {                                                                                   \
        if (!(condition)) {                                                                \
            fprintf(stderr, "%s:%d: %s (last error: %s)\n", __FILE__, __LINE__, #condition, \
                    jaccl_rs_last_error());                                                \
            return 1;                                                                      \
        }                                                                                  \
    } while (0)

static const char *DEVICES = "[[null, \"rdma_en0\"], [\"rdma_en0\", null]]";

int main(int argc, char **argv) {
    if (argc != 2) {
        fprintf(stderr, "usage: client <unused coordinator ip:port>\n");
        return 2;
    }
    const char *coordinator = argv[1];
    CHECK(jaccl_rs_abi_version() == JACCL_RS_ABI_VERSION);
    CHECK(strcmp(jaccl_rs_last_error(), "") == 0);

    /* Invalid arguments: rejected, *out cleared, a reason recorded. */
    jaccl_rs_group *group = (jaccl_rs_group *)&group;
    CHECK(jaccl_rs_init(0, DEVICES, coordinator, 1u << 7, -1, &group) == JACCL_RS_ERR_INVALID);
    CHECK(group == NULL);
    CHECK(strstr(jaccl_rs_last_error(), "unknown flags") != NULL);
    CHECK(jaccl_rs_init(0, "[[null", coordinator, 0, -1, &group) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_init(0, NULL, coordinator, 0, -1, &group) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_init(0, DEVICES, coordinator, 0, -1, NULL) == JACCL_RS_ERR_INVALID);

    /* No peer: setup times out (or stops early without librdma.dylib). */
    int32_t status = jaccl_rs_init(0, DEVICES, coordinator, JACCL_RS_ABORT_CHANNEL, 100000000, &group);
    CHECK(status == JACCL_RS_ERR_TIMEOUT || status == JACCL_RS_ERR_UNAVAILABLE);
    CHECK(group == NULL);

    /* NULL groups and handles. */
    char buffer[16];
    CHECK(jaccl_rs_rank(NULL) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_size(NULL) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_all_gather(NULL, buffer, 8, buffer + 8, 8, -1) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_send(NULL, buffer, 8, 1, -1) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_recv(NULL, buffer, 8, 1, -1) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_forward(NULL, 0, 2, 8, -1) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_barrier(NULL, -1) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_check(NULL) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_abort_handle_new(NULL) == NULL);
    CHECK(jaccl_rs_abort(NULL, "reason") == JACCL_RS_ERR_INVALID);
    jaccl_rs_abort_handle_free(NULL);
    CHECK(jaccl_rs_close(NULL, 0) == JACCL_RS_ERR_INVALID);
    jaccl_rs_free(NULL);

    /* Channels. */
    CHECK(jaccl_rs_channel_version() >= 1);
    jaccl_rs_channel_options options = {0};
    options.size = 4;
    jaccl_rs_channel *channel = (jaccl_rs_channel *)&channel;
    CHECK(jaccl_rs_channel_open(0, DEVICES, coordinator, &options, -1, &channel) ==
          JACCL_RS_ERR_INVALID);
    CHECK(channel == NULL);
    CHECK(strstr(jaccl_rs_last_error(), "options size") != NULL);
    options.size = sizeof options;
    status = jaccl_rs_channel_open(0, DEVICES, coordinator, &options, 100000000, &channel);
    CHECK(status == JACCL_RS_ERR_TIMEOUT || status == JACCL_RS_ERR_UNAVAILABLE);
    CHECK(channel == NULL);
    uint64_t ticket = 0, tag = 0, request = 0;
    size_t len = 0;
    uint32_t count = 0;
    CHECK(jaccl_rs_channel_submit(NULL, 0, buffer, 8, 0, &ticket) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_channel_send(NULL, 0, buffer, 8, 0) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_channel_reply(NULL, 1, 0, buffer, 8, 0) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_channel_recv(NULL, 1, buffer, 8, 0, &len, &tag) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_channel_serve(NULL, buffer, 8, 0, &len, &tag, &request) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_channel_poll(NULL, NULL, 0, &count) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_channel_check(NULL) == JACCL_RS_ERR_INVALID);
    CHECK(jaccl_rs_channel_abort_handle_new(NULL) == NULL);
    jaccl_rs_channel_free(NULL);

    puts("ok");
    return 0;
}
