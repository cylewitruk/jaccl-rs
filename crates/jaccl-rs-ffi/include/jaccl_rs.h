/*
 * jaccl-rs C ABI: blocking JACCL collectives over RDMA on Thunderbolt, with
 * per-call timeouts and abort. Link against libjaccl_rs_ffi.dylib.
 *
 * Threads: one call at a time per group. A second data call on a group
 * while one runs returns JACCL_RS_ERR_BUSY. jaccl_rs_rank, jaccl_rs_size,
 * jaccl_rs_check and the abort-handle functions may be called from any
 * thread at any time.
 *
 * Faults: a call that fails, times out or is aborted poisons its group.
 * Every later call returns the same status. A collective is never resumed:
 * free the group and create a new one, and free the old group first,
 * because Apple's provider allows few queue pairs per process.
 *
 * Buffers: the caller owns every buffer and keeps it valid for the duration
 * of the call. Input may be shared with other calls but must not change;
 * output may be uninitialized, and nothing else may read or write it until
 * the call returns. Input and output must not overlap. A buffer may be NULL
 * only when its length is 0. Output is untouched when a call returns
 * JACCL_RS_ERR_INVALID or JACCL_RS_ERR_BUSY; after another failure its
 * contents are unspecified.
 *
 * Timeouts are in nanoseconds; a negative value waits indefinitely.
 */

#ifndef JACCL_RS_H
#define JACCL_RS_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* The ABI version this header describes; see jaccl_rs_abi_version. */
#define JACCL_RS_ABI_VERSION 1u

/* Status codes. */
#define JACCL_RS_OK 0
/* An argument or the configuration is invalid; the group is unchanged. */
#define JACCL_RS_ERR_INVALID (-1)
/* A deadline passed (the call's timeout, or setup's). */
#define JACCL_RS_ERR_TIMEOUT (-2)
/* The group was aborted, by this process or (with the abort channel) a peer. */
#define JACCL_RS_ERR_ABORTED (-3)
/* A transfer, verbs call or side channel operation failed. */
#define JACCL_RS_ERR_FAILED (-4)
/* Another call is running on this group; nothing was done. */
#define JACCL_RS_ERR_BUSY (-5)
/* A bug in jaccl-rs (a caught panic); the group is aborted. */
#define JACCL_RS_ERR_INTERNAL (-6)
/* librdma.dylib can't be loaded (macOS before 26.2). */
#define JACCL_RS_ERR_UNAVAILABLE (-7)

/* jaccl_rs_init flags. */
/* Prefer a ring to a mesh when the devices form both. */
#define JACCL_RS_PREFER_RING (1u << 0)
/*
 * Keep the TCP side channel open to carry aborts: a fault on any rank, or
 * its process exiting, aborts every rank. All ranks must set it, so it
 * can't be used with MLX ranks.
 */
#define JACCL_RS_ABORT_CHANNEL (1u << 1)

typedef struct jaccl_rs_group jaccl_rs_group;
typedef struct jaccl_rs_abort_handle jaccl_rs_abort_handle;

/* The library's ABI version; compare with JACCL_RS_ABI_VERSION. */
uint32_t jaccl_rs_abi_version(void);

/*
 * Forms rank `rank`'s group, exchanging addresses through JACCL's TCP side
 * channel at `coordinator` ("ip:port", where rank 0 listens).
 *
 * `devices_json` is the text (not a path) of JACCL's device file, as in
 * MLX_IBV_DEVICES: devices[src][dst] is null, a device name or a list of
 * names. Use one device per pair (one wire) beside MLX's own group, to stay
 * within the queue pair limit. Ranks forming several groups must form them
 * in the same order.
 *
 * `setup_timeout_ns` bounds connecting, the address exchange and the abort
 * channel handshake. On success, stores the group in `*out`; otherwise
 * stores NULL (when `out` isn't NULL).
 */
int32_t jaccl_rs_init(int32_t rank, const char *devices_json, const char *coordinator,
                      uint32_t flags, int64_t setup_timeout_ns, jaccl_rs_group **out);

/* This rank, or JACCL_RS_ERR_INVALID if `group` is NULL. */
int32_t jaccl_rs_rank(const jaccl_rs_group *group);

/* The number of ranks, or JACCL_RS_ERR_INVALID if `group` is NULL. */
int32_t jaccl_rs_size(const jaccl_rs_group *group);

/*
 * Gathers every rank's `n_bytes` of `input` into `output`, rank r's at
 * output + r * n_bytes. `output_capacity` must be at least size * n_bytes.
 */
int32_t jaccl_rs_all_gather(jaccl_rs_group *group, const void *input, size_t n_bytes,
                            void *output, size_t output_capacity, int64_t timeout_ns);

/* Sends `n_bytes` to rank `dst`, which must receive exactly as many. */
int32_t jaccl_rs_send(jaccl_rs_group *group, const void *data, size_t n_bytes, int32_t dst,
                      int64_t timeout_ns);

/* Receives exactly `n_bytes` from rank `src` into `output`. */
int32_t jaccl_rs_recv(jaccl_rs_group *group, void *output, size_t n_bytes, int32_t src,
                      int64_t timeout_ns);

/* Waits for every rank. */
int32_t jaccl_rs_barrier(jaccl_rs_group *group, int64_t timeout_ns);

/*
 * JACCL_RS_OK while the group is usable, else the status that poisoned it.
 * Doesn't wait for a running call.
 */
int32_t jaccl_rs_check(const jaccl_rs_group *group);

/*
 * A handle that aborts `group` from any thread, or NULL if `group` is NULL.
 * It may outlive the group, but never affects another group. Free it with
 * jaccl_rs_abort_handle_free.
 */
jaccl_rs_abort_handle *jaccl_rs_abort_handle_new(const jaccl_rs_group *group);

/*
 * Aborts the handle's group for `reason` (may be NULL): calls blocked in it
 * return JACCL_RS_ERR_ABORTED, and with the abort channel, so do every
 * peer's. Has no effect once the group stopped or was freed.
 */
int32_t jaccl_rs_abort(const jaccl_rs_abort_handle *handle, const char *reason);

/* Frees an abort handle; NULL is ignored. Every call using it must have
 * returned (for example, join the watchdog thread first). */
void jaccl_rs_abort_handle_free(jaccl_rs_abort_handle *handle);

/*
 * Frees a group: closes its connections (without aborting the peers) and
 * releases its RDMA resources. No call may be running on it. NULL is
 * ignored.
 */
void jaccl_rs_free(jaccl_rs_group *group);

/*
 * A description of the most recent failure on this thread, or "" if none.
 * Valid until this thread's next failing call or its exit; copy it to keep
 * it or pass it to another thread.
 */
const char *jaccl_rs_last_error(void);

#ifdef __cplusplus
}
#endif

#endif /* JACCL_RS_H */
