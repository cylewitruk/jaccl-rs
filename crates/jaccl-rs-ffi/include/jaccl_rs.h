/*
 * jaccl-rs C ABI: blocking JACCL collectives over RDMA on Thunderbolt, with
 * per-call timeouts and abort. Link against libjaccl_rs_ffi.dylib on
 * macOS or libjaccl_rs_ffi.so on Linux.
 *
 * Threads: one call at a time per group. A second data call on a group
 * while one runs returns JACCL_RS_ERR_BUSY. jaccl_rs_rank, jaccl_rs_size,
 * jaccl_rs_check and the abort-handle functions may be called from any
 * thread at any time.
 *
 * JACCL_RS_ERR_INVALID and JACCL_RS_ERR_BUSY leave the group unchanged.
 * A transfer fault, timeout or abort stops the group. A caught panic
 * returns JACCL_RS_ERR_INTERNAL and aborts the group. Use jaccl_rs_check
 * to query the group state. Free a stopped group before creating another.
 *
 * Unless specified otherwise, the caller owns every buffer for the duration
 * of the call. Input may be shared with other calls but must not change;
 * output may be uninitialized, and nothing else may read or write it until
 * the call returns. Input and output must not overlap. A buffer may be NULL
 * only when its length is 0. Output is untouched when a call returns
 * JACCL_RS_ERR_INVALID or JACCL_RS_ERR_BUSY (for jaccl_rs_channel_exchange,
 * only while `*ticket` is 0: the reply is written into `out` as it
 * arrives); after another failure its contents are unspecified. Buffers
 * given to jaccl_rs_channel_submit_into follow their own rules there.
 *
 * Timeouts are in nanoseconds. A negative value waits indefinitely.
 * For group setup, transfers and barriers, zero sets an immediate deadline.
 * A transfer or barrier timeout stops the group. Subsequent calls to
 * jaccl_rs_check return JACCL_RS_ERR_TIMEOUT.
 * Use the channel operations below for nonblocking message calls.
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
/* Native provider unavailable (Apple librdma or Linux tb_uc). */
#define JACCL_RS_ERR_UNAVAILABLE (-7)
/* Channels: nothing could be done without waiting; nothing was accepted. */
#define JACCL_RS_ERR_WOULD_BLOCK (-8)
/* Channels: the output is too small; *len is the size needed, and the message stays queued. */
#define JACCL_RS_ERR_TRUNCATED (-9)
/* Channels: the peer closed the channel. */
#define JACCL_RS_ERR_CLOSED (-10)
#define JACCL_RS_ERR_OUTCOME_UNKNOWN (-11) /* a channel set member couldn't learn the outcome */

/* jaccl_rs_init flags. */
/* Cooperative routing, one device per edge. All ranks must opt in.
 * Overrides PREFER_RING. Requires a symmetric connected graph. */
#define JACCL_RS_ROUTED (1u << 4)
/* Prefer a ring to a mesh when the devices form both. */
#define JACCL_RS_PREFER_RING (1u << 0)
/*
 * Keep the TCP side channel open to carry aborts: a fault on any rank, or
 * its process exiting, aborts every rank. All ranks must set it, so it
 * can't be used with MLX ranks.
 */
#define JACCL_RS_ABORT_CHANNEL (1u << 1)
/* Request Linux DMA arenas and enable channel receive leases. Apple
 * already registers its slots. Set on init, channel set flags or the
 * channel options reserved field for open and connect_fd. */
#define JACCL_RS_MAPPED (1u << 2)
/* Channels only. Reserve the Linux TX mapping for staging ordinary and
 * segmented sends. Caller regions then use host storage. Independent of
 * JACCL_RS_MAPPED, which selects RX leases. No effect on Apple. */
#define JACCL_RS_MAPPED_STAGING (1u << 3)

typedef struct jaccl_rs_group jaccl_rs_group;
typedef struct jaccl_rs_abort_handle jaccl_rs_abort_handle;

/* Compare with JACCL_RS_ABI_VERSION. Detect additive entry points
 * (including mapped channels and streaming gather) by symbol. */
uint32_t jaccl_rs_abi_version(void);

/*
 * Forms rank `rank`'s group, exchanging addresses through JACCL's TCP side
 * channel at `coordinator` ("ip:port", where rank 0 listens).
 *
 * `devices_json` is the text (not a path) of JACCL's device file, as in
 * MLX_IBV_DEVICES: devices[src][dst] is null, a device name or a list of
 * names. On Linux a device is /dev/tbuc-...@local-IPv4.
 * Use one device per pair (one wire) beside MLX's own group, to stay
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

/* Streaming gather. Every rank calls this protocol with the same byte
 * count. A mismatch can desynchronize subsequent transfers without
 * an error. Calls are synchronous on the calling thread. Produce must write
 * all len bytes. Consume sees read-only bytes from rank at rank-local
 * offset. Neither callback may retain a pointer, unwind or reenter the
 * group. A nonzero callback result stops the local group with
 * JACCL_RS_ERR_FAILED. With the abort channel, peers receive an abort.
 * Otherwise they may wait until timeout. A timeout cannot interrupt a
 * running callback. */
typedef int32_t (*jaccl_rs_produce)(void *ctx, size_t offset, uint8_t *dst, size_t len);
typedef int32_t (*jaccl_rs_consume)(void *ctx, size_t rank, size_t offset, const uint8_t *src, size_t len);
int32_t jaccl_rs_all_gather_with(jaccl_rs_group *group, size_t bytes, void *ctx,
                                 jaccl_rs_produce produce, jaccl_rs_consume consume,
                                 int64_t timeout_ns);

/* Typed host reductions. Count and capacity are element counts. Supply
 * naturally aligned initialized input and output buffers, disjoint
 * except for identical pointers on all_reduce. All ranks use the same
 * operation, type and count. Complex values are real/imaginary float pairs,
 * BOOL is one byte. Sum-scatter takes count total input elements and
 * writes count/group_size elements. Multi-peer mesh floating-point sums
 * may vary with receive order. */
enum jaccl_rs_dtype {
    JACCL_RS_BOOL, JACCL_RS_I8, JACCL_RS_I16, JACCL_RS_I32, JACCL_RS_I64,
    JACCL_RS_U8, JACCL_RS_U16, JACCL_RS_U32, JACCL_RS_U64, JACCL_RS_F16,
    JACCL_RS_BF16, JACCL_RS_F32, JACCL_RS_F64, JACCL_RS_C64
};
enum jaccl_rs_op { JACCL_RS_SUM, JACCL_RS_MAX, JACCL_RS_MIN };
int32_t jaccl_rs_all_reduce(jaccl_rs_group *group, int32_t dtype, int32_t op,
                            const void *input, size_t count, void *output,
                            size_t capacity, int64_t timeout_ns);
int32_t jaccl_rs_sum_scatter(jaccl_rs_group *group, int32_t dtype, const void *input,
                             size_t count, void *output, size_t capacity, int64_t timeout_ns);

/* Sends `n_bytes` to rank `dst`, which must receive exactly as many. */
int32_t jaccl_rs_send(jaccl_rs_group *group, const void *data, size_t n_bytes, int32_t dst,
                      int64_t timeout_ns);

/* Receives exactly `n_bytes` from rank `src` into `output`. */
int32_t jaccl_rs_recv(jaccl_rs_group *group, void *output, size_t n_bytes, int32_t src,
                      int64_t timeout_ns);

/* On routed groups every intermediate calls this in matching link order.
 * Off-path ranks may call it too. Endpoints use send and recv. */
int32_t jaccl_rs_forward(jaccl_rs_group *group, int32_t src, int32_t dst, size_t n_bytes,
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
 * Collective shutdown for jaccl-rs peers. Call on every rank after matching
 * all transfers. Waits for every rank before releasing links. The timeout
 * bounds the handshake, excluding blocking device destructors. Zero expires
 * immediately. All ranks must support collective shutdown. No concurrent
 * use. Consumes the handle even on failure. Do not call jaccl_rs_free after.
 */
int32_t jaccl_rs_close(jaccl_rs_group *group, int64_t timeout_ns);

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

/*
 * Channels: point-to-point messages between two jaccl-rs processes.
 *
 * Requests with correlated replies, one-way messages and non-blocking
 * submission, for interleaving several streams. Both ends must run
 * jaccl-rs, of the same channel version (check jaccl_rs_channel_version();
 * version 2 rejects a version 1 peer at setup). A channel uses one queue
 * pair, protection domain and completion queue, plus its control
 * connection for credit, aborts and closing (always on) and a driver
 * thread. Channels and groups share the provider's queue-pair limit.
 *
 * Unlike groups, channels are thread-safe: one thread may wait for a reply
 * while another submits or serves. For submit, submit_into, send, reply,
 * recv, serve and flush, timeout_ns 0 attempts the operation without
 * waiting for credit, messages or completions. JACCL_RS_ERR_WOULD_BLOCK
 * leaves the channel usable. Calls may briefly wait for another call's
 * step to finish. For positive timeouts, the deadline is checked before
 * each attempt. Exchange requires a nonzero timeout. Close consumes the
 * handle even with timeout_ns 0.
 *
 * Faults poison the channel as they do a group: a failed transfer, an
 * abort, a recv (or exchange) on a submitted request timing out, or a
 * submit, send or reply timing out after part of its message was sent.
 * Timing out before anything was sent, or in an idle serve, does not.
 *
 * A message may be at most the peer's max_recv_payload, exactly. It
 * travels as one or more segments, each one whole receive slot of the
 * peer, and is delivered once all of them arrived. A submit, send or reply
 * returns once its whole message is posted: with timeout_ns 0, only if all
 * of it can be posted at once (else JACCL_RS_ERR_WOULD_BLOCK, nothing
 * sent; JACCL_RS_ERR_INVALID if it has more segments than could ever be
 * posted at once); otherwise streaming it as credit allows.
 */

/* The channel data protocol version; 0 if the library has no channels. */
uint32_t jaccl_rs_channel_version(void);

typedef struct jaccl_rs_channel jaccl_rs_channel;

/* Channel sizing. Set size to sizeof(jaccl_rs_channel_options) (or to the
 * offset of recv_slot_bytes, the version 1 size); a zero field takes its
 * default. Only `size` is read until it names a known version. */
typedef struct {
    uint32_t size;
    uint32_t recv_slots;      /* receives kept posted, 1 to 32, at most 1,023 4 KiB frames in
                                 total (default 8) */
    uint32_t inbox;           /* unsolicited messages held unclaimed at most (4) */
    uint32_t send_slots;      /* segments in flight at most, 1 to 32 (4); fewer if the peer's
                                 slots would exceed 1,023 frames */
    uint32_t max_outstanding; /* requests awaiting replies at most (4) */
    uint32_t reserved;        /* JACCL_RS_MAPPED and/or JACCL_RS_MAPPED_STAGING, or 0 */
    uint64_t max_recv_payload; /* largest message this rank receives, enforced exactly (65536) */
    uint64_t recv_slot_bytes;  /* receive slot size, whole 4 KiB frames up to 4,190,208 (1,023
                                  frames); each slot carries a 64-byte header and one segment
                                  (default: one slot fits the largest message, up to that) */
} jaccl_rs_channel_options;

#define JACCL_RS_EVENT_REPLY 1u    /* a reply can be claimed with jaccl_rs_channel_recv */
#define JACCL_RS_EVENT_INCOMING 2u /* a message can be claimed with jaccl_rs_channel_serve */

typedef struct {
    uint32_t kind;     /* JACCL_RS_EVENT_* */
    uint32_t reserved;
    uint64_t ticket;   /* the reply's request; 0 for an incoming message */
    uint64_t tag;
    uint64_t len;
} jaccl_rs_channel_event;

/*
 * Opens rank `rank`'s channel to the other rank of a two-rank
 * `devices_json`, over the first device between them, through the TCP
 * coordinator. `options` may be NULL (defaults). Stores the channel in
 * `*out`, or NULL on failure. Mapped mode needs jaccl-rs 0.3 or later.
 */
int32_t jaccl_rs_channel_open(int32_t rank, const char *devices_json, const char *coordinator,
                              const jaccl_rs_channel_options *options,
                              int64_t setup_timeout_ns, jaccl_rs_channel **out);

/* jaccl_rs_channel_set_open flag: this rank's channels share their fate. */
#define JACCL_RS_CHANNEL_SET_SHARED_FAILURE (1u << 0)

/* No id: anonymous, or no expectation. */
#define JACCL_RS_NO_ID UINT64_MAX

/*
 * Opens a channel to whichever jaccl-rs process holds the other end of
 * `fd`, a connected stream socket (TCP, Unix or a socketpair), over the
 * local RDMA device `device`. Both ends call this (or the Rust
 * ChannelBuilder) on their end of the connection; any two processes, in a
 * job of any size.
 *
 * Ownership of a non-negative `fd` passes to the library when the call
 * starts: it's closed on every path, success or failure, and the caller
 * must not use or close it afterwards. It's made close-on-exec and
 * blocking. A negative fd, or one that isn't open, returns
 * JACCL_RS_ERR_INVALID without consuming anything; anything but a
 * connected stream socket is closed and rejected the same way.
 *
 * `local_id` is announced to the peer; `expected_peer_id`, if not
 * JACCL_RS_NO_ID, must be what the peer announced (an anonymous or other
 * peer fails setup). `timeout_ns` bounds every wait on the network
 * (negative: none); calls into the RDMA provider aren't interrupted.
 *
 * Fails on both ends if either fails before sending its part of the final
 * barrier; a later failure may leave the peer with a channel that then
 * faults. `*out` is cleared first whenever `out` is non-NULL, then set to
 * the channel on success, which owns the socket until it's closed or
 * freed.
 *
 * Added after channel protocol version 2 without changing it: detect this
 * function by its symbol (dlsym, or ctypes' hasattr).
 */
int32_t jaccl_rs_channel_connect_fd(int fd, const char *device,
                                    const jaccl_rs_channel_options *options, uint64_t local_id,
                                    uint64_t expected_peer_id, int64_t timeout_ns,
                                    jaccl_rs_channel **out);

/*
 * Opens rank `rank`'s channels to `peers` (`n_peers` ranks, NULL only when
 * 0) as one set with one agreed outcome. Every rank of `devices_json`
 * calls this with the same `generation`, which must differ between
 * attempts; a rank with no peers still calls it (n_peers 0). Rank 0 hosts
 * the set's store at `coordinator` (not while a group is being set up
 * through it); each channel uses the device matrix's first device to its
 * peer.
 *
 * `options` is NULL (all defaults) or `n_peers` pointers, each NULL
 * (defaults) or a sized options struct. `advertise` is NULL (this rank's
 * address towards the coordinator) or the IP peers dial for its edges.
 * Select mapping flags for all local members in `flags`. With
 * JACCL_RS_CHANNEL_SET_SHARED_FAILURE this rank's channels share their fate (a fault on one, a lost peer, or a close
 * whose drain timed out aborts this rank's others; a clean close doesn't).
 * Each rank chooses for its own channels. `timeout_ns` bounds every wait
 * (negative: none); without one, a lost rank is still detected through the
 * store.
 *
 * Returns at once, without joining, if `rank`, `devices_json` or
 * `coordinator` is invalid, or if the store can't be reached before the
 * timeout (joining retries until the host listens); the other ranks then
 * fail at their deadline. Once joined, a rank that disappears is detected,
 * so the others fail promptly. Every other problem (NULL `peers` or `out`,
 * unknown flags, a bad `advertise` or options element, a missing device,
 * provider unavailable) fails every rank together. A rank with no
 * peers never opens a provider. Rank 0 serves the store until every rank that
 * joined has finished, then stops (the next generation can reuse the
 * address); a rank that starts later retries its join until its timeout,
 * so pass every rank a finite `timeout_ns`.
 *
 * Every `out[i]` is cleared first and, if the set commits, set to the
 * channel to `peers[i]`. JACCL_RS_ERR_ABORTED means the set failed (the
 * last error names why); JACCL_RS_ERR_OUTCOME_UNKNOWN means this rank voted
 * to commit but couldn't learn the decision (its channels were faulted, so
 * its peers' channels fault). Added after channel protocol version 2:
 * detect it by its symbol.
 */
int32_t jaccl_rs_channel_set_open(int32_t rank, const char *devices_json, const char *coordinator,
                                  uint64_t generation, uint32_t n_peers, const int32_t *peers,
                                  const jaccl_rs_channel_options *const *options,
                                  const char *advertise, uint32_t flags, int64_t timeout_ns,
                                  jaccl_rs_channel **out);

/*
 * Submits a request and stores its ticket in `*ticket`. Once this returns
 * JACCL_RS_OK the whole request is posted and `data` may be reused. Waits
 * (up to `timeout_ns`) for credit, send slots or room for another
 * outstanding request.
 */
int32_t jaccl_rs_channel_submit(jaccl_rs_channel *channel, uint64_t tag, const void *data,
                                size_t n_bytes, int64_t timeout_ns, uint64_t *ticket);

/*
 * jaccl_rs_channel_submit, with the reply written into `out` as its
 * segments arrive, if it fits `capacity` bytes (else it's kept by the
 * channel as usual). Claim it with jaccl_rs_channel_recv(channel, ticket,
 * NULL, 0, ...): that returns its length and tag without a copy, or
 * JACCL_RS_ERR_TRUNCATED with the length needed if it didn't fit (claim it
 * again into a larger buffer). A claim into another buffer gets a copy.
 *
 * `out` must stay valid for reads and writes, and untouched by anything
 * else (the GPU included), until one of these returns: a claim of the
 * ticket with any status but JACCL_RS_ERR_WOULD_BLOCK or an INVALID
 * argument error, jaccl_rs_channel_detach of it, or jaccl_rs_channel_close
 * or _free. Its contents are unspecified until a claim returns
 * JACCL_RS_OK. If this call fails, `out` is free again when it returns.
 */
int32_t jaccl_rs_channel_submit_into(jaccl_rs_channel *channel, uint64_t tag, const void *data,
                                     size_t n_bytes, void *out, size_t capacity,
                                     int64_t timeout_ns, uint64_t *ticket);

/*
 * Releases `ticket`'s destination without claiming: whatever of the reply
 * arrived is kept, so it can still be claimed into a buffer. Once this
 * returns, the channel no longer touches the destination.
 * JACCL_RS_ERR_INVALID for an unknown ticket.
 */
int32_t jaccl_rs_channel_detach(jaccl_rs_channel *channel, uint64_t ticket);

/* Sends a one-way message, as jaccl_rs_channel_submit. */
int32_t jaccl_rs_channel_send(jaccl_rs_channel *channel, uint64_t tag, const void *data,
                              size_t n_bytes, int64_t timeout_ns);

/* Replies to `request_id` (from jaccl_rs_channel_serve). */
int32_t jaccl_rs_channel_reply(jaccl_rs_channel *channel, uint64_t request_id, uint64_t tag,
                               const void *data, size_t n_bytes, int64_t timeout_ns);

/*
 * Claims `ticket`'s reply into `out` (`capacity` bytes, possibly
 * uninitialized), storing its length and tag. A wait (timeout_ns != 0)
 * that times out poisons the channel. On JACCL_RS_ERR_TRUNCATED, `*len` is
 * the size needed and the reply can be claimed again. For a ticket from
 * jaccl_rs_channel_submit_into, NULL and 0 claim a reply already in its
 * destination without a copy, and any status but JACCL_RS_ERR_WOULD_BLOCK
 * (or an INVALID argument error) releases the destination.
 */
int32_t jaccl_rs_channel_recv(jaccl_rs_channel *channel, uint64_t ticket, void *out,
                              size_t capacity, int64_t timeout_ns, size_t *len, uint64_t *tag);

/*
 * Claims the next unsolicited message, as jaccl_rs_channel_recv, storing
 * its request id in `*request_id` (0 for a one-way message). An idle
 * timeout returns JACCL_RS_ERR_TIMEOUT without poisoning.
 */
int32_t jaccl_rs_channel_serve(jaccl_rs_channel *channel, void *out, size_t capacity,
                               int64_t timeout_ns, size_t *len, uint64_t *tag,
                               uint64_t *request_id);

/*
 * jaccl_rs_channel_submit then jaccl_rs_channel_recv, under one deadline
 * (`timeout_ns` must not be 0), with the reply written straight into `out`
 * as it arrives: `out` may start uninitialized but must be readable by the
 * CPU (a competing claim copies back out what was written), and is the
 * channel's until this returns. Every argument is checked before posting;
 * once `*ticket` is non-zero, any failure (even JACCL_RS_ERR_INVALID, for a
 * reply a competing claim took) may leave reply bytes in `out`.
 * `*ticket` stays 0 unless any of the request was sent: then a truncated
 * reply can still be claimed with jaccl_rs_channel_recv, and a timeout or
 * fault has poisoned the channel. With `*ticket` 0 nothing was sent, so
 * retrying is safe.
 */
int32_t jaccl_rs_channel_exchange(jaccl_rs_channel *channel, uint64_t tag, const void *request,
                                  size_t request_len, void *out, size_t capacity,
                                  int64_t timeout_ns, uint64_t *ticket, size_t *len,
                                  uint64_t *reply_tag);

/*
 * Makes progress without waiting and stores up to `max` events for
 * messages that arrived whole and are not claimed yet, each reported once
 * (unsolicited ones in the order they started arriving);
 * `*count` is how many. Events that don't fit wait for the next call, and
 * claiming a message drops its event. Returns JACCL_RS_ERR_CLOSED once the
 * peer closed and nothing is left to report.
 */
int32_t jaccl_rs_channel_poll(jaccl_rs_channel *channel, jaccl_rs_channel_event *events,
                              uint32_t max, uint32_t *count);

/* JACCL_RS_OK while the channel is usable, else the status that poisoned
 * it, or JACCL_RS_ERR_CLOSED once the peer closed (messages that already
 * arrived can still be claimed). */
int32_t jaccl_rs_channel_check(const jaccl_rs_channel *channel);

/* An abort handle for the channel (aborting reaches the peer too); free it
 * with jaccl_rs_abort_handle_free. NULL if `channel` is NULL. */
jaccl_rs_abort_handle *jaccl_rs_channel_abort_handle_new(const jaccl_rs_channel *channel);

/*
 * Waits up to `timeout_ns` until every segment posted before the call has
 * been sent. A timeout returns JACCL_RS_ERR_TIMEOUT without poisoning;
 * timeout_ns 0 checks once, returning JACCL_RS_ERR_WOULD_BLOCK if sends are
 * still in flight.
 */
int32_t jaccl_rs_channel_flush(jaccl_rs_channel *channel, int64_t timeout_ns);

/*
 * Closes and frees a channel. Sending stops (calls already sending
 * finish), and both sides confirm they received everything the other sent
 * before the queue pair goes away; the peer's pending waits then end with
 * JACCL_RS_ERR_CLOSED once its messages are claimed. If that doesn't
 * happen within `timeout_ns`, the peer is aborted and this returns
 * JACCL_RS_ERR_TIMEOUT. The channel is freed either way. No call may be
 * running on it.
 */
int32_t jaccl_rs_channel_close(jaccl_rs_channel *channel, int64_t timeout_ns);

/*
 * jaccl_rs_channel_close with a 1 s timeout, ignoring the result (or
 * aborting the peer at once if this channel faulted); writing an abort to
 * the peer may take up to 1 s more. NULL is ignored.
 */
void jaccl_rs_channel_free(jaccl_rs_channel *channel);

/* Reusable exclusive handles. Serialize access to each region and lease.
 * Allocate count regions together, each with capacity payload bytes.
 * out has count entries, cleared on failure. Only the opening channel
 * may post or reclaim. A mapped Linux TX region supports one allocation
 * and direct single-slot sends. With mapped staging, caller regions use
 * host storage and sends copy. Multi-slot sends always use staging.
 * The data pointer expires at post or free. Reclaim after every post,
 * including failures, before calling data again. Free is valid even while
 * pending. Never access a region after free. */
typedef struct jaccl_rs_region jaccl_rs_region;
int32_t jaccl_rs_regions_new(jaccl_rs_channel *channel, size_t capacity, size_t count,
                             jaccl_rs_region **out);
int32_t jaccl_rs_region_data(jaccl_rs_region *region, uint8_t **out);
/* Non-NULL ticket submits a request and receives its ID on success.
 * Nonzero request replies to that ID. Leave both empty for one-way.
 * Timeout zero attempts once. */
int32_t jaccl_rs_region_post(jaccl_rs_channel *channel, jaccl_rs_region *region, size_t len,
                             uint64_t tag, uint64_t request, uint64_t *ticket, int64_t timeout_ns);
int32_t jaccl_rs_region_reclaim(jaccl_rs_channel *channel, jaccl_rs_region *region, int64_t timeout_ns);
void jaccl_rs_region_free(jaccl_rs_region *region);

/* An empty lease takes a reply for ticket or serves incoming for zero.
 * On success view.data is read-only until release or free, even if the
 * channel closes. Release before reuse. Reassembled messages or messages
 * received under slot pressure can be copied (in_slot == 0). */
typedef struct jaccl_rs_lease jaccl_rs_lease;
typedef struct {
    const uint8_t *data;
    size_t len;
    uint64_t tag;
    uint64_t request;
    uint32_t in_slot;
} jaccl_rs_view;
jaccl_rs_lease *jaccl_rs_lease_new(void);
int32_t jaccl_rs_lease_take(jaccl_rs_channel *channel, jaccl_rs_lease *lease, uint64_t ticket,
                            jaccl_rs_view *out, int64_t timeout_ns);
void jaccl_rs_lease_release(jaccl_rs_lease *lease);
void jaccl_rs_lease_free(jaccl_rs_lease *lease);

#ifdef __cplusplus
}
#endif

#endif /* JACCL_RS_H */
