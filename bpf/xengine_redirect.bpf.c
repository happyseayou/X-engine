// SPDX-License-Identifier: GPL-2.0
#include <linux/bpf.h>
#include <linux/if_ether.h>
#include <linux/ip.h>
#include <linux/in.h>
#include <linux/udp.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_endian.h>

struct {
    __uint(type, BPF_MAP_TYPE_XSKMAP);
    __uint(max_entries, 64);
    __type(key, __u32);
    __type(value, __u32);
} xsks SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 256);
    __type(key, __u32);
    __type(value, __u8);
} owned_blocks SEC(".maps");

struct xengine_stream_layout {
    __u16 destination_base_port;
    __u16 block_count;
};

struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, struct xengine_stream_layout);
} stream_layout SEC(".maps");

// Optional local ingress shedding for a dedicated X-engine node. The loader
// enables this only when XENGINE_XDP_DROP_TIME=1; the default continues to pass
// the 4300-4307 TIME stream to the host network stack.
struct {
    __uint(type, BPF_MAP_TYPE_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, __u8);
} drop_time_stream SEC(".maps");

// The XSKMAP deliberately cannot be inspected with bpftool: its values are
// process-local socket FDs.  Keep classification counters in a normal map so
// operational tooling can distinguish an L2/L3 filter miss from a missing
// XSKMAP entry without instrumenting the science data path.
enum xengine_xdp_stat {
    XENGINE_XDP_NON_IPV4 = 0,
    XENGINE_XDP_NON_UDP_OR_SHORT = 1,
    XENGINE_XDP_PORT_NOT_OWNED = 2,
    XENGINE_XDP_BLOCK_NOT_OWNED = 3,
    XENGINE_XDP_REDIRECTED = 4,
    XENGINE_XDP_XSKMAP_MISS = 5,
    XENGINE_XDP_TIME_DROPPED = 6,
    XENGINE_XDP_STAT_COUNT = 7,
};

struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, XENGINE_XDP_STAT_COUNT);
    __type(key, __u32);
    __type(value, __u64);
} xengine_stats SEC(".maps");

// Last XSKMAP miss queue per CPU.  XSKMAP can only redirect to a socket bound
// to the same netdev queue, so retain this value for queue-layout diagnosis.
struct {
    __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY);
    __uint(max_entries, 1);
    __type(key, __u32);
    __type(value, __u32);
} xengine_last_xsk_miss_queue SEC(".maps");

static __always_inline void count_stat(__u32 key)
{
    __u64 *value = bpf_map_lookup_elem(&xengine_stats, &key);
    if (value)
        *value += 1;
}

static __always_inline void capture_xsk_miss_queue(__u32 queue)
{
    __u32 key = 0;
    __u32 *value = bpf_map_lookup_elem(&xengine_last_xsk_miss_queue, &key);
    if (value)
        *value = queue;
}

// Multi-buffer capable program. Headers are guaranteed to be in the linear head.
SEC("xdp.frags")
int xengine_redirect(struct xdp_md *ctx)
{
    void *data = (void *)(long)ctx->data;
    void *end = (void *)(long)ctx->data_end;
    struct ethhdr *eth = data;
    struct iphdr *ip;
    // Most Ethernet drivers expose the complete L2 frame to XDP.  This mlx5
    // configuration exposes an L3-start xdp_buff instead, while AF_PACKET
    // capture reconstructs the Ethernet header.  Accept both layouts: the
    // port check below is still the only redirection criterion.
    if ((void *)(eth + 1) <= end && eth->h_proto == bpf_htons(ETH_P_IP)) {
        ip = (void *)(eth + 1);
    } else if (data + 1 <= end && (*(__u8 *)data >> 4) == 4) {
        ip = data;
    } else {
        count_stat(XENGINE_XDP_NON_IPV4);
        return XDP_PASS;
    }
    if ((void *)(ip + 1) > end || ip->protocol != IPPROTO_UDP || ip->ihl != 5) {
        count_stat(XENGINE_XDP_NON_UDP_OR_SHORT);
        return XDP_PASS;
    }
    struct udphdr *udp = (void *)(ip + 1);
    if ((void *)(udp + 1) > end) {
        count_stat(XENGINE_XDP_NON_UDP_OR_SHORT);
        return XDP_PASS;
    }
    __u16 port = bpf_ntohs(udp->dest);
    if (port >= 4300 && port <= 4307) {
        __u32 key = 0;
        __u8 *drop = bpf_map_lookup_elem(&drop_time_stream, &key);
        if (drop && *drop) {
            count_stat(XENGINE_XDP_TIME_DROPPED);
            return XDP_DROP;
        }
        count_stat(XENGINE_XDP_PORT_NOT_OWNED);
        return XDP_PASS;
    }
    __u32 layout_key = 0;
    struct xengine_stream_layout *layout =
        bpf_map_lookup_elem(&stream_layout, &layout_key);
    if (!layout || port < layout->destination_base_port ||
        port - layout->destination_base_port >= layout->block_count) {
        count_stat(XENGINE_XDP_PORT_NOT_OWNED);
        return XDP_PASS;
    }
    __u32 block = port - layout->destination_base_port;
    __u8 *owned = bpf_map_lookup_elem(&owned_blocks, &block);
    if (!owned || !*owned) {
        count_stat(XENGINE_XDP_BLOCK_NOT_OWNED);
        return XDP_PASS;
    }
    __u32 queue = ctx->rx_queue_index;
    int action = bpf_redirect_map(&xsks, queue, XDP_PASS);
    if (action == XDP_REDIRECT) {
        count_stat(XENGINE_XDP_REDIRECTED);
    } else {
        count_stat(XENGINE_XDP_XSKMAP_MISS);
        capture_xsk_miss_queue(queue);
    }
    return action;
}

char LICENSE[] SEC("license") = "GPL";
