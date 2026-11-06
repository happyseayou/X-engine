// SPDX-License-Identifier: Apache-2.0
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <linux/if_link.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct xengine_loader {
    struct bpf_object *object;
    int ifindex;
    int xsks_fd;
    int owned_fd;
    int stream_layout_fd;
    int drop_time_fd;
    __u32 attach_flags;
    int attached;
};

static int xdp_attach_flags(char *error, size_t error_capacity, __u32 *out) {
    const char *mode = getenv("XENGINE_XDP_ATTACH_MODE");
    if (!mode || !strcmp(mode, "driver")) {
        *out = XDP_FLAGS_DRV_MODE | XDP_FLAGS_UPDATE_IF_NOEXIST;
        return 0;
    }
    if (!strcmp(mode, "skb")) {
        *out = XDP_FLAGS_SKB_MODE | XDP_FLAGS_UPDATE_IF_NOEXIST;
        return 0;
    }
    if (error && error_capacity)
        snprintf(error, error_capacity,
                 "XENGINE_XDP_ATTACH_MODE must be driver or skb, got %s", mode);
    return -EINVAL;
}

static int error_text(char *error, size_t capacity, const char *where, int code) {
    if (error && capacity) snprintf(error, capacity, "%s: %s (%d)", where, strerror(code < 0 ? -code : code), code);
    return code ? code : -1;
}

struct xengine_stream_layout {
    uint16_t destination_base_port;
    uint16_t block_count;
};

void *xengine_xdp_loader_open(const char *path, int ifindex, const uint16_t *blocks,
                              size_t owned_block_count, uint16_t destination_base_port,
                              uint16_t total_blocks, char *error, size_t error_capacity) {
    struct xengine_loader *loader = calloc(1, sizeof(*loader));
    if (!loader) { error_text(error,error_capacity,"calloc",errno); return NULL; }
    loader->ifindex = ifindex;
    if (xdp_attach_flags(error, error_capacity, &loader->attach_flags)) {
        free(loader);
        return NULL;
    }
    loader->object = bpf_object__open_file(path, NULL);
    long open_error = libbpf_get_error(loader->object);
    if (open_error) { error_text(error,error_capacity,"bpf_object__open_file",(int)open_error); free(loader); return NULL; }
    int rc = bpf_object__load(loader->object);
    if (rc) { error_text(error,error_capacity,"bpf_object__load",rc); bpf_object__close(loader->object); free(loader); return NULL; }
    struct bpf_program *program = bpf_object__find_program_by_name(loader->object,"xengine_redirect");
    struct bpf_map *xsks = bpf_object__find_map_by_name(loader->object,"xsks");
    struct bpf_map *owned = bpf_object__find_map_by_name(loader->object,"owned_blocks");
    struct bpf_map *stream_layout = bpf_object__find_map_by_name(loader->object,"stream_layout");
    struct bpf_map *drop_time = bpf_object__find_map_by_name(loader->object,"drop_time_stream");
    if (!program || !xsks || !owned || !stream_layout || !drop_time) { error_text(error,error_capacity,"required BPF symbol missing",ENOENT); bpf_object__close(loader->object); free(loader); return NULL; }
    loader->xsks_fd=bpf_map__fd(xsks); loader->owned_fd=bpf_map__fd(owned); loader->stream_layout_fd=bpf_map__fd(stream_layout); loader->drop_time_fd=bpf_map__fd(drop_time);
    for (size_t i=0;i<owned_block_count;i++) { uint32_t key=blocks[i]; uint8_t value=1; if (bpf_map_update_elem(loader->owned_fd,&key,&value,BPF_ANY)) { error_text(error,error_capacity,"owned_blocks update",errno); bpf_object__close(loader->object); free(loader); return NULL; } }
    uint32_t layout_key=0;
    struct xengine_stream_layout layout={destination_base_port,total_blocks};
    if (bpf_map_update_elem(loader->stream_layout_fd,&layout_key,&layout,BPF_ANY)) { error_text(error,error_capacity,"stream_layout update",errno); bpf_object__close(loader->object); free(loader); return NULL; }
    const char *drop_time_value = getenv("XENGINE_XDP_DROP_TIME");
    if (drop_time_value && !strcmp(drop_time_value, "1")) {
        uint32_t key=0; uint8_t value=1;
        if (bpf_map_update_elem(loader->drop_time_fd,&key,&value,BPF_ANY)) { error_text(error,error_capacity,"drop_time_stream update",errno); bpf_object__close(loader->object); free(loader); return NULL; }
    }
    rc=bpf_xdp_attach(ifindex,bpf_program__fd(program),loader->attach_flags,NULL);
    if(rc){error_text(error,error_capacity,"bpf_xdp_attach",rc);bpf_object__close(loader->object);free(loader);return NULL;}
    loader->attached=1; return loader;
}

int xengine_xdp_loader_register_socket(void *opaque, uint32_t queue, int socket_fd,
                                       char *error, size_t error_capacity) {
    struct xengine_loader *loader=opaque; if(!loader)return error_text(error,error_capacity,"loader is null",EINVAL);
    if (bpf_map_update_elem(loader->xsks_fd, &queue, &socket_fd, BPF_ANY))
        return error_text(error, error_capacity, "XSKMAP update", errno);
    return 0;
}

void xengine_xdp_loader_close(void *opaque) {
    struct xengine_loader *loader=opaque; if(!loader)return;
    if(loader->xsks_fd>=0){uint32_t key;for(key=0;key<64;key++)bpf_map_delete_elem(loader->xsks_fd,&key);}
    if(loader->attached)bpf_xdp_detach(loader->ifindex,loader->attach_flags,NULL);
    bpf_object__close(loader->object);free(loader);
}
