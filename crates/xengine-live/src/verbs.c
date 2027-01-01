// One protection domain and completion queue per interface/reader.
// All pointers into Rust-owned packet storage expire only after raw_close.
#include <infiniband/verbs.h>
#include <arpa/inet.h>
#include <stdlib.h>
#include <string.h>
#include <poll.h>
#include <errno.h>
#include <stdio.h>
#include <fcntl.h>
struct route {
    struct ibv_qp *qp;
    struct ibv_mr *mr;
    struct ibv_flow *flow;
    unsigned offset;
};
struct reader {
    struct ibv_context *ctx;
    struct ibv_pd *pd;
    struct ibv_cq *cq;
    struct ibv_comp_channel *ch;
    int armed;
    unsigned nr;
    struct route r[32];
};
void raw_close(struct reader *s) {
    for(unsigned i=0;i<s->nr;i++){
        struct route *r=s->r+i;
        if(r->flow)ibv_destroy_flow(r->flow);
        if(r->qp)ibv_destroy_qp(r->qp);
        if(r->mr)ibv_dereg_mr(r->mr);
    }
    if(s->cq)ibv_destroy_cq(s->cq);
    if(s->ch)ibv_destroy_comp_channel(s->ch);
    if(s->pd)ibv_dealloc_pd(s->pd);
    if(s->ctx)ibv_close_device(s->ctx);
    free(s);
}
struct reader *raw_open(const char *dev,unsigned n) {
    if(n==0 || n>32)return NULL;
    struct reader *s=calloc(1,sizeof(*s));
    if(!s)return NULL;
    s->nr=n;
    struct ibv_device **list=ibv_get_device_list(NULL);
    if(!list)goto fail;
    for(int i=0;list[i];i++)
        if(!strcmp(ibv_get_device_name(list[i]),dev)){s->ctx=ibv_open_device(list[i]);break;}
    ibv_free_device_list(list);
    if(!s->ctx || !(s->pd=ibv_alloc_pd(s->ctx)) ||
       !(s->ch=ibv_create_comp_channel(s->ctx)) ||
       !(s->cq=ibv_create_cq(s->ctx,n*8192,NULL,s->ch,0)))goto fail;
    return s;
fail:
    raw_close(s);
    return NULL;
}
// Park only after the RX worker has stopped polling. RESET invalidates every
// outstanding WQE. Drain CQEs before any cell id can be reused by a new run.
int raw_park(struct reader *s) {
    for(unsigned i=0;i<s->nr;i++){
        struct route *r=s->r+i;
        if(r->flow){
            int rc=ibv_destroy_flow(r->flow);
            if(rc)return rc;
            r->flow=NULL;
        }
        struct ibv_qp_attr a={.qp_state=IBV_QPS_RESET};
        int rc=ibv_modify_qp(r->qp,&a,IBV_QP_STATE);
        if(rc)return rc;
    }
    struct ibv_wc w[64];
    int n;
    do { n=ibv_poll_cq(s->cq,64,w); } while(n>0);
    return n<0?EIO:0;
}
int raw_ready(struct reader *s,unsigned i) {
    struct route *r=s->r+i;
    struct ibv_qp_attr v={.qp_state=IBV_QPS_INIT,.port_num=1};
    int rc=ibv_modify_qp(r->qp,&v,IBV_QP_STATE|IBV_QP_PORT);
    if(rc)return rc;
    v.qp_state=IBV_QPS_RTR;
    return ibv_modify_qp(r->qp,&v,IBV_QP_STATE);
}
int raw_add(struct reader *s,unsigned i,void *p,size_t len,unsigned offset) {
    struct route *r=s->r+i;
    r->offset=offset;
    r->mr=ibv_reg_mr(s->pd,p,len,IBV_ACCESS_LOCAL_WRITE);
    if(!r->mr)return errno;
    struct ibv_qp_init_attr a={.send_cq=s->cq,.recv_cq=s->cq,
        .cap={.max_recv_wr=8192,.max_recv_sge=1},.qp_type=IBV_QPT_RAW_PACKET};
    r->qp=ibv_create_qp(s->pd,&a);
    if(!r->qp)return errno;
    return raw_ready(s,i);
}
int raw_flow(struct reader *s,unsigned i,unsigned src,unsigned dst,unsigned sp,unsigned dp) {
    struct {
        struct ibv_flow_attr attr;
        struct ibv_flow_spec_eth eth;
        struct ibv_flow_spec_ipv4 ip;
        struct ibv_flow_spec_tcp_udp udp;
    } f={0};
    f.attr.type=IBV_FLOW_ATTR_NORMAL; f.attr.size=sizeof(f);
    f.attr.port=1; f.attr.num_of_specs=3;
    f.eth.type=IBV_FLOW_SPEC_ETH; f.eth.size=sizeof(f.eth);
    f.eth.val.ether_type=htons(0x800); f.eth.mask.ether_type=0xffff;
    f.ip.type=IBV_FLOW_SPEC_IPV4; f.ip.size=sizeof(f.ip);
    f.ip.val.src_ip=htonl(src); f.ip.val.dst_ip=htonl(dst);
    f.ip.mask.src_ip=f.ip.mask.dst_ip=~0u;
    f.udp.type=IBV_FLOW_SPEC_UDP; f.udp.size=sizeof(f.udp);
    f.udp.val.src_port=htons(sp); f.udp.val.dst_port=htons(dp);
    f.udp.mask.src_port=f.udp.mask.dst_port=0xffff;
    s->r[i].flow=ibv_create_flow(s->r[i].qp,&f.attr);
    return s->r[i].flow?0:errno;
}
int raw_post(struct reader *s,unsigned i,const unsigned *ids,unsigned n) {
    struct route *r=s->r+i;
    struct ibv_recv_wr w[64], *bad;
    struct ibv_sge g[64];
    if(!n||n>64)return EINVAL;
    for(unsigned j=0;j<n;j++){
        size_t off=(size_t)ids[j]*8960;
        if(off+8960>r->mr->length)return EINVAL;
        g[j]=(struct ibv_sge){(uintptr_t)r->mr->addr+off+r->offset,8960-r->offset,r->mr->lkey};
        w[j]=(struct ibv_recv_wr){.wr_id=((uint64_t)i<<32)|ids[j],.sg_list=g+j,.num_sge=1,.next=j+1<n?w+j+1:NULL};
    }
    return ibv_post_recv(r->qp,w,&bad);
}
struct completion {unsigned route,id,len;};
int raw_poll(struct reader *s,struct completion *out) {
    struct ibv_wc w[64];
    struct pollfd ev={s->ctx->async_fd,POLLIN,0};
    if(poll(&ev,1,0)>0){
        struct ibv_async_event e;
        if(!ibv_get_async_event(s->ctx,&e)){
            fprintf(stderr,"verbs: %s\n",ibv_event_type_str(e.event_type));
            ibv_ack_async_event(&e);
        }
        return -EIO;
    }
    int n=ibv_poll_cq(s->cq,64,w);
    for(int i=0;i<n;i++){
        if(w[i].status!=IBV_WC_SUCCESS)return -1000-w[i].status;
        out[i]=(struct completion){w[i].wr_id>>32,(unsigned)w[i].wr_id,w[i].byte_len};
    }
    return n;
}
int raw_wait(struct reader *s) {
    if(!s->armed){
        if(ibv_req_notify_cq(s->cq,0))return -1;
        s->armed=1;
        return 0; // drain again after arming
    }
    struct pollfd p={s->ch->fd,POLLIN,0};
    if(poll(&p,1,1)>0){
        struct ibv_cq *cq; void *ctx;
        if(ibv_get_cq_event(s->ch,&cq,&ctx))return -1;
        ibv_ack_cq_events(cq,1);
        s->armed=0;
    }
    return 0;
}
