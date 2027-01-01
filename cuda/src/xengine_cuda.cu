#include "xengine_cuda.h"
#include <cuda_runtime.h>
#include <cstdio>
#include <cstring>
#include <new>
#include <vector>

namespace {
__device__ void baseline_pair(uint32_t k, uint32_t n, uint32_t &i, uint32_t &j) {
    i = 0;
    uint32_t row = n;
    while (k >= row) { k -= row; ++i; --row; }
    j = i + k;
}

template <typename Output>
__global__ void cmac_kernel(const int16_t *iq, const uint8_t *valid, const float *phasors,
                            uint32_t spectra, uint32_t channels, uint32_t inputs,
                            bool packed_board_major, Output *out, uint64_t *counts) {
    const uint32_t ncorr = inputs * (inputs + 1) / 2;
    const uint32_t cell = blockIdx.x * blockDim.x + threadIdx.x;
    if (cell >= channels * ncorr) return;
    const uint32_t channel = cell / ncorr;
    const uint32_t baseline = cell % ncorr;
    uint32_t a, b;
    baseline_pair(baseline, inputs, a, b);
    int64_t sum_r = 0, sum_i = 0;
    uint64_t count = 0;
    for (uint32_t t = 0; t < spectra; ++t) {
        if (!valid[t * inputs + a] || !valid[t * inputs + b]) continue;
        const size_t ia = packed_board_major
            ? ((((size_t)t * (inputs / 8) + a / 8) * channels + channel) * 8 + a % 8) * 2
            : (((size_t)t * channels + channel) * inputs + a) * 2;
        const size_t ib = packed_board_major
            ? ((((size_t)t * (inputs / 8) + b / 8) * channels + channel) * 8 + b % 8) * 2
            : (((size_t)t * channels + channel) * inputs + b) * 2;
        int64_t ar = iq[ia], ai = iq[ia + 1];
        int64_t br = iq[ib], bi = iq[ib + 1];
        sum_r += ar * br + ai * bi;
        sum_i += ai * br - ar * bi;
        ++count;
    }
    out[(size_t)cell * 2] = static_cast<Output>(sum_r);
    out[(size_t)cell * 2 + 1] = static_cast<Output>(sum_i);
    counts[cell] = count;
}

// Board-major streams with an arbitrary multiple of eight inputs share one
// input tile across all baselines for a channel. Baselines are split across
// grid.y when N(N+1)/2 exceeds one CUDA block; this keeps the implementation
// dimension-dynamic through 256 inputs without limiting the launch geometry.
constexpr uint32_t PACKED_THREADS = 256;
constexpr uint32_t PACKED_8_INPUT_THREADS = 64;
constexpr uint32_t PACKED_TIME_TILE = 16;

__global__ void cmac_packed_tiled_kernel(const int16_t *iq, const uint8_t *valid,
                                         uint32_t spectra, uint32_t channels,
                                         uint32_t inputs, double *out,
                                         uint64_t *counts) {
    const uint32_t channel = blockIdx.x;
    const uint32_t ncorr = inputs * (inputs + 1) / 2;
    const uint32_t baseline = blockIdx.y * blockDim.x + threadIdx.x;
    extern __shared__ unsigned char shared_bytes[];
    int16_t *tile_iq = reinterpret_cast<int16_t *>(shared_bytes);
    uint8_t *tile_valid = reinterpret_cast<uint8_t *>(
        tile_iq + (size_t)PACKED_TIME_TILE * inputs * 2);

    uint32_t a = 0, b = 0;
    if (baseline < ncorr) baseline_pair(baseline, inputs, a, b);
    int64_t sum_r = 0, sum_i = 0;
    uint64_t count = 0;

    for (uint32_t time0 = 0; time0 < spectra; time0 += PACKED_TIME_TILE) {
        const uint32_t tile_frames = min(PACKED_TIME_TILE, spectra - time0);
        const uint32_t load_count = tile_frames * inputs;
        for (uint32_t load = threadIdx.x; load < load_count; load += blockDim.x) {
            const uint32_t tile_time = load / inputs;
            const uint32_t input = load % inputs;
            const uint32_t time = time0 + tile_time;
            const size_t source =
                ((((size_t)time * (inputs / 8) + input / 8) * channels + channel) * 8
                 + input % 8) * 2;
            tile_iq[(size_t)load * 2] = iq[source];
            tile_iq[(size_t)load * 2 + 1] = iq[source + 1];
            tile_valid[load] = valid[(size_t)time * inputs + input];
        }
        __syncthreads();

        if (baseline < ncorr) {
            for (uint32_t tile_time = 0; tile_time < tile_frames; ++tile_time) {
                const size_t tile_offset = (size_t)tile_time * inputs;
                if (!tile_valid[tile_offset + a] || !tile_valid[tile_offset + b]) continue;
                const size_t ia = (tile_offset + a) * 2;
                const size_t ib = (tile_offset + b) * 2;
                const int64_t ar = (int64_t)tile_iq[ia];
                const int64_t ai = (int64_t)tile_iq[ia + 1];
                const int64_t br = (int64_t)tile_iq[ib];
                const int64_t bi = (int64_t)tile_iq[ib + 1];
                sum_r += ar * br + ai * bi;
                sum_i += ai * br - ar * bi;
                ++count;
            }
        }
        __syncthreads();
    }

    if (baseline < ncorr) {
        const size_t cell = (size_t)channel * ncorr + baseline;
        out[cell * 2] = (double)sum_r;
        out[cell * 2 + 1] = (double)sum_i;
        counts[cell] = count;
    }
}

// Optional 32-input specialization. All other input counts use the generic
// kernel; this is an optimization and not part of the stream contract.
constexpr uint32_t PACKED_32_INPUTS = 32;
constexpr uint32_t PACKED_32_BASELINES = PACKED_32_INPUTS * (PACKED_32_INPUTS + 1) / 2;
constexpr uint32_t PACKED_32_THREADS = 544;
constexpr uint32_t PACKED_32_TIME_TILE = 16;

__global__ void cmac_packed_32_tiled_kernel(const int16_t *iq, const uint8_t *valid,
                                            uint32_t spectra, uint32_t channels,
                                            double *out, uint64_t *counts) {
    const uint32_t channel = blockIdx.x;
    const uint32_t baseline = threadIdx.x;
    __shared__ int16_t tile_iq[PACKED_32_TIME_TILE][PACKED_32_INPUTS][2];
    __shared__ uint8_t tile_valid[PACKED_32_TIME_TILE][PACKED_32_INPUTS];

    uint32_t a = 0, b = 0;
    if (baseline < PACKED_32_BASELINES) baseline_pair(baseline, PACKED_32_INPUTS, a, b);
    int64_t sum_r = 0, sum_i = 0;
    uint64_t count = 0;

    for (uint32_t time0 = 0; time0 < spectra; time0 += PACKED_32_TIME_TILE) {
        const uint32_t tile_frames = min(PACKED_32_TIME_TILE, spectra - time0);
        const uint32_t load_count = tile_frames * PACKED_32_INPUTS;
        if (threadIdx.x < load_count) {
            const uint32_t tile_time = threadIdx.x / PACKED_32_INPUTS;
            const uint32_t input = threadIdx.x % PACKED_32_INPUTS;
            const uint32_t time = time0 + tile_time;
            const size_t source =
                ((((size_t)time * (PACKED_32_INPUTS / 8) + input / 8) * channels + channel) * 8
                 + input % 8) * 2;
            tile_iq[tile_time][input][0] = iq[source];
            tile_iq[tile_time][input][1] = iq[source + 1];
            tile_valid[tile_time][input] = valid[(size_t)time * PACKED_32_INPUTS + input];
        }
        __syncthreads();

        if (baseline < PACKED_32_BASELINES) {
            for (uint32_t tile_time = 0; tile_time < tile_frames; ++tile_time) {
                if (!tile_valid[tile_time][a] || !tile_valid[tile_time][b]) continue;
                const int64_t ar = (int64_t)tile_iq[tile_time][a][0];
                const int64_t ai = (int64_t)tile_iq[tile_time][a][1];
                const int64_t br = (int64_t)tile_iq[tile_time][b][0];
                const int64_t bi = (int64_t)tile_iq[tile_time][b][1];
                sum_r += ar * br + ai * bi;
                sum_i += ai * br - ar * bi;
                ++count;
            }
        }
        __syncthreads();
    }

    if (baseline < PACKED_32_BASELINES) {
        const size_t cell = (size_t)channel * PACKED_32_BASELINES + baseline;
        out[cell * 2] = (double)sum_r;
        out[cell * 2 + 1] = (double)sum_i;
        counts[cell] = count;
    }
}

// Expand only the requested complex sample, in registers. No scale restoration.
__device__ __forceinline__ void load_iq(const xengine_spec_ring &r, uint64_t slot,
    uint32_t index, int16_t &re, int16_t &im) {
    const uint8_t *p;
    if (r.dma_cell_bytes) {
        // Registered SPEC7 pool. Logical indices remain stable across
        // reordering, split integrations and physical cell reuse.
        const auto packets=r.slots>>r.payload_format;
        const auto id=reinterpret_cast<const uint32_t*>(r.base)[slot>>r.payload_format];
        const auto sub=slot&((1u<<r.payload_format)-1);
        p=r.base+packets*4+uint64_t(id)*r.dma_cell_bytes+768+sub*(8192u>>r.payload_format);
    } else p=r.base+slot*r.slot_bytes+r.payload_offset;
    if(r.payload_format==0){
        const auto *v=reinterpret_cast<const int16_t *>(p);
        re=v[2*index];im=v[2*index+1];
    }else if(r.payload_format==1){
        const auto *v=reinterpret_cast<const int8_t *>(p);
        re=v[2*index];im=v[2*index+1];
    }else{
        const int v=p[index];
        re=((v&15)^8)-8;im=((v>>4)^8)-8;
    }
}

// Single-board fast path: four channels share a 32-frame tile.
// Every product widens before multiplication, including -32768 endpoints.
struct SpecBatch { xengine_spec_ring rings[16]; };
template<bool RINGS>
__global__ void cmac_exact8_kernel(const int16_t* iq,const uint8_t* valid,
    uint32_t spectra,uint32_t channels,double* out,uint64_t* counts,SpecBatch source) {
    constexpr uint32_t C=4,T=32,P=36;
    __shared__ int16_t tile[T*C*16];
    uint32_t product=threadIdx.x%P,local=threadIdx.x/P,channel=blockIdx.x*C+local;
    uint32_t a,b;baseline_pair(product,8,a,b);
    int64_t re=0,im=0;uint64_t n=0;
    for(uint32_t start=0;start<spectra;start+=T){
        uint32_t nt=min(T,spectra-start);
        for(uint32_t q=threadIdx.x;q<nt*C*16;q+=blockDim.x){
            uint32_t t=q/(C*16),rem=q%(C*16),c=rem/16,v=rem%16;
            if constexpr(RINGS) {
                const uint32_t bin=blockIdx.x*C+c;
                const auto &r=source.rings[bin/256];
                const uint64_t slot=(r.first+start+t)%r.slots;
                int16_t x,y;
                load_iq(r,slot,(bin%256)*8+v/2,x,y);
                tile[q]=(v&1)?y:x;
            } else { tile[q]=iq[((size_t)(start+t)*channels+blockIdx.x*C+c)*16+v]; }
        }
        __syncthreads();
        if(channel<channels)for(uint32_t t=0;t<nt;t++){
            if constexpr(!RINGS) { if(!valid[(start+t)*8+a]||!valid[(start+t)*8+b])continue; }
            const int16_t* v=tile+(t*C+local)*16;
            int64_t ar=v[a*2],ai=v[a*2+1],br=v[b*2],bi=v[b*2+1];
            re+=ar*br+ai*bi;im+=ai*br-ar*bi;++n;
        }
        __syncthreads();
    }
    if(channel<channels){size_t k=(size_t)channel*P+product;out[k*2]=(double)re;out[k*2+1]=(double)im;counts[k]=n;}
}

// Extend the proven mapped-ring tiled correlation to arbitrary input maps and
// frequency ownership. Only compact descriptors cross to CUDA; IQ stays in the
// preallocated RX rings. Each launch covers every owned channel and baseline.
template<uint32_t N, uint32_t C, uint32_t THREADS, bool GATHER=false>
__global__ void cmac_node_rings_kernel(const xengine_spec_ring *rings,
    const uint8_t *valid, uint32_t boards, const xengine_ring_input *inputs,
    uint32_t spectra, uint32_t channels, uint32_t dynamic_inputs,
    int64_t *out, uint64_t *counts, bool accumulate,
    const uint32_t *frame_slots=nullptr,uint32_t routes=0,uint32_t window_size=0,uint32_t window_first=0,const uint32_t *segments=nullptr) {
    uint32_t offset=0;
    if(window_size){offset=segments[blockIdx.z*2];
        spectra=segments[blockIdx.z*2+1];
        const size_t cells=(size_t)channels*(N?N:dynamic_inputs)*((N?N:dynamic_inputs)+1)/2;
        out+=blockIdx.z*cells*2;counts+=blockIdx.z*cells;accumulate=accumulate && blockIdx.z==0;}
    constexpr uint32_t T=32;
    const uint32_t n=N ? N : dynamic_inputs;
    const uint32_t pairs=n*(n+1)/2;
    const uint32_t channel0=blockIdx.x*C;
    const uint32_t product=blockIdx.y*THREADS+threadIdx.x;
    const uint32_t local=C==1 ? 0 : product/pairs;
    const uint32_t pair=C==1 ? product : product%pairs;
    const uint32_t channel=channel0+local;
    const bool active=local<C && pair<pairs && channel<channels;
    uint32_t a=0,b=0;
    if(active)baseline_pair(pair,n,a,b);
    bool pair_valid=false;
    if(active)pair_valid=valid[(channel/256)*boards+inputs[a].board]
                         &&valid[(channel/256)*boards+inputs[b].board];
    extern __shared__ int16_t tile[];
    int64_t re=0,im=0;uint64_t count=0;
    for(uint32_t first=0;first<spectra;first+=T){
        const uint32_t nt=min(T,spectra-first);
        for(uint32_t q=threadIdx.x;q<nt*C*n;q+=blockDim.x){
            const uint32_t t=q/(C*n),rem=q%(C*n),ch=channel0+rem/n,input=rem%n;
            const auto mapping=inputs[input];
            const uint32_t route=(ch/256)*boards+mapping.board;
            int16_t re0=0,im0=0;
            if(ch<channels && valid[route]){
                const auto r=rings[route];
                uint64_t slot;
                if constexpr(GATHER)slot=frame_slots[(offset+first+t)*routes+route];
                else {slot=r.first+offset+first+t;if(slot>=r.slots)slot-=r.slots;}
                if(!GATHER || slot!=UINT32_MAX){
                    load_iq(r,GATHER ? slot & 0x00ffffffu : slot,(ch%256)*8+mapping.lane,re0,im0);
                }
            }
            tile[q*2]=re0;tile[q*2+1]=im0;
        }
        __syncthreads();
        if(active && pair_valid)for(uint32_t t=0;t<nt;t++){
            if constexpr(GATHER){
                const uint32_t block=channel/256;
                if(frame_slots[(offset+first+t)*routes+block*boards+inputs[a].board] & (1u << (24+inputs[a].lane))
                   ||frame_slots[(offset+first+t)*routes+block*boards+inputs[b].board] & (1u << (24+inputs[b].lane)))continue;
            }
            const auto *v=tile+(t*C+local)*n*2;
            const int64_t ar=v[a*2],ai=v[a*2+1],br=v[b*2],bi=v[b*2+1];
            re+=ar*br+ai*bi;im+=ai*br-ar*bi;
            if constexpr(GATHER)++count;
        }
        __syncthreads();
    }
    if constexpr(!GATHER)count=pair_valid?spectra:0;
    if(active){const size_t cell=(size_t)channel*pairs+pair;
        if(accumulate){out[cell*2]+=re;out[cell*2+1]+=im;counts[cell]+=count;}
        else{out[cell*2]=re;out[cell*2+1]=im;counts[cell]=count;}}
}

// Larger arrays tile both baseline axes. Loading only the two 16-input tiles
// avoids reloading every input for each 256-baseline group.
template<uint32_t N>
__global__ void cmac_node_matrix_kernel(const xengine_spec_ring *rings,
    const uint8_t *valid,uint32_t boards,const xengine_ring_input *inputs,
    uint32_t spectra,int64_t *out,uint64_t *counts,bool accumulate,uint32_t window_size=0,uint32_t window_first=0,const uint32_t *segments=nullptr) {
    uint32_t offset=0;
    if(window_size){offset=segments[blockIdx.z*2];
        spectra=segments[blockIdx.z*2+1];
        const size_t cells=(size_t)gridDim.x*N*(N+1)/2;
        out+=blockIdx.z*cells*2;counts+=blockIdx.z*cells;accumulate=accumulate && blockIdx.z==0;}
    constexpr uint32_t A=16,T=64,NT=(N+A-1)/A;
    uint32_t ta,tb;baseline_pair(blockIdx.y,NT,ta,tb);
    const uint32_t ia=ta*A+threadIdx.x/A,ib=tb*A+threadIdx.x%A;
    const uint32_t channel=blockIdx.x,block=channel/256;
    const bool active=ia<N && ib<N && ia<=ib;
    const bool good=active && valid[block*boards+inputs[ia].board] && valid[block*boards+inputs[ib].board];
    __shared__ int16_t tile[T][2*A][2];
    int64_t re=0,im=0;
    for(uint32_t first=0;first<spectra;first+=T){
        const uint32_t nt=min(T,spectra-first);
        const uint32_t width=ta==tb?A:2*A;
        for(uint32_t q=threadIdx.x;q<nt*width;q+=blockDim.x){
            const uint32_t t=q/width,j=q%width,input=(j<A?ta:tb)*A+j%A;
            int16_t x=0,y=0;
            if(input<N){
                const auto map=inputs[input];const uint32_t route=block*boards+map.board;
                if(valid[route]){
                    const auto r=rings[route];uint64_t slot=r.first+offset+first+t;if(slot>=r.slots)slot-=r.slots;
                    load_iq(r,slot,(channel%256)*8+map.lane,x,y);
                }
            }
            tile[t][j][0]=x;tile[t][j][1]=y;
        }
        __syncthreads();
        if(good)for(uint32_t t=0;t<nt;t++){
            const int64_t ar=tile[t][threadIdx.x/A][0],ai=tile[t][threadIdx.x/A][1];
            const int64_t br=tile[t][(ta==tb?0:A)+threadIdx.x%A][0],bi=tile[t][(ta==tb?0:A)+threadIdx.x%A][1];
            re+=ar*br+ai*bi;im+=ai*br-ar*bi;
        }
        __syncthreads();
    }
    if(active){const uint32_t pair=ia*N-ia*(ia-1)/2+ib-ia;
        const size_t cell=(size_t)channel*(N*(N+1)/2)+pair;
        if(accumulate){out[cell*2]+=re;out[cell*2+1]+=im;counts[cell]+=good?spectra:0;}
        else{out[cell*2]=re;out[cell*2+1]=im;counts[cell]=good?spectra:0;}}
}

struct Context {
    uint32_t max_spectra;
    uint32_t channels;
    uint32_t inputs;
    size_t cells;
    int16_t *iq = nullptr;
    uint8_t *valid = nullptr;
    float *phasors = nullptr;
    double *visibility = nullptr;
    uint64_t *counts = nullptr;
    xengine_spec_ring *node_rings = nullptr;
    uint8_t *node_valid = nullptr;
    uint32_t *node_frame_slots = nullptr;
    xengine_ring_input *node_inputs = nullptr;
    uint8_t *node_staging = nullptr;
    size_t node_staging_bytes = 0;
    uint64_t node_spectra = 0;
    uint32_t node_staged = 0;
    uint32_t window_size=0,window_first=0,window_segments=1,window_last=0;
    uint32_t *window_descriptors=nullptr;
    uint32_t *window_descriptors_host=nullptr;
    size_t window_capacity=0;
    int64_t *window_sum=nullptr;
    uint64_t *window_count=nullptr;
    int64_t *node_sum_host = nullptr, *node_sum_device = nullptr;
    uint64_t *node_count_host = nullptr, *node_count_device = nullptr;
    cudaStream_t stream = nullptr;
};

int fail(cudaError_t code, char *error, size_t capacity, const char *where) {
    if (error && capacity) std::snprintf(error, capacity, "%s: %s", where, cudaGetErrorString(code));
    return (int)code;
}

void release(Context *ctx) {
    if (!ctx) return;
    if (ctx->stream) cudaStreamSynchronize(ctx->stream);
    cudaFree(ctx->window_sum);cudaFree(ctx->window_count);cudaFree(ctx->window_descriptors);
    cudaFreeHost(ctx->window_descriptors_host);
    cudaFree(ctx->iq);
    cudaFree(ctx->valid);
    cudaFree(ctx->phasors);
    cudaFree(ctx->visibility);
    cudaFree(ctx->counts);
    cudaFree(ctx->node_rings);
    cudaFree(ctx->node_valid);
    cudaFree(ctx->node_frame_slots);
    cudaFree(ctx->node_inputs);
    cudaFree(ctx->node_staging);
    cudaFreeHost(ctx->node_sum_host);
    cudaFreeHost(ctx->node_count_host);
    if (ctx->stream) cudaStreamDestroy(ctx->stream);
    delete ctx;
}
}

extern "C" void *xengine_cuda_create(uint32_t max_spectra, uint32_t channels, uint32_t inputs,
                                      char *error, size_t error_capacity) {
    if (!max_spectra || !channels || !inputs) return nullptr;
    Context *ctx = new (std::nothrow) Context();
    if (!ctx) return nullptr;
    ctx->max_spectra = max_spectra;
    ctx->channels = channels;
    ctx->inputs = inputs;
    ctx->cells = (size_t)channels * inputs * (inputs + 1) / 2;
    cudaError_t rc;
#define CREATE_TRY(call) do { rc = (call); if (rc != cudaSuccess) { fail(rc,error,error_capacity,#call); release(ctx); return nullptr; } } while (0)
    CREATE_TRY(cudaStreamCreateWithFlags(&ctx->stream, cudaStreamNonBlocking));
    CREATE_TRY(cudaMalloc(&ctx->iq, (size_t)max_spectra * channels * inputs * 2 * sizeof(int16_t)));
    CREATE_TRY(cudaMalloc(&ctx->valid, (size_t)max_spectra * inputs));
    CREATE_TRY(cudaMalloc(&ctx->phasors, (size_t)channels * inputs * 2 * sizeof(float)));
    CREATE_TRY(cudaMalloc(&ctx->visibility, ctx->cells * 2 * sizeof(double)));
    CREATE_TRY(cudaMalloc(&ctx->counts, ctx->cells * sizeof(uint64_t)));
    CREATE_TRY(cudaMalloc(&ctx->node_rings, 16 * 32 * sizeof(xengine_spec_ring)));
    CREATE_TRY(cudaMalloc(&ctx->node_valid, 16 * 32));
    CREATE_TRY(cudaMalloc(&ctx->node_frame_slots, (size_t)max_spectra*16*32*sizeof(uint32_t)));
    CREATE_TRY(cudaMalloc(&ctx->node_inputs, inputs * sizeof(xengine_ring_input)));
#undef CREATE_TRY
    return ctx;
}

extern "C" int xengine_cuda_correlate_persistent(void *opaque, const int16_t *iq,
    const uint8_t *input_valid, const float *phasors, uint32_t spectra,
    uint32_t packed_board_major, double *visibility_sum, uint64_t *valid_count,
    char *error, size_t error_capacity) {
    Context *ctx = static_cast<Context *>(opaque);
    if (!ctx || !iq || !input_valid || !visibility_sum || !valid_count || !spectra || spectra > ctx->max_spectra) return -1;
    if (phasors) { if (error && error_capacity) std::snprintf(error,error_capacity,"current exact IQ16 path rejects GPU phase tables; apply F-engine correction"); return -2; }
    const size_t iq_bytes = (size_t)spectra * ctx->channels * ctx->inputs * 2 * sizeof(int16_t);
    const size_t valid_bytes = (size_t)spectra * ctx->inputs;
    const size_t phasor_bytes = (size_t)ctx->channels * ctx->inputs * 2 * sizeof(float);
    cudaError_t rc;
#define RUN_TRY(call) do { rc = (call); if (rc != cudaSuccess) return fail(rc,error,error_capacity,#call); } while (0)
    RUN_TRY(cudaMemcpyAsync(ctx->iq, iq, iq_bytes, cudaMemcpyHostToDevice, ctx->stream));
    RUN_TRY(cudaMemcpyAsync(ctx->valid, input_valid, valid_bytes, cudaMemcpyHostToDevice, ctx->stream));
    const float *device_phasors = nullptr;
    if (phasors) {
        RUN_TRY(cudaMemcpyAsync(ctx->phasors, phasors, phasor_bytes, cudaMemcpyHostToDevice, ctx->stream));
        device_phasors = ctx->phasors;
    }
    if (ctx->inputs == 8 && ctx->channels % 4 == 0 && !device_phasors) {
        cmac_exact8_kernel<false><<<ctx->channels/4,144,0,ctx->stream>>>(ctx->iq,ctx->valid,spectra,ctx->channels,ctx->visibility,ctx->counts,SpecBatch{});
    } else if (packed_board_major && ctx->inputs == PACKED_32_INPUTS && !device_phasors) {
        cmac_packed_32_tiled_kernel<<<ctx->channels, PACKED_32_THREADS, 0, ctx->stream>>>(
            ctx->iq, ctx->valid, spectra, ctx->channels, ctx->visibility, ctx->counts);
    } else if (packed_board_major && ctx->inputs % 8 == 0 && !device_phasors) {
        const uint32_t ncorr = ctx->inputs * (ctx->inputs + 1) / 2;
        const uint32_t threads =
            ctx->inputs == 8 ? PACKED_8_INPUT_THREADS : PACKED_THREADS;
        const dim3 grid(ctx->channels, (ncorr + threads - 1) / threads);
        const size_t shared_bytes =
            (size_t)PACKED_TIME_TILE * ctx->inputs * (2 * sizeof(int16_t) + sizeof(uint8_t));
        cmac_packed_tiled_kernel<<<grid, threads, shared_bytes, ctx->stream>>>(
            ctx->iq, ctx->valid, spectra, ctx->channels, ctx->inputs,
            ctx->visibility, ctx->counts);
    } else {
        cmac_kernel<<<(ctx->cells + 255) / 256, 256, 0, ctx->stream>>>(
            ctx->iq, ctx->valid, device_phasors, spectra, ctx->channels, ctx->inputs,
            packed_board_major != 0, ctx->visibility, ctx->counts);
    }
    RUN_TRY(cudaGetLastError());
    RUN_TRY(cudaMemcpyAsync(visibility_sum, ctx->visibility, ctx->cells * 2 * sizeof(double), cudaMemcpyDeviceToHost, ctx->stream));
    RUN_TRY(cudaMemcpyAsync(valid_count, ctx->counts, ctx->cells * sizeof(uint64_t), cudaMemcpyDeviceToHost, ctx->stream));
    RUN_TRY(cudaStreamSynchronize(ctx->stream));
#undef RUN_TRY
    return 0;
}

// Node products stay int64 on both sides of PCIe. Reuse the persistent context's
// 8-byte output allocation; no float intermediary or GPU geometric rotation.
extern "C" int xengine_cuda_correlate_i64(void *opaque,const int16_t *iq,const uint8_t *valid,
    uint32_t spectra,int64_t *sum,uint64_t *count,char *error,size_t capacity) {
    Context *ctx=static_cast<Context *>(opaque);
    if(!ctx || !iq || !valid || !sum || !count || !spectra || spectra>ctx->max_spectra) return -1;
    // 2^31 is the worst per-spectrum IQ16 product; UINT32_MAX samples still fit int64.
    cudaError_t rc;
#define I64_TRY(call) do {rc=(call);if(rc!=cudaSuccess)return fail(rc,error,capacity,#call);} while(0)
    I64_TRY(cudaMemcpyAsync(ctx->iq,iq,(size_t)spectra*ctx->channels*ctx->inputs*2*sizeof(int16_t),cudaMemcpyHostToDevice,ctx->stream));
    I64_TRY(cudaMemcpyAsync(ctx->valid,valid,(size_t)spectra*ctx->inputs,cudaMemcpyHostToDevice,ctx->stream));
    auto *out=reinterpret_cast<int64_t *>(ctx->visibility);
    cmac_kernel<int64_t><<<(ctx->cells+255)/256,256,0,ctx->stream>>>(ctx->iq,ctx->valid,nullptr,spectra,ctx->channels,ctx->inputs,false,out,ctx->counts);
    I64_TRY(cudaGetLastError());
    I64_TRY(cudaMemcpyAsync(sum,out,ctx->cells*2*sizeof(int64_t),cudaMemcpyDeviceToHost,ctx->stream));
    I64_TRY(cudaMemcpyAsync(count,ctx->counts,ctx->cells*sizeof(uint64_t),cudaMemcpyDeviceToHost,ctx->stream));
    I64_TRY(cudaStreamSynchronize(ctx->stream));
#undef I64_TRY
    return 0;
}

extern "C" int xengine_cuda_host_map(void *pointer,size_t bytes,void **device,char *error,size_t capacity) {
    cudaError_t rc=cudaHostRegister(pointer,bytes,cudaHostRegisterPortable|cudaHostRegisterMapped);
    if(rc!=cudaSuccess)return fail(rc,error,capacity,"cudaHostRegisterMapped");
    rc=cudaHostGetDevicePointer(device,pointer,0);
    if(rc!=cudaSuccess){cudaHostUnregister(pointer);return fail(rc,error,capacity,"cudaHostGetDevicePointer");}
    return 0;
}
static bool valid_ring(const xengine_spec_ring &r, uint32_t spectra) {
    return (!r.dma_cell_bytes || (r.dma_cell_bytes==8960 && r.slots%(1u<<(r.payload_format&3))==0)) && r.base && r.slots>=spectra && r.first<r.slots && r.payload_format<=2 &&
        r.payload_offset<=r.slot_bytes &&
        (8192u>>r.payload_format)<=r.slot_bytes-r.payload_offset;
}

static int correlate_node_impl(void *opaque,
    const xengine_spec_ring *rings,const uint8_t *valid,uint32_t boards,
    const xengine_ring_input *inputs,uint32_t spectra,uint32_t staged,uint32_t accumulate,
    const uint32_t *frame_slots,char *error,size_t capacity) {
    auto *ctx=static_cast<Context *>(opaque);
    if(!ctx||!rings||!valid||!inputs||!spectra||spectra>ctx->max_spectra||staged>1
       ||!boards||boards>32||!ctx->inputs||ctx->inputs>256
       ||ctx->channels%256||ctx->channels>4096)return -1;
    // At most UINT32_MAX IQ16 products fit conservatively in exact int64 sums.
    if(accumulate>1 || (accumulate && (!ctx->node_spectra || ctx->node_staged!=staged))
       || (!ctx->window_size && spectra+(accumulate?ctx->node_spectra:0)>UINT32_MAX))return -1;
    const uint32_t routes=ctx->channels/256*boards;
    for(uint32_t i=0;i<ctx->inputs;i++)if(inputs[i].board>=boards||inputs[i].lane>=8)return -1;
    for(uint32_t r=0;r<routes;r++){
        if((staged && rings[r].dma_cell_bytes) || valid[r]>1 || rings[r].payload_format>2 || (valid[r] && !valid_ring(rings[r],spectra)))return -1;
    }
    if(frame_slots)for(uint32_t t=0;t<spectra;t++)for(uint32_t r=0;r<routes;r++){
        const auto packed=frame_slots[t*routes+r];
        const auto slot=packed & 0x00ffffffu;
        if(rings[r].slots >= (1u<<24))return -1;
        if(packed!=UINT32_MAX && (!valid[r] || slot>=rings[r].slots
            || (slot+rings[r].slots-rings[r].first)%rings[r].slots>=spectra))return -1;
    }
    cudaError_t rc;
#define NODE_TRY(call) do {rc=(call);if(rc!=cudaSuccess)return fail(rc,error,capacity,#call);} while(0)
    if(!ctx->node_sum_host){
        NODE_TRY(cudaHostAlloc(&ctx->node_sum_host,ctx->cells*2*sizeof(int64_t),cudaHostAllocPortable|cudaHostAllocMapped));
        NODE_TRY(cudaHostGetDevicePointer(&ctx->node_sum_device,ctx->node_sum_host,0));
    }
    if(!ctx->node_count_host){
        NODE_TRY(cudaHostAlloc(&ctx->node_count_host,ctx->cells*sizeof(uint64_t),cudaHostAllocPortable|cudaHostAllocMapped));
        NODE_TRY(cudaHostGetDevicePointer(&ctx->node_count_device,ctx->node_count_host,0));
    }
    xengine_spec_ring staged_rings[16*32];
    std::vector<uint32_t> staged_slots;
    if(staged && frame_slots)staged_slots.assign(frame_slots,frame_slots+(size_t)spectra*routes);
    if(staged){
        // Reserve the same route layout during zero-validity warmup and live DMA.
        size_t needed=0;
        for(uint32_t i=0;i<routes;i++)
            needed+=size_t(ctx->max_spectra)*((8192u>>rings[i].payload_format)+128);
        if(ctx->node_staging_bytes<needed){
            NODE_TRY(cudaStreamSynchronize(ctx->stream));
            NODE_TRY(cudaFree(ctx->node_staging));ctx->node_staging=nullptr;ctx->node_staging_bytes=0;
            NODE_TRY(cudaMalloc(&ctx->node_staging,needed));ctx->node_staging_bytes=needed;
        }
        size_t start=0;
        for(uint32_t i=0;i<routes;i++){
            const auto r=rings[i];
            const size_t width=8192u>>r.payload_format, pitch=width+128;
            auto *dst=ctx->node_staging+start;
            start+=size_t(ctx->max_spectra)*pitch;
            staged_rings[i]={dst,0,ctx->max_spectra,pitch,0,r.payload_format,0};
            if(!valid[i])continue;
            const uint64_t first=r.first%r.slots;
            uint32_t copied=spectra;
            if(frame_slots){
                copied=0;
                for(uint32_t t=0;t<spectra;t++){
                    auto &slot=staged_slots[t*routes+i];
                    if(slot==UINT32_MAX)continue;
                    const uint32_t relative=((slot & 0x00ffffffu)+r.slots-first)%r.slots;
                    slot=(slot & 0xff000000u)|relative;copied=max(copied,relative+1);
                }
            }
            if(!copied)continue;
            const size_t leading=min((uint64_t)copied,r.slots-first);
            // Gather strided payloads using DMA, including wrapped rings. CPU
            // never transposes IQ. Source rings stay pinned until synchronization.
            NODE_TRY(cudaMemcpy2DAsync(dst,pitch,r.base+first*r.slot_bytes+r.payload_offset,
                r.slot_bytes,width,leading,cudaMemcpyHostToDevice,ctx->stream));
            if(leading<copied)NODE_TRY(cudaMemcpy2DAsync(dst+leading*pitch,pitch,
                r.base+r.payload_offset,r.slot_bytes,width,copied-leading,cudaMemcpyHostToDevice,ctx->stream));
        }
        rings=staged_rings;
        if(frame_slots)frame_slots=staged_slots.data();
    }
    NODE_TRY(cudaMemcpyAsync(ctx->node_rings,rings,routes*sizeof(*rings),cudaMemcpyHostToDevice,ctx->stream));
    NODE_TRY(cudaMemcpyAsync(ctx->node_valid,valid,routes,cudaMemcpyHostToDevice,ctx->stream));
    NODE_TRY(cudaMemcpyAsync(ctx->node_inputs,inputs,ctx->inputs*sizeof(*inputs),cudaMemcpyHostToDevice,ctx->stream));
    if(frame_slots)NODE_TRY(cudaMemcpyAsync(ctx->node_frame_slots,frame_slots,(size_t)spectra*routes*sizeof(uint32_t),cudaMemcpyHostToDevice,ctx->stream));
    const uint32_t pairs=ctx->inputs*(ctx->inputs+1)/2;
    auto *out=ctx->window_size?ctx->window_sum:(staged?reinterpret_cast<int64_t *>(ctx->visibility):ctx->node_sum_device);
    auto *counts=ctx->window_size?ctx->window_count:(staged?ctx->counts:ctx->node_count_device);
    if(frame_slots){
        if(ctx->inputs==16)
            cmac_node_rings_kernel<16,4,544,true><<<dim3(ctx->channels/4,1,ctx->window_segments),544,32*4*16*4,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,ctx->channels,16,out,counts,accumulate!=0,ctx->node_frame_slots,routes,ctx->window_size,ctx->window_first,ctx->window_descriptors);
        else{
            const dim3 grid(ctx->channels,(pairs+255)/256,ctx->window_segments);
            cmac_node_rings_kernel<0,1,256,true><<<grid,256,32*ctx->inputs*4,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,ctx->channels,ctx->inputs,out,counts,accumulate!=0,ctx->node_frame_slots,routes,ctx->window_size,ctx->window_first,ctx->window_descriptors);
        }
    }else if(ctx->inputs==8){
        cmac_node_rings_kernel<8,4,144><<<dim3(ctx->channels/4,1,ctx->window_segments),144,32*4*8*4,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,ctx->channels,8,out,counts,accumulate!=0,nullptr,0,ctx->window_size,ctx->window_first,ctx->window_descriptors);
    }else if(ctx->inputs==16){
        cmac_node_rings_kernel<16,4,544><<<dim3(ctx->channels/4,1,ctx->window_segments),544,32*4*16*4,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,ctx->channels,16,out,counts,accumulate!=0,nullptr,0,ctx->window_size,ctx->window_first,ctx->window_descriptors);
    }else if(ctx->inputs==32){
        cmac_node_rings_kernel<32,1,544><<<dim3(ctx->channels,1,ctx->window_segments),544,32*32*4,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,ctx->channels,32,out,counts,accumulate!=0,nullptr,0,ctx->window_size,ctx->window_first,ctx->window_descriptors);
    }else if(ctx->inputs==64){
        cmac_node_matrix_kernel<64><<<dim3(ctx->channels,10,ctx->window_segments),256,0,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,out,counts,accumulate!=0,ctx->window_size,ctx->window_first,ctx->window_descriptors);
    }else if(ctx->inputs==128){
        cmac_node_matrix_kernel<128><<<dim3(ctx->channels,36,ctx->window_segments),256,0,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,out,counts,accumulate!=0,ctx->window_size,ctx->window_first,ctx->window_descriptors);
    }else if(ctx->inputs==256){
        cmac_node_matrix_kernel<256><<<dim3(ctx->channels,136,ctx->window_segments),256,0,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,out,counts,accumulate!=0,ctx->window_size,ctx->window_first,ctx->window_descriptors);
    }else{
        const dim3 grid(ctx->channels,(pairs+255)/256,ctx->window_segments);
        cmac_node_rings_kernel<0,1,256><<<grid,256,32*ctx->inputs*4,ctx->stream>>>(ctx->node_rings,ctx->node_valid,boards,ctx->node_inputs,spectra,ctx->channels,ctx->inputs,out,counts,accumulate!=0,nullptr,0,ctx->window_size,ctx->window_first,ctx->window_descriptors);
    }
    NODE_TRY(cudaGetLastError());
    NODE_TRY(cudaStreamSynchronize(ctx->stream));
#undef NODE_TRY
    ctx->node_spectra=spectra+(accumulate?ctx->node_spectra:0);ctx->node_staged=staged;
    return 0;
}

extern "C" int xengine_cuda_correlate_node_rings(void *opaque,
    const xengine_spec_ring *rings,const uint8_t *valid,uint32_t boards,
    const xengine_ring_input *inputs,uint32_t spectra,uint32_t staged,uint32_t accumulate,
    const uint32_t *slots,char *error,size_t capacity) {
    auto *ctx=static_cast<Context *>(opaque);if(!ctx)return -1;
    ctx->window_size=0;ctx->window_segments=1;
    return correlate_node_impl(opaque,rings,valid,boards,inputs,spectra,staged,accumulate,slots,error,capacity);
}
extern "C" int xengine_cuda_correlate_windows(void *opaque,
    const xengine_spec_ring *rings,const uint8_t *valid,uint32_t boards,
    const xengine_ring_input *inputs,uint32_t spectra,uint32_t staged,uint32_t accumulate,
    const uint32_t *slots,const uint32_t *descriptors,uint32_t segments,char *error,size_t capacity) {
    auto *ctx=static_cast<Context *>(opaque);
    if(!ctx || !descriptors || !segments || segments>spectra || !spectra || spectra>ctx->max_spectra)return -1;
    uint32_t cursor=0;
    for(uint32_t k=0;k<segments;k++){if(descriptors[2*k]!=cursor || !descriptors[2*k+1] || descriptors[2*k+1]>spectra-cursor)return -1;cursor+=descriptors[2*k+1];}
    if(cursor!=spectra)return -1;
    const size_t sum_bytes=ctx->cells*2*sizeof(int64_t),count_bytes=ctx->cells*sizeof(uint64_t);
    if((sum_bytes+count_bytes)*segments>512ull*1024*1024)return -1;
    auto *sum=ctx->window_sum;auto *count=ctx->window_count;
    if(segments>ctx->window_capacity){
        int64_t *ns=nullptr;uint64_t *nc=nullptr;
        auto rc=cudaMalloc(&ns,sum_bytes*segments);if(rc!=cudaSuccess)return fail(rc,error,capacity,"window sums");
        rc=cudaMalloc(&nc,count_bytes*segments);if(rc!=cudaSuccess){cudaFree(ns);return fail(rc,error,capacity,"window counts");}
        if(accumulate && sum){
            rc=cudaMemcpyAsync(ns,sum+ctx->window_last*ctx->cells*2,sum_bytes,cudaMemcpyDeviceToDevice,ctx->stream);
            if(rc==cudaSuccess)rc=cudaMemcpyAsync(nc,count+ctx->window_last*ctx->cells,count_bytes,cudaMemcpyDeviceToDevice,ctx->stream);
            // Only growth needs an extra wait: the old buffers must outlive
            // the queued carry. Normal batches retain just the existing wait
            // at the end of correlate_node_impl, with no device-wide barrier.
            const auto finished=cudaStreamSynchronize(ctx->stream);
            if(rc==cudaSuccess)rc=finished;
            if(rc!=cudaSuccess){cudaFree(ns);cudaFree(nc);return fail(rc,error,capacity,"window carry");}
        }
        cudaFree(sum);cudaFree(count);ctx->window_sum=ns;ctx->window_count=nc;ctx->window_capacity=segments;
    }else if(accumulate && ctx->window_last){
        auto rc=cudaMemcpyAsync(sum,sum+ctx->window_last*ctx->cells*2,sum_bytes,cudaMemcpyDeviceToDevice,ctx->stream);
        if(rc==cudaSuccess)rc=cudaMemcpyAsync(count,count+ctx->window_last*ctx->cells,count_bytes,cudaMemcpyDeviceToDevice,ctx->stream);
        if(rc!=cudaSuccess)return fail(rc,error,capacity,"window carry");
    }
    if(!ctx->window_descriptors){auto rc=cudaMalloc(&ctx->window_descriptors,ctx->max_spectra*2*sizeof(uint32_t));if(rc!=cudaSuccess)return fail(rc,error,capacity,"window descriptors");}
    // Own a tiny pinned staging buffer so asynchronous uploads remain valid
    // even if a later launch fails and the caller drops its descriptor vector.
    if(!ctx->window_descriptors_host){auto rc=cudaMallocHost(&ctx->window_descriptors_host,ctx->max_spectra*2*sizeof(uint32_t));if(rc!=cudaSuccess)return fail(rc,error,capacity,"window descriptor staging");}
    std::memcpy(ctx->window_descriptors_host,descriptors,segments*2*sizeof(uint32_t));
    auto copy=cudaMemcpyAsync(ctx->window_descriptors,ctx->window_descriptors_host,segments*2*sizeof(uint32_t),cudaMemcpyHostToDevice,ctx->stream);
    if(copy!=cudaSuccess)return fail(copy,error,capacity,"window descriptors upload");
    ctx->window_size=1;ctx->window_first=0;ctx->window_segments=segments;
    const int rc=correlate_node_impl(opaque,rings,valid,boards,inputs,spectra,staged,accumulate,slots,error,capacity);
    ctx->window_last=segments-1;
    return rc;
}
extern "C" int xengine_cuda_window_products(void *opaque,uint32_t index,const int64_t **sum,const uint64_t **count,char *error,size_t capacity) {
    auto *ctx=static_cast<Context *>(opaque);if(!ctx)return -1;if(index==UINT32_MAX)index=ctx->window_last;if(index>=ctx->window_segments)return -1;
    auto rc=cudaMemcpy(ctx->node_sum_host,ctx->window_sum+index*ctx->cells*2,ctx->cells*2*sizeof(int64_t),cudaMemcpyDeviceToHost);
    if(rc==cudaSuccess)rc=cudaMemcpy(ctx->node_count_host,ctx->window_count+index*ctx->cells,ctx->cells*sizeof(uint64_t),cudaMemcpyDeviceToHost);
    if(rc!=cudaSuccess)return fail(rc,error,capacity,"window readback");
    *sum=ctx->node_sum_host;*count=ctx->node_count_host;return 0;
}
extern "C" int xengine_cuda_node_products(void *opaque,const int64_t **sum,const uint64_t **count,char *error,size_t capacity){
    auto *ctx=static_cast<Context *>(opaque);
    if(!ctx||!sum||!count||!ctx->node_sum_host||!ctx->node_count_host)return -1;
    if(ctx->node_staged){
        cudaError_t rc=cudaMemcpyAsync(ctx->node_sum_host,ctx->visibility,ctx->cells*2*sizeof(int64_t),cudaMemcpyDeviceToHost,ctx->stream);
        if(rc!=cudaSuccess)return fail(rc,error,capacity,"node sum readback");
        rc=cudaMemcpyAsync(ctx->node_count_host,ctx->counts,ctx->cells*sizeof(uint64_t),cudaMemcpyDeviceToHost,ctx->stream);
        if(rc!=cudaSuccess)return fail(rc,error,capacity,"node count readback");
        rc=cudaStreamSynchronize(ctx->stream);
        if(rc!=cudaSuccess)return fail(rc,error,capacity,"node product synchronization");
    }
    *sum=ctx->node_sum_host;*count=ctx->node_count_host;return 0;
}
extern "C" int xengine_cuda_memory_capabilities(int device,uint32_t *flags,char *error,size_t capacity){
    if(!flags)return -1;
    cudaDeviceProp prop{};
    cudaError_t rc=cudaGetDeviceProperties(&prop,device);
    if(rc!=cudaSuccess)return fail(rc,error,capacity,"memory capabilities");
    *flags=(prop.integrated?1u:0u)|(prop.canMapHostMemory?2u:0u)
        |(prop.pageableMemoryAccess?4u:0u)|(prop.pageableMemoryAccessUsesHostPageTables?8u:0u)
        |(prop.hostNativeAtomicSupported?16u:0u);
    return 0;
}
extern "C" int xengine_cuda_correlate_rings(void *opaque,const xengine_spec_ring *rings,
    uint32_t spectra,double *sum,uint64_t *count,char *error,size_t capacity) {
    Context *ctx=static_cast<Context *>(opaque);
    if(!ctx||ctx->inputs!=8||ctx->channels!=4096||!rings||!spectra||spectra>ctx->max_spectra)return -1;
    SpecBatch batch;
    for(int i=0;i<16;i++){
        if(!valid_ring(rings[i],spectra))return -1;
        batch.rings[i]=rings[i];
    }
    cmac_exact8_kernel<true><<<1024,144,0,ctx->stream>>>(nullptr,nullptr,spectra,4096,ctx->visibility,ctx->counts,batch);
    cudaError_t rc=cudaGetLastError();if(rc!=cudaSuccess)return fail(rc,error,capacity,"mapped ring kernel");
    rc=cudaMemcpyAsync(sum,ctx->visibility,ctx->cells*2*sizeof(double),cudaMemcpyDeviceToHost,ctx->stream);
    if(rc!=cudaSuccess)return fail(rc,error,capacity,"mapped sum readback");
    rc=cudaMemcpyAsync(count,ctx->counts,ctx->cells*sizeof(uint64_t),cudaMemcpyDeviceToHost,ctx->stream);
    if(rc!=cudaSuccess)return fail(rc,error,capacity,"mapped count readback");
    rc=cudaStreamSynchronize(ctx->stream);
    return rc==cudaSuccess?0:fail(rc,error,capacity,"mapped ring synchronization");
}
extern "C" void xengine_cuda_destroy(void *context) {
    release(static_cast<Context *>(context));
}

extern "C" int xengine_cuda_host_register(void *pointer, size_t bytes,
    char *error, size_t error_capacity) {
    if (!pointer || !bytes) return -1;
    cudaError_t rc = cudaHostRegister(pointer, bytes, cudaHostRegisterPortable);
    return rc == cudaSuccess ? 0 : fail(rc, error, error_capacity, "cudaHostRegister");
}

extern "C" void xengine_cuda_host_unregister(void *pointer) {
    if (pointer) cudaHostUnregister(pointer);
}

extern "C" int xengine_cuda_device_identity(int device, char *name, size_t name_capacity,
    char *pci, size_t pci_capacity, uint8_t *uuid, char *error, size_t error_capacity) {
    cudaError_t rc = cudaSetDevice(device);
    if (rc != cudaSuccess) return fail(rc,error,error_capacity,"cudaSetDevice");
    cudaDeviceProp prop{};
    rc = cudaGetDeviceProperties(&prop,device);
    if (rc != cudaSuccess) return fail(rc,error,error_capacity,"cudaGetDeviceProperties");
    std::snprintf(name,name_capacity,"%s",prop.name);
    rc = cudaDeviceGetPCIBusId(pci,static_cast<int>(pci_capacity),device);
    if (rc != cudaSuccess) return fail(rc,error,error_capacity,"cudaDeviceGetPCIBusId");
    for(int i=0;i<16;++i) uuid[i]=static_cast<uint8_t>(prop.uuid.bytes[i]);
    return 0;
}

extern "C" int xengine_cuda_memory_info(int device, size_t *free_bytes,
    size_t *total_bytes, char *error, size_t error_capacity) {
    if (!free_bytes || !total_bytes) return -1;
    cudaError_t rc = cudaSetDevice(device);
    if (rc != cudaSuccess) return fail(rc, error, error_capacity, "cudaSetDevice");
    rc = cudaMemGetInfo(free_bytes, total_bytes);
    return rc == cudaSuccess ? 0 : fail(rc, error, error_capacity, "cudaMemGetInfo");
}

extern "C" int xengine_cuda_correlate(const int16_t *iq, const uint8_t *input_valid,
    const float *phasors, uint32_t spectra, uint32_t channels, uint32_t inputs,
    double *visibility_sum, uint64_t *valid_count, char *error, size_t error_capacity) {
    void *context = xengine_cuda_create(spectra, channels, inputs, error, error_capacity);
    if (!context) return -1;
    int result = xengine_cuda_correlate_persistent(context, iq, input_valid, phasors, spectra, 0,
                                                    visibility_sum, valid_count, error, error_capacity);
    xengine_cuda_destroy(context);
    return result;
}
