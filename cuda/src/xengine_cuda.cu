#include "xengine_cuda.h"
#include <cuda_runtime.h>
#include <cstdio>
#include <new>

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

// Single-board IQ16 fast path: four channels share a 32-frame tile.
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
                const int16_t *p=reinterpret_cast<const int16_t *>(r.base+slot*r.slot_bytes+r.payload_offset);
                tile[q]=p[(bin%256)*16+v];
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
    cudaStream_t stream = nullptr;
};

int fail(cudaError_t code, char *error, size_t capacity, const char *where) {
    if (error && capacity) std::snprintf(error, capacity, "%s: %s", where, cudaGetErrorString(code));
    return (int)code;
}

void release(Context *ctx) {
    if (!ctx) return;
    if (ctx->stream) cudaStreamSynchronize(ctx->stream);
    cudaFree(ctx->iq);
    cudaFree(ctx->valid);
    cudaFree(ctx->phasors);
    cudaFree(ctx->visibility);
    cudaFree(ctx->counts);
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
extern "C" int xengine_cuda_correlate_rings(void *opaque,const xengine_spec_ring *rings,
    uint32_t spectra,double *sum,uint64_t *count,char *error,size_t capacity) {
    Context *ctx=static_cast<Context *>(opaque);
    if(!ctx||ctx->inputs!=8||ctx->channels!=4096||!rings||!spectra||spectra>ctx->max_spectra)return -1;
    SpecBatch batch;for(int i=0;i<16;i++)batch.rings[i]=rings[i];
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
