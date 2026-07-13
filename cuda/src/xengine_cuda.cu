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

__global__ void cmac_kernel(const int16_t *iq, const uint8_t *valid, const float *phasors,
                            uint32_t spectra, uint32_t channels, uint32_t inputs,
                            bool packed_board_major, double *out, uint64_t *counts) {
    const uint32_t ncorr = inputs * (inputs + 1) / 2;
    const uint32_t cell = blockIdx.x * blockDim.x + threadIdx.x;
    if (cell >= channels * ncorr) return;
    const uint32_t channel = cell / ncorr;
    const uint32_t baseline = cell % ncorr;
    uint32_t a, b;
    baseline_pair(baseline, inputs, a, b);
    float sum_r = 0.0f, sum_i = 0.0f;
    uint64_t count = 0;
    for (uint32_t t = 0; t < spectra; ++t) {
        if (!valid[t * inputs + a] || !valid[t * inputs + b]) continue;
        const size_t ia = packed_board_major
            ? ((((size_t)t * (inputs / 8) + a / 8) * channels + channel) * 8 + a % 8) * 2
            : (((size_t)t * channels + channel) * inputs + a) * 2;
        const size_t ib = packed_board_major
            ? ((((size_t)t * (inputs / 8) + b / 8) * channels + channel) * 8 + b % 8) * 2
            : (((size_t)t * channels + channel) * inputs + b) * 2;
        float ar = (float)iq[ia], ai = (float)iq[ia + 1];
        float br = (float)iq[ib], bi = (float)iq[ib + 1];
        if (phasors) {
            const size_t pa = ((size_t)channel * inputs + a) * 2;
            const size_t pb = ((size_t)channel * inputs + b) * 2;
            float nar = ar * phasors[pa] - ai * phasors[pa + 1];
            ai = ar * phasors[pa + 1] + ai * phasors[pa]; ar = nar;
            float nbr = br * phasors[pb] - bi * phasors[pb + 1];
            bi = br * phasors[pb + 1] + bi * phasors[pb]; br = nbr;
        }
        sum_r += ar * br + ai * bi;
        sum_i += ai * br - ar * bi;
        ++count;
    }
    out[(size_t)cell * 2] = (double)sum_r;
    out[(size_t)cell * 2 + 1] = (double)sum_i;
    counts[cell] = count;
}

// The Stage27j hot path always has 32 inputs and board-major packed payloads.
// Loading IQ independently for all 528 baselines reads every input about 33
// times and saturates the unified memory fabric on Spark.  A block owns one
// channel and stages 16 time samples once for all baseline threads.
constexpr uint32_t STAGE27J_INPUTS = 32;
constexpr uint32_t STAGE27J_BASELINES = STAGE27J_INPUTS * (STAGE27J_INPUTS + 1) / 2;
constexpr uint32_t STAGE27J_THREADS = 544;
constexpr uint32_t STAGE27J_TIME_TILE = 16;

__global__ void cmac_stage27j_tiled_kernel(const int16_t *iq, const uint8_t *valid,
                                           uint32_t spectra, uint32_t channels,
                                           double *out, uint64_t *counts) {
    const uint32_t channel = blockIdx.x;
    const uint32_t baseline = threadIdx.x;
    __shared__ int16_t tile_iq[STAGE27J_TIME_TILE][STAGE27J_INPUTS][2];
    __shared__ uint8_t tile_valid[STAGE27J_TIME_TILE][STAGE27J_INPUTS];

    uint32_t a = 0, b = 0;
    if (baseline < STAGE27J_BASELINES) baseline_pair(baseline, STAGE27J_INPUTS, a, b);
    float sum_r = 0.0f, sum_i = 0.0f;
    uint64_t count = 0;

    for (uint32_t time0 = 0; time0 < spectra; time0 += STAGE27J_TIME_TILE) {
        const uint32_t tile_frames = min(STAGE27J_TIME_TILE, spectra - time0);
        const uint32_t load_count = tile_frames * STAGE27J_INPUTS;
        if (threadIdx.x < load_count) {
            const uint32_t tile_time = threadIdx.x / STAGE27J_INPUTS;
            const uint32_t input = threadIdx.x % STAGE27J_INPUTS;
            const uint32_t time = time0 + tile_time;
            const size_t source =
                ((((size_t)time * (STAGE27J_INPUTS / 8) + input / 8) * channels + channel) * 8
                 + input % 8) * 2;
            tile_iq[tile_time][input][0] = iq[source];
            tile_iq[tile_time][input][1] = iq[source + 1];
            tile_valid[tile_time][input] = valid[(size_t)time * STAGE27J_INPUTS + input];
        }
        __syncthreads();

        if (baseline < STAGE27J_BASELINES) {
            for (uint32_t tile_time = 0; tile_time < tile_frames; ++tile_time) {
                if (!tile_valid[tile_time][a] || !tile_valid[tile_time][b]) continue;
                const float ar = (float)tile_iq[tile_time][a][0];
                const float ai = (float)tile_iq[tile_time][a][1];
                const float br = (float)tile_iq[tile_time][b][0];
                const float bi = (float)tile_iq[tile_time][b][1];
                sum_r += ar * br + ai * bi;
                sum_i += ai * br - ar * bi;
                ++count;
            }
        }
        __syncthreads();
    }

    if (baseline < STAGE27J_BASELINES) {
        const size_t cell = (size_t)channel * STAGE27J_BASELINES + baseline;
        out[cell * 2] = (double)sum_r;
        out[cell * 2 + 1] = (double)sum_i;
        counts[cell] = count;
    }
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
    if (packed_board_major && ctx->inputs == STAGE27J_INPUTS && !device_phasors) {
        cmac_stage27j_tiled_kernel<<<ctx->channels, STAGE27J_THREADS, 0, ctx->stream>>>(
            ctx->iq, ctx->valid, spectra, ctx->channels, ctx->visibility, ctx->counts);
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
