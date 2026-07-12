#include "xengine_cuda.h"
#include <cuda_runtime.h>
#include <cstdio>
#include <cstring>

namespace {
__device__ void baseline_pair(uint32_t k, uint32_t n, uint32_t &i, uint32_t &j) {
    i = 0;
    uint32_t row = n;
    while (k >= row) { k -= row; ++i; --row; }
    j = i + k;
}

__global__ void cmac_kernel(const int16_t *iq, const uint8_t *valid, const float *phasors,
                            uint32_t spectra, uint32_t channels, uint32_t inputs,
                            double *out, uint64_t *counts) {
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
        const size_t ia = (((size_t)t * channels + channel) * inputs + a) * 2;
        const size_t ib = (((size_t)t * channels + channel) * inputs + b) * 2;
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
    out[(size_t)cell * 2] += (double)sum_r;
    out[(size_t)cell * 2 + 1] += (double)sum_i;
    counts[cell] += count;
}

int fail(cudaError_t code, char *error, size_t capacity, const char *where) {
    if (error && capacity) std::snprintf(error, capacity, "%s: %s", where, cudaGetErrorString(code));
    return (int)code;
}
}

extern "C" int xengine_cuda_correlate(const int16_t *iq, const uint8_t *input_valid,
    const float *phasors, uint32_t spectra, uint32_t channels, uint32_t inputs,
    double *visibility_sum, uint64_t *valid_count, char *error, size_t error_capacity) {
    if (!iq || !input_valid || !visibility_sum || !valid_count || !spectra || !channels || !inputs) return -1;
    const size_t iq_bytes = (size_t)spectra * channels * inputs * 2 * sizeof(int16_t);
    const size_t valid_bytes = (size_t)spectra * inputs;
    const size_t phasor_bytes = (size_t)channels * inputs * 2 * sizeof(float);
    const size_t cells = (size_t)channels * inputs * (inputs + 1) / 2;
    int16_t *d_iq = nullptr; uint8_t *d_valid = nullptr; float *d_phasors = nullptr;
    double *d_vis = nullptr; uint64_t *d_count = nullptr;
    cudaError_t rc;
#define CUDA_TRY(call) do { rc = (call); if (rc != cudaSuccess) { int result = fail(rc,error,error_capacity,#call); goto cleanup; } } while (0)
    CUDA_TRY(cudaMalloc(&d_iq, iq_bytes));
    CUDA_TRY(cudaMalloc(&d_valid, valid_bytes));
    CUDA_TRY(cudaMalloc(&d_vis, cells * 2 * sizeof(double)));
    CUDA_TRY(cudaMalloc(&d_count, cells * sizeof(uint64_t)));
    CUDA_TRY(cudaMemcpy(d_iq, iq, iq_bytes, cudaMemcpyHostToDevice));
    CUDA_TRY(cudaMemcpy(d_valid, input_valid, valid_bytes, cudaMemcpyHostToDevice));
    CUDA_TRY(cudaMemcpy(d_vis, visibility_sum, cells * 2 * sizeof(double), cudaMemcpyHostToDevice));
    CUDA_TRY(cudaMemcpy(d_count, valid_count, cells * sizeof(uint64_t), cudaMemcpyHostToDevice));
    if (phasors) { CUDA_TRY(cudaMalloc(&d_phasors, phasor_bytes)); CUDA_TRY(cudaMemcpy(d_phasors, phasors, phasor_bytes, cudaMemcpyHostToDevice)); }
    cmac_kernel<<<(cells + 255) / 256, 256>>>(d_iq,d_valid,d_phasors,spectra,channels,inputs,d_vis,d_count);
    CUDA_TRY(cudaGetLastError()); CUDA_TRY(cudaDeviceSynchronize());
    CUDA_TRY(cudaMemcpy(visibility_sum,d_vis,cells*2*sizeof(double),cudaMemcpyDeviceToHost));
    CUDA_TRY(cudaMemcpy(valid_count,d_count,cells*sizeof(uint64_t),cudaMemcpyDeviceToHost));
    rc = cudaSuccess;
cleanup:
    cudaFree(d_iq); cudaFree(d_valid); cudaFree(d_phasors); cudaFree(d_vis); cudaFree(d_count);
    return rc == cudaSuccess ? 0 : (int)rc;
#undef CUDA_TRY
}
