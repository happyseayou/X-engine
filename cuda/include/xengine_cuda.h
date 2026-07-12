#pragma once
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

int xengine_cuda_correlate(
    const int16_t *iq,
    const uint8_t *input_valid,
    const float *phasors,
    uint32_t spectra,
    uint32_t channels,
    uint32_t inputs,
    double *visibility_sum,
    uint64_t *valid_count,
    char *error,
    size_t error_capacity);

#ifdef __cplusplus
}
#endif

