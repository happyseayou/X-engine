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

void *xengine_cuda_create(
    uint32_t max_spectra,
    uint32_t channels,
    uint32_t inputs,
    char *error,
    size_t error_capacity);

int xengine_cuda_correlate_persistent(
    void *context,
    const int16_t *iq,
    const uint8_t *input_valid,
    const float *phasors,
    uint32_t spectra,
    uint32_t packed_board_major,
    double *visibility_sum,
    uint64_t *valid_count,
    char *error,
    size_t error_capacity);

void xengine_cuda_destroy(void *context);

int xengine_cuda_host_register(void *pointer, size_t bytes, char *error, size_t error_capacity);
void xengine_cuda_host_unregister(void *pointer);

#ifdef __cplusplus
}
#endif
