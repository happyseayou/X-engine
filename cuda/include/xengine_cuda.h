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

typedef struct {
    const uint8_t *base;
    // Logical spectrum indices and byte stride. Format 0/1/2 = IQ16/8/4.
    uint64_t first, slots, slot_bytes, payload_offset, payload_format, dma_cell_bytes;
} xengine_spec_ring;
typedef struct { uint32_t board, lane; } xengine_ring_input;
// Rings and validity are in [owned frequency block, board] order. A batch
// has consecutive spectrum slots unless frame_slots supplies [spectrum, route]
// logical spectrum indices modulo ring capacity (UINT32_MAX means missing/invalid). All referenced
// payloads remain leased until this synchronous call returns.
int xengine_cuda_correlate_node_rings(void *context, const xengine_spec_ring *rings,
    const uint8_t *valid, uint32_t boards, const xengine_ring_input *inputs,
    uint32_t spectra, uint32_t staged, uint32_t accumulate,
    const uint32_t *frame_slots, char *error, size_t capacity);
int xengine_cuda_node_products(void *context, const int64_t **sum, const uint64_t **count, char *error, size_t capacity);
// Segments are [frame offset, frame count] pairs partitioning this batch.
// Only segment zero may continue a prior accumulator. All later segments
// have independent output slots. UINT32_MAX selects the last slot on readback.
int xengine_cuda_correlate_windows(void *context, const xengine_spec_ring *rings,
    const uint8_t *valid, uint32_t boards, const xengine_ring_input *inputs,
    uint32_t spectra, uint32_t staged, uint32_t accumulate,
    const uint32_t *frame_slots, const uint32_t *segments, uint32_t segment_count,
    char *error, size_t capacity);
int xengine_cuda_window_products(void *context, uint32_t index,
    const int64_t **sum, const uint64_t **count, char *error, size_t capacity);
int xengine_cuda_memory_capabilities(int device, uint32_t *flags, char *error, size_t capacity);
int xengine_cuda_host_map(void *pointer, size_t bytes, void **device, char *error, size_t capacity);
int xengine_cuda_correlate_rings(void *context, const xengine_spec_ring *rings,
    uint32_t spectra, double *sum, uint64_t *count, char *error, size_t capacity);
void xengine_cuda_destroy(void *context);
int xengine_cuda_correlate_i64(void *context, const int16_t *iq, const uint8_t *valid,
    uint32_t spectra, int64_t *sum, uint64_t *count, char *error, size_t capacity);

int xengine_cuda_host_register(void *pointer, size_t bytes, char *error, size_t error_capacity);
void xengine_cuda_host_unregister(void *pointer);

int xengine_cuda_device_identity(int device, char *name, size_t name_capacity, char *pci, size_t pci_capacity, uint8_t *uuid, char *error, size_t error_capacity);

int xengine_cuda_memory_info(
    int device,
    size_t *free_bytes,
    size_t *total_bytes,
    char *error,
    size_t error_capacity);

#ifdef __cplusplus
}
#endif
