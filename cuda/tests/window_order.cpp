// Bounded window-order/count regression. Synthetic zero IQ; no CPU correlator.
// Link with --wrap=cudaMemcpy,--wrap=cudaMemcpyAsync to inject delayed uploads.
#include "xengine_cuda.h"
#include <cuda_runtime.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

static unsigned upload = 0, delay_upload = 0, injected = 0;
static void *staging = nullptr;
static bool ordered_copy = false;
static void check(cudaError_t rc) {
    if (rc != cudaSuccess) throw std::runtime_error(cudaGetErrorString(rc));
}
extern "C" cudaError_t __real_cudaMemcpy(void *, const void *, size_t, cudaMemcpyKind);
extern "C" cudaError_t __real_cudaMemcpyAsync(void *, const void *, size_t, cudaMemcpyKind, cudaStream_t);
static bool descriptor(size_t n, cudaMemcpyKind k) {
    return k == cudaMemcpyHostToDevice && (n == 8 || n == 16);
}
static void CUDART_CB delay(void *) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
}
extern "C" cudaError_t __wrap_cudaMemcpy(void *dst, const void *src, size_t n, cudaMemcpyKind k) {
    if (descriptor(n, k) && ++upload == delay_upload) {
        // A permitted pageable H2D outcome: staged on host, DMA still pending.
        check(cudaStreamSynchronize(nullptr));
        if (!staging) check(cudaMallocHost(&staging, 32));
        std::memcpy(staging, src, n);
        check(cudaLaunchHostFunc(nullptr, delay, nullptr));
        ++injected;
        return __real_cudaMemcpyAsync(dst, staging, n, k, nullptr);
    }
    return __real_cudaMemcpy(dst, src, n, k);
}
extern "C" cudaError_t __wrap_cudaMemcpyAsync(void *dst, const void *src, size_t n,
                                             cudaMemcpyKind k, cudaStream_t stream) {
    if (descriptor(n, k) && ++upload == delay_upload) {
        // The repaired upload is delayed on its actual stream. Kernels must
        // wait through stream order, without a device-wide barrier.
        unsigned flags = 0;
        check(cudaStreamGetFlags(stream, &flags));
        ordered_copy = stream && (flags & cudaStreamNonBlocking);
        check(cudaLaunchHostFunc(stream, delay, nullptr));
        ++injected;
    }
    return __real_cudaMemcpyAsync(dst, src, n, k, stream);
}

struct Rings {
    std::vector<void *> host;
    std::vector<xengine_spec_ring> views;
    explicit Rings(unsigned blocks) {
        constexpr size_t bytes = size_t(4096) * 8192;
        for (unsigned i = 0; i < blocks * 2; ++i) {
            void *h = nullptr, *d = nullptr;
            check(cudaHostAlloc(&h, bytes, cudaHostAllocMapped));
            std::memset(h, 0, bytes);
            check(cudaHostGetDevicePointer(&d, h, 0));
            host.push_back(h);
            views.push_back({static_cast<const uint8_t *>(d), 0, 4096, 8192, 0, 0});
        }
    }
    ~Rings() { for (void *p : host) cudaFreeHost(p); }
};
struct GPU {
    void *ctx;
    explicit GPU(unsigned channels) {
        char e[512] = {};
        ctx = xengine_cuda_create(4096, channels, 16, e, sizeof(e));
        if (!ctx) throw std::runtime_error(e);
    }
    ~GPU() { xengine_cuda_destroy(ctx); }
};
static std::array<xengine_ring_input,16> mapping() {
    std::array<xengine_ring_input,16> result{};
    for (unsigned i = 0; i < 16; ++i) result[i] = {i / 8, i % 8};
    return result;
}
static bool regression(const char *label, bool staged, bool gather, bool missing, unsigned delayed) {
    upload = injected = 0; delay_upload = delayed; ordered_copy = false;
    Rings rings(1);
    if (staged)
        for (unsigned i = 0; i < rings.views.size(); ++i)
            rings.views[i].base = static_cast<const uint8_t *>(rings.host[i]);
    GPU gpu(256);
    auto inputs = mapping();
    uint64_t have = 0, target = 278, windows = 0;
    std::array<uint64_t,3> counts{};
    bool matched = true;
    for (unsigned batch = 0; batch < 160 && matched; ++batch) {
        const uint8_t valid[] = {uint8_t(!missing || batch % 7 != 3), uint8_t(!missing || batch % 5 != 2)};
        std::vector<uint32_t> slots(4096 * 2);
        for (unsigned t = 0; t < 4096; ++t)
            for (unsigned b = 0; b < 2; ++b)
                slots[t * 2 + b] = !valid[b] || (missing && (t + b * 11 + batch) % 17 == 0) ? UINT32_MAX : t;
        struct Segment { std::array<uint64_t,3> counts; bool closed; };
        std::vector<Segment> plan;
        std::vector<uint32_t> desc;
        const bool accumulate = have != 0;
        unsigned offset = 0;
        while (offset < 4096) {
            unsigned take = std::min<uint64_t>(4096 - offset, target - have);
            desc.insert(desc.end(), {offset, take});
            for (unsigned t = offset; t < offset + take; ++t) {
                bool a = valid[0] && (!gather || slots[t * 2] != UINT32_MAX);
                bool b = valid[1] && (!gather || slots[t * 2 + 1] != UINT32_MAX);
                counts[0] += a; counts[1] += a && b; counts[2] += b;
            }
            offset += take; have += take;
            bool closed = have == target;
            plan.push_back({counts, closed});
            if (closed) { have = 0; target = 16000; counts = {}; }
        }
        char e[512] = {};
        if (xengine_cuda_correlate_windows(gpu.ctx, rings.views.data(), valid, 2, inputs.data(),
                4096, staged, accumulate, gather ? slots.data() : nullptr, desc.data(),
                plan.size(), e, sizeof(e))) throw std::runtime_error(e);
        for (unsigned segment = 0; segment < plan.size() && matched; ++segment) {
            if (!plan[segment].closed) continue;
            const int64_t *sum; const uint64_t *count;
            if (xengine_cuda_window_products(gpu.ctx, segment, &sum, &count, e, sizeof(e)))
                throw std::runtime_error(e);
            ++windows;
            for (unsigned ch = 0; ch < 256 && matched; ++ch) {
                unsigned pair = 0;
                for (unsigned a = 0; a < 16 && matched; ++a)
                    for (unsigned b = a; b < 16 && matched; ++b, ++pair) {
                        const size_t cell = size_t(ch) * 136 + pair;
                        const auto expected = plan[segment].counts[a / 8 + b / 8];
                        if (count[cell] != expected || sum[cell * 2] || sum[cell * 2 + 1]) {
                            std::printf("{\"case\":\"%s\",\"launch\":%u,\"window\":%llu,\"cell\":%zu,"
                                "\"expected\":%llu,\"actual\":%llu,\"result\":\"COUNT_MISMATCH\"}\n",
                                label, batch + 1, (unsigned long long)windows, cell,
                                (unsigned long long)expected, (unsigned long long)count[cell]);
                            matched = false;
                        }
                    }
            }
        }
    }
    // Also retire any deliberately delayed default-stream work in the old
    // negative control before destroying its context/staging memory.
    check(cudaDeviceSynchronize());
    if (delayed && injected != 1) throw std::runtime_error("delay injection was not exercised exactly once");
    if (matched && delayed && !ordered_copy) throw std::runtime_error("passing delay case did not exercise the nonblocking upload stream");
    std::printf("{\"case\":\"%s\",\"result\":\"%s\",\"checked_windows\":%llu,"
        "\"injected\":%u,\"ordered_upload\":%s,\"cpu_iq_correlation\":false}\n",
        label, matched ? "MATCH" : "COUNT_MISMATCH", (unsigned long long)windows,
        injected, ordered_copy ? "true" : "false");
    return matched;
}

static void benchmark() {
    // Production dimensions and batch/window sizes; no NIC or CPU correlator.
    delay_upload = 0;
    Rings rings(8);
    GPU gpu(2048);
    auto inputs = mapping();
    uint8_t valid[16]; std::memset(valid, 1, sizeof(valid));
    uint64_t have = 0;
    const auto started = std::chrono::steady_clock::now();
    constexpr unsigned batches = 1000;
    unsigned windows = 0;
    for (unsigned batch = 0; batch < batches; ++batch) {
        const bool accumulate = have != 0;
        std::vector<uint32_t> desc;
        std::vector<bool> closed;
        unsigned offset = 0;
        while (offset < 4096) {
            auto take = unsigned(std::min<uint64_t>(4096 - offset, 16000 - have));
            desc.insert(desc.end(), {offset, take});
            offset += take; have += take;
            closed.push_back(have == 16000);
            if (have == 16000) have = 0;
        }
        char e[512] = {};
        if (xengine_cuda_correlate_windows(gpu.ctx, rings.views.data(), valid, 2, inputs.data(),
                4096, 0, accumulate, nullptr, desc.data(), closed.size(), e, sizeof(e)))
            throw std::runtime_error(e);
        for (unsigned segment = 0; segment < closed.size(); ++segment) if (closed[segment]) {
            const int64_t *sum; const uint64_t *count;
            if (xengine_cuda_window_products(gpu.ctx, segment, &sum, &count, e, sizeof(e)))
                throw std::runtime_error(e);
            for (size_t i = 0; i < 2048 * 136; ++i)
                if (count[i] != 16000) throw std::runtime_error("benchmark count mismatch");
            ++windows;
        }
    }
    const double seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
    std::printf("{\"scope\":\"GPU_window_upload_carry_kernel_readback_count_check\","
        "\"inputs\":16,\"channels\":2048,\"batch_spectra\":4096,\"integration_spectra\":16000,"
        "\"batches\":%u,\"checked_windows\":%u,\"seconds\":%.9f,\"realtime_multiple\":%.6f,"
        "\"cpu_iq_correlation\":false,\"network_qualified\":false}\n",
        batches, windows, seconds, double(batches) * 4096 / seconds / 78125);
}
int main(int argc, char **argv) {
    try {
        if (argc == 2 && std::string(argv[1]) == "--benchmark") { benchmark(); return 0; }
        const bool old = argc == 2 && std::string(argv[1]) == "--expect-defect";
        bool ok = true;
        ok &= regression("mapped", false, false, false, 0);
        ok &= regression("mapped_gather_missing", false, true, true, 0);
        ok &= regression("staged_gather_missing", true, true, true, 0);
        ok &= regression("early_upload_delay", false, false, false, 2) == !old;
        ok &= regression("incident_278_3818_delay", false, false, false, 126) == !old;
        ok &= regression("staged_gather_upload_delay", true, true, true, 126) == !old;
        if (staging) check(cudaFreeHost(staging));
        return ok ? 0 : 1;
    } catch (const std::exception &e) {
        std::fprintf(stderr, "FAIL: %s\n", e.what());
        return 1;
    }
}
