# Stage 1 X-engine 完整流水线初版：AI 接力报告

日期：2026-07-12  
架构基线：`reports/docs/stage27j_distributed_xengine_architecture_v0_2.html`

## 1. 本轮结论

Stage 1 已从空仓库建立可编译的 Rust + CUDA C++ + eBPF 工程。代码覆盖临时协议、严格配置、AF_XDP multi-buffer RX/TX、XDP 端口重定向、跨板聚合、baseline-selective valid count、CUDA CMAC、长积分、频率平均、HDF5/manifest、gRPC 状态机、Prometheus 指标和 F-engine 模拟器。

本轮遵守“实现并自动测试，但不部署/不调试”的边界：没有在 `enp1s0f0np0` 挂载 XDP，没有启动跨机流量，没有修改 RSS/队列数，也没有做 64.4 Gbps 调优。

## 2. 已实现的工程边界

- `xengine-protocol`：显式 little-endian 128B 临时 header 编解码、8320B datagram 校验、block/port/chan0 一致性检查。
- `xengine-config`：node、observation、simulator 严格 YAML schema；未知字段拒绝；block、board、queue、UMEM、积分和频率平均约束。
- `xengine-xdp`：
  - 原生 AF_XDP socket/UMEM 注册、RX/TX/fill/completion ring mmap。
  - `XDP_USE_SG` 三段 jumbo descriptor RX/TX，descriptor chain 可跨 peek batch。
  - C/libbpf loader 以 `XDP_FLAGS_UPDATE_IF_NOEXIST` 加载程序，不覆盖已有 XDP；先清 XSKMAP 再 detach。
  - `xdp.frags` eBPF 仅重定向 owned block 的 UDP 4308..4323，其余 `XDP_PASS`。
- `xengine-core`：按 `(block,sample0)` 聚合、B-bit 等价 board slots、乱序/duplicate/late/timeout/ring-full 处理、CPU 黄金相关器和有界队列。
- `xengine-gpu` + `cuda/`：稳定 C ABI；IQ16 decode、可选 per-channel/input phasor、上三角 `X*conj(X)`、FP32 micro sum、FP64 输出、逐 baseline valid count。
- `xengine-output`：每 integration/instance 的 HDF5 临时文件、原子 rename、SHA-256 和 JSON manifest；保存 `vis_sum + valid_count + flags`、baseline 表和版本化 metadata。
- `xengine-control`：protobuf/tonic 的 `StartObservation`、`StopObservation(drain)`、`GetStatus`，冻结 observation 配置；Prometheus endpoint 和核心 counters/gauges。
- `xengine`：gRPC start 时创建 XDP loader/XSK、RX worker、共享 assembler、有界 GPU/writer pipeline；按 integration 边界分 GPU batch，跨 block 完成后写 HDF5；停止时 drain 已到达的数据。
- `fengine-sim`：AF_XDP TX workers、4 queue/CPU affinity、Ethernet/IPv4/UDP 原始帧、全局 16-block frame 编号、constant/counter/tone/random、预生成 payload、pacing 和故障注入。

## 3. 节点与样例配置

- `configs/spark-1.yaml`：`192.168.99.120`，blocks 0..7，ports 4308..4315。
- `configs/spark-2.yaml`：`192.168.99.121`，blocks 8..15，ports 4316..4323。
- `configs/sim-spark-1-to-spark-2.yaml`：模拟 board 0..3 的 blocks 8..15，目标 spark-2。
- `configs/sim-spark-2-to-spark-1.yaml`：模拟 board 0..3 的 blocks 0..7，目标 spark-1。
- 满速 dry-run 计算结果：每方向 `960000 packets/s`、约 `64.220 Gbps` Ethernet frame bytes；单实例默认 GPU tile 64.0 MiB，HDF5 chunk 约 25.8 MiB/integration。

## 4. 本轮实际验证

在 spark-1（Ubuntu 24.04 aarch64、CUDA 13.0、GB10）完成：

```text
scripts/build_and_test_stage1.sh
  eBPF clang target: PASS
  cargo fmt --check: PASS
  cargo test --workspace: 12 passed, 0 failed
  cargo clippy --workspace --all-targets -D warnings: PASS（最终修正后）
```

自动测试包含：协议 golden offsets、坏包/错 port、乱序/duplicate/late/timeout、baseline-selective 计数、AF_XDP 三段链、完整 jumbo wire frame、模拟器 frame 规律、gRPC 重复 start、HDF5 schema/checksum，以及真实 GB10 上的 CUDA 小矩阵结果。

本轮为编译安装了 spark-1 的 Rust stable 1.97 和 HDF5/libbpf/LLVM 开发依赖；spark-2 未安装、未修改。

## 5. 已知未验证项和 Stage 2 风险

1. AF_XDP RX/TX ring、libbpf attach、XSKMAP 注册代码已编译，但按照 Stage 1 边界没有实际运行。不能宣称 zero-copy、三段 jumbo 和 mlx5 满速已通过。
2. socket bind 会强制 `XDP_ZEROCOPY | XDP_USE_SG`；尚未通过 generic-netlink 读取 `NETDEV_A_DEV_XDP_ZC_MAX_SEGS`。Stage 2 第一次 attach 前必须补充/执行 capability probe，确认 mlx5 报告至少 3 segments。
3. 主口同时承载 SSH/NFS。运行非 dry-run `xengine` 会挂载 XDP；必须在有控制台恢复通道的协同窗口进行。
4. CUDA 已做小数据正确性测试，未测 32 inputs × 2048 channels × 30 kHz，也未做精度/overflow 和 GB10 性能预算。
5. runtime 当前默认 identity phase；CUDA API 已支持 phasor，但尚未加载真实 delay/phase table。真实模型必须等 F-engine/时钟接口冻结。
6. 完全没有任何 board 包到达的 spectrum 无法仅靠当前 packet-driven ring 推断；Stage 2 需结合全局 watermark/clock tick 补齐整谱缺失槽。
7. drain 会把已收到的 partial integration 写成带 flags/count 的 chunk；下游必须依据 valid count，而不能把 nominal sample0 end 理解为全数据齐备。

## 6. 下一轮建议顺序

1. 在不挂载程序的前提下运行两机 `--validate-config`、`--dry-run`，安装 spark-2 构建依赖。
2. 增加 generic-netlink XDP feature probe，并验证 mlx5 native zero-copy/SG max segments。
3. 协同维护窗口内先在主管理口以极低速 attach；确认 SSH/NFS 和所有非目标流量继续走 `XDP_PASS`，再逐级升到 1/10/32/64 Gbps。
4. 对 ring/fill starvation、RSS queue 分布、CPU affinity、CUDA batch latency、writer queue 水位做观测和调参。
5. 在真实 F-engine 进入前替换临时 protocol crate，并用 golden PCAP 做兼容测试。

## 7. F-engine 协同结论

Stage 1 不需要 F-engine 团队在线协同。进入真实接口替换前必须索取：128B header 字节表、golden PCAP、sample0/stride/跨板同步定义、seq/frame 规则、IQ 定标与饱和规则、board/input 映射、源/目标网络元组、PFB coefficient 和 group delay 版本。
