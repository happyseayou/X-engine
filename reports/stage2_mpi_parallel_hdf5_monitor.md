# Stage 2：MPI 启动、Parallel-HDF5 与实时 Web 监控接力文档

日期：2026-07-12（Asia/Hong_Kong）

## 1. 本轮结论

Stage 2 初版代码已实现并通过硬件无关测试、单机双 rank MPI-IO 测试和 spark-1/spark-2 双机共享 NFS MPI-IO 小矩阵测试。没有挂载 XDP、没有运行 F-engine 模拟流、没有进行 64.4 Gbps 或 NFS 性能测试。

MPI job 固定为两个 X-engine rank：rank 0 为 spark-1、blocks 0..7；rank 1 为 spark-2、blocks 8..15。monitor 是独立进程，不加入 `MPI_COMM_WORLD`。

## 2. 已实现内容

### 2.1 MPI 编排与控制

- 新增 `crates/xengine-mpi`，通过稳定 C ABI 使用 OpenMPI 和 Parallel-HDF5。
- `MPI_Init_thread` 请求 `MPI_THREAD_MULTIPLE`，低于 `MPI_THREAD_SERIALIZED` 时拒绝启动。
- 从 `MPI_COMM_WORLD` 复制 control communicator 和 I/O communicator。
- 所有 MPI/HDF5 C ABI 调用经过进程内串行门，兼容返回 `MPI_THREAD_SERIALIZED` 的实现；数据写入在现有 GPU/writer 线程执行，控制 collective 由控制路径执行。
- rank 0 独占 X-engine 控制 gRPC。`StartObservation` 和 `StopObservation` 先通过 control communicator 广播 protobuf，再由两个 rank 执行并用 `MPI_Allreduce` 汇总 ready/result。
- 启动时严格校验 world size、rank 映射、主机短名/FQDN、block ownership、节点 output directory 和共享目录可写性。
- metrics、telemetry 或 control server 意外退出时调用 `MPI_Abort`；正常 Ctrl-C 会广播 shutdown、drain 本地处理并 finalize MPI。
- 集群配置为 `configs/cluster-stage2.yaml`。

### 2.2 Parallel-HDF5

- 使用 `H5Pset_fapl_mpio` 创建共享文件，使用 `H5Pset_dxpl_mpio(...H5FD_MPIO_COLLECTIVE)` 写数据。
- 每个 rank 选择连续 8-block hyperslab；两个 rank 按相同顺序创建和写入所有 dataset。
- 文件名为 `observation-<id>-window-<n>.h5.tmp`；collective close 和 barrier 后由 rank 0 rename，并原子发布 manifest。
- 每个文件固定覆盖 1,800,000 spectra。启动观测前要求 `integration_frames` 整除 1,800,000。
- 全局 schema：
  - `/visibility/sum`：`[ntime,16,nchan,ncorr,2]`，FP64。
  - `/quality/valid_count`、`/quality/flags`：`[ntime,16,nchan,ncorr]`。
  - `/time/integration_id`、`sample0_start`、`sample0_end`、`integration_present`。
  - `/metadata/baseline_pairs`、`/metadata/json`。
- dataset 为 contiguous、无压缩。未写 time slot 的 `integration_present=0`；flags fill value 为 1，count/sum fill value为 0。
- 不从 NFS 重读大文件计算整体哈希。每个 rank 对写入内存中的 `sum + count + flags` 计算 SHA-256，rank 0 gather 后写 manifest。
- manifest 记录实际 collective mode、no-collective cause 和 partial 标志。

### 2.3 10 Hz telemetry

- 新增 `proto/xengine_telemetry.proto` 和每个 rank 的 `TelemetryService`：
  - `SubscribeTelemetry` server streaming。
  - `UpdateSelection`，最多 8 条 baseline。
  - `GetTelemetryConfig`。
- GPU batch 同时在 integration 边界、256-frame batch 边界和 3,000-spectrum telemetry 边界切分。
- 每个 rank 每 100 ms 生成本地 2048 channel 快照：32 路 diagonal auto-power、最多 8 条 baseline 的 real/imag mean、valid_count 和 flags。
- 无 valid count 的值为 NaN 并置 flag。
- `tokio::watch` 实现 latest-only 发布；科学 RX/GPU/MPI-IO 不等待 monitor。
- Prometheus 新增 telemetry overwrite、MPI collective latency/mode 和 HDF5 window slot 指标。

### 2.4 独立 Web monitor

- 新增 `apps/xengine-monitor`，默认 `0.0.0.0:8080`，无账号/TLS，仅限可信内网。
- 同时订阅两个 rank；连接失败使用 200 ms 到 10 s 的指数退避。
- 按 telemetry window ID 合并 blocks 0..15；300 ms 缺 rank 时使用 NaN 补齐并告警，不等待迟到 rank。
- 保留 600 个切片，即 10 Hz 下最近 60 秒。
- 4096 channel 按 valid_count 加权降采样为 1024 bins。
- REST：`/api/status`、`/api/config`、`/api/snapshot`。
- WebSocket：`/ws`；浏览器发送 input/baseline 选择，服务端只返回所选曲线和瀑布历史。
- 前端静态资源嵌入 Rust binary，无 Node 运行依赖；Canvas 显示频谱、瀑布流、baseline 振幅和相位，并显示 rank/RX/GPU/MPI/HDF5 状态 JSON。

### 2.5 脚本与配置

- `scripts/bootstrap_ubuntu24_aarch64.sh`：增加 OpenMPI、Parallel-HDF5 和 hdf5-tools，并检查 `Parallel HDF5: yes`。
- `scripts/run_xengine_mpi_stage2.sh`：两机各一个 rank，MPI TCP 使用 `enp1s0f0np0`。
- `scripts/run_xengine_monitor_stage2.sh`：独立启动 monitor。
- `scripts/run_mpi_selftest_two_nodes.sh`：两机共享 NFS 小矩阵测试。
- `scripts/build_and_test_stage2.sh`：eBPF 构建、format、workspace tests、clippy、完整/partial MPI-HDF5 测试。
- `apps/xengine-control-cli`：无需额外安装 grpcurl，即可手动执行 Start/Stop/Status。
- `scripts/start_stage2_oneclick.sh`：spark-1 单命令启动 monitor、MPI X-engine、自动 observation 和低速双向 simulator，Ctrl-C 自动 drain/cleanup。
- `scripts/start_xengine_oneclick.sh`：只启动 monitor、MPI X-engine 和 observation。
- `scripts/start_fengine_sim_oneclick.sh`：独立启动双向 simulator，默认 `rate_scale=0.01`，TX queue 使用 4..7。
- `scripts/install_stage2_capabilities.sh`：将 X-engine/F-engine binary 复制到本地 ext4 并设置 BPF/XDP/AF_XDP capability，避免 NFS `security.capability` xattr 限制。
- spark-1/spark-2 节点配置的 output directory 已改为 `/home/xieyangfan/xengine-data`，telemetry 默认监听 `:50052`。

## 3. 安装环境

已在 spark-1 和 spark-2 安装并核验：

- OpenMPI 4.1.6。
- HDF5 1.10.10。
- `h5pcc -showconfig`：`Parallel HDF5: yes`。
- `libopenmpi-dev`、`libhdf5-openmpi-dev`、`openmpi-bin`。
- spark-1 额外安装 `hdf5-tools` 用于 schema 检查。

两机的 `/home` 为同一 NFS，当前共享输出目录是 `/home/xieyangfan/xengine-data`。

## 4. 实际测试结果

### 4.1 全 workspace

执行 `scripts/build_and_test_stage2.sh` 成功：

- eBPF object 编译成功。
- `cargo fmt --all --check` 成功。
- 16 个 Rust/CUDA 单元测试成功，包括协议、assembler、相关器、CUDA、AF_XDP multi-buffer、HDF5、gRPC 状态机、telemetry latest-only/selection、monitor 加权降采样和 baseline 顺序。
- `cargo clippy --workspace --all-targets -- -D warnings` 成功。
- 单机 `mpirun -np 2` 完整窗口小矩阵测试成功。
- 单机 `mpirun -np 2 --partial` 成功，`integration_present=[1,1,0]`。
- release 构建 `xengine`、`xengine-monitor`、`xengine-mpi-selftest` 成功。

### 4.2 两机 MPI/Parallel-HDF5

执行：

```bash
scripts/run_mpi_selftest_two_nodes.sh \
  /home/xieyangfan/xengine-data/stage2-selftest-final
```

成功。输出文件：

`/home/xieyangfan/xengine-data/stage2-selftest-final/mpi-selftest/observation-mpi-selftest-window-000000.h5`

实际 schema 为 `[2,16,4,3,2]`。检查值：

- rank 0 / block 0 / time 0,1 的 real 为 0、1。
- rank 1 / block 8 / time 0,1 的 real 为 1000、1001。
- `integration_present=[1,1]`。
- manifest 含两个不同的 rank hyperslab SHA-256。
- `actual_collective_mode=4`，对应 contiguous collective I/O。
- `no_collective_cause=0`。

### 4.3 Web monitor

独立启动 monitor，在两个 telemetry rank 均未运行的状态下验证：

- `/api/status` 返回两个 rank disconnected 和空历史。
- `/api/config` 返回 10 Hz、60 秒、1024 bins、32 inputs、最多 8 baselines。
- `/api/snapshot` 返回 `no-data`。
- 静态页面正常返回。
- `/ws` 完成 HTTP 101 WebSocket upgrade。
- 后台按指数退避重连，Web 服务保持可用。

### 4.4 一键脚本权限诊断

首次运行一键脚本时，MPI/XDP 在 observation 启动阶段因普通进程权限不足退出，日志为 `bpf_object__load: Operation not permitted`；两个 simulator 同时报告 `socket(AF_XDP): Operation not permitted`。这不是 observation 持续时间结束。随后已在两台节点把 data-plane binary 复制到本地 `/usr/local/lib/xengine-stage2` 并设置 `cap_bpf,cap_net_admin,cap_net_raw,cap_perfmon`，一键脚本会优先自动选择这些本地 capability binary。尚未在本轮重新挂载 XDP 验证满流程运行。

第二次尝试已通过 BPF load，但当前 mlx5 网口在 `zero-copy + XDP_USE_SG` bind 阶段返回 `Operation not supported`。一键脚本新增 `--xdp-copy`，会在共享 `run/stage2/` 生成 copy-mode node/cluster 配置，仅用于低速功能验证；生产默认配置仍保持 zero-copy。

copy-mode X-engine 启动后，simulator 初始配置又与 X-engine 共用了本机 queue 0..3，导致 `Device or resource busy`。simulator TX queue 已改为 4..7，避免与 X-engine RX queue 冲突。

当前节点由旧配置设置为 4 个 combined queues，因而 TX queue 4..7 bind 返回 `Invalid argument`。网卡配置脚本已改为默认 8 个 combined queues；必须停止当前 AF_XDP job、在两台节点应用该配置后再启动 X-engine 和 simulator。

在 8 queue 配置下，simulator 已证实产生物理网卡 TX/RX 字节，但 X-engine accepted packet 仍为 0。原因是 RSS 表分发到 0..7，而 XSKMAP 仅拥有 RX 0..3；配置脚本现额外执行 `ethtool -X <iface> equal 4`，把入站流固定到 RX 0..3，并保留 4..7 供 TX simulator 使用。

独立 X-engine 启动脚本首次使用 capability binary 时遗漏了 `export XENGINE_BIN`，使子脚本/`mpirun` 回退为 NFS 上无 capability 的 binary，并在日志中给出 `could not find environment variable "XENGINE_BIN"`。已修复为在启动脚本和 MPI wrapper 中显式 export。

### 4.5 两机低速 AF_XDP + monitor 实测（后续接力记录）

在 spark-1 运行 `scripts/start_xengine_oneclick.sh`，在另一终端运行
`scripts/start_fengine_sim_oneclick.sh --rate-scale 0.01`，已完成以下实测：

- 双向 simulator 持续运行，使用 TX queue 4..7；X-engine RX 使用 0..3。
- `tcpdump` 证实 wire packet 为 8362 B Ethernet/IPv4/UDP，目标端口位于 4308..4323，Stage 1 header 和 payload 长度正确。
- 两个 rank 的 Prometheus `:9100/metrics` 均出现 `xengine_packets_accepted_total` 非零以及 `xengine_gpu_batches_total=8`，无 invalid packet、无 GPU error。
- rank telemetry `:50052` 被 monitor 成功订阅；`/api/status` 显示两个 rank `connected=true`；`/api/snapshot` 返回 1024 个 spectrum bin，其中已有有效的有限值，故 Canvas 不再是空白页。

本机 mlx5 的 driver XDP multi-buffer 路径不适合当前 copy-mode：其程序看见的 packet head 异常，无法可靠解析完整头。为本阶段低速功能验证，`start_xengine_oneclick.sh` 在 `mode=copy` 时自动选择 `XENGINE_XDP_ATTACH_MODE=skb`（Generic XDP/SKB + AF_XDP copy）；`--xdp-zero-copy` 仍选择 native driver XDP。loader 保持 `UPDATE_IF_NOEXIST`，不会覆盖非本作业 XDP。

AF_XDP RX 补充了 `XDP_USE_NEED_WAKEUP` 的 fill-ring `poll()` 唤醒。另增加 XDP 分类计数和最近 XSKMAP miss queue 的 BPF map，便于在 `bpftool map dump` 中诊断 port/filter 与 queue 绑定问题。内核文档要求 XSKMAP 的目标 socket 与 ingress queue 一致；本机实测 miss queue 为 0..3，符合 RSS 配置。

为使限速 simulator 也能看见图形，telemetry 在未积满 3,000 spectra 时会按最多 10 Hz 发布当前部分窗口，`valid_count/NaN` 明确表示尚未积满的 channel；满窗口语义和科学 HDF5 积分不变。

## 5. 未运行项与已知风险

以下项目本轮没有运行，不能视为通过：

- 已以 `mpirun` 启动两 rank 的低速 X-engine data plane，但尚未验证生产 native/zero-copy XDP。
- 已挂载 Generic XDP、创建 AF_XDP copy-mode sockets 并运行双向低速 simulator；未运行满速 simulator。
- 已验证部分 telemetry snapshot 从 CUDA 到双 rank Web 合并；未验证完整 3,000-spectrum window 的数值与稳定 10 Hz 抖动。
- 未验证真实 60 秒约 3.1 GiB 文件在 NFS 上的吞吐、延迟或 metadata 行为。
- 未进行浏览器人工视觉验收或保存截图；只验证了 HTTP/REST/WebSocket 和 Canvas 页面资源。
- telemetry 中 packet rate、GPU batch latency 和 HDF5 throughput 的字段已提供，但部分采样值目前仍为 0；需在真实数据面接入计时器和速率采样。
- MPI 调用使用进程内串行门满足 `MPI_THREAD_SERIALIZED`，但尚未重构成拥有全部 MPI/HDF5 调用的独立 worker thread。
- 当前每个 rank 按本地 integration 完成时进入 HDF5 collective。真实流量下若两 rank 的数据进度长期不一致，可能在 collective 处等待；下一轮应加入按 integration ID 的 MPI writer 调度/缺 chunk deadline，统一决定写实数据或零填充。
- RX/processor 工作线程的异步错误目前主要在 stop/join 时上报；尚缺持续 watchdog 把任意工作线程故障立即升级为 `MPI_Abort`。
- 已完成两机低速 data-plane 与非空 monitor snapshot，但不应把这视为持续满速通过：当前 CUDA/CPU pipeline 在约 8 个 batch 后会积压 assembler-to-GPU 队列，RX worker 退出不会立即把 observation 转为 Faulted；这也是 `StopObservation(drain)` 可能等待的原因。下一轮必须加入 worker watchdog、队列耗尽时的全 job Faulted/`MPI_Abort`，并测量/优化 CUDA batch 吞吐后再提高 simulator rate。
- 当前 `/api/snapshot` 已有有效 spectrum bin，但低速 `rate_scale=0.01` 下历史尚未连续滚动 600 个切片；需在修复上述队列故障后复测 10 Hz 瀑布流连续性。
- NFS 只适合功能验证。满速验收前必须评估 Lustre/BeeGFS/NVMe staging 或降低写出数据量。

## 6. 标准命令

静态验证（不初始化 MPI、不挂载 XDP）：

```bash
target/release/xengine \
  --cluster-config configs/cluster-stage2.yaml \
  --validate-config

target/release/xengine-monitor \
  --config configs/cluster-stage2.yaml \
  --validate-config
```

MPI-IO 功能测试：

```bash
scripts/run_mpi_selftest_two_nodes.sh
```

未来协同窗口内启动科学进程：

```bash
sudo -v
scripts/run_xengine_mpi_stage2.sh
```

独立启动 monitor：

```bash
scripts/run_xengine_monitor_stage2.sh
# 浏览器访问 http://192.168.99.120:8080/
```

注意：最后两个命令本轮没有执行。`run_xengine_mpi_stage2.sh` 会进入真实 XDP/AF_XDP 路径，必须在管理网口协同窗口执行。

## 7. 下一轮建议顺序

1. 先实现 MPI writer coordinator：rank 间交换下一 integration ID/ready/timeout 状态，保证所有 rank 的 HDF5 collective 顺序完全一致，并对缺 rank chunk 写零 count + flag。
2. 增加工作线程 watchdog；任一 RX/GPU/writer 线程失败立即标记 Faulted 并停止整个 MPI job。
3. 在不挂 XDP 的 synthetic telemetry source 下做 10 Hz 数值端到端和浏览器截图验收。
4. 预约管理网协同窗口，确认串口/带外恢复和 SSH/NFS 旁路。
5. 先低速挂载 XDP，确认非目标流量 `XDP_PASS`、SSH/NFS 正常。
6. 同时启动两机 F-engine simulator、X-engine 和 monitor，检查 partial 60 秒文件关闭。
7. 在进入满速前完成存储吞吐预算和并行文件系统方案。

## 8. 是否需要 F-engine / 基础设施协同

- 当前代码、MPI-IO self-test 和 monitor 无数据状态验证：不需要真实 F-engine 团队协同。
- 下一次真实低速 AF_XDP + simulator 联调：需要基础设施协同，因为 `enp1s0f0np0` 同时承载 SSH/NFS；必须有带外恢复通道。
- 真实 F-engine 对接前仍需要 header golden packet/PCAP、sample0/stride、跨板同步、IQ 缩放、board/input 映射以及 PFB/group-delay 版本。
