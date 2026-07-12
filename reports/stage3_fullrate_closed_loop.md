# Stage 3：T510 Stage27j 双 Spark 满速闭环接力报告

日期：2026-07-12（Asia/Hong_Kong）

## 1. 版本与协议基线

- 本目录已初始化为本地 Git 仓库，Stage2 基线提交为 `0173db1`，annotated tag 为 `stage2`。
- Stage3 开发分支为 `stage3/full-rate-closed-loop`；只有完成双机 600 秒硬件验收后才允许合并 `main` 和创建 `stage3` tag。
- F-engine 包格式固定参考 `happyseayou/t510-fengine` commit `3db07526e04b60dfee00a07421dea8942e7268b1` 的 `rust/t510_time_rx`。
- X-engine 只接受 T510 v2 Stage27j SPEC：128B header、8192B IQ16 payload、16 blocks、每 block 256 channels、8 inputs、`pfb_taps=4`、AA100/PFB-active。

## 2. 已实现内容

- `xengine-protocol` 已删除临时 `X27JSPEC` wire contract，增加 16-word T510 header 编解码、严格 Stage27j 校验、真实 source/destination port、sample0 和 sequence 规则。
- 模拟器每台产生 4 board × 8 block × 30,000 spectra/s；满速热路径复用 caller packet buffer，不再逐包分配 `Vec`，并支持共同未来启动时刻和精确 spectrum budget。
- 新增 PACKET_MMAP transport：TPACKET_V3 RX、classic-BPF port filter、CBPF port fanout、`PACKET_IGNORE_OUTGOING`；TX 使用 TPACKET_V2 TX_RING、qdisc bypass 和批量 kick。
- 每个 rank 使用 8 个独立 block assembler，PACKET_MMAP 热路径不再争用全局 assembler mutex。8192B payload 使用 32,768-buffer 回收池。
- CUDA 使用进程级持久 device allocation 和 non-blocking stream；CPU staging buffer 通过 `cudaHostRegister` 固定并持久复用。增加独立 32-input/256-channel GPU soak 门禁。
- 增加严格 stream-contract freeze、per-board/block sequence continuity、PACKET_MMAP drop/freeze、queue high-water、GPU latency、HDF5 throughput metrics。
- worker failure guard 会把非正常 RX/GPU/writer 线程退出立即升级为 `MPI_Abort`，不会等到 StopObservation 才暴露。
- integration writer 以共同 stream epoch、顺序 integration ID 和 100ms deadline 协调两个 rank；未经共同 coordinator 批准的 partial integration 不进入 collective HDF5。
- 新增 Stage3 schema/config、build/install/tune/restore/start/ramp/validation 脚本。满速入口要求显式风险确认，只处理可识别的 X-engine XDP program，并精确恢复 NIC、iptables 和 governor。

## 3. 已完成验证

- `cargo test --workspace --no-fail-fast`：全部通过，包括协议 golden words、错误状态、序号 wrap、PACKET_MMAP geometry/filter、CUDA persistent context 和原有 MPI/HDF5/monitor tests。
- `cargo clippy --workspace --all-targets -- -D warnings`：通过。
- release 构建 `xengine`、`fengine-sim`、`xengine-monitor`、`xengine-control-cli`、`xengine-gpu-soak`：通过。
- 两个 Stage3 simulator dry-run 均为 `960000 packets/s`、`63.898 Gbps T510 UDP payload`、`64.404 Gbps wire`。
- 隔离 veth 上的真实内核 PACKET_TX_RING → TPACKET_V3 jumbo 往返测试通过；收到的 8362B frame 经严格 T510 parser 与原 payload 完全一致，kernel drop/freeze 为零。
- 本机完整 60 秒 CUDA soak：`506174.9 block-spectra/s`，超过每节点 1.2× 实时门槛 `288000 block-spectra/s`，无 CUDA error。
- Stage3 cluster、两个 node config 和两个 simulator config 已完成严格 YAML validation。

## 4. 尚未执行的硬件验收

以下动作会改变当前同时承载 SSH/NFS 的 100GbE 管理链路，本次实现过程中没有擅自执行，因此不能标记为通过：

- 没有在 spark-1/spark-2 打开 PACKET_MMAP RX/TX ring 进行物理发包。
- 没有执行 1%、10%、25%、50%、75%、100% 双机阶梯。
- 没有执行 600 秒、每 rank 576,000,000 packets 的满速验收。
- 没有生成并核验本轮 10 个完整 60 秒 HDF5 window。
- 没有创建 `stage3` tag，也没有合并回 `main`。

## 5. 维护窗口命令

先在两台节点构建并安装同一 commit 的 capability binary：

```bash
scripts/build_and_test_stage3.sh
scripts/install_stage3_capabilities.sh
ssh 192.168.99.121 \
  'cd /home/xieyangfan/X-engine && scripts/install_stage3_capabilities.sh'
```

确认带外恢复可用后执行：

```bash
export I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes
scripts/run_stage3_acceptance.sh
```

验收脚本要求两 rank accepted packet 数精确匹配 spectrum budget，并拒绝任何 parse、sequence、PACKET_MMAP、GPU 或 writer error。600 秒 gate 还要求至少 10 个 manifest 且不含 partial window。

## 6. 手动双终端 one-click

终端 1 只运行 monitor、双 rank X-engine 和 observation，并拥有节点调优/恢复生命周期：

```bash
export I_UNDERSTAND_FULL_RATE_MANAGEMENT_LINK_RISK=yes
scripts/start_xengine_oneclick_stage3.sh
```

终端 2 只运行 spark-1/spark-2 两个交叉 simulator，默认 `rate_scale=0.01`：

```bash
scripts/start_fengine_sim_oneclick_stage3.sh
```

满速手动运行时两个入口都必须使用 `--full-rate`，且终端 2 还要求风险确认环境变量。停止顺序为先终端 2、后终端 1；若顺序反了，X-engine 清理器会先停止仍在发送的 simulator，再恢复 NIC。
