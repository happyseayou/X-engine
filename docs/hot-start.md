# X 节点热启动与停流

## 默认流程

Hub 沿用 managed v4 的 prepare、探测、bind_grid、stop。直接在 contract 中传入 `"integration_spectra":"8000"`。320 MS/s、4096 点 FFT 下单窗为 102.4 ms。各节点的首窗以统一绑定的 sample0 为准。X 不要求固定等待 64 秒，Hub 必须留出足够的探测、绑定与模型覆盖余量。

使用 verbs_raw 和 CUDA 映射内存时，正常排空后每个进程最多保留一套 GPU 计算资源、主机环形缓冲、CUDA 映射、网卡注册内存和接收队列。停止时撤销收包规则，复位队列并清理完成事件。保持页锁定会持续占用内存，结束一轮实验需要归还内存时由 Hub 显式释放。布局变更、进程退出也会释放。packet_mmap 不复用这些资源。

每次观测重建线程、积分与质量状态，重新验证合同、模型批准、授时、各路实收证据。复用时重置环形缓冲可读范围和所有权，重新绑定时间锚点。收到旧会话包时在乱序处理之前丢弃并计数。无效输入预热不计入科学积分。未绑定时停止会结束探测。绑定后仍需排空。故障资源不进入缓存。

## 可选的空闲预热

以下路径相对于 `/api/managed/v4`。只由当前 Hub 控制，写入使用独立 operation_id，未收到回执先查询 `GET operations/{id}`。预热和释放均要求无活动观测且控制权已对账。

- `GET capabilities` 的 `resources.prewarm` 表示后端支持预热。
- `POST resources/prepare` 提交 operation_id、contract、formats。使用正式 v4 结构，包含有效身份、时间锚点、板卡、输入、路由、接口、GPU 和积分参数。可在跨板授时证明就绪前省略 common_pps_commissioning。formats 为每板一项的数组，示例项为 `{"board_id":124,"payload_format":0}`，0、1、2 分别表示 IQ16、IQ8、IQ4。预热不安装收包规则，不能授权观测。正式 prepare 仍需要完整证据。
- `POST resources/check` 使用同样的 contract 和 formats，只计算布局并检查空闲资源，不分配、释放或启动接收。响应 `xengine.resources.check.v1` 返回 node_id、observation_id、layout_sha256 和 reusable。Hub 仅在所有节点返回本次身份且 reusable 为真时缩短共同起点的预留。实际复用以 prepare 回执为准。
- `GET resources/status` 的 resident、readers、layout_sha256 描述空闲缓存，运行中资源已被取走，另看 observation_active。
- `POST resources/release` 只需 operation_id。

板序、频块、采样率、节点分配、路由、输入映射、入口或格式变更会导致重新分配。仅改变积分谱数或观测身份可以复用。在线增益仍关闭，F 不能给出可靠的增益切换影响区间时，保持停流修改。

## 实机验收

同一管线连续启停两次，记录各节点 status 的 compute.preparation.reused、rings_ms、nic_ms、host_ms、gpu_ms、ready_ms、admitted_ms。ready_ms 和 admitted_ms 从启动开始计时，后者包含收包规则安装。另测从 Hub 请求到首个有效积分的总时间。核对前后观测身份、首窗起点、有效谱数、缺样和迟到计数。停止后检查 compute.shutdown、compute.stop_ms、compute.resources_parked 和空闲状态。再测布局变更、探测中停止、显式释放。CUDA 单测使用合成数据，不替代网卡实测。

```sh
cargo test --locked -p xengine-live --lib parked_gpu_rebinds_on_a_new_thread_without_carrying_sums -- --ignored
```

## 探测后选择共同起点

当各节点都声明 `resources.after_probe_v1`、Processor Agent 支持 `x-prewarm.v1` 时，Hub 可在 F 等待 PPS 的同时调用 `resources/prepare`。该步骤不安装收包规则。Hub 在正式 prepare 前重新按合同和格式查询 `resources/check`。

对于布局全部命中的不限时相对 PPS 观测，Hub 可在 `contract.science.grid_policy` 明确传入 `after_probe_v1`。此时 prepare 的 start_sample0 是首谱证明给出的下界。绑定前 X 只留探测证据，持续清空探测数据。Hub 核对每路连续谱、身份和各节点最新位置之后，在最远位置之后预留一秒并向上对齐到已证相位。X 只接受一次仍在未来的绑定，拒绝过期起点。实际首窗以 bind_grid 回执及运行状态中的 origin_sample0 为准。没有声明该策略时保留原先的预定起点和缓存行为。

验收时分开记录启动回执、每台节点取得本次有效积分和各自覆盖率窗口就绪的时间。10 秒统计窗口在后台滚动。首批有效数据不代表每条基线均已连续覆盖 10 秒。
