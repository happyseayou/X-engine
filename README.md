# 八路 GPU X-engine

current 接收单块 T510 的 SPEC v4，计算全部 4096 bin、8 路自相关和 28 对复互相关。
运行组件部署到 SPARK 的 `/opt/xengine/current`；面板为 <http://192.168.100.162:8080/>。
F-engine 源码和固件作为只读接口依据，运行期通过 Board Agent 配置。

- 数学定义：保存上三角 `Vij = mean(Xi * conj(Xj))`，含对角线共 36 项。
- 默认显示 CH1 相对 CH0，即 `arg(V10)`。CH1 加 +90°，面板增加约 +90°；文件中的 V01 减少约 90°。
- 粗、细延迟及固定相位由 F-engine 处理；GPU 不再旋转相位。
- 使用原始 320 MHz `sample0` 时基和实际谱帧网格形成 100 ms 桶，1 s 产品按整数和及有效计数合并。
- 16 个 TPACKET_V3 worker 按 SPEC 端口分流；不加载 XDP。任何一个块无效时保守排除整幅谱，记录无效数；16 块不得跨模型拼接。

## 构建、部署和资格

在 SPARK 的源码目录执行（需要 Rust、CUDA 13、HDF5、OpenMPI、protobuf 编译器）：

```bash
scripts/build_current.sh
scripts/install_current.sh build/current
/opt/xengine/current/scripts/launch_current_qualification.sh
```

构建先运行协议、整数和文件测试，再检查所有 bin/36 项 CPU–GPU 逐值一致及至少 1.2 倍实时吞吐。
部署校验 SHA256 后受控停止 `t510-time-rx.service`，启动 `xengine.service` 与独立的 `xengine-monitor.service`。
配置在 `configs/current.yaml`；内部 gRPC、遥测、后端 API、metrics 均只监听本机。
部署/运行失败保留证据、停止新数据通路，不自动启动旧接收机。

资格是完整的失败即停队列：320 模式 60 s、八路 +90°/归零、CH1 六种阶跃三轮，
160 模式重复，恢复 320 模式 900 s，独立 SHA/HDF5/整数合并复读，最后恢复实时面板。
队列确认健康启动后交还控制，不重复提交；终态和各步骤见 `/var/lib/xengine/qualification/active.json`。
实验在 `/var/lib/xengine/measurements/experiment-*`，历史数据不自动删除。
独立复读：`/opt/xengine/current/bin/xengine --current-review 实验目录`。

## 人工复现

八根线分别连接 DAC0→ADC0 至 DAC7→ADC7。资格队列通过后再操作：

1. 打开面板，确认八路 / 28 对、数据新鲜、GPU 无持续积压、错误数不增加；选 CH1 相对 CH0、220 MHz。
2. 记录至少两秒有效基线。开始“交互实验”录制。
3. 快捷按钮只填写参数，点击“应用”才写入；分别验证 +90°、+1 ns、归零。
4. 等硬件和 GPU 模型一致及两秒稳定数据，检查理论变化、真实变化、圆周误差、功率变化。保存 JSON/CSV。
5. 切换采样率须先停止观察，通过现有 Agent 配置 160 MS/s，再启动、重新建立基线；一采样点为 6.25 ns，验证后归零。

320 MS/s 单样本 3.125 ns 在 +20 MHz 基带频率产生 −22.5°；160 MS/s 的 6.25 ns 为 −45°。
+1 ns 两种模式均约 −7.2°。实际理论值使用硬件量化回读及实际频率。
相位基线不要求为零。低 SNR、低相干、过渡、过期/断流数据不得给出合格结论。
正式固定模型录制会锁定调参，外部改变模型或任何完整性错误会使记录失败。

## 文件与接口

每秒原子提交一个 HDF5，包含全部 `native/sum_i64`、`native/n_valid`、时间、模型、质量字段；
十个完整同模型 100 ms 桶才生成 `one_second`。模型切换段明确保留，不能合成混合模型 1 s 产品。
`settings.json`、`events.jsonl`、`points.jsonl/.csv` 与双重 SHA manifest 保存配置、回读、事件和比较结果。
实时图可限流，科学产品不静默丢弃；写盘队列满明确失败。录制前检查空间和实际写盘速度。
`review.json` 如实报告选定 bin 的展开相位与功率漂移。

面板同源接口：`/api/status`、`/api/live`、`/api/products`、`/api/fengine/*`、
`/api/baseline`、`/api/record/{start,stop,status}`、`/api/experiments/{id}/export.{json,csv}`。
64-bit 时间和模型身份对浏览器使用十进制字符串。自动队列持有控制锁，面板仍能观察。

离线浏览器检查：在 `tests` 执行 `npm install && npx playwright install chromium && npm run panel`
（从仓库根运行 `node tests/panel_browser.cjs`）；测试使用模拟后端，硬件写入为零。
当前资格结论见 [Stage37b 状态](reports/stages/37b_00_status.md)。原多机 prototype 保留为历史源码，不作为 current 运行路径。


完整性计数采用schema 2：rx_missing_packets是各端口实际观察到的序号缺包数；missing_spectra是无法拼成完整16块的谱帧数；alignment_discarded_packets是为恢复共同时间而丢弃的已接收块数；resync_events按一次恢复过程计数。kernel_packet_drops与kernel_freeze_events分别记录包与队列冻结事件。startup_alignment_discarded_packets单独表示首次对齐，排除在稳定观测错误之外。各层计数不相加解释为“丢包数”。旧sequence_gaps只作为混合计数兼容保留。

计数范围为进程生命周期，接口提供process_started_unix_ms；正式测量依据窗口前后差值判定。出现缺口的500 ms统计区间以UTC日志时间、输入端口、区间首末缺口的期望/实际sample0和包序号、补偿身份写入xengine.service日志；拼谱恢复记录开始、结束和实际丢弃量。接收统计在停止时补取最终快照。原历史计数不清零覆盖；更换进程前保存现场。
