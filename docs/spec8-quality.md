# SPEC8 数值质量与积分

受管观测使用 core 0x0001003b 和 SPEC8。以 config/contracts/current.json 的 data.spectrum_quality 为准。SPEC7 仅用于历史解码，位 3 不能定位到某次变换。

每个时间描述符单独解析。Word 10 的结构故障、掩码不可信、停顿、保留位非零或互检失败均拒收该物理包，沿用既有异常包策略。数值标记允许通过启动检查。FIR 和 FFT 掩码须在同板同谱各频块一致。量化饱和掩码按本频块取值。

| valid_runs.flags 输入标志 | 含义 | 排除范围 |
| --- | --- | --- |
| 16 | FIR 饱和 | 该板该 ADC 当谱全部频块 |
| 32 | FFT 溢出 | 该板该 ADC 当谱全部频块 |
| 64 | 量化饱和 | 该板该 ADC 当谱当前频块 |

标志按位或。丢弃相应自相关和互相关样本，保留相邻谱及无关基线。可见度累加值和 count 来自同一组有效样本。GPU 散列表低 24 位为逻辑槽号，高 8 位为无效 ADC 掩码，0xffffffff 为整路缺样。无掩码、无缺样时沿用连续读取。

录制质量报告的 numeric_exclusions 单位为频块 × 基线 × 谱，多个数值原因合并计一次。与硬错误或缺包重叠时后两者优先。部分数值缺样按 min_valid_percent 判断，单次饱和不会直接否决整窗。严格采集结果仍区分 WARN、DEGRADED 与 PASS。监控 first_numeric_exclusion 为本次观测每板首次发现的标记，具体窗口以 valid_runs 和 count 为准。各频块的 FIR、FFT 计数不可直接相加当作全板坏谱数。

## 2027-01-01 部署

四台 Spark 受管 X 和监控运行，后台处理器按需启动。现场未启观测。下表为合成 GPU 测量，未包含网络和录盘。32 输入用 4 频块，64 输入用 2 频块。

| 主机 | Agent | 32 输入实时倍数 | 64 输入实时倍数 |
| --- | --- | ---: | ---: |
| spark-120 | spark-426d | 7.17 | 2.93 |
| spark-121 | spark-0220 | 7.80 | 2.99 |
| spark-122 | spark-96a8 | 7.92 | 3.06 |
| spark-123 | spark-f234 | 7.87 | 3.02 |

X SHA-256 `153e23e1018e1958355cc792a03f0428b5ee83715410caed412c7234bc312d8d`。四台安装时 GPU 结果位于各机 /var/tmp/x-spec8-153e/gpu.json。Hub 回执在 build/spec8/hub，Spark 整数对照及录制回环结果在 build/spec8/oracle.log、build/spec8/writer-final.log。

## 外场逐秒诊断

受管 X 在诊断线程约每秒追加一行到 `<data_root>/diagnostics/ring/<观测摘要>/signal.jsonl`，观测摘要是观测 ID 的 JSON 字符串序列化后计算的 SHA-256。末段随诊断线程退出写入。没有处理新谱时不制造零值。只读监控接口 `GET /api/monitor/v1/signal-quality` 在接收期间返回最新记录，尚无统计时返回 null。写盘失败时接口的 write_error 提示错误。诊断中使用的时刻和身份按以下约定关联。

- 每行包含 observation_id、node_id、center_hz、sample_rate_hz、blocks 和原始计数。unix_ms 为记录生成时间。使用半开区间 [first_sample0, end_sample0) 关联 Hub 的稳定工作点，跨越调参边界的记录要单独处理。诊断按完成的 GPU 批次分组，时长可能偏离一秒。
- 每个 inputs 条目用 board、adc、input 定位。expected 为应处理的时间谱数。seen 为该板至少有一个本节点频块的谱数。fir_rate、fft_rate 分母为 seen。received、clips 按 blocks 顺序对应，clip_rate 等于 clips 总和除以 received 总和。没有实收数据时三种饱和率为 null。
- missing_rate 和 valid_rate 的分母均为 expected 乘本节点频块数。缺样包含未到达和被拒收的数据，不能直接作为网卡丢包率。有效率同时反映补偿有效性及三种掩码的联合影响。
- 多节点之间可能收到相同时间谱。FIR、FFT 不跨节点累加，查看覆盖完整节点的数据。精确跨节点去重需要逐谱身份，逐秒摘要不支持。量化统计只合并时间范围一致、频块不重叠的原始计数。
- 节点总览显示最近一分钟浏览器采集的三种饱和率最大值趋势。点击“查看输入自功率”，可导出当前显示帧提供的自功率频点 CSV，保留采样结束位置、bin、频率和 dB 值。快照可能经过显示抽样，完整科学数组仍需录制。
