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
