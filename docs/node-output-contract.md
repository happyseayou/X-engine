# X节点输出与交互合同：current v3

三仓库共同维护current合同。Center-HUB统一管理观测，通过各SPARK的Processor Agent启动／控制X；Agent是Hub仓库中的通用进程管理器，不属于X。X不协调同伴、不写F硬件。当前已部署双板直连16输入、2048通道；资格范围见[当前状态](../reports/stages/x_node_00_status.md)。

```text
Center-HUB ── Board Agent ── F-engine们
     │                         │ 按256频点块分流SPEC
     └── Processor Agent ── X节点 ── 本观测／本节点.h5
             └── 其他Processor
```

contract_version=3：观测、节点、实例及控制者身份；全局输入表；各板协议、时间映射与provenance；全部节点频率分配；采样率、RF中心、FFT长度、积分起止、科学合同。节点频率表以RF升频排序，并保留原始bin。多板要求已资格的共同时间；模拟资格必须明确标记simulated，不能充当实板资格。容器范围最多256输入，属于格式上限，非GPU已资格能力。

合同类型在xengine-config::node；逐板预约上下文、有限乱序拼接和整数参考在xengine-core::node；积分链在xengine-output::node_pipeline；writer／review在xengine-output::observation。CLI可以将SPEC包经上述路径生成本格式，CUDA接口直接返回int64，CPU仅在显式选择参考模式时使用。生产TPACKET接收、受管v3 API和只读面板已接入这条路径；已通过限定双板16×2048、最长300秒直连资格，详见[managed-v3.md](managed-v3.md)。

## 科学输出

```text
observation/{schema,contract,expected_nodes,result}
axes/{inputs,baseline_pairs[B,2],raw_bin_index[C],frequency_hz[C]}
time/{start_sample0[R],end_sample0[R],dump_index[R]}
visibility/{sum[R,C,B,2]:i64,valid_count[R,C,B]:u64,flags[R,C,B]:u32}
provenance/{bytes,index[R,2]}
events/{bytes,index[E,2]}
integrity/{commits[R,3],block_sha256[R,32],seal[32]}
```

N为全部输入数，B=N(N+1)/2，C为本节点频点数。4板×4节点时每文件1024频点、528项。只保存所选积分（100/200/500/1000 ms），均值为sum/valid_count；零计数必须有无效标记，不代表零测量。live计算基格固定100 ms；录制由调用方选择100/200/500/1000 ms。

节点积分链保存xengine.valid-runs.v1有效时间记录：每个频率块的起始sample0、连续谱数、输入有效掩码、逐输入质量及各板独立执行身份。`output_scales` 按合同板顺序保存实际包头的 `{payload_format,scale_id,scale_mode,fft_shift}`（IQ16 省略 payload_format，读作 0），缺板为null；尺度变化会拆分run，不能用预批准值补造实际证据。旧文件缺此字段仍可检查内容完整性，但不能据此授予当前科学资格。复读按这些记录重新计算全部基线计数，与GPU报告逐项核对。缺一块板不会抹去其他板之间的结果；完全缺失的谱由冻结时间栅格计入缺测，不生成伪零数据。源epoch、时间映射或科学尺度变化要求新观测，正常批准模型续段不改变积分栅格。基础writer允许自定义provenance的低层调用；只有走节点积分链才能获得上述有效时间检查，不将容器校验当作科学资格。

所有对象在SWMR启动前创建，只扩展数据集。`science.archive_commit_ms` 明确提交间隔，当前受管节点为1000ms，与100/200/500/1000ms科学dump分开。每个批次先持久化所有科学行及SHA，再写入对应commit并持久化；正常收尾提交不足1秒的尾批。旧合同缺此字段时仍逐dump提交，文件格式兼容。结束只封存与rename，不复制数组、不生成科学分片和最终旁文件。异常保留.partial；review-node-committed只读取经校验的commit前缀，忽略未提交尾部，报告UNSEALED，不修改文件、不自动续写。真实断电/磁盘故障资格仍待验证。旧格式读取仍由原current-review负责。

内容校验为：SHA256(contract原始JSON字节 + 顺序row哈希 + events/index的u64小端字节 + events字节 + result字节)。row哈希前缀xengine.node-row.v1；依次包括start/end/dump_index的u64小端、sum的i64小端、count的u64小端、flags的u32小端、规范序列化provenance字节长度及字节。不是HDF5整文件字节SHA。复读同时核对索引连续性、轴、有效范围及封存结论。

接口工具：候选xengine --review-node FILE；--review-node-set FILE...。集合核验仅离线汇总，不是X集群协调器；缺节点返回INCOMPLETE，重复节点或不同观测合同拒绝。complete表示归档时间覆盖，science_qualification独立保持not_assessed，不能把存储校验通过当作科学通过。

`packet_correction_flags` 按板顺序保存 SPEC 原始校正标志，缺包为 null。它与有效输入掩码、归并后的质量标志分别保存。文件 `acquisition_result` 继续保留严格零标志标准；允许已证明 PFB 过渡窗口的科学审查必须显式选择外部策略，并分别报告原严格结论和窗口审查，不改写文件或计数。详见 Center-HUB 的 `docs/science-review.md`。

候选包回放入口：

```sh
xengine --node-contract node.json --node-packets capture.spec --node-output /data/review
# 无GPU机器只做独立整数参考时，显式追加 --node-cpu-reference
```

capture.spec每条记录为u32小端UDP长度、u16小端源端口、u16小端目的端口、完整UDP载荷。仅包含本节点拥有的块。合同science.spectrum_origin_sample0明确谱栅格余数；science.approved_contexts为逐板ApprovedContext列表，其起止是共同sample0十进制字符串、header是官方编码的完整头部字节数组。不会把第一包自动当作审批依据。正常运行的后续模型授权应通过受管接口追加并嵌入事件；由managed v3 approve接口追加。

## 当前验收边界

Hub负责v3拓扑、F/X控制编排和完整证据快照；Processor Agent以systemd管理X；F保留全部16个可配置SPEC端点。共同PPS试运行证明支持有界双板真实链路，当前合同总窗口上限310秒，最长实际录制300秒；不能据此授予真实UTC或任意扩板资格。文件完整性、数据采集结果与科学资格分别报告；掉盘、物理断电、宽带及天空资格仍待执行。旧xengine.observation.v1只读兼容，不再产生新的旧格式文件。

## SPEC7 量化单位

积分、背景、HDF5 复数累加值和 MS 可见度都使用线上量化计数。IQ8 和 IQ4 的 `scale_mode=257`，每板 ADC 编号 k 的移位量为 `s = (scale_id >> (4*k)) & 15`。IQ16 取 s=0，保留原尺度字段。把基线可见度换算为 IQ16 名义单位时乘以 `2^(s_i+s_j)`，自相关乘以 `2^(2*s_i)`。换算无法恢复舍入和削顶损失。跨观测进行物理幅度比较还需要 F 端的数字尺度和模拟增益回读。

`output_scales` 记录稳定尺度。逐包饱和掩码只进入接收诊断和短窗抽样，变化不会切分有效时间段。背景模板绑定实际位宽及移位量，改变其中任一项后需重新训练。
