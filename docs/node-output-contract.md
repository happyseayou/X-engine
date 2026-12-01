# X节点输出与交互合同：候选，未部署

本轮只改X仓库。Center-HUB统一管理观测，通过各SPARK的Processor Agent启动／控制X；Agent是Hub仓库中的通用进程管理器，不属于X。X不协调同伴、不写F硬件。线上current不替换。

```text
Center-HUB ── Board Agent ── F-engine们
     │                         │ 按256频点块分流SPEC
     └── Processor Agent ── X节点 ── 本观测／本节点.h5
             └── 其他Processor
```

contract_version=3：观测、节点、实例及控制者身份；全局输入表；各板协议、时间映射与provenance；全部节点频率分配；采样率、RF中心、FFT长度、积分起止、科学合同。节点频率表以RF升频排序，并保留原始bin。多板要求已资格的共同时间；模拟资格必须明确标记simulated，不能充当实板资格。容器范围最多256输入，属于格式上限，非GPU已资格能力。

合同类型在xengine-config::node；逐板预约上下文、有限乱序拼接和整数参考在xengine-core::node；积分链在xengine-output::node_pipeline；writer／review在xengine-output::observation。候选CLI可以将SPEC包经上述路径生成本格式，CUDA接口直接返回int64，CPU仅在显式选择参考模式时使用。生产TPACKET接收、受管API和面板尚未切到这条路径，不能宣称线上已支持四板。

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

N为全部输入数，B=N(N+1)/2，C为本节点频点数。4板×4节点时每文件1024频点、528项。只保存所选积分（100/500/1000 ms），均值为sum/valid_count；零计数必须有无效标记，不代表零测量。默认合同由调用方选择500 ms。

节点积分链保存xengine.valid-runs.v1有效时间记录：每个频率块的起始sample0、连续谱数、输入有效掩码、逐输入质量及各板独立执行身份。复读按这些记录重新计算全部基线计数，与GPU报告逐项核对。缺一块板不会抹去其他板之间的结果；完全缺失的谱由冻结时间栅格计入缺测，不生成伪零数据。源epoch、时间映射或科学尺度变化要求新观测，正常批准模型续段不改变积分栅格。基础writer允许自定义provenance的低层调用；只有走节点积分链才能获得上述有效时间检查，不将容器校验当作科学资格。

所有对象在SWMR启动前创建，只扩展数据集。每次append先刷科学数据和SHA，再刷commit；当前每记录一次持久化（500 ms模式为每秒两次）。结束只封存与rename，不复制数组、不生成科学分片和最终旁文件。异常保留.partial；review-node-committed只读取经校验的commit前缀，忽略未提交尾部，报告UNSEALED，不修改文件、不自动续写。真实断电/磁盘故障资格仍待验证。旧格式读取仍由原current-review负责。

内容校验为：SHA256(contract原始JSON字节 + 顺序row哈希 + events/index的u64小端字节 + events字节 + result字节)。row哈希前缀xengine.node-row.v1；依次包括start/end/dump_index的u64小端、sum的i64小端、count的u64小端、flags的u32小端、规范序列化provenance字节长度及字节。不是HDF5整文件字节SHA。复读同时核对索引连续性、轴、有效范围及封存结论。

接口工具：候选xengine --review-node FILE；--review-node-set FILE...。集合核验仅离线汇总，不是X集群协调器；缺节点返回INCOMPLETE，重复节点或不同观测合同拒绝。complete表示归档时间覆盖，science_qualification独立保持not_assessed，不能把存储校验通过当作科学通过。

候选包回放入口：

```sh
xengine --node-contract node.json --node-packets capture.spec --node-output /data/review
# 无GPU机器只做独立整数参考时，显式追加 --node-cpu-reference
```

capture.spec每条记录为u32小端UDP长度、u16小端源端口、u16小端目的端口、完整UDP载荷。仅包含本节点拥有的块。合同science.spectrum_origin_sample0明确谱栅格余数；science.approved_contexts为逐板ApprovedContext列表，其起止是共同sample0十进制字符串、header是官方编码的完整头部字节数组。不会把第一包自动当作审批依据。正常运行的后续模型授权应通过受管接口追加并嵌入事件；该接口仍待接入。

## 不修改外部组件的冲突清单

- Hub目前主要下发单板合同；多板v3编排待Hub另行适配。
- Hub科学复读与F实验脚本读取旧分片及外部manifest，不能读本候选。禁止用永久旧分片绕过单文件目标。
- Agent通用子进程跟随Agent退出，现网systemd模式不同；网络断连与Agent进程退出分别验证，不能在X里擅改Agent语义。
- 多板真实同步、SPARK吞吐、生产收包、资源归属、磁盘故障及受管面板对接均未完成；现网维持原状。本机Quadro P5000已通过32输入、256频点、17帧、全幅IQ16与缺失输入的CUDA/CPU逐值比较；这不是SPARK实时负载资格。NVML故障不等于CUDA不可用；构建应按实际设备选择架构，构建脚本已跟踪XENGINE_CUDA_ARCHITECTURES变化。
