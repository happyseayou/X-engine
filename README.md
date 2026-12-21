# Hub-managed GPU X-engine

current 是每计算节点一个进程、一个 GPU 的受管 X-engine，接收 core3a/SPEC7。
单板/多板和单节点/多节点使用同一条路由、拼接、相关与科学文件路径。
Center-HUB 管理观测、输入映射、频率分配和模型审批；Processor Agent通过
systemd管理`xengine.service`；X不写F硬件，只读面板不提供启停或调参。

- 1..256 个已映射输入，保存上三角 `Xi * conj(Xj)`，含自相关。
- SPEC7 支持每板独立的 [IQ16、IQ8、IQ4](docs/managed-v3.md#spec7-quantization)。默认 IQ16，低位宽需要 Hub 显式审批。
- 每板16个SPEC输出始终开启；Hub选择1..16个频率块，按任意UDP端口分配。
- 先审批语义身份，再PROBING实际谱格，最后由Hub显式绑定共同时间栅格。
- X 用整数谱数积分并发布 `vis_out`。独立 `mswriter` 按节点封存 MS、原生 HDF5 或两者。
- 缺板会标记受影响的基线。出口和写盘故障记入对应录制，健康出口可继续。
- 录制调用及离线验收见 [独立 mswriter](docs/mswriter.md)。

独立只读可视化：[实时信号监视](docs/realtime-monitor.md)（30 Hz 目标绘图，F 短窗抽样，X 按观测积分谱数输出）。

详细接口：[managed v3](docs/managed-v3.md)；文件定义：
[节点科学输出](docs/node-output-contract.md)。规范组件注册表由Center-HUB维护，
本仓库固定副本为`config/contracts/current.json`，构建和运行状态声明其SHA256。

本轮仅代码与离线验证，未部署、未打开实际网卡、未更改网络。短离线检查：

```bash
scripts/validate_node_v3.sh
```

完整构建及CUDA整数/吞吐门禁由`scripts/build_current.sh`一次执行、失败即停；
真实链路资格与soak由Center-HUB统一队列运行。离线CPU通过不等于CUDA、SPARK
吞吐或真实时间合格。旧独立X资格启动器已经退役，不能与Hub同时控制F。

在SPARK的冻结源码目录中，可将Processor Agent与X放入同一个失败即停构建队列：

```bash
bash scripts/build_native_node.sh /绝对路径/冻结的Center-HUB /绝对路径/新建证据目录
```

入口只在aarch64主机运行，先编译Agent，再执行X短测试、release构建和真实CUDA
门禁；不会安装或启动接收。`candidate.json`给出包路径、Agent二进制和SHA256、
组件合同SHA256及GPU结果。三个GPU档位为1输入×16块、8输入×16块、32输入×4块，
均需整数oracle完全一致且达到1.2倍实时速度。GPU门禁绑定配置的计算CPU，记录实际
设备身份与线程mask；它不代表网卡、全接收链或科学资格已经通过。

真实prepare时RX线程按`rx_cpus`绑核，计算线程按`gpu_cpu`绑核，读回失败或mask
变化立即故障。默认SPARK配置为RX 2..17、计算18；状态中的`thread_affinity`
提供内核读回的线程ID、mask与时间，供部署验收核对。

安装保持`/opt/xengine/current`唯一运行组件，先由Hub停止并封存接收会话，
再由Processor Agent停止服务。`install_current.sh PACKAGE EVIDENCE_DIRECTORY`
验证包和注册表、备份既有manifest/config后替换current，保留历史数据与故障证据，
接收器仍停止，由Hub负责下一步。失败不自动恢复旧接收器或旧版本。

旧科学文件只读兼容：`xengine --current-review 实验目录`。
新文件复核：`xengine --review-node FILE`和`--review-node-set FILE...`。
内容完整性、采集结果、科学资格分别报告；文件SHA通过不会自动变成科学PASS。
