# 科学观测执行接口

当前候选代码支持 SPEC v5/core39 的模型期限、源身份与 Hub 托管；SPEC v4/core38 继续用于固定模型过渡，历史 v2/v3 可解析。硬件资格仍需新固件与 SPARK 实测，离线通过不表示部署完成。

## 启动与归属

standalone 沿用 `configs/current.yaml`。Hub 使用 `configs/current-managed.yaml`，内部 HTTP/gRPC/遥测均在 loopback；外部浏览器仅经独立 monitor 读取。两种模式共用接收/GPU链，不同时启动。受管进程不调用任何 F API，原观察控制、补偿代理和未带归属的 gRPC 写均拒绝；页面控制禁用。

可执行合同和请求例见 [managed-contract.json](managed-contract.json)。Processor Agent 调本机 `/api/managed/*`，每次写带 `observation_id`、字符串 `owner_generation`、唯一 `operation_id`。未知参数拒绝。prepare 校验 core/板号/采样率实际回读，创建16路接收与GPU资源并等待 ready；它不启动F。有效数据到来才显示 running/valid_data，过期、未知模型或未绑定origin不显示合格。

操作先持久记录 pending，再执行，再保存结果。重复同ID同请求返回原结果；重复ID不同请求拒绝。中断留下 prepared/pending 时，Hub先核对并停止F，再由原owner调用X stop/drain。X等待500 ms网络静默（最长10秒）、停止生产者，再处理16块共有的完整谱与writer。F stop直接flush，因此剩余不足16块的尾谱单独记为tail_incomplete，不补零、不计入相关，也不阻止释放观测；仍有完整谱未处理、reorder未收敛、超时或写盘失败则报错。原观测和操作证据保留，恢复不自动重开硬件。4096项操作上限不阻塞安全stop；长期运行容量耗尽后须在停止状态归档。

停止收据原子保存于`data_root/drains/drain-*.json`，记录观测/owner、共同末尾、逐块时间范围、模型与序号、缺块mask、计数和录制结论，并返回路径与SHA256；`status.last_drain`可查看摘要。收据不修改已封存实验的manifest。完整正式窗口保持原结论；提前停止保留实际完整谱的末桶并标ABORTED，窗口内部gap仍为FAIL。录制启动后连续3秒没有新完整谱产品会由独立监督器标FAIL并封存，不依赖硬件一定送出过期包；超时本身不证明模型期限执行正确。

## 数据与录制

v5为192字节，前160字节延续v4字段布局。word20..23分别为模型参考sample0、半开区间结束sample0、source_epoch、source_model_id。固定模型结束值为u64::MAX。只有flags恰为VALID且sample0在有效区间内的谱进入相关。16块完整身份一致才能拼谱。MODEL_EXPIRED/TIME_INVALID/fault等不变成有效统计。

100 ms产品仍是全部36项4096bin整数累加及计数。模型变化切开桶；批准计划保存每段覆盖、无效帧原因、原始时间与源身份。1 s只合并同source_epoch、连续完整数据时间覆盖的段，按整数和与有效计数合并；源模型ID允许随批准段变化，源reset禁止合并。混合段的1 s身份由execution_coverage表达，不能当作单段。native与one_second各自保存`valid_ranges_u64[R,3]`（row_index、first_sample0、frame_count；步长320模式4096、160模式8192），准确保留桶内排除帧，独立oracle按这些真实时刻计算复数均值。HDF5 metadata含input_kind、观测合同、批准计划及覆盖；复读重新核对SHA、身份、计数与整数合并。

- interactive：记录模型变更和无效区间；科学数据不静默丢弃。
- fixed_model（保留formal别名给原工具）：模型/源变化、无效帧、完整性计数变化立即失败。
- approved_tracking_plan：仅允许已批准段，计划的HISTORY_SHORT/TRANSITION保留计数并排除；未知段、期限/时间错误、饱和和缺包失败。

动态模型在首个参数窗口VALID的bin0前，effective_sample0为0；该值只允许用于全无效过渡行，有效统计仍要求硬件返回真实first-valid时间。

计划先以相对offset提交，origin暂缺时不能正式录制；硬件给出唯一origin后经`/plan`绑定，只允许追加原计划前缀，不能重锚或改历史。`/hardware`仅同步真实回读，不碰F。固定基线绑定DAC epoch、频率/增益/接线及包源epoch；改源后重新建立。动态实测仍可看相位、相干和功率，但固定相位/延迟比较式停用，由Hub在数据时间计算科学模型与独立oracle。

独立八路单音验证相位和控制方向，不证明宽带几何延迟。重复配置DAC后的相位基线不保证可移植。本轮正式结论限定单音连续跟踪，需真实链路、相位标记时间映射及独立oracle；共同宽带资格另列pending。

## 离线检查

`cargo test -p xengine-live -p xengine-protocol -p xengine-xdp -p xengine-core -p xengine-control -p xengine-monitor --no-default-features`

`XENGINE_TEST_OUTPUT=build/science-work node tests/panel_browser.cjs`

CPU测试覆盖v4实包、v5期限/源字段、精确整数、批准计划切段/复读、owner与中断对账、旧接口拒绝。浏览器使用离线mock，记录路径可指定，不接硬件。GPU吞吐、真实排空、长录制与新固件仍由完整资格队列验证。

只读`GET /api/experiments/{id}/science-review`返回experiment_id、result、science_review与该文件原始字节SHA256；不存在时为null。独立科学复核与人工签核不覆盖X采集状态，Hub保存该hash绑定证据。

当前源为 T510_TONE_SOURCE_V1，仅180/220/240 MHz（中心200 MHz、25%幅度）；受管合同拒绝宽带源。校时标记窗口不进入有效科学统计。频点、幅度、源epoch、接线和仪器校准身份进入观测与文件，换频点重新校时／校准。

面板独立存活：X服务停止时，`GET /api/status`仍返回可检查的面板状态（HTTP 200、`backend.available=false`、`valid_data=false`），服务状态来自固定的只读systemd查询，不启动接收器；数据与控制请求继续返回503，受管写操作仍拒绝。`/health/live`只检查面板，`/health/ready`要求本机X控制API可用。历史failure.json带原mtime、单独标注为历史，不能作为当前故障或实时计数。停机／断连／陈旧数据清除图表和合格显示、锁定控制；恢复后重新读取真实数据。完整安装器同时检查面板和实际X API，不能把面板独立存活当作X启动成功。

仅更新面板可用`scripts/install_monitor.sh BINARY SHA256 EVIDENCE_DIRECTORY`：验证候选校验和，原组件留作证据，原子替换current面板并更新release.json；只重启面板，核对X二进制和两份接收服务状态未变。失败停止新面板、保留证据，不回退，不重启资格队列。

固定阶跃的原始基线随录制写入`settings.json.baseline`，格式`xengine.fixed_baseline.v1`：选定bin全部36项int64累加、uint64计数、精确有效范围、实际硬件和源身份；64位整数以十进制字符串保存。Hub用显式调参前基线评价变化，同时保留独立仪器校准的绝对残差；连续跟踪仍按独立校准验收。只有旧摘要的历史文件不能补造精确基线。

仅更新计算服务可用`scripts/install_engine.sh BINARY SHA256 GPU_GATE EVIDENCE_DIRECTORY`，必须先由Hub进入维护并确认两份接收器停止；验证current清单和候选GPU门禁后只替换current X二进制，更新清单并保持服务停止，Hub负责恢复。面板、硬件、固件及历史实验保持原身份；失败保留现场，无自动回退。

实时status中的`managed.operations`只列pending摘要，`operation_count`保留完整数量；已完成结果仍保存在持久事务账本，重试同一操作仍返回原结果。单项完整结果可从本机`GET /api/managed/operations/{operation_id}`读取。此调整防止Hub轮询和每次录制重复嵌入整个事务结果集，不删除历史操作或科学产品。

事务账本采用serde_json的`float_roundtrip`解析，确保重启后SNR、相干等浮点回执保持相同f64位值；原始整数相关量和十进制身份仍精确保存。部署检查逐项比较持久结果，不使用浮点容差掩盖回执变化。

2026-11-21单音资格工作点经用户批准改为ADC DSA 6 dB，DAC仍为25%、TIME/SPEC数字增益1。Hub负责停流设置及八路实际回读，X保持现有数字尺度与溢出拒收规则；新资格与仪器校准独立记录，不能复用DSA0校准。

按用户2026-11-21要求，本轮后续采用Hub的12项`tone_quick`短验证。X的相关、落盘、质量判定及独立复读保持原流程；报告中的短验证通过不代表完整186项或900秒长期稳定性通过，已完成的旧实验只读保留。

观测切换：managed合同始终校验当前观测的计划前缀；录制器只在写盘线程存活期间校验该录制的计划。旧录制封存后保留其证据，下一观测可批准独立的新计划。`recording.writer_active`直到结果文件封存完成才清除，队列错误或失去sender不表示写盘已退出；新prepare／record需等待真实退出。回归覆盖同一进程连续三观测、真实HDF5复读和旧文件SHA不变、重复操作、跨owner拒绝、活跃及排空期间历史不可改写。

面板数据完整性卡片列出每个非零指标的名称、数值和单位，包括内核丢包；这些计数从X进程启动累计，不随观测或录制重置。每份正式测量独立比较开始／结束计数，不以累计历史异常替代当前窗口判定，也不清零隐藏历史。
# Managed操作回执的长期保存

历史操作不再使用4096条的进程寿命限额。已完成回执按操作ID的SHA256文件名保存到
`/var/lib/xengine/managed-operations/`，创建后不可覆盖；`managed-state.json`保留至多128条热记录和所有未决事务。
重启时自动验证并归档旧格式中的已完成回执，先fsync回执再原子更新状态，失败即停并保留证据。
`GET /api/managed/operations/{id}`及完全相同请求的幂等回读同时覆盖热记录与磁盘归档；
操作ID冲突及未决事务继续拒绝，不删除历史或重放未知操作。
状态的`operation_count`为总数，`operation_hot_count`和`operation_archived_count`分别给出内存及归档计数。
迁移后的只读核查使用`scripts/check_managed_ledger.py`，逐条对照维护前快照，并检查HTTP历史查询和接收器空闲状态。
