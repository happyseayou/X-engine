# 单音科学观测执行：当前状态

2026-11-11：候选已收敛为单音受管合同，拒绝宽带源；支持core38/v4固定桥接及core39/v5批准连续计划。旧候选保存为6208f8f，37b历史与人工缺口保留。

保留36项×4096bin整数相关、有效区间、分段合并、源身份、停止排空和独立复读。新增tone waveform合同核对，安装包纳入current-managed配置及实际启动模式。正式新科学资格仍待新固件；源频点／幅度／接线／epoch及校准绑定，不用单音通过冒充宽带资格。

完整离线34/34 PASS。SPARK X／面板编译、current-managed包安装及GPU整数门禁通过：294912项零差异，吞吐3.37×320实时；证据SPARK候选build/current-evidence/gpu.json及F仓库build/science-software-20261111T074003Z/state.json。core38固定闭环尚未进入数据验证，新固件双采样率资格仍pending。

规则与接口见docs/science-integration.md。原37b五步完整性复核PASS不等同本轮资格，证据保留于F仓库reports/evidence/science-integration/previous-integrity-queue.json。

显式Hub移交及受管X启动已通过；最新完整队列FAILED于F配置RFDC state-6，尚未取得科学数据。Hub已补保持时钟模板；X补充未prepare且空闲时的幂等STOP，使前置配置失败能正常封存并释放Hub占用。端点测试覆盖缓存重复、prepared／运行中异主、旧owner拒绝，通过；仍不启停F。当前失败停新X、无旧接收器回退；旧900秒记录不计作本轮资格。
