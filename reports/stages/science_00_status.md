# 单音科学观测执行：当前状态

2026-11-11：候选已收敛为单音受管合同，拒绝宽带源；支持core38/v4固定桥接及core39/v5批准连续计划。旧候选保存为6208f8f，37b历史与人工缺口保留。

保留36项×4096bin整数相关、有效区间、分段合并、源身份、停止排空和独立复读。新增tone waveform合同核对，安装包纳入current-managed配置及实际启动模式。正式新科学资格仍待新固件；源频点／幅度／接线／epoch及校准绑定，不用单音通过冒充宽带资格。

完整离线34/34 PASS。SPARK X／面板编译、current-managed包安装及GPU整数门禁通过：294912项零差异、吞吐达到≥1.2×320实时门槛；证据包内evidence/gpu.json及F仓库build/science-software-20261111T081918Z/state.json。core38固定闭环已进入真实数据与录制验证，新固件双采样率资格仍pending。

规则与接口见docs/science-integration.md。原37b五步完整性复核PASS不等同本轮资格，证据保留于F仓库reports/evidence/science-integration/previous-integrity-queue.json。

受管X与Hub／F-core38固定闭环完整队列7/7自动PASS（F仓库build/science-software-20261111T081918Z/state.json及fixed-bridge-summary.json）：三次独立校准、基线、CH1 +90°／+1ns／归零均真实采集、封存与复读。最大相位误差0.428°、功率变化0.099dB、SNR≥51.98dB、相干幅度≥0.999992、稳定有效比例100%。本次范围仅320／220MHz固定接口与符号；core39原GUI队列停于插值乘法多用1个DSP，位宽修正已通过15,744复样本检查，待完整构建重跑、双速率连续单音资格与人工签核。旧900秒记录不计入本轮，无旧接收器回退。
