# 单音科学观测执行：当前状态

2026-11-11：候选已收敛为单音受管合同，拒绝宽带源；支持core38/v4固定桥接及core39/v5批准连续计划。旧候选保存为6208f8f，37b历史与人工缺口保留。

保留36项×4096bin整数相关、有效区间、分段合并、源身份、停止排空和独立复读。新增tone waveform合同核对，安装包纳入current-managed配置及实际启动模式。正式新科学资格仍待新固件；源频点／幅度／接线／epoch及校准绑定，不用单音通过冒充宽带资格。

三组件完整冻结离线门禁34/34 PASS，包括X Rust／浏览器、F RTL及完整单音源（F仓库build/science-software-20261111T072129Z/offline/queue-state.json）。待SPARK GPU门禁与受管交接、core38 Hub固定闭环；随后双采样率连续单音自动资格和人工复现。当前部署服务尚未交接，不启动第二份接收器，无自动回退。

规则与接口见docs/science-integration.md。原37b五步完整性复核PASS不等同本轮资格，证据保留于F仓库reports/evidence/science-integration/previous-integrity-queue.json。

软件队列FAILED于Hub默认构建器缺失快照，未移交服务。Hub已切换独立current构建器，实际新镜像层生成／载入检查PASS（F仓库build/science-builder-20261111T072737Z/preflight.log）；待重提完整队列。部署／core38闭环和新科学资格仍pending，X代码候选f5efe24。
