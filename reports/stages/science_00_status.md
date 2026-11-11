# 科学集成候选状态

2026-11-06：X受管执行、SPEC v5、批准计划录制与F标准解析器已实现；尚未部署，不改已通过的Stage37b硬件资格结论。

已覆盖：owner/操作幂等与中断对账、真实prepare/排空及独立尾部收据、停流录制超时、不可变origin及追加计划、源身份基线、100 ms分段/1 s整数合并、HDF5逐帧有效区间/复读、受管只读面板及独立复核摘要。动态理论不冒用固定相位公式。

离线门禁：X 63项Rust短测与14项浏览器场景通过，current可执行入口编译检查通过；F Python 3项、Rust 82项解析/接收短测通过。证据见 [离线日志](../../build/science-work/offline-crates.log)、[停止/尾部短测](../../build/science-work/drain-tests.log)、[编译检查](../../build/science-work/current-binary-check.log)、[浏览器](../../build/science-work/panel-test.json)、[F解析器](../../build/science-work/f-parser-tests.log)。接口及限制见 [说明](../../docs/science-integration.md) 和 [合同](../../docs/managed-contract.json)。

待办：root统一三组件联调/新固件构建部署；SPARK GPU与真实链路资格、宽带几何延迟及时间映射、长时连续计划与人工复现。模拟器和离线mock不替代上述验收。

原37b完整性复核：root已核对5步PASS，900秒真实接收独立错误计数增量全零、HDF5复读PASS；人工复现pending，旧306混合计数根因仍未知。[原队列终态复核](/home/astrolab/demo-ant/reports/evidence/science-integration/previous-integrity-queue.json)。此结果不等同新v5/连续跟踪资格。
