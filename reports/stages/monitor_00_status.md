# 独立实时信号监视当前状态

2026-12-05：独立只读可视化代码及离线验证完成，尚未部署到 SPARK。
现役 X、Center-HUB、F 程序/固件、网络和历史数据未改动。

已实现：30 Hz 目标绘图的干涉/相位、F 频域诊断、节点总览；最多四客户端的独立选择；
100 ms 完整 X 产品及八谱共同时间 F 抽样；有界非阻塞通道、CPU 隔离、积压时停止快速预览；
驻留板卡缓存、精确64位身份/时间、缺测与相位断点、故障和历史证据查看。
板卡缓存需通过显式 device UID 配置绑定，未配置时不做硬件状态回退。

离线结论：节点回归158项通过；显示专项Rust、模型与15个浏览器场景通过。
实际 monitor 程序连接模拟数据源，最近浏览器测得绘图约26.4 Hz，浏览器异常和硬件写入均为0。
30 Hz 是目标；性能不足时允许掉帧与降频。此结果不是实际F链路或SPARK性能资格。

待办：经标准原生构建及GPU门禁，在Hub协调的空闲/观测窗口完成0/1/4客户端及卡顿客户端的
真实收包、整数结果、积压、写盘与资源对照；确认后按current-only流程发布。
不自动停启现役接收、不自动回退。长资格按完整失败即停队列提交，健康启动后交还控制。

证据：[节点离线回归](../../build/node-v3-evidence/summary.json)、
[显示专项结果](../../build/monitor-delivery-validation/result.json)、
[最新浏览器结果](../../build/monitor-delivery-validation/browser/result.json)、
[桌面界面](../../build/monitor-delivery-validation/browser/interference-desktop.png)、
[F诊断界面](../../build/monitor-delivery-validation/browser/fengine-desktop.png)、
[移动布局](../../build/monitor-delivery-validation/browser/mobile.png)、
[故障回归](../../build/monitor-fault-regression.log)、
[实现与运行说明](../../docs/realtime-monitor.md)。
详细日志保留在build证据目录，不覆盖历史资格结论。
