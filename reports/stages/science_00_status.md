# 独立虚拟源与干涉仪控制台：收尾准备

2026-12-01：current为core `0x0001003a`、SPEC v6；固件SHA `7ef66a016641d4f9f3e02147f3956287dcb2870d5b3f79ac1032eff30c4c2bee`。Hub两块式控制台、独立DAC源及F／X生命周期已上线。本轮仅停止后处理、清理数据和整理记录，未改运行代码、固件，未执行Git提交。

已通过：160／320生命周期、500 ms录制及整数复读；220 MHz五状态定量验证，最坏相位误差分别0.3235°／0.3594°，最低相干幅度>0.99997；320人工现象核验完成。控制恢复发布后，实板请求断连、120秒录制中控制代理暂停12秒及短测单文件封存通过。

本次320 MS/s、220 MHz、500 ms交互录制完成28800秒，封存和整数完整性复读PASS；观测窗口缺包、缺谱、解析、GPU和接收丢弃错误增量为0。该结论不等于所有频点／全部科学资格完成。F已停流、DAC关闭、X空闲，Hub及监控服务保留运行。

按用户指令取消观测后的单文件合并，父子队列终态为CANCELLED，观测PASS原记录保留。已删除179.73 GB未完成合并文件及28800个原分片（358.41 GB）；参数、事件、manifest、复读摘要与清理回执保留。原始全频相关数组已不存在，不能再从它们独立复算。

剩余：按[三组件收尾清单](/home/astrolab/demo-ant/reports/stages/science_01_closeout.md)整理交付身份、未提交变更及操作文档；直接持续写单个HDF5尚未实现。其他频点、宽带、真实UTC／天线和多板资格不计入本轮完成范围。

证据：[观测与复读汇总](/home/astrolab/demo-ant/build/current-closeout-20261201-01/observation-review.json)、[清理回执](/home/astrolab/demo-ant/build/current-closeout-20261201-01/data-cleanup.json)、[运行状态](/home/astrolab/demo-ant/build/current-closeout-20261201-01/runtime-status.json)、[仓库盘点](/home/astrolab/demo-ant/build/current-closeout-20261201-01/repository-inventory.json)、[控制恢复合同](/home/astrolab/demo-ant/docs/CONTROL_RECOVERY.md)、[任务页](http://192.168.100.192:8090/)。已通过的原证明见收尾清单，失败日志保留原目录。
