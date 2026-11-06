# Stage37b：独立八路GPU X-engine与F-X实时面板

更新：2026-11-06。状态：原功能自动资格11项全部通过；诊断更新已部署，接收完整性复测运行中。人工复现pending，阶段尚未关闭。

已实现：SPEC v4八路4096 bin整数相关、独立TPACKET_V3接收、100 ms/1 s产品、统一面板和固定补偿代理、模型分段/正式锁参、HDF5原子提交及SHA复读。F端代码和固件未改。

资格：320/160各60秒烟雾、全部68项阶跃、恢复320后的900秒计算/落盘均通过；正式窗口gap/drop、解析/GPU/writer错误及新增饱和为零。阶跃最大相位误差0.3490°、最大功率变化0.0890 dB。全部4533个HDF5文件复读通过。

漂移：900秒选定bin的28对相位最大峰峰值0.3302°，八路功率最大峰峰值0.0578 dB；与阶跃误差分开报告。

运行：SPARK /opt/xengine/current，已恢复320实时观察；面板 <http://192.168.100.162:8080/>，自动调参锁已释放。旧接收机仍停止，无回退。

完整性复核：旧306为包序缺口、重对齐循环与缺谱的混合计数，不能解释为306个丢包。历史事件未留逐次记录，时间与根因无法还原；原进程复查额外约11.39亿包未新增该计数，现场已保存。现已拆分计数、内核drop/freeze、逐频率块统计，增加带时间/身份的区间日志及停止时统计补取；14项测试、13项浏览器场景和GPU逐值门禁通过。

接收复测：xengine-integrity-20261106T045709Z.service 已完整武装5步并健康启动，涵盖工作点核对→320固定模型900秒接收/落盘→复读→恢复实时面板，失败即停。保持DAC参数及相位epoch；不重跑68项阶跃。健康启动后依规则交还控制，未继续轮询。原自动资格报告只读保留。

待办：核对原接收复测队列终态，若重现缺口依据新诊断继续定位；用户人工保存320的+90°/+1 ns/归零及160的一采样点/归零记录，完成后关闭37b。

证据：[资格摘要](../../build/fx-work/qualification-summary.json)、[终态与全部复读结果](../../build/fx-work/qualification-final-audit.json)、[后续运行复查](../../build/fx-work/postqualification-live-check.json)、[部署身份](../../build/fx-work/deployed-release.json)。原队列 xengine-qualification-20261105T131555Z.service 已成功退出；SPARK证据 /var/lib/xengine/qualification/xengine-qualification-20261105T131555Z/，实验文件 /var/lib/xengine/measurements/。

完整性证据：[复核结论与新队列](../../build/fx-work/integrity-audit-summary.json)、[原进程现场](../../build/fx-work/integrity-original/)、[计数说明](37b_01_integrity.md)。
