# 按谱数积分当前状态

current 已部署 managed v4／科学文件 v2；任意合法正整数谱数，默认8192谱（320MS/s下104.8576ms）。GPU支持批内多窗及跨批累加，Hub支持运行期切换，录制跟随主积分。F代码／固件未改。

原生短检通过：映射／暂存两路径与独立CPU整数逐值一致，含1／3／33／129谱、跨批与缺测；合成v2归档及独立复读通过。真实双板16×2048已核对8192、8191、78125和390625谱的实际边界及计数。5秒样本保留flags=2与390609/390625计数，未把16谱无效记成完整有效；内核与用户环丢包均0，具体科学原因留待用户指定录制核对。本轮不是完整容量、soak或宽带资格。

当前接收64f5390a-3fe7-44ac-9409-c6076b437f05持续运行；初始部署为8192谱，用户随后通过Hub调整为32768谱（419.4304ms），writer关闭，无自动录制。源37543c83-12fe-41d9-b519-019706802d87，Hub为唯一控制者。

证据：[完整队列终态](/home/astrolab/Center-HUB/build/x-integration-live-20261206-03/result.json)、[实流窗口](/home/astrolab/Center-HUB/build/x-integration-live-20261206-03/live-check.json)、[真实浏览器](/home/astrolab/Center-HUB/build/x-integration-live-20261206-03/browser/result.json)。原生详细日志在Spark同名目录x-source/build/live-evidence/，旧失败现场保留。
