当前受管v3录制支持100/200/500/1000ms科学dump及1秒成批持久化，单文件格式和实际计数/flag见[node-output-contract.md](node-output-contract.md)。下文描述保留的旧观测格式与旧接口，不能用于判断当前v3的能力。


## 500 ms有限长观测

录制API接受`dump_ms: 100|500`（旧客户端默认100），最长28800秒。500 ms仅合并写盘产品，live仍100 ms；模型边界拆分，保留整数和、有效计数与时间覆盖。HDF5 `xengine.products.v3`提供`native_integration_ms`和`input_statistics_ms`，`execution_coverage`与native行逐项对应；每秒另存精确合并。选定bin的JSON/CSV预览仍100 ms。result.rows是输入统计行数，manifest提供input_rows与落盘rows。旧记录继续可读。

完整批准计划最多16384个2秒模型；状态只显示末128段及完整计划SHA，完整审批在内部保留。每个文件只携带覆盖该文件时间的批准模型，避免长观测元数据反复膨胀。录制预检按500 ms的16 MB/s加10 GiB余量估算。

## 文件组织与清理

`dump_ms=500`改变产品积分间隔，当前writer仍按每1秒一个`products-*.h5`文件原子落盘；它不表示500 ms一个文件，也不表示直接写单个长文件。实时追加一个HDF5的能力尚未实现。

F仓库实验脚本的`--single-file`是录制结束后的额外合并、逐数组核验与SHA封存步骤；需额外磁盘空间与处理时间。2026-12-01的8小时录制及整数复读通过，但该后处理按用户要求取消，没有生成最终单文件。全部原分片也按用户后续指令删除，摘要和manifest保留，原始全频数组不能再复算；详见`reports/stages/science_00_status.md`。

停止后处理、观测是否通过和原始数据是否仍在是三个独立状态；清理回执使用`data-cleanup.json`记录数据可用性，不覆写历史录制结果。
