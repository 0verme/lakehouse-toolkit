# DAP V1 离线业务事实导出

适配器仅接收指定 environment、source_profile 的 ACTIVE complete FULL。每个 DWSBusinessEdgeRow 生成一条 business_fact_v1 表直边。externalId 沿用 business_edge_key；其身份包含环境、来源、源表、程序和目标表。batch_id 用于快照身份，跨日重发保留事实 ID。table 节点显式填写 schema。

evidence.type 固定为 business_fact_program，sourceRecordId 指向同快照的 task.externalId。程序键源自 ProgramIdentity。单条事实保留 unknown 置信度，诊断只含贡献数、折叠深度上下界及有限 pipeline version 摘要。SQL、连接信息、原始证据和物理哈希留在引擎。输入顺序不影响序列化，重复事实行去重，同键冲突拒绝。

程序详图仍按 (source, program) 和 (program, target) 聚合读写关系。表级查询只走 business_fact_v1。共享 JOB 的 A→X、B→Y 导出两条事实和四条读写边；交换配对后事实 ID 与端点一起变化。raw_projected_edges 为事实数 × 3，semantic_dap_edges / dap_edges 是去重后的最终边数。

## 接入顺序和容量

先部署支持正式直边的 DAP，再使用 adapter v2 针对原范围导出完整包。快照 ID 含 adapter 版本，旧批次可重新导出。不要向旧消费者发布 v2 图。容量预检按完整 UTF-8 文件计数，包含尾部换行。

| 限制 | Toolkit / DAP 默认 | 部署覆盖 |
| --- | --- | --- |
| 节点 | 30,000 | --max-nodes / METADATA_MAX_LINEAGE_NODES |
| 边 | 75,000 | --max-edges / METADATA_MAX_LINEAGE_EDGES |
| 请求体 | 96 MiB | --max-body-bytes 取 metadata、ASGI、反代和外部网关限制的最小值 |

DAP metadata、ASGI 和示例 Nginx 分别默认 96、128、128 MiB。按目标部署选择预检参数；dry-run 的 capacity 行列出 used / limit，OVER 返回 2。接收端仍须 dry-run，413 表示超过有效限制。完整快照不能分块 replace。

兼容矩阵、原子重发与回退步骤见 [DAP 跨仓 ADR](https://github.com/0verme/data-asset-portal-community/blob/74e04c2/docs/lineage-business-facts-adr.md)。
