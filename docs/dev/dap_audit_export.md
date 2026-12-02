# DAP 离线审计发布

导出器读取正式 `lineage_issue`。程序身份沿用 environment、source_profile、program_name 的大小写。批次、时间、风险策略和处置均可变化，同一 detector 事实仍使用 `compute_lineage_issue_stable_key()` 的 SHA-256。分支身份补 branch_sink，节点或语句身份补 node_key，环身份补规范排序的 SCC 成员。演进可另行产生 LINEAGE_BRANCH_BROKEN。类型和证据语义见[审计词典](lineage_audit.md)与[策略说明](lineage_audit_policy.md)。

从仓库根目录执行，可通过 `--program` 选择单个程序。

```sh
python -m tools.integrations.export_dap_audit \
  --environment DEMO --source-profile demo_sql --dws-profile demo_fixture \
  --publication demo-audit-001 --generated-at 2026-12-02T03:00:00+08:00 \
  --output runtime/demo-audit.json
```

该工具按环境、来源、可选程序和固定 batch 读取 ACTIVE 行，在读取两端核对完整 FULL manifest。最多读取 50,001 行用于检查 50,000 行预算，超限整包失败。发布包上限 24 MiB。manifest 未就绪、范围不完整、采集失败或快照切换会生成带原因的空结果包并返回 2。参数、身份或容量校验失败返回 1。成功返回 0。导出文件保留私有发布决策，目录管理员在 DAP 侧显式审核授权。

审计地址只接受标识符或带序号的语句、查询块。表名须有 Schema。白名单只保留核验过的身份、策略字段、定位符及有界整数计数。原文、SQL、谓词常量、操作者和任意 evidence JSON 均不属于契约。当前 ACTIVE 仍可带 ACCEPTED、FALSE_POSITIVE 或 RESOLVED 处置。历史 inactive 记录与生命周期均标记 NOT_PROVIDED。

合成验收通过正式 SQLite 物化和离线读取。生成 DAP 零售样例及 FastAPI 验收见 [DAP P4a](https://github.com/0verme/data-asset-portal-community/issues/736)。真实 DWS/GaussDB、生产采集及内网日批尚未验收。

工具注册表默认禁用此手动导出。通过注册表启动时，参数可用 DAP_AUDIT_ENVIRONMENT、DAP_AUDIT_SOURCE_PROFILE、DAP_AUDIT_DWS_PROFILE、DAP_AUDIT_PUBLICATION、DAP_AUDIT_GENERATED_AT、DAP_AUDIT_OUTPUT 和可选的 DAP_AUDIT_PROGRAM 提供。

程序字段支持普通程序标识及 SVN provider 的 canonical 仓库相对 Python 文件身份，最长 512 个字符。SVN 身份可用于 --program 筛选，按原值核验稳定键。拒绝绝对路径、盘符、URL 和父目录跳转。发布仍默认私有，管理员需确认程序身份适合对外公开。
