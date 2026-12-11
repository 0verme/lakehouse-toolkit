# 将 PostgreSQL / MySQL 目录同步到 DAP

采集在 Toolkit 进程中完成。DAP 只接收 [Asset Metadata Ingestion Contract v1.0](https://github.com/0verme/data-asset-portal-community/blob/main/docs/metadata-ingestion.md)，不连接源数据库。无需编写 SQL 或拼接 JSON。只对你有权采集及发布的数据库操作；表名、字段名和注释本身也可能是敏感信息。

## 配置并运行

从 Toolkit 根目录执行（Python 3.11+）：

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dap-catalog.txt
cp configs/dap-catalog.postgresql.example.yaml configs/dap-catalog.local.yaml
# MySQL 则复制 configs/dap-catalog.mysql.example.yaml
```

编辑本地 YAML：填写数据库主机、端口、数据库名、采集用户、明确的 `schemas` 和 DAP 根地址。从密钥管理器或当前 shell 设置 YAML 引用的 `DAP_SOURCE_PG_PASSWORD` / `DAP_SOURCE_MY_PASSWORD`、`DAP_USERNAME`、`DAP_PASSWORD`。不要把值放在 YAML、命令历史或 Git 中。DAP 登录账号需要 `metadata:write` 才能预演或同步。源库账号和 DAP 账号互不通用。

远端数据库默认校验 TLS 证书和主机名；私有 CA 配置 `source.ca_file`。模板中的 `tls: false` 仅用于隔离的 loopback 实例，非 loopback 不接受该值。DAP 远端必须为 HTTPS，默认使用系统/客户端的信任链（私有 CA 可通过 Requests 使用的 Python 信任库配置）；不会跟随重定向或读取代理/netrc 环境配置。确认 DAP 的 `PUBLIC_CATALOG_PROFILE` 符合披露策略，再同步真实注释。

```bash
python -m tools.integrations.sync_dap_catalog --config configs/dap-catalog.local.yaml check
python -m tools.integrations.sync_dap_catalog --config configs/dap-catalog.local.yaml preview
python -m tools.integrations.sync_dap_catalog --config configs/dap-catalog.local.yaml sync
```

- `check`：真实扫描源库并验证 DAP 登录；不调用写入端点，不证明账号有写权限。
- `preview`：把结果送到现有 API 的 `dryRun=true`，服务端验证契约及权限、返回计划；不持久化资产。它并不是离线命令。
- `sync`：同一 API 正式 upsert；再次执行应返回 `unchanged`，修改可采集属性返回 `update`。超时后用 `preview` 检查状态再重试，不盲目重发。
- 成功后在门户搜索表名或字段注释，打开结果进入资产详情。CLI 只输出计数、阶段和可操作的错误提示，不输出配置值、响应正文、会话或驱动异常。`401` 检查登录，`403` 检查 `metadata:write`，`422` 检查 DAP 契约（例如长度、字段重名、批量上限），`413` 缩小范围。每次是一批，没有自动拆批；当前 DAP 上限为 1,000 个资产、每资产 1,000 个字段、总计 10,000 个字段。

## 采集和权限边界

| 源库 | 最小授权与可见性 | 覆盖 |
| --- | --- | --- |
| PostgreSQL | 专用 LOGIN、目标库 `CONNECT`、选定 schema 的 `USAGE` 和默认 catalog 读权限；不授予业务表 `SELECT`。检查 `PUBLIC` 与继承权限，尤其是 `public` schema。Catalog 自身可能暴露跨 schema 的元数据，本工具额外强制配置 scope 和 schema `USAGE`，不把该检查当成数据库保密机制。 | 普通表、分区表、视图、物化视图、外部表；使用 `format_type`，识别真实主键（不含 INCLUDE 列）和分区父表的直接分区键列；不推断分区表达式。 |
| MySQL | `schemas` 必须仅包含 `database`。必须给专用账号直接授予目标 schema 级 `REFERENCES`（MySQL 默认 `partial_revokes=OFF` 时，使用如 ``GRANT REFERENCES ON `demo\_retail`.* TO ...`` 的精确授权；`ON` 时用字面库名），不授予业务查询或建表权限。采集时核验该授权；拒绝仅继承角色权限、表级或列级授权的配置，防止权限裁剪导致 DAP 把不可见字段误当成已删除。 | 普通表、可见视图；使用 `COLUMN_TYPE`，识别显式主键（不把 UNIQUE 当主键）。不推断分区表达式/键，不采集视图定义或 `VIEW` 占位注释。 |

仅执行固定、参数化的系统目录读取（MySQL 显式开启只读事务，PostgreSQL 连接默认只读），不查询任何业务表、视图或外部表的行，也不执行采样、统计、DDL 或自定义查询。两者都保留 schema、表和字段名、可用注释、类型、可空性、序号和主键；DAP 可能规范化类型显示（例如 `DECIMAL` → `NUMERIC`）。系统 schema 不可选，缺失/不可见的 schema 或整个范围无可见关系时停止。扫描范围不构成缺失表的删除证据；对已采集的表，完整字段清单由 DAP 按既有契约合并。没有单独的 schema 资产，不采集完整 DDL、列默认值、所有者、业务语义或血缘。

`source.type/name/namespace/instance` 是 DAP 来源标识：为逻辑源选择唯一、持久的值，不随地址、密码或扫描范围变化。资产 `externalId` 由精确 `database/schema/table` 路径确定，避免点号和大小写歧义，不依赖 OID；DAP 另将 `assetType` 纳入自然键。更名、迁库、改变资产类型或来源 ID 会产生新身份，不猜测重命名。此工具不发布 authoritative 快照，不删除任何缺失对象，也不写 Portal-owned 属性。

## 可复现样例（仅隔离环境）

```bash
export DAP_SOURCE_PG_PASSWORD="$(openssl rand -hex 24)"
export DAP_SOURCE_MY_PASSWORD="$(openssl rand -hex 24)"
bash tests/fixtures/dap_catalog/start.sh
TEST_DAP_CATALOG_FIXTURES=1 python -B -m unittest tests.test_dap_catalog -v
```

启动脚本使用 PostgreSQL 16 / MySQL 8.4 Docker 镜像、固定 loopback 端口 `55494` / `53394`，只在新容器创建合成零售库表，无业务数据行。另启动一套全新本地 DAP，模板的 DAP URL 是 `http://127.0.0.1:15094`（按需调整）。设置本地管理员凭据后：

```bash
for db in postgresql mysql; do
  for op in check preview sync sync; do
    python -m tools.integrations.sync_dap_catalog --config "configs/dap-catalog.$db.example.yaml" "$op" || exit 1
  done
done
```

预期 PostgreSQL 2 个资产 / 7 个字段、MySQL 2 个资产 / 6 个字段。两次 `sync` 依次为 `create=2` 和 `unchanged=2`。在浏览器搜索 `demo_pg_orders`、`商品退款未税金额`，分别打开 PG 订单表和 MySQL 退款表，核验数值类型、主键和列注释。后续 RAG 通过授权的 DAP 资产列表和 canonical 字段接口消费这 4 个资产，不把合成表结构当成真实用户数据。清理时只删除本次创建的两个 fixture 容器：`docker rm -fv dap894-source-pg dap894-source-my`。
