# Amazon 清货调价服务

本项目通过刊登系统 `/api/sp` 查询和修改单条 Amazon Listing 的 B2C 基础售价。数据平台提供目标价，监控预警平台记录运营确认，刊登系统负责 Amazon 侧鉴权和实际读写。

| 使用方式 | 如何开始 | 谁确认调价生效 |
|---|---|---|
| MCP 查价和试运行（默认） | 客户端连接 `/mcp`，调用查价或改价工具 | 调用内直接返回，不改价 |
| MCP 正式改价 | 启用工作流，调用改价工具并设置 `dry_run=false` | 一次请求当场返回改价成功或失败，最多等 50 秒，见第 6 节 |
| 后台异步任务（可选） | 通过 `PricingWorkflow.enqueue()` 保存已确认任务，启用工作流 | 工作流自动回查，可通过 HTTP 回传结论，见第 7 节 |
| Kafka 任务入口（默认关闭） | 完成第 9 节配置、逐分区初始化与签认后启用 | 与 MCP 共用调价服务及后台工作流 |

**正式改价都由后台执行。** Amazon 受理不代表生效，读到目标价且币种与预查一致后才算成功。

## 1. 安装与离线测试

在项目根目录使用 Python 3.14 或更高版本和 uv。首次同步依赖可能需要联网。

```powershell
uv sync --locked
```

测试分三档。刊登接口和回传接收端全部是本机模拟，不会真实改价。根目录的 `test_*.py` 是真实接口示例，请勿用它们代替离线测试。

**快速单测**　不需要数据库，几秒完成，适合改完解析、协议、消息校验后随手跑。

```powershell
uv run --offline --no-sync python -B -m unittest mcp_server/tests/test_listing.py mcp_server/tests/test_tools.py mcp_server/tests/test_sp_http.py mcp_server/tests/test_mq_contract.py mcp_server/tests/test_mq_events.py mcp_server/tests/test_mq_kafka.py mcp_server/tests/test_mq_partitions.py
```

**MySQL 集成测试**　需要本机测试用 MySQL 8.0.26 容器。首次使用先在项目根目录新建 `.env.mysql`（已被 Git 忽略），内容如下，密码自行生成。

```dotenv
PRICING_TEST_MYSQL_ROOT_PASSWORD=<自行生成>
PRICING_TEST_MYSQL_PASSWORD=<自行生成>
PRICING_TEST_MYSQL_HOST=127.0.0.1
PRICING_TEST_MYSQL_PORT=3307
PRICING_TEST_MYSQL_USER=pricing_test
```

```powershell
docker compose --env-file .env.mysql -f docker-compose.mysql.yml up -d
```

```powershell
uv run --offline --no-sync python -B -m unittest discover -s mcp_server/tests
```

**全量**　在上一档之外再跑下面四组。五组互不依赖，可以在不同终端同时执行。最后一组通过本机代理断开与 MySQL 的连接，验证故障期间不重复改价。

```powershell
uv run --offline --no-sync python -B -m unittest discover -s tests/support
```

```powershell
uv run --offline --no-sync python -B -m unittest discover -s tests/db
```

```powershell
uv run --offline --no-sync python -B -m unittest discover -s tests/pricing/db
```

```powershell
uv run --offline --no-sync python -B -m unittest discover -s tests/pricing/fault_injection
```

每个测试类自建一个随机名称的 `pricing_test_*` 库，结束后删除。测试账号只能访问这个前缀的库，并且拒绝与业务库指向同一个服务，所以不会碰到业务数据。以下测试耗时较长，按需运行：

| 目录 | 内容 |
|---|---|
| [tests/pricing](tests/pricing/README.md) | 500 条真实时钟压测、多条 MCP 正式改价同时到达、持久卷恢复 |
| [tests/perf](tests/perf/README.md) | 2000 条数据库容量、并发梯度和稳定性 |
| [tests/kafka](tests/kafka/README.md) | 本机 Kafka 协议验收 |
| [tests/e2e](tests/e2e/README.md) | Kafka 到 HTTP 回传的端到端演练，不需要真实 Kafka 和 Amazon |

`uv run` 默认会在运行前检查依赖并同步到 `uv.lock`，可能联网下载。`--no-sync` 跳过这一步，直接使用已经装好的 `.venv`；`--offline` 禁止联网。两者只影响依赖安装，与业务数据无关。首次使用、更新依赖或升级 Python 后，先执行 `uv sync --locked`，之后日常运行和测试都可以带 `--no-sync`。不带 `--no-sync` 也能运行，只是每次多一次检查，依赖缺失时会尝试联网安装。

## 2. 代码与文档入口

| 位置 | 维护范围 |
|---|---|
| `mcp_server/` | 服务启动、配置、鉴权、MCP 工具和本地管理命令 |
| `pricing/` | `listing.py` 解析报价，`service.py` 执行查价、提交与单次回查，`workflow.py` 调度后台任务，`operations.py` 处理人工核对 |
| `pricing/store.py`、`pricing/workflow_store.py` | 执行记录、任务状态、审计与恢复 |
| `pricing/db/`、`db/` | MySQL 连接池、事务、单活实例锁，建表脚本与初始化命令 |
| `integrations/sp_http.py`、`integrations/result_http.py` | 刊登系统 HTTP 调用、结果回传 |
| `config.py` | 共用 `SHOPS`、`MARKETPLACES` 映射，`UK` 归一为 `GB` |
| `sp_atomic_client.py` | 原始 HTTP 客户端示例，独立于 MCP 和后台工作流 |

本 README 随代码维护通用配置和操作说明。内部对接契约、联调记录及本机开发指引由团队单独管理，默认克隆不包含 `docs/` 和 `AGENTS.md`。请勿提交 `.env`、数据库、日志、真实凭证或内部接入地址。

## 3. 刊登系统 HTTP 接口

| 接口 | 入参 | 成功时的 `data` |
|---|---|---|
| `GET /api/sp/listings/{sku}` | 路径中的 Seller SKU 按单个路径段编码，查询参数为 `shop_code`、`marketplace_id` | `body` 包含 `summaries`、`attributes`、`issues` 等 |
| `POST /api/sp/price` | `shop_code`、`marketplace_id`、`sku`、正数 `new_price`、布尔值 `confirm: true` | `old_price`、`new_price`、`submissionId`、`status`、`issues` |

刊登服务使用独立的 `X-API-Key`。先检查 HTTP 200 和整数业务码 `code=0`，再判断业务结果。平台返回的 `msg` 可用于排查，分享前须脱敏。

1. **P1 预查**。从首个匹配站点或未标站点的 `ALL` / `B2C` 报价块读取 `our_price[0].schedule[0].value_with_tax` 和 `currency`。从站点摘要读取商品类型。试运行和已达到目标价时不发送 POST。
2. **P2 提交**。仅更新 B2C `our_price`，保留其他报价字段。`ACCEPTED` 加有效 `submissionId` 表示受理。提交超时或结果不明时保留原请求编号，避免重复写入。
3. **P3 回查**。重新 GET 同一 Listing。仅当报价错误明确关联本次提交时判拒，历史问题供诊断。提交编号用于关联回执。

## 4. 原始接口示例

运行前在进程环境或 `.env` 中设置已获准的 `SP_BASE_URL` 和 `SP_API_KEY`，两者都没有默认值，未设置时不会发出请求。核对示例顶部的店铺、Seller SKU 和站点。示例直接调用刊登服务，不经过 MCP 的读写开关、审批校验和幂等记录。

- `test_query_item.py` 查询 Listing 详情和现价。
- `test_modify_price_h1.py`、`test_modify_price_h4.py` 的仓库默认值为 `TO_STEP=1`，仅读价。**设为 2 或 3 会真实提交改价**，3 还会回查。执行前须获得明确授权并核对目标价。示例回查次数和间隔取自脚本内的 `POLL_TRIES` 和 `POLL_GAP`。

## 5. 运行前检查

- 核对服务地址、调用方、白名单、工作流开关及数据库名。每个库只运行一个持锁服务实例。已有待执行任务的数据库应与测试环境分开。
- 初次联调只启用读权限，保持 `MCP_WRITE_ENABLED=false` 和 `WORKFLOW_ENABLED=false`。即使只是 MCP 改价试运行，也需要写权限和审批信息。
- 查询失败时区分 MCP 鉴权、刊登服务业务码和平台返回的状态。曾出现 H1-A1 的 Listings 权限不足，遇到上游 403 应请刊登系统负责人核实授权，不能据此断定 SKU 已删除。

## 6. MCP Server

MCP 服务位于 `mcp_server/`。它通过现有刊登 HTTP 接口查价、提交和回查，暴露
`get_amazon_listing_price`、`update_amazon_listing_price` 两个 Tool。

启动前提供 `SP_BASE_URL`、`SP_API_KEY`、`MCP_CLIENT_ID`。启用 MCP 时还须提供 `MCP_CLIENT_TOKEN`。通过运行环境注入配置，凭证通过约定的安全渠道交付。

| 配置 | 用途 |
|---|---|
| `SP_BASE_URL`、`SP_API_KEY` | 刊登 HTTP 服务配置 |
| `MCP_CLIENT_ID`、`MCP_CLIENT_TOKEN` | 固定的平台 Client 标识和 Bearer 凭证 |
| `MCP_READ_ENABLED`、`MCP_WRITE_ENABLED` | 分别开放查询和改价，默认均为 `false` |
| `MCP_ALLOWED_SHOPS`、`MCP_ALLOWED_MARKETPLACES` | 逗号分隔的店铺别名和站点码，如 `H4-A1`、`GB` |
| `MCP_BIND_HOST`、`MCP_PORT` | 默认 `127.0.0.1` 与 `8012`，可通过环境配置覆盖 |
| `MCP_ALLOWED_HOSTS`、`MCP_ALLOWED_ORIGINS` | 逗号分隔的允许 Host 与 Origin。局域网联调配置实际访问的 `IP:端口`，浏览器来源按实际 Origin 配置 |
| `PRICING_MYSQL_HOST`、`PRICING_MYSQL_PORT`、`PRICING_MYSQL_USER`、`PRICING_MYSQL_PASSWORD`、`PRICING_MYSQL_DATABASE` | MySQL 8.0.26 连接。端口默认 3306，其余必填。每个库启动一个服务实例 |
| `PRICING_MYSQL_POOL_SIZE` | 连接池大小，默认 12。实例锁另占一条连接 |
| `PRICING_LOCAL_DIR` | 本机工作目录，默认 `.mcp_data`。存放回查互斥文件，未配置 `WORKFLOW_STATE_DIR` 时也存放试用故障日志 |
| `LOG_LEVEL` | 本项目模块的日志级别，默认 `INFO`，可选 `DEBUG`、`WARNING`、`ERROR`、`CRITICAL`，填错时拒绝启动 |
| `LOG_DIR` | 运行日志目录，默认 `PRICING_LOCAL_DIR` 下的 `logs`。容器部署时须挂到持久目录 |

全部配置项及默认值见 [.env.example](.env.example)。复制为 `.env` 后填写，`.env` 已被 Git 忽略。进程环境变量优先于 `.env`。

### 初始化数据库

首次使用前由数据库管理员建库，字符集为 `utf8mb4`，排序规则为 `utf8mb4_0900_bin`。

```sql
CREATE DATABASE <库名> CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
```

`apply` 建表，需要建表和建触发器的权限。服务端开启 binlog 时，还需要管理员设置 `log_bin_trust_function_creators=1`，或改用有 SUPER 权限的账号；不满足时命令会在建表前拒绝。命令可以重复执行，已是最新版本时不做任何改动。

建表语句不能回滚。如果中途因其他原因失败，之后的执行都会被拒绝。首次建表时库中还没有业务数据，删除该库重建即可；已有业务数据的库须人工核对后处理。

```powershell
uv run --no-sync python -m db.migrate apply
```

`verify` 只读，核对表结构版本和脚本校验值。成功退出码为 0，失败为 1。

```powershell
uv run --no-sync python -m db.migrate verify
```

服务启动时执行同样的核对，但不会自动建表，版本不一致就拒绝启动。运行账号只需要增删改查权限，建表账号可以分开。

### 启动服务

```powershell
uv run --no-sync python -m mcp_server
```

| 退出码 | 含义 | 处理 |
|---|---|---|
| 0 | 正常停止 | 无 |
| 一般为 143（Linux）或 3（Windows），日志有 `Shutting down` | 收到停止信号后正常退出 | 无 |
| 1 | 配置校验失败 | 按 `Invalid MCP configuration` 提示修正 |
| 3 | 启动失败，例如另一个实例持有锁、表结构版本不一致、持久目录不可用、端口被占用 | 查看错误日志，排除后再启动 |
| 75 | 运行中失去单活实例锁，已停止提交新的改价并退出 | 由服务管理器自动重启，启动恢复会接着处理未完成的任务 |

部署时让服务管理器在非 0 退出时重启，例如 Docker 的 `restart: on-failure`。

### 运行日志

日志只用于排查问题，不作为审计凭证，正式改价记录以 MySQL 为准。终端和 `LOG_DIR` 下的 `service.log` 内容相同，每条一行。文件满 20 MB 自动轮转为 `service-<日期>-<时间>.log`，保留最近 10 个。

```text
2026-12-24 11:03:45+08:00 INFO    mcp.call tool=update_amazon_listing_price request_id=REQ-001 client=platform shop=H4-A1 sku=DEMO-SKU-001 site=GB approval_id=APR-001 operator_id=OP-001 dry_run=false old=49.99 new=42.99 code=PRICE_UPDATE_CONFIRMED status=SUCCESS submission_id=SUB-001 reason=已回查确认目标价 cost_ms=11840
2026-12-24 11:05:12+08:00 WARNING pricing.outcome request_id=REQ-002 shop=H4-A1 sku=DEMO-SKU-002 site=GB target=42.99 status=REJECTED code=PRICE_CHANGED_SINCE_APPROVAL reason=现价已变化，请重新确认
2026-12-24 11:05:13+08:00 INFO    pricing.delivery request_id=REQ-002 status=DELIVERED attempts=1
```

| 模块 | 何时记录 |
|---|---|
| `mcp.call` | 每次 MCP 工具调用一行，含试运行、参数错误、权限不足、编号冲突、商品占用和未处理异常。没有请求编号时写 `request_id=-` |
| `pricing.outcome` | 异步任务的调价最终结果，存库成功后记录 |
| `pricing.delivery` | 异步任务的回传最终结果，存库成功后记录。人工补发会再记一行 |
| `pricing.late` | 已当场返回失败的改价后来生效时一行 ERROR。平台不会收到更正，需要核对，见第 8 节 |
| `pricing.upstream` | 刊登接口每次返回错误时一行，含阶段（`PRECHECK`、`SUBMIT`、`VERIFY`、`QUERY`）、HTTP 状态、错误码和脱敏后的说明。只供排查，不回传平台 |
| `uvicorn.*` 及其他模块 | 服务启停、HTTP 访问和异常 |

按请求编号查找，包含历史文件：

```powershell
Select-String -Path .mcp_data\logs\service*.log -Encoding utf8 -Pattern "REQ-001"
```

- 日志是北京时间。MySQL 的 `executions`、`execution_events` 是 UTC 时间，加 8 小时换算。`workflow_events` 是 Unix 秒，可用 `DATE_ADD('1970-01-01 08:00:00', INTERVAL event_at SECOND)` 换算。
- 异步任务的中间步骤不写日志，用 `python -m mcp_server.admin history <请求号>` 查看，刊登接口错误记为 `UPSTREAM` 事件。管理命令是独立进程，不写该日志文件，用它取消的任务只记录在 MySQL 中。
- 日志目录不可用或磁盘写满时，业务照常运行，日志仅输出到终端并告警。磁盘恢复后自动继续写入。启动时目录就不可用的，修复后需重启服务。
- 每个服务实例使用独立的 `LOG_DIR`。日志不含密码、Token 和刊登接口的完整响应。

客户端使用 Streamable HTTP 连接 `/mcp`，携带 `Authorization: Bearer <测试凭证>`。
查询需要店铺别名、Seller SKU 和站点。正式改价另须请求编号、确认记录、确认人、目标价字符串，
并显式设置 `dry_run=false`。运营确认后才发送正式请求。

普通查价参数示例使用演示 SKU。

```json
{"shop":"H4-A1","seller_sku":"DEMO-SKU-001","marketplace":"GB"}
```

`update_amazon_listing_price` 试运行参数示例如下。

```json
{"shop":"H4-A1","seller_sku":"DEMO-SKU-001","marketplace":"GB","request_id":"REQ-DEMO-001","approval_id":"APR-DEMO-001","operator_id":"OP-DEMO-001","new_price":"42.99","dry_run":true}
```

平台为每条调价任务生成唯一的 `request_id`。同一数据库内，正式改价和异步入队在写事务中共同检查编号归属。另一调用方使用相同编号会被拒绝。原调用方重投须保持业务参数一致，回查、回传和补发沿用原编号。试运行不占用编号。历史跨调用方重号需人工核对，系统不会自动合并或删除记录。

正式改价（`dry_run=false`）只请求一次，当场返回改价成功或失败。预查、提交、回查和异常处理由后台完成，请求最多等待 `REPLY_TIMEOUT_SECONDS`（默认 50 秒），得出结论就立即返回。须启用 `WORKFLOW_ENABLED`，否则返回 `SERVICE_NOT_READY`。调用方的请求超时设为 60 秒，同时在途不超过 40 条。

| 返回 | 含义 | 调用方处理 |
|---|---|---|
| `isError=false`，`status=SUCCESS` | 已读到目标价，或现价本来就等于目标价 | 显示成功 |
| `isError=true` | 改价没有完成，原因看 `code` 和 `message` | 显示失败，由运营重新发起 |
| JSON-RPC `error`、超时或连接中断 | 没有得到明确结果 | 按失败处理，由运营重新发起 |

等满时间仍没有结论时返回失败：

| `code` | 情况 | 之后 |
|---|---|---|
| `CANCELLED_BEFORE_SUBMISSION` | 还没提交，已取消，确定没有改价。常见原因是同时请求过多、同商品上一条未结束 | 可直接重新发起 |
| `PRICE_VERIFICATION_TIMEOUT` | 已提交但没有确认生效 | 后台继续回查，受理后最长 15 分钟，期间同商品的新请求会排队等待。之后又生效的，记录 `pricing.late` 日志 |

没有得到明确结果的请求（断线、数据库故障、服务重启）按同样的规则处理：没提交的取消，已提交的继续回查。

再次收到相同的 `request_id` 和参数时不等待：

| 上一次的情况 | 返回 |
|---|---|
| 仍在处理 | 失败，`LISTING_BUSY` |
| 已成功 | 同样的成功结果 |
| 没提交而取消，或查价连续失败（`UPSTREAM_READ_FAILED`、`UPSTREAM_RATE_LIMITED`、`UPSTREAM_AUTH_FAILED`），`retryable=true` | 用原编号重新执行，与第一次请求一样等待结果 |
| 其他失败，现价已等于目标价 | 成功，`PRICE_ALREADY_AT_TARGET` |
| 其他失败，现价不等于目标价 | 失败。需要用新的 `request_id` 和 `approval_id` 重新发起 |

开启 `RESULT_CALLBACK_ENABLED` 后，得出最终结论时还会向平台回传一次。当场返回失败、之后又生效的，回传内容为 `SUCCESS`，以回传为准。没提交而取消的、查价连续失败的不回传。

需要主动核对时，用查询工具传入原店铺、SKU、站点和 `request_id`。已有结论时返回与回传报文相同的内容，尚无结论时返回 `RESULT_NOT_READY`，不返回中间状态。旧版本直接提交、没有后台任务的记录仍按原方式回读一次报价。试运行在调用内返回结果，`VALIDATED` 表示通过。

局域网联调先按对方可访问的主机地址和端口配置读权限。确认测试标的、目标价和真实改价授权后再开启写权限。联调结束后关闭临时入口，正式部署使用 HTTPS。

### 测试库与业务库

执行记录、审批台账和异步任务都保存在 `PRICING_MYSQL_DATABASE` 指向的库中，用于幂等、防重复改价和回查恢复，不能随意清理或手改。联调、压测和手动试验使用独立的库，不与已有待执行任务的业务库混用。

| 用途 | 数据库 | 建议 |
|---|---|---|
| 日常服务和正式运行 | 业务库，写在部署环境或 `.env` | 保留数据，定期备份，每个库只启动一个服务实例 |
| 联调、验收、手动试验 | 单独的库，只在当前终端设置 | 试验后可整体删除 |
| 自动化测试 | 测试程序自建随机库，用 `PRICING_TEST_MYSQL_*` | 不需要手动建库 |

本机试验可以直接用测试容器。测试账号只能使用 `pricing_test_` 前缀的库，所以库名要带这个前缀。先在容器里建库，命令会提示输入 `.env.mysql` 中 `pricing_test` 账号的密码。

```powershell
docker exec -it pricing-mysql-test mysql -upricing_test -p -e "CREATE DATABASE pricing_test_local CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"
```

再打开一个终端，设置连接后依次执行初始化和启动。环境变量只对这个终端生效，不影响 `.env` 中的业务库。

```powershell
$env:PRICING_MYSQL_HOST = "127.0.0.1"
$env:PRICING_MYSQL_PORT = "3307"
$env:PRICING_MYSQL_USER = "pricing_test"
$env:PRICING_MYSQL_DATABASE = "pricing_test_local"
$env:PRICING_LOCAL_DIR = "D:\pricing_local_test"
$env:PRICING_MYSQL_PASSWORD = [Net.NetworkCredential]::new("", (Read-Host "pricing_test password" -AsSecureString)).Password
```

切换到测试库时注意以下几点：

- 测试库与业务库使用相同的 `SP_BASE_URL`、写开关和店铺白名单。`MCP_WRITE_ENABLED=true` 时，测试库中的正式请求同样会真实改价。联调只使用测试 SKU，并先确认目标价和授权。
- `PRICING_LOCAL_DIR`、`WORKFLOW_STATE_DIR`、`NOTICE_SPOOL_DIR`、`LOG_DIR` 不随数据库切换，要一并指向测试专用目录。两个库共用故障日志会让暂停状态串库。
- 初次联调保持 `WORKFLOW_ENABLED=false` 和 `KAFKA_ENABLED=false`。开启工作流后，服务启动会自动处理该库中待执行的任务，可能真实改价。
- 设置过这些变量的终端不要用来跑自动化测试，测试程序发现业务连接指向测试服务时会拒绝执行。
- 切回业务库时，在新终端启动即可。

验收结束后，需要保留的证据（执行记录、审批台账、受理回执）先导出，再删除测试库和测试目录。

## 7. 模拟异步调价与 HTTP 回传

模拟用例通过 `PricingWorkflow.enqueue` 提交一条已确认任务。在临时测试库和本机模拟 HTTP 服务上验证自动回查、最终结果回传及回执丢失后的重试。

```powershell
uv run --offline --no-cache --no-sync python -B -m unittest discover -s mcp_server/tests -p 'test_workflow*.py' -v
```

启动命令仍为 `uv run --no-sync python -m mcp_server`。默认只提供 MCP。以下为环境变量默认值，需由启动环境注入。完整清单见 [.env.example](.env.example)。

```dotenv
MCP_ENABLED=true
WORKFLOW_ENABLED=false
KAFKA_ENABLED=false
RESULT_CALLBACK_ENABLED=false
PRECHECK_RETRY_DELAYS=2,5,10
VERIFY_DELAYS=5,5,10,10,10,60
VERIFY_TIMEOUT_SECONDS=900
REPLY_TIMEOUT_SECONDS=50
RESULT_CALLBACK_URL=
RESULT_CALLBACK_TOKEN=
RESULT_RETRY_DELAYS=2,5,10
RESULT_SUCCESS_CODE=
RESULT_RETRY_CODES=
WORKFLOW_CONCURRENCY=10
SP_GET_RPS=5
SP_POST_RPS=2
RESULT_RPS=5
FAULT_5XX_THRESHOLD=5
FAULT_TIMEOUT_THRESHOLD=5
FAULT_PROBE_INTERVAL_SECONDS=30
FAULT_RECOVERY_SUCCESSES=2
FAULT_MAX_PAUSE_SECONDS=1800
WORKFLOW_STATE_DIR=
NOTICE_VOLUME_ID=
NOTICE_SOURCE_ID=
EXCEPTION_CALLBACK_ENABLED=false
EXCEPTION_CALLBACK_URL=
EXCEPTION_CALLBACK_TOKEN=
EXCEPTION_SUCCESS_CODE=
EXCEPTION_RETRY_CODES=
```

- 启用后台处理前核对刊登地址、数据库名和调用方。设置 `WORKFLOW_ENABLED=true` 后会执行该调用方已入队的到期任务，**可能正式改价**。须开启 MCP 读写权限并配置店铺、站点白名单。离线测试请使用上面的模拟命令。
- 后台与 MCP 共用调价服务，MCP 正式改价也写入同一个队列。模拟任务通过 `PricingWorkflow.enqueue` 入队。关闭 MCP 时不注册 /mcp 路由，仍启动 ASGI 进程并使用 MCP_CLIENT_ID 和相同授权配置。两个入口不能同时关闭。Kafka 配置、依赖和验收要求见第 9 节。
- 间隔单位均为秒。P1 首次失败后默认重试三次。P3 在受理后第 5、10、20、30、40 秒回查，之后按 `VERIFY_DELAYS` 的最后一个间隔重复，满 `VERIFY_TIMEOUT_SECONDS` 结束，到期前最后查一次，单次接口异常不结束任务。服务重启或数据库恢复时已到期的任务，先读一次价再下结论，多条同时到期时按读价限速依次错开。旧版本按较短窗口保存的任务，重启后补足到 `VERIFY_TIMEOUT_SECONDS`。`VERIFY_MAX_ATTEMPTS` 已停用，仍设置时拒绝启动。Kafka 任务的 P1 耗尽后，同编号重放只返回失败，重新执行需新编号，MCP 请求见第 6 节。P2 结果不明时只回查。
- 刊登服务以 HTTP 200 返回业务错误码时，按错误码处理。预查：10001、10002、70005 和店铺未启用（20001）直接失败，其他 20001、70001、10500 按 `PRECHECK_RETRY_DELAYS` 重试。提交：70001 且带 Amazon 明确拒绝信息时判拒绝，其余错误码一律进入回查，不重复提交。分类集中在 `pricing/upstream_codes.py`。
- 刊登平台限制改价接口每秒最多 2 次，`SP_POST_RPS` 大于 2 时拒绝启动。MCP 与后台共用这一额度，按先后顺序处理。Kafka 批量任务较多时，MCP 请求可能在 50 秒内排不上而被取消。
- HTTP 回传要求启用工作流并设置 RESULT_CALLBACK_ENABLED=true 和 RESULT_CALLBACK_URL，可选独立 Bearer Token。关闭回传时新结果记为 DISABLED，不自动补发。已有 PENDING 记录暂停，重新启用时恢复。正式接收协议待确认。
- 回传只在有最终结论时发送一次，失败重试和补发使用同一报文。MCP 请求中没提交而取消的、查价连续失败的已当场返回，不再回传。`status` 只有 `SUCCESS`（目标价已生效，或现价本来就等于目标价）和 `FAILED`，原因看 `code` 和 `message`。数据库、日志和运维命令仍显示内部状态。`FAILED` 也包括超时和接口故障，不代表 Amazon 明确拒绝，接收方不得据此自动重新改价。
- 模拟协议默认按 HTTP 2xx 确认。若接收端约定返回整数业务码，设置 `RESULT_SUCCESS_CODE` 后须同时满足 2xx 和 JSON 顶层整数 `code` 与配置相等。此模式下空响应（含 204）、非法 JSON、超过 64 KiB 或缺失整数码均记为 `INVALID_ACK`。仅 `RESULT_RETRY_CODES` 指定的逗号分隔业务失败码参与重试。超时、连接异常、HTTP 408、429 和 5xx 沿用有限退避。正式成功码、可重试码和去重方式待平台确认。

## 8. 本地异步任务管理

在服务机器上使用与工作流相同的配置和数据库。管理命令不会启动后台调度、执行启动恢复或提交改价。查询需要读权限，补发还需要写权限和启用回传。限制本机账号和数据库账号权限，`--operator` 用于审计，不提供身份认证。证据只填非敏感工单编号。

命令一览如下。每个命令的适用场景、前置条件、输出和退出码见 `docs/运维命令使用手册.md`。服务进程用 `python -m mcp_server` 启动，在其终端按 `Ctrl+C` 停止，这组命令不负责启停。

| 命令 | 读/写 | 用途 |
|---|---|---|
| `health` | 读 | 后台心跳、人工暂停、故障域和通知积压 |
| `kafka-status` | 读 | 最近一次 Kafka 健康快照 |
| `list <unfinished/unknown/failed/isolated/resolved/cancelled/late>` | 读 | 按类型列出任务，`--older-than` 单位为秒。`late` 为已当场返回失败、之后又生效的任务 |
| `history <请求号>` | 读 | 任务事件流水 |
| `pause` / `resume` | 写 | 暂停或恢复自动开始新的调价 |
| `cancel <请求号...>` | 写 | 取消尚未提交的任务 |
| `recheck <请求号>` | 读（发一次 GET） | 对已提交未确认的任务回读一次现价，包括已超时释放的任务 |
| `review <请求号>` | 写（只记事件） | 记录与证据一致的人工核实结论，不解锁商品 |
| `release <请求号>` | 写 | 释放旧版本留下的未决占用，原审批不能复用 |
| `resend <请求号>` | 写 | 补发一次失败的结果回传 |
| `exception-status/history/failed/resend` | 读/写 | 异常通知查询与补发，需设置 `NOTICE_SOURCE_ID` 或 `KAFKA_SOURCE_ID` |

```powershell
uv run --no-sync python -m mcp_server.admin health
uv run --no-sync python -m mcp_server.admin list unfinished --older-than 3600
uv run --no-sync python -m mcp_server.admin list unknown --older-than 3600
uv run --no-sync python -m mcp_server.admin list isolated
uv run --no-sync python -m mcp_server.admin list failed
uv run --no-sync python -m mcp_server.admin history REQ-001
```

时间字段为 Unix 秒，`--older-than` 单位为秒。健康检查退出码 0 表示正常，1 表示心跳缺失、超过 60 秒、已停或连续异常达到 3 次，2 表示命令失败。后台空闲时约每 5 秒更新心跳。异常隔离和回传失败写入日志。队列或故障日志不可用时，后台依次等待 2、5、10 秒。此后若仍为可恢复的数据库故障，每 30 秒重试一次。其他持续性错误会停止后台，需排查数据库及磁盘，恢复后重启服务。后台停止或故障日志不可用期间，MCP 正式改价返回 JSON-RPC 错误，不写入任务。

数据库错误分两类处理：

| 类别 | 例子 | 处理 |
|---|---|---|
| 可恢复 | 断连、死锁、锁等待超时、连接数或磁盘不足、只读切换、提交结果不确定 | 重新读取状态后重试。重试用完则隔离，约每 30 秒检查一次，数据库恢复后自动继续，并记录 `RESUMED`。首次隔离满 `FAULT_MAX_PAUSE_SECONDS`（默认 30 分钟）仍未恢复时，报 `INTERNAL_ERROR` 失败并释放商品 |
| 不可恢复 | 约束冲突、字段不存在、权限不足、数据损坏 | 立即隔离，不自动重试，约 30 秒内报 `INTERNAL_ERROR` 失败并释放商品。`history` 中的 `detail` 带 MySQL 错误码，例如 `OperationalError:3819`，据此排查原因 |

程序自身的异常与不可恢复的数据库错误处理相同。`INTERNAL_ERROR` 和 `SYSTEM_PAUSE_LIMIT` 的结果日志为 ERROR 级别，需要排查。任务内容损坏、无法读取时无法生成结论，只记一次 CRITICAL 日志并保持隔离，用 `list isolated` 查看后人工处理。

死锁和锁等待超时只影响当前任务，不会触发全局数据库熔断。自动恢复时退避从 2 秒重新计算，保留历史审计和业务重试次数。进入提交阶段时如果无法确认数据库是否保存成功，系统不会发出改价请求。该任务可能以 `FAILED` 结束，证据为 `UPSTREAM_NOT_DISPATCHED`，由平台用新的请求编号重新下发，原审批可以再用。

- 预查中断后，原执行者释放占用失败时会在同一请求再次执行前重试释放。等待其他执行者期间不消耗回查窗口。
- 已提交的任务按原编号恢复回查，保留已开始的回查次数和截止时间。核心执行已有最终结论时，直接保存该结论并安排回传，不再调用刊登接口。
- 已有待回传或待补发结果时，只使用原始结果。HTTP 已响应但本地保存失败时，同一进程优先重试保存。若此时进程退出，重启后可能再次发送相同结果，接收端需按调用方和原 `request_id` 去重。

### 核实未决结果

```powershell
uv run --no-sync python -m mcp_server.admin recheck REQ-001 --operator ops01
uv run --no-sync python -m mcp_server.admin list resolved
uv run --no-sync python -m mcp_server.admin review REQ-001 --operator ops01 --decision CONFIRMED --evidence TICKET-123
uv run --no-sync python -m mcp_server.admin release REQ-001 --operator ops01 --evidence TICKET-123
```

`recheck` 只对原执行发起 Listing GET，更新本地执行证据。只有金额与币种匹配，或存在可明确归因于本次提交的报价错误，才结束未决执行并释放占用。已自动释放的任务只返回本次读到的现价，状态不变。原始结论保留在 `original_status`，最新结论见 `execution_status`。`review` 记录与证据相符的 CONFIRMED、REJECTED 或 UNKNOWN，无法强制解锁。尚未约定更正协议，不自动向平台更正历史结论。

回查超时或接口故障累计超过上限时，系统报结果后自动释放商品，不需要人工操作，事件记录为 `RELEASE`、`RELEASED`、`AUTO`。执行状态保持未核实，原审批记为已消耗，系统不会自动重新改价。

`release` 只用于旧版本留下、仍占用商品的未决任务。它只接受回传结论为 UNKNOWN、执行仍为 SUBMITTED 或 UNKNOWN 并占用商品的任务，必须提供操作人和工单号，需要写权限。执行后释放该商品，后续调价可以继续提交。执行状态保持不变，原审批记为已消耗、不能复用，事件里记录 `RELEASE`，任务出现在 `list resolved` 中。

### 同一商品排队与限流上限

- 同一店铺、SKU、站点已有调价在途时，后到的队列任务每 2 秒重新检查一次，不消耗提交重试次数。前一条确认或拒绝后，后一条正常提交。
- 前一条是旧版本留下的 UNKNOWN 占用，旧版本直接提交的调价超过回查窗口仍未确认，或者前一条任务内容损坏、无法继续时，排队任务以 `FAILED`、`LISTING_LOCKED` 结束并回传。重放同一请求号只返回这一结论，不会提交。人工 `release` 后由平台重新下发。
- 服务端的 `Retry-After` 在刊登 GET 和 POST 上最多采纳 60 秒，在结果回传和异常通知上最多 300 秒，超出部分截断并记录告警。MCP 和运维命令等待共享请求额度最多 10 秒，超时返回可重试的 `UPSTREAM_RATE_LIMITED`。正式改价没有拿到 POST 额度时保留可重试的预查，不写入 SUBMITTING。

### 返回失败后又生效

已提交但 50 秒内没确认的改价，当场返回失败，之后仍可能生效。这时记录一行 `pricing.late` ERROR 日志，用 `list late` 查看全部记录。数据库故障时平台收到协议错误，或平台重复发送同一编号得到 `LISTING_BUSY`，之后生效的同样记录。重复发送时，如果第一次请求已正常收到成功，这条提醒可以忽略。未开启回传时平台不会收到更正，需要人工核对平台上的状态。运营再次发起同一目标价时，现价已等于目标价，直接返回成功，不会重复改价。

### 补发失败回传

```powershell
uv run --no-sync python -m mcp_server.admin resend REQ-001 --operator ops01
uv run --no-sync python -m mcp_server.admin history REQ-001
```

仅允许对 FAILED 回传发起单次补发。命令返回 RESEND_PENDING 代表已排队，需由启用回传的工作流发送。通过 history 查看 RESEND 事件的实际结果。补发只使用原始结果，即使后续人工回查改变了执行结论，也不会把历史 UNKNOWN 替换为新状态。操作前核对平台是否已收件及是否支持去重。

### 异常通知、持久卷与启动顺序

- `WORKFLOW_STATE_DIR` 为独立持久卷的绝对路径，须预先放置内容等于 `NOTICE_VOLUME_ID` 的 `.volume-id` 标记文件。故障日志和 P1 异常通知暂存写在此目录。未配置时仅用于本机试用，写在 `PRICING_LOCAL_DIR` 下的 `faults` 目录，启动时输出警告。正式部署必须配置。
- 启动时校验 `WORKFLOW_STATE_DIR` 和 `NOTICE_SPOOL_DIR`。目录不存在、标识不符、不可写，或者故障日志、暂存通知损坏时，拒绝启动，日志写明是哪个配置项、哪个目录、什么原因。损坏的文件保留原样，先人工核对再处理。不要用新建空目录的办法绕过，那会丢掉接口暂停状态和未补发的通知。运行中目录失效时服务不退出，停止消费并把就绪检查置为不可用。
- `NOTICE_SOURCE_ID` 标明部署环境，默认取 `KAFKA_SOURCE_ID`，均未配置时取 `MCP_CLIENT_ID`。启用 Kafka 时必须与 `KAFKA_SOURCE_ID` 相同，保证 P1 系统事件和 P3 消息异常由同一个发送器处理。
- `EXCEPTION_CALLBACK_ENABLED` 默认关闭。关闭时异常事件仍可靠保存，只是不外发。开启须启用工作流，并配置 `EXCEPTION_CALLBACK_URL`、`EXCEPTION_CALLBACK_TOKEN` 和整数 `EXCEPTION_SUCCESS_CODE`。只有 HTTP 2xx 且 JSON 顶层整数 `code` 等于成功码才算送达，`EXCEPTION_RETRY_CODES` 中的业务码按 2、5、10 秒重试，其余均转人工。正式协议见 `docs/HTTP异常通知对接扩展.md`，未经平台确认不要开启。
- 启动顺序：取得数据库实例锁 → 核对表结构版本和持久目录 → 启动恢复（仅持锁实例执行一次）→ 把两处暂存目录（`WORKFLOW_STATE_DIR` 与 Kafka 的 `NOTICE_SPOOL_DIR`）中未完成的通知按原 `event_id` 补入数据库 → 启动调价调度、独立结果回传、唯一的异常通知发送器，以及可选的 Kafka 消费。补入失败只记日志，不阻止启动，后续调度会继续补入。第二个实例取不到锁直接失败，不会执行恢复或启动发送器。
- 停止时先让 Kafka 停止消费并提交已确认进度，再取消各后台任务。进行中的 HTTP 请求在其线程内完成，不把取消视为改价未发生。
- `health` 额外输出 `fault_domains`（各接口域 OPEN 或 CLOSED，来自数据库中的故障事实镜像）和 `notice_backlog`（当前环境未发送的异常通知数量，按状态分组），不包含报文或凭证。异常通知查询和补发见 `exception-status`、`exception-failed`、`exception-history`、`exception-resend`。

## 9. Kafka 服务装配与运维

默认保持 `KAFKA_ENABLED=false`。启用工作流可能执行库内已有改价任务。
本阶段只用模拟刊登服务、临时数据库和隔离消息源验收。真实联调及生产启动另行授权。

### 配置与依赖

- 服务持有唯一数据库锁并完成一次启动恢复后，Kafka 和后台调价共用同一个工作流。Kafka 消息异常经 `build_app` 注入的 P1 通知入口（与异常通知发送器同一个 `NoticeStore`）保存到数据库或 `NOTICE_SPOOL_DIR`，P3 不另建通知存储或发送器；进程内只允许一个异常通知发送器。启动时持久卷核验失败则拒绝启动，运行中失效则不消费，监控保持可访问。正式异常 HTTP 协议尚未确认，`EXCEPTION_CALLBACK_ENABLED` 默认关闭，此时仅可靠保存并统计积压。
- `WORKFLOW_ENABLED=true`，启用 MCP 读写权限并配置授权店铺和站点。按需选择是否开放 MCP 路由。配置 `KAFKA_BOOTSTRAP_SERVERS`、`KAFKA_TOPIC`、`KAFKA_DLQ_TOPIC`、`KAFKA_GROUP_ID`、`KAFKA_SOURCE_ID`、`KAFKA_TOPIC_INSTANCE_ID`。输入与死信 Topic 分开，使用专用消费组。管理方须预建 Topic、禁止自动创建、核验容量和 ACL，DLQ 默认保留 30 天，仅授权人员可读，禁止自动重放。
- `KAFKA_SECURITY_PROTOCOL` 使用 SSL 或 SASL_SSL。按需指定 `KAFKA_CA_FILE`。SASL_SSL 通过运行环境注入 `KAFKA_SASL_MECHANISM`、`KAFKA_SASL_USERNAME` 和 `KAFKA_SASL_PASSWORD`。明文仅限 `KAFKA_LOCAL_TEST=true` 的本机隔离环境。
- `NOTICE_SPOOL_DIR` 使用预先配置的私有持久卷绝对路径，卷内 `.volume-id` 必须匹配 `NOTICE_VOLUME_ID`。禁止临时目录兜底。暂存仅用于异常通知，不能替代业务任务入库。
- `KAFKA_REGISTRATION_FILE` 指向独立受控的 UTF-8 签认记录，格式示例如下。分区号映射到首次批准的下一条位置。运行时只读登记，使用 Broker 已提交位置恢复。新增分区须单独签认。Topic 重建必须更新实例编号和登记，禁止沿用旧身份。

```json
{"source_id":"dev","topic_instance_id":"v1","topic":"prices","group_id":"pricing-test","offsets":{"0":41,"1":23}}
```

### 首次部署逐分区初始化

以下命令由 Kafka 管理人员在对应环境使用。停止该组所有实例并禁止自动拉起。核对集群、来源和权限，确认没有活动成员。先只读查询。

```bash
bin/kafka-consumer-groups.sh --bootstrap-server "$BROKERS" --command-config "$CFG" --group "$GROUP" --describe --state
bin/kafka-consumer-groups.sh --bootstrap-server "$BROKERS" --command-config "$CFG" --group "$GROUP" --describe
bin/kafka-get-offsets.sh --bootstrap-server "$BROKERS" --command-config "$CFG" --topic "$TOPIC" --time earliest
bin/kafka-get-offsets.sh --bootstrap-server "$BROKERS" --command-config "$CFG" --topic "$TOPIC" --time latest
```

双方逐分区核对积压、审批及历史执行，记录原位置、边界、目标、依据、核验人和时间。
`P` 是单个分区号。`NEXT` 是下一条应读位置，必须满足 beginning ≤ NEXT ≤ end。只预览当前分区。

```bash
bin/kafka-consumer-groups.sh --bootstrap-server "$BROKERS" --command-config "$CFG" --group "$GROUP" --reset-offsets --topic "${TOPIC}:${P}" --to-offset "$NEXT" --dry-run
```

单独取得写入授权后，复核组仍停机、预览分区及新位置完全一致且不会覆盖已有有效位置，再执行并立即回读。禁止将执行命令串入预览脚本。

```bash
bin/kafka-consumer-groups.sh --bootstrap-server "$BROKERS" --command-config "$CFG" --group "$GROUP" --reset-offsets --topic "${TOPIC}:${P}" --to-offset "$NEXT" --execute
bin/kafka-consumer-groups.sh --bootstrap-server "$BROKERS" --command-config "$CFG" --group "$GROUP" --describe
```

确认 CURRENT-OFFSET 等于 NEXT 并保存脱敏回执。逐一重复，全部核验后才启动。部分失败时保持停机，保留成功项。正常重启禁止重置。缺失或越界的分区暂停等人工处理，禁止自动选择 earliest 或 latest。

### 监控、故障与回退

启用 Kafka 时设置 `MONITORING_ENABLED=true` 和独立的 `MONITORING_TOKEN`。仅允许内部授权采集端通过 Bearer 请求头访问 `/health/live`、`/health/ready` 和 `/metrics`。运维必须采集 DEGRADED、UNAVAILABLE、恢复、Lag、暂停与通知积压，结合 Broker 心跳指标告警。部分故障仍返回就绪 200，外部故障不会使存活检查失败。使用 `python -m mcp_server.admin kafka-status` 只读检查最近快照及过期标记。

临时分区故障按 2、5、10、30 秒退避，全库故障暂停并探测恢复。鉴权、持久卷、登记或位置异常需人工核实，纠正后受控重启。停机先停止派发并有界排空，完成写入后释放锁。回退前核对在途提交和 UNKNOWN，先停消费，再按需隔离工作流。仅关闭 Kafka 不会取消已入队任务。禁止清库、回退 Offset 或启动不识别审批锁的旧版写入。
