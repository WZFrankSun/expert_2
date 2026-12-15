# export_1 — 对外调用 /api/sp 原子接口示例

纯对外客户端示例：**只经 HTTP 调刊登系统的两条原子接口**，不 import backend、
不自己换码、不碰凭证库。依赖仅 `requests`。给同事直接拷走改用。

> 与旧 `export/` 的区别：export 是自包含 SP-API 直连工具（proxy 通道限定）；
> export_1 调的是我们服务端封装好的规范能力，凭证/限流/审计全在服务端。

## 1. 文件

| 文件 | 作用 |
|---|---|
| `config.py` | 连接级常量：服务地址/钥匙 + `SHOPS` 店铺表 + `MARKETPLACES` 站点表 |
| `sp_atomic_client.py` | `AtomicClient`：X-API-Key 鉴权 + 查详情 + 改价 + 拿价/回查 |
| `test_query_item.py` | 查详情示例（只读，2 步；店铺/标的在脚本顶部） |
| `test_modify_price.py` | 改价闭环示例（P1/P2/P3；店铺/标的/目标价/选步/回查在脚本顶部） |

## 2. 配置与选店选站

连接级常量进 `config.py`，示例标的与流水线常量在各脚本顶部，两层不混。

| 常量 | 说明 |
|---|---|
| `BASE_URL` / `HTTP_TIMEOUT` | 生产公网 8504；本机联调可改 `http://127.0.0.1:8504` |
| `API_KEY` | 服务凭证（X-API-Key 头），从环境变量 `SP_API_KEY` 读取，管理员一系统一发、可撤销可轮换 |
| `SHOPS` | 店铺名 → shop_code（11 家：H1~H5 / S2~S4 / X1~X3），可经 `/api/shop/list` 核对 |
| `MARKETPLACES` | 站点码 → marketplaceId（15 站，按欧洲/北美/远东分组；另带 `UK`=`GB` 兼容别名） |

```python
# 脚本顶部精准入参, 不做默认推断:
SHOP_CODE = cfg.SHOPS["H4-A1"]            # 换店只改键名
MARKETPLACE_ID = cfg.MARKETPLACES['FR']   # 换站只改站点码
```

## 3. 接口规格（统一 `{code, msg, data}` 信封，code=0 成功）

| 接口 | 入参 | 返回 data |
|---|---|---|
| `GET /api/sp/listings/{sku}` | query: `shop_code`、`marketplace_id` | `body` = 平台原样 `summaries/attributes/productTypes/issues` |
| `POST /api/sp/price` | body: `shop_code`、`marketplace_id`、`sku`、`new_price`(>0)、`confirm:true` | `old_price/new_price/submissionId/status/issues` |

- **回查复用查详情**：平台无 submissionId 查询接口；改价异步生效，
  看 `body.summaries[].status` + `body.issues`(ERROR=被拒) + 现价判定。
- 改价仅替换 `our_price`，币种/audience/最低价等 offer 其余字段服务端保留；不补库存。
- 鉴权：仅 `X-API-Key` 服务凭证（无过期续期；仅 /api/sp 路由认，审计记钥匙映射名）；
  无凭证/无效钥匙 401。（服务端仍双轨：人用原 JWT Bearer 调试不受影响，本示例只走钥匙。）
- 护栏：`confirm` 非 true 服务端直接拒；改价写操作审计（字段级新旧价）。

## 4. 快速开始

```bash
cd export_1
pip install requests             # 唯一依赖
# config.py 的 API_KEY 从环境变量 SP_API_KEY 读取; 换系统找管理员发新钥匙
python test_query_item.py        # 只读冒烟
python test_modify_price.py      # 默认 TO_STEP=1 只拿价; 改 2/3 才真改价
```

## 5. 注意

- **生产 8504 需重启后才有 /api/sp 路由**（接口 2026-12-10 新建，待上线）；
  联调可把 BASE_URL 指临时端口实例。
- H1-A1 的 OMS 直回令牌缺 listings 权限（403），示例默认绑 H4-A1。
- 店铺/站点任何时候精准入参（`SHOPS` / `MARKETPLACES` 表），不给默认推断。
- 回查有限次（默认 3 次 × 2s），绝不无限轮询；改价提交即真实生效，
  `TO_STEP` 默认 1（只拿价）防误改，改 2/3 前核对脚本顶部 SKU/站点/目标价。
- 外部接口配额服务端已限流；同事侧不要并发猛打同店改价。

## 6. MCP Server

MCP 服务位于 `mcp_server/`。它通过现有刊登 HTTP 接口查价、提交和回查，暴露
`get_amazon_listing_price`、`update_amazon_listing_price` 两个 Tool。

```powershell
uv sync --locked
uv run --no-sync python -m unittest discover -s mcp_server/tests -v
uv run --no-sync python -m mcp_server
```

测试使用模拟刊登服务。以下配置由运行环境提供，测试凭证通过约定渠道交付。

| 配置 | 用途 |
|---|---|
| `SP_BASE_URL`、`SP_API_KEY` | 刊登 HTTP 服务配置 |
| `MCP_CLIENT_ID`、`MCP_CLIENT_TOKEN` | 固定的平台 Client 标识和 Bearer 凭证 |
| `MCP_READ_ENABLED`、`MCP_WRITE_ENABLED` | 分别开放查询和改价，默认均为 `false` |
| `MCP_ALLOWED_SHOPS`、`MCP_ALLOWED_MARKETPLACES` | 逗号分隔的店铺别名和站点码，如 `H4-A1`、`GB` |
| `MCP_BIND_HOST`、`MCP_PORT` | 默认 `127.0.0.1` 与 `8012`，可通过环境配置覆盖 |
| `MCP_ALLOWED_HOSTS`、`MCP_ALLOWED_ORIGINS` | 逗号分隔的允许 Host 与 Origin。局域网联调配置实际访问的 `IP:端口`，浏览器来源按实际 Origin 配置 |
| `MCP_DB_PATH` | SQLite 路径，默认 `.mcp_data/pricing.sqlite3`。每个数据库启动一个服务实例 |

客户端使用 Streamable HTTP 连接 `/mcp`，携带 `Authorization: Bearer <测试凭证>`。
查询需要店铺别名、Seller SKU 和站点。正式改价另须请求编号、确认记录、确认人、目标价字符串，
并显式设置 `dry_run=false`。运营确认后才发送正式请求。
请求受理后，用原 `request_id` 调用查询 Tool，直到读到目标价及预查币种。

局域网联调先按对方可访问的主机地址和端口配置读权限。确认测试标的、目标价和真实改价授权后再开启写权限。联调结束后关闭临时入口，正式部署使用 HTTPS。
