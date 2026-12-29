# Kafka 端到端模拟演练

用构造的商品数据和模拟的刊登、回传接口，走完整条链路：Kafka 消息 → 消费入库 → 查价、改价、回查 → HTTP 回传与异常通知。服务以真实进程运行（`python -m mcp_server`），Kafka 与 MySQL 是本机容器。不连接真实 Amazon、刊登系统或预警平台。

## 前置条件

- 本机测试 MySQL 已启动，`.env.mysql` 已就绪，见根目录 `README.md` 第 1 节。
- 本机 Kafka Broker 监听 `127.0.0.1:39192`，可用 `E2E_KAFKA_BROKER` 改地址。演练会显式设置全部业务变量，不使用 `.env` 中的地址和凭证，启动前核对刊登地址是本机回环地址。回查窗口从默认 15 分钟缩短为 1 分钟（`VERIFY_TIMEOUT_SECONDS=60`）。

启动 Broker。项目名用 `export2-e2e`，与 Broker 验收的 `export2-p3-test` 分开，两者共用同一端口，不能同时启动。

```powershell
$env:P3_TEST_PREFIX = 'p3-' + [guid]::NewGuid().ToString('N').Substring(0,16)
```

```powershell
docker compose -p export2-e2e -f tests/kafka/compose.yaml up -d --wait
```

结束后移除：

```powershell
docker compose -p export2-e2e -f tests/kafka/compose.yaml down
```

## 运行

```powershell
$env:E2E_DRILL = '1'
```

```powershell
uv run --offline --no-sync python -B -m unittest discover -s tests/e2e -v -k test_mixed_batch
```

不带 `-k` 时依次运行全部场景。每个场景使用随机的 Topic、消费组、数据库和目录，结束后清理。除 `test_broker_outage` 会暂停 Broker、必须单独运行外，其余场景可以在不同终端同时跑。

| 场景 | 验证内容 |
|---|---|
| `test_mixed_batch` | 正常、无需改价、查价失败、店铺未启用、拒绝、延迟生效、一直不生效、重复投递、坏消息混在一批，逐条核对结论、回传报文、死信和通知 |
| `test_crash_and_restart` | 处理中三次强制结束进程，重启后自动回查出结论，不重复改价，不残留商品占用 |
| `test_database_outage` | 数据库断开后服务以 75 退出、恢复前以 3 退出，恢复后继续 |
| `test_broker_outage` | 暂停 Broker，恢复后消费不丢不重 |
| `test_receiver_outage_and_manual_resend` | 接收端不可用、重试与人工补发，补发不触发改价 |
| `test_pause_cancel_and_resume` | 人工暂停、取消、恢复 |
| `test_bulk` | 批量压测，`E2E_BULK` 指定条数，默认 500 |

每个场景结束会输出一行 JSON：回传结论分布、失败原因码、改价次数、死信数、每秒请求峰值和耗时，`problems` 为空才算通过。

## 换成自己的商品数据

`catalog.py` 的 `normal(count, prefix)` 生成标准消息。把导出的 SKU、店铺、站点和目标价填进同样的字段即可。模拟刊登服务会按消息里的商品返回构造的现价，不需要真实现价。
