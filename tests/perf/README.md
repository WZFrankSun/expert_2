# 数据库容量与稳定性测试

真实 MySQL、真实调度器，外部接口用立即返回的进程内替身，并放宽外部限速。只衡量数据库和调度本身能多快，不代表端到端速度。端到端受改价 2 次/秒限制，见 [tests/pricing](../pricing/README.md)。每个用例使用随机测试库，结束后删除。

```powershell
uv run --offline --no-sync python -B -m unittest discover -s tests/perf -v -k CapacityTests.test_capacity
```

| 用例 | 内容 | 单独运行耗时 |
|---|---|---|
| `test_capacity` | 2000 个不同商品，并发 10。空库一轮；把历史放大到 5 万条后再一轮；保存关键查询的执行计划 | 约 12 分钟 |
| `test_gradient_15`、`test_gradient_20` | 2000 个不同商品，并发 15、20 | 各约 5 分钟 |
| `test_contention_15`、`test_contention_20` | 2000 条，一半集中在 200 个商品上，每个商品连续 5 条 | 各约 5 分钟 |
| `test_long_run` | 持续入队和处理，默认跳过，用 `PERF_STABILITY_MINUTES` 指定分钟数。入队速率 `PERF_STABILITY_RATE` 默认每秒 3 条，须低于处理能力，否则结束时会有积压 | 按设定 |

| 环境变量 | 默认 | 说明 |
|---|---|---|
| `PERF_TASKS` | 2000 | 每轮任务数 |
| `PERF_HISTORY` | 25 | 历史数据放大倍数 |
| `PERF_REPORT_DIR` | 无 | 保存每轮 JSON 结果的目录 |

测速度时独占机器、逐个运行；只核对数据正确性时可以同时跑。

每轮结束核对：零丢失、每条恰好改价一次并回传一次、审批各使用一次、同一商品没有同时在途、终态不被覆盖、没有残留的领取和占用。任何一项不符即失败。

结果和建议的验收标准见 `docs/MySQL迁移测试报告.md`。
