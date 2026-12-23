# T12 本机 Docker Kafka 验收

仅适用于 Windows Docker Desktop 的 Linux 引擎。在 P3 工作树根目录使用 PowerShell、Python 3.14 和已锁定的 uv 环境。测试只接受本机命名管道、固定容器身份、随机标签和 `127.0.0.1:39192`。不加载业务环境中的 Kafka 连接参数，不启动调价调度器。刊登客户端使用 Mock，测试要求查价及写价调用均为零。业务数据写入本机测试 MySQL 的随机库，需要先按根目录 `README.md` 第 1 节启动测试容器。

## 前置条件

- 本地已有 Compose 文件固定的 Apache Kafka 4.3.1 镜像，以及测试脚本中固定摘要的 Python 3.14 slim 镜像。启用前核对镜像来源。运行阶段禁止自动拉取。
- 临时应用容器通过标准输入接收当前代码的通知模块和合成事件，只读挂载虚拟环境中的 PyMySQL，不挂载代码仓库或 Docker 套接字。写暂存阶段禁用网络，补入阶段只加入测试 MySQL 容器的网络。
- 本轮独占项目名 `export2-p3-test`、本机端口和测试容器。发现已有项目时先确认归属，禁止复用别人的容器。测试会短时暂停该 Broker、在一次性组写入越界测试位置、删除并重建自己创建的输入 Topic。不要并行运行两轮。
- 容器名默认 `export2-p3-test-broker-1`，使用其他项目名启动时用 `P3_TEST_CONTAINER` 指定。归属仍由标签、镜像摘要和端口核对。
- 每轮通过新前缀标识资源。使用独立 PowerShell 会话运行以下命令。测试脚本对每个用例再追加随机后缀。关闭开关、缺少标签或外部地址均在 Kafka 连接前拒绝。

## 运行

```powershell
$engine = 'npipe:////./pipe/dockerDesktopLinuxEngine'
$composeArgs = @('compose','-p','export2-p3-test','-f','tests/kafka/compose.yaml')
$existing = docker --host $engine ps -aq --filter label=com.docker.compose.project=export2-p3-test
if ($LASTEXITCODE -ne 0 -or $existing) { throw 'Check existing project before proceeding' }
$env:P3_TEST_PREFIX = 'p3-' + [guid]::NewGuid().ToString('N').Substring(0,16)
$env:P3_TEST_ENDPOINT = '127.0.0.1:39192'
$env:P3_DOCKER_TEST = '1'
try {
    docker --host $engine @composeArgs config --quiet
    if ($LASTEXITCODE) { throw 'Invalid compose config' }
    docker --host $engine @composeArgs up -d --wait --pull never
    if ($LASTEXITCODE) { throw 'Broker unavailable' }
    uv run --offline --no-sync python -B -m unittest discover -s tests/kafka -p test_broker.py -v
    if ($LASTEXITCODE) { throw 'Acceptance failed' }
} finally {
    $id = docker --host $engine ps -q --filter "label=p3.test.owner=$env:P3_TEST_PREFIX" --filter label=com.docker.compose.project=export2-p3-test
    if ($id) { docker --host $engine stop $id }
    Remove-Item Env:P3_DOCKER_TEST, Env:P3_TEST_PREFIX, Env:P3_TEST_ENDPOINT
}
```

结束仅停止本轮 Broker。已停止的同名测试实例会阻止下一轮启动，重新运行前核对归属和保留要求。测试只回收它自己创建、标签匹配的临时通知卷。禁止清理共享卷或执行全局 prune。

## 验收证据

1. **首次位置与批量消费**。使用独立无订阅客户端逐分区读取边界，确认没有旧位置，只对新组写入测试清单并逐项回读。起点分别为 0、1、2。先入队 1 条，重启后投递 500 条。核对分区实际交付顺序、组提交位置、Lag、唯一任务数、每次取数总量及并行峰值。A 阻塞期间 B、C 都要完成提交。实际部署仍按根目录 README 双方人工签认。
2. **再均衡**。同组探针只加入组，不执行任务。通过 aiokafka 0.15.0 协调器的发送日志、异步任务身份和心跳响应匹配撤销窗口内证据，计入 Broker 返回的再均衡响应。核验组代次、10 秒排空预算、旧代提交时刻、Broker 回读及超时重投。撤销回调不要求发起 getmany。客户端日志格式变化须重新验证。
3. **故障与恢复**。缺失及越界位置应隔离，暂停 Broker 强制提交超时后核对组位置。子进程在入库后、提交前以 73 退出，使用同一测试库重启，重投只能命中 DUPLICATE。等待旧成员过期期间可能出现 JoinGroup 重试。
4. **死信与暂存**。先关闭测试生产者验证失败分区不推进，再通过真实本机 DLQ 和 P1 暂存回执完成提交。使用全新无网络应用容器重挂卷，验证首次补入一条、后续为零。缺少挂载时必须拒绝。单节点仅证明协议行为，不能证明多副本耐久性。
5. **来源隔离**。读取 Kafka TopicId 验证同名重建；运维登记模拟器换代后，旧来源配置应进入人工状态。新建测试组并初始化后，相同 Topic、Partition、Offset 的旧实例、新实例和另一环境可在同一测试库中保留三个独立事件。应用仍依赖外部受控登记，不会自动从 TopicId 推断审批或消费起点。

6. **拒绝启动**。`GuardTests` 不连接 Docker 和 Kafka，离线验证缺少开关、外部或非固定端点、前缀不合规时在任何 Docker 调用前拒绝；容器归属、镜像摘要、端口未仅绑定 loopback 或未运行时同样拒绝。

通过条件为全部 9 项测试（6 项 Broker 用例、3 项拒绝启动用例）实际执行、无跳过、无失败。公司鉴权、ACL、平台 HTTP 应答、和生产限额不在本轮范围。
