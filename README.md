<p align="center">
  <h1 align="center">SQLiteWorker</h1>
  <p align="center">
    <strong>轻量级 SQLite 原生后台任务引擎</strong><br>
    <em>No Redis, No Celery, No Message Broker. Just a .db file.</em>
  </p>
  <p align="center">
    <a href="#-项目介绍">简体中文</a> &nbsp;|&nbsp;
    <a href="#-專案介紹">繁體中文</a> &nbsp;|&nbsp;
    <a href="#-project-introduction">English</a>
  </p>
  <p align="center">
    <img src="https://img.shields.io/badge/Python-3.9+-blue.svg" alt="Python 3.9+">
    <img src="https://img.shields.io/badge/License-MIT-green.svg" alt="MIT License">
    <img src="https://img.shields.io/badge/Status-Beta-yellow.svg" alt="Beta">
    <img src="https://img.shields.io/badge/Dependencies-click_only-orange.svg" alt="Zero compiled deps">
  </p>
</p>

---

# 简体中文

## 🎉 项目介绍

**SQLiteWorker** 是一个纯 Python 实现的轻量级后台任务引擎，它将任意 SQLite 数据库文件转变为功能完备的任务处理系统。无需 Redis、无需 Celery、无需任何外部消息中间件 —— 一切都运行在你已有的 `.db` 文件中。

### 解决什么痛点？

对于中小型应用来说，引入 Redis + Celery 这套组合拳往往显得过于沉重：

- 为了跑几个后台任务就要额外部署和维护 Redis 服务
- Celery 的配置复杂，学习曲线陡峭
- 在资源受限的环境（如小型 VPS、边缘设备）中，消息中间件的内存开销难以承受
- 开发阶段只想快速验证想法，却被基础设施搭建拖慢节奏

SQLiteWorker 的核心理念是：**如果你的应用已经用了 SQLite，为什么不让它顺手把后台任务也干了？**

### 差异化亮点

- **纯 Python 实现** —— 零编译依赖，`pip install` 即可使用，不挑平台不挑环境
- **内置 CLI 管理工具** —— 15+ 条命令覆盖队列查看、任务重放、指标监控等运维场景
- **装饰器驱动** —— `@job` 和 `@scheduled` 装饰器让任务注册像写普通函数一样简单
- **队列链式传递** —— 任务 A 完成后自动触发任务 B，构建流水线式工作流
- **Prometheus 指标导出** —— 原生兼容 Prometheus 格式，开箱即用的可观测性
- **跨进程通知** —— 利用 SQLite `PRAGMA data_version` 轮询实现零外部依赖的变更检测

### 灵感来源

SQLiteWorker 的设计灵感来源于近年来日益流行的 **SQLite-first 运动**。从 Litestream 到 Turso，越来越多的开发者和团队开始重新审视 SQLite 的能力边界。SQLiteWorker 正是这一理念的实践：用最简单的技术栈，解决最实际的问题。

---

## ✨ 核心特性

### 📋 持久化工作队列

- **优先级调度** —— 数值越大优先级越高，高优先级任务优先出队
- **自动重试与指数退避** —— 任务失败后按指数退避策略自动重试，避免雪崩
- **死信队列（DLQ）** —— 超过最大重试次数的任务自动转入死信队列，支持手动重放
- **延迟投递** —— 支持指定延迟时间后再将任务变为可执行状态
- **任务去重** —— 通过 `unique_key` 参数避免重复入队

### 📡 发布/订阅消息系统

- **临时消息** —— 支持 TTL 过期时间，过期后自动清理
- **持久化流** —— 每个消费者维护独立偏移量，重启后从上次位置继续消费
- **多消费者模型** —— 同一主题可被多个消费者独立订阅

### ⏰ 定时任务调度

- **Cron 表达式** —— 支持标准五段式 Cron 语法
- **Leader 选举** —— 多实例部署时自动选举 Leader，避免重复执行
- **动态管理** —— 支持运行时启用、禁用和移除调度规则

### 🔒 分布式锁与限流

- **命名锁** —— 基于 SQLite 表实现的分布式锁，支持 TTL 自动过期
- **令牌桶限流** —— 内置令牌桶算法，支持配置桶容量和填充速率
- **跨进程安全** —— 利用 SQLite 内置锁机制保证并发安全

### 🛠 CLI 管理工具

- **15+ 条命令** —— 覆盖队列管理、任务查看、死信处理、Cron 管理、锁管理、Pub/Sub、链式规则、指标查看等场景
- **环境变量配置** —— 通过 `SQLITEWORKER_DB` 环境变量指定数据库路径

### 🎯 装饰器驱动的任务发现

- **`@job` 装饰器** —— 将函数标记为任务处理器，自动注册到全局任务表
- **`@scheduled` 装饰器** —— 将函数标记为定时任务，同时注册处理器和 Cron 调度
- **自动加载** —— CLI 启动时自动发现并加载所有装饰器注册的任务

### 🔗 队列链式传递

- **自动触发** —— 源队列任务成功完成后自动向目标队列入队新任务
- **结果传递** —— 支持 `{result}` 占位符，将上游任务结果注入下游 payload
- **过滤规则** —— 可按处理器名称过滤，精确控制链式触发条件

### 📊 Prometheus 兼容指标导出

- **标准格式** —— 输出 Prometheus 文本 exposition 格式，可直接被 Prometheus 抓取
- **多维指标** —— 按队列和处理器名称分标签，支持细粒度监控
- **零依赖** —— 纯内存存储 + 文本渲染，无需额外依赖

### 🔄 跨进程通知

- **data_version 轮询** —— 利用 SQLite `PRAGMA data_version` 检测跨进程数据库变更
- **即时通知** —— 进程内变更通过回调立即触发，无需等待轮询周期
- **低开销** —— 轮询间隔可配置（默认 0.5 秒），CPU 占用极低

### 🧵 线程安全与并发

- **WAL 模式** —— 启用 Write-Ahead Logging，支持读写并发
- **原子出队** —— 利用 SQLite 事务保证任务出队的原子性
- **连接池** —— 每个线程独立数据库连接，避免竞争

---

## 🚀 快速开始

### 环境要求

- Python 3.9 及以上版本
- 无其他编译依赖

### 安装

```bash
pip install sqliteworker
```

### 快速上手

```python
from sqliteworker import SQLiteWorker

# 初始化引擎
worker = SQLiteWorker("jobs.db")

# 使用装饰器注册任务处理器
@worker.job(queue="emails")
def send_email(payload):
    print(f"Sending email to {payload['to']}")
    return {"status": "sent"}

# 入队一个任务
worker.enqueue("send_email", payload={"to": "user@example.com"}, queue="emails")

# 启动后台工作线程
worker.start_workers()
```

### CLI 使用示例

```bash
# 启动 Worker 进程
sqliteworker worker start --workers 4 --queues emails default

# 查看队列状态
sqliteworker queue stats

# 手动入队一个任务
sqliteworker enqueue send_email --queue emails --payload '{"to": "user@example.com"}'

# 查看死信队列
sqliteworker dead-letter list

# 查看 Prometheus 指标
sqliteworker metrics
```

---

## 📖 详细使用指南

### 队列管理

```python
from sqliteworker import SQLiteWorker

worker = SQLiteWorker("jobs.db")

# 创建自定义队列
worker.create_queue("emails", max_retries=5, retry_delay=10.0)

# 入队任务（支持优先级、延迟、重试配置）
job = worker.enqueue(
    handler_name="send_email",
    payload={"to": "user@example.com", "subject": "Hello"},
    queue="emails",
    priority=10,          # 优先级，数值越大越优先
    delay=60.0,           # 延迟 60 秒后执行
    max_retries=5,        # 最大重试次数
    retry_delay=30.0,     # 重试间隔（秒）
    timeout=300,          # 超时时间（秒），0 表示不限
    unique_key="email:user@example.com:hello",  # 去重键
)

# 查看队列统计
stats = worker.get_queue_stats("emails")
print(f"待处理: {stats.pending_jobs}, 运行中: {stats.running_jobs}, 已完成: {stats.completed_jobs}")

# 查看所有队列统计
all_stats = worker.get_all_stats()
```

### 发布/订阅

```python
# 发布消息
worker.publish("user_events", {"event": "signup", "user_id": 42})

# 发布临时消息（30 秒后过期）
worker.publish("notifications", {"msg": "Hello"}, ttl=30.0)

# 订阅并消费
worker.subscribe("user_events", "my_consumer")
messages = worker.consume("user_events", "my_consumer", max_messages=10)
for msg in messages:
    print(f"Event: {msg.payload}")
```

### 定时任务

```python
# 使用装饰器注册定时任务
@worker.scheduled(cron_expression="*/5 * * * *", name="cleanup")
def cleanup_task(payload):
    print("Running cleanup...")
    # 清理逻辑
```

```python
# 或通过 API 动态添加
worker.add_cron(
    name="daily_report",
    cron_expression="0 9 * * *",       # 每天早上 9 点
    handler_name="generate_report",
    payload={"format": "pdf"},
    queue_name="reports",
)
```

### 分布式锁与限流

```python
# 获取命名锁
if worker.acquire_lock("migration_lock", owner="worker-1", ttl=60.0):
    try:
        # 执行需要互斥的操作
        run_migration()
    finally:
        worker.release_lock("migration_lock", owner="worker-1")

# 令牌桶限流
if worker.consume_rate_limit("api_call", tokens=1.0):
    call_external_api()
else:
    print("触发限流，稍后重试")
```

### 队列链式传递

```python
# 方式一：入队时指定链式目标
worker.enqueue(
    handler_name="process_video",
    payload={"video_id": 123},
    queue="processing",
    chain_queue="notifications",
    chain_handler="notify_complete",
    chain_payload={"video_id": 123, "result": "{result}"},
)

# 方式二：添加全局链式规则
worker.add_chain_rule(
    source_queue="processing",
    dest_queue="notifications",
    dest_handler="notify_complete",
    dest_payload={"result": "{result}"},
    filter_handler="process_video",  # 可选：仅匹配特定处理器
)
```

### CLI 命令参考

| 命令 | 说明 |
|------|------|
| `sqliteworker worker start [-w N] [-q Q]` | 启动 Worker 线程 |
| `sqliteworker queue list` | 列出所有队列 |
| `sqliteworker queue stats [NAME]` | 查看队列统计 |
| `sqliteworker queue create NAME` | 创建新队列 |
| `sqliteworker queue delete NAME` | 删除队列 |
| `sqliteworker queue jobs NAME [-s STATUS]` | 查看队列中的任务 |
| `sqliteworker enqueue HANDLER [-q Q] [-p JSON]` | 手动入队任务 |
| `sqliteworker dead-letter list [-q Q]` | 查看死信队列 |
| `sqliteworker dead-letter retry ID` | 重试死信任务 |
| `sqliteworker dead-letter delete ID` | 删除死信任务 |
| `sqliteworker cron list` | 列出定时任务 |
| `sqliteworker cron add NAME EXPR HANDLER` | 添加定时任务 |
| `sqliteworker cron remove NAME` | 移除定时任务 |
| `sqliteworker cron enable/disable NAME` | 启用/禁用定时任务 |
| `sqliteworker lock list` | 查看活跃锁 |
| `sqliteworker lock cleanup` | 清理过期锁 |
| `sqliteworker pubsub topics` | 列出 Pub/Sub 主题 |
| `sqliteworker pubsub publish TOPIC [-p JSON]` | 发布消息 |
| `sqliteworker pubsub consume TOPIC CONSUMER` | 消费消息 |
| `sqliteworker chain list [-s Q]` | 列出链式规则 |
| `sqliteworker chain add SRC DST HANDLER` | 添加链式规则 |
| `sqliteworker chain remove ID` | 移除链式规则 |
| `sqliteworker metrics` | 查看 Prometheus 指标 |

### 指标端点

```python
# 获取 Prometheus 格式指标
metrics_output = worker.get_metrics()
print(metrics_output)
```

输出示例：

```
# HELP sw_jobs_enqueued_total Total number of jobs enqueued
# TYPE sw_jobs_enqueued_total counter
sw_jobs_enqueued_total{queue="emails",handler="send_email"} 42

# HELP sw_jobs_completed_total Total number of jobs completed successfully
# TYPE sw_jobs_completed_total counter
sw_jobs_completed_total{queue="emails",handler="send_email"} 38

# HELP sw_queue_depth_pending Number of pending jobs in queue
# TYPE sw_queue_depth_pending gauge
sw_queue_depth_pending{queue="emails"} 4
```

---

## 💡 设计思路与迭代规划

### 为什么选择纯 Python？

SQLiteWorker 的唯一运行时依赖是 `click`（用于 CLI），核心逻辑全部使用 Python 标准库实现。这意味着：

- **零编译依赖** —— 不需要 C 编译器，不依赖系统库，`pip install` 一条命令搞定
- **跨平台无忧** —— 无论 Linux、macOS 还是 Windows，行为完全一致
- **容器友好** —— 镜像体积极小，冷启动速度快
- **可审计** —— 所有代码都是纯 Python，排查问题无需深入 C 扩展

### 为什么选择 SQLite？

SQLite 是世界上部署最广泛的数据库引擎，但它常被低估。选择 SQLite 作为任务引擎的存储后端有充分理由：

- **单文件部署** —— 无需独立数据库服务，一个 `.db` 文件包含所有数据
- **ACID 事务** —— 任务状态变更的可靠性由数据库事务保证
- **零配置** —— 无需安装、无需用户名密码、无需端口管理
- **嵌入式运行** —— 作为应用的一部分运行，而非独立服务
- **WAL 模式** —— 支持并发读写，多进程/多线程安全访问

### 架构决策

- **WAL 模式** —— 启用 Write-Ahead Logging，允许读者和写者并发操作，避免锁竞争
- **data_version 轮询** —— 利用 SQLite 内置的 `PRAGMA data_version` 实现跨进程变更通知，无需外部消息通道
- **多线程模型** —— Worker 线程池处理任务，独立的 Cron 线程和 Cleanup 线程各司其职
- **原子出队** —— 使用 `UPDATE ... WHERE status = 'pending' ORDER BY priority DESC LIMIT 1` 配合事务实现原子出队

### 迭代规划

- **WebSocket 实时通知** —— 替代 data_version 轮询，实现更实时的任务状态推送
- **Web 管理面板** —— 可视化的队列监控、任务管理和指标仪表盘
- **多数据库支持** —— 支持将不同队列/主题分散到多个数据库文件
- **异步 API** —— 提供 `async/await` 接口，适配 ASGI 应用生态

---

## 📦 打包与部署指南

### 安装方式

```bash
# 通过 pip 安装（推荐）
pip install sqliteworker

# 通过 pipx 安装（仅使用 CLI 工具时推荐）
pipx install sqliteworker

# 从源码安装
git clone https://github.com/sqliteworker/sqliteworker.git
cd sqliteworker
pip install -e .
```

### Docker 使用

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY --from=builder /workspace/sqliteworker /app/sqliteworker
RUN pip install /app/sqliteworker
CMD ["sqliteworker", "worker", "start", "--db", "/data/jobs.db"]
```

### 集成到现有项目

```python
# 在你的 FastAPI / Flask / Django 项目中
from sqliteworker import SQLiteWorker

worker = SQLiteWorker("jobs.db")

# 注册任务处理器
@worker.job(queue="emails")
def send_email(payload):
    # 你的业务逻辑
    pass

# 在应用启动时启动 Worker
@app.on_event("startup")
def startup():
    worker.start_workers()

# 在应用关闭时停止 Worker
@app.on_event("shutdown")
def shutdown():
    worker.stop_workers()
```

### 生产部署建议

- **数据库文件位置** —— 将 `.db` 文件放在持久化存储上，避免容器重启后数据丢失
- **备份策略** —— 利用 SQLite 的在线备份 API 或直接复制文件（建议在低峰期进行）
- **监控** —— 接入 Prometheus 指标，监控队列深度、处理延迟和失败率
- **日志** —— 配置 Python logging 模块，将 SQLiteWorker 日志输出到文件或日志收集系统
- **环境变量** —— 通过 `SQLITEWORKER_DB` 环境变量统一管理数据库路径

---

## 🤝 贡献指南

我们欢迎任何形式的贡献！无论是提交 Bug 报告、改进文档还是贡献代码。

### 提交 Pull Request

1. Fork 本仓库
2. 创建特性分支：`git checkout -b feature/your-feature`
3. 提交变更：`git commit -m 'Add some feature'`
4. 推送分支：`git push origin feature/your-feature`
5. 提交 Pull Request

### 提交 Issue

- **Bug 报告** —— 请附上复现步骤、预期行为和实际行为，以及运行环境信息
- **功能建议** —— 请描述使用场景和期望的行为
- **使用问题** —— 请先查阅文档和已有 Issue，避免重复提问

### 开发环境搭建

```bash
git clone https://github.com/sqliteworker/sqliteworker.git
cd sqliteworker
pip install -e ".[dev]"
pytest
```

---

## 📄 开源协议说明

SQLiteWorker 采用 **MIT 协议** 开源。

MIT 协议是一种简洁宽松的开源许可证，它允许你：

- **自由使用** —— 在个人或商业项目中自由使用本软件
- **自由修改** —— 根据需要修改源代码
- **自由分发** —— 在原始协议下分发原始或修改后的版本
- **自由集成** —— 将本软件集成到闭源项目中

唯一的要求是：在所有副本或重要部分中保留版权声明和许可声明。详见 [LICENSE](LICENSE) 文件。

---

# 繁體中文

## 🎉 專案介紹

**SQLiteWorker** 是一個純 Python 實作的輕量級後台任務引擎，它將任意 SQLite 資料庫檔案轉變為功能完備的任務處理系統。無需 Redis、無需 Celery、無需任何外部訊息中介軟體 —— 一切都運作在你已有的 `.db` 檔案中。

### 解決什麼痛點？

對於中小型應用來說，引入 Redis + Celery 這套組合拳往往顯得過於沉重：

- 為了跑幾個後台任務就要額外部署和維護 Redis 服務
- Celery 的設定複雜，學習曲線陡峭
- 在資源受限的環境（如小型 VPS、邊緣裝置）中，訊息中介軟體的記憶體開銷難以承受
- 開發階段只想快速驗證想法，卻被基礎設施搭建拖慢節奏

SQLiteWorker 的核心理念是：**如果你的應用已經用了 SQLite，為什麼不讓它順手把後台任務也辦了？**

### 差異化亮點

- **純 Python 實作** —— 零編譯依賴，`pip install` 即可使用，不挑平台不挑環境
- **內建 CLI 管理工具** —— 15+ 條指令涵蓋佇列查看、任務重播、指標監控等維運場景
- **裝飾器驅動** —— `@job` 和 `@scheduled` 裝飾器讓任務註冊像寫普通函式一樣簡單
- **佇列鏈式傳遞** —— 任務 A 完成後自動觸發任務 B，建構流水線式工作流
- **Prometheus 指標匯出** —— 原生相容 Prometheus 格式，開箱即用的可觀測性
- **跨行程通知** —— 利用 SQLite `PRAGMA data_version` 輪詢實現零外部依賴的變更偵測

### 靈感來源

SQLiteWorker 的設計靈感來源於近年來日益流行的 **SQLite-first 運動**。從 Litestream 到 Turso，越來越多的開發者和團隊開始重新審視 SQLite 的能力邊界。SQLiteWorker 正是這一理念的實踐：用最簡單的技術棧，解決最實際的問題。

---

## ✨ 核心特性

### 📋 持久化工作佇列

- **優先級排程** —— 數值越大優先級越高，高優先級任務優先出列
- **自動重試與指數退避** —— 任務失敗後按指數退避策略自動重試，避免雪崩
- **死信佇列（DLQ）** —— 超過最大重試次數的任務自動轉入死信佇列，支援手動重播
- **延遲投遞** —— 支援指定延遲時間後再將任務變為可執行狀態
- **任務去重** —— 透過 `unique_key` 參數避免重複入列

### 📡 發布/訂閱訊息系統

- **臨時訊息** —— 支援 TTL 過期時間，過期後自動清理
- **持久化串流** —— 每個消費者維護獨立偏移量，重啟後從上次位置繼續消費
- **多消費者模型** —— 同一主題可被多個消費者獨立訂閱

### ⏰ 定時任務排程

- **Cron 表達式** —— 支援標準五段式 Cron 語法
- **Leader 選舉** —— 多實例部署時自動選舉 Leader，避免重複執行
- **動態管理** —— 支援執行期啟用、停用和移除排程規則

### 🔒 分散式鎖與限流

- **命名鎖** —— 基於 SQLite 表實作的分散式鎖，支援 TTL 自動過期
- **令牌桶限流** —— 內建令牌桶演算法，支援配置桶容量和填充速率
- **跨行程安全** —— 利用 SQLite 內建鎖機制保證並行安全

### 🛠 CLI 管理工具

- **15+ 條指令** —— 涵蓋佇列管理、任務查看、死信處理、Cron 管理、鎖管理、Pub/Sub、鏈式規則、指標查看等場景
- **環境變數配置** —— 透過 `SQLITEWORKER_DB` 環境變數指定資料庫路徑

### 🎯 裝飾器驅動的任務發現

- **`@job` 裝飾器** —— 將函式標記為任務處理器，自動註冊到全域任務表
- **`@scheduled` 裝飾器** —— 將函式標記為定時任務，同時註冊處理器和 Cron 排程
- **自動載入** —— CLI 啟動時自動發現並載入所有裝飾器註冊的任務

### 🔗 佇列鏈式傳遞

- **自動觸發** —— 來源佇列任務成功完成後自動向目標佇列入列新任務
- **結果傳遞** —— 支援 `{result}` 佔位符，將上游任務結果注入下游 payload
- **過濾規則** —— 可按處理器名稱過濾，精確控制鏈式觸發條件

### 📊 Prometheus 相容指標匯出

- **標準格式** —— 輸出 Prometheus 文字 exposition 格式，可直接被 Prometheus 抓取
- **多維指標** —— 按佇列和處理器名稱分標籤，支援細粒度監控
- **零依賴** —— 純記憶體儲存 + 文字渲染，無需額外依賴

### 🔄 跨行程通知

- **data_version 輪詢** —— 利用 SQLite `PRAGMA data_version` 偵測跨行程資料庫變更
- **即時通知** —— 行程內變更透過回呼立即觸發，無需等待輪詢週期
- **低開銷** —— 輪詢間隔可配置（預設 0.5 秒），CPU 佔用極低

### 🧵 執行緒安全與並行

- **WAL 模式** —— 啟用 Write-Ahead Logging，支援讀寫並行
- **原子出列** —— 利用 SQLite 交易保證任務出列的原子性
- **連線池** —— 每個執行緒獨立資料庫連線，避免競爭

---

## 🚀 快速開始

### 環境需求

- Python 3.9 及以上版本
- 無其他編譯依賴

### 安裝

```bash
pip install sqliteworker
```

### 快速上手

```python
from sqliteworker import SQLiteWorker

# 初始化引擎
worker = SQLiteWorker("jobs.db")

# 使用裝飾器註冊任務處理器
@worker.job(queue="emails")
def send_email(payload):
    print(f"Sending email to {payload['to']}")
    return {"status": "sent"}

# 入列一個任務
worker.enqueue("send_email", payload={"to": "user@example.com"}, queue="emails")

# 啟動後台工作執行緒
worker.start_workers()
```

### CLI 使用範例

```bash
# 啟動 Worker 行程
sqliteworker worker start --workers 4 --queues emails default

# 查看佇列狀態
sqliteworker queue stats

# 手動入列一個任務
sqliteworker enqueue send_email --queue emails --payload '{"to": "user@example.com"}'

# 查看死信佇列
sqliteworker dead-letter list

# 查看 Prometheus 指標
sqliteworker metrics
```

---

## 📖 詳細使用指南

### 佇列管理

```python
from sqliteworker import SQLiteWorker

worker = SQLiteWorker("jobs.db")

# 建立自訂佇列
worker.create_queue("emails", max_retries=5, retry_delay=10.0)

# 入列任務（支援優先級、延遲、重試配置）
job = worker.enqueue(
    handler_name="send_email",
    payload={"to": "user@example.com", "subject": "Hello"},
    queue="emails",
    priority=10,          # 優先級，數值越大越優先
    delay=60.0,           # 延遲 60 秒後執行
    max_retries=5,        # 最大重試次數
    retry_delay=30.0,     # 重試間隔（秒）
    timeout=300,          # 逾時時間（秒），0 表示不限
    unique_key="email:user@example.com:hello",  # 去重鍵
)

# 查看佇列統計
stats = worker.get_queue_stats("emails")
print(f"待處理: {stats.pending_jobs}, 運行中: {stats.running_jobs}, 已完成: {stats.completed_jobs}")

# 查看所有佇列統計
all_stats = worker.get_all_stats()
```

### 發布/訂閱

```python
# 發布訊息
worker.publish("user_events", {"event": "signup", "user_id": 42})

# 發布臨時訊息（30 秒後過期）
worker.publish("notifications", {"msg": "Hello"}, ttl=30.0)

# 訂閱並消費
worker.subscribe("user_events", "my_consumer")
messages = worker.consume("user_events", "my_consumer", max_messages=10)
for msg in messages:
    print(f"Event: {msg.payload}")
```

### 定時任務

```python
# 使用裝飾器註冊定時任務
@worker.scheduled(cron_expression="*/5 * * * *", name="cleanup")
def cleanup_task(payload):
    print("Running cleanup...")
    # 清理邏輯
```

```python
# 或透過 API 動態新增
worker.add_cron(
    name="daily_report",
    cron_expression="0 9 * * *",       # 每天早上 9 點
    handler_name="generate_report",
    payload={"format": "pdf"},
    queue_name="reports",
)
```

### 分散式鎖與限流

```python
# 取得命名鎖
if worker.acquire_lock("migration_lock", owner="worker-1", ttl=60.0):
    try:
        # 執行需要互斥的操作
        run_migration()
    finally:
        worker.release_lock("migration_lock", owner="worker-1")

# 令牌桶限流
if worker.consume_rate_limit("api_call", tokens=1.0):
    call_external_api()
else:
    print("觸發限流，稍後重試")
```

### 佇列鏈式傳遞

```python
# 方式一：入列時指定鏈式目標
worker.enqueue(
    handler_name="process_video",
    payload={"video_id": 123},
    queue="processing",
    chain_queue="notifications",
    chain_handler="notify_complete",
    chain_payload={"video_id": 123, "result": "{result}"},
)

# 方式二：新增全域鏈式規則
worker.add_chain_rule(
    source_queue="processing",
    dest_queue="notifications",
    dest_handler="notify_complete",
    dest_payload={"result": "{result}"},
    filter_handler="process_video",  # 可選：僅匹配特定處理器
)
```

### CLI 指令參考

| 指令 | 說明 |
|------|------|
| `sqliteworker worker start [-w N] [-q Q]` | 啟動 Worker 執行緒 |
| `sqliteworker queue list` | 列出所有佇列 |
| `sqliteworker queue stats [NAME]` | 查看佇列統計 |
| `sqliteworker queue create NAME` | 建立新佇列 |
| `sqliteworker queue delete NAME` | 刪除佇列 |
| `sqliteworker queue jobs NAME [-s STATUS]` | 查看佇列中的任務 |
| `sqliteworker enqueue HANDLER [-q Q] [-p JSON]` | 手動入列任務 |
| `sqliteworker dead-letter list [-q Q]` | 查看死信佇列 |
| `sqliteworker dead-letter retry ID` | 重試死信任務 |
| `sqliteworker dead-letter delete ID` | 刪除死信任務 |
| `sqliteworker cron list` | 列出定時任務 |
| `sqliteworker cron add NAME EXPR HANDLER` | 新增定時任務 |
| `sqliteworker cron remove NAME` | 移除定時任務 |
| `sqliteworker cron enable/disable NAME` | 啟用/停用定時任務 |
| `sqliteworker lock list` | 查看活躍鎖 |
| `sqliteworker lock cleanup` | 清理過期鎖 |
| `sqliteworker pubsub topics` | 列出 Pub/Sub 主題 |
| `sqliteworker pubsub publish TOPIC [-p JSON]` | 發布訊息 |
| `sqliteworker pubsub consume TOPIC CONSUMER` | 消費訊息 |
| `sqliteworker chain list [-s Q]` | 列出鏈式規則 |
| `sqliteworker chain add SRC DST HANDLER` | 新增鏈式規則 |
| `sqliteworker chain remove ID` | 移除鏈式規則 |
| `sqliteworker metrics` | 查看 Prometheus 指標 |

### 指標端點

```python
# 取得 Prometheus 格式指標
metrics_output = worker.get_metrics()
print(metrics_output)
```

輸出範例：

```
# HELP sw_jobs_enqueued_total Total number of jobs enqueued
# TYPE sw_jobs_enqueued_total counter
sw_jobs_enqueued_total{queue="emails",handler="send_email"} 42

# HELP sw_jobs_completed_total Total number of jobs completed successfully
# TYPE sw_jobs_completed_total counter
sw_jobs_completed_total{queue="emails",handler="send_email"} 38

# HELP sw_queue_depth_pending Number of pending jobs in queue
# TYPE sw_queue_depth_pending gauge
sw_queue_depth_pending{queue="emails"} 4
```

---

## 💡 設計思路與迭代規劃

### 為什麼選擇純 Python？

SQLiteWorker 的唯一執行期依賴是 `click`（用於 CLI），核心邏輯全部使用 Python 標準函式庫實作。這意味著：

- **零編譯依賴** —— 不需要 C 編譯器，不依賴系統函式庫，`pip install` 一條指令搞定
- **跨平台無憂** —— 無論 Linux、macOS 還是 Windows，行為完全一致
- **容器友善** —— 映像檔體積極小，冷啟動速度快
- **可稽核** —— 所有程式碼都是純 Python，排查問題無需深入 C 擴充

### 為什麼選擇 SQLite？

SQLite 是世界上部署最廣泛的資料庫引擎，但它常被低估。選擇 SQLite 作為任務引擎的儲存後端有充分理由：

- **單檔案部署** —— 無需獨立資料庫服務，一個 `.db` 檔案包含所有資料
- **ACID 交易** —— 任務狀態變更的可靠性由資料庫交易保證
- **零配置** —— 無需安裝、無需使用者名稱密碼、無需連接埠管理
- **嵌入式運作** —— 作為應用的一部分運作，而非獨立服務
- **WAL 模式** —— 支援並行讀寫，多行程/多執行緒安全存取

### 架構決策

- **WAL 模式** —— 啟用 Write-Ahead Logging，允許讀者和寫者並行操作，避免鎖競爭
- **data_version 輪詢** —— 利用 SQLite 內建的 `PRAGMA data_version` 實現跨行程變更通知，無需外部訊息通道
- **多執行緒模型** —— Worker 執行緒池處理任務，獨立的 Cron 執行緒和 Cleanup 執行緒各司其職
- **原子出列** —— 使用 `UPDATE ... WHERE status = 'pending' ORDER BY priority DESC LIMIT 1` 搭配交易實現原子出列

### 迭代規劃

- **WebSocket 即時通知** —— 替代 data_version 輪詢，實現更即時的任務狀態推送
- **Web 管理面板** —— 視覺化的佇列監控、任務管理和指標儀表板
- **多資料庫支援** —— 支援將不同佇列/主題分散到多個資料庫檔案
- **非同步 API** —— 提供 `async/await` 介面，適配 ASGI 應用生態

---

## 📦 打包與部署指南

### 安裝方式

```bash
# 透過 pip 安裝（推薦）
pip install sqliteworker

# 透過 pipx 安裝（僅使用 CLI 工具時推薦）
pipx install sqliteworker

# 從原始碼安裝
git clone https://github.com/sqliteworker/sqliteworker.git
cd sqliteworker
pip install -e .
```

### Docker 使用

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY --from=builder /workspace/sqliteworker /app/sqliteworker
RUN pip install /app/sqliteworker
CMD ["sqliteworker", "worker", "start", "--db", "/data/jobs.db"]
```

### 整合到現有專案

```python
# 在你的 FastAPI / Flask / Django 專案中
from sqliteworker import SQLiteWorker

worker = SQLiteWorker("jobs.db")

# 註冊任務處理器
@worker.job(queue="emails")
def send_email(payload):
    # 你的業務邏輯
    pass

# 在應用啟動時啟動 Worker
@app.on_event("startup")
def startup():
    worker.start_workers()

# 在應用關閉時停止 Worker
@app.on_event("shutdown")
def shutdown():
    worker.stop_workers()
```

### 生產部署建議

- **資料庫檔案位置** —— 將 `.db` 檔案放在持久化儲存上，避免容器重啟後資料遺失
- **備份策略** —— 利用 SQLite 的線上備份 API 或直接複製檔案（建議在低峰期進行）
- **監控** —— 接入 Prometheus 指標，監控佇列深度、處理延遲和失敗率
- **日誌** —— 配置 Python logging 模組，將 SQLiteWorker 日誌輸出到檔案或日誌收集系統
- **環境變數** —— 透過 `SQLITEWORKER_DB` 環境變數統一管理資料庫路徑

---

## 🤝 貢獻指南

我們歡迎任何形式的貢獻！無論是提交 Bug 回報、改進文件還是貢獻程式碼。

### 提交 Pull Request

1. Fork 本倉庫
2. 建立特性分支：`git checkout -b feature/your-feature`
3. 提交變更：`git commit -m 'Add some feature'`
4. 推送分支：`git push origin feature/your-feature`
5. 提交 Pull Request

### 提交 Issue

- **Bug 回報** —— 請附上重現步驟、預期行為和實際行為，以及執行環境資訊
- **功能建議** —— 請描述使用場景和期望的行為
- **使用問題** —— 請先查閱文件和已有 Issue，避免重複提問

### 開發環境搭建

```bash
git clone https://github.com/sqliteworker/sqliteworker.git
cd sqliteworker
pip install -e ".[dev]"
pytest
```

---

## 📄 開源協議說明

SQLiteWorker 採用 **MIT 協議** 開源。

MIT 協議是一種簡潔寬鬆的開源許可證，它允許你：

- **自由使用** —— 在個人或商業專案中自由使用本軟體
- **自由修改** —— 根據需要修改原始碼
- **自由分發** —— 在原始協議下分發原始或修改後的版本
- **自由整合** —— 將本軟體整合到閉源專案中

唯一的要求是：在所有副本或重要部分中保留版權聲明和許可聲明。詳見 [LICENSE](LICENSE) 檔案。

---

# English

## 🎉 Project Introduction

**SQLiteWorker** is a lightweight, pure-Python background job engine that turns any SQLite database into a full-featured task processing system. No Redis, no Celery, no external message broker required -- everything runs inside your existing `.db` file.

### The Problem It Solves

For small and medium-sized applications, spinning up Redis + Celery is often overkill:

- Deploying and maintaining a Redis server just to run a few background jobs
- Celery's complex configuration and steep learning curve
- Message broker memory overhead in resource-constrained environments (small VPS, edge devices)
- Infrastructure setup slowing down the development feedback loop

SQLiteWorker's core philosophy: **if your app already uses SQLite, why not let it handle background jobs too?**

### Differentiation Highlights

- **Pure Python** -- zero compiled dependencies, `pip install` and go, works everywhere
- **Built-in CLI** -- 15+ commands covering queue inspection, job replay, metrics monitoring, and more
- **Decorator-driven** -- `@job` and `@scheduled` decorators make task registration as simple as writing a function
- **Queue chaining** -- Job A completes and automatically triggers Job B, enabling pipeline-style workflows
- **Prometheus metrics export** -- native Prometheus-compatible format, observability out of the box
- **Cross-process notification** -- leverages SQLite `PRAGMA data_version` polling for zero-dependency change detection

### Inspiration

SQLiteWorker draws inspiration from the growing **SQLite-first movement**. From Litestream to Turso, more developers and teams are re-evaluating what SQLite can do. SQLiteWorker puts this philosophy into practice: solve real problems with the simplest possible tech stack.

---

## ✨ Core Features

### 📋 Durable Work Queues

- **Priority scheduling** -- higher numeric values are processed first
- **Automatic retries with exponential backoff** -- failed jobs retry automatically with increasing delays to prevent cascading failures
- **Dead-letter queue (DLQ)** -- jobs exceeding max retries are automatically moved to the DLQ, with manual replay support
- **Delayed delivery** -- schedule jobs to become available after a specified delay
- **Job deduplication** -- prevent duplicate enqueues via the `unique_key` parameter

### 📡 Pub/Sub Messaging

- **Ephemeral messages** -- support configurable TTL, with automatic cleanup after expiration
- **Durable streams** -- each consumer maintains an independent offset, resuming from the last read position after restart
- **Multi-consumer model** -- multiple consumers can independently subscribe to the same topic

### ⏰ Cron Scheduling

- **Cron expressions** -- standard five-field cron syntax
- **Leader election** -- automatic leader election in multi-instance deployments to prevent duplicate execution
- **Dynamic management** -- enable, disable, and remove schedules at runtime

### 🔒 Distributed Locks & Rate Limiting

- **Named locks** -- distributed locks backed by SQLite tables with automatic TTL expiration
- **Token bucket rate limiting** -- built-in token bucket algorithm with configurable capacity and refill rate
- **Cross-process safety** -- leverages SQLite's built-in locking for concurrent access safety

### 🛠 CLI Management Tool

- **15+ commands** -- covering queue management, job inspection, dead-letter handling, cron management, lock management, pub/sub, chain rules, and metrics
- **Environment variable configuration** -- specify the database path via the `SQLITEWORKER_DB` environment variable

### 🎯 Decorator-Based Worker Discovery

- **`@job` decorator** -- mark a function as a job handler, automatically registered in the global job registry
- **`@scheduled` decorator** -- mark a function as a scheduled task, registering both the handler and cron schedule
- **Auto-loading** -- CLI automatically discovers and loads all decorator-registered tasks on startup

### 🔗 Queue Chaining

- **Automatic triggering** -- successful completion in a source queue automatically enqueues a new job in the destination queue
- **Result passing** -- supports the `{result}` placeholder to inject upstream job results into downstream payloads
- **Filter rules** -- filter by handler name for precise control over chain trigger conditions

### 📊 Prometheus-Compatible Metrics Export

- **Standard format** -- outputs Prometheus text exposition format, directly scrapable by Prometheus
- **Multi-dimensional metrics** -- labeled by queue and handler name for fine-grained monitoring
- **Zero dependencies** -- pure in-memory storage + text rendering, no additional packages required

### 🔄 Cross-Process Notification

- **data_version polling** -- detects cross-process database changes via SQLite's `PRAGMA data_version`
- **Instant notification** -- in-process changes trigger callbacks immediately without waiting for the next poll cycle
- **Low overhead** -- configurable poll interval (default 0.5s) with minimal CPU usage

### 🧵 Thread Safety & Concurrency

- **WAL mode** -- enables Write-Ahead Logging for concurrent read/write access
- **Atomic dequeue** -- SQLite transactions guarantee atomic job dequeue operations
- **Connection-per-thread** -- each worker thread gets its own database connection to avoid contention

---

## 🚀 Quick Start

### Requirements

- Python 3.9+
- No other compiled dependencies

### Installation

```bash
pip install sqliteworker
```

### Quick Example

```python
from sqliteworker import SQLiteWorker

# Initialize the engine
worker = SQLiteWorker("jobs.db")

# Register a handler using the decorator
@worker.job(queue="emails")
def send_email(payload):
    print(f"Sending email to {payload['to']}")
    return {"status": "sent"}

# Enqueue a job
worker.enqueue("send_email", payload={"to": "user@example.com"}, queue="emails")

# Start processing (background threads)
worker.start_workers()
```

### CLI Usage Examples

```bash
# Start the worker process
sqliteworker worker start --workers 4 --queues emails default

# View queue statistics
sqliteworker queue stats

# Manually enqueue a job
sqliteworker enqueue send_email --queue emails --payload '{"to": "user@example.com"}'

# View the dead-letter queue
sqliteworker dead-letter list

# View Prometheus metrics
sqliteworker metrics
```

---

## 📖 Detailed Usage Guide

### Queue Management

```python
from sqliteworker import SQLiteWorker

worker = SQLiteWorker("jobs.db")

# Create a custom queue
worker.create_queue("emails", max_retries=5, retry_delay=10.0)

# Enqueue a job (with priority, delay, and retry configuration)
job = worker.enqueue(
    handler_name="send_email",
    payload={"to": "user@example.com", "subject": "Hello"},
    queue="emails",
    priority=10,          # Higher values = higher priority
    delay=60.0,           # Wait 60 seconds before processing
    max_retries=5,        # Maximum retry attempts
    retry_delay=30.0,     # Delay between retries (seconds)
    timeout=300,          # Execution timeout (seconds), 0 = unlimited
    unique_key="email:user@example.com:hello",  # Deduplication key
)

# Get queue statistics
stats = worker.get_queue_stats("emails")
print(f"Pending: {stats.pending_jobs}, Running: {stats.running_jobs}, Completed: {stats.completed_jobs}")

# Get statistics for all queues
all_stats = worker.get_all_stats()
```

### Pub/Sub

```python
# Publish a message
worker.publish("user_events", {"event": "signup", "user_id": 42})

# Publish an ephemeral message (expires after 30 seconds)
worker.publish("notifications", {"msg": "Hello"}, ttl=30.0)

# Subscribe and consume
worker.subscribe("user_events", "my_consumer")
messages = worker.consume("user_events", "my_consumer", max_messages=10)
for msg in messages:
    print(f"Event: {msg.payload}")
```

### Cron Scheduling

```python
# Register a scheduled task using the decorator
@worker.scheduled(cron_expression="*/5 * * * *", name="cleanup")
def cleanup_task(payload):
    print("Running cleanup...")
    # cleanup logic
```

```python
# Or add dynamically via API
worker.add_cron(
    name="daily_report",
    cron_expression="0 9 * * *",       # Every day at 9 AM
    handler_name="generate_report",
    payload={"format": "pdf"},
    queue_name="reports",
)
```

### Named Locks & Rate Limiting

```python
# Acquire a named lock
if worker.acquire_lock("migration_lock", owner="worker-1", ttl=60.0):
    try:
        # Perform mutually exclusive operation
        run_migration()
    finally:
        worker.release_lock("migration_lock", owner="worker-1")

# Token bucket rate limiting
if worker.consume_rate_limit("api_call", tokens=1.0):
    call_external_api()
else:
    print("Rate limited, try again later")
```

### Queue Chaining

```python
# Option 1: Specify chain target when enqueuing
worker.enqueue(
    handler_name="process_video",
    payload={"video_id": 123},
    queue="processing",
    chain_queue="notifications",
    chain_handler="notify_complete",
    chain_payload={"video_id": 123, "result": "{result}"},
)

# Option 2: Add a global chain rule
worker.add_chain_rule(
    source_queue="processing",
    dest_queue="notifications",
    dest_handler="notify_complete",
    dest_payload={"result": "{result}"},
    filter_handler="process_video",  # Optional: match specific handler only
)
```

### CLI Commands Reference

| Command | Description |
|---------|-------------|
| `sqliteworker worker start [-w N] [-q Q]` | Start worker threads |
| `sqliteworker queue list` | List all queues |
| `sqliteworker queue stats [NAME]` | Show queue statistics |
| `sqliteworker queue create NAME` | Create a new queue |
| `sqliteworker queue delete NAME` | Delete a queue |
| `sqliteworker queue jobs NAME [-s STATUS]` | List jobs in a queue |
| `sqliteworker enqueue HANDLER [-q Q] [-p JSON]` | Manually enqueue a job |
| `sqliteworker dead-letter list [-q Q]` | List dead-letter jobs |
| `sqliteworker dead-letter retry ID` | Retry a dead-letter job |
| `sqliteworker dead-letter delete ID` | Delete a dead-letter job |
| `sqliteworker cron list` | List cron schedules |
| `sqliteworker cron add NAME EXPR HANDLER` | Add a cron schedule |
| `sqliteworker cron remove NAME` | Remove a cron schedule |
| `sqliteworker cron enable/disable NAME` | Enable/disable a cron schedule |
| `sqliteworker lock list` | List active locks |
| `sqliteworker lock cleanup` | Clean up expired locks |
| `sqliteworker pubsub topics` | List pub/sub topics |
| `sqliteworker pubsub publish TOPIC [-p JSON]` | Publish a message |
| `sqliteworker pubsub consume TOPIC CONSUMER` | Consume messages |
| `sqliteworker chain list [-s Q]` | List chain rules |
| `sqliteworker chain add SRC DST HANDLER` | Add a chain rule |
| `sqliteworker chain remove ID` | Remove a chain rule |
| `sqliteworker metrics` | Show Prometheus metrics |

### Metrics Endpoint

```python
# Get Prometheus-format metrics
metrics_output = worker.get_metrics()
print(metrics_output)
```

Sample output:

```
# HELP sw_jobs_enqueued_total Total number of jobs enqueued
# TYPE sw_jobs_enqueued_total counter
sw_jobs_enqueued_total{queue="emails",handler="send_email"} 42

# HELP sw_jobs_completed_total Total number of jobs completed successfully
# TYPE sw_jobs_completed_total counter
sw_jobs_completed_total{queue="emails",handler="send_email"} 38

# HELP sw_queue_depth_pending Number of pending jobs in queue
# TYPE sw_queue_depth_pending gauge
sw_queue_depth_pending{queue="emails"} 4
```

---

## 💡 Design Philosophy & Roadmap

### Why Pure Python?

SQLiteWorker's only runtime dependency is `click` (for the CLI). All core logic is implemented using Python's standard library. This means:

- **Zero compiled dependencies** -- no C compiler needed, no system libraries, one `pip install` and you're done
- **Cross-platform confidence** -- identical behavior on Linux, macOS, and Windows
- **Container-friendly** -- minimal image size and fast cold starts
- **Auditable** -- all code is pure Python; no need to dig into C extensions when debugging

### Why SQLite?

SQLite is the most widely deployed database engine in the world, yet it is often underestimated. Choosing SQLite as the storage backend for a job engine is well-justified:

- **Single-file deployment** -- no separate database service, one `.db` file holds everything
- **ACID transactions** -- job state changes are guaranteed reliable by database transactions
- **Zero configuration** -- no installation, no credentials, no port management
- **Embedded operation** -- runs as part of your application, not as a separate service
- **WAL mode** -- supports concurrent reads and writes with safe multi-process/thread access

### Architecture Decisions

- **WAL mode** -- enables Write-Ahead Logging so readers and writers can operate concurrently without lock contention
- **data_version polling** -- leverages SQLite's built-in `PRAGMA data_version` for cross-process change notification without any external messaging channel
- **Multi-threaded model** -- a worker thread pool handles jobs, with dedicated cron and cleanup threads each doing their own job
- **Atomic dequeue** -- uses `UPDATE ... WHERE status = 'pending' ORDER BY priority DESC LIMIT 1` within a transaction for atomic dequeue operations

### Roadmap

- **WebSocket real-time notifications** -- replace data_version polling with WebSocket-based push for instant job status updates
- **Web management dashboard** -- visual queue monitoring, job management, and metrics dashboards
- **Multi-database support** -- distribute different queues/topics across multiple database files
- **Async API** -- provide `async/await` interfaces for the ASGI ecosystem

---

## 📦 Packaging & Deployment

### Installation Methods

```bash
# Install via pip (recommended)
pip install sqliteworker

# Install via pipx (recommended for CLI-only usage)
pipx install sqliteworker

# Install from source
git clone https://github.com/sqliteworker/sqliteworker.git
cd sqliteworker
pip install -e .
```

### Docker Usage

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY --from=builder /workspace/sqliteworker /app/sqliteworker
RUN pip install /app/sqliteworker
CMD ["sqliteworker", "worker", "start", "--db", "/data/jobs.db"]
```

### Integration with Existing Projects

```python
# In your FastAPI / Flask / Django project
from sqliteworker import SQLiteWorker

worker = SQLiteWorker("jobs.db")

# Register job handlers
@worker.job(queue="emails")
def send_email(payload):
    # Your business logic
    pass

# Start workers on app startup
@app.on_event("startup")
def startup():
    worker.start_workers()

# Stop workers on app shutdown
@app.on_event("shutdown")
def shutdown():
    worker.stop_workers()
```

### Production Deployment Tips

- **Database file location** -- place the `.db` file on persistent storage to prevent data loss on container restarts
- **Backup strategy** -- use SQLite's online backup API or copy the file directly (recommended during low-traffic periods)
- **Monitoring** -- integrate Prometheus metrics to monitor queue depth, processing latency, and failure rates
- **Logging** -- configure Python's logging module to output SQLiteWorker logs to files or a log aggregation system
- **Environment variables** -- use the `SQLITEWORKER_DB` environment variable to centrally manage the database path

---

## 🤝 Contributing

We welcome contributions of all kinds! Whether it's filing bug reports, improving documentation, or contributing code.

### Submitting a Pull Request

1. Fork this repository
2. Create a feature branch: `git checkout -b feature/your-feature`
3. Commit your changes: `git commit -m 'Add some feature'`
4. Push the branch: `git push origin feature/your-feature`
5. Open a Pull Request

### Filing Issues

- **Bug reports** -- please include reproduction steps, expected behavior, actual behavior, and your runtime environment
- **Feature requests** -- describe your use case and the behavior you expect
- **Usage questions** -- please check the documentation and existing issues first to avoid duplicates

### Development Setup

```bash
git clone https://github.com/sqliteworker/sqliteworker.git
cd sqliteworker
pip install -e ".[dev]"
pytest
```

---

## 📄 License

SQLiteWorker is released under the **MIT License**.

The MIT License is a permissive open-source license that allows you to:

- **Free use** -- use this software in personal or commercial projects
- **Free modification** -- modify the source code as needed
- **Free distribution** -- distribute original or modified versions under the same license
- **Free integration** -- integrate this software into proprietary projects

The only requirement is to retain the copyright and license notices in all copies or substantial portions. See the [LICENSE](LICENSE) file for details.
