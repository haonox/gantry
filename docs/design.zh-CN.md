# Gantry 原型设计与 asynq 阅读笔记

本文保留最初的 v1 原型设计，供历史对照。Milestone 2 已切换到独立的 v3 存储格式，领取、授权、提交与计数规则见[当前实现说明](../README.md)。目标契约与验收用例见 [Gantry Reliability Specification](reliability.md)。

目标是让调用方用一个 Go 类型、一条队列和一个函数就能完成后台任务处理。先验证多进程竞争、失败重试和宕机接管，再根据真实负载决定哪些扩展值得增加。

## 从 asynq 学到什么

阅读基线为本地 `hibiken/asynq` 的 `b40eda4`。这个版本仍有维护，包含批量入队和 Redis 错误处理方面的更新。以下按职责记录源码入口，便于复查。

| asynq 源码 | 工作方式 | Gantry 的取舍 |
| --- | --- | --- |
| `client.go`、`servemux.go` | 以字符串标识任务类型，传递字节载荷，支持精确或前缀路由 | `Queue[T]` 绑定 JSON 数据结构。调用方省掉路由注册和手写解码，同一队列需共享兼容的 schema |
| `internal/rdb/rdb.go` 的 `dequeueCmd`、`doneCmd` | 从 pending 转到 active 列表，用有序集合维护租约。完成时通过 LREM 删除活动记录 | 用租约集合兼作活动索引，确认时按 ID 删除，无需扫描 active 列表 |
| `processor.go`、`heartbeat.go`、`recoverer.go` | 处理器检查本地租约，心跳按 ID 续期，恢复器预留 30 秒时钟偏差 | 通过 Redis TIME 计算到期时间，每次领取生成独立令牌，所有提交在 Redis 内检查令牌和到期时间 |
| `server.go`、`forwarder.go`、`recoverer.go` | 独立循环定期搬运到期任务、回收过期租约 | 领取时各处理至多 32 条，无需单独部署调度进程。消费停顿时维护也随之暂停 |
| `internal/base/base.go` 的 `Broker` | 同时覆盖分组、调度、状态、取消和结果写入等能力 | 只保留内部 Redis 操作。处理器的组合由普通 Go 函数完成 |

这些差异是可验证的设计取舍。两者功能范围不同，尚无同等负载下的对比基准，不能据此断言 Gantry 更快。

## 任务的生命周期

```mermaid
stateDiagram-v2
    [*] --> Ready: 立即入队
    [*] --> Delayed: 延迟入队
    Delayed --> Ready: 到期后被领取脚本搬运
    Ready --> Active: 领取并增加尝试次数
    Active --> [*]: 有效租约下确认成功
    Active --> Delayed: 可重试错误
    Active --> Ready: 租约过期且有剩余次数
    Active --> Ready: 停机释放并退还次数
    Active --> Dead: 次数耗尽或永久失败
    Dead --> Ready: 人工重放
    Dead --> [*]: 人工丢弃
```

原型存储层 将队列名编码到 `gantry:v1:{队列名}:`。脚本的所有键均经 KEYS 显式传入，同一队列共用一个 Redis Cluster 哈希槽。单条队列仍受单分片容量限制。

| 键 | 类型 | 含义 |
| --- | --- | --- |
| ready | List | 右进左出的就绪 ID，顺序只约束领取，不约束完成 |
| delayed | ZSET | 首次延迟和重试共用，分数为到期毫秒时间戳 |
| leases、owners | ZSET、Hash | 租约截止时间和本次领取的随机令牌 |
| bodies、attempts、limits | Hash | JSON 载荷、已领取次数和最大次数 |
| dead、reasons | ZSET、Hash | 最终失败时间与错误摘要，保留至重放或丢弃 |

正常运行中，任务 ID 在 ready、delayed、leases、dead 四个索引中只出现一次。成功确认和丢弃会清除关联记录。Lua 脚本隔离并发操作，但运行时错误不会回滚已执行的写入，因此应避免键被驱逐、外部改写和内存耗尽。

## 旧 worker 恢复时会发生什么

1. A 领取任务，得到令牌 a，领取次数变为 1。
2. A 卡住，Redis 上的租约过期。即使 B 还没来，A 也不能续租或确认。
3. B 执行原型领取脚本，将任务移回就绪队列。再次领取时拿到新令牌 b，次数变为 2。
4. A 恢复，尝试确认、续租、重试或释放。原型更新脚本 拒绝旧令牌，B 的状态保持不变。

[集成测试](../queue_test.go) 覆盖了上述时序和续租失败对处理器上下文的取消。令牌仅保护 Redis 中的队列状态。若 A 已经向外部服务提交了请求，B 仍可能再次提交。业务应使用稳定的幂等键，例如订单号加事件类型。同一任务重放会沿用 ID，重新调用 Enqueue 会生成新的 ID。

## 如何扩展

每次 `Run` 只有一个领取循环，拿到并发名额后再领取。空闲时带抖动地退避，避免每个执行槽单独轮询。要单独限制某类任务的并发度，可以给它独立队列和 `WorkerOptions`。要扩容，可以让更多进程消费同名队列。

处理器是函数类型，可以用装饰器添加指标、限流或追踪。例如下面的函数给每次处理记录耗时。

```go
func Timed[T any](next gantry.Handler[T]) gantry.Handler[T] {
    return func(ctx context.Context, job gantry.Job[T]) error {
        start := time.Now()
        defer func() {
            slog.InfoContext(ctx, "job finished", "id", job.ID,
                "elapsed", time.Since(start))
        }()
        return next(ctx, job)
    }
}
```

泛型只能在本地编译时约束类型。不同进程仍需约定载荷格式。JSON 会忽略未知字段，遗漏字段可能解码为零值，应在处理器中校验必填项，破坏性变更可使用新队列名。

## 下一轮验证

- **可靠性**。对领取和确认注入网络断连，测试响应丢失、Redis 重启和主从切换。当前重试预算按领取计数，进程在进入处理器前退出也会消耗一次。
- **空闲延迟与吞吐**。先测空队列请求量、积压任务的消费吞吐和延迟任务的 P99 偏差。再决定是否增加批量领取或阻塞唤醒。Redis Streams 的消费组值得做对照实验，延迟重试和过期提交校验仍需专门设计。
- **运维能力**。根据实际需求增加死信分页与保留策略、队列深度指标和可选的生产端去重。首版不提供定时规则、跨队列优先级和管理界面。
