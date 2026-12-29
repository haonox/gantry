# Gantry

[![Test](https://github.com/haonox/gantry/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/haonox/gantry/actions/workflows/test.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/haonox/gantry.svg)](https://pkg.go.dev/github.com/haonox/gantry)
[![Release](https://img.shields.io/github/v/release/haonox/gantry)](https://github.com/haonox/gantry/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) · **简体中文**

Gantry 是一个以 Redis 为存储的 Go 分布式任务队列库。用 Go 类型定义任务，在生产端提交一个值，就可以在另一个进程中执行处理函数。编译器会检查两端使用的载荷类型。

- **一次定义，多处使用。** 为 JSON 载荷指定稳定的任务名，统一设置超时和重试预算。
- **按业务拆分队列。** 根据任务名路由，也可以为单次入队指定队列。哪个队列繁忙，就给它增加 Worker。
- **中断后恢复。** Worker 自动续租。Redis 拒绝过期持有者提交的结果。提交响应丢失时，Worker 可以通过短期回执查证。
- **用 Go 管理任务。** 按 ID 查询任务，取消待执行的任务，或在修复问题后重放死信。

Gantry 提供**至少一次投递**。例如，Worker 可能已经发出邮件，却在确认完成前崩溃。如果某项外部操作只能生效一次，请使用下游系统认可的稳定业务键。

## 快速开始

准备 Go 1.26+ 和启用了 Lua 脚本的 Redis 7+。示例使用本机 `127.0.0.1:6379` 上的 Redis，只打印投递日志，不会发送邮件。

```sh
mkdir gantry-demo && cd gantry-demo
go mod init example.com/gantry-demo
go get github.com/haonox/gantry@v0.2.0
```

将以下代码保存为 `main.go`。Worker 和生产端共用同一份 `welcome` 定义。

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"

	"github.com/haonox/gantry"
	"github.com/redis/go-redis/v9"
)

type Welcome struct {
	To string `json:"to"`
}

var welcome = gantry.Define[Welcome]("email.welcome.v1")

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", MaxRetries: -1})
	defer rdb.Close()
	mail := gantry.NewClient(rdb).Queue("mail")

	if len(os.Args) == 2 {
		id, err := welcome.Enqueue(ctx, mail, Welcome{To: os.Args[1]})
		if err != nil {
			log.Printf("enqueue failed: %v", err)
			return
		}
		log.Printf("queued %s", id)
		return
	}

	w, err := gantry.NewWorker(mail, gantry.WorkerOptions{Concurrency: 4},
		welcome.Handle(func(ctx context.Context, job gantry.Job[Welcome]) error {
			log.Printf("job=%s attempt=%d welcome %s", job.ID, job.Attempt, job.Payload.To)
			return nil
		}),
	)
	if err != nil {
		log.Print(err)
		return
	}
	if err := w.Run(ctx); err != nil {
		log.Print(err)
	}
}
```

打开一个终端，启动 Worker。

```sh
go run .
```

在第二个终端进入同一目录，提交一个任务。

```sh
go run . alice@example.com
```

Worker 会打印 `job=<id> attempt=1 welcome alice@example.com`，其中的 ID 与生产端日志一致。在 Worker 终端按 Ctrl+C 即可停止领取新任务，等待已启动的处理函数结束。

仓库中的[邮件示例](examples/email/main.go)还演示了多种任务类型、路由、延迟任务和队列统计。克隆仓库后即可运行，用 `REDIS_ADDR` 指定 Redis 地址。

## 路由与延迟任务

用 `DefineWith[T]` 设置任务默认策略，用 `EnqueueWith` 覆盖单次提交的选项。下面的函数可以直接添加到上面的示例中，记得导入 `time` 包。

```go
func schedule(ctx context.Context, rdb *redis.Client) error {
	client, err := gantry.NewClientWith(rdb, gantry.ClientOptions{
		Namespace: "shop",
		Routes:    []gantry.Route{welcome.RouteTo("mail")},
	})
	if err != nil {
		return err
	}

	id, err := welcome.EnqueueWith(ctx, client, Welcome{To: "alice@example.com"},
		gantry.EnqueueOptions{
			Delay:          5 * time.Minute,
			MaxAttempts:    3,
			IdempotencyKey: "signup/42",
		})
	if err != nil {
		return err
	}
	log.Printf("scheduled %s", id)
	return nil
}
```

消费时，将同一命名空间下的 `client.Queue("mail")` 传给 `NewWorker`。生产端传入 `client` 时，Gantry 先按完整任务名匹配路由，未匹配时使用默认队列。Worker 传入 `client` 时只消费默认队列。显式传入队列时直接使用该队列。默认命名空间和默认队列名均为 `default`。

**重试入队请求。** 在同一命名空间、队列和任务名下，使用相同幂等键重复提交等价请求，会得到原来的任务 ID。Gantry 会比较 JSON 原始字节、超时、执行次数上限、相对延迟和去重窗口。任何一项不同都会返回 `ErrIdempotencyConflict`。任务活跃期间持续绑定幂等键，完成、取消或转为死信后默认再保留 24 小时。

如果 `errors.Is(err, gantry.ErrOutcomeUnknown)` 成立，返回的 ID 只能用于排查，无法证明入队成功。请用相同的幂等键、载荷、目标队列和选项重试。未设置幂等键时，再次调用可能创建新任务。生产端去重和处理函数的业务幂等需要分别保证。

## 投递与故障恢复

```mermaid
flowchart LR
    A[入队] --> B[就绪]
    A -->|延迟| C[等待调度]
    C -->|到期| B
    B -->|领取| D[已领取]
    D -->|解码并授权| E[执行中]
    E -->|ACK| F[已完成]
    E -->|可重试错误| G[等待重试]
    G -->|到期| B
    E -->|永久错误或次数耗尽| H[死信]
    H -->|重放| B
```

- **执行次数。** 领取时只预留任务。解码成功后，Redis 在处理函数运行前授予一次执行权。授权后即使 Worker 崩溃，这次授权也可能已经计数。无效 JSON 直接进入死信。同一队列的所有 Worker 都应注册该队列的全部任务类型。JSON 结构发生不兼容变更时，请使用新的任务名。
- **重试。** 处理函数返回错误或发生 panic 时，Gantry 采用带抖动的指数退避。遇到永久错误，可以返回或包装 `gantry.ErrNoRetry`。延迟时间表示任务最早何时可以被领取，实际执行时间还取决于 Worker 的处理能力。
- **租约。** Redis 拒绝过期持有者提交的结果。其他 Worker 可以在后续领取时回收任务。失租回收和到期任务提升都需要有空闲名额的 Worker。提交响应丢失时，Worker 可以在 60 秒回执窗口内查证结果，无需重新调用处理函数。证据不足时，提交结果仍为未知。
- **停机。** 取消传给 `Run` 的上下文后，Worker 停止领取，等待执行中的任务完成并继续续租。排空期结束后，Worker 取消剩余处理函数的上下文。总期限到达时仍有未完成任务，`Run` 会返回 `ErrShutdownTimeout`。Go 无法强制终止处理函数，请主动响应上下文取消。

## 按 ID 查询任务

对实际接收任务的队列调用 `info, found, err := q.Inspect(ctx, id)`。先检查 `err`。如果 `found` 为 false，说明队列里没有该 ID 的记录。任务完成、取消、手动丢弃或死信自动清理后都会删除记录。**查不到记录既不能证明执行成功，也不能排除曾经入队。** 此时幂等键仍可能返回原来的 ID。

`info.State` 表示当前状态。就绪任务看 `ReadySince`，延迟和重试任务看 `DueAt`，已领取和执行中的任务看 `LeaseExpiresAt`，死信看 `FailedAt`。可以与 Redis 生成快照的时间 `ObservedAt` 比较。查询不会提升到期任务或回收过期租约，也不会返回载荷、错误原文、幂等键或投递令牌。

在仓库目录中，先停掉示例 Worker，再提交欢迎邮件。将 `JOB_ID` 替换为第一条命令打印的任务 ID。

```sh
go run ./examples/email welcome alice@example.com
go run ./examples/email inspect mail JOB_ID
```

查询需要 `EVALSHA_RO` 和 `EVAL_RO` 权限。副本可能存在复制延迟，需要最新状态时请读取主库。

## 执行前取消任务

例如，订单付款后，可以在自动关单任务所在的队列调用 `ok, err := q.Cancel(ctx, id, generation)`。指定要取消的代次，省略时只针对第 1 代，防止旧请求误取消重放后的任务。可以直接取消，无需先调用 `Inspect`。

就绪、延迟、等待重试和已领取但尚未授权执行的任务都可以取消。Redis 决定取消和执行授权谁先成功。取消成功后，该代次不会再获得新的执行授权。已经授权的处理函数不会被中断，之前执行的操作也不会被撤销。关单处理函数仍应检查订单是否已付款。

| 返回结果 | 含义 |
| --- | --- |
| `true, nil` | 已确认取消。60 秒内重复调用可查到同一份回执，不延长有效期。 |
| `false, nil` | 既没有任务记录，也没有匹配的取消回执，结果未知。 |
| `ErrConflict` | 任务正在执行、已进入死信，或代次不匹配。 |
| `ErrOutcomeUnknown` | Redis 可能已经执行取消。如果仍希望取消该代次后续的重试，可用同一 ID 和代次再次调用。 |

用 `errors.Is` 判断错误。取消后，`Inspect` 查不到该任务，生产端幂等键开始计算配置的去重窗口。窗口内重复提交等价请求只会返回原 ID，不会重新排队。

保持示例 Worker 停止，使用上例中的任务 ID。连续运行两次，观察取消回执的效果。

```sh
go run ./examples/email cancel mail JOB_ID 1
```

启用取消功能前，请先升级 Worker。`w.Stats().Canceled` 只统计当前 Worker 已通过回执确认撤销租约的投递。取消就绪任务时，`LREM` 从队首扫描到目标 ID。队列很长时，频繁取消会增加其他 Redis 操作的延迟。

## 队列运维

| 配置 | 默认值 | 使用说明 |
| --- | --- | --- |
| `Concurrency` | 1 | 单个 Worker 的并发上限。任务在结果提交期间仍占用名额。 |
| `ClaimBatchSize` | 4 | 范围为 1–32。领取数量不超过空闲名额，不等待凑批。 |
| `MaxAttempts` / `Timeout` | 5 次 / 30 分钟 | 次数包含首次执行，每次执行独立计时。 |
| `LeaseDuration` | 30 秒 | 每经过三分之一租期续租一次。 |
| `MaxPollInterval` | 500 ms | 对延迟敏感的低频队列可适当调低，代价是更多空闲轮询。 |
| `DrainTimeout` / `ShutdownTimeout` | 20 秒 / 30 秒 | 停机总期限包含排空期。 |
| `DeadRetention` / `MaxDeadJobs` | 关闭 | 启用后会在轮询时永久删除超出限制的旧死信。同一队列的 Worker 应保持配置一致。 |

通过 `q.Stats(ctx)` 获取 Redis 队列快照，重点关注 `OldestReadyAge`、`DueLag`、`ExpiredLeases` 和 `Dead`。通过 `w.Stats()` 查看当前 Worker 的 `LeaseLosses`、`ReceiptHits` 和 `Unconfirmed` 等本地计数。

用 `q.Dead(ctx, 20)` 查看最近 20 条死信，每次可取 1–100 条。核对后，调用 `q.Replay(ctx, job.ID, job.Generation)` 保留原 ID、开启新代次并重置执行预算，或用 `q.Discard(ctx, job.ID, job.Generation)` 删除这条死信。传入查询时看到的代次可以防止迟到的管理操作影响新代次。载荷和存储的错误信息可能包含敏感数据，请妥善保护。

**Redis 配置。** 应用负责管理 Redis 客户端。建议设置 `MaxRetries: -1` 关闭透明重试，在 Worker 停止后再关闭客户端。为 Gantry 保留 `gantry:v4:` 键空间，避免键被淘汰，并根据业务的持久性需求选择持久化和复制策略。故障切换若丢失了已确认的写入，任务、租约或去重记录也可能丢失。每个队列使用一个 Redis 哈希槽。

## 项目信息

[Go API 文档](https://pkg.go.dev/github.com/haonox/gantry) · [更新日志](CHANGELOG.md) · [贡献指南](CONTRIBUTING.md) · [反馈问题](https://github.com/haonox/gantry/issues)

Gantry 目前处于 v0 系列，升级前请查看更新日志。项目采用 [MIT 许可证](LICENSE)。
