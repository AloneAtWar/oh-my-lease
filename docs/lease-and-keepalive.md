# 主备租约（Lease）、健康检查（Keepalive）与混合流式（Hybrid）架构指南

本文详细说明生产环境中如何通过 `transport/lease` 与 `transport/keepalive` 构建单活高可用（Active-Standby）扫链服务，以及 Solana 和 Hyperliquid 如何通过 `client/hybrid` 融合实时流与历史 RPC 回补。

![运行时主备租约治理与混合流式扫链架构](assets/lease-ha-and-hybrid-stream.png)

## 1. 主备租约治理（`transport/lease`）

扫链服务通常要求同一条链只有一个活跃实例推进游标并写入下游，同时需要备节点在主节点崩溃或网络隔离时自动接管。`transport/lease` 将**选主协调器**与**扫描工作负载**彻底解耦。

### 1.1 核心契约

| 接口 / 类型 | 职责说明 |
| --- | --- |
| `Coordinator` | `Acquire(ctx, resource) (Session, error)`：阻塞直到获取指定资源的租约或 `ctx` 取消。对接外部 etcd、Redis、Consul 或数据库锁 |
| `Session` | 代表一次持有中的租约：`Claim()` 返回凭证；`Done()` 在租约丢失（TTL 过期、主动撤销、断连）时关闭；`Release(ctx)` 主动释放租约。可选实现 `InvalidatableSession`，在工作负载主动宣告失租时立即停止续约 |
| `Claim` | `{Resource, Owner, Epoch}`：随 `Handler` 的 `ctx` 端到端透传（通过 `lease.ClaimFromContext(ctx)` 或 `lease.RequireClaim(ctx)` 读取）。业务可将 `Epoch` 作为 Fencing Token 传入下游存储，拒绝旧任期残余写入 |
| `Handler` | `func(ctx context.Context) error`：持有租约期间运行的工作负载；失去租约、优雅让贤或服务停止时 `ctx` 立即取消。下游用 Fencing Token 拒绝写入时，可调用 `lease.Invalidate(ctx)` 或让 `Handler` 顶层返回包装 `ErrClaimInvalidated` 的错误主动宣告失租；计划内交棒时返回包装 `lease.ErrYield` 的错误（或经 `Yield` / `YieldCurrent` 触发后收尾）为优雅让贤，不算失租；`Handler` panic 会被恢复并按致命错误处理 |
| `Invalidate` / `InvalidateWithCause` | 包级函数，宣告 `ctx` 绑定的当前任期失租；`(*Server).Invalidate` / `InvalidateWithCause` 是只认本 `Server` 任期的同名方法。深层组件只需要 `ctx`，不必透传 `*Server`；只能返回错误、拿不到 `ctx` 的组件改用 `chainscanner.WithNonRetryableError`（见 §1.6） |
| `Yield` / `(*Server).Yield` / `(*Server).YieldCurrent` / `ErrYield` | 优雅让贤（计划内交棒）的三种互补触发入口，语义与失效宣告对称但结论不同：不进 `PhaseLost`、不触发 `OnLost`、不污染 `LastError` / `FinalErr`、不调用 `InvalidatableSession.Invalidate`，`Handler` 在租约有效期内收尾后由 `Server` 统一 `Release`，`RELEASING(YIELDED)` 后等 `WithYieldCooldown` 再重抢（见 §1.8） |
| `Server` | 实现 Kratos `transport.Server` 与 `lease.Snapshotter`，管理抢锁、持锁运行、失锁退避重抢与优雅释放；`Snapshot().Term` 是单调递增的本地任期号 |
| `Observer` / `WithObserver` | 生命周期观测回调（风格参照 `httptrace.ClientTrace`）：低层的 `OnTransition` 与高层的 `OnAcquired` / `OnLost` / `OnYielded` / `OnReleased` / `OnFailed` / `OnStopped` / `OnAcquireError` 共存，所有字段可选 |
| `TermContextFunc` / `WithTermContext` | 任期上下文派生钩子：每次真正启动 `Handler` 前按注册顺序链式执行，从当任期 `Session` 提取受控能力子集（续约闭包、剩余租期查询、etcd LeaseID 等）注入 `Handler` 的 `ctx`，或注入任期级日志/追踪字段；原始 `Session` 不必暴露给下游（见 §1.7） |

### 1.2 每个任期重新加载状态、重新构建 Scanner

在主备切换场景中，一个进程可能经历：`Standby 等待 → 抢到租约（任期 1） → 网络抖动失锁 → 备节点接管推进了 500 个块 → 当前进程重新抢回租约（任期 2）`。

- 如果错误地使用进程启动时读到的固定初始状态，任期 2 启动时会从旧游标重新扫起，导致严重的数据回退或分叉锚点冲突。
- 如果跨任期复用同一个 `chainscanner.Scanner`，它带着的 `FetchDelayer`、`LatestHeightEstimator` 等插件会把上一任期的观测状态带进新任期：`Scanner.Run` 不在入口复位插件，也没有任何隐藏的 `Reset` 契约。

所以有两条规则：

1. **状态每个任期重新加载。** 任期 2 的游标来自任期 1 期间（或备节点）的持久化结果，**必须通过 `StateLoader.Load(ctx)` 从数据库/Redis 重新读取最新的 `InitialState{Cursor, ForkAnchors, PendingRollbackTo}`**。
2. **Scanner 与插件每个任期重新构建。** 不要给组件打 `Reset()` 补丁，按任期新建并销毁整套对象；需要跨任期继承的只有自适应延迟的学习值，用 `CurrentDelay()` + `WithAdaptiveInitialDelay(...)` 显式传递。

`chainscanner`、`lease` 与 `ephemeral` 互不依赖（由 depguard 强制），只在应用组装处同时出现。下面两种写法等价，任选其一。

**写法一：在 Handler 里直接构建并运行 Scanner**（最简单，不需要 `chainscanner.Server`）

```go
var (
	client      chainscanner.Client // 进程级无状态依赖，可以跨任期共享
	stateLoader chainscanner.StateLoader
	prevDelay   time.Duration // 上一个任期收敛出的自适应延迟；lease 保证同一时刻只有一个 Handler，无需加锁
)

// 下游以 Fencing Token 拒绝写入时返回包装哨兵的错误：分类器让 Scanner 不再重试它（见 §1.6）。
isInvalidated := func(err error) bool { return errors.Is(err, lease.ErrClaimInvalidated) }

handler := func(ctx context.Context) error {
	// 可选：提取租约凭证，将 claim.Epoch 传给 Consumer 做 Fencing 写入保护。
	claim, err := lease.RequireClaim(ctx)
	if err != nil {
		return err
	}

	// 每个任期新建 Scanner 与插件，只显式继承上一任期的自适应延迟。
	var delayOpts []chainscanner.AdaptiveFetchDelayOption
	if prevDelay > 0 {
		delayOpts = append(delayOpts, chainscanner.WithAdaptiveInitialDelay(prevDelay))
	}
	delayer := chainscanner.NewAdaptiveFetchDelayer(delayOpts...)
	scanner, err := chainscanner.NewScanner(client, newConsumer(claim.Epoch),
		chainscanner.WithFetchDelayer(delayer),
		chainscanner.WithNonRetryableError(isInvalidated),
	)
	if err != nil {
		return err
	}
	defer func() { prevDelay = delayer.CurrentDelay() }() // 学习值显式交给下一个任期

	// 关键：每个任期都从持久化存储重新加载最新的游标与锚点。
	initial, err := stateLoader.Load(ctx)
	if err != nil {
		return err
	}
	return scanner.Run(ctx, initial)
}

leaseServer, err := lease.NewServer(coordinator, "scanner:ethereum-mainnet", handler,
	lease.WithReleaseTimeout(5*time.Second),
)
```

**写法二：用 `ephemeral.NewServer` 按任期重建 `chainscanner.Server`**（需要 Server 的生命周期语义，或想让 Handler 保持一行）

```go
// prev 只在串行的 build 中访问：ephemeral 保证上一个任期完全退出之后才开始下一次构建。
var prev *chainscanner.AdaptiveFetchDelayer

runner, err := ephemeral.NewServer(func(ctx context.Context) (*chainscanner.Server, error) {
	claim, _ := lease.ClaimFromContext(ctx) // 本任期的凭证，需要时把 Epoch 作为 fencing token
	var delayOpts []chainscanner.AdaptiveFetchDelayOption
	if prev != nil {
		delayOpts = append(delayOpts, chainscanner.WithAdaptiveInitialDelay(prev.CurrentDelay()))
	}
	delayer := chainscanner.NewAdaptiveFetchDelayer(delayOpts...)
	prev = delayer

	scanner, err := chainscanner.NewScanner(client, newConsumer(claim.Epoch),
		chainscanner.WithFetchDelayer(delayer),
		chainscanner.WithNonRetryableError(isInvalidated), // 定义见写法一
	)
	if err != nil {
		return nil, err
	}
	return chainscanner.NewServer(scanner,
		// 每个任期重新加载状态。
		chainscanner.WithStateLoader(stateLoader),
		// 任期开始时的存储闪断在任期内重试，而不是让任期直接 FAILED（见 §1.3）。
		chainscanner.WithStateLoaderRetry(),
	)
})
if err != nil {
	return err
}

leaseServer, err := lease.NewServer(coordinator, "scanner:ethereum-mainnet", runner.Run,
	lease.WithObserver(metrics),
)
```

`chainscanner.Server` 是一次性的：第二次 `Start` 返回 `ErrServerAlreadyStarted`，所以绝不能跨任期复用同一个实例，`ephemeral.NewServer` 负责每个任期重建（任期内的构建、运行、停止与观测顺序见 [docs/ephemeral.md](ephemeral.md) §3）。

**健康检查端口的归属**：不要用 `WithKeepaliveHTTP` / `WithKeepaliveGRPC` 给按任期重建的 `chainscanner.Server` 挂载健康检查——监听端口会随每个任期打开又关闭，切主时反复开关。健康检查端口必须挂在 `ephemeral` 外层常驻，用 `leasekeepalive` 配合 `ephemeral.InspectValue` 观测当前任期的 `Server.Check()`，见 §2.2。这两个选项只适合单机模式下直接挂载在常驻的 `chainscanner.Server` 上。

### 1.3 错误与重抢边界

- **`Acquire` 失败**：`lease.Server` 将所有非 `ctx` 取消的 `Acquire` 错误视为暂时性故障，使用 `Backoff`（默认指数退避）等待后重试；一旦某次 `Acquire` 成功，退避计数器立即重置。因此配置错误（如非法凭据）应在构造 `Coordinator` 时提前校验。
- **失租（会重抢的情形之一）**：来源有三种——`Session.Done()` 关闭、工作负载调用 `lease.Invalidate` / `InvalidateWithCause`（包级函数或 `Server` 的同名方法）、`Handler` 顶层返回包装 `ErrClaimInvalidated` 的错误。`lease.Server` 先发布 `PhaseLost`（`OnLost` 严格先于 `Handler` 的 `ctx` 取消），经 `PhaseReleasing` 释放旧会话后回到 `PhaseAcquiring` 重抢。工作负载宣告失租的任期在重抢之前会让贤冷却并按 `Backoff` 递增退避（见 §1.6），`Session.Done()` 关闭则立即重抢。**失租判定先于失败判定**：任期已失租时，即使 `Handler` 同时带回了下游写入错误，也绝不会误发 `PhaseFailed`。
- **优雅让贤（同样会重抢，但不算失租）**：来源有三种等价入口——`Handler` 顶层返回包装 `lease.ErrYield` 的错误、`lease.Yield(ctx)` / `(*Server).Yield(ctx)`（任期绑定上下文触发）、`(*Server).YieldCurrent()`（控制面触发，无需 `ctx`）。它不发布 `PhaseLost`、不触发 `OnLost`、不调用 `InvalidatableSession.Invalidate`，`Handler` 在租约仍有效期内收尾落盘，退出后经 `RELEASING(YIELDED)` 释放并在 `WithYieldCooldown`（默认 1s）之后重抢，冷却不叠加 `Backoff` 且复位连续失租计数。**让贤收尾窗口内真实失租优先、Stop 优先于让贤重抢、收尾期的致命错误与 panic 不被吞**，完整边界见 §1.8。
- **`Handler` 返回结果**：
  - 若因为**租约丢失**导致 `Handler` 退出，`lease.Server` 会自动释放旧会话并进入下一轮抢锁循环（`PhaseLost → PhaseReleasing → PhaseAcquiring`）。`Handler` 把取消归一化成 `nil` 也照样重抢，返回值不足以判断租约是否丢失。
  - 若租约仍然持有，但 `Handler` 自身返回了非 nil、非取消的错误（例如达到最大回拉深度或配置致命错误），`lease.Server` **不会盲目重抢**：`PhaseFailed` 在 `Release` 完成之前就已发布（携带当前 `Claim`），随后以独立超时上下文调用 `Session.Release`，Release 完成后只静默清零 `Claim`，不二次发布 `FAILED`；错误原样返回给 Kratos 触发服务退出报警。**任期开始时的初始状态加载失败也属于这一类**：`chainscanner.Server` 的 `WithStateLoader` 默认不重试，一次存储闪断就是一次 `PhaseFailed`；按任期重建 `chainscanner.Server` 时应同时配置 `WithStateLoaderRetry`，让加载在任期内重试（见 §1.2），只有重试耗尽才会走到这里。
  - 若 `Handler` 发生 **panic**：`lease.Server` 恢复它并按上面的致命错误处理——先发布 `PhaseFailed`（`HANDLER_ERROR`，`OnFailed` 携带当前 `Claim`），释放 `Session`，再把包装 `ErrHandlerPanic` 的错误返回给 Kratos（panic 值保留在包装链里，消息中附有 panic 时的调用栈），`Start` 与 `Stop` 返回同一个错误。不会把 `Server` 标成 `COMPLETED`，`Session` 也不会留到 TTL 才释放。任期已经失租时，panic 与普通错误一样由失租解释，不发布 `PhaseFailed`。
  - 若 `Handler` 正常返回 `nil`（例如设置了 `WithEndHeight` 扫完指定区间），`lease.Server` 释放租约后正常结束 `Start`（`PhaseStopped`）。
  - 若失租期间恰逢 `Stop`：`Handler` 的返回值由失租解释，不决定终态；只有非取消的释放错误才会让服务落入 `PhaseFailed`，并且 `Start` 与 `Stop` 返回同一个错误，否则两者都视为正常停机。

### 1.4 七态状态机与任期

`Phase` 固定为 7 个状态，失租来源等维度由 `LostReason` / `TransitionReason` 表达，不新增第 8 个 `Phase`：

```mermaid
stateDiagram-v2
    [*] --> STARTING
    STARTING --> ACQUIRING: START
    STARTING --> STOPPED: STOP
    ACQUIRING --> HELD: ACQUIRED
    ACQUIRING --> LOST: SESSION_DONE
    ACQUIRING --> RELEASING: STOP
    ACQUIRING --> STOPPED: STOP
    HELD --> LOST: SESSION_DONE / INVALIDATED
    HELD --> RELEASING: HANDLER_DONE / YIELDED / STOP
    HELD --> FAILED: HANDLER_ERROR
    LOST --> RELEASING: SESSION_DONE / INVALIDATED
    RELEASING --> ACQUIRING: REACQUIRE
    RELEASING --> STOPPED: STOP / COMPLETED
    RELEASING --> FAILED: RELEASE_ERROR
    STOPPED --> [*]
    FAILED --> [*]
```

| `TransitionReason` | 迁移 | 含义 |
| --- | --- | --- |
| `START` | `STARTING → ACQUIRING` | `Start` 首次开始抢锁 |
| `REACQUIRE` | `RELEASING → ACQUIRING` | 上一任期释放完毕，开始下一轮抢锁 |
| `ACQUIRED` | `ACQUIRING → HELD` | 拿到有效 `Session`，真正持锁 |
| `SESSION_DONE` | `→ LOST`、`LOST → RELEASING` | 协调器关闭了 `Session.Done()` |
| `INVALIDATED` | `→ LOST`、`LOST → RELEASING` | 工作负载主动宣告失租 |
| `HANDLER_DONE` | `HELD → RELEASING` | `Handler` 正常返回 |
| `YIELDED` | `HELD → RELEASING` | 当前合法主节点优雅让贤并开始释放租约（不进 `LOST`、不触发 `OnLost`，触发 `OnYielded`）；其后经 `REACQUIRE` 回到 `ACQUIRING` 并在 Yield 冷却后重抢 |
| `STOP` | `→ RELEASING`、`→ STOPPED` | `Stop` 被调用，或 `Start` 的 context 被取消；让贤期间到达的 `STOP` 优先于 `YIELDED`，不触发 `OnYielded` |
| `COMPLETED` | `RELEASING → STOPPED` | 工作负载自行结束后正常停止 |
| `HANDLER_ERROR` | `HELD → FAILED` | 未失租且 `Handler` 返回非取消错误，或 `Handler` panic 被恢复 |
| `RELEASE_ERROR` | `RELEASING → FAILED` | 释放失败（包括失租期间恰逢 `Stop`）；与 `HANDLER_ERROR` 一样携带该任期的 `Claim` 发布 |

状态机的几条硬约束：

- **每个 `Phase` 只在进入时发布一次**：`Start` 入口不再连续两次 `ACQUIRING`；同一任期至多一次 `PhaseLost` 与 `OnLost`（由任期局部的 `termControl` 仲裁 `Session.Done()`、`Invalidate`、`Yield` 与 `Handler` 退出，只有第一个生效，真实失租在让贤收尾窗口内仍可抢先改判）；`FAILED` / `STOPPED` 不会被二次发布——重复进入同一 `Phase` 不构成迁移，不产生事件。
- **有效性闸门**：`Acquire` 拿到 `Session` 后先同步检查停机与 `Session.Done()`。已停机则走 `RELEASING → STOPPED`，已失效则走 `LOST → RELEASING → ACQUIRING`；两者都不发布假 `HELD`，也不消耗任期号。进入 `HELD`、`OnAcquired` 回调返回之后、`Handler` 启动之前还会再复查一次：回调执行期间租约才失效的任期走 `HELD → LOST → RELEASING → ACQUIRING`，`Start` 的 context 才被取消（或 `Stop` 才到）的任期走 `HELD → RELEASING → STOPPED`，`Handler` 都不会在已经失效 / 取消的 context 上启动。
- **任期 `Snapshot.Term`**：每次真正进入 `PhaseHeld` 时从 1 单调递增，失租后重抢不复位，从未持有时为 0。`HELD` 期间它是当前任期，其余阶段是最近一次持有的任期；所有回调的 `term` 参数都等于回调执行时的 `Snapshot.Term`。

### 1.5 生命周期观测（`Observer`）

轮询 `Snapshot()` 会漏掉瞬时迁移，也无法得知 `Acquire` 的连续瞬态失败与失租原因。`WithObserver` 注册的回调由 `lease.Server` 在状态机内部同步触发，无需再为每个任期额外起 goroutine 等待 `Session.Done()`：

| 回调 | 触发时机 | 关键保证 |
| --- | --- | --- |
| `OnAcquireError(term, attempt, err)` | `Acquire` 返回将被退避重试的瞬态错误 | `attempt` 与 `Backoff.Wait` 的序号一致，首次失败为 0；停机导致的 context 错误不触发，工作负载宣告失租后的让贤退避也不触发 |
| `OnAcquired(term, claim)` | `Session` 通过有效性检查、`PhaseHeld` 已发布 | 严格先于 `Handler` 执行；拿到时即已失效的 `Session` 不触发；回调执行期间才失效或取消的任期不运行 `Handler` |
| `OnLost(term, claim, reason, err)` | 进入 `PhaseLost` | 先于 `Handler` 的 `ctx` 取消；同一任期至多一次；`reason` 为 `INVALIDATED` 时 `err` 包装 `ErrClaimInvalidated` |
| `OnYielded(term, claim)` | 进入 `PhaseReleasing` 且原因 `YIELDED`（优雅让贤） | 紧随同一次迁移的 `OnTransition` 之后在同一临界区串行触发，同一任期至多一次；让贤不进入 `LOST`、不触发 `OnLost`；让贤期间 `Stop` 到达改走 `STOP` 时不触发 |
| `OnReleased(term, claim, err)` | 该任期的 `Session.Release` 完成 | `err` 汇总 `Release` 与 `InvalidatableSession.Invalidate` 的错误，成功时为 `nil`；优雅让贤成功时为 `nil`，释放失败时的错误同样经此上报并记入 `LastError` |
| `OnFailed(term, claim, err)` | 进入 `PhaseFailed` | `err` 是导致失败的错误（`Handler` 致命错误、被恢复的 panic 或释放错误），`claim` 是失败任期的 `Claim` |
| `OnStopped(term)` | 进入 `PhaseStopped` | 以 `PhaseFailed` 结束的 `Server` 不触发 |
| `OnTransition(Transition)` | 每次 `Phase` 迁移发布之后 | 先于同一迁移对应的高层回调；`Prev` / `Next` 是迁移前后的快照，可据此统计各阶段耗时 |

顺序与并发约束：

- 回调串行触发，全局顺序与状态机严格一致；可以注册多个 `Observer`，按注册顺序依次通知。
- 触发回调时不持有状态锁（发布走 `notifyMu → stateMu` 的锁序，`stateMu` 在回调之前释放），回调内调用 `Server.Snapshot()` 不会死锁，读到的就是 `Transition.Next`。
- 回调在状态机关键路径上同步执行，**不得阻塞或执行慢 I/O**；也**不得在回调内同步重入调用 `Stop()`、`Invalidate()` 或 `Yield` / `YieldCurrent()`**（包级函数与 `Server` 方法都算），否则会死锁。需要时另起 goroutine 或只置位标记。

```go
var acquired, lost, yielded atomic.Int64

metrics := lease.Observer{
	OnTransition: func(tr lease.Transition) {
		// 上一个阶段的停留时长；Term 与 Epoch 可直接作为结构化日志字段或指标标签
		slog.Info("lease transition",
			"from", tr.Prev.Phase, "to", tr.Next.Phase, "reason", tr.Reason,
			"term", tr.Next.Term, "epoch", tr.Next.Claim.Epoch,
			"prev_phase", time.Since(tr.Prev.Since), "err", tr.Err,
		)
	},
	OnAcquireError: func(term uint64, attempt int, err error) {
		slog.Warn("lease acquire failed", "term", term, "attempt", attempt, "err", err)
	},
	OnAcquired: func(term uint64, claim lease.Claim) {
		acquired.Add(1)
	},
	OnLost: func(term uint64, claim lease.Claim, reason lease.LostReason, err error) {
		lost.Add(1)
		slog.Error("lease lost", "term", term, "epoch", claim.Epoch, "reason", reason, "err", err)
	},
	OnYielded: func(term uint64, claim lease.Claim) {
		yielded.Add(1) // 计划内交棒计数，与 lost 分开告警：让贤不进 OnLost、不打失租报警
		slog.Info("lease yielded gracefully", "term", term, "epoch", claim.Epoch)
	},
}

leaseServer, err := lease.NewServer(coordinator, "scanner:ethereum-mainnet", handler,
	lease.WithObserver(metrics),
)
```

### 1.6 工作负载主动宣告失租（`Invalidate`）

主节点网络假死或时钟抖动时，下游存储 / 消息中间件可能已经用 Fencing Token 拒绝了写入（例如 Redis Epoch Fencing 返回 `ErrStaleLeaseEpoch`，或 Kafka 事务返回 `PRODUCER_FENCED`），而本地 `Session.Done()` 还没有感知到失租。此时如果只把错误返回给 `Handler`，会被当作确定性失败（`PhaseFailed` 退出进程）；如果什么都不做，僵尸写入窗口会一直持续到下一次续租失败。

主动宣告有两种等价的方式，都会让任期按失租处理（`LOST → RELEASING → ACQUIRING`）：

- **调用 `lease.Invalidate(ctx)` / `lease.InvalidateWithCause(ctx, cause)`**：包级函数，只对 `ctx` 绑定的当前任期生效，深层组件只需要 `ctx`，不必透传 `*lease.Server`。生效时依次发布 `PhaseLost`（触发 `OnTransition` / `OnLost`）、通知协调器停止续约、取消 `Handler` 的 `ctx`；返回 `true` 表示本次调用完成了宣告。`ctx` 没有绑定任期、任期已结束或已被宣告、`ctx` 来自更早的任期时返回 `false` 且没有副作用，因此调用幂等、并发安全，不会误伤后续新任期。任期按 `ctx` 携带的值定位，`context.WithoutCancel(ctx)` 这类保留值的派生同样有效。`InvalidateWithCause` 额外携带原因，它会保留在 `OnLost` 与 `Transition` 的 `err` 中。`(*lease.Server).Invalidate` / `InvalidateWithCause` 是语义相同的同名方法，区别仅在于只认绑定本 `Server` 的任期。不得在 `Observer` 回调内同步调用，会死锁。
- **让 `Handler` 顶层返回包装 `lease.ErrClaimInvalidated` 的错误**：只在错误能原样到达 `Handler` 顶层时生效，适用于 `Handler` 自己拿到的错误。

> **哨兵路径的边界**：`chainscanner.Scanner.Run` 默认会自动重试 `Consumer` 返回的错误，它们不会从 `Run` 返回给 `Handler`（`ctx` 取消后 `Run` 返回的是 context 错误）。所以默认情况下 `Consumer` 返回的错误——哪怕包装了 `ErrClaimInvalidated`——只会被一遍遍重试，宣告不了失租。让 `Scanner` 内部的错误触发重抢有两条路：
>
> 1. **在组件内部直接调用 `lease.Invalidate(ctx)` / `lease.InvalidateWithCause(ctx, cause)`**（推荐）。它只需要 `ctx`：立即发布 `PhaseLost` 并取消任期 `ctx`，`Scanner` 随之退出，不依赖错误能否到达顶层。
> 2. **给 `Scanner` 配置不可重试错误分类器**：`chainscanner.WithNonRetryableError(func(err error) bool { return errors.Is(err, lease.ErrClaimInvalidated) })`。包装了哨兵的错误不再被重试，`Run` 立即把它**原样返回**（不追加包装），到达 `Handler` 顶层后按失租处理。适合组件只能返回错误、拿不到 `ctx`，或既有代码已经习惯返回哨兵错误的场景。`chainscanner` 不 import `lease`：`errors.Is` 判定发生在应用组装处的这个闭包里。
>
> 两种方式对未确认的回滚点一视同仁：带 `RollbackTo` 的批次失败时回滚点已经记下、游标已退到回滚点，非事务型消费者按 `PendingRollbackTo` 的约定持久化后，下一任期从回滚点续扫。

```go
// 写入路径把 claim.Epoch 当作 Fencing Token 传给下游。下游以更新的 Epoch 拒绝时立即宣告失租。
// 方式一：Scanner.Run 会自动重试 Consumer 的错误，所以在这里直接宣告，不指望错误返回到 Handler。
consumer := chainscanner.ConsumerFunc(func(ctx context.Context, batch chainscanner.ConsumeBatch) error {
	err := store.Write(ctx, epoch, batch)
	if errors.Is(err, store.ErrStaleLeaseEpoch) {
		lease.InvalidateWithCause(ctx, err)
	}
	return err
})

// 方式二：拿不到 ctx 的组件只能返回包装哨兵的错误——分类器让它绕过 Scanner 的重试，原样到达 Handler 顶层。
isInvalidated := func(err error) bool { return errors.Is(err, lease.ErrClaimInvalidated) }
scanner, err := chainscanner.NewScanner(client, consumer, chainscanner.WithNonRetryableError(isInvalidated))

// 哨兵路径对确实能到达 Handler 顶层的错误始终有效，例如在 Handler 里直接加载状态时 Fencing 读被拒绝。
handler := func(ctx context.Context) error {
	initial, err := stateLoader.Load(ctx)
	if errors.Is(err, store.ErrStaleLeaseEpoch) {
		// 按失租重抢，而不是确定性失败。
		return fmt.Errorf("%w: %w", lease.ErrClaimInvalidated, err)
	}
	if err != nil {
		return err
	}
	return scanner.Run(ctx, initial)
}
```

用 `ephemeral.NewServer` 重建 `chainscanner.Server` 时 `Handler` 是 `runner.Run`，没有用户代码在顶层包装错误。`StateLoader.Load` 遇到 Fencing 读被拒绝时同样二选一：在 `Load` 内调用 `lease.Invalidate(ctx)`；或者返回包装哨兵的错误——分类器对状态加载重试同样生效，这类错误不会被重试，`Start` 以 `%w` 保留原始错误链交还给 `Handler`。

配套的可选能力：

- **`InvalidatableSession`**：`Session` 实现该接口时，工作负载宣告失租的瞬间 `Server` 就调用 `Invalidate(cause)` 通知协调器停止续约心跳，不必等到 `Handler` 退出后的 `Release`；未实现时行为不变。实现必须非阻塞，其返回的错误会并入该任期的释放结果，经 `OnReleased`、`Start` 与 `Stop` 上报。实现在调用内部同步关闭 `Done()` 也是安全的：同一任期仍然只发布一次 `PhaseLost`，原因保持 `INVALIDATED`。
- **`WithInvalidateCooldown(d)`**：工作负载主动让贤后的固定冷却。下一轮抢锁开始前等待 `d`，期间处于 `PhaseAcquiring`（对健康探针仍然 `SERVING`），可被 `Stop` 打断；**默认 1s**，负值被忽略。
- **连续失租退避**：冷却之后，`Server` 还按 `Backoff` 对连续宣告失租的任期递增退避——连续第 $n$ 次宣告失租后等待 `Backoff.Wait(ctx, n-1)`（默认 100ms 起、每次翻倍、30s 封顶），同样可被 `Stop` 打断。任何一个以其他方式结束的任期（`Handler` 正常返回、协调器撤销租约）都会把退避复位。因此即使 `Handler` 每个任期都确定性失租（例如下游持续拒绝写入），重抢的间隔也会越来越长，不会热循环；协调器撤销租约（`SESSION_DONE`）不受影响，仍然立即重抢。
- **显式设为 0 的风险**：`WithInvalidateCooldown(0)` 关闭固定冷却，每次宣告失租后只隔 `Backoff` 的延迟就重抢，要连续失租好几轮、退避涨上来之后才慢下来（默认 100ms、200ms、400ms……）。前几轮的重抢明显更快，只有确认这是想要的行为时才这样配置。

### 1.7 任期上下文定制（`WithTermContext`）与主协程同步续锁

有些协调器的 `Session` 需要任期内的额外能力才能工作（例如 etcd 租约的同步续约、剩余 TTL 查询），但 `lease` 包不应默认把原始 `Session`（尤其是 `Release`）透传给下游业务。`WithTermContext` 注册的 `TermContextFunc` 就是这道组装处的钩子：

```go
type TermContextFunc func(ctx context.Context, session Session) context.Context
```

- **触发时机与 `Handler` 启动严格对应**：每次复查通过、真正启动 `Handler` 之前同步执行一次（失租重抢后的新任期再执行一次）。拿到即失效/已停机（`releaseUnheld` 路径）、或在 `OnAcquired` 回调期间才失效/取消的任期，绝不触发钩子。钩子在 `runHandler` 中与 `Handler` 共用同一个 panic 恢复块：钩子 panic 与 `Handler` panic 同等处理（恢复为包装 `ErrHandlerPanic` 的错误、发布 `PhaseFailed`、正常释放 `Session`）。
- **可多次注册、按注册顺序链式执行**：`WithTermContext(nil)` 忽略；某个回调返回 nil 时忽略并沿用前一个 `ctx`。
- **防覆盖保护**：传入首个回调的 ctx 基于 `WithClaim(ctx, claim)`（已携带当任期 `Claim`、继承父 `stopCtx`，尚未绑定任期控制器），调用方也可通过 `session.Claim()` 读取。全部回调执行完毕后，Server 在最外层再包裹当前任期的真实 `Claim`、任期控制器与带取消的 context——回调即使用 `WithClaim` 把 Claim 覆盖成错误值，`Handler` 里读到的仍是当任期真实 Claim；`lease.Invalidate(handlerCtx)` / `(*Server).Invalidate(handlerCtx)` 照常定位本任期。即使回调返回了非派生自父 ctx 的 `context.Background()`，watcher 对父 `stopCtx` 的监听仍保证 `Session.Done()` 关闭、调用 `Invalidate`、或 `Stop` / 父 ctx 取消任意一种发生时 `handlerCtx` 立即取消（父 ctx 取消只取消 `handlerCtx`、不误判为失租）。

契约约束（风格对齐 `Observer`）：回调应基于传入的 ctx 派生（如 `context.WithValue`），**不得阻塞或执行慢 I/O**；**不得在回调中调用 `session.Release`**，也不建议把原始 `Session` 直接放入 ctx 透传给下游——只提取所需的只读或受控子能力（如续约闭包、剩余租期查询、etcd LeaseID）；**不得在回调内同步调用 `Server.Stop` 或 `Invalidate`**（包级函数与 Server 方法都算），需要时另起 goroutine 或只置位标记。

**主协程同步续锁（无后台续约协程）范式**：协调器侧的 `Session` 不启动后台续约协程，`Renew` 只在被调用时同步向协调器（如 etcd）发一次续约并返回剩余租期；组装处用 `WithTermContext` 把它提取成方法值闭包注入每个任期的 ctx，`Handler` 的主循环每推进一步就同步续约一次，并按上次 `Renew` 返回的 `remaining` 为本轮步进注入短于租期的 `stepCtx` 超时预算。续约失败时直接 `return err`，不要 `<-ctx.Done()`：确认失租时 `Session` 已同步关闭 `Done()`，watcher 可能已发布 `PhaseLost` 并取消 `handlerCtx`，即使 watcher 尚未调度，`termControl.finish` 在 `Handler` 退出时也会零竞态复查 `isClosed(session.Done())` 并按失租重抢，不会误发 `PhaseFailed`——续约与业务步进在同一协程串行进行，不存在后台续约协程与主循环并发操作同一 `Session` 的竞态：

```go
// syncRenewSession 是协调器侧 Session 的可选扩展：不启后台协程，Renew 被同步调用时
// 才向 etcd 发一次 keepalive；确认失租时关闭自身 Done 并返回错误。
type syncRenewSession interface {
	lease.Session
	Renew(ctx context.Context) (remaining time.Duration, err error)
}

type renewKey struct{}

func renewFrom(ctx context.Context) (func(context.Context) (time.Duration, error), bool) {
	renew, ok := ctx.Value(renewKey{}).(func(context.Context) (time.Duration, error))
	return renew, ok
}

handler := func(ctx context.Context) error {
	claim, err := lease.RequireClaim(ctx) // 外层保护保证是当前任期的真实 Claim
	if err != nil {
		return err
	}
	renew, ok := renewFrom(ctx)
	if !ok {
		return errors.New("lease session does not support synchronous renew")
	}
	remaining, err := renew(ctx)
	if err != nil {
		return err // 直接返回，不等 <-ctx.Done()（见下方说明）
	}
	for {
		// 本轮步进的超时预算必须短于剩余租期，示例取 remaining 的一半；
		// 实际比例按步进耗时与续约窗口设定，但须严格小于 TTL。
		stepCtx, cancel := context.WithTimeout(ctx, remaining/2)
		err := step(stepCtx, claim) // 一步主循环工作
		cancel()
		if err != nil {
			return err
		}
		remaining, err = renew(ctx)
		if err != nil {
			// 直接返回错误，不等 <-ctx.Done()：确认失租时 Done 已同步关闭，
			// finish 零竞态复查后按失租重抢、不误发 PhaseFailed；瞬态失败时
			// 未关闭 Done，业务可在此改为有界重试或直接返回交上层处理。
			return err
		}
	}
}

leaseServer, err := lease.NewServer(coordinator, "scanner:ethereum-mainnet", handler,
	// 只透传 Renew 方法值这一受控子能力，不向下透传原始 Session。
	lease.WithTermContext(func(ctx context.Context, session lease.Session) context.Context {
		syncSession, ok := session.(syncRenewSession)
		if !ok {
			return ctx
		}
		return context.WithValue(ctx, renewKey{}, syncSession.Renew)
	}),
)
```

续约失败有两种情形，不要混为一谈，代码里都直接 `return err`，切勿 `<-ctx.Done()` 死等：

- **确认失租**（协调器确认租约已丢失，`Session` 已同步关闭 `Done()`）：直接返回即可。watcher 可能抢先发布 `PhaseLost` 并取消 `ctx`，即使它尚未调度，`termControl.finish` 退出时的同步复查也会零竞态判定为失租并重抢，绝不会误发 `PhaseFailed`。
- **瞬态失败**（如网络抖动，`Session` 尚未关闭 `Done()`）：`finish` 不判失租。业务可按需在循环内用有界退避重试续约（总时长应受 `remaining` 与 `stepCtx` 预算约束），或直接返回错误交由上层处理——此时按未失租的致命错误走 `PhaseFailed`。若在此直接 `<-ctx.Done()`，`ctx` 只会在租约最终过期或 `Stop` / 上层取消时才关闭，主循环会被白白挂住，还绕过了 `finish` 的零竞态复查。

### 1.8 优雅让贤（`Yield`）与异常失租（`Invalidate`）使用边界

`Yield` 与 `Invalidate` 都会让当前任期提前结束、释放后重抢，但语义完全不同：**异常失租是事故**（本任期可能已经被下游用更新的 Fencing Token 拒绝，继续假装持有只会扩大僵尸写入窗口），**优雅让贤是计划内交棒**（当前主节点主动、完整地收尾后交出租约，不应触发失租告警）。选错入口的代价是对称的：该失租时让贤，会把一个已经不可信的任期留到 `Release` 才结束；该让贤时失租，会把一次正常交棒打成事故告警并中断协调器的续约心跳。

| 维度 | 优雅让贤 `Yield` | 异常失租 `Invalidate` |
| --- | --- | --- |
| 触发入口 | 返回 `ErrYield` / `Yield(ctx)` / `(*Server).Yield(ctx)` / `(*Server).YieldCurrent()` | 返回 `ErrClaimInvalidated` / `Invalidate(ctx)` / `(*Server).Invalidate(ctx)` |
| 状态路径 | `HELD → RELEASING(YIELDED) → ACQUIRING(REACQUIRE) → HELD`，**不进 `PhaseLost`** | `HELD → LOST → RELEASING → ACQUIRING → HELD` |
| 观测回调 | `OnTransition(YIELDED)` + `OnYielded`；**不触发 `OnLost`**，不应据此告警 | `OnTransition(INVALIDATED/SESSION_DONE)` + `OnLost`，按事故告警 |
| 错误污染 | `ErrYield` 绝不写入 `Snapshot.LastError` / `FinalErr`；`Release` 失败才记释放错误 | 失租原因写入 `LastError`，`INVALIDATED` 时包装 `ErrClaimInvalidated` |
| `InvalidatableSession` | **绝不调用** `Invalidate`；`Handler` 退出后统一 `Release` 正常还锁 | 立即调用 `Invalidate(cause)` 停续约心跳，先于 `Handler` context 取消 |
| `Handler` context | 触发时取消以通知收尾，但租约仍有效，`Handler` 应先收尾落盘再退出 | 发布 `PhaseLost` 后立即取消，`Handler` 不应再写入 |
| 适用场景 | 滚动发布 / 运维 `/step-down`、主动交棒给新主、任期内的计划收尾 | 下游以更新 Epoch 拒绝写入、`Session.Done` 已感知不到的假死 |
| 重抢节奏 | 固定 `WithYieldCooldown`（默认 1s），不叠加 `Backoff`，并复位连续失租计数 | `WithInvalidateCooldown` + 按连续次数递增 `Backoff` |

三种互补的触发入口（与 `Invalidate` 的哨兵 / 包级函数双入口对称，但控制面多一个无 `ctx` 入口）：

1. **顶层哨兵 `lease.ErrYield`**：`Handler` 自行完成收尾后返回它或包装它的错误（`errors.Is` 识别）。只在错误能原样到达 `Handler` 顶层时生效，且不会提前取消 `Handler` 的 `ctx`——收尾必须由 `Handler` 自己执行。深层调用栈吞错误到不了顶层时不要指望它（边界与 `ErrClaimInvalidated` 相同），且 `panic(ErrYield)` 是致命 panic、不是让贤。
2. **任期绑定上下文 `lease.Yield(ctx)` / `(*Server).Yield(ctx)`**：立即触发，取消 `Handler` 的 `ctx` 通知收尾。包级函数只需要 `ctx`，保留值的派生（如 `context.WithoutCancel(ctx)`）同样有效，适合深层组件；`Server` 方法只认绑定本 `Server` 的任期。`Handler` 收尾后以 `nil`、仅取消错误或 `ErrYield` 返回都算让贤终结。
3. **控制面外部触发 `(*Server).YieldCurrent()`**：不需要任何 `ctx`，经 `Server` 内部登记的活跃任期指针定位当前任期，适合运维侧收到 `/step-down` 信号的进程、或组装处持有 `*lease.Server` 的协调逻辑。没有活跃任期（`STARTING` / `ACQUIRING` 含冷却期 / `STOPPED` / `FAILED`）或任期已终结时返回 `false`。

三者都幂等、并发安全：过期任期、无任期、已失租、已让贤、已退出时返回 `false` 且无副作用，不得在 `Observer` 回调内同步重入调用。三者与主协程同步续锁（§1.7）结合时，`Yield` 应在主循环步间触发：续约成功且本轮步进落盘后调用 `lease.Yield(ctx)`，随后在 `WithoutCancel` 派生的有界 context 上完成收尾（租约仍有效，故续约闭包仍可用），最后以 `nil` 或 `ErrYield` 返回；切勿在续约失败的确认失租路径上误用 `Yield`——那是 `Invalidate` 的场景。

```go
// Handler（节选）：计划内交棒点触发让贤，收尾仍在本任期租约内完成。
if shouldHandOff() {
	lease.Yield(ctx) // 入口 2：取消 ctx 通知收尾，不发布 PhaseLost
	flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	err := flushPending(flushCtx) // 在租约仍有效期间落盘；所需续约可用 §1.7 的同步 Renew 闭包
	cancel()
	if err != nil {
		return err // 收尾期真实业务错误：按致命错误 PhaseFailed，绝不被吞成让贤
	}
	return lease.ErrYield // 收尾已完成：以哨兵终结让贤，Server 经 YIELDED 释放并重抢
}
return scanner.Run(ctx, initial)
```

运维侧的 `/step-down` 处理与上例的区别只是触发点在 `Handler` 之外：

```go
mux.HandleFunc("/step-down", func(w http.ResponseWriter, r *http.Request) {
	if leaseServer.YieldCurrent() { // 入口 3：命中当前活跃任期才算交棒已受理
		w.WriteHeader(http.StatusAccepted)
		return
	}
	w.WriteHeader(http.StatusConflict) // 无活跃任期（待机/冷却/已停机），没有可交的棒
})
```

**`WithYieldCooldown` 与热循环风险**：默认 1s，负值忽略，`0` 显式关闭固定等待。冷却只等固定时长、从不按 `Backoff` 递增，所以 `WithYieldCooldown(0)` 时每个任期立即让贤的 `Handler` 会以最快速度自抢成热循环（与失租路径有递增退避兜底不同）。只有交棒节奏确由协调器约束（如对端接管后本进程的 `Acquire` 必然阻塞）时才设 0。

**仲裁优先级**（四条同时成立，由 `termControl` 状态机保证）：

1. **真实失租优先于让贤**：让贤置为收尾中后、`Handler` 尚未退出遇到 `Session.Done` 关闭或 `Invalidate`，立即改为 `PhaseLost` + `OnLost`（`INVALIDATED` 时同步通知 `InvalidatableSession`），不触发 `OnYielded`；`Handler` 返回包装 `ErrClaimInvalidated` 的错误同样如此（该顺序先于 panic 判定，`panic(ErrClaimInvalidated)` 也按既有契约判失租）。
2. **收尾期致命错误与 panic 不吞**：`Handler` 在收尾期间返回非取消、非 `ErrYield` 的业务错误，或发生任何 panic（含 `panic(ErrYield)`、`panic(ErrHandlerPanic 链)`），按致命错误发布 `PhaseFailed(HANDLER_ERROR)` 并释放，不静默当成让贤终结。
3. **`Stop` 优先于让贤重抢**：让贤期间 `Stop` / `Start` context 取消且释放正常时落入 `PhaseStopped(STOP)`（`RELEASING` 走 `STOP` 原因、不触发 `OnYielded`），**绝不能把 `ErrYield` 带进终态发布而误发 `PhaseFailed`**；释放失败则落 `PhaseFailed(RELEASE_ERROR)`，`Start` 与 `Stop` 报同一释放错误。冷却期间 `Stop` 立即打断冷却进 `PhaseStopped`。
4. **让贤释放失败不打死进程**：未同时收到 `Stop` 时，`Release` 的错误照常记入 `LastError` 并经 `OnReleased` 上报，随后与失租路径一致继续进下一轮 `ACQUIRING` 重抢（旧锁由 TTL 兜底过期），避免一次解锁网络抖动退出进程。

对健康探针而言，让贤全程与失租的过渡态无异：`RELEASING(YIELDED)` 与冷却期运行在 `PhaseAcquiring` 时，`leasekeepalive` 的运行期探针 `Check()` 保持 `SERVING`、主节点路由探针 `CheckActive()` 立即 `NOT_SERVING`，重抢持锁后恢复 `SERVING`（见 §2.2），无需 keepalive 子包做任何让贤感知。

## 2. 健康检查与主备状态聚合（`transport/keepalive` & `transport/lease/keepalive`）

### 2.1 `Scanner.Check()` 的单机健康语义

`chainscanner.Scanner` 原生实现 `keepalive.Checker`，其状态判定兼顾了“链头低频出块”与“节点故障停滞”：

| 返回状态 | 触发条件 | 设计原因 |
| --- | --- | --- |
| `NOT_SERVING` | 初始化尚未完成或 `InitialState` 校验失败 | 启动未就绪时拒绝就绪探针 |
| `NOT_SERVING` | 连续出错重试次数 $\ge$ `WithHealthMaxRetry`（默认 5） | 节点 RPC 持续报错或消费持续失败 |
| `NOT_SERVING` | 已知链头高度上界且当前游标落后于上界，同时距上次推进超过 `WithHealthStaleTimeout`（默认 15s） | 精准识别“有新块却卡住不推进”；注意回滚导致的游标回退不算推进，不会掩盖停滞 |
| `SERVING` | 正常追块中，或**已追平链头正在等待新块产生**（`ErrNoNewData`） | 追平链头时没有新块属于正常现象，不应误报为不健康 |

### 2.2 主备部署下的双视图探针（`transport/lease/keepalive`）

在 Kubernetes 等容器编排环境中，如果备节点（Standby）因为没有持有租约而在存活/就绪探针中返回 `NOT_SERVING`，会导致编排系统不断重启备节点甚至拒绝滚动发布。

为此，`leasekeepalive.NewChecker(leaseServer, workload)` 提供了两种互补视图。`workload` 只回答“当前任期是否健康”：

1. **运行期健康视图 `Checker.Check()`（用于 Pod Liveness / Readiness 探针）**：
   - 当实例处于 `PhaseStarting`、`PhaseAcquiring`、`PhaseLost`、`PhaseReleasing`（正常的备节点等待或切换过渡态）时，固定返回 **`SERVING`**；
   - 当实例处于 `PhaseHeld`（主节点持锁运行态）时，委托给 `workload.Check()`，由扫描器的真实健康状态决定；
   - 当实例处于 `PhaseFailed` 或 `PhaseStopped` 时，返回 **`NOT_SERVING`**。
2. **主节点路由视图 `Checker.CheckActive()` / `Checker.ActiveChecker()`（用于流量路由或 Leader 监控）**：
   - **仅当** `Phase == PhaseHeld` 且 `workload.Check() == StatusServing` 时才返回 `SERVING`，其余任何情况均返回 `NOT_SERVING`。
3. **结构化详情报告 `Checker.Report()`**：
   - 配合 `keepalive.WithDetail` 在 HTTP `/healthz` 端点输出完整的 JSON 诊断信息：

```json
{
  "status": "SERVING",
  "active": "NOT_SERVING",
  "role": "standby",
  "lease": {
    "phase": "acquiring",
    "resource": "scanner:ethereum-mainnet",
    "since": "2026-07-11T10:00:00Z"
  },
  "workload": "NOT_SERVING"
}
```

**健康检查端口放在哪一层。** 单机模式下，`chainscanner.WithKeepaliveHTTP` / `WithKeepaliveGRPC` 直接挂载在常驻的 `chainscanner.Server` 上即可，`workload` 就是这个 `Server` 自己（它实现了 `keepalive.Checker`）。主备模式下 `chainscanner.Server` 每个任期都会被 `ephemeral` 重建，监听端口必须挂在 `ephemeral` 外层常驻，否则每次切主都会关闭再打开；`workload` 每次探测都读取当前任期的实例，任期空档期自然 Fail-Closed：

```go
// 工作负载判定不持有任何实例引用：每次探测都读取当前任期的 chainscanner.Server。
workload := basekeepalive.CheckerFunc(func() basekeepalive.Status {
	status, ok := ephemeral.InspectValue(runner, func(server *chainscanner.Server) basekeepalive.Status {
		return server.Check()
	})
	if !ok {
		return basekeepalive.StatusNotServing // 没有任期在运行
	}
	return status
})
runtimeChecker, err := leasekeepalive.NewChecker(leaseServer, workload)
```

实例在 `Start` 之前就进入观测槽，所以刚抢到租约、初始状态还在加载（包括 `WithStateLoaderRetry` 的重试期间）时实例已经可见但 `Check()` 仍是 `NOT_SERVING`：持锁不等于就绪，主节点探针在这段时间 Fail-Closed。任期之间各阶段的探针状态见 [docs/ephemeral.md](ephemeral.md) §4。

## 3. 混合流式客户端与特殊链拓扑（Solana & Hyperliquid）

高吞吐链（Solana 400ms slot、Hyperliquid 高频出块）如果单纯轮询 JSON-RPC 会面临延迟高与节点限流问题；但如果单纯订阅实时流（Streaming），又无法处理启动追块、断线重连缺口与历史分叉回拉。

### 3.1 `client/hybrid`：实时流与历史 RPC 无缝融合

`chain/solana/client/hybrid` 与 `chain/hyperliquid/client/hybrid` 遵循相同的混合架构（各自独立实现，严禁跨链 import）：

1. **有界环形缓存（Bounded Cache）**：后台流订阅器（Solana Yellowstone Geyser gRPC / Hyperliquid Streaming）持续将最新区块推入内存有界缓存，超出容量的旧块自动淘汰，防止消费者变慢时内存无限增长。
2. **按高度命中与缺口回补（Gap Backfill）**：当 `chainscanner` 请求一批高度 `[H_1, ..., H_k]` 时：
   - 优先从实时流缓存中直接命中；
   - 凡是缓存未命中的高度（无论是冷启动追历史、分叉回拉旧高度，还是流断线重连期间漏掉的缺口），自动合并交由底层历史 JSON-RPC `reader` 批量回补，再去重按序组装返回。
3. **自动重连与退避**：流订阅断开时在后台带退避自动重连，期间 `chainscanner` 仍可通过 JSON-RPC 回补平稳运行，对上层 `Adapter` 与 `Scanner` 完全透明。

### 3.2 可插拔 `Topology`：空 Slot 与线性链

`chainscanner` 不硬编码任何链的分叉规则，而是通过 `Topology` 纯函数表达链结构差异：

| 拓扑实现 | 适用链 | 分叉与提交语义 |
| --- | --- | --- |
| `chainscanner.NewDefaultTopology()` | EVM、Bitcoin (UTXO) | 每个高度都有块且含 `ParentHash`；沿 parent 链匹配 `ForkAnchors`，不匹配时按 `1 → 2 → 4 ... 128` 指数回拉 |
| `solana.NewKeepEmptyTopology()` | Solana（保留空 Slot） | 跳过的空 Slot 作为 `IsEmpty() == true` 的占位块交付给 `Consumer`（便于业务感知 Slot 推进），但**空 Slot 绝不进入 `ForkAnchors` 缓存**；分叉对齐只在真实出块之间进行 |
| `solana.NewSkipEmptyTopology()` | Solana（跳过空 Slot） | 空 Slot 既不进入 `ForkAnchors` 也不交付给 `Consumer`，游标跨过空 Slot 直接推进，仅交付真实区块 |
| `hyperliquid.NewLinearTopology()` | Hyperliquid | 线性最终性链，按连续递增高度直接提交，不维护分叉回拉状态 |

## 4. 验证命令

修改 `transport/lease`、`transport/keepalive` 或 `client/hybrid` 后，必须启用 `-race` 运行并发竞态测试：

```bash
go test -race -count=1 ./transport/lease/... ./transport/keepalive/... ./transport/chainscanner/...
go test -race -count=1 ./chain/solana/client/hybrid/... ./chain/hyperliquid/client/hybrid/...
go test -race -count=1 ./ephemeral/...  # lease、lease/keepalive 与 ephemeral 的组合测试
```
