# 按次重建运行器（`ephemeral`）：多任期调度中的一次性对象与安全观测

本文说明如何用顶层包 `ephemeral` 把“每个任期构建一个新对象”收敛为可以反复调用的一次 `Run`，
并在 `transport/lease` 的任期之间安全地观测当前实例。`ephemeral` 只依赖 Go 标准库，不认识
`lease`、`chainscanner`、Kratos `transport` 或 `keepalive`；这些组合只发生在应用组装处。

## 1. 它解决什么问题

多任期场景（主备切换、配置热重建、长连接故障重启）会让同一进程反复经历
“拿到运行权 → 初始化 → 运行 → 清理 → 再次拿到运行权”。两种常见做法都有问题：

- 进程级单例加散弹式 `Reset`：侵入业务接口，漏重置一处就会把上一任期的状态带进下一任期。
- 直接复用一次性对象：`chainscanner.Server` 这类 Kratos `transport.Server` 设计上只能
  `Start` 一次，第二个任期会得到 `ErrServerAlreadyStarted`；而每个任期新建一个对象之后，
  探针又不知道当前该看哪一个。

`ephemeral` 把两件事分开：**谁来调度任期**（`lease.Server`，或调用方自己的循环）与
**每个任期如何构建、运行、关闭并暴露一个新实例**（`ephemeral`）。

## 2. 两层 API

| 层 | 符号 | 适用 |
| --- | --- | --- |
| 上层，一行式 | `New[T Worker](build, opts...)`、`NewServer[T Server](build, opts...)`，返回 `Runner[T]`；调用 `Run(ctx)` 与 `Inspect(fn)` | 绝大多数场景：每个任期 `build` 一个新实例，运行结束后自动关闭 |
| 底层，正交积木 | `Slot[T].Expose(inst, fn)`、`Slot[T].Inspect(fn)`、`RunServer(ctx, srv, stopTimeout)` | 需要完全控制流：自己决定何时暴露、何时关闭 |
| 观测辅助 | `Inspector[T]`、`InspectValue[T, R](src, fn)` | 探针读取当前实例上的一个值；未运行时得到 `(零值, false)` |

`Runner` 不重复实现任何生命周期逻辑：观测全部委托 `Slot`，`Server` 契约全部委托 `RunServer`，
自身只负责“防重入 → build → 暴露并运行 → 关闭”。配置项 `WithStopTimeout` 与
`WithCloseTimeout` 是非泛型的 `Option`，两个构造器共用。

只需要 `Run(ctx) error` 的对象用 `New`；实现了 `Start` / `Stop` 的对象（包括任何 Kratos
`transport.Server`）用 `NewServer`：

```go
runner, err := ephemeral.New(func(ctx context.Context) (*pipeline.Worker, error) {
	return pipeline.New(ctx, cfg) // 实现 Run(ctx) error，可选实现 Close
})
```

需要完全控制流时直接组合积木，`Expose` 返回时实例已经不可见，可以安全关闭：

```go
var slot ephemeral.Slot[*metrics.Registry]
err := slot.Expose(registry, func() error {
	return ephemeral.RunServer(ctx, probeServer, 5*time.Second)
})
```

## 3. 与 `transport/lease` 组合

租约本身的行为（抢锁、失锁重抢、退避与释放）见
[lease-and-keepalive.md](lease-and-keepalive.md)。`lease.Handler` 收到的 ctx 在失锁时被取消。
把它直接设为 `runner.Run`，一次性对象就能跨任期重建：

```go
runner, err := ephemeral.NewServer(func(ctx context.Context) (*chainscanner.Server, error) {
	claim, _ := lease.ClaimFromContext(ctx) // 本任期的凭证，需要时把 Epoch 作为 fencing token
	// 每个任期新建 Scanner 与插件（Run 不复位插件状态，不要跨任期复用同一个 Scanner）。
	scanner, err := chainscanner.NewScanner(client, consumer)
	if err != nil {
		return nil, err
	}
	// 每个任期重新加载状态：任期 2 的游标来自任期 1 期间的持久化结果。
	loader := chainscanner.StateLoaderFunc(func(context.Context) (chainscanner.InitialState, error) {
		return store.LoadScannerState(claim.Epoch)
	})
	return chainscanner.NewServer(scanner,
		chainscanner.WithStateLoader(loader),
		// 任期开始时的存储闪断在任期内重试，不会让任期直接以 PhaseFailed 结束。
		chainscanner.WithStateLoaderRetry(),
	)
}, ephemeral.WithStopTimeout(3*time.Second))
if err != nil {
	return err
}
leaseServer, err := lease.NewServer(coordinator, "scanner:ethereum-mainnet", runner.Run)
```

`chainscanner` 的接入细节（按任期重建、自适应延迟的跨任期继承、不可重试错误分类器）见
[lease-and-keepalive.md](lease-and-keepalive.md) §1.2 与 §1.6。

一个任期内的顺序：

1. lease 抢到租约，调用 `runner.Run(ctx)`；
2. `build(ctx)` 构建新实例；失败则原样返回错误，lease 释放租约并把错误交给 Kratos，不重抢；
3. 实例进入观测槽（探针从此刻可见），随后 `RunServer` 调用 `Start(ctx)`（内部先加载初始状态）；
4. 租约丢失 → ctx 取消 → `RunServer` 用独立超时调用 `Stop`，并等 `Start` 彻底返回；
5. 实例撤出观测槽（此后探针返回 `false`），再调用 `Close`（如果实现了关闭契约）；
6. `Run` 返回，lease 释放旧 Session 并重抢，下一个任期从第 2 步重新开始。

第 2 步如果 `build` 期间 ctx 已被取消，实例既不暴露也不运行，但仍调用 `Close` 释放它刚占用的
资源，`Run` 返回取消错误。第 3 步实例先于 `Start` 可见，探针读到的实例可能尚未开始服务，
实例自己的健康判定要覆盖这个窗口。

构建与观测不重叠：下一个任期一定在上一个实例完全退出、不可见、关闭之后才开始。

## 4. 运行期观测与健康探针

```go
workload := basekeepalive.CheckerFunc(func() basekeepalive.Status {
	// 未运行时 InspectValue 返回 false：探针不读取任何过期实例，自然 Fail-Closed。
	status, ok := ephemeral.InspectValue(runner, func(server *chainscanner.Server) basekeepalive.Status {
		return server.Check()
	})
	if !ok {
		return basekeepalive.StatusNotServing
	}
	return status
})
runtimeChecker, err := leasekeepalive.NewChecker(leaseServer, workload)
```

健康检查端口因此始终挂在这层常驻的 `healthServer` 上，跨任期不开关。不要改用
`chainscanner.WithKeepaliveHTTP` / `WithKeepaliveGRPC` 给按任期重建的 `chainscanner.Server` 挂载探针：
监听端口会随每个任期打开又关闭。这两个选项只适合单机模式下常驻的 `chainscanner.Server`。

`leasekeepalive` 负责角色视图：备节点的等待与切换过渡态报告 `SERVING`，持锁期间交给 `workload`；
`workload` 只回答“当前任期是否健康”。两者组合后：

| 租约阶段 | 是否有可见实例 | `/health`（运行期） | `/health/active`（主节点） |
| --- | --- | --- | --- |
| `STARTING` / `ACQUIRING` / `RELEASING` | 否 | `SERVING` | `NOT_SERVING` |
| `LOST` | 是，上一任期的实例直到 `Start` 返回 | `SERVING` | `NOT_SERVING` |
| `HELD`，实例可见 | 是 | 实例的健康状态 | 实例的健康状态 |
| `HELD`，实例尚未构建完成 | 否 | `NOT_SERVING` | `NOT_SERVING` |
| `STOPPED` / `FAILED` | 否 | `NOT_SERVING` | `NOT_SERVING` |

第四行是刻意的 Fail-Closed：刚抢到租约时实例还没构建完成，不能因为“已持锁”就报告就绪。
该窗口出现在每次抢到租约之后，持续一次 `build` 的时长。

可见性与租约阶段并不同步：实例在 `Start` 之前进入观测槽，在 `Start` 返回之后才撤出。失锁时
lease 先进入 `LOST` 再取消任期，实例要等 `Start` 彻底返回才撤出，所以不会出现“仍为 `HELD`
但实例已撤出”的窗口；反过来 `LOST` 期间正在停止的实例仍然可见，不过两个视图在 `HELD` 之外
都不读取实例，探针不会读到它。

## 5. 生命周期与错误语义

`Runner.Run(ctx)`：

| 情况 | 结果 |
| --- | --- |
| ctx 已取消 | 返回 `ctx.Err()`，不调用 `build` |
| 已有任期在进行（包括构建阶段） | 立即返回 `ErrAlreadyRunning`，不排队 |
| `build` 返回 error | 原样返回该 error；不占用观测槽，不调用 `Close` |
| `build` 在 error 为 nil 时返回 nil 实例 | 返回包装 `ErrInvalidConfig` 的错误 |
| `build` 期间 ctx 被取消 | 不运行也不暴露实例，但调用 `Close` 释放它；返回 `errors.Join(ctx.Err(), closeErr)` |
| 其余情况 | `errors.Join(runErr, closeErr)`；`run` panic 时 panic 原样传播，`Close` 仍然执行 |

`RunServer(ctx, srv, stopTimeout)` 以先发生者为准：

| 情况 | 结果 |
| --- | --- |
| `srv` 为 nil，或 `stopTimeout` 非正 | 返回包装 `ErrInvalidConfig` 的错误 |
| ctx 已取消 | 返回 `ctx.Err()`，不调用 `Start` / `Stop` |
| `Start` 在 ctx 取消前自行返回 | 原样返回其 error，不调用 `Stop` |
| ctx 取消 | 用独立于 ctx、上限为 `stopTimeout` 的 context 调用 `Stop`，等 `Start` 返回后返回 `errors.Join(startErr, stopErr)`；`Stop` 在预算到期后才返回非 nil 错误时，`stopErr` 额外包含 `ErrStopTimeout` |

「先发生」以 `RunServer` 观测到 `Start` 退出那一刻的 ctx 状态判定：取消与 `Start` 响应取消后返回
相邻发生、同时可见时一律按取消处理，`Start` 已经返回也不会跳过 `Stop`（`Server` 契约允许在
`Start` 已返回之后调用 `Stop`）。

两者都不做错误分类：`context.Canceled` 不会被吞掉或转换，关闭错误也不会被取消掩盖——即使
运行因取消而结束，`errors.Is(err, closeErr)` 仍然成立，`lease.Server.Stop` 因此会把它报告为
失败，而不是当作正常关闭。

`lease.Server` 只把“仅由 context 错误组成”的结果当作正常停机，所以清理超时需要自己的哨兵：
`Close` / `Stop` 在 `WithCloseTimeout` / `WithStopTimeout` 的预算到期之后才返回非 nil 错误时，
结果里会加入 `ErrCloseTimeout` / `ErrStopTimeout`，原始错误原样保留。一个尊重 context、超时后
返回 `context.DeadlineExceeded` 的 `Close` 因此不会被误判为纯取消：`lease.Server.Stop` 返回
包含 `ErrCloseTimeout` 的错误，租约阶段停在 `FAILED`，`Snapshot().LastError` 记录这次清理失败。
哨兵只反映清理预算是否到期：`Close` / `Stop` 在预算内返回的 context 错误（例如实现内部的
deadline）原样透传，仍会被 `lease.Server` 视为取消；需要区分这类错误时，请让实现把它包装成
带自有哨兵的错误。

关闭契约有两种：`ContextCloser.Close(ctx)` 收到独立超时的 context，预算由 `WithCloseTimeout`
配置；`io.Closer.Close()` 没有 context，无法限时，直接同步调用。两者都不实现时不关闭。

## 6. 并发约束

`Inspect` 回调必须是对当前实例的纯内存瞬时读：

- 不得阻塞或做 I/O（网络、磁盘、锁竞争、`time.Sleep`）；
- 不得把实例引用保存到回调之外，逃逸的引用可能在任期结束后被继续使用；
- 不得在回调内再次调用 `Inspect`：读锁的可重入性以“没有写者排队”为前提，而任期随时可能结束，
  写者一到就会死锁。

回调执行期间观测槽无法完成释放：`Run` 的返回与下一个任期的开始都会被推迟，新来的 `Inspect`
也会等待。

实例自身的并发读安全由实例负责。`Slot` 只保证引用的发布与撤回是同步的，以及 `Close` 不会
与任何 `Inspect` 回调重叠；实例在运行期间被探针读取的状态必须自己用原子操作或锁保护
（`chainscanner.Scanner` 的游标与健康状态即是如此）。

并发与排队归属：

| 操作 | 归属 |
| --- | --- |
| 任期数量 | `Runner` 与 `Slot` 保证同一时刻最多一个；并发进入立即得到 `ErrAlreadyRunning`，是否重试、退避或排队由调用方决定（`lease.Server` 自身保证同一时刻只有一个 Handler） |
| `Inspect` | 任意数量并发；不会被运行中的任期阻塞，只在槽位发布或释放的瞬间短暂等待 |
| `RunServer` | 恰好启动一个 goroutine 运行 `Start`；`Stop` 在调用 `RunServer` 的 goroutine 中执行 |
| 实例可见窗口 | 从发布到运行函数返回；构建中、关闭中、已结束均不可见 |

## 7. 超时预算（与 `lease.Server` / Kubernetes 联用）

三段清理预算都是协作式的：只在实现尊重 context 时生效，`io.Closer` 与无视取消的 `Start`
无法被强制中断。

| 阶段 | 配置 | 默认值 | 约束对象 |
| --- | --- | --- | --- |
| 停止一次性 Server | `ephemeral.WithStopTimeout` | 5s | `Server.Stop(ctx)` |
| 关闭实例 | `ephemeral.WithCloseTimeout` | 5s | `ContextCloser.Close(ctx)` |
| 释放租约 | `lease.WithReleaseTimeout` | 10s | `Session.Release(ctx)` |

Kratos 收到终止信号后先取消应用 ctx，再以独立超时调用各 `transport.Server.Stop`
（`kratos.StopTimeout`，默认不设上限）。对 `lease.Server` 而言，最坏情况的优雅退出耗时是：

```text
stopTimeout + closeTimeout + releaseTimeout + 余量
    <   kratos.StopTimeout（未设置时没有上限）
    ≤   terminationGracePeriodSeconds
```

默认预算之和为 20s，只比 Kubernetes 默认的 30s 宽限期少 10s 余量。生产环境建议二选一：把
`terminationGracePeriodSeconds` 提高到 45–60s；或收紧预算（例如 stop 3s / close 2s /
release 5s）并显式设置 `kratos.StopTimeout`。配比原则：

- `stopTimeout` 不小于 Server 自身排空所需的时间，例如 HTTP 连接排空；
- `closeTimeout` 不小于实例刷出缓冲所需的时间；
- `releaseTimeout` 不小于协调器的一次往返；
- 三者之和加至少 5s 余量必须小于上层预算，否则进程会在清理途中被 `SIGKILL`，租约只能等 TTL 过期。

失锁切换走的是同一串预算：新任期最早在 `stopTimeout + closeTimeout + releaseTimeout` 之后才能
开始（还要加上重新抢租约的时间）。业务应依赖 `Claim.Epoch` 做 fencing，而不是依赖切换速度。

探针侧没有预算问题：`Inspect` 不等待运行中的任期，Kubernetes 探针的 `timeoutSeconds`
（默认 1s）只需要覆盖一次瞬时读。

## 8. 非目标

- 不放在 `transport/` 下，不实现 Kratos `transport.Server`；
- 不内置业务级错误分类或重试策略；
- 不创建 `utils` / `helpers` / `common` 杂项包；
- 不内置 `WithHideOnStop` 等过早细化的开关。

## 9. 验证命令

```bash
go test -race -count=1 ./ephemeral/...
go test -race -count=1 ./transport/lease/... ./transport/chainscanner/...
make lint        # depguard 强制 ephemeral 只 import Go 标准库
```
