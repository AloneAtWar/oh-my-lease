// Package lease 仅在协调器授予当前进程指定资源租约期间运行工作负载。
//
// 边界：Coordinator 和 Session 抽象外部选主系统，Server 只管理获取、任期状态机、handler
// 生命周期、释放和退避；本包不实现具体 etcd/Redis coordinator，也不提供网络健康协议，
// 并且是零仓库内部依赖的根基包，不得 import 仓库内其他包。Claim 通过 context 传给
// handler，Snapshotter 为观察者提供只读状态。
//
// 入口是 NewServer、Coordinator、Session 和 Handler；自定义重试实现 Backoff。生命周期有两条
// 观测途径：轮询 Snapshot（Term 随每次真正持锁单调递增），或用 WithObserver 注册 Observer
// 回调（OnTransition 与 OnAcquired / OnLost / OnYielded / OnReleased / OnFailed / OnStopped）。
// 下游已经用 Fencing Token 拒绝写入时，工作负载用包级函数 lease.Invalidate(ctx)（或 Server 的
// 同名方法）主动宣告失租，Server 发布 PhaseLost 并重新抢锁。让 Handler 顶层返回包装
// ErrClaimInvalidated 的错误也可以，但哨兵路径只在错误能到达 Handler 顶层时生效：
// chainscanner.Scanner.Run 这类会自动重试 Consumer 错误的深层调用栈必须在组件内直接调用
// lease.Invalidate(ctx)。
//
// 计划内交棒用优雅让贤 Yield，它与异常失租 Invalidate 的关键差异是：不进入 PhaseLost、
// 不触发 OnLost、不污染 Snapshot.LastError / FinalErr，也不调用
// InvalidatableSession.Invalidate——Handler 在租约仍有效期间安全收尾落盘，退出后 Server
// 发布 RELEASING(YIELDED) 并触发 OnYielded，再统一调用 Session.Release 正常还锁。三种
// 互补触发入口：Handler 顶层返回包装 lease.ErrYield 的错误（哨兵路径，Handler 先自行
// 收尾再返回）；包级函数 lease.Yield(ctx) 或同名 Server 方法（任期绑定上下文，立即取消
// Handler context 通知收尾，深层组件与 WithoutCancel 派生同样适用）；控制面方法
// (*Server).YieldCurrent()（不需要 ctx，适用于运维侧 /step-down）。三者都幂等且并发安全，
// 没有活跃任期、任期已失租或已让贤时返回 false 无副作用。让贤期间真实失租（Session.Done
// 关闭或 Invalidate）始终优先改判失租，Stop 始终优先于让贤重抢。释放后下一轮在
// PhaseAcquiring 等待 WithYieldCooldown（默认 1s，不叠加 Backoff、复位连续失租计数，
// 可被 Stop 打断；设为 0 可致自抢热循环）。
//
// 任期上下文可经 WithTermContext 注册 TermContextFunc 钩子定制：钩子在每次真正启动
// Handler 之前按注册顺序链式执行，从当任期 Session 提取受控的能力子集（续约闭包、剩余
// 租期查询、etcd LeaseID 等）或注入任期级日志/追踪字段，原始 Session 不必暴露给下游。
// 钩子收到的 ctx 已携带当任期 Claim 且继承父 stopCtx、但尚未绑定任期控制器；全部钩子
// 执行完毕后 Server 在最外层再包裹真实 Claim 与任期控制器，所以钩子覆盖 Claim 或返回
// 非派生 ctx（如 context.Background()）都不会破坏核心租约契约，Handler 仍会在失租、
// Invalidate、Yield 与停机时取消。契约约束（不得阻塞、不得在钩子内调用 Release/Stop/
// Invalidate/Yield）见 TermContextFunc 与 option.go。
//
// 规则：状态机固定为 state.go 的 7 个 Phase，不新增第 8 个，失租来源用 LostReason 表达，
// 让贤用 TransitionYielded 表达；迁移只经 transition.go 发布（锁序 notifyMu -> stateMu，
// 回调内调用 Snapshot 不死锁）；任期仲裁与 Handler 运行在 term.go（Handler panic 在这里
// 被恢复成包装 ErrHandlerPanic 的致命错误），主动失租与失租冷却 / 连续失租退避在
// invalidate.go，优雅让贤入口与 Yield 冷却在 yield.go，不得在 Observer 回调内同步调用
// Stop / Invalidate / Yield / YieldCurrent。必须保持单一 active handler 和 Stop 幂等。
// 健康聚合参照 keepalive 子包，服务状态机参照 server_test.go 与 observer_test.go。
// 修改后运行 go test -race ./transport/lease/...。
package lease
