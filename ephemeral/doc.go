// Package ephemeral 按次重建一次性对象，并在多任期调度之间提供安全的运行期观测。
//
// 职责：Runner.Run 每次调用都构建一个新实例、运行它、关闭它，然后才允许下一次调用；
// Slot 让探针在实例运行期间读到当前实例，其余时间一律 Fail-Closed。需要完全控制流的
// 调用方直接组合 Slot.Expose 与 RunServer。
//
// 边界：不抢租约、不做健康判定、不实现 Kratos transport.Server，也不内置错误分类或重试策略；
// 这些属于 transport/lease、transport/keepalive 与应用组装处。本包只依赖 Go 标准库，
// 不 import 仓库内任何其他包（由 depguard 强制）。
//
// 入口是 New、NewServer、Run、Inspect 与 InspectValue。Inspect 回调必须是对当前实例的
// 纯内存瞬时读：不得阻塞或做 I/O，不得把实例引用带出回调，也不得在回调内递归调用 Inspect。
// 并发归属、超时预算以及与 transport/lease 的组合方式见 docs/ephemeral.md。
//
// 规则：观测积木只放 slot.go，生命周期契约只放 server.go，便利封装只放 runner.go，
// 配置项只放 option.go 且保持非泛型，哨兵错误只放 errors.go；不要让本包感知具体业务对象。
// 独立超时清理的相似实现见 transport/lease/server.go。修改后运行 go test -race ./ephemeral
// 和 make lint。
package ephemeral
