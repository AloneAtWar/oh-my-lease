// Package leasekeepalive 将租约所有权和工作负载健康状态合并为主备服务的就绪报告。
//
// 边界：Checker 只读取 lease.Snapshotter 和基础 keepalive.Checker，不获取、续期或释放租约，
// 也不启动 HTTP/gRPC server。角色判定来自 lease 快照，工作负载判定仍由被包装 Checker 所有。
//
// 入口是 NewChecker，Report 和 LeaseDetail 是探针详情模型。角色/阶段组合规则集中在 checker.go，
// 不应复制到 transport/lease 或协议 server。修改后运行 go test ./transport/lease/keepalive；
// 涉及状态并发时运行 go test -race ./transport/lease/...。
package leasekeepalive
