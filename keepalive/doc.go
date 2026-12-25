// Package keepalive 通过小型可组合的就绪检查器提供 HTTP 和 gRPC 健康端点。
//
// 边界：本包只承载探针协议、聚合 Checker 和服务生命周期，不决定某个工作负载何时健康；
// 该判断由调用方实现 Checker。主备租约与工作负载的组合规则位于 transport/lease/keepalive。
//
// 入口是 NewHTTPServer、NewGRPCServer、Checker 和 WithNamedChecker。新增协议适配分别放入
// http.go 或 grpc.go，共享状态留在 keepalive.go。修改后运行 go test ./transport/keepalive；
// 生命周期或并发变化还应运行 go test -race ./transport/keepalive ./transport/lease/keepalive。
package keepalive
