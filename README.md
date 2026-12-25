# oh-my-lease

`oh-my-lease` 是一个 Go 单活主备租约调度、健康探针与按任期重建运行期基础库。

## 目录结构

```text
lease/             主备租约生命周期管理：抢锁、持锁运行、Fencing Claim、主动失租、优雅让贤与观测钩子
  keepalive/       租约 + 工作负载双视图健康聚合探针（runtime / active）
keepalive/         轻量 HTTP/gRPC 健康探针服务
ephemeral/         零依赖按任期重建运行器：跨任期重建一次性对象并并发安全观测当前实例
```

## 文档

- [主备租约与健康检查指南](docs/lease-and-keepalive.md)
- [按次重建运行器 `ephemeral`](docs/ephemeral.md)

## 安装与验证

需要 Go 1.26.12 或更高版本：

```bash
go get github.com/AloneAtWar/oh-my-lease@v0.1.0
```

本地验证：

```bash
go test -count=1 ./...
go test -race -count=1 ./...
```

## 开源协议

本项目使用 [Apache License 2.0](LICENSE) 开源。
