package keepalive

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"reflect"
)

// Status 健康状态（语义对齐 grpc.health.v1.HealthCheckResponse）。
type Status string

const (
	// StatusServing indicates that the service can accept traffic.
	StatusServing Status = "SERVING"
	// StatusNotServing indicates that the service is running but unhealthy.
	StatusNotServing Status = "NOT_SERVING"
	// StatusNotServed indicates that the health server has not started.
	StatusNotServed Status = "NOT_SERVED" // 未启动
)

// Checker 由使用方（如 chainscanner.Server）可选实现，提供业务级健康判定。
//
// 不注入 Checker（默认）：health server 走进程级探活，行为对齐 tx7do keepalive。
// 注入 Checker：HTTP /health 按请求实时调用；gRPC health 后台周期性 SetServingStatus。
type Checker interface {
	Check() Status
}

// CheckerFunc adapts a function to Checker. A nil function fails closed with
// StatusNotServing.
type CheckerFunc func() Status

// Check implements Checker.
func (f CheckerFunc) Check() Status {
	if f == nil {
		return StatusNotServing
	}
	return f()
}

// Server 是健康探针提供者的统一接口。HTTP/gRPC 两种实现都满足它；
// 使用方持有 0~N 个 Server，在 transport.Server 的 Start/Stop 中联动。
type Server interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	// Endpoint 返回 health server 的监听地址，用于 Transporter.Endpoint 或服务发现注册。
	Endpoint() string
}

type options struct {
	network   string // 默认 "tcp"
	address   string // 监听地址，如 ":8080"
	endpoint  string // 显式覆盖算出的 endpoint
	tlsConfig *tls.Config
	checker   Checker            // 可选默认业务级判定
	checkers  map[string]Checker // 可选命名判定（HTTP path / gRPC service）
	detail    func() any         // HTTP health endpoint 可选详情
}

// Option 配置项。
type Option func(*options)

func defaultOptions() *options {
	return &options{network: "tcp", checkers: make(map[string]Checker)}
}

// WithNetwork 设置网络类型（默认 "tcp"）。
func WithNetwork(n string) Option { return func(o *options) { o.network = n } }

// WithAddress 设置监听地址（如 ":8080"）。
func WithAddress(a string) Option { return func(o *options) { o.address = a } }

// WithEndpoint 显式覆盖算出的 endpoint（用于服务发现注册的场景）。
func WithEndpoint(e string) Option { return func(o *options) { o.endpoint = e } }

// WithTLSConfig 设置 TLS 配置（同时影响 HTTP 与 gRPC）。
func WithTLSConfig(t *tls.Config) Option { return func(o *options) { o.tlsConfig = t } }

// WithChecker 注入业务级健康判定。不注入则走进程级探活（对齐 tx7do）。
func WithChecker(c Checker) Option { return func(o *options) { o.checker = c } }

// WithNamedChecker adds a named health check. HTTP exposes it at
// /health/{name}; gRPC uses name as HealthCheckRequest.Service. Names may
// contain ASCII letters, digits, dots, underscores, and hyphens. A duplicate
// name replaces the previous checker. Invalid names or nil checkers make Start
// fail before listening.
func WithNamedChecker(name string, checker Checker) Option {
	return func(o *options) { o.checkers[name] = checker }
}

// WithDetail injects detail into every HTTP health response. It is ignored by
// the gRPC implementation.
func WithDetail(f func() any) Option { return func(o *options) { o.detail = f } }

func validateNamedCheckers(checkers map[string]Checker) error {
	for name, checker := range checkers {
		if !validCheckName(name) {
			return fmt.Errorf("invalid health check name %q", name)
		}
		if isNilChecker(checker) {
			return fmt.Errorf("health check %q has nil checker", name)
		}
	}
	return nil
}

func validateDefaultChecker(checker Checker) error {
	// nil means process-level liveness and is a valid default. A typed nil stored
	// in the interface is configuration corruption and would panic at Check().
	if checker != nil && isNilChecker(checker) {
		return errors.New("default health check has nil checker")
	}
	return nil
}

func isNilChecker(checker Checker) bool {
	if checker == nil {
		return true
	}
	rv := reflect.ValueOf(checker)
	switch rv.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

func validCheckName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '.', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}

func validateServerTLSConfig(config *tls.Config) error {
	if config == nil {
		return nil
	}
	if len(config.Certificates) == 0 && config.GetCertificate == nil && config.GetConfigForClient == nil {
		return fmt.Errorf("TLS config has no certificate source")
	}
	return nil
}
