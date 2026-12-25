package ephemeral

import "time"

const (
	defaultStopTimeout  = 5 * time.Second
	defaultCloseTimeout = 5 * time.Second
)

// Option 配置 Runner。它不是泛型，New 与 NewServer 共用同一组配置项。
type Option func(*options)

type options struct {
	stopTimeout  time.Duration
	closeTimeout time.Duration
}

// WithStopTimeout 设置 RunServer 调用 Server.Stop 时的独立超时预算，
// 只对 NewServer 构造的 Runner 生效。非正值保持默认值。
func WithStopTimeout(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.stopTimeout = d
		}
	}
}

// WithCloseTimeout 设置关闭实例时传给 ContextCloser.Close 的独立超时预算；
// io.Closer 没有 context 参数，不受它约束。非正值保持默认值。
func WithCloseTimeout(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.closeTimeout = d
		}
	}
}

func defaultOptions() *options {
	return &options{
		stopTimeout:  defaultStopTimeout,
		closeTimeout: defaultCloseTimeout,
	}
}
