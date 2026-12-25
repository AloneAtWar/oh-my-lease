package ephemeral

import "errors"

var (
	// ErrAlreadyRunning 表示槽位或运行器已被另一个运行期占用。Slot.Expose 与 Runner.Run
	// 在并发重入时立即返回它，不排队。
	ErrAlreadyRunning = errors.New("ephemeral: already running")
	// ErrInvalidConfig 表示入口参数不合法：nil 构建函数、nil 服务、nil 观测槽、nil 暴露函数、
	// 非正的 stop 超时，或构建函数在 error 为 nil 时返回了 nil 实例。
	ErrInvalidConfig = errors.New("ephemeral: invalid configuration")
	// ErrStopTimeout 表示 Server.Stop 在 WithStopTimeout 的预算到期之后才返回非 nil 错误。
	// RunServer 把它与 Stop 的原始错误一并 errors.Join 返回：仅由 context 错误组成的结果会被
	// lease.Server 当作纯取消的正常停机，带上哨兵之后清理超时会作为失败暴露出来。
	ErrStopTimeout = errors.New("ephemeral: stop timed out")
	// ErrCloseTimeout 表示 ContextCloser.Close 在 WithCloseTimeout 的预算到期之后才返回非 nil
	// 错误。Runner.Run 把它与 Close 的原始错误一并 errors.Join 返回，语义同 ErrStopTimeout。
	ErrCloseTimeout = errors.New("ephemeral: close timed out")
)
