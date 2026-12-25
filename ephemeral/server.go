package ephemeral

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Server 是零依赖的结构化生命周期契约，与 Kratos transport.Server 结构一致。
// Start 阻塞运行直到返回 error；Stop 请求其退出。实现必须尊重 context，
// 并容忍在 Start 已返回之后被调用。
type Server interface {
	Start(context.Context) error
	Stop(context.Context) error
}

// RunServer 在独立 goroutine 中运行 srv.Start 并管理其退出，自身不留下任何 goroutine。
//
// 入口先检查参数与 ctx：srv 为 nil、stopTimeout 非正时返回包装 ErrInvalidConfig 的错误；
// ctx 已取消时直接返回 ctx.Err()，两种情况都不会调用 Start 或 Stop。随后以先发生者为准：
//
//   - Start 自行返回且 ctx 仍然有效：直接返回 Start 的 error，不调用 Stop。
//   - ctx 被取消：用一个独立于 ctx、上限为 stopTimeout 的 context 调用 srv.Stop，
//     并等 Start 彻底退出后返回 errors.Join(startErr, stopErr)。两个错误都原样保留，
//     不做分类或吞并。
//
// 先后以 RunServer 观测到 Start 退出那一刻的 ctx 状态判定：取消与 Start 响应取消后返回
// 相邻发生、同时可见时一律按取消处理，Start 已经返回也不会跳过 Stop。
//
// Stop 在 stopTimeout 到期之后才返回非 nil 错误时，stopErr 还会包含 ErrStopTimeout，
// 清理超时因此不会被调用方当作单纯的取消。哨兵只反映清理预算是否到期：Stop 在预算内
// 返回的 context 错误原样透传，不带 ErrStopTimeout。
//
// stopTimeout 是协作式上限，只在 Stop 尊重 context 时生效。RunServer 一定等到 Start
// 返回才结束；实现若无视取消，RunServer 也随之阻塞。
func RunServer(ctx context.Context, srv Server, stopTimeout time.Duration) error {
	if isNil(srv) {
		return fmt.Errorf("%w: nil server", ErrInvalidConfig)
	}
	if stopTimeout <= 0 {
		return fmt.Errorf("%w: stop timeout must be positive, got %s", ErrInvalidConfig, stopTimeout)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var (
		startErr   error
		panicked   bool
		panicValue any
	)
	startDone := make(chan struct{})
	go func() {
		defer close(startDone)
		defer func() {
			if r := recover(); r != nil {
				panicked = true
				panicValue = r
			}
		}()
		startErr = srv.Start(ctx)
	}()

	select {
	case <-ctx.Done():
	case <-startDone:
		// Start 先一步退出不等于自行退出：取消与 Start 响应取消后返回可以都发生在进入这个
		// select 之前，两个 channel 同时就绪时 select 伪随机地选分支。只有此刻 ctx 仍然有效
		// 才是「Start 自行返回」；ctx 已取消就继续走下面的 Stop（Server 契约允许在 Start
		// 已返回之后调用 Stop）。
		if ctx.Err() == nil {
			if panicked {
				panic(panicValue)
			}
			return startErr
		}
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	stopErr := srv.Stop(stopCtx)
	// 哨兵只跟随真正耗尽预算的 Stop，所以判断必须紧贴 Stop 返回：之后再等 Start 退出的
	// 时间不算在 Stop 头上，Stop 在预算内返回的 context 错误也不带哨兵。
	if stopErr != nil && stopCtx.Err() != nil {
		stopErr = errors.Join(fmt.Errorf("%w after %s", ErrStopTimeout, stopTimeout), stopErr)
	}
	// 强制等待 Start 彻底退出：返回之后不再有这个 Server 的运行代码存续，
	// 调用方因此可以立即开始下一个任期。
	<-startDone
	if panicked {
		panic(panicValue)
	}
	return errors.Join(startErr, stopErr)
}
