package lease

import "time"

// 本文件是生命周期状态对外发布的唯一通道。外层 notifyMu 串行化“修改状态 + 触发回调”，
// 内层 stateMu 只保护状态本身，锁序固定为 notifyMu -> stateMu：swap 返回时 stateMu 已经释放，
// 回调在仍持有 notifyMu 的情况下串行触发。因此回调内调用 Snapshot 不会死锁，
// 全局回调顺序与状态机严格一致，且任意时刻只有一个回调在执行。

// transition 发布一次 Phase 迁移：更新状态后依次通知 OnTransition，进入 PhaseFailed /
// PhaseStopped 时紧接着通知 OnFailed / OnStopped。
//
// 目标 Phase 与当前相同时什么都不做（也不刷新 Since）：重复进入同一 Phase 不是迁移。
// 终态因此不会被二次发布——Handler 致命错误在 Release 前发布 FAILED 之后，Start 退出时不再重发；
// Stop 先于 Start 发布的 STOPPED 也不会在 Start 退出时重发。
func (s *Server) transition(phase Phase, claim Claim, reason TransitionReason, err error) {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	prev, next := s.swap(func(st *Snapshot) {
		if st.Phase == phase {
			return
		}
		st.Phase = phase
		st.Claim = claim
		st.Since = time.Now()
		if err != nil && !isCancelOnly(err) {
			st.LastError = err
		}
	})
	if prev.Phase == phase {
		return
	}
	s.notifyTransition(Transition{Prev: prev, Next: next, Reason: reason, Err: err})
	switch phase {
	case PhaseFailed:
		s.notifyFailed(next.Term, next.Claim, err)
	case PhaseStopped:
		s.notifyStopped(next.Term)
	case PhaseReleasing:
		if reason == TransitionYielded {
			s.notifyYielded(next.Term, next.Claim)
		}
	}
}

// enterHeld 为通过有效性检查的 Session 分配下一个任期并发布 PhaseHeld，随后通知 OnAcquired。
// Term 只在这里自增，且与 HELD 的发布及 activeTerm 登记处于同一个临界区，所以回调与快照
// 看到的任期号一致，且在真正进入 PhaseHeld 之前 YieldCurrent 绝不会提前命中。
func (s *Server) enterHeld(claim Claim, ctl *termControl) uint64 {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	prev, next := s.swap(func(st *Snapshot) {
		st.Term++
		st.Phase = PhaseHeld
		st.Claim = claim
		st.Since = time.Now()
		s.activeTerm.Store(ctl)
	})
	s.notifyTransition(Transition{Prev: prev, Next: next, Reason: TransitionAcquired})
	s.notifyAcquired(next.Term, claim)
	return next.Term
}

// publishLost 发布 PhaseLost 并通知 OnLost，同一任期至多走到这里一次：已持有的任期由
// termControl 仲裁，拿到时即已失效的 Session 由 runTerm 的同步检查直接调用。
func (s *Server) publishLost(claim Claim, reason LostReason, cause error) {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	prev, next := s.swap(func(st *Snapshot) {
		st.Phase = PhaseLost
		st.Claim = claim
		st.Since = time.Now()
		if cause != nil && !isCancelOnly(cause) {
			st.LastError = cause
		}
	})
	s.notifyTransition(Transition{Prev: prev, Next: next, Reason: reason.transition(), Err: cause})
	s.notifyLost(next.Term, claim, reason, cause)
}

// transition 返回该失租原因对应的迁移原因。
func (r LostReason) transition() TransitionReason {
	switch r {
	case LostReasonInvalidated:
		return TransitionInvalidated
	default:
		return TransitionSessionDone
	}
}

// swap 在 stateMu 保护下修改状态并返回修改前后的副本。调用方必须已持有 notifyMu。
func (s *Server) swap(mutate func(*Snapshot)) (prev, next Snapshot) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	prev = s.state
	mutate(&s.state)
	return prev, s.state
}

// recordStateError 记录最近的非取消生命周期错误，不发布迁移事件。
func (s *Server) recordStateError(err error) {
	if err == nil || isCancelOnly(err) {
		return
	}
	s.stateMu.Lock()
	s.state.LastError = err
	s.stateMu.Unlock()
}

// clearClaim 静默清零 Claim，不发布迁移事件，用于 FAILED 之后的收尾，使 FAILED 终态与其他终态
// 一样不带 Claim：Handler 致命错误在 Release 之前发布 FAILED，Release 完成后清零；释放失败的
// RELEASE_ERROR 带着 Claim 发布之后同样清零。
func (s *Server) clearClaim() {
	s.stateMu.Lock()
	s.state.Claim = Claim{}
	s.stateMu.Unlock()
}

// 以下 notify* 方法按注册顺序通知观测者。notifyAcquireError 与 notifyReleased 没有对应的
// 状态变更，由调用方在锁外调用并自行持有 notifyMu；其余方法要求调用方已持有 notifyMu，
// 以便与发布它们的迁移保持在同一个临界区内。

func (s *Server) notifyTransition(t Transition) {
	for _, obs := range s.observers {
		if obs.OnTransition != nil {
			obs.OnTransition(t)
		}
	}
}

func (s *Server) notifyAcquireError(term uint64, attempt int, err error) {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	for _, obs := range s.observers {
		if obs.OnAcquireError != nil {
			obs.OnAcquireError(term, attempt, err)
		}
	}
}

func (s *Server) notifyAcquired(term uint64, claim Claim) {
	for _, obs := range s.observers {
		if obs.OnAcquired != nil {
			obs.OnAcquired(term, claim)
		}
	}
}

func (s *Server) notifyLost(term uint64, claim Claim, reason LostReason, err error) {
	for _, obs := range s.observers {
		if obs.OnLost != nil {
			obs.OnLost(term, claim, reason, err)
		}
	}
}

func (s *Server) notifyYielded(term uint64, claim Claim) {
	for _, obs := range s.observers {
		if obs.OnYielded != nil {
			obs.OnYielded(term, claim)
		}
	}
}

func (s *Server) notifyReleased(term uint64, claim Claim, err error) {
	s.notifyMu.Lock()
	defer s.notifyMu.Unlock()
	for _, obs := range s.observers {
		if obs.OnReleased != nil {
			obs.OnReleased(term, claim, err)
		}
	}
}

func (s *Server) notifyFailed(term uint64, claim Claim, err error) {
	for _, obs := range s.observers {
		if obs.OnFailed != nil {
			obs.OnFailed(term, claim, err)
		}
	}
}

func (s *Server) notifyStopped(term uint64) {
	for _, obs := range s.observers {
		if obs.OnStopped != nil {
			obs.OnStopped(term)
		}
	}
}

// isEmpty 报告 Observer 是否没有任何回调。
func (o Observer) isEmpty() bool {
	return o.OnAcquireError == nil && o.OnAcquired == nil && o.OnLost == nil && o.OnYielded == nil &&
		o.OnReleased == nil && o.OnFailed == nil && o.OnStopped == nil && o.OnTransition == nil
}
