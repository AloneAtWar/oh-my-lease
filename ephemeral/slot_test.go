package ephemeral

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSlotExposePublishesInstanceOnlyWhileRunning(t *testing.T) {
	var slot Slot[*fakeWorker]
	log := &eventLog{}
	inst := &fakeWorker{log: log}

	// 未暴露：返回 false，且不调用回调。
	if slot.Inspect(func(*fakeWorker) { log.add("idle-inspect") }) {
		t.Fatal("Inspect on an idle slot = true, want false")
	}
	if got := log.list(); len(got) != 0 {
		t.Fatalf("Inspect on an idle slot invoked its callback: %v", got)
	}

	runErr := errors.New("run failed")
	err := slot.Expose(inst, func() error {
		log.add("fn")
		if !slot.Inspect(func(got *fakeWorker) {
			log.add("inspect")
			if got != inst {
				t.Errorf("Inspect saw %p, want the exposed instance %p", got, inst)
			}
		}) {
			t.Error("Inspect during fn = false, want true")
		}
		// fn 为 nil 时只探测不回调：实例仍在暴露，返回 true。
		if !slot.Inspect(nil) {
			t.Error("Inspect(nil) during fn = false, want true")
		}
		return runErr
	})
	if !errors.Is(err, runErr) {
		t.Fatalf("Expose error = %v, want the error returned by fn", err)
	}

	// fn 返回后实例不再可见，槽位也不再持有它的引用（否则上一任期的实例无法被回收）。
	if slot.Inspect(nil) {
		t.Fatal("Inspect after Expose returned = true, want false")
	}
	if slot.inst != nil {
		t.Fatalf("slot still holds the instance %p after Expose returned", slot.inst)
	}
	if got, want := log.list(), []string{"fn", "inspect"}; !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestSlotExposeRejectsInvalidInputWithoutTakingSlot(t *testing.T) {
	var slot Slot[*fakeWorker]

	if err := slot.Expose(&fakeWorker{log: &eventLog{}}, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Expose with nil fn error = %v, want ErrInvalidConfig", err)
	}
	if slot.Inspect(nil) {
		t.Fatal("Expose with nil fn still took the slot")
	}

	var nilSlot *Slot[*fakeWorker]
	err := nilSlot.Expose(nil, func() error { return nil })
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Expose on a nil Slot error = %v, want ErrInvalidConfig", err)
	}
	if nilSlot.Inspect(nil) {
		t.Fatal("Inspect on a nil Slot = true, want false")
	}

	// 被拒绝的调用不影响后续正常占用。
	if err := slot.Expose(&fakeWorker{log: &eventLog{}}, func() error { return nil }); err != nil {
		t.Fatalf("Expose after a rejected call: %v", err)
	}
}

func TestSlotExposeReleasesSlotOnPanic(t *testing.T) {
	var slot Slot[*fakeWorker]

	func() {
		defer func() {
			if recover() == nil {
				t.Error("Expose did not propagate the panic from fn")
			}
		}()
		_ = slot.Expose(&fakeWorker{log: &eventLog{}}, func() error { panic("boom") })
	}()

	if slot.Inspect(nil) {
		t.Fatal("slot is still held after a panic in fn")
	}
	if err := slot.Expose(&fakeWorker{log: &eventLog{}}, func() error { return nil }); err != nil {
		t.Fatalf("Expose after a panic: %v", err)
	}
}

func TestSlotExposeRejectsConcurrentExposeWithoutWaiting(t *testing.T) {
	var slot Slot[*fakeWorker]
	log := &eventLog{}
	first, second := &fakeWorker{id: 1, log: log}, &fakeWorker{id: 2, log: log}
	fnStarted := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)

	go func() {
		firstDone <- slot.Expose(first, func() error {
			close(fnStarted)
			<-release
			return nil
		})
	}()
	awaitSignal(t, fnStarted)

	// 第一个 fn 仍在阻塞：并发进入必须立即失败，既不排队也不执行第二个 fn。
	err := slot.Expose(second, func() error {
		log.add("second-fn")
		return nil
	})
	if !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("concurrent Expose error = %v, want ErrAlreadyRunning", err)
	}
	select {
	case err := <-firstDone:
		t.Fatalf("first Expose returned %v while its fn is still blocked", err)
	default:
	}
	if got := log.list(); len(got) != 0 {
		t.Fatalf("rejected Expose still ran its fn: %v", got)
	}
	if !slot.Inspect(func(got *fakeWorker) {
		if got != first {
			t.Errorf("Inspect saw instance %d, want the first instance", got.id)
		}
	}) {
		t.Fatal("Inspect during the first Expose = false, want true")
	}

	close(release)
	if err := awaitError(t, firstDone); err != nil {
		t.Fatalf("first Expose: %v", err)
	}
	if slot.Inspect(nil) {
		t.Fatal("slot is still held after the first Expose returned")
	}

	// 槽位释放后，第二个实例才能占用。
	err = slot.Expose(second, func() error {
		log.add("second-fn")
		return nil
	})
	if err != nil {
		t.Fatalf("Expose after the first one returned: %v", err)
	}
	if got, want := log.list(), []string{"second-fn"}; !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
}

func TestSlotExposeWaitsForInflightInspectBeforeReleasing(t *testing.T) {
	var slot Slot[*fakeWorker]
	inst := &fakeWorker{id: 1, log: &eventLog{}}
	inspectEntered := make(chan struct{})
	finishInspect := make(chan struct{})
	exposeDone := make(chan error, 1)

	go func() {
		exposeDone <- slot.Expose(inst, func() error {
			// 模拟一个并发探针：它在 fn 返回前拿到读锁，并停在回调里。
			go func() {
				slot.Inspect(func(got *fakeWorker) {
					if got != inst {
						t.Errorf("in-flight Inspect saw instance %d, want %d", got.id, inst.id)
					}
					close(inspectEntered)
					<-finishInspect
				})
			}()
			<-inspectEntered
			return nil
		})
	}()
	awaitSignal(t, inspectEntered)

	// fn 已经返回，但读锁尚未释放：本次 Expose 与下一个 Expose 都不能结束。
	select {
	case err := <-exposeDone:
		t.Fatalf("Expose returned %v before the in-flight Inspect callback finished", err)
	default:
	}
	nextDone := make(chan error, 1)
	go func() {
		nextDone <- slot.Expose(&fakeWorker{id: 2, log: &eventLog{}}, func() error { return nil })
	}()
	select {
	case err := <-nextDone:
		t.Fatalf("next Expose returned %v before the in-flight Inspect callback finished", err)
	default:
	}

	close(finishInspect)
	if err := awaitError(t, exposeDone); err != nil {
		t.Fatalf("Expose: %v", err)
	}
	// 下一个 Expose 与清理写锁竞争：排在清理之后会等到槽位释放并成功，抢在清理之前则
	// 发现槽位仍被占用而立即被拒绝。两种结果都合法，也都不会与尚未结束的回调重叠。
	if err := awaitError(t, nextDone); err != nil && !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("next Expose error = %v, want nil or ErrAlreadyRunning", err)
	}

	// 两者都返回后槽位必然空闲，可以正常占用。
	if slot.Inspect(nil) {
		t.Fatal("slot is still held after both Expose calls returned")
	}
	err := slot.Expose(&fakeWorker{id: 3, log: &eventLog{}}, func() error {
		if !slot.Inspect(func(got *fakeWorker) {
			if got.id != 3 {
				t.Errorf("Inspect saw instance %d, want the newly exposed instance 3", got.id)
			}
		}) {
			t.Error("Inspect during the third Expose = false, want true")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Expose on the released slot: %v", err)
	}
}

// TestSlotConcurrentInspectDuringExposure 在 -race 下反复验证：运行方写入实例状态的同时，
// 任意数量的并发 Inspect 只会看到当前暴露的实例。
func TestSlotConcurrentInspectDuringExposure(t *testing.T) {
	const (
		readers   = 8
		minReads  = 100
		maxWrites = 50_000_000
	)
	var slot Slot[*termWorker]
	inst := &termWorker{id: 1}
	stop := make(chan struct{})
	reads := atomic.Int64{}
	var wg sync.WaitGroup
	for range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				slot.Inspect(func(got *termWorker) {
					reads.Add(1)
					if got != inst {
						t.Errorf("Inspect saw instance %d, want the exposed instance", got.id)
					}
					_ = got.progress.Load()
				})
			}
		}()
	}

	err := slot.Expose(inst, func() error {
		// 持续写入直到探针至少读到 minReads 次，保证本测试不会因调度而空转。
		for i := int64(0); reads.Load() < minReads && i < maxWrites; i++ {
			inst.progress.Store(i)
		}
		return nil
	})
	close(stop)
	wg.Wait()

	if err != nil {
		t.Fatalf("Expose: %v", err)
	}
	if got := reads.Load(); got < minReads {
		t.Fatalf("observations = %d, want at least %d", got, minReads)
	}
}

func TestInspectValueReadsOnlyWhileRunning(t *testing.T) {
	var slot Slot[*fakeWorker]
	var runner *Runner[*fakeWorker]
	runner, err := New(func(context.Context) (*fakeWorker, error) {
		return &fakeWorker{id: 7, log: &eventLog{}, run: func(context.Context) error {
			// 运行期间：从当前实例计算一个与 T 无关类型的值。
			if got, ok := InspectValue(runner, func(w *fakeWorker) int { return w.id * 6 }); !ok || got != 42 {
				t.Errorf("InspectValue during Run = (%d, %v), want (42, true)", got, ok)
			}
			return nil
		}}, nil
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	idOf := func(w *fakeWorker) int { return w.id }
	// 未运行：对 Slot、Runner、其他 Inspector 实现以及 nil 来源，都返回零值与 false。
	sources := map[string]Inspector[*fakeWorker]{
		"idle slot":   &slot,
		"idle runner": runner,
		"custom":      inspectorFunc[*fakeWorker](func(func(*fakeWorker)) bool { return false }),
		"nil":         nil,
		"nil slot":    (*Slot[*fakeWorker])(nil),
		"nil runner":  (*Runner[*fakeWorker])(nil),
	}
	for name, src := range sources {
		if got, ok := InspectValue(src, idOf); ok || got != 0 {
			t.Errorf("InspectValue(%s) = (%d, %v), want (0, false)", name, got, ok)
		}
	}
	if got, ok := InspectValue[*fakeWorker, int](runner, nil); ok || got != 0 {
		t.Errorf("InspectValue with nil fn = (%d, %v), want (0, false)", got, ok)
	}

	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	err = slot.Expose(&fakeWorker{id: 7, log: &eventLog{}}, func() error {
		if got, ok := InspectValue(&slot, idOf); !ok || got != 7 {
			t.Errorf("InspectValue on an exposed slot = (%d, %v), want (7, true)", got, ok)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Expose: %v", err)
	}
}
