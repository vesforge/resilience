package breaker

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vesforge/resilience/core"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestBreakerConsecutiveFailuresAndRecovery(t *testing.T) {
	clk := newFakeClock()
	var transitions []string
	var mu sync.Mutex

	b, err := New(Config{
		Name:              "payments",
		FailureThreshold:  3,
		OpenTimeout:       10 * time.Second,
		HalfOpenMaxProbes: 1,
		SuccessThreshold:  2,
		Clock:             clk,
		OnStateChange: func(name string, from, to State) {
			mu.Lock()
			defer mu.Unlock()
			transitions = append(transitions, name+":"+from.String()+"->"+to.String())
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if b.State() != StateClosed {
		t.Fatalf("got %v, want closed", b.State())
	}

	// context.Canceled should not count as failure by default.
	if err := b.Execute(context.Background(), func(context.Context) error { return context.Canceled }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if b.Counts().TotalFailures != 0 {
		t.Fatalf("expected 0 failures for canceled ctx, got %d", b.Counts().TotalFailures)
	}

	failErr := errors.New("upstream 500")
	for i := 0; i < 3; i++ {
		if err := b.Execute(context.Background(), func(context.Context) error { return failErr }); !errors.Is(err, failErr) {
			t.Fatalf("attempt %d: got %v", i, err)
		}
	}
	if b.State() != StateOpen {
		t.Fatalf("got %v, want open", b.State())
	}

	// Open breaker rejects immediately.
	if err := b.Execute(context.Background(), func(context.Context) error { return nil }); !errors.Is(err, core.ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	// Advance past OpenTimeout -> half-open.
	clk.Advance(10 * time.Second)
	if b.State() != StateHalfOpen {
		t.Fatalf("got %v, want half-open", b.State())
	}

	// Bound half-open probes to 1 in-flight.
	done1, err := b.Allow()
	if err != nil {
		t.Fatalf("first probe Allow: %v", err)
	}
	if _, err := b.Allow(); !errors.Is(err, core.ErrCircuitOpen) {
		t.Fatalf("expected second concurrent probe rejected, got %v", err)
	}
	done1(failErr)
	if b.State() != StateOpen {
		t.Fatalf("expected reopen after failed probe, got %v", b.State())
	}

	// Recover with 2 consecutive successes.
	clk.Advance(10 * time.Second)
	if err := b.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("probe 1 failed: %v", err)
	}
	if b.State() != StateHalfOpen {
		t.Fatalf("expected half-open after 1/2 successes, got %v", b.State())
	}
	val, err := Do(context.Background(), b, func(context.Context) (string, error) { return "ok", nil })
	if err != nil || val != "ok" {
		t.Fatalf("probe 2: got (%q, %v)", val, err)
	}
	if b.State() != StateClosed {
		t.Fatalf("expected closed after 2/2 successes, got %v", b.State())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(transitions) != 5 {
		t.Fatalf("expected 5 transitions, got %v", transitions)
	}
}

func TestBreakerFailureRatioAndWindow(t *testing.T) {
	clk := newFakeClock()
	b, err := New(Config{
		FailureRatio: 0.5,
		MinRequests:  4,
		Window:       5 * time.Second,
		Clock:        clk,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// 2 successes, 1 failure -> still below MinRequests=4.
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
	if b.State() != StateClosed {
		t.Fatal("expected closed below min requests")
	}

	// Advance window -> counts reset.
	clk.Advance(6 * time.Second)
	if b.Counts().Requests != 0 {
		t.Fatalf("expected counts reset after window, got %+v", b.Counts())
	}

	// 2 successes + 2 failures = 50% >= 0.5 with MinRequests=4 -> open.
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return nil })
	_ = b.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
	_ = b.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
	if b.State() != StateOpen {
		t.Fatalf("expected open on 50%% failure ratio, got %v", b.State())
	}
}

func TestBreakerInvalidConfigAndConcurrentStress(t *testing.T) {
	if _, err := New(Config{FailureRatio: 1.5}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	if _, err := New(Config{OpenTimeout: -time.Second}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	if _, err := New(Config{Window: -time.Second}); !errors.Is(err, core.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}

	b, err := New(Config{FailureThreshold: 10, OpenTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	var wg sync.WaitGroup
	var okCount atomic.Int64
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				err := b.Execute(context.Background(), func(context.Context) error {
					if (id+j)%5 == 0 {
						return errors.New("err")
					}
					return nil
				})
				if err == nil {
					okCount.Add(1)
				}
			}
		}(i)
	}
	wg.Wait()
	if okCount.Load() == 0 {
		t.Fatal("expected at least some successful executions")
	}
}

func TestBreakerPanicRecordsFailure(t *testing.T) {
	b, err := New(Config{
		FailureThreshold: 1,
		// Allowlist classifier that ignores unrelated errors.
		IsFailure: func(err error) bool { return errors.Is(err, errUpstream) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		_ = b.Execute(context.Background(), func(context.Context) error {
			panic("boom")
		})
	}()
	if b.State() != StateOpen {
		t.Fatalf("expected open after panic even with allowlist IsFailure, got %v", b.State())
	}
}

var errUpstream = errors.New("upstream")

func TestBreakerHardeningRegressions(t *testing.T) {
	// Reject NaN and Inf FailureRatio.
	for _, r := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := New(Config{FailureRatio: r}); !errors.Is(err, core.ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for FailureRatio=%v, got %v", r, err)
		}
	}

	// Read-only State(), Counts(), and Snapshot() must not fire OnStateChange.
	clk := newFakeClock()
	var stateChanges atomic.Int32
	b, err := New(Config{
		FailureThreshold: 1,
		OpenTimeout:      10 * time.Second,
		Clock:            clk,
		OnStateChange: func(_ string, _, _ State) {
			stateChanges.Add(1)
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_ = b.Execute(context.Background(), func(context.Context) error { return errors.New("fail") })
	if got := stateChanges.Load(); got != 1 {
		t.Fatalf("expected 1 transition to open, got %d", got)
	}
	clk.Advance(10 * time.Second)
	st, counts := b.Snapshot()
	if st != StateHalfOpen || counts.Requests != 0 {
		t.Fatalf("Snapshot got (%v, %+v), want (half-open, zero counts)", st, counts)
	}
	if b.State() != StateHalfOpen || b.Counts().Requests != 0 {
		t.Fatal("State/Counts mismatch with Snapshot")
	}
	if got := stateChanges.Load(); got != 1 {
		t.Fatalf("read-only State/Counts/Snapshot must not fire OnStateChange, got %d", got)
	}

	// FailureRatio evaluates against completed requests, not in-flight Requests.
	rb, err := New(Config{
		FailureRatio: 0.5,
		MinRequests:  2,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	inFlightDone, err := rb.Allow()
	if err != nil {
		t.Fatalf("in-flight Allow: %v", err)
	}
	defer inFlightDone(nil)
	// 1 completed failure + 1 in-flight = Requests:2, completed:1 < MinRequests:2 -> stay closed.
	_ = rb.Execute(context.Background(), func(context.Context) error { return errors.New("fail") })
	if rb.State() != StateClosed {
		t.Fatalf("expected closed with only 1 completed request, got %v", rb.State())
	}
	// 2nd completed request (success) -> 1/2 = 0.5 >= 0.5? No, only failure triggers shouldTripLocked.
	// Another failure -> 2 failures / 3 completed >= 0.5 -> open.
	_ = rb.Execute(context.Background(), func(context.Context) error { return nil })
	_ = rb.Execute(context.Background(), func(context.Context) error { return errors.New("fail2") })
	if rb.State() != StateOpen {
		t.Fatalf("expected open after 2/3 completed failures, got %v", rb.State())
	}

	// Custom IsFailure returning false treats non-nil error as benign success.
	benignErr := errors.New("not found")
	cb, err := New(Config{
		FailureThreshold: 2,
		OpenTimeout:      time.Second,
		SuccessThreshold: 1,
		Clock:            clk,
		IsFailure:        func(err error) bool { return errors.Is(err, errUpstream) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
	_ = cb.Execute(context.Background(), func(context.Context) error { return benignErr })
	if cb.Counts().ConsecutiveFailures != 0 {
		t.Fatalf("expected benign error to reset ConsecutiveFailures, got %d", cb.Counts().ConsecutiveFailures)
	}
	// Trip open, advance to half-open, then benign error closes breaker.
	_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
	_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
	clk.Advance(time.Second)
	_ = cb.Execute(context.Background(), func(context.Context) error { return benignErr })
	if cb.State() != StateClosed {
		t.Fatalf("expected benign error in HalfOpen to close breaker, got %v", cb.State())
	}

	// Custom allowlist IsFailure + context.Canceled must NOT reset ConsecutiveFailures or close HalfOpen.
	_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
	_ = cb.Execute(context.Background(), func(context.Context) error { return context.Canceled })
	if cb.Counts().ConsecutiveFailures != 1 {
		t.Fatalf("context.Canceled must not reset ConsecutiveFailures, got %d", cb.Counts().ConsecutiveFailures)
	}
	_ = cb.Execute(context.Background(), func(context.Context) error { return errUpstream })
	if cb.State() != StateOpen {
		t.Fatalf("expected breaker to open after 2nd upstream failure following cancel, got %v", cb.State())
	}
	clk.Advance(time.Second)
	_ = cb.Execute(context.Background(), func(context.Context) error { return context.Canceled })
	if cb.State() != StateHalfOpen {
		t.Fatalf("context.Canceled in HalfOpen must not close breaker, got %v", cb.State())
	}

	// Nil receiver Execute executes fn directly.
	var nilBreaker *Breaker
	called := false
	if err := nilBreaker.Execute(context.Background(), func(context.Context) error {
		called = true
		return nil
	}); err != nil || !called {
		t.Fatalf("nilBreaker.Execute got err=%v called=%v", err, called)
	}
}

func TestBreakerForceFailureAndCallbackPanics(t *testing.T) {
	clk := newFakeClock()
	errAllowed := errors.New("allowlisted")
	cb, err := New(Config{
		FailureThreshold:  1,
		OpenTimeout:       time.Second,
		HalfOpenMaxProbes: 1,
		Clock:             clk,
		IsFailure:         func(err error) bool { return errors.Is(err, errAllowed) },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// ForceFailure overrides custom allowlist IsFailure.
	_ = cb.Execute(context.Background(), func(context.Context) error {
		return ForceFailure(errors.New("opaque 500"))
	})
	if cb.State() != StateOpen {
		t.Fatalf("expected ForceFailure to open allowlist breaker, got %v", cb.State())
	}

	// Panic inside IsFailure in HalfOpen must release slot and reopen breaker.
	panicToggle := true
	cb2, _ := New(Config{
		FailureThreshold:  1,
		OpenTimeout:       time.Second,
		HalfOpenMaxProbes: 1,
		Clock:             clk,
		IsFailure: func(err error) bool {
			if panicToggle && err != nil && err.Error() == "trigger-is-failure-panic" {
				panic("isFailure boom")
			}
			return errors.Is(err, errAllowed)
		},
	})
	_ = cb2.Execute(context.Background(), func(context.Context) error { return errAllowed })
	clk.Advance(time.Second)
	func() {
		defer func() { _ = recover() }()
		_ = cb2.Execute(context.Background(), func(context.Context) error { return errors.New("trigger-is-failure-panic") })
	}()
	if cb2.State() != StateOpen {
		t.Fatalf("expected panic in IsFailure to reopen HalfOpen breaker, got %v", cb2.State())
	}
	panicToggle = false
	clk.Advance(time.Second)
	if err := cb2.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("expected HalfOpen probe slot released after IsFailure panic, got %v", err)
	}

	// Panic inside OnStateChange on Open->HalfOpen must not leak probe slot.
	panicOSC := true
	cb3, _ := New(Config{
		FailureThreshold:  1,
		OpenTimeout:       time.Second,
		HalfOpenMaxProbes: 1,
		Clock:             clk,
		OnStateChange: func(_ string, from, to State) {
			if panicOSC && from == StateOpen && to == StateHalfOpen {
				panic("osc boom")
			}
		},
	})
	_ = cb3.Execute(context.Background(), func(context.Context) error { return errAllowed })
	clk.Advance(time.Second)
	func() {
		defer func() { _ = recover() }()
		_ = cb3.Execute(context.Background(), func(context.Context) error { return nil })
	}()
	panicOSC = false
	if err := cb3.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("expected HalfOpen probe slot released after OnStateChange panic, got %v", err)
	}
}

func TestBreakerIgnoreAndNilSafety(t *testing.T) {
	if Ignore(nil) != nil {
		t.Fatal("Ignore(nil) must return nil")
	}

	clk := newFakeClock()
	cb, err := New(Config{
		FailureThreshold:  1,
		OpenTimeout:       time.Second,
		HalfOpenMaxProbes: 1,
		Clock:             clk,
		IsFailure:         func(err error) bool { return err != nil },
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	sentinel := errors.New("local abort")
	got := cb.Execute(context.Background(), func(context.Context) error {
		return Ignore(sentinel)
	})
	if !errors.Is(got, sentinel) {
		t.Fatalf("expected sentinel error unwrapped, got %v", got)
	}
	if cb.State() != StateClosed || cb.Counts().TotalFailures != 0 || cb.Counts().TotalSuccesses != 0 {
		t.Fatalf("Ignore must be neutral in Closed state, got state=%v counts=%+v", cb.State(), cb.Counts())
	}

	// Open breaker, advance to HalfOpen, Ignore must release probe without closing or reopening.
	_ = cb.Execute(context.Background(), func(context.Context) error { return errors.New("boom") })
	clk.Advance(time.Second)
	_ = cb.Execute(context.Background(), func(context.Context) error { return Ignore(context.Canceled) })
	if cb.State() != StateHalfOpen {
		t.Fatalf("Ignore in HalfOpen must keep HalfOpen, got %v", cb.State())
	}
	if err := cb.Execute(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("expected HalfOpen probe slot released after Ignore, got %v", err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected closed after successful probe, got %v", cb.State())
	}

	// Nil receiver safety across all methods.
	var nilCB *Breaker
	if nilCB.Name() != "" || nilCB.State() != StateClosed || nilCB.Counts().Requests != 0 {
		t.Fatalf("unexpected nil Breaker state: name=%q state=%v counts=%+v", nilCB.Name(), nilCB.State(), nilCB.Counts())
	}
	st, cnt := nilCB.Snapshot()
	if st != StateClosed || cnt.Requests != 0 {
		t.Fatalf("unexpected nil Snapshot: (%v, %+v)", st, cnt)
	}
	done, err := nilCB.Allow()
	if err != nil || done == nil {
		t.Fatalf("nil Allow got done==nil:%v err:%v", done == nil, err)
	}
	done(errors.New("ignored"))
}
