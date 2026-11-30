package service

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/model"
)

type backoffTestPlane struct {
	controlplane.LocalControlPlane
	fail     atomic.Bool
	pulls    atomic.Int32
	pushes   atomic.Int32
	accesses atomic.Int32
}

func (p *backoffTestPlane) SupportsPolling() bool   { return true }
func (p *backoffTestPlane) SupportsReporting() bool { return true }
func (p *backoffTestPlane) Poll(context.Context) (controlplane.Snapshot, error) {
	p.pulls.Add(1)
	if p.fail.Load() {
		return controlplane.Snapshot{}, errors.New("fixture failure")
	}
	return controlplane.Snapshot{}, nil
}
func (p *backoffTestPlane) Report(context.Context, controlplane.ReportPayload) error {
	p.pushes.Add(1)
	if p.fail.Load() {
		return errors.New("fixture failure")
	}
	return nil
}
func (p *backoffTestPlane) ReportAccess(context.Context, controlplane.AccessReport) error {
	p.accesses.Add(1)
	if p.fail.Load() {
		return errors.New("fixture failure")
	}
	return nil
}

func TestAPIBackoffWorkersExponentialAndReset(t *testing.T) {
	for _, kind := range []string{"pull", "push", "access"} {
		t.Run(kind, func(t *testing.T) {
			plane := &backoffTestPlane{}
			plane.fail.Store(true)
			s := reportService(plane)
			s.source = plane
			s.pullResults = make(chan pullResult, 1)
			var calls *atomic.Int32
			var backoff *apiBackoff
			attempt := func() {
				switch kind {
				case "pull":
					s.pullViaAPIAsync(context.Background())
					deadline := time.Now().Add(3 * time.Second)
					for s.pullActive.Load() {
						select {
						case <-s.pullResults:
							s.pullActive.Store(false)
						default:
							runtime.Gosched()
						}
						if time.Now().After(deadline) {
							t.Fatal("pull worker did not settle")
						}
					}
				case "push":
					s.pushReportAsync()
					s.reportWG.Wait()
				case "access":
					s.reportMu.Lock()
					s.startAccessWorkerLocked()
					s.reportMu.Unlock()
					s.reportWG.Wait()
				}
			}
			switch kind {
			case "pull":
				calls, backoff = &plane.pulls, &s.pullBackoff
			case "push":
				calls, backoff = &plane.pushes, &s.pushBackoff
			case "access":
				calls, backoff = &plane.accesses, &s.accessBackoff
				if err := s.enqueueAccessReport(segmentTestReport("retry")); err != nil {
					t.Fatal(err)
				}
			}
			for _, delay := range []int{1, 2, 4, 8, 8} {
				before := calls.Load()
				attempt()
				if calls.Load() != before+1 {
					t.Fatal("expected admitted attempt")
				}
				for i := 0; i < delay; i++ {
					attempt()
				}
				if calls.Load() != before+1 {
					t.Fatalf("%d skipped ticks still issued request", delay)
				}
			}
			plane.fail.Store(false)
			attempt()
			backoff.mu.Lock()
			delay, remaining := backoff.failureDelay, backoff.skipRemaining
			backoff.mu.Unlock()
			if delay != 0 || remaining != 0 {
				t.Fatalf("success did not reset: %d/%d", delay, remaining)
			}
			plane.fail.Store(true)
			if kind == "access" {
				if err := s.enqueueAccessReport(segmentTestReport("after-reset")); err != nil {
					t.Fatal(err)
				}
			}
			attempt()
			before := calls.Load()
			attempt()
			if calls.Load() != before {
				t.Fatal("first failure must skip one tick")
			}
			attempt()
			if calls.Load() != before+1 {
				t.Fatal("reset retained old failure level")
			}
		})
	}
}

func TestUserDeltaIdentityIndexPreservesKernelPaths(t *testing.T) {
	s, k := bandwidthService(t)
	k.running = true
	s.applyUserDelta(context.Background(), "add", []model.UserSpec{{ID: 1, UUID: "old", SpeedLimit: 12}, {ID: 2, UUID: "new"}})
	if k.addCalls != 1 || k.updateCalls != 0 || len(s.lastUsers) != 2 {
		t.Fatal("ordinary delta bypassed atomic add")
	}
	s.applyUserDelta(context.Background(), "add", []model.UserSpec{{ID: 1, UUID: "rotated"}})
	if k.updateCalls != 1 || k.addCalls != 1 {
		t.Fatal("credential rotation bypassed full revocation path")
	}
	s.applyUserDelta(context.Background(), "remove", []model.UserSpec{{ID: 1}})
	if k.removeCalls != 1 || len(s.lastUsers) != 1 || s.lastUsers[0].ID != 2 {
		t.Fatal("removal changed")
	}
}

func TestUserDeltaIndexRetainsDuplicateIdentityRevocation(t *testing.T) {
	base := []model.UserSpec{{ID: 1, UUID: "old"}, {ID: 1, UUID: "new"}}
	if !userDeltaRotatesIdentity(base, []model.UserSpec{{ID: 1, UUID: "new"}}) {
		t.Fatal("duplicate ID hid an old credential")
	}
}

func BenchmarkUserDeltaIdentityIndex(b *testing.B) {
	for _, size := range []int{1000, 10000, 100000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			base := make([]model.UserSpec, size)
			delta := make([]model.UserSpec, size/2)
			for i := range base {
				base[i] = model.UserSpec{ID: i + 1, UUID: fmt.Sprint(i)}
			}
			copy(delta, base[:len(delta)])
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if userDeltaRotatesIdentity(base, delta) {
					b.Fatal("unexpected rotation")
				}
			}
		})
	}
}
