package xray

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/micah123321/mi-node/internal/tracker"
	appstats "github.com/xtls/xray-core/app/stats"
	xrayCore "github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/stats"
)

// No listeners, routes, credentials, databases or real kernel instances start.
func retirementStatsFixture(t testing.TB, x *Xray, users []model.UserSpec, protocol string) *retiringStatsManager {
	t.Helper()
	base, err := appstats.NewManager(context.Background(), &appstats.Config{})
	if err != nil {
		t.Fatal(err)
	}
	mgr := &retiringStatsManager{Manager: base, counters: make(map[string]*retiringCounter)}
	inst := new(xrayCore.Instance)
	if err := inst.AddFeature(base); err != nil {
		t.Fatal(err)
	}
	x.instance, x.users, x.protocol = inst, users, protocol
	x.statsTracker = mgr
	mgr.setLateSink(x, protocol, users)
	return mgr
}

func retirementCounter(t testing.TB, mgr stats.Manager, uid int) stats.Counter {
	t.Helper()
	c, err := stats.GetOrRegisterCounter(mgr, counterName(uid, "uplink"))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRetirementXrayReaddAndNativeTail(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	users := []model.UserSpec{{ID: 1, UUID: "synthetic"}}
	mgr := retirementStatsFixture(t, x, users, "vless")
	tr := tracker.New()
	sample := func() map[int][2]int64 {
		traffic, ips, count, err := x.GetUserTraffic(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		tr.Process(traffic, ips, count)
		return traffic
	}
	old := retirementCounter(t, mgr, 1)
	old.Add(100)
	sample()
	x.users = nil
	old.Add(25)
	if sample()[1][0] != 125 {
		t.Fatal("final native counter not published")
	}
	if len(x.statsEmails) != 0 || len(x.cumTraffic) != 0 || len(mgr.counters) != 0 {
		t.Fatal("retired native state remained indexed")
	}
	x.users = users
	current := retirementCounter(t, mgr, 1)
	current.Add(200)
	old.Add(30)
	if got := sample()[1][0]; got != 355 {
		t.Fatalf("re-add before absence must continue the old epoch: %d", got)
	}
	old.Add(40)
	sample()
	x.users = nil
	sample()
	sample()
	if got := sample(); len(got) != 0 {
		t.Fatalf("expected absence after final confirmation: %v", got)
	}
	old.Add(50)
	sample()
	sample()
	sample()
	if got := tr.FlushTraffic()[1][0]; got != 445 {
		t.Fatalf("native tail/re-add=%d, want 445", got)
	}
	if len(x.statsEmails) != 0 || len(x.cumTraffic) != 0 || len(x.trafficGap) != 0 || len(mgr.counters) != 0 {
		t.Fatal("history remained indexed")
	}
}

func TestRetirementXrayHistoryBounded(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	mgr := retirementStatsFixture(t, x, nil, "vless")
	tr := tracker.New()
	for uid := 1; uid <= 2000; uid++ {
		x.users = []model.UserSpec{{ID: uid, UUID: "synthetic"}}
		retirementCounter(t, mgr, uid).Add(3)
		x.mu.Lock()
		x.aggregateStats() // internal reads must not advance retirement
		x.mu.Unlock()
		x.users = nil
		for phase := range 3 {
			traffic, ips, n, err := x.GetUserTraffic(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if phase < 2 && traffic[uid][0] != 3 {
				t.Fatalf("final/confirmation phase %d lost traffic: %v", phase, traffic)
			}
			if phase == 2 && len(traffic) != 0 {
				t.Fatalf("retired user remained visible: %v", traffic)
			}
			tr.Process(traffic, ips, n)
		}
		if len(x.statsEmails) != 0 || len(x.cumTraffic) != 0 || len(x.trafficGap) != 0 || len(mgr.counters) != 0 {
			t.Fatalf("history leaked at UID %d", uid)
		}
	}
	if got := tr.FlushTraffic(); len(got) != 2000 {
		t.Fatalf("pending history=%d", len(got))
	}
}

func TestRetirementXrayConcurrentNativeFinalTransfer(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	mgr := retirementStatsFixture(t, x, []model.UserSpec{{ID: 1}}, "vless")
	counter := retirementCounter(t, mgr, 1)
	x.GetUserTraffic(context.Background())
	x.users = nil
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				counter.Add(1)
			}
		}()
	}
	tr := tracker.New()
	for range 100 {
		traffic, ips, n, _ := x.GetUserTraffic(context.Background())
		tr.Process(traffic, ips, n)
	}
	wg.Wait()
	for range 4 {
		traffic, ips, n, _ := x.GetUserTraffic(context.Background())
		tr.Process(traffic, ips, n)
	}
	if got := tr.FlushTraffic()[1][0]; got != 8000 {
		t.Fatalf("concurrent native transfer=%d", got)
	}
}

func TestRetirementXrayStopRestartWithoutCounterResetLoss(t *testing.T) {
	for _, sampleStopped := range []bool{false, true} {
		t.Run(fmt.Sprint(sampleStopped), func(t *testing.T) {
			x := New(config.KernelConfig{ConfigDir: t.TempDir()})
			users := []model.UserSpec{{ID: 1}}
			mgr := retirementStatsFixture(t, x, users, "vless")
			counter := retirementCounter(t, mgr, 1)
			tr := tracker.New()
			sample := func() {
				traffic, ips, n, err := x.GetUserTraffic(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				tr.Process(traffic, ips, n)
			}
			counter.Add(100)
			sample()
			counter.Add(25)
			x.Stop()
			if sampleStopped {
				sample()
			}
			counter.Add(30) // counter retained by a shutting-down native writer
			mgr = retirementStatsFixture(t, x, users, "vless")
			retirementCounter(t, mgr, 1).Add(300)
			sample()
			sample()
			if got := tr.FlushTraffic()[1][0]; got != 455 {
				t.Fatalf("stop/restart=%d", got)
			}
		})
	}
}

func TestRetirementXrayFinalSnapshotPhases(t *testing.T) {
	for _, stopped := range []bool{false, true} {
		t.Run(fmt.Sprint(stopped), func(t *testing.T) {
			x := New(config.KernelConfig{ConfigDir: t.TempDir()})
			mgr := retirementStatsFixture(t, x, []model.UserSpec{{ID: 1}}, "vless")
			old := retirementCounter(t, mgr, 1)
			old.Add(100)
			x.aggregateStats()
			if stopped {
				x.Stop()
			} else {
				x.users = nil
			}
			tr := tracker.New()
			for phase := range 3 {
				// Internal lifecycle reads must not consume either public snapshot.
				x.aggregateStats()
				traffic, ips, n, err := x.GetUserTraffic(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if phase < 2 && traffic[1][0] != 100 {
					t.Fatalf("phase %d lost final total: %v", phase, traffic)
				}
				if phase == 2 && len(traffic) != 0 {
					t.Fatalf("missing absent snapshot: %v", traffic)
				}
				tr.Process(traffic, ips, n)
			}
			if len(x.statsEmails) != 0 || len(x.cumTraffic) != 0 || len(x.trafficGap) != 0 || len(mgr.counters) != 0 {
				t.Fatal("retired state remained indexed")
			}
			if got := tr.FlushTraffic()[1][0]; got != 100 {
				t.Fatalf("confirmation double counted final total: %d", got)
			}
		})
	}
}

func TestRetirementXrayReaddAcrossConfirmation(t *testing.T) {
	for _, samples := range []int{1, 2, 3} {
		t.Run(fmt.Sprint(samples), func(t *testing.T) {
			x := New(config.KernelConfig{ConfigDir: t.TempDir()})
			users := []model.UserSpec{{ID: 1}}
			mgr := retirementStatsFixture(t, x, users, "vless")
			tr := tracker.New()
			sample := func() map[int][2]int64 {
				traffic, ips, n, err := x.GetUserTraffic(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				tr.Process(traffic, ips, n)
				return traffic
			}
			old := retirementCounter(t, mgr, 1)
			old.Add(100)
			sample()
			x.users = nil
			for range samples {
				sample()
			}
			x.users = users
			// Re-admission itself must preserve the baseline before new bytes arrive.
			got := sample()
			if samples < 3 && got[1][0] != 100 {
				t.Fatalf("re-add without bytes lost cumulative baseline: %v", got)
			}
			retirementCounter(t, mgr, 1).Add(300)
			old.Add(25)
			sample()
			if got := tr.FlushTraffic()[1][0]; got != 425 {
				t.Fatalf("re-add at phase %d billed %d, want 425", samples, got)
			}
		})
	}
}

func TestRetirementXrayNativeStatsFeatureCompatibility(t *testing.T) {
	x, _, _, users := newHTTPTrafficKernel(t)
	feature := x.instance.GetFeature(stats.ManagerType())
	base, ok := feature.(*appstats.Manager)
	if !ok {
		t.Fatalf("native QueryStats feature changed concrete type: %T", feature)
	}
	if x.statsTracker == nil || x.statsTracker.Manager != base {
		t.Fatal("dispatcher does not wrap the instance's native stats manager")
	}
	name := "user>>>" + users[0].UUID + ">>>traffic>>>uplink"
	counter, err := x.statsTracker.RegisterCounter(name)
	if err != nil {
		t.Fatal(err)
	}
	counter.Add(123)
	if native := base.GetCounter(name); native == nil || native.Value() != 123 {
		t.Fatal("native stats feature cannot observe dispatcher counters")
	}
}

func BenchmarkRetirementXrayChurn(b *testing.B) {
	x := New(config.KernelConfig{})
	mgr := retirementStatsFixture(b, x, nil, "vless")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		uid := i%10000 + 1
		x.users = []model.UserSpec{{ID: uid}}
		retirementCounter(b, mgr, uid).Add(1)
		x.aggregateStats()
		x.users = nil
		x.GetUserTraffic(context.Background())
		x.GetUserTraffic(context.Background())
		x.GetUserTraffic(context.Background())
	}
}

func TestRetirementXrayRegistrationAfterFinalSample(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	mgr := retirementStatsFixture(t, x, []model.UserSpec{{ID: 1}}, "vless")
	tr := tracker.New()
	old := retirementCounter(t, mgr, 1)
	old.Add(100)
	traffic, ips, n, _ := x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	x.users = nil
	traffic, ips, n, _ = x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	// A dispatch already inside xray-core may register its counter after the
	// revocation's final sample. It must transfer to a new service epoch.
	late := retirementCounter(t, mgr, 1)
	late.Add(300)
	for range 3 {
		traffic, ips, n, _ = x.GetUserTraffic(context.Background())
		tr.Process(traffic, ips, n)
	}
	if got := tr.FlushTraffic()[1][0]; got != 400 {
		t.Fatalf("late registration=%d", got)
	}
	if len(mgr.counters) != 0 || len(x.cumTraffic) != 0 {
		t.Fatal("late registration stayed indexed")
	}
}

func TestRetirementXrayReaddBeforeFinalSample(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	users := []model.UserSpec{{ID: 1}}
	mgr := retirementStatsFixture(t, x, users, "vless")
	tr := tracker.New()
	counter := retirementCounter(t, mgr, 1)
	counter.Add(100)
	traffic, ips, n, _ := x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	x.users = nil
	x.aggregateStats()
	x.users = users
	counter.Add(325)
	traffic, ips, n, _ = x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	if got := tr.FlushTraffic()[1][0]; got != 425 {
		t.Fatalf("early re-add=%d", got)
	}
}

func TestRetirementXrayHTTPStoppedCounterKeepsOriginalOwner(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	users := []model.UserSpec{{ID: 1, UUID: "synthetic>>>name"}}
	mgr := retirementStatsFixture(t, x, users, "http")
	name := "user>>>synthetic>>>name>>>traffic>>>uplink"
	old, err := mgr.RegisterCounter(name)
	if err != nil {
		t.Fatal(err)
	}
	old.Add(100)
	tr := tracker.New()
	traffic, ips, n, _ := x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	x.Stop()
	old.Add(25)
	// The same username is reused by another user in a replacement instance.
	mgr = retirementStatsFixture(t, x, []model.UserSpec{{ID: 2, UUID: users[0].UUID}}, "http")
	current, err := mgr.RegisterCounter(name)
	if err != nil {
		t.Fatal(err)
	}
	current.Add(300)
	for range 2 {
		traffic, ips, n, _ = x.GetUserTraffic(context.Background())
		tr.Process(traffic, ips, n)
	}
	got := tr.FlushTraffic()
	if got[1][0] != 125 || got[2][0] != 300 {
		t.Fatalf("HTTP native counter owner changed: %v", got)
	}
}

func TestRetirementXrayFinalSampleIncludesStoppedTailBeforeAbsence(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	mgr := retirementStatsFixture(t, x, []model.UserSpec{{ID: 1}}, "vless")
	tr := tracker.New()
	old := retirementCounter(t, mgr, 1)
	old.Add(100)
	x.aggregateStats()
	x.users = nil
	traffic, ips, n, _ := x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	x.Stop()
	old.Add(25)
	traffic, ips, n, _ = x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	if got := tr.FlushTraffic()[1][0]; got != 125 {
		t.Fatalf("single final sample lost native tail: %d", got)
	}
}

func TestRetirementXrayReaddAfterAbsentSnapshot(t *testing.T) {
	x := New(config.KernelConfig{ConfigDir: t.TempDir()})
	mgr := retirementStatsFixture(t, x, []model.UserSpec{{ID: 1}}, "vless")
	tr := tracker.New()
	retirementCounter(t, mgr, 1).Add(100)
	x.aggregateStats()
	x.users = nil
	for phase := range 3 {
		traffic, ips, n, _ := x.GetUserTraffic(context.Background())
		if phase == 2 && len(traffic) != 0 {
			t.Fatalf("re-add requires an absent snapshot: %v", traffic)
		}
		tr.Process(traffic, ips, n)
	}
	x.users = []model.UserSpec{{ID: 1}}
	retirementCounter(t, mgr, 1).Add(300)
	traffic, ips, n, _ := x.GetUserTraffic(context.Background())
	tr.Process(traffic, ips, n)
	if got := tr.FlushTraffic()[1][0]; got != 400 {
		t.Fatalf("post-absence native re-add=%d", got)
	}
}
