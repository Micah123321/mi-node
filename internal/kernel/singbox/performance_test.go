package singbox

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/micah123321/mi-node/internal/tracker"
)

func TestRetirementSingBoxReaddAndLateCallbacks(t *testing.T) {
	ct := NewConnTracker(0)
	ct.SetUserMap(map[string]int{"old": 1})
	old := ct.RoutedConnection(context.Background(), &accessConcurrentConn{}, testInboundContext("old", "192.0.2.1"), nil, nil).(*trackedConn)
	late := old.makeCountFunc(&old.us.upload, true)
	tr := tracker.New()
	sample := func() map[int][2]int64 {
		traffic, alive, count := ct.GetUserTraffic()
		tr.Process(traffic, alive, count)
		return traffic
	}
	late(100)
	sample()
	ct.SetUserMap(nil)
	late(25)
	if sample()[1][0] != 125 {
		t.Fatal("final cumulative value was not published")
	}
	if len(ct.users) != 0 || len(ct.accounts) != 0 {
		t.Fatal("drained user retained in periodic indexes")
	}
	// Re-add immediately, with new counters larger than the previous epoch.
	ct.SetUserMap(map[string]int{"new": 1})
	current := ct.RoutedConnection(context.Background(), &accessConcurrentConn{}, testInboundContext("new", "192.0.2.2"), nil, nil).(*trackedConn)
	current.makeCountFunc(&current.us.upload, true)(200)
	late(30)
	if got := sample()[1][0]; got != 355 {
		t.Fatalf("re-add before absence must continue the old epoch: %d", got)
	}
	late(40)
	sample()
	current.Close()
	ct.SetUserMap(nil)
	sample()
	sample()
	late(50)
	sample()
	sample()
	if got := tr.FlushTraffic()[1][0]; got != 445 {
		t.Fatalf("re-add/late total=%d, want 445", got)
	}
	if len(ct.users) != 0 || len(ct.accounts) != 0 || len(ct.trafficGap) != 0 {
		t.Fatal("retired epochs remained indexed")
	}
}

func TestRetirementSingBoxHistoryBoundedAndPendingPreserved(t *testing.T) {
	ct := NewConnTracker(0)
	tr := tracker.New()
	for uid := 1; uid <= 2000; uid++ {
		ct.SetUserMap(map[string]int{"user": uid})
		ct.countTraffic(ct.users[uid], uid, 3, true)
		ct.SetUserMap(nil)
		for range 2 {
			traffic, ips, count := ct.GetUserTraffic()
			tr.Process(traffic, ips, count)
		}
		if len(ct.users) != 0 || len(ct.accounts) != 0 || len(ct.trafficGap) != 0 {
			t.Fatalf("history leaked at UID %d", uid)
		}
	}
	traffic := tr.FlushTraffic()
	if len(traffic) != 2000 {
		t.Fatalf("pending history=%d", len(traffic))
	}
	for uid, bytes := range traffic {
		if bytes != [2]int64{3, 0} {
			t.Fatalf("UID %d: %v", uid, bytes)
		}
	}
}

func TestRetirementSingBoxConcurrentFinalTransfer(t *testing.T) {
	ct := NewConnTracker(0)
	ct.SetUserMap(map[string]int{"user": 1})
	old := ct.RoutedConnection(context.Background(), &accessConcurrentConn{}, testInboundContext("user", "192.0.2.1"), nil, nil).(*trackedConn)
	count := old.makeCountFunc(&old.us.upload, true)
	ct.SetUserMap(nil)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				count(1)
			}
		}()
	}
	tr := tracker.New()
	for range 100 {
		traffic, ips, n := ct.GetUserTraffic()
		tr.Process(traffic, ips, n)
	}
	wg.Wait()
	for range 4 {
		traffic, ips, n := ct.GetUserTraffic()
		tr.Process(traffic, ips, n)
	}
	if got := tr.FlushTraffic()[1][0]; got != 8000 {
		t.Fatalf("concurrent transfer=%d", got)
	}
}

func BenchmarkRetirementSingBoxChurn(b *testing.B) {
	ct := NewConnTracker(0)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		uid := i%10000 + 1
		ct.SetUserMap(map[string]int{fmt.Sprint(uid): uid})
		ct.countTraffic(ct.users[uid], uid, 1, true)
		ct.SetUserMap(nil)
		ct.GetUserTraffic()
		ct.GetUserTraffic()
	}
}

func TestRetirementSingBoxReaddBeforeFinalSample(t *testing.T) {
	ct := NewConnTracker(0)
	ct.SetUserMap(map[string]int{"old": 1})
	old := ct.RoutedConnection(context.Background(), &accessConcurrentConn{}, testInboundContext("old", "192.0.2.1"), nil, nil).(*trackedConn)
	late := old.makeCountFunc(&old.us.upload, true)
	tr := tracker.New()
	late(100)
	traffic, ips, n := ct.GetUserTraffic()
	tr.Process(traffic, ips, n)
	ct.SetUserMap(nil)
	ct.SetUserMap(map[string]int{"new": 1})
	late(25)
	ct.countTraffic(ct.users[1], 1, 300, true)
	traffic, ips, n = ct.GetUserTraffic()
	tr.Process(traffic, ips, n)
	if got := tr.FlushTraffic()[1][0]; got != 425 {
		t.Fatalf("early re-add=%d", got)
	}
}

func TestRetirementSingBoxFinalSampleIncludesTailBeforeAbsence(t *testing.T) {
	ct := NewConnTracker(0)
	ct.SetUserMap(map[string]int{"user": 1})
	old := ct.RoutedConnection(context.Background(), &accessConcurrentConn{}, testInboundContext("user", "192.0.2.1"), nil, nil).(*trackedConn)
	late := old.makeCountFunc(&old.us.upload, true)
	tr := tracker.New()
	late(100)
	ct.SetUserMap(nil)
	traffic, ips, n := ct.GetUserTraffic()
	tr.Process(traffic, ips, n)
	late(25)
	traffic, ips, n = ct.GetUserTraffic()
	tr.Process(traffic, ips, n)
	if got := tr.FlushTraffic()[1][0]; got != 125 {
		t.Fatalf("single final sample lost tail: %d", got)
	}
}

func TestRetirementSingBoxReaddAfterAbsentSnapshot(t *testing.T) {
	ct := NewConnTracker(0)
	ct.SetUserMap(map[string]int{"old": 1})
	tr := tracker.New()
	ct.countTraffic(ct.users[1], 1, 100, true)
	ct.SetUserMap(nil)
	for range 2 {
		traffic, ips, n := ct.GetUserTraffic()
		tr.Process(traffic, ips, n)
	}
	ct.SetUserMap(map[string]int{"new": 1})
	ct.countTraffic(ct.users[1], 1, 300, true)
	traffic, ips, n := ct.GetUserTraffic()
	tr.Process(traffic, ips, n)
	if got := tr.FlushTraffic()[1][0]; got != 400 {
		t.Fatalf("post-absence re-add=%d", got)
	}
}
