package access

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestResolvedIPPreservesDomainAndFiltersPeers(t *testing.T) {
	(*Flow)(nil).SetResolvedIP("192.0.2.1")
	for _, source := range []string{"sniff", "request"} {
		c := NewCollector(Config{Enabled: true})
		f := c.NewFlow(1, Target{Domain: "Video.Example.", DomainSource: source, Port: 443, Network: "tcp"})
		f.SetResolvedIP("::ffff:192.0.2.1")
		for _, ip := range []string{"", "bad", "0.0.0.0", "::", "::1", "127.0.0.2", "::ffff:127.0.0.1", "169.254.0.1", "fe80::1", "2001:db8::1%eth0", "255.255.255.255", "224.0.0.1", "ff02::1"} {
			f.SetResolvedIP(ip)
		}
		f.Add(1, 2)
		f.SetResolvedIP("2001:db8:0::7")
		f.Add(3, 4)
		s := c.Drain()
		if len(s.Entries) != 2 || s.Entries[0].IP != "192.0.2.1" || s.Entries[1].IP != "2001:db8::7" {
			t.Fatalf("peers: %+v", s)
		}
		for _, e := range s.Entries {
			if e.Domain != "video.example" || e.DomainSource != source || e.Network != "tcp" || e.Port != 443 {
				t.Fatalf("request metadata: %+v", e)
			}
		}
	}
}

func TestResolveEarlyBytesPerConnection(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 3})
	c.now = func() time.Time { return time.Unix(1000, 0) }
	target := Target{Network: "tcp", Domain: "cdn.example", DomainSource: "request", Port: 443}
	a, b, d := c.NewFlow(1, target), c.NewFlow(1, target), c.NewFlow(1, target)
	a.Add(10, 0)
	b.Add(20, 0)
	d.Add(30, 0)
	a.SetResolvedIP("192.0.2.1")
	b.SetResolvedIP("192.0.2.2")
	d.SetResolvedIP("192.0.2.1")
	a.Add(0, 40)
	b.Add(0, 80)
	if c.size.Load() != 2 {
		t.Fatalf("unbalanced slots: %d", c.size.Load())
	}
	rows := c.Drain().Entries
	if len(rows) != 2 || rows[0].IP != "192.0.2.1" || rows[0].Upload != 40 || rows[0].Download != 40 || rows[0].Connections != 2 || rows[1].IP != "192.0.2.2" || rows[1].Upload != 20 || rows[1].Download != 80 || rows[1].Connections != 1 {
		t.Fatalf("early bytes: %+v", rows)
	}
	late := c.NewFlow(1, target)
	late.Add(12, 0)
	c.Drain()
	c.NewFlow(1, target).Add(12, 0)
	late.SetResolvedIP("192.0.2.3")
	if s := c.Drain(); len(s.Entries) != 1 || s.Entries[0].IP != "" {
		t.Fatalf("reassigned drained flow: %+v", s)
	}
}

func TestAddToMergesOnlyMatchingPacketTargets(t *testing.T) {
	c := NewCollector(Config{Enabled: true})
	base := Target{Domain: "video.example", DomainSource: "sniff", Network: "udp", Port: 443}
	f := c.NewFlow(1, base)
	f.SetResolvedIP("192.0.2.1")
	f.AddTo(Target{IP: "::ffff:192.0.2.1", Network: "UDP", Port: 443}, 1, 0)
	f.AddTo(Target{Domain: "Video.Example.", DomainSource: "request", Port: 443}, 2, 0)
	f.AddTo(Target{}, 4, 0)
	f.AddTo(Target{IP: "192.0.2.2", Port: 443}, 0, 1)
	f.AddTo(Target{IP: "192.0.2.1", Port: 53}, 0, 2)
	f.AddTo(Target{Domain: "other.example", Port: 443}, 0, 4)
	f.AddTo(Target{Domain: "other.example", IP: "192.0.2.1", Port: 443}, 0, 8)
	f.AddTo(Target{Domain: "video.example", Network: "tcp", Port: 443}, 0, 16)
	f.AddTo(Target{IP: "::", Port: 53, Network: "udp"}, 0, 32)
	f.Add(8, 0)
	s := c.Drain()
	if len(s.Entries) != 7 {
		t.Fatalf("packet targets: %+v", s)
	}
	for _, e := range s.Entries {
		if e.Download == 0 {
			if e.Domain != base.Domain || e.IP != "192.0.2.1" || e.Port != 443 || e.DomainSource != "sniff" || e.Upload != 15 || e.Connections != 1 {
				t.Fatalf("default: %+v", e)
			}
		} else if e.Upload != 0 || e.Connections != 0 || e.DomainSource == "sniff" || (e.Domain == base.Domain && e.IP != "") || (e.Domain == "other.example" && e.Download == 4 && e.IP != "") {
			t.Fatalf("cross-target attribution: %+v", e)
		}
	}
}

func droppedBytes(c *Collector) (u, d int64) {
	for i := range c.shards {
		u += c.shards[i].droppedUpload
		d += c.shards[i].droppedDownload
	}
	return
}

func TestPromotionAfterTwoThousandSmallConnections(t *testing.T) {
	c := NewCollector(Config{Enabled: true})
	c.now = func() time.Time { return time.Unix(1000, 0) }
	for i := 1; i <= DefaultMaxEntries; i++ {
		c.NewFlow(1, Target{IP: "192.0.2.1", Network: "tcp", Port: i}).Add(int64(i), 0)
	}
	f := c.NewFlow(1, Target{Domain: "download.example", DomainSource: "request", Port: 443, Network: "tcp"})
	f.SetResolvedIP("192.0.2.9")
	f.Add(128, 0)
	for range 4 {
		f.Add(0, 16<<10)
	}
	f.Add(0, (1<<30)-(64<<10))
	s, u, d := c.drain()
	if len(s.Entries) != DefaultMaxEntries || s.DroppedEntries != 1 || u != 1 || d != 0 {
		t.Fatalf("rows=%d drops=%d dropped bytes=%d/%d", len(s.Entries), s.DroppedEntries, u, d)
	}
	e := s.Entries[len(s.Entries)-1]
	if e.Domain != "download.example" || e.IP != "192.0.2.9" || e.Connections != 1 || e.Upload != 128 || e.Download != 1<<30 {
		t.Fatalf("large download: %+v", e)
	}
}

func TestPromotionRestoresExactBytesAndEvictsSmallest(t *testing.T) {
	for _, uid := range []int{1, 2} { // local and empty shard
		c := NewCollector(Config{Enabled: true, MaxEntries: 2})
		at := int64(950)
		c.now = func() time.Time { return time.Unix(at, 0) }
		c.NewFlow(1, Target{Domain: "small.example"}).Add(17, 3)
		c.NewFlow(1, Target{Domain: "large.example"}).Add(1, 100000)
		f := c.NewFlow(uid, Target{IP: "192.0.2.1", Network: "tcp"})
		f.Add(10000, -1)
		at = 910
		f.Add(0, 55535)
		if u, d := droppedBytes(c); u != 10000 || d != 55535 {
			t.Fatalf("premature promotion: dropped %d/%d", u, d)
		}
		at = 920
		f.Add(1, 0)
		f.Add(3, 5)
		if u, d := droppedBytes(c); u != 17 || d != 3 {
			t.Fatalf("expected only eviction, dropped %d/%d", u, d)
		}
		s := c.Drain()
		if len(s.Entries) != 2 || s.DroppedEntries != 1 {
			t.Fatalf("promotion: %+v", s)
		}
		for _, e := range s.Entries {
			if e.Domain == "large.example" {
				continue
			}
			if e.UserID != uid || e.IP != "192.0.2.1" || e.Upload != 10004 || e.Download != 55540 || e.Connections != 1 || e.FirstSeen != 910 || e.LastSeen != 950 {
				t.Fatalf("retained observation: %+v", e)
			}
		}
		f.Add(7, 11)
		if u, d, n := entryTotals(c.Drain()); u != 7 || d != 11 || n != 0 {
			t.Fatalf("next round: %d/%d starts=%d", u, d, n)
		}
	}
}

func TestPromotionFallsBackFromHeavierLocalRow(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 2})
	c.NewFlow(1, Target{Domain: "large.example"}).Add(1<<30, 0)
	c.NewFlow(2, Target{Domain: "small.example"}).Add(1, 0)
	c.NewFlow(1, Target{Domain: "medium.example"}).Add(0, 100<<20)

	s, du, dd := c.drain()
	if len(s.Entries) != 2 || s.DroppedEntries != 1 || du != 1 || dd != 0 {
		t.Fatalf("expected only the 1-byte row to be evicted: %+v dropped %d/%d", s, du, dd)
	}
	large, medium := s.Entries[0], s.Entries[1]
	if large.UserID != 1 || large.Domain != "large.example" || large.Upload != 1<<30 ||
		medium.UserID != 1 || medium.Domain != "medium.example" || medium.Download != 100<<20 || medium.Connections != 1 {
		t.Fatalf("unexpected retained rows: %+v", s.Entries)
	}
}

func TestPromotionRetriesAboveGlobalMinimum(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 3})
	c.now = func() time.Time { return time.Unix(1000, 0) }
	c.NewFlow(1, Target{}).Add(1<<30, 0)
	c.NewFlow(2, Target{}).Add(90000, 0)
	c.NewFlow(3, Target{}).Add(30000, 40000)
	f := c.NewFlow(1, Target{Domain: "medium.example"})
	f.Add(0, 70000)
	if u, d := droppedBytes(c); u != 0 || d != 70000 {
		t.Fatalf("equal global minimum evicted: dropped %d/%d", u, d)
	}
	f.Add(1, 0)
	s, du, dd := c.drain()
	if len(s.Entries) != 3 || s.DroppedEntries != 1 || du != 30000 || dd != 40000 ||
		s.Entries[1].Domain != "medium.example" || s.Entries[1].Upload != 1 || s.Entries[1].Download != 70000 {
		t.Fatalf("global minimum not replaced: %+v dropped %d/%d", s, du, dd)
	}
}

func TestPromotionSeparatesTargetsBucketsAndRounds(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 1})
	at := int64(901)
	c.now = func() time.Time { return time.Unix(at, 0) }
	c.NewFlow(1, Target{}).Add(1, 1)
	a := Target{IP: "192.0.2.1", Port: 53, Network: "udp"}
	b := Target{IP: "192.0.2.2", Port: 53, Network: "udp"}
	f := c.NewFlow(1, a)
	f.Add(40000, 0)
	f.AddTo(b, 0, 50000)
	at = 1201
	f.Add(30000, 0)
	f.AddTo(b, 0, 40000)
	f.Add(35000, 1000)
	s := c.Drain()
	if len(s.Entries) != 1 || s.DroppedEntries != 4 || s.Entries[0].BucketAt != 1200 || s.Entries[0].IP != a.IP || s.Entries[0].Upload != 65000 || s.Entries[0].Download != 1000 || s.Entries[0].Connections != 1 {
		t.Fatalf("cross-bucket or target leak: %+v", s)
	}
	f.AddTo(b, 7, 11)
	s = c.Drain()
	if u, d, n := entryTotals(s); u != 7 || d != 11 || n != 0 || s.DroppedEntries != 0 {
		t.Fatalf("replayed previous round: %+v", s)
	}
}

func TestPromotionRequiresHeavierFlowAndRecoversOnResize(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 1})
	c.NewFlow(1, Target{}).Add(100000, 0)
	f := c.NewFlow(1, Target{IP: "192.0.2.1"})
	f.Add(0, 100000)
	if u, d := droppedBytes(c); u != 0 || d != 100000 {
		t.Fatalf("equal candidate replaced entry: %d/%d", u, d)
	}
	f.Add(1, 0)
	other := c.NewFlow(1, Target{IP: "192.0.2.2"})
	other.Add(7, 11)
	c.Configure(Config{Enabled: true, MaxEntries: 2})
	other.Add(13, 17)
	s := c.Drain()
	if u, d, n := entryTotals(s); u != 21 || d != 100028 || n != 2 || s.DroppedEntries != 1 {
		t.Fatalf("recovery: %+v", s)
	}
}

func TestPromotionRechecksMinimumAfterExpansion(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 1})
	c.NewFlow(1, Target{}).Add(100000, 0)
	f := c.NewFlow(1, Target{IP: "192.0.2.1"})
	f.Add(0, 70000)
	c.Configure(Config{Enabled: true, MaxEntries: 2})
	c.NewFlow(1, Target{IP: "192.0.2.2"}).Add(13, 17)
	f.Add(1, 0)
	s, du, dd := c.drain()
	if u, d, n := entryTotals(s); u != 100001 || d != 70000 || n != 2 || s.DroppedEntries != 1 || du != 13 || dd != 17 {
		t.Fatalf("promotion after expansion: %+v dropped %d/%d", s, du, dd)
	}
}

func TestConcurrentPromotionCompetesForOneSmallRow(t *testing.T) {
	const workers = 8
	c := NewCollector(Config{Enabled: true, MaxEntries: workers + 1})
	c.now = func() time.Time { return time.Unix(1000, 0) }
	c.NewFlow(workers+1, Target{}).Add(1, 0)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for uid := 1; uid <= workers; uid++ {
		c.NewFlow(uid, Target{}).Add(1<<30, 0)
		f := c.NewFlow(uid, Target{Domain: "medium.example"})
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			f.Add(0, 100<<20)
		}()
	}
	close(start)
	wg.Wait()

	// Only one contender can take the small row. The others tie the winner.
	s, du, dd := c.drain()
	u, d, n := entryTotals(s)
	if len(s.Entries) != workers+1 || n != workers+1 || u != workers*(1<<30) || d != 100<<20 ||
		s.DroppedEntries != workers || du != 1 || dd != (workers-1)*(100<<20) {
		t.Fatalf("unexpected concurrent promotion: %+v dropped %d/%d", s, du, dd)
	}
}

func TestConcurrentPromotionDrainAndResolvedIP(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 1})
	const workers, rounds = 6, 200
	var writers sync.WaitGroup
	for uid := 1; uid <= workers; uid++ {
		base := Target{Domain: "test.example", DomainSource: "request", Network: "udp", Port: 53}
		f := c.NewFlow(uid, base)
		writers.Add(2)
		go func() {
			defer writers.Done()
			for range rounds {
				f.SetResolvedIP("192.0.2.1")
				f.Add(30000, 40000)
			}
		}()
		go func() {
			defer writers.Done()
			for range rounds {
				f.SetTarget(base)
				f.AddTo(base, 11, 17)
			}
		}()
	}
	done := make(chan struct{})
	go func() { writers.Wait(); close(done) }()
	var u, d, starts int64
	collect := func() {
		// Capture internal dropped bytes and the corresponding public snapshot
		// at one cut via the private drain helper.
		s, du, dd := c.drain()
		if len(s.Entries) > 1 || s.DroppedEntries < 0 || du < 0 || dd < 0 {
			t.Fatalf("invalid drain: %+v dropped bytes %d/%d", s, du, dd)
		}
		a, b, n := entryTotals(s)
		u += a + du
		d += b + dd
		starts += n
	}
	for {
		collect()
		select {
		case <-done:
			collect()
			if u != workers*rounds*30011 || d != workers*rounds*40017 || starts > workers {
				t.Fatalf("accounted %d/%d starts=%d", u, d, starts)
			}
			return
		default:
			runtime.Gosched()
		}
	}
}
