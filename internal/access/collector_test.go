package access

import (
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

func entryTotals(s Snapshot) (u, d, connections int64) {
	for _, e := range s.Entries {
		u += e.Upload
		d += e.Download
		connections += e.Connections
	}
	return
}

func TestUnspecifiedTargetsPreserveBytesWithoutInventingDestinations(t *testing.T) {
	for _, ip := range []string{"::", "0.0.0.0", "::ffff:0.0.0.0"} {
		c := NewCollector(Config{Enabled: true})
		f := c.NewFlow(123, Target{IP: ip, Port: 30525, Network: "tcp", DomainSource: "ip"})
		f.Add(3, 5)
		s := c.Drain()
		if len(s.Entries) != 1 || s.Entries[0].IP != "" || s.Entries[0].Port != 0 || s.Entries[0].DomainSource != "unknown" {
			t.Fatalf("placeholder treated as destination: %+v", s)
		}
		if u, d, _ := entryTotals(s); u != 3 || d != 5 {
			t.Fatalf("accounting changed: %d/%d", u, d)
		}
		target := (Target{Domain: "example.com", IP: ip, Port: 443, Network: "tcp", DomainSource: "request"}).Normalize()
		if target.Domain != "example.com" || target.IP != "" || target.Port != 443 || target.DomainSource != "request" {
			t.Fatalf("request domain lost: %+v", target)
		}
	}
}

func TestCollectorSlicesLiveFlowAndKeepsDisabledTail(t *testing.T) {
	c := NewCollector(Config{BucketSeconds: 300, MaxEntries: 2})
	at := int64(901)
	c.now = func() time.Time { return time.Unix(at, 0) }
	flow := c.NewFlow(123, Target{Domain: "VIDEO.Example.", Port: 443, Network: "tcp", DomainSource: "request"})
	flow.Add(99, 99)
	if len(c.Drain().Entries) != 0 {
		t.Fatal("disabled collector recorded bytes")
	}
	c.Configure(Config{Enabled: true, BucketSeconds: 300, MaxEntries: 2})
	flow.Add(3, 5)
	at = 1201
	flow.Add(7, 11)
	s := c.Drain()
	if len(s.Entries) != 2 || s.Entries[0].BucketAt != 900 || s.Entries[1].BucketAt != 1200 {
		t.Fatalf("buckets: %+v", s)
	}
	if u, d, n := entryTotals(s); u != 10 || d != 16 || n != 1 {
		t.Fatalf("totals %d/%d connections=%d", u, d, n)
	}
	if e := s.Entries[0]; e.Domain != "video.example" || e.UserID != 123 || e.DomainSource != "request" || e.FirstSeen != 901 || e.LastSeen != 901 {
		t.Fatalf("metadata %+v", e)
	}
	flow.Add(13, 17)
	c.Configure(Config{})
	flow.Add(99, 99)
	if u, d, n := entryTotals(c.Drain()); u != 13 || d != 17 || n != 0 {
		t.Fatalf("disable lost tail: %d/%d %d", u, d, n)
	}
	if len(c.Drain().Entries) != 0 {
		t.Fatal("drain repeated bytes")
	}
	c.Configure(Config{Enabled: true})
	flow.Add(19, 23)
	if u, d, _ := entryTotals(c.Drain()); u != 19 || d != 23 {
		t.Fatalf("old flow after reenable %d/%d", u, d)
	}
}

func TestCollectorConcurrentDialsKeepOwnTimeRanges(t *testing.T) {
	for _, resolveLast := range []bool{false, true} {
		t.Run(fmt.Sprintf("resolveLast=%t", resolveLast), func(t *testing.T) {
			c := NewCollector(Config{Enabled: true, MaxEntries: 3})
			at := int64(910)
			c.now = func() time.Time { return time.Unix(at, 0) }
			target := Target{Domain: "cdn.example", DomainSource: "request", Network: "tcp", Port: 443}
			a, b, last := c.NewFlow(1, target), c.NewFlow(1, target), c.NewFlow(1, target)
			a.Add(10, 0)
			at = 920
			last.Add(20, 0)
			at = 930
			b.Add(30, 0)
			at = 940
			last.Add(0, 21)
			at = 950
			b.Add(0, 31)
			at = 960
			a.Add(0, 11)

			start := make(chan struct{})
			var wg sync.WaitGroup
			for ip, flow := range map[string]*Flow{"192.0.2.1": a, "192.0.2.2": b} {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					flow.SetResolvedIP(ip)
				}()
			}
			close(start)
			wg.Wait()
			lastIP := ""
			if resolveLast {
				lastIP = "192.0.2.3"
				last.SetResolvedIP(lastIP)
			}

			s := c.Drain()
			want := map[string][4]int64{
				"192.0.2.1": {910, 960, 10, 11},
				"192.0.2.2": {930, 950, 30, 31},
				lastIP:      {920, 940, 20, 21},
			}
			for _, e := range s.Entries {
				if [4]int64{e.FirstSeen, e.LastSeen, e.Upload, e.Download} != want[e.IP] || e.Connections != 1 || e.BucketAt != 900 {
					t.Fatalf("incorrect split for %q: %+v, want %v", e.IP, e, want[e.IP])
				}
				delete(want, e.IP)
			}
			if len(want) != 0 || s.DroppedEntries != 0 {
				t.Fatalf("missing rows %v, snapshot %+v", want, s)
			}
		})
	}
}

func TestCollectorClockRollbackWithinBucket(t *testing.T) {
	c := NewCollector(Config{Enabled: true, BucketSeconds: 300})
	at := int64(950)
	c.now = func() time.Time { return time.Unix(at, 0) }
	flow := c.NewFlow(1, Target{})
	flow.Add(3, 5)
	at = 980
	flow.Add(7, 11)
	at = 910
	flow.Add(13, 17)

	s := c.Drain()
	if len(s.Entries) != 1 || s.DroppedEntries != 0 {
		t.Fatalf("unexpected snapshot: %+v", s)
	}
	e := s.Entries[0]
	if e.BucketAt != 900 || e.FirstSeen != 910 || e.LastSeen != 980 || e.Upload != 23 || e.Download != 33 || e.Connections != 1 {
		t.Fatalf("rollback within bucket: %+v", e)
	}
}

func TestCollectorClockRollbackAcrossBuckets(t *testing.T) {
	c := NewCollector(Config{Enabled: true, BucketSeconds: 300})
	at := int64(1201)
	c.now = func() time.Time { return time.Unix(at, 0) }
	flow := c.NewFlow(1, Target{})
	flow.Add(3, 5)
	at = 1199
	flow.Add(7, 11)
	at = 1200
	flow.Add(13, 17)

	s := c.Drain()
	if len(s.Entries) != 2 || s.DroppedEntries != 0 {
		t.Fatalf("unexpected snapshot: %+v", s)
	}
	if e := s.Entries[0]; e.BucketAt != 900 || e.FirstSeen != 1199 || e.LastSeen != 1199 || e.Upload != 7 || e.Download != 11 || e.Connections != 0 {
		t.Fatalf("earlier bucket: %+v", e)
	}
	if e := s.Entries[1]; e.BucketAt != 1200 || e.FirstSeen != 1200 || e.LastSeen != 1201 || e.Upload != 16 || e.Download != 22 || e.Connections != 1 {
		t.Fatalf("later bucket: %+v", e)
	}
}

func TestCollectorConcurrentDrainNoLostOrDuplicatedBytes(t *testing.T) {
	c := NewCollector(Config{Enabled: true})
	const workers = 8
	const rounds = 1000
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			f := c.NewFlow(i+1, Target{IP: "192.0.2.1", Port: 443, Network: "tcp"})
			for j := 0; j < rounds; j++ {
				f.Add(3, 5)
			}
		}(i)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	var u, d, n int64
	collect := func() { a, b, v := entryTotals(c.Drain()); u += a; d += b; n += v }
	for {
		select {
		case <-done:
			collect()
			if u != workers*rounds*3 || d != workers*rounds*5 || n != workers {
				t.Fatalf("concurrent total %d/%d starts=%d", u, d, n)
			}
			return
		default:
			collect()
			runtime.Gosched()
		}
	}
}

func TestCollectorBoundsUnknownUsersAndDestinationCardinality(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		c := NewCollector(Config{Enabled: true, MaxEntries: 2})
		for i := 1; i <= 1000; i++ {
			target := Target{Network: "udp"}
			if !unknown {
				target.Domain = fmt.Sprintf("d%d.example", i)
				target.DomainSource = "request"
			}
			c.NewFlow(i, target).Add(1, 2)
		}
		s := c.Drain()
		if len(s.Entries) != 2 || s.DroppedEntries != 998 {
			t.Fatalf("bound unknown=%v %+v", unknown, s)
		}
		if unknown {
			for _, e := range s.Entries {
				if e.Domain != "" || e.IP != "" || e.Port != 0 || e.DomainSource != "unknown" {
					t.Fatalf("unknown attribution %+v", e)
				}
			}
		}
		c.NewFlow(1001, Target{}).Add(3, 4)
		if len(c.Drain().Entries) != 1 {
			t.Fatal("capacity not recovered by drain")
		}
	}
}

func TestCollectorResizeRetainsPendingBytes(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 3})
	for i := 1; i <= 3; i++ {
		c.NewFlow(i, Target{}).Add(1, 1)
	}
	c.Configure(Config{Enabled: false, MaxEntries: 1})
	if u, d, _ := entryTotals(c.Drain()); u != 3 || d != 3 {
		t.Fatal("resize dropped pending tail")
	}
	c.Configure(Config{Enabled: true, MaxEntries: 1})
	c.NewFlow(1, Target{}).Add(1, 1)
	c.NewFlow(2, Target{}).Add(1, 1)
	if s := c.Drain(); len(s.Entries) != 1 || s.DroppedEntries != 1 {
		t.Fatalf("new limit %+v", s)
	}
}

func TestAccessWireContractAndMetadataNormalization(t *testing.T) {
	cfg := Config{Enabled: true, BucketSeconds: 300, MaxEntries: 2000}
	data, _ := json.Marshal(cfg)
	if string(data) != "{\"enabled\":true,\"bucket_seconds\":300,\"max_entries\":2000}" {
		t.Fatalf("config JSON %s", data)
	}
	data, _ = json.Marshal(Entry{})
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for k := range fields {
		names = append(names, k)
	}
	sort.Strings(names)
	want := []string{"bucket_at", "connections", "d", "domain", "domain_source", "first_seen", "ip", "last_seen", "network", "port", "u", "user_id"}
	if !reflect.DeepEqual(names, want) {
		t.Fatalf("entry fields %v", names)
	}
	data, _ = json.Marshal((*Collector)(nil).Drain())
	if string(data) != "{\"entries\":[],\"dropped_entries\":0}" {
		t.Fatalf("snapshot JSON %s", data)
	}
	normalized := (Target{IP: "::ffff:192.0.2.1", Network: "UDP", Port: 53}).Normalize()
	if normalized.IP != "192.0.2.1" || normalized.Network != "udp" || normalized.DomainSource != "ip" {
		t.Fatalf("normalized %+v", normalized)
	}
	invalid := (Target{Domain: "http://client.example/a", IP: "client-IP", Port: 123, Network: "bad"}).Normalize()
	if invalid.Domain != "" || invalid.IP != "" || invalid.Port != 0 || invalid.DomainSource != "unknown" || invalid.Network != "unknown" {
		t.Fatalf("invalid metadata %+v", invalid)
	}
}

func TestCollectorShardsProgressIndependently(t *testing.T) {
	c := NewCollector(Config{Enabled: true})
	c.shards[1].mu.Lock()
	done := make(chan struct{})
	go func() { c.NewFlow(2, Target{}).Add(1, 2); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		c.shards[1].mu.Unlock()
		t.Fatal("another user's shard blocked packet accounting")
	}
	c.shards[1].mu.Unlock()
}

func TestCollectorConcurrentGlobalLimitAndFirstRetainedObservation(t *testing.T) {
	const workers = 128
	c := NewCollector(Config{Enabled: true, MaxEntries: 7})
	flows := make([]*Flow, workers)
	var wg sync.WaitGroup
	for i := range flows {
		flows[i] = c.NewFlow(i+1, Target{})
		wg.Add(1)
		go func(f *Flow) { defer wg.Done(); f.Add(1, 2) }(flows[i])
	}
	wg.Wait()
	first := c.Drain()
	if len(first.Entries) != 7 || first.DroppedEntries != workers-7 {
		t.Fatalf("global admission bound: %+v", first)
	}
	c.Configure(Config{Enabled: true, MaxEntries: workers})
	for _, f := range flows {
		f.Add(3, 5)
	}
	second := c.Drain()
	_, _, starts1 := entryTotals(first)
	_, _, starts2 := entryTotals(second)
	if starts1+starts2 != workers {
		t.Fatalf("first retained byte counts: %d + %d", starts1, starts2)
	}
}

func TestCollectorConcurrentDrainsAndSharedFlowCountOnce(t *testing.T) {
	c := NewCollector(Config{Enabled: true})
	flow := c.NewFlow(1, Target{})
	var writers, readers sync.WaitGroup
	stop := make(chan struct{})
	totals := make(chan [3]int64, 4)
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			var total [3]int64
			for {
				u, d, n := entryTotals(c.Drain())
				total[0] += u
				total[1] += d
				total[2] += n
				select {
				case <-stop:
					totals <- total
					return
				default:
					runtime.Gosched()
				}
			}
		}()
	}
	for range 16 {
		writers.Add(1)
		go func() {
			defer writers.Done()
			for range 500 {
				flow.Add(3, 5)
			}
		}()
	}
	writers.Wait()
	close(stop)
	readers.Wait()
	close(totals)
	u, d, n := entryTotals(c.Drain())
	for total := range totals {
		u += total[0]
		d += total[1]
		n += total[2]
	}
	if u != 24000 || d != 40000 || n != 1 {
		t.Fatalf("concurrent drains: %d/%d starts=%d", u, d, n)
	}
}

func TestCollectorConfigureBarrierAndShrink(t *testing.T) {
	c := NewCollector(Config{Enabled: true, MaxEntries: 10})
	for uid := 1; uid <= 10; uid++ {
		c.NewFlow(uid, Target{}).Add(1, 2)
	}
	c.Configure(Config{Enabled: true, MaxEntries: 1})
	c.NewFlow(11, Target{}).Add(99, 99)
	c.NewFlow(1, Target{}).Add(3, 5)
	first := c.Drain()
	if u, d, _ := entryTotals(first); len(first.Entries) != 10 || first.DroppedEntries != 1 || u != 13 || d != 25 {
		t.Fatalf("shrink lost retained bytes or exceeded admission limit: %+v", first)
	}
	c.Configure(Config{})
	var wg sync.WaitGroup
	for uid := 1; uid <= 100; uid++ {
		wg.Add(1)
		go func(id int) { defer wg.Done(); c.NewFlow(id, Target{}).Add(1, 1) }(uid)
	}
	wg.Wait()
	if s := c.Drain(); len(s.Entries) != 0 || s.DroppedEntries != 0 {
		t.Fatalf("disable barrier: %+v", s)
	}
}

func TestCollectorDrainTakesOneGlobalCut(t *testing.T) {
	c := NewCollector(Config{Enabled: true})
	first, second := c.NewFlow(2, Target{}), c.NewFlow(1, Target{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 10000 {
			first.Add(1, 0)
			second.Add(1, 0)
		}
	}()
	var before, after int64
	collect := func() {
		for _, entry := range c.Drain().Entries {
			if entry.UserID == 2 {
				before += entry.Upload
			} else {
				after += entry.Upload
			}
		}
		// Every real instant lies either between a pair of writes or after
		// both. Draining shards independently can invent a larger difference.
		if before < after || before-after > 1 {
			t.Fatalf("snapshot is not one cut: %d/%d", before, after)
		}
	}
	for {
		collect()
		select {
		case <-done:
			collect()
			if before != 10000 || after != 10000 {
				t.Fatalf("lost ordered writes: %d/%d", before, after)
			}
			return
		default:
			runtime.Gosched()
		}
	}
}
