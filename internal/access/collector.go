// Package access collects destination metadata independently of billing counters.
package access

import (
	"net/netip"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/idna"
)

const (
	DefaultBucketSeconds = 300
	DefaultMaxEntries    = 2000
	MaxEntries           = 10000
)

type Config struct {
	Enabled       bool `json:"enabled"`
	BucketSeconds int  `json:"bucket_seconds"`
	MaxEntries    int  `json:"max_entries"`
}

type Entry struct {
	UserID       int    `json:"user_id"`
	Domain       string `json:"domain"`
	IP           string `json:"ip"`
	Port         int    `json:"port"`
	Network      string `json:"network"`
	DomainSource string `json:"domain_source"`
	BucketAt     int64  `json:"bucket_at"`
	FirstSeen    int64  `json:"first_seen"`
	LastSeen     int64  `json:"last_seen"`
	Upload       int64  `json:"u"`
	Download     int64  `json:"d"`
	Connections  int64  `json:"connections"`
}

type Snapshot struct {
	Entries        []Entry `json:"entries"`
	DroppedEntries int64   `json:"dropped_entries"`
}

// Target contains only observed destination metadata, never client addresses.
type Target struct {
	Domain       string
	IP           string
	Port         int
	Network      string
	DomainSource string
}

func (cfg Config) Normalize() Config {
	if cfg.BucketSeconds <= 0 || cfg.BucketSeconds > 86400 {
		cfg.BucketSeconds = DefaultBucketSeconds
	}
	if cfg.MaxEntries <= 0 {
		cfg.MaxEntries = DefaultMaxEntries
	}
	if cfg.MaxEntries > MaxEntries {
		cfg.MaxEntries = MaxEntries
	}
	return cfg
}

func (t Target) Normalize() Target {
	t.Network = strings.ToLower(t.Network)
	if t.Network != "tcp" && t.Network != "udp" {
		t.Network = "unknown"
	}
	t.Domain = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(t.Domain)), ".")
	if t.Domain != "" {
		d, err := idna.Lookup.ToASCII(t.Domain)
		if err != nil || len(d) > 253 || strings.ContainsAny(d, "/:@ ") {
			t.Domain = ""
		} else {
			t.Domain = d
		}
	}
	if t.IP != "" {
		if ip, err := netip.ParseAddr(t.IP); err == nil && !ip.Unmap().IsUnspecified() {
			t.IP = ip.Unmap().String()
		} else {
			t.IP = ""
		}
	}
	if t.Port < 0 || t.Port > 65535 {
		t.Port = 0
	}
	if t.Domain != "" {
		if t.DomainSource != "request" && t.DomainSource != "sniff" {
			t.DomainSource = "unknown"
		}
	} else if t.IP != "" {
		t.DomainSource = "ip"
	} else {
		t.DomainSource = "unknown"
		t.Port = 0
	}
	return t
}

type key struct {
	UserID int
	Target
	BucketAt int64
}

const collectorShards = 64

type collectorShard struct {
	mu              sync.Mutex
	config          Config
	entries         map[key]*Entry
	dialTimes       map[*Entry]timeBounds
	dropped         int64
	droppedUpload   int64
	droppedDownload int64
}

// Collector keeps at most MaxEntries rows, including unknown destinations.
// Rejected observations increment DroppedEntries; the billing reconciler fills
// their missing bytes. There is deliberately no unbounded overflow/user map.
type Collector struct {
	shards  [collectorShards]collectorShard
	enabled atomic.Bool
	size    atomic.Int64  // shared only when admitting a new row
	round   uint64        // read under any shard lock, advanced under all locks
	growth  atomic.Uint64 // invalidates cached promotion thresholds after a split or expansion
	now     func() time.Time
}

func NewCollector(cfg Config) *Collector {
	c := &Collector{now: time.Now}
	c.Configure(cfg)
	return c
}

// Configure retains pending bytes on disable. A smaller limit applies to new
// rows; existing rows remain bounded by the previous limit until the next drain.
func (c *Collector) Configure(cfg Config) {
	cfg = cfg.Normalize()
	c.lockShards()
	if cfg.MaxEntries > c.shards[0].config.MaxEntries {
		c.growth.Add(1)
	}
	for i := range c.shards {
		c.shards[i].config = cfg
	}
	c.enabled.Store(cfg.Enabled)
	c.unlockShards()
}

func (c *Collector) Enabled() bool { return c != nil && c.enabled.Load() }

// All multi-shard operations use the same order. Ordinary writes lock one shard.
func (c *Collector) lockShards() {
	for i := range c.shards {
		c.shards[i].mu.Lock()
	}
}

func (c *Collector) unlockShards() {
	for i := len(c.shards) - 1; i >= 0; i-- {
		c.shards[i].mu.Unlock()
	}
}

func (c *Collector) reserve(limit int) bool {
	for {
		size := c.size.Load()
		if size >= int64(limit) {
			return false
		}
		if c.size.CompareAndSwap(size, size+1) {
			return true
		}
	}
}

// Drain atomically takes current slices, including bytes from live connections.
// It also works while disabled; connection closure needs no deferred flush.
func (c *Collector) Drain() Snapshot {
	out, _, _ := c.drain()
	return out
}

// Dropped byte totals stay internal. The billing reconciler already supplies
// the missing traffic and the public snapshot counts only dropped entries.
func (c *Collector) drain() (Snapshot, int64, int64) {
	if c == nil {
		return Snapshot{Entries: []Entry{}}, 0, 0
	}
	var droppedUpload, droppedDownload int64
	// Freeze every shard before swapping any of them: concurrent drains each
	// take one global cut, rather than interleaving per-user snapshots.
	c.lockShards()
	var entries [collectorShards]map[key]*Entry
	out := Snapshot{Entries: make([]Entry, 0, int(c.size.Load()))}
	for i := range c.shards {
		s := &c.shards[i]
		entries[i] = s.entries
		out.DroppedEntries += s.dropped
		droppedUpload += s.droppedUpload
		droppedDownload += s.droppedDownload
		s.entries = nil
		s.dialTimes = nil
		s.dropped = 0
		s.droppedUpload, s.droppedDownload = 0, 0
	}
	c.round++
	c.size.Store(0)
	c.unlockShards()
	for _, shard := range entries {
		for _, e := range shard {
			out.Entries = append(out.Entries, *e)
		}
	}
	sort.Slice(out.Entries, func(i, j int) bool {
		a, b := out.Entries[i], out.Entries[j]
		if a.UserID != b.UserID {
			return a.UserID < b.UserID
		}
		if a.BucketAt != b.BucketAt {
			return a.BucketAt < b.BucketAt
		}
		if a.Domain != b.Domain {
			return a.Domain < b.Domain
		}
		if a.IP != b.IP {
			return a.IP < b.IP
		}
		if a.Port != b.Port {
			return a.Port < b.Port
		}
		if a.Network != b.Network {
			return a.Network < b.Network
		}
		return a.DomainSource < b.DomainSource
	})
	return out, droppedUpload, droppedDownload
}

// Flow holds constant space per admitted stream/session. Connections counts
// admission once, on its first retained byte observation, not every packet or
// report slice. UDP rows reached later in the same session may have zero starts.
type Flow struct {
	mu        sync.Mutex
	collector *Collector
	userID    int
	target    Target
	started   bool
	round     uint64
	pending   []candidate
	preDial   *dialBytes
}

func (c *Collector) NewFlow(uid int, target Target) *Flow {
	return &Flow{collector: c, userID: uid, target: target.Normalize()}
}

func (f *Flow) SetTarget(target Target) {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.target = target.Normalize()
	f.mu.Unlock()
}

// SetResolvedIP records the observed peer for subsequent writes. Unlike an
// explicit request IP, a loopback or link-local peer may be a local proxy.
func (f *Flow) SetResolvedIP(ip string) {
	if f == nil {
		return
	}
	addr, err := netip.ParseAddr(strings.TrimSpace(ip))
	if err != nil || addr.Zone() != "" || !addr.Unmap().IsGlobalUnicast() {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	before := f.target
	f.target.IP = addr.Unmap().String()
	if f.target.Domain == "" {
		f.target.DomainSource = "ip"
	}
	if before.IP == "" && before.Domain != "" {
		for i := range f.pending {
			if f.pending[i].Target == before {
				f.pending[i].Target = f.target
			}
		}
		if f.preDial != nil {
			f.resolveEarlyBytes(before)
			f.preDial = nil
		}
	}
}

// Xray's inbound writer can count the first request while Freedom is still
// dialing. Keep only this flow's contribution to the shared unresolved row.
type dialBytes struct {
	row                       *Entry
	first, last, u, d, starts int64
}

// timeBounds counts first and last observations by second, including ties.
// Its cardinality is bounded by the bucket duration, even for many dials.
type timeBounds map[int64]int

func (b timeBounds) remove(first, last int64) {
	for _, at := range [...]int64{first, last} {
		b[at]--
		if b[at] == 0 {
			delete(b, at)
		}
	}
}

// Called under the shard lock before the row absorbs this observation.
func (f *Flow) recordEarlyBytes(s *collectorShard, e *Entry, p candidate, found bool) {
	own := p.Target == f.target
	same := own && f.preDial != nil && f.preDial.row == e
	bounds := s.dialTimes[e]
	if found && !same && bounds == nil {
		// The previous contributor was alone, so the row still has its range.
		if s.dialTimes == nil {
			s.dialTimes = make(map[*Entry]timeBounds)
		}
		bounds = make(timeBounds)
		bounds[e.FirstSeen]++
		bounds[e.LastSeen]++
		s.dialTimes[e] = bounds
	}
	first, last := p.first, p.last
	if own {
		if !same {
			f.preDial = &dialBytes{row: e, first: first, last: last}
		}
		dial := f.preDial
		dial.u += p.u
		dial.d += p.d
		if !f.started {
			dial.starts = 1
		}
		if same {
			first, last = min(first, dial.first), max(last, dial.last)
			if first == dial.first && last == dial.last {
				return
			}
			if bounds != nil {
				bounds.remove(dial.first, dial.last)
			}
			dial.first, dial.last = first, last
		}
	}
	// Non-default packet destinations remain in this row after a dial.
	if bounds != nil {
		bounds[first]++
		bounds[last]++
	}
}

func (f *Flow) resolveEarlyBytes(before Target) {
	c, p := f.collector, f.preDial
	s := &c.shards[uint(f.userID)%collectorShards]
	s.mu.Lock()
	defer s.mu.Unlock()
	oldKey := key{UserID: f.userID, Target: before, BucketAt: p.row.BucketAt}
	old := s.entries[oldKey]
	if old != p.row { // drained, evicted, or replaced
		return
	}
	newKey := oldKey
	newKey.Target = f.target
	next := s.entries[newKey]
	if old.Upload == p.u && old.Download == p.d {
		delete(s.entries, oldKey)
		delete(s.dialTimes, old)
		if next == nil {
			old.IP = f.target.IP
			s.entries[newKey] = old
			return
		}
		c.growth.Add(1)
		c.size.Add(-1)
	} else {
		if next == nil && !c.reserve(s.config.MaxEntries) {
			return // Cannot split a shared row without another slot.
		}
		c.growth.Add(1)
		old.Upload -= p.u
		old.Download -= p.d
		old.Connections -= p.starts
		bounds := s.dialTimes[old]
		bounds.remove(p.first, p.last)
		if bounds[old.FirstSeen] == 0 || bounds[old.LastSeen] == 0 {
			old.FirstSeen, old.LastSeen = old.LastSeen, old.FirstSeen
			for at := range bounds {
				old.FirstSeen = min(old.FirstSeen, at)
				old.LastSeen = max(old.LastSeen, at)
			}
		}
		if next == nil {
			next = &Entry{UserID: f.userID, Domain: old.Domain, IP: f.target.IP, Port: old.Port, Network: old.Network, DomainSource: old.DomainSource, BucketAt: old.BucketAt, FirstSeen: p.first, LastSeen: p.last}
			s.entries[newKey] = next
		}
	}
	next.Upload += p.u
	next.Download += p.d
	next.Connections += p.starts
	next.FirstSeen = min(next.FirstSeen, p.first)
	next.LastSeen = max(next.LastSeen, p.last)
}

// packetTarget combines normalized metadata only for the same destination.
// Different UDP destinations can share a port or even the same server IP.
func (f *Flow) packetTarget(t Target, empty bool) Target {
	base := f.target
	if t.Network == "unknown" {
		t.Network = base.Network
	}
	if t.Network != base.Network || (t.Port != 0 && base.Port != 0 && t.Port != base.Port) {
		return t
	}
	if empty {
		return base
	}
	if t.Domain != "" && base.Domain != "" && t.Domain != base.Domain ||
		t.IP != "" && base.IP != "" && t.IP != base.IP {
		return t
	}
	if !(t.Domain != "" && t.Domain == base.Domain || t.IP != "" && t.IP == base.IP) {
		return t
	}
	if t.Port == 0 {
		t.Port = base.Port
	}
	if t.IP == "" {
		t.IP = base.IP
	}
	if base.Domain != "" && (t.Domain == "" || base.DomainSource != "unknown") {
		t.Domain, t.DomainSource = base.Domain, base.DomainSource
	}
	return t
}

func (f *Flow) Add(u, d int64) {
	if f == nil || !f.collector.Enabled() {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.add(f.target, u, d)
}

func (f *Flow) AddTo(target Target, u, d int64) {
	if f == nil || !f.collector.Enabled() {
		return
	}
	// An explicitly invalid destination is unknown, even when normalization
	// clears its address. Only a packet with no target can use the default.
	empty := target.Domain == "" && target.IP == "" && target.Port == 0
	target = target.Normalize()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.add(f.packetTarget(target, empty), u, d)
}

func (f *Flow) add(target Target, u, d int64) {
	if f.userID <= 0 || (u <= 0 && d <= 0) {
		return
	}
	u, d = max(u, 0), max(d, 0)
	c := f.collector
	s := &c.shards[uint(f.userID)%collectorShards]
	s.mu.Lock()
	retry := f.recordLocked(s, target, u, d, false)
	s.mu.Unlock()
	if retry {
		// No smaller local row. Recheck the whole observation under ordered
		// locks in case Drain, Configure or another promotion intervened.
		c.lockShards()
		f.recordLocked(s, target, u, d, true)
		c.unlockShards()
	}
}
