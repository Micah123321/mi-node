package access

const (
	promotionBytes = 64 << 10
	// Retain a few interleaved UDP destinations without an unbounded per-flow map.
	maxCandidates = 4
)

// A candidate tracks only the rejected observations for one full key in this
// drain round. They already count as dropped until this flow recovers them.
type candidate struct {
	key
	first, last     int64
	u, d, drops     int64
	retryAt, growth uint64
}

func (p *candidate) bytes() uint64 { return uint64(p.u) + uint64(p.d) }

func (f *Flow) remember(p candidate, index int) {
	if index < 0 && len(f.pending) < maxCandidates {
		f.pending = append(f.pending, p)
		return
	}
	if index < 0 {
		// The smallest candidate remains accounted for in the shard's drops.
		index = 0
		for i := 1; i < len(f.pending); i++ {
			if f.pending[i].bytes() < f.pending[index].bytes() {
				index = i
			}
		}
	}
	f.pending[index] = p
}

// recordLocked holds f.mu and the user's shard. It requests a retry under
// all shard locks only when a promotion needs a victim from a different shard.
func (f *Flow) recordLocked(s *collectorShard, t Target, u, d int64, all bool) (retry bool) {
	if !s.config.Enabled {
		return false
	}
	c := f.collector
	if f.round != c.round {
		f.round, f.pending = c.round, nil
	}
	at := c.now().Unix()
	k := key{UserID: f.userID, Target: t, BucketAt: at - at%int64(s.config.BucketSeconds)}
	p := candidate{key: k, first: at, last: at, retryAt: promotionBytes}
	index := -1
	for i := range f.pending {
		if f.pending[i].key == k {
			index, p = i, f.pending[i]
			p.first, p.last = min(p.first, at), max(p.last, at)
			break
		}
	}
	p.u += u
	p.d += d
	e, found := s.entries[k]
	if !found {
		if !c.reserve(s.config.MaxEntries) {
			// Splitting an unresolved row or increasing the limit may lower the minimum.
			if growth := c.growth.Load(); p.growth != growth {
				p.growth, p.retryAt = growth, promotionBytes
			}
			eligible := p.bytes() >= p.retryAt
			if !eligible || !c.evict(s, &p, all) {
				if eligible && !all {
					// No smaller local row. Retry before committing any drops.
					return true
				}
				s.dropped++
				s.droppedUpload += u
				s.droppedDownload += d
				p.drops++
				f.remember(p, index)
				return false
			}
		}
		if s.entries == nil {
			s.entries = make(map[key]*Entry)
		}
		e = &Entry{UserID: f.userID, Domain: t.Domain, IP: t.IP, Port: t.Port, Network: t.Network, DomainSource: t.DomainSource, BucketAt: k.BucketAt, FirstSeen: p.first, LastSeen: p.last}
		s.entries[k] = e
	}
	if t.Domain != "" && t.IP == "" {
		f.recordEarlyBytes(s, e, p, found)
	}
	if found {
		e.FirstSeen = min(e.FirstSeen, p.first)
		e.LastSeen = max(e.LastSeen, p.last)
	}
	if index >= 0 {
		// Also recover after a limit increase or another flow admitting this key.
		s.dropped -= p.drops
		s.droppedUpload -= f.pending[index].u
		s.droppedDownload -= f.pending[index].d
		last := len(f.pending) - 1
		f.pending[index] = f.pending[last]
		f.pending[last] = candidate{}
		f.pending = f.pending[:last]
	}
	e.Upload += p.u
	e.Download += p.d
	if !f.started {
		e.Connections++
		f.started = true
	}
	return false
}

// evict exchanges a row for a heavier candidate without releasing its global
// slot. A local miss must be rechecked under all shard locks before caching
// the global minimum. Ordinary writes and replacements can only raise it.
func (c *Collector) evict(s *collectorShard, p *candidate, all bool) bool {
	var victim *collectorShard
	var smallest key
	var minimum uint64
	consider := func(shard *collectorShard) {
		for k, e := range shard.entries {
			total := uint64(e.Upload) + uint64(e.Download)
			if victim == nil || total < minimum {
				victim, smallest, minimum = shard, k, total
			}
		}
	}
	if all {
		for i := range c.shards {
			consider(&c.shards[i])
		}
	} else {
		consider(s)
	}
	if victim == nil || p.bytes() <= minimum {
		if all {
			p.retryAt = minimum + 1
		}
		return false
	}
	e := victim.entries[smallest]
	delete(victim.entries, smallest)
	delete(victim.dialTimes, e)
	victim.dropped++
	victim.droppedUpload += e.Upload
	victim.droppedDownload += e.Download
	return true
}
