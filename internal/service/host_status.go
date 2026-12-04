package service

import (
	"context"
	"errors"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/micah123321/mi-node/internal/monitor"
	"github.com/micah123321/mi-node/internal/nlog"
	"github.com/micah123321/mi-node/internal/panel"
)

const hostStatusInterval = time.Minute

type hostStatusReporter interface {
	HostStatusEnabled() bool
	ReportHostStatus(context.Context, *monitor.HostStatusSample) (int, error)
}

type hostSampler interface {
	HostID() string
	SourceKey() string
	Collect(context.Context) (*monitor.HostStatusSample, error)
}

type hostStatusEntry struct {
	refs               int
	collector          hostSampler
	sample             *monitor.HostStatusSample
	sampleErr          error
	sampled, attempted time.Time
	busy               bool
	bound              map[int]bool
	nodeAttempts       map[int]time.Time
	machineID          int
	conflicted         bool
}

type hostStatusRegistry struct {
	sync.Mutex
	entries map[string]*hostStatusEntry
}

var processHostStatus = hostStatusRegistry{entries: make(map[string]*hostStatusEntry)}

func hostPanelKey(raw, hostID string) string {
	parsed, err := url.Parse(strings.TrimRight(raw, "/"))
	if err == nil {
		parsed.Scheme = strings.ToLower(parsed.Scheme)
		parsed.Host = strings.ToLower(parsed.Host)
		raw = parsed.String()
	}
	return raw + "|" + hostID
}

func (r *hostStatusRegistry) acquire(key string, collector hostSampler) *hostStatusEntry {
	r.Lock()
	defer r.Unlock()
	entry := r.entries[key]
	if entry == nil {
		entry = &hostStatusEntry{collector: collector, bound: make(map[int]bool), nodeAttempts: make(map[int]time.Time)}
		r.entries[key] = entry
	}
	if entry.collector.SourceKey() != collector.SourceKey() {
		return nil
	}
	entry.refs++
	return entry
}

func (r *hostStatusRegistry) release(key string, entry *hostStatusEntry) {
	r.Lock()
	defer r.Unlock()
	entry.refs--
	if entry.refs == 0 && r.entries[key] == entry {
		delete(r.entries, key)
	}
}

// Each node needs one registration request; later host samples are sent once per
// panel/host/interval. Both registration and periodic sends share the same sample.
func (r *hostStatusRegistry) report(ctx context.Context, entry *hostStatusEntry, nodeID int, reporter hostStatusReporter, now time.Time) error {
	r.Lock()
	if entry.conflicted {
		r.Unlock()
		return panel.ErrHostStatusConflict
	}
	if entry.busy || now.Sub(entry.nodeAttempts[nodeID]) < hostStatusInterval || (entry.bound[nodeID] && now.Sub(entry.attempted) < hostStatusInterval) {
		r.Unlock()
		return nil
	}
	entry.busy = true
	refresh := entry.sampled.IsZero() || now.Sub(entry.sampled) >= hostStatusInterval
	sample, err := entry.sample, entry.sampleErr
	r.Unlock()
	if refresh {
		sample, err = entry.collector.Collect(ctx)
	}
	r.Lock()
	if refresh && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		// A caller cancellation must not cache an error or throttle sibling nodes.
		entry.busy = false
		r.Unlock()
		return err
	}
	if refresh {
		entry.sample, entry.sampleErr, entry.sampled = sample, err, now
	}
	entry.nodeAttempts[nodeID] = now
	entry.attempted = now
	r.Unlock()
	machineID := 0
	if err == nil {
		machineID, err = reporter.ReportHostStatus(ctx, sample)
	}
	r.Lock()
	entry.busy = false
	if err == nil {
		if entry.machineID > 0 && entry.machineID != machineID {
			entry.conflicted = true
			err = panel.ErrHostStatusConflict
		} else {
			entry.machineID = machineID
			entry.bound[nodeID] = true
		}
	}
	r.Unlock()
	return err
}

func (s *Service) startHostStatus(parent context.Context) func() {
	reporter, ok := s.source.(hostStatusReporter)
	if !ok || runtime.GOOS != "linux" || s.cfg.IsStandalone() || s.cfg.IsMachineMode() || s.cfg.Panel.MachineID > 0 || !s.cfg.HostStatus.IsEnabled() {
		return func() {}
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() { defer close(done); s.runHostStatus(ctx, reporter) }()
	return func() { cancel(); <-done }
}

func (s *Service) runHostStatus(ctx context.Context, reporter hostStatusReporter) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	var entry *hostStatusEntry
	var key string
	defer func() {
		if entry != nil {
			processHostStatus.release(key, entry)
		}
	}()
	var lastWarning time.Time
	attempt := func() bool {
		if ctx.Err() != nil || !reporter.HostStatusEnabled() {
			return false
		}
		now := time.Now()
		warn := func() {
			if lastWarning.IsZero() || now.Sub(lastWarning) >= 5*time.Minute {
				// Fixed text avoids echoing raw identity, credentials or panel error bodies.
				nlog.Core().Warn("host status unavailable; proxy reporting continues")
				lastWarning = now
			}
		}
		if entry == nil {
			options := s.cfg.HostStatus
			collector, err := monitor.NewHostCollector(monitor.HostStatusOptions{ProcPath: options.ProcPath, MachineIDPath: options.MachineIDPath, Interfaces: options.Interfaces})
			if err != nil {
				warn()
				return false
			}
			key = hostPanelKey(s.cfg.Panel.URL, collector.HostID())
			entry = processHostStatus.acquire(key, collector)
			if entry == nil {
				warn()
				return false
			}
		}
		requestCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := processHostStatus.report(requestCtx, entry, s.cfg.Panel.NodeID, reporter, now)
		cancel()
		if err != nil && ctx.Err() == nil {
			warn()
		}
		return errors.Is(err, panel.ErrHostStatusConflict) || errors.Is(err, panel.ErrHostStatusRejected)
	}
	if attempt() {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if attempt() {
				return
			}
		}
	}
}
