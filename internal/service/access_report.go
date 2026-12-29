package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/micah123321/mi-node/internal/nlog"
	"github.com/micah123321/mi-node/internal/panel"
)

const maxAccessEntries = 10000
const maxDeferredAccessBytes = 8 << 20

type accessProvider interface {
	ConfigureAccess(access.Config)
	DrainAccess() access.Snapshot
}

func (s *Service) configureAccess(nc *model.NodeSpec) {
	cfg := access.Config{BucketSeconds: 300, MaxEntries: 2000}
	if nc != nil && nc.AccessLog != nil {
		cfg = *nc.AccessLog
	}
	if cfg.BucketSeconds < 60 || cfg.BucketSeconds > 3600 {
		cfg.BucketSeconds = 300
	}
	if cfg.MaxEntries < 1 || cfg.MaxEntries > access.MaxEntries {
		cfg.MaxEntries = 2000
	}
	if _, ok := s.sink.(controlplane.AccessReporter); !ok {
		cfg.Enabled = false
	}
	if p, ok := s.kernel.(accessProvider); ok {
		p.ConfigureAccess(cfg)
	} else {
		cfg.Enabled = false
	}
	s.accessMu.Lock()
	s.accessConfig = cfg
	if !cfg.Enabled {
		s.accessPending = nil
		s.accessSampleDropped = 0
	}
	s.accessMu.Unlock()
}

func accessKey(e access.Entry) string {
	return fmt.Sprintf("%d|%d|%s|%s|%d|%s|%s", e.UserID, e.BucketAt, e.Domain, e.IP, e.Port, e.Network, e.DomainSource)
}

// The panel allows a sample to lead the report clock by at most five minutes.
// Compare against the recorded observation, never the wall clock during replay.
const maxAccessTimestamp = 253402214400

func validAccessInterval(e access.Entry, observedAt int64) bool {
	return e.BucketAt > 0 && e.FirstSeen > 0 && e.FirstSeen <= e.LastSeen &&
		e.BucketAt <= e.LastSeen && e.LastSeen <= maxAccessTimestamp && e.LastSeen <= observedAt+300
}

func orderAccessTimes(e *access.Entry) bool {
	if e.LastSeen <= 0 || e.LastSeen >= e.FirstSeen {
		return false
	}
	e.FirstSeen, e.LastSeen = e.LastSeen, e.FirstSeen
	return true
}

// Sampling the cumulative billing counters and the live destination counters is
// not atomic. Carry excess destination bytes forward instead of over-attributing
// them to the previous accounting sample; represent missing evidence explicitly.
func (s *Service) prepareAccessReport(billingID string, totals map[int][2]int64) *controlplane.AccessReport {
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if !s.accessConfig.Enabled || len(totals) == 0 {
		return nil
	}
	p, ok := s.kernel.(accessProvider)
	if !ok {
		return nil
	}
	snapshot := p.DrainAccess()
	now := time.Now().Unix()
	s.accessSampleDropped += snapshot.DroppedEntries
	merged := make(map[string]access.Entry, len(s.accessPending)+len(snapshot.Entries))
	add := func(e access.Entry) {
		// Validate before merging so a bad sample cannot taint a good row.
		// Unattributed bytes still come from the original billing budget below.
		orderAccessTimes(&e)
		if e.UserID <= 0 || e.Upload < 0 || e.Download < 0 || !validAccessInterval(e, now) {
			s.accessSampleDropped++
			return
		}
		key := accessKey(e)
		if old, exists := merged[key]; exists {
			old.Upload += e.Upload
			old.Download += e.Download
			old.Connections += e.Connections
			if old.FirstSeen == 0 || e.FirstSeen < old.FirstSeen {
				old.FirstSeen = e.FirstSeen
			}
			if e.LastSeen > old.LastSeen {
				old.LastSeen = e.LastSeen
			}
			merged[key] = old
		} else if len(merged) < maxAccessEntries {
			merged[key] = e
		} else {
			s.accessSampleDropped++
		}
	}
	for _, e := range s.accessPending {
		add(e)
	}
	for _, e := range snapshot.Entries {
		add(e)
	}
	keys := make([]string, 0, len(merged))
	for key := range merged {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	remaining := make(map[int][2]int64, len(totals))
	copiedTotals := make(map[int][2]int64, len(totals))
	for uid, value := range totals {
		remaining[uid] = value
		copiedTotals[uid] = value
	}
	entries := make([]access.Entry, 0, len(merged)+len(totals))
	pending := make([]access.Entry, 0)
	coverage := "complete"
	if s.accessSampleDropped > 0 {
		coverage = "partial"
	}
	for _, key := range keys {
		e := merged[key]
		budget := remaining[e.UserID]
		sent := e
		sent.Upload = min(e.Upload, budget[0])
		sent.Download = min(e.Download, budget[1])
		if sent.Upload > 0 || sent.Download > 0 {
			entries = append(entries, sent)
			budget[0] -= sent.Upload
			budget[1] -= sent.Download
			remaining[e.UserID] = budget
			if sent.Domain == "" && sent.IP == "" {
				coverage = "partial"
			}
			e.Connections = 0
		}
		e.Upload -= sent.Upload
		e.Download -= sent.Download
		if e.Upload > 0 || e.Download > 0 {
			if e.LastSeen >= now-3600 {
				pending = append(pending, e)
			} else {
				s.accessSampleDropped++
				coverage = "partial"
			}
		}
	}
	users := make([]int, 0, len(remaining))
	for uid := range remaining {
		users = append(users, uid)
	}
	sort.Ints(users)
	for _, uid := range users {
		value := remaining[uid]
		if value[0] == 0 && value[1] == 0 {
			continue
		}
		entries = append(entries, access.Entry{UserID: uid, Network: "unknown", DomainSource: "unknown", BucketAt: now / int64(s.accessConfig.BucketSeconds) * int64(s.accessConfig.BucketSeconds), FirstSeen: now, LastSeen: now, Upload: value[0], Download: value[1]})
		coverage = "partial"
	}
	s.accessPending = pending
	if len(entries) > maxAccessEntries {
		// The protocol bounds a request. Never let detail cardinality stop billing.
		nlog.Core().Warn("access report exceeds entry limit; retaining no fabricated attribution", "entries", len(entries))
		s.accessSampleDropped += int64(len(entries))
		return nil
	}
	report := &controlplane.AccessReport{Version: 1, ReportID: "access-" + billingID, BillingReportID: billingID, Kernel: s.kernel.Name(), ObservedAt: now, Coverage: coverage, DroppedEntries: s.accessSampleDropped, Totals: copiedTotals, Entries: entries}
	if err := validateAccessReport(*report); err != nil {
		s.accessSampleDropped += int64(len(entries))
		nlog.Core().Warn("invalid access sample excluded from billing spool", "error", err, "entries", len(entries))
		return nil
	}
	s.accessSampleDropped = 0
	return report
}

func (s *Service) enqueueAccessReport(report controlplane.AccessReport) error {
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if err := s.loadAccessSpoolLocked(); err != nil {
		return err
	}
	for _, existing := range s.accessQueue {
		if existing.ReportID == report.ReportID {
			return nil
		}
	}
	for _, id := range s.accessProgress.Receipts {
		if id == report.ReportID {
			return nil
		}
	}
	// Queue losses never enter the billing snapshot. Transfer them with the append.
	report.DroppedEntries += s.accessDropped
	if report.DroppedEntries > 0 {
		report.Coverage = "partial"
	}
	encoded, err := encodeAccessBatch(s.accessProgress.Identity, report)
	if err != nil {
		return err
	}
	if len(encoded) > maxAccessSpoolBytes-4096 {
		return fmt.Errorf("access batch exceeds spool capacity")
	}
	drop, dropped := 0, int64(0)
	for {
		next, err := s.nextAccessProgressLocked(drop, &report, encoded, dropped)
		if err != nil {
			return err
		}
		if next.Tail-next.Head <= 512 && accessProgressFits(next) {
			break
		}
		if s.accessInFlight != "" {
			return errAccessHeadBusy
		}
		if drop == len(s.accessQueue) {
			return fmt.Errorf("access batch exceeds spool capacity")
		}
		dropped += accessReportLoss(s.accessQueue[drop])
		drop++
	}
	if err := s.commitAccessQueueLocked(drop, &report, encoded, dropped); err != nil {
		return err
	}
	if drop > 0 {
		nlog.Core().Warn("access spool capacity reached; oldest detail batches expired", "batches", drop)
	}
	return nil
}

// These methods belong to the serialized accounting worker. Deferred details
// remain durable even when the independent access spool is corrupt/unwritable.
func (s *Service) deferAccessReport(report controlplane.AccessReport) {
	for _, old := range s.deferredAccess {
		if old.ReportID == report.ReportID {
			return
		}
	}
	// Admission can also fail on permanently invalid data. Retrying that data
	// would block every subsequent batch and persist the failure across restarts.
	if err := validateAccessReport(report); err != nil {
		s.noteInvalidAccess(report, err)
		return
	}
	s.deferredAccess = append(s.deferredAccess, report)
	for len(s.deferredAccess) > 0 {
		data, err := json.Marshal(s.deferredAccess)
		if err == nil && len(s.deferredAccess) <= 128 && len(data) <= maxDeferredAccessBytes {
			break
		}
		s.accessMu.Lock()
		s.accessDropped += accessReportLoss(s.deferredAccess[0])
		s.accessMu.Unlock()
		s.deferredAccess[0] = controlplane.AccessReport{}
		s.deferredAccess = s.deferredAccess[1:]
		if len(s.deferredAccess) == 0 {
			s.deferredAccess = nil
		}
		nlog.Core().Warn("deferred access capacity reached; oldest details expired")
	}
}

func (s *Service) noteInvalidAccess(report controlplane.AccessReport, err error) {
	// Only count the rows actually present. The rejected envelope's loss
	// counter can itself be invalid.
	s.accessMu.Lock()
	s.accessDropped += int64(len(report.Entries))
	s.accessMu.Unlock()
	nlog.Core().Warn("invalid access detail isolated from billing", "error", err, "entries", len(report.Entries))
}

func (s *Service) retryDeferredAccess() {
	for len(s.deferredAccess) > 0 {
		if err := s.enqueueAccessReport(s.deferredAccess[0]); err != nil {
			invalid := validateAccessReport(s.deferredAccess[0])
			if invalid == nil {
				return // transient I/O failure: keep the original ID and payload
			}
			s.noteInvalidAccess(s.deferredAccess[0], invalid)
		}
		s.deferredAccess[0] = controlplane.AccessReport{}
		s.deferredAccess = s.deferredAccess[1:]
		if len(s.deferredAccess) == 0 {
			s.deferredAccess = nil
		}
	}
}

// Called with reportMu held, which serializes admission with shutdown Wait.
func (s *Service) startAccessWorkerLocked() {
	if _, ok := s.sink.(controlplane.AccessReporter); !ok || !s.accessActive.CompareAndSwap(false, true) {
		return
	}
	if s.accessBackoff.shouldSkip() {
		s.accessActive.Store(false)
		return
	}
	s.reportWG.Add(1)
	go func() {
		defer s.reportWG.Done()
		defer s.accessActive.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.flushAccessReports(ctx); err != nil {
			nlog.Core().Warn("access report failed; retaining detail batch", "error", err)
			s.accessBackoff.onFailure()
		} else {
			s.accessBackoff.onSuccess()
		}
	}()
}

func (s *Service) sendAccessReport(ctx context.Context) error {
	sink, ok := s.sink.(controlplane.AccessReporter)
	if !ok {
		return nil
	}
	s.accessMu.Lock()
	if err := s.loadAccessSpoolLocked(); err != nil {
		s.accessMu.Unlock()
		return err
	}
	if len(s.accessQueue) == 0 {
		s.accessMu.Unlock()
		return nil
	}
	if s.accessInFlight != "" {
		s.accessMu.Unlock()
		return errAccessHeadBusy
	}
	report := s.accessQueue[0]
	s.accessInFlight = report.ReportID
	s.accessMu.Unlock()
	err := sink.ReportAccess(ctx, report)
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	defer func() { s.accessInFlight = "" }()
	expired := errors.Is(err, panel.ErrAccessReportExpired)
	if err != nil && !expired {
		return err
	}
	if err := s.loadAccessSpoolLocked(); err != nil {
		return err
	}
	if len(s.accessQueue) > 0 && s.accessQueue[0].ReportID == report.ReportID {
		dropped := s.accessDropped
		if expired {
			dropped += accessReportLoss(report)
		}
		if err := s.commitAccessQueueLocked(1, nil, nil, dropped); err != nil {
			return err
		}
		if expired {
			nlog.Core().Warn("expired access batch skipped; continuing fresh details", "report_id", report.ReportID)
		}
	}
	return nil
}

func (s *Service) flushAccessReports(ctx context.Context) error {
	for {
		s.accessMu.Lock()
		if err := s.loadAccessSpoolLocked(); err != nil {
			s.accessMu.Unlock()
			return err
		}
		empty := len(s.accessQueue) == 0
		s.accessMu.Unlock()
		if empty {
			return nil
		}
		if err := s.sendAccessReport(ctx); err != nil {
			return err
		}
	}
}

var errAccessHeadBusy = errors.New("access head is in flight; retry admission")

func accessReportLoss(report controlplane.AccessReport) int64 {
	return int64(len(report.Entries)) + report.DroppedEntries
}

// Only the accounting worker reads reportQueue/deferredAccess. The access worker
// receives an ID-only snapshot under accessMu, including the last durable sources.
func (s *Service) updateAccessSources(queue []*controlplane.ReportPayload, replace bool) {
	s.accessMu.Lock()
	defer s.accessMu.Unlock()
	if replace || s.accessSources == nil {
		s.accessSources = make(map[string]bool)
	}
	for _, payload := range queue {
		if payload.Access != nil {
			s.accessSources[payload.Access.ReportID] = true
		}
	}
	for _, report := range s.deferredAccess {
		s.accessSources[report.ReportID] = true
	}
}

func (s *Service) loadBillingQueue() error {
	if err := s.loadReportSpool(); err != nil {
		return err
	}
	s.updateAccessSources(s.reportQueue, false)
	return nil
}

func (s *Service) persistBillingQueue(queue []*controlplane.ReportPayload) error {
	// Register candidates before publication; never discard the old durable set on error.
	s.updateAccessSources(queue, false)
	if err := s.persistReportQueue(queue); err != nil {
		return err
	}
	s.updateAccessSources(queue, true)
	return nil
}
