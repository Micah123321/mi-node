package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/micah123321/mi-node/internal/panel"
)

type accessTestKernel struct {
	fakeDebugKernel
	snapshot access.Snapshot
	config   access.Config
}

func (k *accessTestKernel) ConfigureAccess(cfg access.Config) { k.config = cfg }
func (k *accessTestKernel) DrainAccess() access.Snapshot {
	v := k.snapshot
	k.snapshot = access.Snapshot{}
	return v
}
func destinationEntry(uid int, u, d int64) access.Entry {
	now := time.Now().Unix()
	return access.Entry{UserID: uid, Domain: "video.example", Port: 443, Network: "tcp", DomainSource: "request", BucketAt: now / 300 * 300, FirstSeen: now, LastSeen: now, Upload: u, Download: d, Connections: 1}
}

func TestAccessPromotionBudgetAndResolvedDestination(t *testing.T) {
	s := reportService(controlplane.NewPanelControlPlane(config.PanelConfig{}, config.WSConfig{}, config.KernelConfig{}))
	k := &accessTestKernel{fakeDebugKernel: fakeDebugKernel{name: "xray"}}
	s.kernel = k
	s.configureAccess(&model.NodeSpec{AccessLog: &access.Config{Enabled: true, MaxEntries: 1}})
	c := access.NewCollector(k.config)
	c.NewFlow(1, access.Target{IP: "192.0.2.1", Network: "tcp", Port: 80}).Add(3, 5)
	flow := c.NewFlow(1, access.Target{Domain: "cdn.example", DomainSource: "request", Network: "tcp", Port: 443})
	flow.Add(4096, 0)
	flow.SetResolvedIP("192.0.2.2")
	flow.Add(0, 1<<30)
	k.snapshot = c.Drain()
	r := s.prepareAccessReport("billing-cdn", map[int][2]int64{1: {4099, (1 << 30) + 5}})
	if r == nil || r.Coverage != "partial" || r.DroppedEntries != 1 || len(r.Entries) != 2 || len(s.accessPending) != 0 {
		t.Fatalf("report: %+v", r)
	}
	if err := validateAccessReport(*r); err != nil {
		t.Fatal(err)
	}
	heavy, unknown := r.Entries[0], r.Entries[1]
	if heavy.Domain != "cdn.example" || heavy.IP != "192.0.2.2" || heavy.DomainSource != "request" || heavy.Upload != 4096 || heavy.Download != 1<<30 || heavy.Connections != 1 || unknown.DomainSource != "unknown" || unknown.Upload != 3 || unknown.Download != 5 {
		t.Fatalf("reconciliation %+v", r.Entries)
	}
}

func TestAccessBudgetsCarryExcessAndRepresentMissingBytes(t *testing.T) {
	s := reportService(controlplane.NewPanelControlPlane(config.PanelConfig{}, config.WSConfig{}, config.KernelConfig{}))
	k := &accessTestKernel{fakeDebugKernel: fakeDebugKernel{name: "sing-box"}, snapshot: access.Snapshot{Entries: []access.Entry{destinationEntry(1, 100, 200)}}}
	s.kernel = k
	s.configureAccess(&model.NodeSpec{AccessLog: &access.Config{Enabled: true, BucketSeconds: 300, MaxEntries: 2000}})
	first := s.prepareAccessReport("billing-1", map[int][2]int64{1: {60, 150}, 2: {5, 10}})
	if first == nil || first.Coverage != "partial" {
		t.Fatalf("first=%+v", first)
	}
	if err := validateAccessReport(*first); err != nil {
		t.Fatal(err)
	}
	if len(s.accessPending) != 1 || s.accessPending[0].Upload != 40 || s.accessPending[0].Download != 50 {
		t.Fatalf("carry=%+v", s.accessPending)
	}
	if first.Entries[0].Upload != 60 || first.Entries[0].Download != 150 || first.Entries[1].Domain != "" || first.Entries[1].UserID != 2 {
		t.Fatalf("entries=%+v", first.Entries)
	}
	second := s.prepareAccessReport("billing-2", map[int][2]int64{1: {40, 50}})
	if err := validateAccessReport(*second); err != nil {
		t.Fatal(err)
	}
	if len(s.accessPending) != 0 || second.Entries[0].Connections != 0 || second.Coverage != "complete" {
		t.Fatalf("second=%+v", second)
	}
}

func TestAccessFailureDoesNotBlockBillingAndReplayKeepsPayload(t *testing.T) {
	var mu sync.Mutex
	detailFailed := true
	var details []controlplane.AccessReport
	var billingIDs []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.URL.Path == "/api/v2/server/access/report" {
			var report controlplane.AccessReport
			if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
				t.Error(err)
				return
			}
			details = append(details, report)
			if detailFailed {
				w.WriteHeader(503)
				return
			}
		} else {
			var report struct {
				ReportID string `json:"report_id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
				t.Error(err)
				return
			}
			billingIDs = append(billingIDs, report.ReportID)
		}
		w.Write([]byte("{\"data\":true}"))
	}))
	defer server.Close()
	dir := t.TempDir()
	s := durableService(t, dir, server.URL)
	s.kernel = &accessTestKernel{fakeDebugKernel: fakeDebugKernel{name: "sing-box"}, snapshot: access.Snapshot{Entries: []access.Entry{destinationEntry(1, 100, 200)}}}
	s.configureAccess(&model.NodeSpec{AccessLog: &access.Config{Enabled: true, BucketSeconds: 300, MaxEntries: 2000}})
	s.tracker.Process(map[int][2]int64{1: {100, 200}}, nil, 0)
	if err := s.sendReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.sendAccessReport(context.Background()); err == nil {
		t.Fatal("expected detail failure")
	}
	s.tracker.Process(map[int][2]int64{1: {110, 220}}, nil, 0)
	if err := s.sendReport(context.Background()); err != nil {
		t.Fatalf("detail failure blocked billing: %v", err)
	}
	restored := durableService(t, dir, server.URL)
	mu.Lock()
	detailFailed = false
	mu.Unlock()
	if err := restored.flushAccessReports(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(billingIDs) != 2 || len(details) != 3 || !reflect.DeepEqual(details[0], details[1]) {
		t.Fatalf("billing=%v detail=%+v", billingIDs, details)
	}
	if details[0].BillingReportID != billingIDs[0] || details[2].BillingReportID != billingIDs[1] {
		t.Fatal("lost billing linkage")
	}
}

func TestCorruptDetailSpoolDoesNotBlockNewBillingAndDeferredRecovers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("{\"data\":true}")) }))
	defer server.Close()
	dir := t.TempDir()
	s := durableService(t, dir, server.URL)
	s.kernel = &accessTestKernel{fakeDebugKernel: fakeDebugKernel{name: "sing-box"}, snapshot: access.Snapshot{Entries: []access.Entry{destinationEntry(1, 10, 20)}}}
	s.configureAccess(&model.NodeSpec{AccessLog: &access.Config{Enabled: true, BucketSeconds: 300, MaxEntries: 2000}})
	path, _, err := s.accessSpoolLocation()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("corrupt detail spool"), 0600); err != nil {
		t.Fatal(err)
	}
	s.tracker.Process(map[int][2]int64{1: {10, 20}}, nil, 0)
	if err := s.sendReport(context.Background()); err != nil {
		t.Fatalf("detail corruption blocked billing: %v", err)
	}
	s.tracker.Process(map[int][2]int64{1: {20, 40}}, nil, 0)
	if err := s.sendReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s.pendingReport != nil || len(s.deferredAccess) != 2 {
		t.Fatalf("billing pending=%+v deferred=%d", s.pendingReport, len(s.deferredAccess))
	}
	restored := durableService(t, dir, server.URL)
	if err := restored.loadReportSpool(); err != nil {
		t.Fatal(err)
	}
	if len(restored.deferredAccess) != 2 {
		t.Fatal("deferred details were not persisted")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	restored.retryDeferredAccess()
	if len(restored.deferredAccess) != 0 || len(restored.accessQueue) != 2 {
		t.Fatal("details did not recover after spool repair")
	}
	if err := restored.flushAccessReports(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestDeferredDetailsRespectByteBudget(t *testing.T) {
	t.Parallel()
	s := reportService(nil)
	entries := make([]access.Entry, 10000)
	domain := strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 60)
	for i := range entries {
		entries[i] = destinationEntry(1, 1, 1)
		entries[i].Domain = domain
	}
	for _, id := range []string{"one", "two", "three", "four"} {
		s.deferAccessReport(controlplane.AccessReport{Version: 1, ReportID: id, BillingReportID: id, Kernel: "sing-box", ObservedAt: time.Now().Unix(), Coverage: "complete", Totals: map[int][2]int64{1: {10000, 10000}}, Entries: entries})
	}
	encoded, err := json.Marshal(s.deferredAccess)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > maxDeferredAccessBytes || len(s.deferredAccess) == 4 || s.accessDropped == 0 {
		t.Fatalf("deferred bytes=%d batches=%d dropped=%d", len(encoded), len(s.deferredAccess), s.accessDropped)
	}
}

func TestExpiredAccessHeadDoesNotBlockFreshDetails(t *testing.T) {
	var ids []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report controlplane.AccessReport
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Error(err)
			return
		}
		ids = append(ids, report.ReportID)
		if report.ReportID == "expired" {
			w.WriteHeader(http.StatusGone)
			return
		}
		w.Write([]byte("{\"data\":true}"))
	}))
	defer server.Close()
	s := durableService(t, t.TempDir(), server.URL)
	for _, id := range []string{"expired", "fresh"} {
		report := controlplane.AccessReport{Version: 1, ReportID: id, BillingReportID: id, Kernel: "sing-box", ObservedAt: time.Now().Unix(), Coverage: "complete", Totals: map[int][2]int64{1: {10, 20}}, Entries: []access.Entry{destinationEntry(1, 10, 20)}}
		if err := s.enqueueAccessReport(report); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.flushAccessReports(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(ids, []string{"expired", "fresh"}) || len(s.accessQueue) != 0 || s.accessDropped != 1 {
		t.Fatalf("sent=%v queue=%d dropped=%d", ids, len(s.accessQueue), s.accessDropped)
	}
}

func TestAccessStagingSurvivesLostBillingAck(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer server.Close()
	dir := t.TempDir()
	s := durableService(t, dir, server.URL)
	s.kernel = &accessTestKernel{fakeDebugKernel: fakeDebugKernel{name: "sing-box"}, snapshot: access.Snapshot{Entries: []access.Entry{destinationEntry(1, 10, 20)}}}
	s.configureAccess(&model.NodeSpec{AccessLog: &access.Config{Enabled: true, BucketSeconds: 300, MaxEntries: 2000}})
	s.tracker.Process(map[int][2]int64{1: {10, 20}}, nil, 0)
	if err := s.sendReport(context.Background()); err == nil {
		t.Fatal("expected billing failure")
	}
	restored := durableService(t, dir, server.URL)
	if err := restored.loadReportSpool(); err != nil {
		t.Fatal(err)
	}
	if restored.pendingReport.Access == nil || !reflect.DeepEqual(restored.pendingReport.Access, s.pendingReport.Access) {
		t.Fatal("staged detail was lost")
	}
}

type accessFixtureSink struct {
	controlplane.LocalControlPlane
	report func(controlplane.ReportPayload) error
	access func(controlplane.AccessReport) error
}

func (s *accessFixtureSink) SupportsReporting() bool { return true }
func (s *accessFixtureSink) Report(_ context.Context, payload controlplane.ReportPayload) error {
	if s.report != nil {
		return s.report(payload)
	}
	return nil
}
func (s *accessFixtureSink) ReportAccess(_ context.Context, report controlplane.AccessReport) error {
	if s.access != nil {
		return s.access(report)
	}
	return nil
}

func configureAccessFixture(s *Service, dropped int64) {
	s.kernel = &accessTestKernel{fakeDebugKernel: fakeDebugKernel{name: "sing-box"}, snapshot: access.Snapshot{Entries: []access.Entry{destinationEntry(1, 10, 20)}, DroppedEntries: dropped}}
	s.configureAccess(&model.NodeSpec{AccessLog: &access.Config{Enabled: true, BucketSeconds: 300, MaxEntries: 2000}})
	s.tracker.Process(map[int][2]int64{1: {10, 20}}, nil, 0)
}

func TestAccessPendingLossTransfersOnlyWithDetailCommit(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			for _, crashAt := range []string{"billing-prepare", "access-enqueue", "access-ack"} {
				t.Run(crashAt, func(t *testing.T) {
					dir := t.TempDir()
					s := durableAccessVersionService(t, version, dir, "http://127.0.0.1:1")
					s.sink = &accessFixtureSink{}
					path, identity, _ := s.accessSpoolLocation()
					writeLegacyAccessFixture(t, path, accessSpool{Version: 1, Identity: identity, DroppedEntries: 7})
					if err := s.loadAccessSpoolLocked(); err != nil {
						t.Fatal(err)
					}
					configureAccessFixture(s, 3)
					if err := s.prepareReport(); err != nil {
						t.Fatal(err)
					}
					if s.pendingReport.Access.DroppedEntries != 3 || s.accessDropped != 7 {
						t.Fatal("billing sample consumed durable queue losses")
					}
					if crashAt != "billing-prepare" {
						if err := s.enqueueAccessReport(*s.pendingReport.Access); err != nil {
							t.Fatal(err)
						}
						if s.accessDropped != 0 || s.accessQueue[0].DroppedEntries != 10 {
							t.Fatal("detail commit did not atomically transfer losses")
						}
					}
					var sent []controlplane.AccessReport
					sink := &accessFixtureSink{access: func(report controlplane.AccessReport) error { sent = append(sent, report); return nil }}
					s.sink = sink
					if crashAt == "access-ack" {
						if err := s.sendAccessReport(context.Background()); err != nil {
							t.Fatal(err)
						}
					}
					restored := durableAccessVersionService(t, version, dir, s.cfg.Panel.URL)
					restored.sink = sink
					if err := restored.sendReport(context.Background()); err != nil {
						t.Fatal(err)
					}
					if err := restored.flushAccessReports(context.Background()); err != nil {
						t.Fatal(err)
					}
					if len(sent) != 1 || sent[0].DroppedEntries != 10 {
						t.Fatalf("crash=%s sent=%+v", crashAt, sent)
					}
					if restored.accessDropped != 0 {
						t.Fatal("transferred queue loss restored a second time")
					}
					configureAccessFixture(restored, 0)
					if report := restored.prepareAccessReport("next", map[int][2]int64{1: {10, 20}}); report == nil || report.DroppedEntries != 0 {
						t.Fatal("old queue loss leaked into a later billing sample")
					}
				})
			}
		})
	}
}

func TestAccessReceiptSurvivesBillingACKFailureAndRestart(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			for _, expired := range []bool{false, true} {
				t.Run(fmt.Sprint(expired), func(t *testing.T) {
					dir := t.TempDir()
					s := durableAccessVersionService(t, version, dir, "http://127.0.0.1:1")
					billingPath, _, _ := s.spoolLocation()
					var sent []controlplane.AccessReport
					sink := &accessFixtureSink{access: func(report controlplane.AccessReport) error {
						sent = append(sent, report)
						if expired {
							return panel.ErrAccessReportExpired
						}
						return nil
					}}
					s.sink = sink
					// Initialize the detail queue before blocking only the billing ACK target.
					if err := s.loadAccessSpoolLocked(); err != nil {
						t.Fatal(err)
					}
					configureAccessFixture(s, 7)
					sink.report = func(controlplane.ReportPayload) error {
						if err := os.Rename(billingPath, billingPath+".saved"); err != nil {
							return err
						}
						return os.Mkdir(billingPath, 0700)
					}
					if err := s.sendReport(context.Background()); err == nil {
						t.Fatal("expected billing ACK write failure")
					}
					if s.pendingReport == nil || len(s.accessQueue) != 1 {
						t.Fatal("ACK failure lost a source or destination")
					}
					if err := s.sendAccessReport(context.Background()); err != nil {
						t.Fatal(err)
					}
					wantLoss := int64(0)
					if expired {
						wantLoss = 8
					}
					if s.accessDropped != wantLoss || len(s.accessProgress.Receipts) != 1 {
						t.Fatal("source receipt/loss not retained")
					}
					if err := os.Remove(billingPath); err != nil {
						t.Fatal(err)
					}
					if err := os.Rename(billingPath+".saved", billingPath); err != nil {
						t.Fatal(err)
					}
					sink.report = nil
					restored := durableAccessVersionService(t, version, dir, s.cfg.Panel.URL)
					restored.sink = sink
					if err := restored.sendReport(context.Background()); err != nil {
						t.Fatal(err)
					}
					if err := restored.flushAccessReports(context.Background()); err != nil {
						t.Fatal(err)
					}
					if len(sent) != 1 || restored.accessDropped != wantLoss || len(restored.accessQueue) != 0 {
						t.Fatal("billing replay resurrected ACKed/expired detail")
					}
					if len(restored.accessSources) != 0 {
						t.Fatal("confirmed billing source retained forever")
					}
					if err := restored.enqueueAccessReport(segmentTestReport("next")); err != nil {
						t.Fatal(err)
					}
					if len(restored.accessProgress.Receipts) != 0 || restored.accessQueue[0].DroppedEntries != wantLoss {
						t.Fatal("confirmed source receipt not pruned or loss not carried")
					}
				})
			}
		})
	}
}

func TestAccessReceiptCoversDurableDeferredReplay(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			dir := t.TempDir()
			s := durableAccessVersionService(t, version, dir, "http://127.0.0.1:1")
			s.sink = &accessFixtureSink{access: func(controlplane.AccessReport) error { return panel.ErrAccessReportExpired }}
			report := segmentTestReport("deferred")
			report.DroppedEntries = 7
			s.deferAccessReport(report)
			if err := s.persistBillingQueue(nil); err != nil {
				t.Fatal(err)
			}
			s.retryDeferredAccess()
			if len(s.deferredAccess) != 0 {
				t.Fatal("deferred transfer failed")
			}
			if err := s.sendAccessReport(context.Background()); err != nil {
				t.Fatal(err)
			}
			// Crash before persisting the removal from the billing spool's deferred list.
			restored := durableAccessVersionService(t, version, dir, s.cfg.Panel.URL)
			if err := restored.loadBillingQueue(); err != nil {
				t.Fatal(err)
			}
			restored.retryDeferredAccess()
			if len(restored.deferredAccess) != 0 || len(restored.accessQueue) != 0 || restored.accessDropped != 8 {
				t.Fatal("durable deferred source replayed a consumed ID")
			}
			if err := restored.persistBillingQueue(nil); err != nil {
				t.Fatal(err)
			}
			if err := restored.enqueueAccessReport(segmentTestReport("fresh")); err != nil {
				t.Fatal(err)
			}
			if len(restored.accessProgress.Receipts) != 0 || restored.accessQueue[0].DroppedEntries != 8 {
				t.Fatal("deferred receipt outlived its durable source")
			}
		})
	}
}

func TestAccessInflightHeadDefersCapacityAdmission(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"count", "bytes"} {
		t.Run(kind, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			sink := &accessFixtureSink{access: func(controlplane.AccessReport) error {
				close(entered)
				<-release
				return nil
			}}
			s := accessVersionService(reportService(sink), 2)
			report := segmentTestReport("head")
			if kind == "bytes" {
				report.Entries[0].Domain = strings.Repeat("a", 2<<20)
			}
			for i := 0; ; i++ {
				report.ReportID, report.BillingReportID = fmt.Sprint(i), fmt.Sprint(i)
				encoded, err := encodeAccessBatch("", report)
				if err != nil {
					t.Fatal(err)
				}
				if i > 0 && (len(s.accessQueue) == 512 || s.accessProgress.Bytes+len(encoded) > maxAccessSpoolBytes-4096) {
					break
				}
				if err := s.enqueueAccessReport(report); err != nil {
					t.Fatal(err)
				}
			}
			count, head := len(s.accessQueue), s.accessQueue[0].ReportID
			done := make(chan error, 1)
			go func() { done <- s.sendAccessReport(context.Background()) }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("detail send did not start")
			}
			released := false
			defer func() {
				if !released {
					close(release)
				}
			}()
			report.ReportID, report.BillingReportID = "new", "new"
			admission := make(chan error, 1)
			go func() { admission <- s.enqueueAccessReport(report) }()
			select {
			case err := <-admission:
				if !errors.Is(err, errAccessHeadBusy) {
					t.Fatalf("admission=%v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("network send held queue mutex")
			}
			s.deferAccessReport(report)
			if len(s.accessQueue) != count || s.accessQueue[0].ReportID != head || s.accessDropped != 0 {
				t.Fatal("inflight head evicted/counting successful delivery as loss")
			}
			close(release)
			released = true
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("detail send did not finish")
			}
			s.retryDeferredAccess()
			if len(s.deferredAccess) != 0 || len(s.accessQueue) != count || s.accessDropped != 0 || s.accessQueue[len(s.accessQueue)-1].ReportID != "new" {
				t.Fatal("deferred admission lost a successful head")
			}
		})
	}
}

func TestAccessReceiptsStayBoundedByReplaySources(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			s := accessVersionService(reportService(&accessFixtureSink{}), version)
			for i := 0; i < 256; i++ {
				report := segmentTestReport(fmt.Sprint(i))
				payload := &controlplane.ReportPayload{ReportID: report.BillingReportID, Traffic: report.Totals, Access: &report}
				if err := s.persistBillingQueue([]*controlplane.ReportPayload{payload}); err != nil {
					t.Fatal(err)
				}
				if err := s.enqueueAccessReport(report); err != nil {
					t.Fatal(err)
				}
				if err := s.sendAccessReport(context.Background()); err != nil {
					t.Fatal(err)
				}
				if len(s.accessProgress.Receipts) != 1 || s.accessProgress.Receipts[0] != report.ReportID {
					t.Fatal("receipts accumulated confirmed history")
				}
				if err := s.persistBillingQueue(nil); err != nil {
					t.Fatal(err)
				}
				if len(s.accessSources) != 0 {
					t.Fatal("source snapshot grew after ACK")
				}
			}
			if err := s.enqueueAccessReport(segmentTestReport("final")); err != nil {
				t.Fatal(err)
			}
			if len(s.accessProgress.Receipts) != 0 {
				t.Fatal("last confirmed receipt was not collected")
			}
		})
	}
}
