package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/model"
)

func reversedAccessReport(id string) controlplane.AccessReport {
	r := segmentTestReport(id)
	r.BillingReportID = "billing-" + id
	r.ObservedAt = 965
	e := &r.Entries[0]
	e.BucketAt, e.FirstSeen, e.LastSeen = 900, 960, 910
	return r
}

func TestAccessClockRollbackRestoresDeferredWithoutBilling(t *testing.T) {
	// Reproduce a v1 accounting spool with zero billing batches and a single
	// deferred access report. Write the old wire shape without new admission checks.
	s := durableService(t, t.TempDir(), "https://panel.example")
	path, identity, err := s.spoolLocation()
	if err != nil {
		t.Fatal(err)
	}
	r := reversedAccessReport("old")
	if err := validateAccessReport(r); err == nil {
		t.Fatal("raw inverted intervals must fail validation")
	}
	v := reportSpool{Version: 1, Identity: identity, Batches: []spoolBatch{}, DeferredAccess: []controlplane.AccessReport{r}}
	v.Checksum = spoolChecksum(v)
	v.AccessChecksum = spoolAccessChecksum(v)
	data := spoolTestJSON(t, v)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.loadBillingQueue(); err != nil {
		t.Fatal(err)
	}
	if s.pendingReport != nil || len(s.reportQueue) != 0 || len(s.deferredAccess) != 1 {
		t.Fatal("recovery fabricated a billing batch or lost the deferred report")
	}
	r.Entries[0].FirstSeen, r.Entries[0].LastSeen = 910, 960
	if !reflect.DeepEqual(s.deferredAccess[0], r) {
		t.Fatalf("expected only the observed endpoints to change: %+v", s.deferredAccess)
	}
	s.retryDeferredAccess()
	if len(s.deferredAccess) != 0 || len(s.accessQueue) != 1 || !reflect.DeepEqual(s.accessQueue[0], r) {
		t.Fatal("recovered report was not admitted intact")
	}
	// Lose the accounting checkpoint after an access ACK. The original source
	// must not resurrect the same detail report on a second restart.
	s.sink = &accessFixtureSink{}
	if err := s.sendAccessReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	again := durableService(t, s.cfg.Kernel.ConfigDir, s.cfg.Panel.URL)
	if err := again.loadBillingQueue(); err != nil {
		t.Fatal(err)
	}
	again.retryDeferredAccess()
	if len(again.deferredAccess) != 0 || len(again.accessQueue) != 0 || again.pendingReport != nil {
		t.Fatal("acknowledged access report replayed")
	}
}

func TestAccessClockRollbackMixedBillingRestart(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			dir := t.TempDir()
			newService := func() *Service { return durableAccessVersionService(t, version, dir, "https://panel.example") }
			s := newService()
			staged, deferred, good := reversedAccessReport("staged"), reversedAccessReport("deferred"), segmentTestReport("ok")
			bad := segmentTestReport("bad")
			bad.Entries[0].Upload++ // invalid attribution must not enter the retry queue
			s.deferredAccess = []controlplane.AccessReport{bad, deferred, good}
			payload := &controlplane.ReportPayload{ReportID: staged.BillingReportID, Traffic: staged.Totals, Access: &staged}
			if err := s.persistReportQueue([]*controlplane.ReportPayload{payload}); err != nil {
				t.Fatal(err)
			}
			var attempts int
			offline := errors.New("lost billing ACK")
			sink := &accessFixtureSink{report: func(p controlplane.ReportPayload) error {
				attempts++
				if p.ReportID != payload.ReportID || !reflect.DeepEqual(p.Traffic, payload.Traffic) || p.Access == nil || validateAccessReport(*p.Access) != nil {
					t.Fatalf("damaged billing replay or unrepaired staged detail: %+v", p)
				}
				if attempts == 1 {
					return offline
				}
				return nil
			}}
			first := newService()
			first.sink = sink
			if err := first.sendReport(context.Background()); !errors.Is(err, offline) {
				t.Fatalf("billing retry blocked: %v", err)
			}
			second := newService()
			second.sink = sink
			if err := second.sendReport(context.Background()); err != nil {
				t.Fatal(err)
			}
			if attempts != 2 || second.pendingReport != nil || len(second.deferredAccess) != 0 || len(second.accessQueue) != 3 {
				t.Fatalf("attempts=%d pending=%v deferred=%d queued=%d", attempts, second.pendingReport, len(second.deferredAccess), len(second.accessQueue))
			}
			for i, id := range []string{"deferred", "ok", "staged"} {
				r := second.accessQueue[i]
				if r.ReportID != id || validateAccessReport(r) != nil || r.Totals[1] != [2]int64{10, 20} {
					t.Fatalf("unexpected detail %d: %+v", i, r)
				}
			}
			if second.accessQueue[0].DroppedEntries != 1 || second.accessQueue[0].Coverage != "partial" {
				t.Fatal("isolated detail loss was not reported exactly once")
			}
			third := newService()
			if err := third.loadBillingQueue(); err != nil || third.pendingReport != nil || len(third.deferredAccess) != 0 {
				t.Fatalf("ACK not durable: %v", err)
			}
		})
	}
}

func TestAccessClockRollbackDuringPreparation(t *testing.T) {
	s := reportService(&accessFixtureSink{})
	configureAccessFixture(s, 0)
	now := time.Now().Unix()
	entry := destinationEntry(1, 4, 8)
	entry.FirstSeen, entry.LastSeen, entry.BucketAt = now-1, now-5, (now-5)/300*300
	future := destinationEntry(1, 6, 12)
	future.FirstSeen, future.LastSeen = now+600, now+601
	s.kernel.(*accessTestKernel).snapshot.Entries = []access.Entry{entry, future}
	r := s.prepareAccessReport("bill", map[int][2]int64{1: {10, 20}})
	if r == nil || validateAccessReport(*r) != nil || len(r.Entries) != 2 || r.Coverage != "partial" || r.DroppedEntries != 1 {
		t.Fatalf("bad sample was not isolated: %+v", r)
	}
	if e := r.Entries[0]; e.FirstSeen != now-5 || e.LastSeen != now-1 || e.Upload != 4 || e.Download != 8 {
		t.Fatalf("lost usable evidence: %+v", e)
	}
	if e := r.Entries[1]; e.DomainSource != "unknown" || e.Upload != 6 || e.Download != 12 || len(s.accessPending) != 0 {
		t.Fatalf("bad timestamps polluted attribution: %+v", e)
	}
}

func TestAccessClockRollbackLegacyAccessSpool(t *testing.T) {
	s := durableAccessV2Service(t, t.TempDir(), "https://panel.example")
	path, identity, err := s.accessSpoolLocation()
	if err != nil {
		t.Fatal(err)
	}
	r := reversedAccessReport("legacy")
	writeLegacyAccessFixture(t, path, accessSpool{Version: 1, Identity: identity, Reports: []controlplane.AccessReport{r}})
	if err := s.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	r.Entries[0].FirstSeen, r.Entries[0].LastSeen = 910, 960
	if len(s.accessQueue) != 1 || !reflect.DeepEqual(s.accessQueue[0], r) || s.accessProgress.Version != 2 {
		t.Fatal("legacy migration did not preserve the repaired access payload")
	}
}

func TestAccessClockRollbackPanelTolerance(t *testing.T) {
	r := reversedAccessReport("step")
	r.Entries[0].FirstSeen = r.ObservedAt + 300
	if err := restoreAccessReport(&r); err != nil || r.Entries[0].LastSeen != r.ObservedAt+300 || r.Coverage != "complete" {
		t.Fatalf("valid endpoint at the clock tolerance rejected: %+v, %v", r, err)
	}
	r.Entries[0].LastSeen++
	if err := restoreAccessReport(&r); err != nil {
		t.Fatal(err)
	}
	if e := r.Entries[0]; e.Domain != "" || e.DomainSource != "unknown" || e.LastSeen != r.ObservedAt || e.Upload != 10 || e.Download != 20 || r.Coverage != "partial" || r.DroppedEntries != 1 {
		t.Fatalf("large clock step left invalid attribution: %+v", r)
	}
	if err := restoreAccessReport(&r); err != nil || r.DroppedEntries != 1 {
		t.Fatalf("non-idempotent recovery: %+v, %v", r, err)
	}
}

func TestAccessClockRollbackOnlyAfterIntegrityChecks(t *testing.T) {
	for _, fault := range []string{"access checksum", "negative billing"} {
		t.Run(fault, func(t *testing.T) {
			s := durableService(t, t.TempDir(), "https://panel.example")
			path, identity, _ := s.spoolLocation()
			r := reversedAccessReport("deferred")
			v := reportSpool{Version: 1, Identity: identity, DeferredAccess: []controlplane.AccessReport{r}}
			if fault == "negative billing" {
				v.Batches = []spoolBatch{{ReportID: "billing", Traffic: map[int][2]int64{1: {-1, 2}}}}
			}
			v.Checksum = spoolChecksum(v)
			v.AccessChecksum = spoolAccessChecksum(v)
			if fault == "access checksum" {
				v.DeferredAccess[0].Entries[0].LastSeen--
			}
			data := spoolTestJSON(t, v)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			if err := s.loadBillingQueue(); err == nil || s.spoolLoaded || s.pendingReport != nil || len(s.deferredAccess) != 0 || s.accessDropped != 0 {
				t.Fatal("accepted invalid accounting data or changed state before verification")
			}
			if after, err := os.ReadFile(path); err != nil || string(after) != string(data) {
				t.Fatal("modified the invalid spool")
			}
		})
	}
}

type clockStartupKernel struct {
	bandwidthKernel
	cancel context.CancelFunc
}

func (k *clockStartupKernel) Start(n *model.NodeSpec, users []model.UserSpec, cert kernel.TLSCert) error {
	defer k.cancel() // stop through the normal shutdown and final report path
	return k.bandwidthKernel.Start(n, users, cert)
}

func TestAccessClockRollbackServiceRun(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfg := &config.Config{Kernel: config.KernelConfig{Type: "singbox", ConfigDir: dir}, Cert: config.CertConfig{CertMode: "none", CertDir: dir}}
	cfg.Panel.NodeID = 394
	var sent []controlplane.AccessReport
	sink := &accessFixtureSink{access: func(r controlplane.AccessReport) error { sent = append(sent, r); return nil }}
	cp := bandwidthBootstrap{ControlPlane: sink, snapshot: controlplane.Bootstrap{
		Config: &model.NodeSpec{Protocol: "shadowsocks", ServerPort: 12345}, Users: []model.UserSpec{{ID: 1, UUID: "fixture"}},
	}}
	seed := NewWithControlPlane(cfg, cp)
	seed.deferredAccess = []controlplane.AccessReport{reversedAccessReport("old")}
	if err := seed.persistReportQueue(nil); err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= 2; attempt++ {
		s := NewWithControlPlane(cfg, cp)
		s.sink = sink
		s.accessCanMigrate = func() bool { return false }
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		k := &clockStartupKernel{cancel: cancel}
		s.kernel = k
		err := s.Run(ctx)
		cancel()
		if err != nil || k.startCalls != 1 || k.IsRunning() || len(sent) != 1 || sent[0].ReportID != "old" || validateAccessReport(sent[0]) != nil {
			t.Fatalf("start %d: error=%v starts=%d access=%+v", attempt, err, k.startCalls, sent)
		}
	}
}

func TestInvalidDetailCannotPoisonDeferredQueue(t *testing.T) {
	s := reportService(nil)
	bad := segmentTestReport("bad")
	bad.Entries[0].Upload = -1
	s.deferAccessReport(bad)
	if len(s.deferredAccess) != 0 || s.accessDropped != 1 {
		t.Fatal("permanent validation failure was deferred as a transient write failure")
	}
}
