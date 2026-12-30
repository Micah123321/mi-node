package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/panel"
)

type accessUpgradeFixture struct {
	gate        accessUpgradeGate
	installed   accessUpgradeInstalled
	transaction accessUpgradeTransaction
	reads       map[string]int
	readFailure string
	readErr     error
	badJSON     string
	changed     string
	failReread  string
	digest      string
	digestErr   error
	syncErr     error
	syncs       int
}

func newAccessUpgradeFixture(t *testing.T) *accessUpgradeFixture {
	t.Helper()
	files := []accessUpgradeFile{
		{Path: "/usr/local/bin/mi-node", Stage: "/stage/mi-node", Backup: "/backup/mi-node", OldSHA: strings.Repeat("1", 64), NewSHA: strings.Repeat("2", 64)},
		{Path: "/usr/local/bin/xbctl", Stage: "/stage/xbctl", Backup: "/backup/xbctl", OldSHA: strings.Repeat("3", 64), NewSHA: strings.Repeat("4", 64)},
	}
	f := &accessUpgradeFixture{
		installed:   accessUpgradeInstalled{Version: "v2.0.0", Files: append([]accessUpgradeFile(nil), files...)},
		transaction: accessUpgradeTransaction{TargetVersion: "v2.0.0", Files: append([]accessUpgradeFile(nil), files...), Started: true, Resolved: true, Phase: "succeeded"},
		reads:       make(map[string]int), digest: files[0].NewSHA,
	}
	f.gate = accessUpgradeGate{
		dir: t.TempDir(),
		readFile: func(path string) ([]byte, error) {
			name := filepath.Base(path)
			f.reads[name]++
			if name == f.readFailure || (name == f.failReread && f.reads[name] > 1) {
				return nil, f.readErr
			}
			if name == f.badJSON {
				return []byte("{broken"), nil
			}
			var value any = f.installed
			if name == "transaction.json" {
				value = f.transaction
			}
			data, err := json.Marshal(value)
			if name == f.changed && f.reads[name] > 1 {
				data = append(data, ' ')
			}
			return data, err
		},
		exeDigest: func() (string, error) { return f.digest, f.digestErr },
		syncDir: func(path string) error {
			if path != f.gate.dir {
				t.Errorf("sync path=%q", path)
			}
			f.syncs++
			return f.syncErr
		},
	}
	return f
}

func TestAccessUpgradeGateRequiresDurableOldAgentCommit(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		change func(*accessUpgradeFixture)
	}{
		{"missing-installed", func(f *accessUpgradeFixture) { f.readFailure, f.readErr = "installed.json", os.ErrNotExist }},
		{"missing-transaction", func(f *accessUpgradeFixture) { f.readFailure, f.readErr = "transaction.json", os.ErrNotExist }},
		{"permission", func(f *accessUpgradeFixture) { f.readFailure, f.readErr = "installed.json", os.ErrPermission }},
		{"bad-installed", func(f *accessUpgradeFixture) { f.badJSON = "installed.json" }},
		{"bad-transaction", func(f *accessUpgradeFixture) { f.badJSON = "transaction.json" }},
		{"not-started", func(f *accessUpgradeFixture) { f.transaction.Started = false }},
		{"unresolved", func(f *accessUpgradeFixture) { f.transaction.Resolved = false }},
		{"health-pending", func(f *accessUpgradeFixture) { f.transaction.Phase = "verifying" }},
		{"rolled-back", func(f *accessUpgradeFixture) { f.transaction.Phase = "rolled_back" }},
		{"rollback-failed", func(f *accessUpgradeFixture) { f.transaction.Phase = "rollback_failed" }},
		{"empty-version", func(f *accessUpgradeFixture) { f.installed.Version, f.transaction.TargetVersion = "", "" }},
		{"different-target", func(f *accessUpgradeFixture) { f.transaction.TargetVersion = "v1.0.0" }},
		{"different-stage", func(f *accessUpgradeFixture) { f.transaction.Files[0].Stage += "-other" }},
		{"different-backup", func(f *accessUpgradeFixture) { f.transaction.Files[1].Backup += "-other" }},
		{"different-old-sha", func(f *accessUpgradeFixture) { f.transaction.Files[0].OldSHA = strings.Repeat("f", 64) }},
		{"different-new-sha", func(f *accessUpgradeFixture) { f.transaction.Files[1].NewSHA = strings.Repeat("f", 64) }},
		{"extra-file", func(f *accessUpgradeFixture) {
			f.transaction.Files = append(f.transaction.Files, f.transaction.Files[0])
		}},
		{"missing-file", func(f *accessUpgradeFixture) { f.installed.Files = f.installed.Files[:1] }},
		{"wrong-node-path", func(f *accessUpgradeFixture) {
			f.installed.Files[0].Path, f.transaction.Files[0].Path = "/other/mi-node", "/other/mi-node"
		}},
		{"wrong-cli-path", func(f *accessUpgradeFixture) {
			f.installed.Files[1].Path, f.transaction.Files[1].Path = "/other/xbctl", "/other/xbctl"
		}},
		{"empty-backup", func(f *accessUpgradeFixture) { f.installed.Files[0].Backup, f.transaction.Files[0].Backup = "", "" }},
		{"bad-sha", func(f *accessUpgradeFixture) {
			f.installed.Files[0].NewSHA, f.transaction.Files[0].NewSHA, f.digest = "bad", "bad", "bad"
		}},
		{"executing-old-inode", func(f *accessUpgradeFixture) { f.digest = f.installed.Files[0].OldSHA }},
		{"proc-error", func(f *accessUpgradeFixture) { f.digestErr = os.ErrPermission }},
		{"sync-error", func(f *accessUpgradeFixture) { f.syncErr = os.ErrPermission }},
		{"installed-changed", func(f *accessUpgradeFixture) { f.changed = "installed.json" }},
		{"transaction-changed", func(f *accessUpgradeFixture) { f.changed = "transaction.json" }},
		{"installed-reread-error", func(f *accessUpgradeFixture) { f.failReread, f.readErr = "installed.json", os.ErrPermission }},
		{"transaction-reread-error", func(f *accessUpgradeFixture) { f.failReread, f.readErr = "transaction.json", os.ErrPermission }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newAccessUpgradeFixture(t)
			tc.change(f)
			if f.gate.committed() {
				t.Fatal("incomplete/changed transaction permitted v2")
			}
			for _, legacy := range []bool{false, true} {
				f.reads = make(map[string]int)
				s := durableAccessVersionService(t, 1, t.TempDir(), "http://127.0.0.1:1")
				s.accessCanMigrate = f.gate.committed
				path, identity, _ := s.accessSpoolLocation()
				if legacy {
					writeLegacyAccessFixture(t, path, accessSpool{Version: 1, Identity: identity, Reports: []controlplane.AccessReport{segmentTestReport("legacy")}, DroppedEntries: 7})
				}
				if err := s.enqueueAccessReport(segmentTestReport("candidate")); err != nil {
					t.Fatalf("gate failure blocked v1 writes: %v", err)
				}
				value := readLegacyAccessFixture(t, path, identity)
				if s.accessProgress.Version != 1 || value.Reports[len(value.Reports)-1].ReportID != "candidate" {
					t.Fatal("candidate did not persist through v1")
				}
			}
		})
	}
	f := newAccessUpgradeFixture(t)
	if !f.gate.committed() || f.syncs != 1 || f.reads["installed.json"] != 2 || f.reads["transaction.json"] != 2 {
		t.Fatal("matching succeeded transaction did not sync and reread both records")
	}
}

func TestAccessExecutableDigestSharedAcrossServices(t *testing.T) {
	var opens atomic.Int32
	digest := accessExecutableDigest(func() (io.ReadCloser, error) {
		opens.Add(1)
		return io.NopCloser(strings.NewReader("executing inode")), nil
	})
	want := fmt.Sprintf("%x", sha256.Sum256([]byte("executing inode")))
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		f := newAccessUpgradeFixture(t)
		f.installed.Files[0].NewSHA, f.transaction.Files[0].NewSHA = want, want
		f.gate.exeDigest = digest
		s := &Service{accessCanMigrate: f.gate.committed}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !s.accessUpgradeCommitted() {
				t.Error("shared executable digest did not match")
			}
		}()
	}
	wg.Wait()
	if opens.Load() != 1 {
		t.Fatalf("hashed executable %d times", opens.Load())
	}
}

// Deliberately reproduce the old decoder independently of the new checksum helper.
func readLegacyAccessFixture(t *testing.T, path, identity string) accessSpool {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var old struct {
		Version        int                         `json:"version"`
		Identity       string                      `json:"identity"`
		Reports        []controlplane.AccessReport `json:"reports"`
		DroppedEntries int64                       `json:"dropped_entries"`
		Checksum       string                      `json:"checksum"`
	}
	if err := json.Unmarshal(data, &old); err != nil {
		t.Fatal(err)
	}
	checksum := old.Checksum
	old.Checksum = ""
	encoded, err := json.Marshal(old)
	if err != nil || old.Version != 1 || old.Identity != identity || checksum != fmt.Sprintf("%x", sha256.Sum256(encoded)) || len(data) > maxAccessSpoolBytes || len(old.Reports) > 512 {
		t.Fatal("old decoder rejected candidate spool")
	}
	value, err := decodeAccessSpool(data, identity)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

func TestAccessCandidateV1CommitsACKExpiryAndEviction(t *testing.T) {
	t.Parallel()
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprint(expired), func(t *testing.T) {
			dir := t.TempDir()
			s := durableAccessVersionService(t, 1, dir, "http://127.0.0.1:1")
			s.sink = &accessFixtureSink{access: func(controlplane.AccessReport) error {
				if expired {
					return panel.ErrAccessReportExpired
				}
				return nil
			}}
			path, identity, _ := s.accessSpoolLocation()
			reports := make([]controlplane.AccessReport, 512)
			for i := range reports {
				reports[i] = segmentTestReport(fmt.Sprintf("batch-%d", i))
			}
			reports[0].DroppedEntries = 7
			writeLegacyAccessFixture(t, path, accessSpool{Version: 1, Identity: identity, Reports: reports})
			if err := s.enqueueAccessReport(segmentTestReport("append")); err != nil {
				t.Fatal(err)
			}
			value := readLegacyAccessFixture(t, path, identity)
			if len(value.Reports) != 512 || value.Reports[0].ReportID != "batch-1" || value.DroppedEntries != 8 {
				t.Fatal("v1 eviction was not authoritative")
			}
			if err := s.sendAccessReport(context.Background()); err != nil {
				t.Fatal(err)
			}
			value = readLegacyAccessFixture(t, path, identity)
			wantLoss := int64(8)
			if expired {
				wantLoss++
			}
			if len(value.Reports) != 511 || value.Reports[0].ReportID != "batch-2" || value.DroppedEntries != wantLoss {
				t.Fatal("v1 ACK/expiry not committed")
			}
			restored := durableAccessVersionService(t, 1, dir, s.cfg.Panel.URL)
			if err := restored.enqueueAccessReport(segmentTestReport("after-restart")); err != nil {
				t.Fatal(err)
			}
			value = readLegacyAccessFixture(t, path, identity)
			last := value.Reports[len(value.Reports)-1]
			if value.DroppedEntries != 0 || last.DroppedEntries != wantLoss || last.ReportID != "after-restart" {
				t.Fatal("v1 loss transfer/recovery changed ID or count")
			}
		})
	}
}

func TestAccessCandidateV1ReceiptExtensionIntegrity(t *testing.T) {
	s := durableAccessVersionService(t, 1, t.TempDir(), "http://127.0.0.1:1")
	s.sink = &accessFixtureSink{}
	report := segmentTestReport("replay-source")
	s.deferredAccess = []controlplane.AccessReport{report}
	if err := s.persistBillingQueue(nil); err != nil {
		t.Fatal(err)
	}
	s.retryDeferredAccess()
	if err := s.sendAccessReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	path, identity, _ := s.accessSpoolLocation()
	value := readLegacyAccessFixture(t, path, identity)
	if len(value.Reports) != 0 || !reflect.DeepEqual(value.Receipts, []string{report.ReportID}) || value.ReceiptsChecksum == "" {
		t.Fatal("v1 receipt missing")
	}
	for _, mutation := range []string{"missing-checksum", "changed-id", "copied-checksum"} {
		t.Run(mutation, func(t *testing.T) {
			changed := value
			changed.Receipts = append([]string(nil), value.Receipts...)
			switch mutation {
			case "missing-checksum":
				changed.ReceiptsChecksum = ""
			case "changed-id":
				changed.Receipts[0] = "other"
			case "copied-checksum":
				changed.DroppedEntries++
				changed.Checksum = accessChecksum(changed)
			}
			data, _ := json.Marshal(changed)
			if _, err := decodeAccessSpool(data, identity); err == nil {
				t.Fatal("altered receipt accepted")
			}
		})
	}
	// The billing spool still contains the source; a new process must not revive it.
	restored := durableAccessVersionService(t, 1, s.cfg.Kernel.ConfigDir, s.cfg.Panel.URL)
	if err := restored.loadBillingQueue(); err != nil {
		t.Fatal(err)
	}
	restored.retryDeferredAccess()
	if len(restored.accessQueue) != 0 || len(restored.deferredAccess) != 0 {
		t.Fatal("v1 receipt resurrected on billing replay")
	}
}

func TestAccessCandidateRechecksCommitThenMigratesOnce(t *testing.T) {
	f := newAccessUpgradeFixture(t)
	f.transaction.Resolved, f.transaction.Phase = false, "verifying"
	s := durableAccessVersionService(t, 1, t.TempDir(), "http://127.0.0.1:1")
	s.accessCanMigrate = f.gate.committed
	first := segmentTestReport("during-health")
	if err := s.enqueueAccessReport(first); err != nil {
		t.Fatal(err)
	}
	path, identity, _ := s.accessSpoolLocation()
	readLegacyAccessFixture(t, path, identity)
	f.transaction.Resolved, f.transaction.Phase = true, "succeeded"
	if err := s.enqueueAccessReport(segmentTestReport("after-commit")); err != nil {
		t.Fatal(err)
	}
	if s.accessProgress.Version != 2 || len(s.accessQueue) != 2 || !reflect.DeepEqual(s.accessQueue[0], first) {
		t.Fatal("delayed commit did not migrate the live v1 state")
	}
	s.accessCanMigrate = func() bool { t.Error("v2 rechecked migration gate"); return false }
	if err := s.enqueueAccessReport(segmentTestReport("v2")); err != nil {
		t.Fatal(err)
	}
	restored := durableAccessVersionService(t, 1, s.cfg.Kernel.ConfigDir, s.cfg.Panel.URL)
	restored.accessCanMigrate = func() bool { t.Error("existing v2 checked migration gate"); return false }
	if err := restored.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	if restored.accessProgress.Version != 2 || !reflect.DeepEqual(restored.accessQueue, s.accessQueue) {
		t.Fatal("existing v2 did not recover without records")
	}
}

func TestAccessCandidateV1PublishedWritesConfirmBeforeMigration(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"before-rename", "dir-open", "dir-sync", "dir-close"} {
		t.Run(stage, func(t *testing.T) {
			s := durableAccessVersionService(t, 1, t.TempDir(), "http://127.0.0.1:1")
			path, identity, _ := s.accessSpoolLocation()
			injected := errors.New("v1 publication failure")
			s.accessIO = &accessSpoolIO{fault: func(target, at string) error {
				if target == path && at == stage {
					return injected
				}
				return nil
			}}
			first := segmentTestReport("candidate")
			if err := s.enqueueAccessReport(first); !errors.Is(err, injected) {
				t.Fatalf("append=%v", err)
			}
			published := stage != "before-rename"
			if s.accessSpoolUncertain != published || (len(s.accessQueue) == 1) != published {
				t.Fatal("v1 publication state diverged")
			}
			if published {
				readLegacyAccessFixture(t, path, identity)
				s.accessCanMigrate = func() bool { t.Error("migrated before v1 durability confirmation"); return true }
				if err := s.enqueueAccessReport(segmentTestReport("blocked")); !errors.Is(err, injected) {
					t.Fatal("unconfirmed v1 admitted append")
				}
			}
			s.accessIO = nil
			s.accessCanMigrate = func() bool { return true }
			if err := s.enqueueAccessReport(first); err != nil {
				t.Fatal(err)
			}
			if len(s.accessQueue) != 1 || s.accessQueue[0].ReportID != first.ReportID || s.accessProgress.Version != 2 {
				t.Fatal("v1 retry duplicated or lost the published report")
			}
		})
	}
}

func TestAccessNonLinuxKeepsCandidateV1(t *testing.T) {
	if runtime.GOOS == "linux" {
		t.Skip("non-Linux platform contract")
	}
	if accessPlatformUpgradeCommitted() {
		t.Fatal("non-Linux default permitted migration")
	}
	s := durableService(t, t.TempDir(), "http://127.0.0.1:1")
	s.accessCanMigrate = nil
	if err := s.enqueueAccessReport(segmentTestReport("non-linux")); err != nil {
		t.Fatal(err)
	}
	path, identity, _ := s.accessSpoolLocation()
	readLegacyAccessFixture(t, path, identity)
}

func TestAccessCandidatePreservesLegacyByteCapacity(t *testing.T) {
	t.Parallel()
	s := durableAccessVersionService(t, 1, t.TempDir(), "http://127.0.0.1:1")
	s.sink = &accessFixtureSink{}
	path, identity, _ := s.accessSpoolLocation()
	report := segmentTestReport("legacy-at-capacity")
	report.Entries[0].Domain = strings.Repeat("a", maxAccessSpoolBytes-2048)
	writeLegacyAccessFixture(t, path, accessSpool{Version: 1, Identity: identity, Reports: []controlplane.AccessReport{report}, DroppedEntries: 7})
	if err := s.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	if len(s.accessQueue) != 1 || s.accessQueue[0].ReportID != report.ReportID || s.accessDropped != 7 {
		t.Fatal("candidate applied v2 byte limits to a valid v1 queue")
	}
	if err := s.sendAccessReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	value := readLegacyAccessFixture(t, path, identity)
	if len(value.Reports) != 0 || value.DroppedEntries != 7 {
		t.Fatal("large legacy ACK did not publish v1")
	}
}

func TestAccessCandidateInterruptedMigrationKeepsCurrentV1(t *testing.T) {
	t.Parallel()
	s := durableAccessVersionService(t, 1, t.TempDir(), "http://127.0.0.1:1")
	s.sink = &accessFixtureSink{}
	for _, id := range []string{"acked-in-v1", "still-pending"} {
		if err := s.enqueueAccessReport(segmentTestReport(id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.sendAccessReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	path, identity, _ := s.accessSpoolLocation()
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s.accessCanMigrate = func() bool { return true }
	injected := errors.New("migration interrupted before publication")
	s.accessIO = &accessSpoolIO{fault: func(target, stage string) error {
		if target == path && stage == "before-rename" {
			return injected
		}
		return nil
	}}
	if err := s.enqueueAccessReport(segmentTestReport("later")); !errors.Is(err, injected) {
		t.Fatalf("migration=%v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || string(before) != string(after) || s.accessProgress.Version != 1 {
		t.Fatal("interrupted migration replaced authoritative v1")
	}
	restored := durableAccessVersionService(t, 1, s.cfg.Kernel.ConfigDir, s.cfg.Panel.URL)
	if err := restored.enqueueAccessReport(segmentTestReport("after-restart")); err != nil {
		t.Fatal(err)
	}
	value := readLegacyAccessFixture(t, path, identity)
	if len(value.Reports) != 2 || value.Reports[0].ReportID != "still-pending" {
		t.Fatal("recovery resurrected an ACKed report from migration fragments")
	}
	// Use the restored instance as the sole writer after the simulated crash.
	restored.accessCanMigrate = func() bool { return true }
	if err := restored.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	if restored.accessProgress.Version != 2 || !reflect.DeepEqual(restored.accessQueue, value.Reports) {
		t.Fatal("retry migrated a stale v1 snapshot")
	}
}

func TestAccessCandidateWaitsForInflightACKBeforeMigration(t *testing.T) {
	s := durableAccessVersionService(t, 1, t.TempDir(), "http://127.0.0.1:1")
	entered, release := make(chan struct{}), make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	s.sink = &accessFixtureSink{access: func(controlplane.AccessReport) error { close(entered); <-release; return nil }}
	for _, id := range []string{"in-flight", "tail"} {
		if err := s.enqueueAccessReport(segmentTestReport(id)); err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() { done <- s.sendAccessReport(context.Background()) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("send did not start")
	}
	s.accessMu.Lock()
	s.accessCanMigrate = func() bool { return true }
	s.accessMu.Unlock()
	if err := s.enqueueAccessReport(segmentTestReport("during-send")); err != nil {
		t.Fatal(err)
	}
	path, identity, _ := s.accessSpoolLocation()
	if value := readLegacyAccessFixture(t, path, identity); len(value.Reports) != 3 || value.Reports[0].ReportID != "in-flight" {
		t.Fatal("in-flight head migrated or disappeared")
	}
	close(release)
	released = true
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("send did not finish")
	}
	if err := s.enqueueAccessReport(segmentTestReport("after-ack")); err != nil {
		t.Fatal(err)
	}
	if s.accessProgress.Version != 2 || len(s.accessQueue) != 3 || s.accessQueue[0].ReportID != "tail" {
		t.Fatal("migration did not preserve the committed v1 ACK")
	}
}
