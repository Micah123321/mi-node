package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/panel"
)

func accessVersionService(s *Service, version int) *Service {
	s.accessCanMigrate = func() bool { return version == 2 }
	return s
}

func durableAccessVersionService(t *testing.T, version int, dir, url string) *Service {
	t.Helper()
	return accessVersionService(durableService(t, dir, url), version)
}

func durableAccessV2Service(t *testing.T, dir, url string) *Service {
	t.Helper()
	return durableAccessVersionService(t, 2, dir, url)
}

func segmentTestReport(id string) controlplane.AccessReport {
	return controlplane.AccessReport{Version: 1, ReportID: id, BillingReportID: id, Kernel: "sing-box", ObservedAt: time.Now().Unix(), Coverage: "complete", Totals: map[int][2]int64{1: {10, 20}}, Entries: []access.Entry{destinationEntry(1, 10, 20)}}
}

func TestAccessSegmentsMigrateLegacyAndPersistACK(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{"data":true}`)) }))
	defer server.Close()
	dir := t.TempDir()
	s := durableAccessV2Service(t, dir, server.URL)
	path, identity, err := s.accessSpoolLocation()
	if err != nil {
		t.Fatal(err)
	}
	reports := []controlplane.AccessReport{segmentTestReport("legacy-1"), segmentTestReport("legacy-2")}
	legacy := accessSpool{Version: 1, Identity: identity, Reports: reports, DroppedEntries: 7}
	legacy.Checksum = accessChecksum(legacy)
	data, _ := json.Marshal(legacy)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	// A pre-commit migration fragment must be replaced from the intact v1 source.
	if err := writeAccessSpool(accessBatchPath(path, 0), []byte("interrupted migration")); err != nil {
		t.Fatal(err)
	}
	if err := s.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s.accessQueue, reports) || s.accessDropped != 7 {
		t.Fatal("legacy migration changed payloads")
	}
	segmentPath := accessBatchPath(path, 1)
	before, err := os.Stat(segmentPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.sendAccessReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(segmentPath)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) {
		t.Fatal("ACK rewrote remaining payload")
	}
	progressData, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(progressData) > 1024 || strings.Contains(string(progressData), "legacy-2") {
		t.Fatal("progress contains queued payload")
	}
	// Simulate crash after committing the head but before deleting its segment.
	old, _ := encodeAccessBatch(identity, reports[0])
	if err := writeAccessSpool(accessBatchPath(path, 0), old); err != nil {
		t.Fatal(err)
	}
	// Simulate an append that synced its file but never committed the tail.
	orphan, _ := encodeAccessBatch(identity, segmentTestReport("uncommitted"))
	if err := writeAccessSpool(accessBatchPath(path, 2), orphan); err != nil {
		t.Fatal(err)
	}
	restored := durableAccessV2Service(t, dir, server.URL)
	if err := restored.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(restored.accessQueue, reports[1:]) || restored.accessDropped != 7 {
		t.Fatal("committed head/tail were not recovered")
	}
	for _, sequence := range []uint64{0, 2} {
		if _, err := os.Stat(accessBatchPath(path, sequence)); !os.IsNotExist(err) {
			t.Fatalf("orphan %d: %v", sequence, err)
		}
	}
	if err := restored.flushAccessReports(context.Background()); err != nil {
		t.Fatal(err)
	}
	empty := durableAccessV2Service(t, dir, server.URL)
	if err := empty.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	if len(empty.accessQueue) != 0 || empty.accessDropped != 7 {
		t.Fatal("empty progress did not survive restart")
	}
}

func TestAccessSegmentsPreserveCorruptData(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"progress", "segment", "missing", "duplicate", "identity"} {
		t.Run(target, func(t *testing.T) {
			dir := t.TempDir()
			s := durableAccessV2Service(t, dir, "http://127.0.0.1:1")
			for _, id := range []string{"one", "two"} {
				if err := s.enqueueAccessReport(segmentTestReport(id)); err != nil {
					t.Fatal(err)
				}
			}
			path, identity, _ := s.accessSpoolLocation()
			changed := path
			switch target {
			case "progress":
				if err := os.WriteFile(path, []byte("broken"), 0600); err != nil {
					t.Fatal(err)
				}
			case "segment":
				changed = accessBatchPath(path, 0)
				if err := os.WriteFile(changed, []byte("broken"), 0600); err != nil {
					t.Fatal(err)
				}
			case "missing":
				if err := os.Remove(accessBatchPath(path, 0)); err != nil {
					t.Fatal(err)
				}
			case "duplicate", "identity":
				changed = accessBatchPath(path, 1)
				report := segmentTestReport("one")
				if target == "identity" {
					identity = "wrong"
				}
				data, _ := encodeAccessBatch(identity, report)
				if err := os.WriteFile(changed, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.ReadFile(changed)
			if err != nil {
				t.Fatal(err)
			}
			restored := durableAccessV2Service(t, dir, s.cfg.Panel.URL)
			if err := restored.loadAccessSpoolLocked(); err == nil {
				t.Fatal("corrupt spool accepted")
			}
			if restored.accessSpoolLoaded || len(restored.accessQueue) != 0 {
				t.Fatal("partial recovery exposed")
			}
			after, err := os.ReadFile(changed)
			if err != nil || string(before) != string(after) {
				t.Fatal("corrupt evidence changed")
			}
		})
	}
}

func TestAccessSegmentsFailedACKReplaysAndExpiryCountsOnce(t *testing.T) {
	var received []string
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report controlplane.AccessReport
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Error(err)
			return
		}
		mu.Lock()
		received = append(received, report.ReportID)
		mu.Unlock()
		w.WriteHeader(http.StatusGone)
	}))
	defer server.Close()
	dir := t.TempDir()
	s := durableAccessV2Service(t, dir, server.URL)
	report := segmentTestReport("expired")
	if err := s.enqueueAccessReport(report); err != nil {
		t.Fatal(err)
	}
	path, _, _ := s.accessSpoolLocation()
	backup, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.sendAccessReport(context.Background()); err == nil {
		t.Fatal("expected progress commit failure")
	}
	if len(s.accessQueue) != 1 || s.accessDropped != 0 {
		t.Fatal("failed ACK mutated live state")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, backup, 0600); err != nil {
		t.Fatal(err)
	}
	restored := durableAccessV2Service(t, dir, server.URL)
	if err := restored.sendAccessReport(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(restored.accessQueue) != 0 || restored.accessDropped != 1 || !reflect.DeepEqual(received, []string{"expired", "expired"}) {
		t.Fatalf("replay=%v dropped=%d", received, restored.accessDropped)
	}
}

func TestAccessSegmentsCapacityAndFailedAppend(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := durableAccessV2Service(t, dir, "http://127.0.0.1:1")
	for i := 0; i < 513; i++ {
		if err := s.enqueueAccessReport(segmentTestReport(fmt.Sprintf("batch-%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.accessQueue) != 512 || s.accessQueue[0].ReportID != "batch-001" || s.accessDropped != 1 {
		t.Fatal("batch limit not enforced")
	}
	path, _, _ := s.accessSpoolLocation()
	segment := accessBatchPath(path, s.accessProgress.Tail)
	if err := os.Mkdir(segment, 0700); err != nil {
		t.Fatal(err)
	}
	if err := s.enqueueAccessReport(segmentTestReport("failed")); err == nil {
		t.Fatal("expected segment write failure")
	}
	if len(s.accessQueue) != 512 || s.accessDropped != 1 {
		t.Fatal("failed append evicted committed batch")
	}
	if err := os.Remove(segment); err != nil {
		t.Fatal(err)
	}
	restored := durableAccessV2Service(t, dir, s.cfg.Panel.URL)
	if err := restored.loadAccessSpoolLocked(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(restored.accessQueue, s.accessQueue) || restored.accessDropped != 1 {
		t.Fatal("capacity commit not recovered")
	}
}

func TestAccessSegmentsByteBudget(t *testing.T) {
	t.Parallel()
	s := accessVersionService(reportService(nil), 2)
	entries := make([]access.Entry, maxAccessEntries)
	for i := range entries {
		entries[i] = destinationEntry(1, 1, 1)
		entries[i].Domain = strings.Repeat("a", 250)
	}
	for i := 0; i < 12; i++ {
		report := segmentTestReport(fmt.Sprintf("large-%d", i))
		report.Entries = entries
		report.Totals = map[int][2]int64{1: {maxAccessEntries, maxAccessEntries}}
		if err := s.enqueueAccessReport(report); err != nil {
			t.Fatal(err)
		}
	}
	if s.accessProgress.Bytes > maxAccessSpoolBytes-4096 || len(s.accessQueue) >= 12 || s.accessDropped == 0 {
		t.Fatal("byte budget not enforced")
	}
	oversized := segmentTestReport("oversized")
	oversized.Entries[0].Domain = strings.Repeat("b", maxAccessSpoolBytes)
	previous := s.accessDropped
	if err := s.enqueueAccessReport(oversized); err == nil || s.accessDropped != previous {
		t.Fatal("oversized append changed queue")
	}
}

func TestAccessPublishedProgressNeverReusesSequence(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"before-rename", "dir-open", "dir-sync", "dir-close"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			s := durableAccessV2Service(t, dir, "http://127.0.0.1:1")
			path, _, _ := s.accessSpoolLocation()
			injected := errors.New("injected progress failure")
			s.accessIO = &accessSpoolIO{fault: func(target, at string) error {
				if target == path && at == stage {
					return injected
				}
				return nil
			}}
			first := segmentTestReport("first")
			if err := s.enqueueAccessReport(first); !errors.Is(err, injected) {
				t.Fatalf("append error=%v", err)
			}
			before, err := os.ReadFile(accessBatchPath(path, 0))
			if err != nil {
				t.Fatal(err)
			}
			published := stage != "before-rename"
			if s.accessSpoolUncertain != published || (s.accessProgress.Tail == 1) != published {
				t.Fatal("publication state did not follow rename")
			}
			if err := s.enqueueAccessReport(segmentTestReport("second")); !errors.Is(err, injected) {
				t.Fatalf("retry error=%v", err)
			}
			after, err := os.ReadFile(accessBatchPath(path, 0))
			if err != nil {
				t.Fatal(err)
			}
			if published && string(after) != string(before) {
				t.Fatal("published sequence overwritten while confirmation failed")
			}
			if published {
				if _, err := os.Stat(accessBatchPath(path, 1)); !os.IsNotExist(err) {
					t.Fatal("write admitted before directory confirmation")
				}
			}
			s.accessIO = nil
			if published {
				if err := s.enqueueAccessReport(first); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.enqueueAccessReport(segmentTestReport("second")); err != nil {
				t.Fatal(err)
			}
			restored := durableAccessV2Service(t, dir, s.cfg.Panel.URL)
			if err := restored.loadAccessSpoolLocked(); err != nil {
				t.Fatal(err)
			}
			want := []controlplane.AccessReport{segmentTestReport("second")}
			// Compare IDs; fixture wall-clock fields are intentionally not reconstructed.
			if published {
				want = append([]controlplane.AccessReport{first}, want...)
			}
			if len(restored.accessQueue) != len(want) {
				t.Fatal("recovery lost published queue")
			}
			for i := range want {
				if restored.accessQueue[i].ReportID != want[i].ReportID {
					t.Fatal("recovery changed sequence ownership")
				}
			}
		})
	}
}

func TestAccessPublishedACKAlignsBeforeRetry(t *testing.T) {
	t.Parallel()
	for _, version := range []int{1, 2} {
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			for _, stage := range []string{"dir-open", "dir-sync", "dir-close"} {
				t.Run(stage, func(t *testing.T) {
					dir := t.TempDir()
					s := durableAccessVersionService(t, version, dir, "http://127.0.0.1:1")
					s.sink = &accessFixtureSink{access: func(controlplane.AccessReport) error { return panel.ErrAccessReportExpired }}
					report := segmentTestReport("expired")
					report.DroppedEntries = 7
					if err := s.enqueueAccessReport(report); err != nil {
						t.Fatal(err)
					}
					path, _, _ := s.accessSpoolLocation()
					injected := errors.New("injected ACK confirmation failure")
					s.accessIO = &accessSpoolIO{fault: func(target, at string) error {
						if target == path && at == stage {
							return injected
						}
						return nil
					}}
					if err := s.sendAccessReport(context.Background()); !errors.Is(err, injected) {
						t.Fatalf("ACK=%v", err)
					}
					if len(s.accessQueue) != 0 || s.accessDropped != 8 || !s.accessSpoolUncertain {
						t.Fatal("published ACK was treated as uncommitted")
					}
					if err := s.enqueueAccessReport(segmentTestReport("fresh")); !errors.Is(err, injected) {
						t.Fatal("unconfirmed ACK admitted a write")
					}
					s.accessIO = nil
					if err := s.enqueueAccessReport(segmentTestReport("fresh")); err != nil {
						t.Fatal(err)
					}
					if s.accessDropped != 0 || s.accessQueue[0].DroppedEntries != 8 {
						t.Fatal("ACK loss counted twice")
					}
					restored := durableAccessVersionService(t, version, dir, s.cfg.Panel.URL)
					if err := restored.loadAccessSpoolLocked(); err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(restored.accessQueue, s.accessQueue) || restored.accessDropped != 0 {
						t.Fatal("ACK recovery diverged")
					}
				})
			}
		})
	}
}

func TestAccessMigrationPublishedFailureKeepsNewProgress(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"dir-open", "dir-sync", "dir-close"} {
		t.Run(stage, func(t *testing.T) {
			s := durableAccessV2Service(t, t.TempDir(), "http://127.0.0.1:1")
			path, identity, _ := s.accessSpoolLocation()
			report := segmentTestReport("legacy")
			writeLegacyAccessFixture(t, path, accessSpool{Version: 1, Identity: identity, Reports: []controlplane.AccessReport{report}, DroppedEntries: 7})
			injected := errors.New("injected migration confirmation failure")
			s.accessIO = &accessSpoolIO{fault: func(target, at string) error {
				if target == path && at == stage {
					return injected
				}
				return nil
			}}
			if err := s.loadAccessSpoolLocked(); !errors.Is(err, injected) {
				t.Fatalf("migration=%v", err)
			}
			if !s.accessSpoolLoaded || !s.accessSpoolUncertain || s.accessProgress.Tail != 1 {
				t.Fatal("lost published migration")
			}
			if err := s.enqueueAccessReport(segmentTestReport("blocked")); !errors.Is(err, injected) {
				t.Fatal("migration admitted write before confirmation")
			}
			s.accessIO = nil
			if err := s.enqueueAccessReport(segmentTestReport("new")); err != nil {
				t.Fatal(err)
			}
			if len(s.accessQueue) != 2 || s.accessQueue[0].ReportID != "legacy" || s.accessQueue[1].DroppedEntries != 7 {
				t.Fatal("migration retry changed queue or duplicated losses")
			}
		})
	}
}

func writeLegacyAccessFixture(t *testing.T, path string, value accessSpool) {
	t.Helper()
	value.Checksum = accessChecksum(value)
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) > maxAccessSpoolBytes {
		t.Fatal("fixture exceeds legacy limit")
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestAccessLossHistorySurvivesAllEvictionPaths(t *testing.T) {
	t.Parallel()
	t.Run("capacity", func(t *testing.T) {
		s := accessVersionService(reportService(nil), 2)
		for i := 0; i < 513; i++ {
			report := segmentTestReport(fmt.Sprint(i))
			if i == 0 {
				report.DroppedEntries = 7
			}
			if err := s.enqueueAccessReport(report); err != nil {
				t.Fatal(err)
			}
		}
		if s.accessDropped != 8 {
			t.Fatalf("capacity dropped=%d", s.accessDropped)
		}
	})
	t.Run("migration", func(t *testing.T) {
		s := durableAccessV2Service(t, t.TempDir(), "http://127.0.0.1:1")
		path, identity, _ := s.accessSpoolLocation()
		report := segmentTestReport("legacy-large")
		report.DroppedEntries = 7
		report.Entries[0].Domain = strings.Repeat("a", maxAccessSpoolBytes-2048)
		s.deferredAccess = []controlplane.AccessReport{report}
		if err := s.persistBillingQueue(nil); err != nil {
			t.Fatal(err)
		}
		writeLegacyAccessFixture(t, path, accessSpool{Version: 1, Identity: identity, Reports: []controlplane.AccessReport{report}, DroppedEntries: 2})
		if err := s.loadAccessSpoolLocked(); err != nil {
			t.Fatal(err)
		}
		if len(s.accessQueue) != 0 || s.accessDropped != 10 {
			t.Fatalf("migration dropped=%d", s.accessDropped)
		}
		if err := s.enqueueAccessReport(report); err != nil || len(s.accessQueue) != 0 || s.accessDropped != 10 {
			t.Fatal("migration resurrected replayable evicted source")
		}
	})
	t.Run("deferred", func(t *testing.T) {
		s := accessVersionService(reportService(nil), 2)
		for i := 0; i < 129; i++ {
			report := segmentTestReport(fmt.Sprint(i))
			if i == 0 {
				report.DroppedEntries = 7
			}
			s.deferAccessReport(report)
		}
		if s.accessDropped != 8 {
			t.Fatalf("deferred dropped=%d", s.accessDropped)
		}
	})
}

func TestAccessRecoveryCleanupFailureDoesNotHideVerifiedQueue(t *testing.T) {
	s := durableAccessV2Service(t, t.TempDir(), "http://127.0.0.1:1")
	if err := s.enqueueAccessReport(segmentTestReport("live")); err != nil {
		t.Fatal(err)
	}
	path, _, _ := s.accessSpoolLocation()
	orphan := accessBatchPath(path, s.accessProgress.Tail)
	ownTemp := filepath.Join(path+".d", ".access-interrupted.tmp")
	sharedTemp := filepath.Join(filepath.Dir(path), ".access-other.tmp")
	foreign := filepath.Join(filepath.Dir(path), "access-foreign.json.d", ".access-other.tmp")
	unknown := filepath.Join(path+".d", "notes.txt")
	for _, file := range []string{orphan, ownTemp, sharedTemp, foreign, unknown} {
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	restored := durableAccessV2Service(t, s.cfg.Kernel.ConfigDir, s.cfg.Panel.URL)
	var attempted []string
	restored.accessIO = &accessSpoolIO{remove: func(file string) error {
		attempted = append(attempted, file)
		return errors.New("injected cleanup failure")
	}}
	if err := restored.loadAccessSpoolLocked(); err != nil {
		t.Fatalf("cleanup hid verified queue: %v", err)
	}
	if len(restored.accessQueue) != 1 || restored.accessQueue[0].ReportID != "live" || len(attempted) != 2 {
		t.Fatal("recovery did not limit garbage cleanup")
	}
	restored.accessIO = nil
	restored.cleanupAccessSegments(path, restored.accessProgress)
	for _, file := range []string{orphan, ownTemp} {
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Fatalf("garbage retained: %s", file)
		}
	}
	for _, file := range []string{sharedTemp, foreign, unknown, accessBatchPath(path, 0)} {
		if _, err := os.Stat(file); err != nil {
			t.Fatalf("unrelated/live file changed: %s: %v", file, err)
		}
	}
}
