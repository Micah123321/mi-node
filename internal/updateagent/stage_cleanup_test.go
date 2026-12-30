package updateagent

import (
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func assertRemoved(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s still present or inaccessible: %v", path, err)
	}
}

func TestCleanupOrphanedStages(t *testing.T) {
	dir := t.TempDir()
	keep := []string{".mi-node.stage-current", ".xbctl.stage-current", "mi-node.backup-old", ".mi-node-update-xx.lock", ".mi-node-manual-123", "other.mi-node.stage-old", ".xbctl.stage"}
	for _, name := range keep {
		contractWrite(t, filepath.Join(dir, name), name)
	}
	active := [2]FileState{{Stage: filepath.Join(dir, keep[0])}, {Stage: filepath.Join(dir, keep[1])}}
	folder := filepath.Join(dir, ".xbctl.stage-dir")
	if err := os.Mkdir(folder, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, ".mi-node.stage-link")
	linkErr := os.Symlink(active[0].Stage, link)
	for _, name := range []string{".mi-node.stage-old", ".xbctl.stage-old"} {
		contractWrite(t, filepath.Join(dir, name), name)
	}
	if err := cleanupOrphanedStages(dir, active); err != nil {
		t.Fatal(err)
	}
	for _, name := range keep {
		contractContents(t, filepath.Join(dir, name), name)
	}
	assertRemoved(t, filepath.Join(dir, ".mi-node.stage-old"))
	assertRemoved(t, filepath.Join(dir, ".xbctl.stage-old"))
	if info, err := os.Stat(folder); err != nil || !info.IsDir() {
		t.Fatal("directory removed")
	}
	t.Run("symlink", func(t *testing.T) {
		if linkErr != nil {
			t.Skip(linkErr)
		}
		if _, err := os.Readlink(link); err != nil {
			t.Fatal(err)
		}
	})
}

func TestExecuteStageFailures(t *testing.T) {
	for _, code := range []string{"checksum_mismatch", "size_mismatch", "arch_mismatch", "binary_version_mismatch", "backup_failed", "download_failed", "policy_disabled"} {
		t.Run(code, func(t *testing.T) {
			t.Parallel()
			data := make([]byte, 64)
			copy(data, []byte{127, 'E', 'L', 'F', 2, 1, 1})
			machine := elf.EM_X86_64
			if runtime.GOARCH == "arm64" {
				machine = elf.EM_AARCH64
			}
			binary.LittleEndian.PutUint16(data[16:], uint16(elf.ET_EXEC))
			binary.LittleEndian.PutUint16(data[18:], uint16(machine))
			binary.LittleEndian.PutUint32(data[20:], 1)
			binary.LittleEndian.PutUint16(data[52:], 64)
			if code == "arch_mismatch" {
				data[0] = 0
			}
			var downloads atomic.Int32
			events := make(chan Event, 8)
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "GET" {
					downloads.Add(1)
					_, _ = w.Write(data)
					return
				}
				if strings.HasSuffix(r.URL.Path, "/heartbeat") {
					_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"allow_start": code != "policy_disabled", "lease_expires_at": time.Now().Add(time.Hour)}})
					return
				}
				var ev Event
				if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
					t.Error(err)
				}
				events <- ev
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"accepted_seq": ev.Seq}})
			}))
			defer srv.Close()
			a := contractAgent(t, t.TempDir(), srv)
			a.downloadClient = srv.Client
			a.probe = func(p string) (VersionInfo, error) {
				v := "v1.0.0"
				if strings.Contains(filepath.Base(p), ".stage-") && code != "binary_version_mismatch" {
					v = "v1.1.0"
				}
				return VersionInfo{v, "linux", runtime.GOARCH}, nil
			}
			checks := 0
			a.Engine.space = func(string) (uint64, error) {
				checks++
				if code == "download_failed" {
					return spaceMargin + 128 + 6 - 1, nil
				}
				if code == "backup_failed" && checks == 2 {
					return 0, nil
				}
				return 1 << 30, nil
			}
			release := Release{Version: "v1.1.0", OS: "linux", MinProtocol: 1}
			for i, name := range []string{"mi-node", "xbctl"} {
				contractWrite(t, a.Engine.Paths[i], "old")
				artifact := Artifact{Arch: runtime.GOARCH, Component: name, URL: srv.URL + "/" + name, SHA: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
				if i == 1 {
					switch code {
					case "checksum_mismatch":
						artifact.SHA = strings.Repeat("0", 64)
					case "size_mismatch":
						artifact.Size++
					}
				}
				release.Artifacts = append(release.Artifacts, artifact)
			}
			tx := &Transaction{TaskID: UUID(), ClaimID: UUID(), TargetVersion: release.Version, Claim: Claim{Release: release}}
			if err := a.Execute(context.Background(), tx); err != nil {
				t.Fatal(err)
			}
			var last Event
			for len(events) > 0 {
				last = <-events
			}
			if !tx.Resolved || tx.Started || last.Code == nil || *last.Code != code {
				t.Fatalf("unexpected result %+v", last)
			}
			if code == "download_failed" && downloads.Load() != 0 || code != "download_failed" && downloads.Load() < 2 {
				t.Fatalf("downloads=%d", downloads.Load())
			}
			for _, name := range []string{"mi-node", "xbctl"} {
				assertRemoved(t, filepath.Join(a.Engine.Dir, "."+name+".stage-"+tx.ClaimID))
			}
		})
	}
}

func TestTargetCooldownAcrossInvocations(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "retry.json")
	task, release := UUID(), UUID()
	var polls, claims atomic.Int32
	var newer atomic.Bool
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		version := "v1.1.0"
		if newer.Load() {
			version = "v1.2.0"
		}
		var data any
		switch {
		case strings.HasSuffix(r.URL.Path, "/poll"):
			polls.Add(1)
			data = map[string]any{"candidate": Candidate{TaskID: task, ReleaseID: release, Version: version, Revision: 1}, "global_enabled": true, "policy": map[string]any{"enabled": true, "revision": 1}}
		case strings.HasSuffix(r.URL.Path, "/claim"):
			claims.Add(1)
			data = Claim{TaskID: task, AttemptID: UUID(), LeaseToken: "fixture", Release: Release{ID: release, Version: version}}
		case strings.HasSuffix(r.URL.Path, "/events"):
			var ev Event
			if err := json.NewDecoder(r.Body).Decode(&ev); err != nil {
				t.Error(err)
			}
			if ev.State != "failed" {
				t.Errorf("unexpected state %s", ev.State)
			}
			data = map[string]any{"accepted_seq": ev.Seq}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()
	run := func() retryState {
		a := contractAgent(t, dir, srv)
		if err := a.runLocked(context.Background(), "", "systemd", false, true); err != nil {
			t.Fatal(err)
		}
		var state retryState
		if err := readJSON(path, &state); err != nil {
			t.Fatal(err)
		}
		return state
	}
	for i, delay := range []time.Duration{5 * time.Minute, 15 * time.Minute, 45 * time.Minute, 2 * time.Hour, 24 * time.Hour} {
		start := time.Now()
		state := run()
		if state.Attempts != i+1 || state.RetryAt == nil || state.RetryAt.Before(start.Add(delay)) || state.RetryAt.After(time.Now().Add(delay)) {
			t.Fatalf("wrong cooldown %+v", state)
		}
		again := run()
		if again.Attempts != state.Attempts || claims.Load() != int32(i+1) || polls.Load() != int32(2*(i+1)) {
			t.Fatalf("polls=%d claims=%d retry=%+v", polls.Load(), claims.Load(), again)
		}
		if i < 4 {
			expired := time.Now().Add(-time.Minute)
			state.RetryAt = &expired
			if err := AtomicJSON(path, state); err != nil {
				t.Fatal(err)
			}
		}
	}
	newer.Store(true)
	if state := run(); state.Attempts != 1 || claims.Load() != 6 || state.LastVersion != "v1.2.0" {
		t.Fatalf("new release blocked %+v", state)
	}
}

func TestCooldownAllowsLocalRecovery(t *testing.T) {
	e, tx, _, restarts := contractEngine(t)
	tx.InstallingACK = true
	tx.Phase = "installing"
	if err := e.Save(tx); err != nil {
		t.Fatal(err)
	}
	next := time.Now().Add(24 * time.Hour)
	if err := AtomicJSON(filepath.Join(e.Dir, "retry.json"), retryState{Next: next, RetryAt: &next, LastTask: tx.TaskID, LastVersion: tx.TargetVersion, Attempts: 5}); err != nil {
		t.Fatal(err)
	}
	a := &Agent{Engine: e}
	if err := a.runLocked(context.Background(), "", "systemd", false, true); err != nil {
		t.Fatal(err)
	}
	if *restarts != 1 {
		t.Fatal("recovery blocked")
	}
	for _, f := range tx.Files {
		assertRemoved(t, f.Stage)
	}
	contractOldPair(t, e, tx)
}
