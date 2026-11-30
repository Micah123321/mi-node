package controlplane

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/panel"
)

func TestMachineResyncFetchesRevokedUsersWithUnchangedETag(t *testing.T) {
	var revoked atomic.Bool
	headers := make(chan string, 2)
	cp := newMachineRevocationControlPlane(t, &revoked, func(w http.ResponseWriter, r *http.Request) bool {
		headers <- r.Header.Get("If-None-Match")
		return false
	})
	poll := func(wantETag string) Snapshot {
		t.Helper()
		snapshot, err := cp.Poll(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		for _, endpoint := range []string{"config", "user"} {
			if got := <-headers; got != wantETag {
				t.Errorf("%s If-None-Match = %q, want %q", endpoint, got, wantETag)
			}
		}
		return snapshot
	}
	if snapshot := poll(""); snapshot.Config == nil || len(snapshot.Users) != 1 {
		t.Fatalf("initial snapshot = %+v", snapshot)
	}
	if snapshot := poll(`"fixture-etag"`); snapshot.Config != nil || snapshot.Users != nil {
		t.Fatalf("unchanged poll = %+v, want nil config and users", snapshot)
	}
	revoked.Store(true)
	if snapshot := poll(`"fixture-etag"`); snapshot.Config != nil || snapshot.Users != nil {
		t.Fatalf("stale ETag poll = %+v, want nil config and users", snapshot)
	}
	cp.RequestResync()
	if snapshot := poll(""); snapshot.Config == nil || snapshot.Users == nil || len(snapshot.Users) != 0 {
		t.Fatalf("authoritative snapshot = %+v, want config and empty non-nil users", snapshot)
	}
	if snapshot := poll(`"fixture-etag"`); snapshot.Config != nil || snapshot.Users != nil {
		t.Fatalf("poll after resync = %+v, want nil config and users", snapshot)
	}
}

func TestMachineResyncDuringPollRemainsPending(t *testing.T) {
	for _, endpoint := range []string{"config", "user"} {
		t.Run(endpoint, func(t *testing.T) {
			var revoked, block atomic.Bool
			started := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			releasePoll := func() { releaseOnce.Do(func() { close(release) }) }
			defer releasePoll()
			cp := newMachineRevocationControlPlane(t, &revoked, func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path == "/api/v2/server/"+endpoint && block.Swap(false) {
					close(started)
					select {
					case <-release:
					case <-r.Context().Done():
					}
				}
				return false
			})
			ctx := context.Background()
			if _, err := cp.Poll(ctx); err != nil {
				t.Fatal(err)
			}
			cp.RequestResync()
			block.Store(true)
			type pollResult struct {
				snapshot Snapshot
				err      error
			}
			result := make(chan pollResult, 1)
			go func() {
				snapshot, err := cp.Poll(ctx)
				result <- pollResult{snapshot: snapshot, err: err}
			}()
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("poll did not reach blocked endpoint")
			}
			cp.RequestResync()
			releasePoll()
			select {
			case got := <-result:
				if got.err != nil || got.snapshot.Config == nil || len(got.snapshot.Users) != 1 {
					t.Fatalf("in-flight poll: snapshot=%+v error=%v", got.snapshot, got.err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("poll did not finish after release")
			}
			revoked.Store(true)
			if snapshot, err := cp.Poll(ctx); err != nil || snapshot.Config == nil || snapshot.Users == nil || len(snapshot.Users) != 0 {
				t.Fatalf("pending resync lost: snapshot=%+v error=%v", snapshot, err)
			}
			if snapshot, err := cp.Poll(ctx); err != nil || snapshot.Config != nil || snapshot.Users != nil {
				t.Fatalf("poll after pending resync: snapshot=%+v error=%v", snapshot, err)
			}
		})
	}
}

func TestMachinePollRetriesSnapshotAfterUserFetchFailure(t *testing.T) {
	var revoked, failUsers atomic.Bool
	cp := newMachineRevocationControlPlane(t, &revoked, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == "/api/v2/server/user" && failUsers.Swap(false) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		}
		return false
	})
	ctx := context.Background()
	if _, err := cp.Poll(ctx); err != nil {
		t.Fatal(err)
	}
	revoked.Store(true)
	cp.RequestResync()
	failUsers.Store(true)
	if _, err := cp.Poll(ctx); err == nil {
		t.Fatal("expected user fetch failure")
	}
	if snapshot, err := cp.Poll(ctx); err != nil || snapshot.Config == nil || snapshot.Users == nil || len(snapshot.Users) != 0 {
		t.Fatalf("retry lost authoritative snapshot: snapshot=%+v error=%v", snapshot, err)
	}
}

func newMachineRevocationControlPlane(t *testing.T, revoked *atomic.Bool, beforeResponse func(http.ResponseWriter, *http.Request) bool) *MachinePanelControlPlane {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/server/config", "/api/v2/server/user":
		default:
			http.NotFound(w, r)
			return
		}
		if beforeResponse(w, r) {
			return
		}
		w.Header().Set("ETag", `"fixture-etag"`)
		if r.Header.Get("If-None-Match") == `"fixture-etag"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v2/server/config":
			_, _ = w.Write([]byte(`{"protocol":"shadowsocks","server_port":8388}`))
		case revoked.Load():
			_, _ = w.Write([]byte(`{"users":[]}`))
		default:
			_, _ = w.Write([]byte(`{"users":[{"id":1,"uuid":"fixture-user"}]}`))
		}
	}))
	t.Cleanup(server.Close)
	client := panel.NewClient(config.PanelConfig{URL: server.URL, Token: "fixture-token", MachineID: 1}).ForNode(1)
	return NewMachinePanelControlPlane(client, config.KernelConfig{Type: "singbox"}, nil, nil)
}
