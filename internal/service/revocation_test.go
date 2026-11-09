package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/model"
)

func revocationPull(t *testing.T, s *Service) pullResult {
	t.Helper()
	select {
	case r := <-s.pullResults:
		return r
	case <-time.After(3 * time.Second):
		t.Fatal("poll did not complete")
		return pullResult{}
	}
}

func TestRevocationPeriodicAuthorityClearsETagWhileWSConnected(t *testing.T) {
	svc, k, _ := quotaReloadService(t)
	svc.wsClient = connectedQuotaPush{}
	var mu sync.Mutex
	missed := false
	usersRequests := 0
	conditional := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/server/UniProxy/config" {
			w.Write([]byte(`{"protocol":"hysteria","version":2,"server_port":42618,"server_name":"node.example.invalid"}`))
			return
		}
		if r.URL.Path == "/api/v1/server/UniProxy/user" {
			usersRequests++
			if missed && r.Header.Get("If-None-Match") != "" {
				conditional = true
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"same-users-etag"`)
			if missed {
				w.Write([]byte(`{"users":[]}`))
			} else {
				w.Write([]byte(`{"users":[{"id":1,"uuid":"old"}]}`))
			}
			return
		}
		// V2 existence checks are optional for this fixture.
		w.Write([]byte(`{}`))
	}))
	defer server.Close()
	cp := controlplane.NewPanelControlPlane(config.PanelConfig{URL: server.URL, Token: "fixture", NodeID: 1, NodeType: "hysteria"}, config.WSConfig{}, config.KernelConfig{Type: "singbox"})
	svc.source = cp
	svc.pullResults = make(chan pullResult, 1)
	ctx := context.Background()
	svc.pullViaAPIAsync(ctx)
	first := revocationPull(t, svc)
	svc.applyPullResult(ctx, first)
	mu.Lock()
	missed = true
	mu.Unlock()
	svc.reconcileUsers(ctx)
	result := revocationPull(t, svc)
	if result.users == nil || len(result.users) != 0 {
		t.Fatalf("authoritative users missing: %+v", result)
	}
	svc.applyPullResult(ctx, result)
	mu.Lock()
	defer mu.Unlock()
	if conditional || usersRequests != 2 {
		t.Fatalf("forced snapshot reused ETag: conditional=%v requests=%d", conditional, usersRequests)
	}
	if len(svc.lastUsers) != 0 || k.updateCalls == 0 || svc.wsResyncPending.Load() {
		t.Fatal("missed WS revocation was not reconciled")
	}
	if authoritativeUserInterval != 5*time.Minute {
		t.Fatal("authority interval changed")
	}
}

func TestRevocationSameValueWSEventInvalidatesInFlightSnapshot(t *testing.T) {
	for _, eventType := range []controlplane.EventType{controlplane.EventSyncUsers, controlplane.EventSyncUserDelta, controlplane.EventSyncConfig} {
		t.Run(string(eventType), func(t *testing.T) {
			svc, _, _ := quotaReloadService(t)
			source := &delayedQuotaSource{snapshot: controlplane.Snapshot{Users: []model.UserSpec{}}, started: make(chan struct{}), release: make(chan struct{})}
			svc.source = source
			svc.pullResults = make(chan pullResult, 1)
			svc.pullViaAPIAsync(context.Background())
			<-source.started
			event := controlplane.Event{Type: eventType, Users: svc.lastUsers, Config: svc.lastConfig, DeltaAction: "add", DeltaUsers: svc.lastUsers}
			svc.handleWSEvent(context.Background(), event)
			close(source.release)
			svc.applyPullResult(context.Background(), revocationPull(t, svc))
			if len(svc.lastUsers) == 0 || !svc.wsResyncPending.Load() || source.resyncRequests == 0 {
				t.Fatal("same-value push allowed an older snapshot to revoke users")
			}
		})
	}
}

func TestRevocationPeriodicRequestSurvivesQueuedPoll(t *testing.T) {
	svc, _, _ := quotaReloadService(t)
	source := &reconnectQuotaSource{snapshot: controlplane.Snapshot{Users: svc.lastUsers}}
	svc.source = source
	svc.pullResults = make(chan pullResult, 1)
	svc.pullViaAPIAsync(context.Background())
	queued := revocationPull(t, svc)
	source.snapshot = controlplane.Snapshot{Users: []model.UserSpec{}}
	svc.reconcileUsers(context.Background())
	svc.applyPullResult(context.Background(), queued)
	if !svc.wsResyncPending.Load() {
		t.Fatal("queued poll consumed newer periodic request")
	}
	svc.pullViaAPIAsync(context.Background())
	svc.applyPullResult(context.Background(), revocationPull(t, svc))
	if svc.wsResyncPending.Load() || len(svc.lastUsers) != 0 {
		t.Fatal("fresh authority did not apply missed revocation")
	}
}

type revocationPartialKernel struct {
	quotaReloadKernel
	actual  []model.UserSpec
	fails   int
	updates int
}

func (k *revocationPartialKernel) UpdateUsers(users []model.UserSpec) (int, int, error) {
	k.updates++
	k.actual = append([]model.UserSpec(nil), users...)
	if k.fails > 0 {
		k.fails--
		return 0, 0, errors.New("partial auth-store failure")
	}
	return len(users), 0, nil
}
func (k *revocationPartialKernel) AddUsers(users []model.UserSpec) (int, error) {
	k.actual = append(k.actual, users...)
	return 0, errors.New("partial add failure")
}

func TestRevocationServiceRollbackRestoresKernelAndRetriesSameUsers(t *testing.T) {
	svc, old, _ := quotaReloadService(t)
	k := &revocationPartialKernel{quotaReloadKernel: *old, actual: append([]model.UserSpec(nil), svc.lastUsers...), fails: 1}
	svc.kernel = k
	source := &reconnectQuotaSource{}
	svc.source = source
	previous := append([]model.UserSpec(nil), svc.lastUsers...)
	svc.applyUserDelta(context.Background(), "add", []model.UserSpec{{ID: 2, UUID: "new"}})
	if k.updates != 2 || len(k.actual) != len(previous) || k.actual[0].ID != previous[0].ID || !svc.userApplyPending {
		t.Fatalf("kernel restore not applied: updates=%d actual=%v pending=%v", k.updates, k.actual, svc.userApplyPending)
	}
	svc.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: previous})
	if svc.userApplyPending || k.updates != 3 || source.resyncRequests == 0 {
		t.Fatal("same user snapshot did not recover pending kernel state")
	}
}

type revocationDeniedKernel struct {
	quotaReloadKernel
	actual []model.UserSpec
	seen   [][]model.UserSpec
	fail   bool
	stops  int
}

func (k *revocationDeniedKernel) UpdateUsers(users []model.UserSpec) (int, int, error) {
	k.updateCalls++
	k.seen = append(k.seen, append([]model.UserSpec(nil), users...))
	if k.fail {
		return 0, 0, errors.New("auth-store update failed")
	}
	k.actual = append([]model.UserSpec(nil), users...)
	return len(users), 0, nil
}

func (k *revocationDeniedKernel) RemoveUsers(users []model.UserSpec) (int, error) {
	k.removeCalls++
	if k.fail {
		return 0, errors.New("auth-store removal failed")
	}
	k.actual = subtractUsers(k.actual, users)
	return len(users), nil
}

func (k *revocationDeniedKernel) Start(_ *model.NodeSpec, users []model.UserSpec, _ kernel.TLSCert) error {
	k.startCalls++
	k.seen = append(k.seen, append([]model.UserSpec(nil), users...))
	if k.fail {
		return errors.New("kernel restart failed")
	}
	k.actual = append([]model.UserSpec(nil), users...)
	k.running = true
	return nil
}

func (k *revocationDeniedKernel) Stop() {
	k.stops++
	k.running = false
	k.actual = nil
}

func TestRevocationFailureNeverRestoresRevokedIdentity(t *testing.T) {
	for _, change := range []string{"delta", "snapshot", "rotate"} {
		t.Run(change, func(t *testing.T) {
			svc, old, _ := quotaReloadService(t)
			previous := []model.UserSpec{{ID: 1, UUID: "revoked"}, {ID: 2, UUID: "kept"}}
			svc.updateUserState(previous)
			k := &revocationDeniedKernel{quotaReloadKernel: *old, actual: previous, fail: true}
			svc.kernel = k
			source := &reconnectQuotaSource{}
			svc.source = source
			next := append([]model.UserSpec(nil), previous[1:]...)
			switch change {
			case "delta":
				svc.applyUserDelta(context.Background(), "remove", previous[:1])
			case "snapshot":
				svc.applyUserUpdate(context.Background(), next, computeUserHash(next))
			case "rotate":
				next = append(next, model.UserSpec{ID: 1, UUID: "replacement"})
				svc.applyUserDelta(context.Background(), "add", next[1:])
			}
			if k.IsRunning() || k.stops == 0 || !svc.userApplyPending || !svc.wsResyncPending.Load() {
				t.Fatal("failed revocation kept an old admission path running")
			}
			if computeUserHash(svc.lastUsers) != computeUserHash(next) {
				t.Fatalf("desired revocation was rolled back: %v", svc.lastUsers)
			}
			for _, attempted := range k.seen {
				for _, user := range attempted {
					if user.ID == 1 && user.UUID == "revoked" {
						t.Fatal("recovery attempted to authorize the revoked credential")
					}
				}
			}
			k.fail = false
			svc.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: next})
			if svc.userApplyPending || !k.IsRunning() || computeUserHash(k.actual) != computeUserHash(next) || source.resyncRequests == 0 {
				t.Fatalf("authority recovery failed: actual=%v pending=%v", k.actual, svc.userApplyPending)
			}
		})
	}
}

func TestRevocationEmptyAuthorityCompletesStoppedRecovery(t *testing.T) {
	svc, old, _ := quotaReloadService(t)
	previous := []model.UserSpec{{ID: 1, UUID: "revoked"}}
	svc.updateUserState(previous)
	k := &revocationDeniedKernel{quotaReloadKernel: *old, actual: previous, fail: true}
	svc.kernel = k
	svc.source = &reconnectQuotaSource{}
	svc.applyUserDelta(context.Background(), "remove", previous)
	if k.IsRunning() || !svc.userApplyPending {
		t.Fatal("failed removal was not blocked")
	}
	k.fail = false
	svc.handleWSEvent(context.Background(), controlplane.Event{Type: controlplane.EventSyncUsers, Users: []model.UserSpec{}})
	if svc.userApplyPending || k.IsRunning() || len(svc.lastUsers) != 0 || k.startCalls != 0 {
		t.Fatal("empty authority restarted revoked users or left recovery pending")
	}
}

type revocationConfigKernel struct {
	protocolReloadKernel
	actual         []model.UserSpec
	failUserUpdate bool
	failStart      bool
}

func (k *revocationConfigKernel) UpdateUsers(users []model.UserSpec) (int, int, error) {
	k.updateCalls++
	if k.failUserUpdate {
		return 0, 0, errors.New("auth store unavailable")
	}
	k.actual = append([]model.UserSpec(nil), users...)
	return len(users), 0, nil
}

func (k *revocationConfigKernel) Start(nc *model.NodeSpec, users []model.UserSpec, _ kernel.TLSCert) error {
	k.startCalls++
	if k.failStart {
		return errors.New("new listener unavailable")
	}
	k.actual = append([]model.UserSpec(nil), users...)
	k.applied = nc
	k.running = true
	return nil
}

func TestRevocationPrecedesConfigurationRollback(t *testing.T) {
	for _, delivery := range []string{"new-config", "pending-config"} {
		for _, change := range []string{"remove", "rotate"} {
			t.Run(delivery+"/"+change, func(t *testing.T) {
				svc, _ := bandwidthService(t)
				old := &model.NodeSpec{Protocol: "anytls", ServerPort: 12345, ServerName: "node.example.invalid"}
				if err := svc.ensureTLSCertificate(context.Background(), old); err != nil {
					t.Fatal(err)
				}
				k := &revocationConfigKernel{protocolReloadKernel: protocolReloadKernel{reloadErr: errors.New("new port busy")}}
				k.running, k.applied = true, old
				previous := []model.UserSpec{{ID: 1, UUID: "revoked"}, {ID: 2, UUID: "kept"}}
				k.actual = append([]model.UserSpec(nil), previous...)
				svc.kernel, svc.lastConfig, svc.appliedState.Config = k, old, old
				svc.updateUserState(previous)
				svc.appliedState.Users = append([]model.UserSpec(nil), previous...)
				svc.lastConfigHash = computeConfigHash(old)
				next := append([]model.UserSpec(nil), previous[1:]...)
				if change == "rotate" {
					next = append(next, model.UserSpec{ID: 1, UUID: "replacement"})
				}
				result := pullResult{users: next, userHash: computeUserHash(next)}
				if delivery == "new-config" {
					result.config = &model.NodeSpec{Protocol: "mieru", ServerPort: 12345, Transport: "TCP"}
					result.configHash = computeConfigHash(result.config)
				} else {
					svc.configApplyPending = true
				}
				svc.applyPullResult(context.Background(), result)
				if k.updateCalls != 1 || k.reloadCalls != 1 || !k.running || !svc.configApplyPending {
					t.Fatalf("unexpected rollback state: updates=%d reloads=%d running=%v pending=%v", k.updateCalls, k.reloadCalls, k.running, svc.configApplyPending)
				}
				if computeUserHash(k.actual) != computeUserHash(next) || computeUserHash(svc.appliedState.Users) != computeUserHash(next) {
					t.Fatalf("configuration rollback restored revoked identity: %v", k.actual)
				}
				k.reloadErr = nil
				svc.applyPullResult(context.Background(), pullResult{})
				if svc.configApplyPending || svc.userApplyPending || !k.running {
					t.Fatal("configuration did not recover with the revoked user set")
				}
			})
		}
	}
}

func TestRevocationConfigAndAuthFailuresStopOldRuntime(t *testing.T) {
	svc, _ := bandwidthService(t)
	old := &model.NodeSpec{Protocol: "anytls", ServerPort: 12345, ServerName: "node.example.invalid"}
	if err := svc.ensureTLSCertificate(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	k := &revocationConfigKernel{failUserUpdate: true, failStart: true}
	k.running = true
	previous := []model.UserSpec{{ID: 1, UUID: "revoked"}, {ID: 2, UUID: "kept"}}
	k.actual = previous
	svc.kernel, svc.lastConfig, svc.appliedState.Config = k, old, old
	svc.updateUserState(previous)
	svc.appliedState.Users = previous
	svc.lastConfigHash = computeConfigHash(old)
	next := &model.NodeSpec{Protocol: "mieru", ServerPort: 12345, Transport: "TCP"}
	desired := previous[1:]
	svc.applyPullResult(context.Background(), pullResult{config: next, configHash: computeConfigHash(next), users: desired, userHash: computeUserHash(desired)})
	if k.IsRunning() || !svc.userApplyPending || !svc.configApplyPending || computeUserHash(svc.lastUsers) != computeUserHash(desired) {
		t.Fatal("combined failure retained an old authorized runtime")
	}
	k.failStart = false
	svc.applyPullResult(context.Background(), pullResult{})
	if !k.IsRunning() || svc.userApplyPending || svc.configApplyPending || computeUserHash(k.actual) != computeUserHash(desired) {
		t.Fatal("combined failure did not recover with the desired user set")
	}
}

func TestRevocationEmptyAuthorityClearsConfigurationRetry(t *testing.T) {
	svc, k, _ := quotaReloadService(t)
	svc.configApplyPending, svc.userApplyPending = true, true
	svc.applyPullResult(context.Background(), pullResult{users: []model.UserSpec{}, userHash: computeUserHash(nil)})
	if k.IsRunning() || svc.configApplyPending || svc.userApplyPending || len(svc.lastUsers) != 0 {
		t.Fatal("empty snapshot left a configuration or user retry pending")
	}
	svc.applyPullResult(context.Background(), pullResult{})
	if k.startCalls != 0 || k.reloadCalls != 0 || svc.configApplyPending || svc.userApplyPending {
		t.Fatal("empty state kept retrying an unused configuration")
	}
}
