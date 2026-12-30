package trafficlimit

import (
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newAccountingTestManager(t *testing.T) (*Manager, Config) {
	t.Helper()
	now := time.Date(2026, 4, 28, 12, 0, 0, 0, time.UTC)
	return New(filepath.Join(t.TempDir(), "quota.json"), func() time.Time { return now }), Config{
		Enabled: true, Limit: 100, ResetDay: 1, ResetTime: "00:00", Timezone: "UTC",
		LastResetAt: now.Add(-time.Hour).Unix(), NextResetAt: now.Add(time.Hour).Unix(),
	}
}

func configureAccountingTest(t *testing.T, manager *Manager, cfg Config, wantAction Action, wantUsed int64) {
	t.Helper()
	if action, err := manager.Configure(cfg); err != nil || action != wantAction {
		t.Fatalf("Configure(): action=%v error=%v, want action=%v", action, err, wantAction)
	}
	if got := manager.Snapshot().Used; got != wantUsed {
		t.Fatalf("Configure(): used=%d, want %d", got, wantUsed)
	}
}

func TestAccountingTrafficModes(t *testing.T) {
	for _, tc := range []struct {
		name, mode, wantMode       string
		upload, download, wantUsed int64
		wantAction                 Action
	}{
		{name: "default", wantMode: "proxy", upload: 20, download: 30, wantUsed: 50},
		{name: "proxy", mode: "proxy", wantMode: "proxy", upload: 20, download: 30, wantUsed: 50},
		{name: "unknown", mode: "future-mode", wantMode: "proxy", upload: 20, download: 30, wantUsed: 50},
		{name: "negative-upload", wantMode: "proxy", upload: -100, download: 30, wantUsed: 30},
		{name: "negative-download", wantMode: "proxy", upload: 20, download: -100, wantUsed: 20},
		{name: "both-negative", mode: "bidirectional", wantMode: "bidirectional", upload: math.MinInt64, download: math.MinInt64},
		{name: "bidirectional-below-limit", mode: "bidirectional", wantMode: "bidirectional", upload: 20, download: 29, wantUsed: 98},
		{name: "bidirectional-limit", mode: "bidirectional", wantMode: "bidirectional", upload: 20, download: 30, wantUsed: 100, wantAction: ActionSuspend},
		{name: "bidirectional-negative-upload", mode: "bidirectional", wantMode: "bidirectional", upload: -100, download: 30, wantUsed: 60},
		{name: "bidirectional-negative-download", mode: "bidirectional", wantMode: "bidirectional", upload: 20, download: -100, wantUsed: 40},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.AccountingMode = tc.mode
			configureAccountingTest(t, manager, cfg, ActionNone, 0)
			if action, err := manager.AddTraffic(tc.upload, tc.download); err != nil || action != tc.wantAction {
				t.Fatalf("AddTraffic(): action=%v error=%v, want action=%v", action, err, tc.wantAction)
			}
			snapshot := manager.Snapshot()
			if snapshot.Used != tc.wantUsed || snapshot.AccountingMode != tc.wantMode {
				t.Fatalf("Snapshot()=%+v, want used=%d mode=%s", snapshot, tc.wantUsed, tc.wantMode)
			}
			if manager.CanRun() != (tc.wantAction != ActionSuspend) {
				t.Fatalf("CanRun()=%v, action=%v", manager.CanRun(), tc.wantAction)
			}
		})
	}
}

func TestAccountingPanelBaselineIsAlreadyConverted(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 41
	for range 3 {
		configureAccountingTest(t, manager, cfg, ActionNone, 41)
	}
	if action, err := manager.AddTraffic(4, 1); err != nil || action != ActionNone {
		t.Fatalf("AddTraffic(): action=%v error=%v", action, err)
	}
	configureAccountingTest(t, manager, cfg, ActionNone, 51)
	cfg.CurrentUsed = 61
	configureAccountingTest(t, manager, cfg, ActionNone, 61)
	cfg.CurrentUsed = 10
	configureAccountingTest(t, manager, cfg, ActionNone, 61)
}

func TestAccountingModeChangesKeepLatestLocalUsage(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.Limit, cfg.AccountingMode, cfg.CurrentUsed = 110, "proxy", 40
	configureAccountingTest(t, manager, cfg, ActionNone, 40)
	if _, err := manager.AddTraffic(5, 5); err != nil {
		t.Fatal(err)
	}
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 80
	configureAccountingTest(t, manager, cfg, ActionNone, 100)
	if action, err := manager.AddTraffic(7, 3); err != nil || action != ActionSuspend {
		t.Fatalf("AddTraffic(): action=%v error=%v, want suspend", action, err)
	}
	configureAccountingTest(t, manager, cfg, ActionNone, 120)
	cfg.CurrentUsed = 130
	configureAccountingTest(t, manager, cfg, ActionNone, 130)
	cfg.AccountingMode, cfg.CurrentUsed = "proxy", 40
	configureAccountingTest(t, manager, cfg, ActionResume, 65)
	if _, err := manager.AddTraffic(4, 1); err != nil {
		t.Fatal(err)
	}
	configureAccountingTest(t, manager, cfg, ActionNone, 70)
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 80
	configureAccountingTest(t, manager, cfg, ActionSuspend, 140)
}

func TestAccountingNewResetUsesPanelBaseline(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.AccountingMode, cfg.CurrentUsed = "proxy", 100
	configureAccountingTest(t, manager, cfg, ActionSuspend, 100)
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 41
	cfg.LastResetAt++
	configureAccountingTest(t, manager, cfg, ActionResume, 41)
	configureAccountingTest(t, manager, cfg, ActionNone, 41)
}

func TestAccountingStateRestarts(t *testing.T) {
	for _, tc := range []struct {
		name, storedMode, configMode, wantMode string
		wantUsed                               int64
	}{
		{name: "legacy-default", wantMode: "proxy", wantUsed: 75},
		{name: "legacy-to-bidirectional", configMode: "bidirectional", wantMode: "bidirectional", wantUsed: 150},
		{name: "proxy-to-bidirectional", storedMode: "proxy", configMode: "bidirectional", wantMode: "bidirectional", wantUsed: 150},
		{name: "bidirectional-no-double-count", storedMode: "bidirectional", configMode: "bidirectional", wantMode: "bidirectional", wantUsed: 75},
		{name: "bidirectional-to-default", storedMode: "bidirectional", wantMode: "proxy", wantUsed: 37},
		{name: "unknown-state", storedMode: "future-mode", configMode: "bidirectional", wantMode: "bidirectional", wantUsed: 150},
		{name: "unknown-config", storedMode: "bidirectional", configMode: "future-mode", wantMode: "proxy", wantUsed: 37},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.Limit, cfg.CurrentUsed, cfg.AccountingMode = 1000, 10, tc.configMode
			state := map[string]any{"used": int64(75), "last_reset_at": cfg.LastResetAt, "next_reset_at": cfg.NextResetAt}
			if tc.storedMode != "" {
				state["accounting_mode"] = tc.storedMode
			}
			data, err := json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(manager.path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, tc.wantUsed)
			data, err = os.ReadFile(manager.path)
			if err != nil {
				t.Fatal(err)
			}
			var persisted struct {
				AccountingMode string `json:"accounting_mode"`
			}
			if err := json.Unmarshal(data, &persisted); err != nil || persisted.AccountingMode != tc.wantMode {
				t.Fatalf("persisted accounting mode=%q error=%v, want %q", persisted.AccountingMode, err, tc.wantMode)
			}
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, tc.wantUsed)
			if _, err := manager.AddTraffic(2, 3); err != nil {
				t.Fatal(err)
			}
			wantUsed := tc.wantUsed + 5
			if tc.wantMode == "bidirectional" {
				wantUsed = tc.wantUsed + 10
			}
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, wantUsed)
			snapshotData, err := json.Marshal(manager.Snapshot())
			if err != nil {
				t.Fatal(err)
			}
			var snapshot struct {
				AccountingMode string `json:"accounting_mode"`
			}
			if err := json.Unmarshal(snapshotData, &snapshot); err != nil || snapshot.AccountingMode != tc.wantMode {
				t.Fatalf("snapshot accounting mode=%q error=%v, want %q", snapshot.AccountingMode, err, tc.wantMode)
			}
		})
	}
}

func TestAccountingSaturatesTraffic(t *testing.T) {
	for _, tc := range []struct {
		name, mode                string
		initial, upload, download int64
	}{
		{name: "direction-sum", mode: "proxy", upload: math.MaxInt64, download: math.MaxInt64},
		{name: "bidirectional-sum", mode: "bidirectional", upload: math.MaxInt64, download: math.MaxInt64},
		{name: "doubling", mode: "bidirectional", upload: math.MaxInt64/2 + 1},
		{name: "proxy-accumulation", mode: "proxy", initial: math.MaxInt64 - 3, upload: 1, download: 3},
		{name: "bidirectional-accumulation", mode: "bidirectional", initial: math.MaxInt64 - 3, upload: 1, download: 1},
		{name: "negative-clamp", mode: "bidirectional", upload: math.MinInt64, download: math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.Limit, cfg.CurrentUsed, cfg.AccountingMode = math.MaxInt64, tc.initial, tc.mode
			configureAccountingTest(t, manager, cfg, ActionNone, tc.initial)
			if action, err := manager.AddTraffic(tc.upload, tc.download); err != nil || action != ActionSuspend {
				t.Fatalf("AddTraffic(): action=%v error=%v, want suspend", action, err)
			}
			if got := manager.Snapshot().Used; got != math.MaxInt64 {
				t.Fatalf("used=%d, want MaxInt64", got)
			}
			if action, err := manager.AddTraffic(1, 1); err != nil || action != ActionNone {
				t.Fatalf("AddTraffic() after saturation: action=%v error=%v", action, err)
			}
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, math.MaxInt64)
		})
	}
}

func TestAccountingDueResetKeepsCurrentSample(t *testing.T) {
	for _, tc := range []struct {
		name, mode                 string
		upload, download, wantUsed int64
		wantAction                 Action
	}{
		{name: "proxy", mode: "proxy", upload: 3, download: 7, wantUsed: 10, wantAction: ActionResume},
		{name: "bidirectional", mode: "bidirectional", upload: 3, download: 7, wantUsed: 20, wantAction: ActionResume},
		{name: "empty-sample", mode: "bidirectional", wantAction: ActionResume},
		{name: "new-cycle-exhausted", mode: "bidirectional", upload: 50, wantUsed: 100, wantAction: ActionSuspend},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.AccountingMode, cfg.CurrentUsed = tc.mode, 100
			configureAccountingTest(t, manager, cfg, ActionSuspend, 100)
			manager.now = func() time.Time { return time.Unix(cfg.NextResetAt+1, 0) }
			action, err := manager.AddTraffic(tc.upload, tc.download)
			if err != nil || action != tc.wantAction || manager.Snapshot().Used != tc.wantUsed {
				t.Fatalf("AddTraffic after reset: action=%v error=%v snapshot=%+v", action, err, manager.Snapshot())
			}
			restarted := New(manager.path, manager.now)
			if restarted.Snapshot().Used != tc.wantUsed {
				t.Fatalf("reset sample was not persisted: %+v", restarted.Snapshot())
			}
		})
	}
}

func TestAccountingSaturatesModeConversion(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.Limit, cfg.CurrentUsed = math.MaxInt64, math.MaxInt64/2+1
	configureAccountingTest(t, manager, cfg, ActionNone, cfg.CurrentUsed)
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 0
	configureAccountingTest(t, manager, cfg, ActionSuspend, math.MaxInt64)
	configureAccountingTest(t, manager, cfg, ActionNone, math.MaxInt64)
	cfg.AccountingMode = "proxy"
	configureAccountingTest(t, manager, cfg, ActionResume, math.MaxInt64/2)
	cfg.LastResetAt++
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 7
	configureAccountingTest(t, manager, cfg, ActionNone, 7)
}

// State from v20261109.1.1: unknown JSON fields are discarded on save.
type v20261109AccountingState struct {
	Used        int64  `json:"used"`
	Suspended   bool   `json:"suspended"`
	LastResetAt int64  `json:"last_reset_at"`
	NextResetAt int64  `json:"next_reset_at"`
	SuspendedAt int64  `json:"suspended_at"`
	Timezone    string `json:"timezone"`
}

func writeAccountingFixture(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func rewriteAccountingStateAsV20261109(t *testing.T, path string, mutate func(*v20261109AccountingState)) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var state v20261109AccountingState
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(&state)
	}
	writeAccountingFixture(t, path, state)
}

func requireAccountingLegacyReconciliation(t *testing.T, manager *Manager, cfg Config) {
	t.Helper()
	beforeState, err := os.ReadFile(manager.path)
	if err != nil {
		t.Fatal(err)
	}
	beforeCheckpoint, err := os.ReadFile(manager.path + ".accounting")
	if err != nil {
		t.Fatal(err)
	}
	before := manager.state
	for range 2 {
		if action, err := manager.Configure(cfg); err == nil || !strings.Contains(err.Error(), "reconcile") || action != ActionNone {
			t.Fatalf("ambiguous legacy usage: action=%v error=%v", action, err)
		}
		if manager.CanRun() || manager.Snapshot().AccountingMode != "" || manager.state != before {
			t.Fatal("unresolved legacy state was relabeled or changed")
		}
		if _, err := manager.AddTraffic(0, 0); err == nil {
			t.Fatal("empty traffic hid reconciliation error")
		}
		if _, err := manager.CheckReset(); err == nil {
			t.Fatal("reset check hid reconciliation error")
		}
	}
	afterState, err := os.ReadFile(manager.path)
	if err != nil || string(afterState) != string(beforeState) {
		t.Fatalf("legacy state changed: %v", err)
	}
	afterCheckpoint, err := os.ReadFile(manager.path + ".accounting")
	if err != nil || string(afterCheckpoint) != string(beforeCheckpoint) {
		t.Fatalf("checkpoint changed: %v", err)
	}
}

func TestAccountingLegacyRewritePreservesChargedBaseline(t *testing.T) {
	for _, tc := range []struct {
		name, mode  string
		legacyDelta int64
	}{
		{"bidirectional", "bidirectional", 0},
		{"bidirectional-with-legacy-traffic", "bidirectional", 5},
		{"proxy-with-legacy-traffic", "proxy", 5},
		{"legacy-exhausted-limit", "bidirectional", 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.AccountingMode, cfg.CurrentUsed, cfg.Limit = tc.mode, 200, 300
			configureAccountingTest(t, manager, cfg, ActionNone, 200)
			for round := range 3 {
				rewriteAccountingStateAsV20261109(t, manager.path, func(state *v20261109AccountingState) {
					state.Used = maxInt64(state.Used, cfg.CurrentUsed)
					if round == 0 {
						state.Used += tc.legacyDelta
					}
					state.Suspended = state.Used >= cfg.Limit
					if state.Suspended && state.SuspendedAt == 0 {
						state.SuspendedAt = manager.now().Unix()
					}
				})
				manager = New(manager.path, manager.now)
				// Even a matching mode or number does not prove the legacy units.
				requireAccountingLegacyReconciliation(t, manager, cfg)
				if manager.Snapshot().Used != 200+tc.legacyDelta {
					t.Fatal("legacy baseline changed before reconciliation")
				}
			}
			cfg.CurrentUsed = 200 + tc.legacyDelta
			if tc.mode == "bidirectional" {
				cfg.CurrentUsed *= 2
			}
			wasSuspended := manager.state.Suspended
			configureAccountingTest(t, manager, cfg, actionForTransition(wasSuspended, cfg.CurrentUsed >= cfg.Limit), cfg.CurrentUsed)
			if _, err := manager.AddTraffic(5, 0); err != nil {
				t.Fatal(err)
			}
			wantUsed := cfg.CurrentUsed + 5
			if tc.mode == "bidirectional" {
				wantUsed += 5
			}
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, wantUsed)
		})
	}
}

func TestAccountingLegacyRewriteAfterModeChanges(t *testing.T) {
	for _, mode := range []string{"bidirectional", "proxy"} {
		t.Run(mode, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.CurrentUsed, cfg.Limit = 100, 1000
			configureAccountingTest(t, manager, cfg, ActionNone, 100)
			cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 200
			configureAccountingTest(t, manager, cfg, ActionNone, 200)
			if mode == "proxy" {
				cfg.AccountingMode, cfg.CurrentUsed = "proxy", 100
				configureAccountingTest(t, manager, cfg, ActionNone, 100)
			}
			rewriteAccountingStateAsV20261109(t, manager.path, nil)
			manager = New(manager.path, manager.now)
			if mode == "bidirectional" {
				requireAccountingLegacyReconciliation(t, manager, cfg)
				cfg.CurrentUsed = 400
			}
			configureAccountingTest(t, manager, cfg, ActionNone, cfg.CurrentUsed)
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, cfg.CurrentUsed)
		})
	}
}

func TestAccountingLegacyRewriteAcrossReset(t *testing.T) {
	for _, source := range []string{"current-reset", "legacy-reset", "legacy-reset-panel-baseline"} {
		t.Run(source, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.AccountingMode, cfg.CurrentUsed, cfg.Limit = "bidirectional", 200, 1000
			configureAccountingTest(t, manager, cfg, ActionNone, 200)
			boundary := cfg.NextResetAt
			manager.now = func() time.Time { return time.Unix(boundary+1, 0) }
			wantUsed := int64(14)
			if source != "current-reset" {
				wantUsed = 7
				if source == "legacy-reset-panel-baseline" {
					wantUsed = 200
				}
				rewriteAccountingStateAsV20261109(t, manager.path, func(state *v20261109AccountingState) {
					state.Used, state.LastResetAt = wantUsed, boundary
					state.NextResetAt = nextResetAfter(manager.now(), cfg).Unix()
					state.Suspended, state.SuspendedAt = false, 0
				})
			} else {
				if _, err := manager.CheckReset(); err != nil {
					t.Fatal(err)
				}
				if _, err := manager.AddTraffic(3, 4); err != nil {
					t.Fatal(err)
				}
				rewriteAccountingStateAsV20261109(t, manager.path, nil)
			}
			manager = New(manager.path, manager.now)
			// An old-cycle report cannot settle unknown units in the newer cycle.
			requireAccountingLegacyReconciliation(t, manager, cfg)
			if manager.Snapshot().LastResetAt != boundary || manager.Snapshot().Used != wantUsed {
				t.Fatal("new-cycle legacy usage changed")
			}
			cfg.LastResetAt, cfg.CurrentUsed = boundary, wantUsed*2
			cfg.NextResetAt = manager.Snapshot().NextResetAt
			configureAccountingTest(t, manager, cfg, ActionNone, cfg.CurrentUsed)
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, cfg.CurrentUsed)
			if _, err := manager.AddTraffic(1, 0); err != nil {
				t.Fatal(err)
			}
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, cfg.CurrentUsed+2)
		})
	}
}

func TestAccountingCheckpointRecoversInterruptedSave(t *testing.T) {
	for _, stage := range []string{"before-state", "after-state", "first-legacy-migration", "missing-state", "torn-state", "committed-torn-state", "reset-before-state", "first-legacy-reset"} {
		t.Run(stage, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.CurrentUsed, cfg.Limit = 100, 300
			configureAccountingTest(t, manager, cfg, ActionNone, 100)
			previous := manager.state
			target := previous
			target.AccountingMode, target.Used = "bidirectional", 200
			checkpoint := accountingCheckpoint{Version: 1, Pending: true, State: target, Previous: &previous}
			switch stage {
			case "after-state":
				writeAccountingFixture(t, manager.path, target)
			case "first-legacy-migration":
				rewriteAccountingStateAsV20261109(t, manager.path, nil)
				previous.AccountingMode = ""
			case "missing-state":
				if err := os.Remove(manager.path); err != nil {
					t.Fatal(err)
				}
			case "torn-state", "committed-torn-state":
				if err := os.WriteFile(manager.path, []byte("{\"used\":"), 0o600); err != nil {
					t.Fatal(err)
				}
				checkpoint.Pending = stage != "committed-torn-state"
			case "reset-before-state", "first-legacy-reset":
				if stage == "first-legacy-reset" {
					rewriteAccountingStateAsV20261109(t, manager.path, nil)
					previous.AccountingMode = ""
				}
				target.Used, target.LastResetAt = 0, cfg.NextResetAt
				manager.now = func() time.Time { return time.Unix(target.LastResetAt+1, 0) }
				target.NextResetAt = nextResetAfter(manager.now(), cfg).Unix()
				checkpoint.State = target
			}
			writeAccountingFixture(t, manager.path+".accounting", checkpoint)
			manager = New(manager.path, manager.now)
			if manager.Snapshot().Used != target.Used {
				t.Fatalf("durable transaction was not recovered: %+v", manager.Snapshot())
			}
			cfg.AccountingMode = "bidirectional"
			configureAccountingTest(t, manager, cfg, ActionNone, target.Used)
			data, err := os.ReadFile(manager.path + ".accounting")
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(data, &checkpoint); err != nil || checkpoint.Pending {
				t.Fatalf("recovery did not commit: pending=%v error=%v", checkpoint.Pending, err)
			}
			manager = New(manager.path, manager.now)
			configureAccountingTest(t, manager, cfg, ActionNone, target.Used)
		})
	}
}

func TestAccountingRecoverLegacyStateWithoutCheckpoint(t *testing.T) {
	for _, tc := range []struct{ name, data, reason string }{
		{"empty", "", "empty"},
		{"whitespace", " \r\n\t", "empty"},
		{"truncated", `{"used":99,"suspended":`, "corrupt"},
		{"invalid-field", `{"used":99,"suspended":"yes"}`, "corrupt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, cfg := newAccountingTestManager(t)
			if err := os.WriteFile(m.path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			m = New(m.path, m.now)
			if !m.CanRun() || !m.dirty || m.state != (State{}) {
				t.Fatalf("expected empty runnable state awaiting panel config: %+v, error=%v", m.state, m.loadErr)
			}
			if warning := m.TakeRecoveryWarning(); warning == nil || !strings.Contains(warning.Error(), tc.reason) || m.TakeRecoveryWarning() != nil {
				t.Fatalf("expected one %s warning, got %v", tc.reason, warning)
			}
			if _, err := m.CheckReset(); err != nil {
				t.Fatal(err)
			}
			if _, err := m.AddTraffic(0, 0); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Stat(m.path + ".accounting"); !os.IsNotExist(err) {
				t.Fatalf("unexpected checkpoint before first panel snapshot: %v", err)
			}

			cfg.AccountingMode, cfg.CurrentUsed = AccountingModeBidirectional, 40
			configureAccountingTest(t, m, cfg, ActionNone, 40)
			want := State{AccountingMode: cfg.AccountingMode, Used: 40, LastResetAt: cfg.LastResetAt, NextResetAt: cfg.NextResetAt, Timezone: cfg.Timezone}
			var state State
			var checkpoint accountingCheckpoint
			for path, dst := range map[string]any{m.path: &state, m.path + ".accounting": &checkpoint} {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(data, dst); err != nil {
					t.Fatal(err)
				}
			}
			if !m.CanRun() || state != want || checkpoint != (accountingCheckpoint{Version: 1, State: want}) {
				t.Fatalf("invalid rebuilt state=%+v checkpoint=%+v", state, checkpoint)
			}
			if _, err := m.AddTraffic(2, 3); err != nil {
				t.Fatal(err)
			}
			m = New(m.path, m.now)
			if !m.CanRun() || m.TakeRecoveryWarning() != nil || m.Snapshot().Used != 50 {
				t.Fatalf("unexpected restart: %+v error=%v", m.Snapshot(), m.loadErr)
			}
			configureAccountingTest(t, m, cfg, ActionNone, 50)
		})
	}
}

func TestAccountingInvalidRecoveryPreservesFiles(t *testing.T) {
	for _, failure := range []string{"pending-legacy-rewrite", "pending-legacy-rewrite-equals-target", "corrupt-checkpoint", "unsupported-checkpoint"} {
		t.Run(failure, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.AccountingMode, cfg.CurrentUsed, cfg.Limit = "bidirectional", 200, 300
			configureAccountingTest(t, manager, cfg, ActionNone, 200)
			checkpoint := accountingCheckpoint{Version: 1, Pending: true, State: manager.state, Previous: &manager.state}
			checkpoint.State.Used = 220
			switch failure {
			case "pending-legacy-rewrite", "pending-legacy-rewrite-equals-target":
				rewriteAccountingStateAsV20261109(t, manager.path, func(state *v20261109AccountingState) {
					state.Used += 5
					if failure == "pending-legacy-rewrite-equals-target" {
						state.Used = checkpoint.State.Used
					}
				})
				writeAccountingFixture(t, manager.path+".accounting", checkpoint)
			case "corrupt-checkpoint":
				if err := os.WriteFile(manager.path+".accounting", []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "unsupported-checkpoint":
				checkpoint.Version = 2
				writeAccountingFixture(t, manager.path+".accounting", checkpoint)
			}
			beforeState, err := os.ReadFile(manager.path)
			if err != nil {
				t.Fatal(err)
			}
			beforeCheckpoint, err := os.ReadFile(manager.path + ".accounting")
			if err != nil {
				t.Fatal(err)
			}
			restored := New(manager.path, manager.now)
			if restored.CanRun() {
				t.Fatal("ambiguous or corrupt accounting state allowed the kernel to run")
			}
			if action, err := restored.Configure(cfg); err == nil || action != ActionNone {
				t.Fatalf("Configure must report recovery failure without a quota transition: action=%v error=%v", action, err)
			}
			if _, err := restored.AddTraffic(5, 0); err == nil {
				t.Fatal("AddTraffic hid the recovery failure")
			}
			if _, err := restored.CheckReset(); err == nil {
				t.Fatal("CheckReset hid the recovery failure")
			}
			afterState, err := os.ReadFile(manager.path)
			if err != nil || string(afterState) != string(beforeState) {
				t.Fatalf("recovery failure overwrote the state: error=%v", err)
			}
			afterCheckpoint, err := os.ReadFile(manager.path + ".accounting")
			if err != nil || string(afterCheckpoint) != string(beforeCheckpoint) {
				t.Fatalf("recovery failure overwrote the checkpoint: error=%v", err)
			}
		})
	}
}

func TestAccountingFailedCheckpointKeepsUsageForRetry(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.AccountingMode, cfg.CurrentUsed, cfg.Limit = "bidirectional", 200, 300
	configureAccountingTest(t, manager, cfg, ActionNone, 200)
	before, err := os.ReadFile(manager.path)
	if err != nil {
		t.Fatal(err)
	}
	checkpointPath := manager.path + ".accounting"
	if err := os.Remove(checkpointPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(checkpointPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.AddTraffic(5, 0); err == nil {
		t.Fatal("writing a checkpoint over a directory unexpectedly succeeded")
	}
	after, err := os.ReadFile(manager.path)
	if err != nil || string(after) != string(before) {
		t.Fatalf("failed checkpoint changed the committed state: error=%v", err)
	}
	if err := os.Remove(checkpointPath); err != nil {
		t.Fatal(err)
	}
	configureAccountingTest(t, manager, cfg, ActionNone, 210)
	manager = New(manager.path, manager.now)
	configureAccountingTest(t, manager, cfg, ActionNone, 210)
}

func TestAccountingPendingExactLegacyPreviousAllowsDecrease(t *testing.T) {
	for _, disabled := range []bool{false, true} {
		name := "bidirectional-to-proxy"
		if disabled {
			name = "disabled-clears-cycle"
		}
		t.Run(name, func(t *testing.T) {
			manager, cfg := newAccountingTestManager(t)
			cfg.AccountingMode, cfg.CurrentUsed, cfg.Limit = "bidirectional", 200, 1000
			configureAccountingTest(t, manager, cfg, ActionNone, 200)
			rewriteAccountingStateAsV20261109(t, manager.path, nil)
			previous := manager.state
			previous.AccountingMode = ""
			target := previous
			target.AccountingMode, target.Used = "proxy", 100
			cfg.AccountingMode, cfg.CurrentUsed = "proxy", 100
			if disabled {
				target = State{AccountingMode: "proxy"}
				cfg.Enabled = false
			}
			writeAccountingFixture(t, manager.path+".accounting", accountingCheckpoint{Version: 1, Pending: true, State: target, Previous: &previous})
			manager = New(manager.path, manager.now)
			if manager.loadErr != nil || manager.state != target {
				t.Fatalf("exact Previous was not recovered: state=%+v error=%v", manager.state, manager.loadErr)
			}
			configureAccountingTest(t, manager, cfg, ActionNone, target.Used)
			manager = New(manager.path, manager.now)
			if manager.dirty || manager.state != target {
				t.Fatalf("decreased target did not commit: %+v", manager.state)
			}
		})
	}
}

func TestAccountingLegacyWriterModeChangesRequireEvidence(t *testing.T) {
	for _, cycle := range []string{"same-cycle", "new-cycle"} {
		for _, tc := range []struct {
			name, previousMode, mode                      string
			previousUsed, legacyUsed, panelUsed, wantUsed int64
			wantError                                     bool
		}{
			// proxy 100 -> legacy panel bidirectional 200 is observationally
			// identical to proxy 100 plus 100 legacy bytes. 200 vs 400 is unknown.
			{"proxy-to-bidirectional-ambiguous", "proxy", "bidirectional", 100, 200, 200, 0, true},
			{"proxy-to-bidirectional-panel-covers", "proxy", "bidirectional", 100, 200, 400, 400, false},
			{"bidirectional-to-proxy-ambiguous", "bidirectional", "proxy", 200, 200, 100, 0, true},
			{"bidirectional-to-proxy-panel-covers", "bidirectional", "proxy", 200, 200, 200, 200, false},
			{"same-mode-is-not-evidence", "bidirectional", "bidirectional", 200, 205, 200, 0, true},
			{"zero-baseline", "proxy", "bidirectional", 0, 0, 0, 0, false},
		} {
			t.Run(cycle+"/"+tc.name, func(t *testing.T) {
				manager, cfg := newAccountingTestManager(t)
				cfg.AccountingMode, cfg.CurrentUsed, cfg.Limit = tc.previousMode, tc.previousUsed, 10000
				configureAccountingTest(t, manager, cfg, ActionNone, tc.previousUsed)
				if cycle == "new-cycle" {
					cfg.LastResetAt++
				}
				rewriteAccountingStateAsV20261109(t, manager.path, func(state *v20261109AccountingState) {
					state.Used, state.LastResetAt = tc.legacyUsed, cfg.LastResetAt
				})
				cfg.AccountingMode, cfg.CurrentUsed = tc.mode, tc.panelUsed
				manager = New(manager.path, manager.now)
				if manager.loadErr != nil || manager.legacyCheckpoint == nil {
					t.Fatal("legacy provenance lost while loading")
				}
				if tc.wantError {
					requireAccountingLegacyReconciliation(t, manager, cfg)
					// A strictly newer panel cycle is sufficient without guessing old units.
					cfg.LastResetAt++
					cfg.CurrentUsed = 7
					configureAccountingTest(t, manager, cfg, ActionNone, 7)
				} else {
					configureAccountingTest(t, manager, cfg, ActionNone, tc.wantUsed)
				}
				want := manager.state
				manager = New(manager.path, manager.now)
				configureAccountingTest(t, manager, cfg, ActionNone, want.Used)
				if manager.state != want {
					t.Fatal("reconciled baseline changed on restart")
				}
			})
		}
	}
}

func TestAccountingLegacyStalePanelCannotCoverNewCycle(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.CurrentUsed, cfg.Limit = 100, 10000
	configureAccountingTest(t, manager, cfg, ActionNone, 100)
	rewriteAccountingStateAsV20261109(t, manager.path, func(state *v20261109AccountingState) {
		state.LastResetAt++
		state.Used = 200
	})
	manager = New(manager.path, manager.now)
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 1000
	requireAccountingLegacyReconciliation(t, manager, cfg)
	cfg.LastResetAt++
	configureAccountingTest(t, manager, cfg, ActionNone, 1000)
}

func TestAccountingLegacyCheckpointFloorIsConvertedSeparately(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.CurrentUsed, cfg.Limit = 100, 1000
	configureAccountingTest(t, manager, cfg, ActionNone, 100)
	rewriteAccountingStateAsV20261109(t, manager.path, nil)
	manager = New(manager.path, manager.now)
	cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 0
	// Known proxy 100 already covers the maximum interpretation of legacy 100.
	configureAccountingTest(t, manager, cfg, ActionNone, 200)
}

func TestAccountingDirtyCommitRetriesWithoutTraffic(t *testing.T) {
	for _, stage := range []string{"initial-checkpoint", "main-state", "final-checkpoint"} {
		for _, operation := range []string{"initial-configure", "suspend", "disable"} {
			for _, retry := range []string{"check-reset", "zero-traffic"} {
				t.Run(stage+"/"+operation+"/"+retry, func(t *testing.T) {
					manager, cfg := newAccountingTestManager(t)
					cfg.AccountingMode, cfg.CurrentUsed = "bidirectional", 90
					if operation != "initial-configure" {
						configureAccountingTest(t, manager, cfg, ActionNone, 90)
					}
					injected := errors.New("injected accounting write failure")
					fail := true
					writes := 0
					manager.writeFile = func(path string, value any) error {
						writes++
						currentStage := "main-state"
						if checkpoint, ok := value.(accountingCheckpoint); ok {
							currentStage = "final-checkpoint"
							if checkpoint.Pending {
								currentStage = "initial-checkpoint"
							}
						}
						if fail && currentStage == stage {
							return injected
						}
						return writeAccountingFile(path, value)
					}
					var action Action
					var err error
					switch operation {
					case "initial-configure":
						action, err = manager.Configure(cfg)
					case "suspend":
						action, err = manager.AddTraffic(5, 0)
					case "disable":
						cfg.Enabled = false
						action, err = manager.Configure(cfg)
					}
					if !errors.Is(err, injected) || !manager.dirty {
						t.Fatalf("failed write lost retry state: action=%v dirty=%v error=%v", action, manager.dirty, err)
					}
					if operation == "suspend" && (action != ActionSuspend || manager.CanRun()) {
						t.Fatal("failed persistence lost quota suspension")
					}
					want := manager.state
					if _, err := manager.CheckReset(); !errors.Is(err, injected) || !manager.dirty {
						t.Fatalf("ongoing failure lost dirty state: %v", err)
					}
					fail = false
					writes = 0
					if retry == "check-reset" {
						action, err = manager.CheckReset()
					} else {
						action, err = manager.AddTraffic(0, 0)
					}
					if err != nil || action != ActionNone || manager.dirty || writes != 3 {
						t.Fatalf("idle retry: action=%v dirty=%v writes=%d error=%v", action, manager.dirty, writes, err)
					}
					data, err := os.ReadFile(manager.path + ".accounting")
					if err != nil {
						t.Fatal(err)
					}
					var checkpoint accountingCheckpoint
					if err := json.Unmarshal(data, &checkpoint); err != nil || checkpoint.Pending || checkpoint.State != want {
						t.Fatalf("retry did not fully commit: %+v error=%v", checkpoint, err)
					}
					restored := New(manager.path, manager.now)
					if restored.loadErr != nil || restored.dirty || restored.state != want {
						t.Fatalf("retry not durable: state=%+v error=%v", restored.state, restored.loadErr)
					}
					writes = 0
					if _, err := manager.CheckReset(); err != nil {
						t.Fatal(err)
					}
					if _, err := manager.AddTraffic(0, 0); err != nil {
						t.Fatal(err)
					}
					if writes != 0 {
						t.Fatalf("clean idle calls wrote %d files", writes)
					}
				})
			}
		}
	}
}

func TestAccountingUnchangedConfigureSkipsWrites(t *testing.T) {
	manager, cfg := newAccountingTestManager(t)
	cfg.CurrentUsed = 20
	configureAccountingTest(t, manager, cfg, ActionNone, 20)
	for _, restart := range []bool{false, true} {
		if restart {
			manager = New(manager.path, manager.now)
		}
		writes := 0
		manager.writeFile = func(path string, value any) error {
			writes++
			return writeAccountingFile(path, value)
		}
		initialUsed := cfg.CurrentUsed
		for range 3 {
			configureAccountingTest(t, manager, cfg, ActionNone, initialUsed)
		}
		cfg.Limit++
		configureAccountingTest(t, manager, cfg, ActionNone, initialUsed)
		if writes != 0 {
			t.Fatalf("unchanged persisted state caused %d writes", writes)
		}
		cfg.CurrentUsed++
		configureAccountingTest(t, manager, cfg, ActionNone, cfg.CurrentUsed)
		if writes != 3 {
			t.Fatalf("changed state requires all commit stages: writes=%d", writes)
		}
		cfg.CurrentUsed = initialUsed // The smaller panel baseline must not change state.
		configureAccountingTest(t, manager, cfg, ActionNone, initialUsed+1)
		if writes != 3 {
			t.Fatal("smaller panel baseline caused another commit")
		}
		cfg.CurrentUsed = initialUsed + 1
	}
}
