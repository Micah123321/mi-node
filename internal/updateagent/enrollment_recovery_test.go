package updateagent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/micah123321/mi-node/internal/discovery"
)

func recoveryFixture(t *testing.T, server *httptest.Server) *Agent {
	t.Helper()
	if runtime.GOOS != "linux" || os.Geteuid() != 0 {
		t.Skip("recovery uses private Linux root-owned state")
	}
	a := agentStatusFixture(t, server)
	path := filepath.Join(a.Engine.Dir, "node.yml")
	data := fmt.Sprintf("panel:\n  url: %q\n  token: server-fixture\n  node_type: vless\nnodes:\n  - node_id: 426\n    node_type: vless\n  - node_id: 427\n    node_type: vless\n", server.URL)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if err := AtomicJSON(filepath.Join(a.Engine.Dir, "recovery-source.json"), recoverySource{ConfigPath: path}); err != nil {
		t.Fatal(err)
	}
	return a
}

func TestDeletedEnrollmentRecoverySourceUsesAbsoluteConfigPath(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected network request") }))
	defer server.Close()
	a := recoveryFixture(t, server)
	t.Chdir(a.Engine.Dir)
	if err := bootstrapUnits(context.Background(), t.TempDir(), "node.yml", a.Engine.Dir, func(context.Context, ...string) (string, error) { return "", nil }); err != nil {
		t.Fatal(err)
	}
	var source recoverySource
	if err := readJSON(filepath.Join(a.Engine.Dir, "recovery-source.json"), &source); err != nil {
		t.Fatal(err)
	}
	if source.ConfigPath != filepath.Join(a.Engine.Dir, "node.yml") {
		t.Fatal("relative path persisted for timer", source.ConfigPath)
	}
	if !strings.Contains(ServiceUnit, "EnvironmentFile=-/etc/mi-node/update-agent/bootstrap/environment.env") {
		t.Fatal("timer does not inherit actual binding environment")
	}
}

func TestDeletedEnrollmentRecoveryPollAndLostACK(t *testing.T) {
	var requests [][]byte
	var oldID, oldToken, newID, newToken string
	var dir string
	polls := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == endpoint+"/poll" {
			polls++
			if r.Header.Get("Authorization") == "Bearer "+oldToken {
				w.WriteHeader(401)
				fmt.Fprint(w, `{"error":{"code":"invalid_credentials"}}`)
				return
			}
			if r.Header.Get("Authorization") != "Bearer "+newToken {
				t.Error("poll did not use recovered token")
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["installation_id"] != newID {
				t.Error("poll did not use recovered installation")
			}
			fmt.Fprint(w, `{"data":{"candidate":null,"global_enabled":false,"policy":{"enabled":false,"revision":1}}}`)
			return
		}
		if r.URL.Path != endpoint+"/auto-enroll" {
			t.Error("unexpected endpoint")
			w.WriteHeader(500)
			return
		}
		data, _ := io.ReadAll(r.Body)
		requests = append(requests, data)
		var body map[string]json.RawMessage
		_ = json.Unmarshal(data, &body)
		var previousID, previousToken string
		_ = json.Unmarshal(body["previous_installation_id"], &previousID)
		_ = json.Unmarshal(body["previous_agent_token"], &previousToken)
		_ = json.Unmarshal(body["installation_id"], &newID)
		_ = json.Unmarshal(body["agent_token"], &newToken)
		if previousID != oldID || previousToken != oldToken || newID == oldID || newToken == oldToken {
			t.Error("invalid recovery identity proof")
		}
		var pending enrollmentRecovery
		if err := readJSON(filepath.Join(dir, "enrollment-recovery.json"), &pending); err != nil || pending.InstallationID != newID || pending.Token != newToken {
			t.Error("request identity not durable")
		}
		if len(requests) == 1 {
			contractDropACK(t, w)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"installation_id": newID, "scope": json.RawMessage(`{"kind":"legacy","node_ids":[427]}`), "policy_revision": 1}})
	}))
	defer server.Close()
	a := recoveryFixture(t, server)
	dir = a.Engine.Dir
	oldID, oldToken = a.Config.InstallationID, a.Config.Token
	before, _ := os.ReadFile(filepath.Join(dir, "config.json"))
	if err := a.runAttempt(context.Background(), "", "systemd", false); err == nil {
		t.Fatal("lost ACK accepted")
	}
	after, _ := os.ReadFile(filepath.Join(dir, "config.json"))
	if !bytes.Equal(before, after) {
		t.Fatal("identity changed before acknowledgment")
	}
	fresh := *a
	fresh.Config = Config{}
	if err := readJSON(filepath.Join(dir, "config.json"), &fresh.Config); err != nil {
		t.Fatal(err)
	}
	if err := fresh.runAttempt(context.Background(), "", "systemd", false); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 2 || !bytes.Equal(requests[0], requests[1]) || polls != 3 {
		t.Fatalf("retry was not stable: requests=%d polls=%d", len(requests), polls)
	}
	inventory, err := discovery.Load(dir, "v1.0.0")
	if err != nil || inventory.InstallationID != newID {
		t.Fatal("discovery identity not switched", err)
	}
	if string(fresh.Config.Scope) != `{"kind":"legacy","node_ids":[427]}` {
		t.Fatal("deleted node retained in recovered scope")
	}
	if _, err := os.Stat(filepath.Join(dir, "enrollment-recovery.json")); !os.IsNotExist(err) {
		t.Fatal("finished journal retained")
	}
	if fresh.Config.EnrollmentID != "" || !fresh.Config.AutoEnroll {
		t.Fatal("manual legacy registration not converted")
	}
}

func TestDeletedEnrollmentRecoveryGuardsAndInvalidResponses(t *testing.T) {
	for _, test := range []string{"disabled", "machine", "pending-event", "unresolved", "scope-conflict", "scope-mismatch", "wrong-id", "foreign-scope", "empty-scope", "duplicate-scope", "bad-revision", "network"} {
		t.Run(test, func(t *testing.T) {
			calls := 0
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != endpoint+"/auto-enroll" {
					w.WriteHeader(401)
					fmt.Fprint(w, `{"error":{"code":"invalid_credentials"}}`)
					return
				}
				calls++
				if test == "network" {
					contractDropACK(t, w)
					return
				}
				if test == "scope-conflict" || test == "scope-mismatch" {
					w.WriteHeader(409)
					fmt.Fprintf(w, "{\"error\":{\"code\":%q}}", strings.ReplaceAll(test, "-", "_"))
					return
				}
				var body map[string]json.RawMessage
				_ = json.NewDecoder(r.Body).Decode(&body)
				var id string
				_ = json.Unmarshal(body["installation_id"], &id)
				scope := json.RawMessage(`{"kind":"legacy","node_ids":[427]}`)
				revision := 1
				switch test {
				case "wrong-id":
					id = UUID()
				case "foreign-scope":
					scope = json.RawMessage(`{"kind":"legacy","node_ids":[999]}`)
				case "empty-scope":
					scope = json.RawMessage(`{"kind":"legacy","node_ids":[]}`)
				case "duplicate-scope":
					scope = json.RawMessage(`{"kind":"legacy","node_ids":[427,427]}`)
				case "bad-revision":
					revision = 0
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"installation_id": id, "scope": scope, "policy_revision": revision}})
			}))
			defer server.Close()
			a := recoveryFixture(t, server)
			if test == "disabled" {
				a.Config.Disabled = true
			}
			if test == "machine" {
				a.Config.Scope = json.RawMessage(`{"kind":"machine","machine_id":1}`)
			}
			if test == "pending-event" {
				_ = AtomicJSON(filepath.Join(a.Engine.Dir, "pending-old.json"), &Transaction{TaskID: "old", Claim: Claim{AttemptID: UUID()}, Pending: []Event{{Seq: 1, State: "failed"}}, LastSeq: 1})
			}
			if test == "unresolved" {
				_ = a.Engine.Save(&Transaction{TaskID: "old", ClaimID: UUID()})
			}
			before, _ := os.ReadFile(filepath.Join(a.Engine.Dir, "config.json"))
			if err := a.runAttempt(context.Background(), "", "systemd", false); err == nil {
				t.Fatal("expected failure")
			}
			after, _ := os.ReadFile(filepath.Join(a.Engine.Dir, "config.json"))
			if !bytes.Equal(before, after) {
				t.Fatal("old config changed on unsuccessful recovery")
			}
			if _, err := os.Stat(filepath.Join(a.Engine.Dir, "active-installation-id")); !os.IsNotExist(err) {
				t.Fatal("discovery changed on failure")
			}
			want := 1
			if test == "disabled" || test == "machine" || test == "pending-event" || test == "unresolved" {
				want = 0
			}
			if calls != want {
				t.Fatalf("recovery calls %d, want %d", calls, want)
			}
		})
	}
}

func TestDeletedEnrollmentRecoveryRetriesCorrectedBindingsWithSameIdentity(t *testing.T) {
	for _, lostACK := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost_ack_%t", lostACK), func(t *testing.T) {
			calls := 0
			var firstID, firstToken string
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != endpoint+"/auto-enroll" {
					t.Error("unexpected request")
					w.WriteHeader(500)
					return
				}
				calls++
				var body map[string]json.RawMessage
				_ = json.NewDecoder(r.Body).Decode(&body)
				var id, token string
				_ = json.Unmarshal(body["installation_id"], &id)
				_ = json.Unmarshal(body["agent_token"], &token)
				if calls == 1 {
					firstID, firstToken = id, token
					if lostACK {
						contractDropACK(t, w)
					} else {
						w.WriteHeader(403)
						fmt.Fprint(w, `{"error":{"code":"scope_mismatch"}}`)
					}
					return
				}
				if id != firstID || token != firstToken {
					t.Error("binding correction rotated pending identity")
				}
				var auth struct {
					NodeIDs []int `json:"node_ids"`
				}
				_ = json.Unmarshal(body["auth"], &auth)
				if len(auth.NodeIDs) != 1 || auth.NodeIDs[0] != 427 {
					t.Error("corrected bindings were not sent")
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"installation_id": id, "scope": json.RawMessage(`{"kind":"legacy","node_ids":[427]}`), "policy_revision": 1}})
			}))
			defer server.Close()
			a := recoveryFixture(t, server)
			path := filepath.Join(a.Engine.Dir, "node.yml")
			original, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !lostACK {
				if err := os.WriteFile(path, bytes.ReplaceAll(original, []byte("node_id: 427"), []byte("node_id: 426")), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if ok, err := a.recoverDeletedEnrollment(context.Background()); err == nil || ok {
				t.Fatal("first recovery should fail")
			}
			corrected := bytes.ReplaceAll(original, []byte("  - node_id: 426\n    node_type: vless\n"), nil)
			if err := os.WriteFile(path, corrected, 0600); err != nil {
				t.Fatal(err)
			}
			if ok, err := a.recoverDeletedEnrollment(context.Background()); err != nil || !ok {
				t.Fatal("corrected bindings did not recover", err)
			}
			if calls != 2 || a.Config.InstallationID != firstID {
				t.Fatal("incorrect recovery attempt count or identity")
			}
		})
	}
}

func TestDeletedEnrollmentRecoveryRefreshesAgentLoadedBeforeLock(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != endpoint+"/poll" {
			t.Error("stale agent attempted recovery again")
		}
		fmt.Fprint(w, `{"data":{"candidate":null,"global_enabled":false,"policy":{"enabled":false,"revision":1}}}`)
	}))
	defer server.Close()
	a := recoveryFixture(t, server)
	next := a.Config
	next.InstallationID, next.Token = UUID(), strings.Repeat("B", 43)
	if err := AtomicJSON(filepath.Join(a.Engine.Dir, "config.json"), next); err != nil {
		t.Fatal(err)
	}
	if err := a.runAttempt(context.Background(), "", "systemd", false); err != nil {
		t.Fatal(err)
	}
	if a.Config.InstallationID != next.InstallationID || a.Client.Token != next.Token {
		t.Fatal("stale identity was reused")
	}
}

func TestDeletedEnrollmentRecoveryCompletesInterruptedIdentityPublish(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected network request") }))
	defer server.Close()
	a := recoveryFixture(t, server)
	pending := enrollmentRecovery{PreviousID: a.Config.InstallationID, InstallationID: UUID(), Token: strings.Repeat("B", 43), Scope: json.RawMessage(`{"kind":"legacy","node_ids":[427]}`)}
	if err := AtomicJSON(filepath.Join(a.Engine.Dir, "enrollment-recovery.json"), pending); err != nil {
		t.Fatal(err)
	}
	a.Config.InstallationID, a.Config.Token = pending.InstallationID, pending.Token
	if err := AtomicJSON(filepath.Join(a.Engine.Dir, "config.json"), a.Config); err != nil {
		t.Fatal(err)
	}
	if err := a.finishEnrollmentRecovery(); err != nil {
		t.Fatal(err)
	}
	id, err := discovery.ActiveInstallationID(a.Engine.Dir)
	if err != nil || id != pending.InstallationID {
		t.Fatal("interrupted identity publish not repaired", err)
	}
}
