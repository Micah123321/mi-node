package updateagent

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	"github.com/micah123321/mi-node/internal/config"
)

type recoverySource struct {
	ConfigPath string `json:"config_path"`
}

type enrollmentRecovery struct {
	PreviousID     string          `json:"previous_installation_id"`
	InstallationID string          `json:"installation_id"`
	Token          string          `json:"agent_token"`
	Scope          json.RawMessage `json:"scope"`
}

// A bootstrap run and a timer run can load config before either acquires the lock.
func (a *Agent) refreshRecoveredConfig() error {
	if os.Geteuid() != 0 || !a.Config.Enrolled || !validToken(a.Config.Token) || a.Config.MachineIdentity == "" {
		return nil
	}
	c, err := loadConfigAt(a.Engine.Dir, func() (string, error) { return a.Config.MachineIdentity, nil })
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if c.Authority != a.Config.Authority {
		return fmt.Errorf("enrollment authority changed while waiting for lock")
	}
	if c.InstallationID != a.Config.InstallationID {
		a.Config = c
		a.Client.Token = c.Token
	}
	return nil
}

// The journal retains the same proposed identity until the panel acknowledges it.
// Config is committed first; the discovery marker is repaired after a crash.
func (a *Agent) finishEnrollmentRecovery() error {
	path := filepath.Join(a.Engine.Dir, "enrollment-recovery.json")
	var pending enrollmentRecovery
	if err := secureFile(path); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := readJSON(path, &pending); err != nil {
		return fmt.Errorf("invalid enrollment recovery journal")
	}
	if !uuidRE.MatchString(pending.PreviousID) || !uuidRE.MatchString(pending.InstallationID) || pending.PreviousID == pending.InstallationID || !validToken(pending.Token) {
		return fmt.Errorf("invalid enrollment recovery identity")
	}
	if a.Config.InstallationID == pending.PreviousID {
		return nil
	}
	if a.Config.InstallationID != pending.InstallationID || a.Config.Token != pending.Token || !a.Config.Enrolled {
		return fmt.Errorf("enrollment recovery identity conflict")
	}
	if err := atomicBytes(filepath.Join(a.Engine.Dir, "active-installation-id"), []byte(pending.InstallationID+"\n"), 0600); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return syncDir(a.Engine.Dir)
}

func validToken(token string) bool {
	decoded, err := base64.RawURLEncoding.DecodeString(token)
	return err == nil && len(decoded) == 32 && len(token) == 43
}

func recoveryScopeAllowed(response, requested json.RawMessage) bool {
	var got, want struct {
		Kind    string `json:"kind"`
		NodeIDs []int  `json:"node_ids"`
	}
	if json.Unmarshal(response, &got) != nil || json.Unmarshal(requested, &want) != nil || got.Kind != "legacy" || want.Kind != "legacy" || len(got.NodeIDs) == 0 {
		return false
	}
	allowed := make(map[int]bool, len(want.NodeIDs))
	for _, id := range want.NodeIDs {
		allowed[id] = true
	}
	seen := make(map[int]bool, len(got.NodeIDs))
	for _, id := range got.NodeIDs {
		if id <= 0 || !allowed[id] || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

// Called only after all transaction recovery and event delivery, under the binary lock.
func (a *Agent) recoverDeletedEnrollment(ctx context.Context) (bool, error) {
	if a.Config.Disabled || !a.Config.Enrolled {
		return false, nil
	}
	var oldScope struct {
		Kind string `json:"kind"`
	}
	if json.Unmarshal(a.Config.Scope, &oldScope) != nil || oldScope.Kind != "legacy" {
		return false, nil
	}
	sourcePath := filepath.Join(a.Engine.Dir, "recovery-source.json")
	if err := secureFile(sourcePath); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, err
	}
	var source recoverySource
	if err := readJSON(sourcePath, &source); err != nil || !filepath.IsAbs(source.ConfigPath) {
		return false, fmt.Errorf("invalid enrollment recovery source")
	}
	root, err := config.LoadRoot(source.ConfigPath)
	if err != nil {
		return false, fmt.Errorf("read enrollment recovery bindings failed")
	}
	instances, err := root.NormalizeInstances()
	if err != nil {
		return false, fmt.Errorf("normalize enrollment recovery bindings failed")
	}
	authority, auth, err := SelectAutoAuthority(instances, a.Config.Authority)
	if err != nil {
		return false, err
	}
	if authority != a.Config.Authority || auth["kind"] != "legacy" {
		return false, nil
	}
	scope := autoScope(auth)
	path := filepath.Join(a.Engine.Dir, "enrollment-recovery.json")
	var pending enrollmentRecovery
	err = secureFile(path)
	if errors.Is(err, os.ErrNotExist) {
		var secret [32]byte
		if _, err = rand.Read(secret[:]); err != nil {
			return false, err
		}
		pending = enrollmentRecovery{PreviousID: a.Config.InstallationID, InstallationID: UUID(), Token: base64.RawURLEncoding.EncodeToString(secret[:]), Scope: scope}
		if err = AtomicJSON(path, pending); err != nil {
			return false, err
		}
	} else {
		if err != nil {
			return false, err
		}
		if err = readJSON(path, &pending); err != nil {
			return false, fmt.Errorf("invalid enrollment recovery journal")
		}
		var previous, current any
		if json.Unmarshal(pending.Scope, &previous) != nil || json.Unmarshal(scope, &current) != nil || pending.PreviousID != a.Config.InstallationID || !validToken(pending.Token) || !uuidRE.MatchString(pending.InstallationID) || pending.InstallationID == pending.PreviousID {
			return false, fmt.Errorf("invalid enrollment recovery journal")
		}
		// Bindings can be corrected after a rejected request. Keep the same identity;
		// the panel accepts a replay only when its surviving scope still matches.
		if !reflect.DeepEqual(previous, current) {
			pending.Scope = scope
			if err = AtomicJSON(path, pending); err != nil {
				return false, err
			}
		}
	}
	var response struct {
		InstallationID string          `json:"installation_id"`
		Scope          json.RawMessage `json:"scope"`
		Revision       *int64          `json:"policy_revision"`
	}
	request := map[string]any{"protocol_version": 1, "installation_id": pending.InstallationID, "agent_token": pending.Token, "auth": auth, "previous_installation_id": pending.PreviousID, "previous_agent_token": a.Config.Token}
	if err = a.Client.Post(ctx, "/auto-enroll", request, &response); err != nil {
		return false, err
	}
	if response.InstallationID != pending.InstallationID || response.Revision == nil || *response.Revision < 1 || !recoveryScopeAllowed(response.Scope, pending.Scope) {
		return false, fmt.Errorf("invalid enrollment recovery response")
	}
	next := a.Config
	next.InstallationID, next.Token, next.Scope, next.PolicyRevision = pending.InstallationID, pending.Token, response.Scope, *response.Revision
	next.AutoEnroll, next.AutoScope = true, response.Scope
	next.EnrollmentID = ""
	if err = AtomicJSON(filepath.Join(a.Engine.Dir, "config.json"), next); err != nil {
		return false, err
	}
	a.Config = next
	a.Client.Token = next.Token
	if err = a.finishEnrollmentRecovery(); err != nil {
		return false, err
	}
	return true, nil
}
