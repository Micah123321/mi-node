package updateagent

import (
	"context"
	"errors"
	"math/rand/v2"
	"os"
	"path/filepath"
	"time"
)

type retryState struct {
	Failures    int        `json:"failures"`
	Next        time.Time  `json:"next_attempt_at"`
	LastClaim   string     `json:"last_failed_claim,omitempty"`
	LastTask    string     `json:"last_failed_task,omitempty"`
	LastVersion string     `json:"last_failed_version,omitempty"`
	Attempts    int        `json:"target_failures,omitempty"`
	RetryAt     *time.Time `json:"target_retry_at,omitempty"`
}

// A failed update can have a successful HTTP ACK. Count terminal outcomes
// once per claim, including when a crash preceded the retry file write.
func (r *retryState) observe(t *Transaction, now time.Time) {
	if t == nil || !t.Resolved || t.Manual || t.ClaimID == "" || t.ClaimID == r.LastClaim {
		return
	}
	switch t.Phase {
	case "succeeded", "skipped":
		r.LastClaim, r.LastTask, r.LastVersion, r.Attempts, r.RetryAt = "", "", "", 0, nil
	case "failed", "rolled_back", "canceled":
		if t.TargetVersion != r.LastVersion || t.TaskID != r.LastTask {
			r.Attempts = 0
		}
		r.LastClaim, r.LastTask, r.LastVersion = t.ClaimID, t.TaskID, t.TargetVersion
		delays := [...]time.Duration{5 * time.Minute, 15 * time.Minute, 45 * time.Minute, 2 * time.Hour, 24 * time.Hour}
		r.Attempts = min(max(r.Attempts, 0), len(delays)-1) + 1
		next := now.Add(delays[r.Attempts-1])
		r.RetryAt = &next
	}
}

func (r *retryState) cooling(c Candidate, now time.Time) bool {
	return r.LastTask == c.TaskID && r.LastVersion == c.Version && r.RetryAt != nil && now.Before(*r.RetryAt)
}

func (a *Agent) Run(ctx context.Context, capability, init string, container bool) error {
	return a.runWithLock(ctx, capability, init, container, true)
}

// The binary lock also serializes retry state read/modify/write.
func (a *Agent) runLocked(ctx context.Context, capability, init string, container, timer bool) (result error) {
	path := filepath.Join(a.Engine.Dir, "retry.json")
	var retry retryState
	if err := readJSON(path, &retry); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tx, err := a.Engine.Load()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err != nil {
		tx = nil
	}
	cleanupErr := a.Engine.CleanupStages(tx)
	needsRecovery := tx != nil && (tx.Started || tx.InstallingACK) && !tx.Resolved
	if timer && !needsRecovery && time.Now().Before(retry.Next) {
		return cleanupErr
	}
	defer func() {
		if result == nil {
			retry.Failures, retry.Next = 0, time.Time{}
		} else {
			retry.Failures++
			shift := retry.Failures - 1
			if shift > 4 {
				shift = 4
			}
			seconds := 60 * (1 << shift)
			if seconds > 900 {
				seconds = 900
			}
			var api *APIError
			if errors.As(result, &api) && api.RetryAfter > time.Duration(seconds)*time.Second {
				seconds = int(api.RetryAfter.Seconds())
				if seconds > 900 {
					seconds = 900
				}
			}
			retry.Next = time.Now().Add(time.Duration(seconds+rand.IntN(16)) * time.Second)
		}
		if saveErr := AtomicJSON(path, retry); saveErr != nil {
			result = errors.Join(result, saveErr)
		}
	}()
	if cleanupErr != nil && !needsRecovery {
		return cleanupErr
	}
	return errors.Join(a.processAttempt(ctx, capability, init, container, tx, &retry), cleanupErr)
}
