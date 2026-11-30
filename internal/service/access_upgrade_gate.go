package service

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"sync"
)

const accessUpgradeDirectory = "/etc/mi-node/update-agent"

// These fields mirror the old agent's FileState, including staging and backup
// paths: matching just a version or the installed binary is not a commit proof.
type accessUpgradeFile struct {
	Path, Stage, Backup, OldSHA, NewSHA string
}

type accessUpgradeInstalled struct {
	Version string              `json:"version"`
	Files   []accessUpgradeFile `json:"files"`
}

type accessUpgradeTransaction struct {
	TargetVersion string
	Files         []accessUpgradeFile
	Started       bool
	Resolved      bool
	Phase         string
}

type accessUpgradeGate struct {
	dir       string
	readFile  func(string) ([]byte, error)
	syncDir   func(string) error
	exeDigest func() (string, error)
}

func (g accessUpgradeGate) committed() bool {
	installedPath := filepath.Join(g.dir, "installed.json")
	transactionPath := filepath.Join(g.dir, "transaction.json")
	installedData, err := g.readFile(installedPath)
	if err != nil {
		return false
	}
	transactionData, err := g.readFile(transactionPath)
	if err != nil {
		return false
	}
	var installed accessUpgradeInstalled
	var transaction accessUpgradeTransaction
	if json.Unmarshal(installedData, &installed) != nil || json.Unmarshal(transactionData, &transaction) != nil {
		return false
	}
	if !transaction.Started || !transaction.Resolved || transaction.Phase != "succeeded" || installed.Version == "" || installed.Version != transaction.TargetVersion || len(installed.Files) != 2 || len(transaction.Files) != 2 {
		return false
	}
	for i, path := range []string{"/usr/local/bin/mi-node", "/usr/local/bin/xbctl"} {
		f := installed.Files[i]
		if f != transaction.Files[i] || f.Path != path || f.Stage == "" || f.Backup == "" || !accessUpgradeSHA(f.OldSHA) || !accessUpgradeSHA(f.NewSHA) {
			return false
		}
	}
	digest, err := g.exeDigest()
	if err != nil || digest != installed.Files[0].NewSHA {
		return false
	}
	// The old agent may have renamed its terminal journal without syncing its
	// directory yet. Confirm durability, then reject either record changing.
	if g.syncDir(g.dir) != nil {
		return false
	}
	installedAfter, err := g.readFile(installedPath)
	if err != nil || !bytes.Equal(installedData, installedAfter) {
		return false
	}
	transactionAfter, err := g.readFile(transactionPath)
	return err == nil && bytes.Equal(transactionData, transactionAfter)
}

func accessUpgradeSHA(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

// A process keeps executing the same inode after a replacement or rollback.
// Cache that inode's digest across all Service instances, never the path's digest.
func accessExecutableDigest(open func() (io.ReadCloser, error)) func() (string, error) {
	return sync.OnceValues(func() (string, error) {
		f, err := open()
		if err != nil {
			return "", err
		}
		h := sha256.New()
		_, readErr := io.Copy(h, f)
		closeErr := f.Close()
		if readErr != nil {
			return "", readErr
		}
		if closeErr != nil {
			return "", closeErr
		}
		return fmt.Sprintf("%x", h.Sum(nil)), nil
	})
}

func (s *Service) accessUpgradeCommitted() bool {
	if s.accessCanMigrate != nil {
		return s.accessCanMigrate()
	}
	return accessPlatformUpgradeCommitted()
}
