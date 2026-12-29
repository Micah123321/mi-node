package updateagent

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func removeRegular(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return err
	}
	return os.Remove(path)
}

func cleanupOrphanedStages(dir string, activeFiles [2]FileState) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var result error
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, ".mi-node.stage-") && !strings.HasPrefix(name, ".xbctl.stage-") {
			continue
		}
		path := filepath.Join(dir, name)
		if path == filepath.Clean(activeFiles[0].Stage) || path == filepath.Clean(activeFiles[1].Stage) {
			continue
		}
		result = errors.Join(result, removeRegular(path))
	}
	return result
}

// CleanupStages requires the binary lock and a successfully checked journal.
func (e *Engine) CleanupStages(t *Transaction) error {
	var active [2]FileState
	if t != nil && !t.Resolved {
		active = t.Files
	}
	first := filepath.Dir(e.Paths[0])
	err := cleanupOrphanedStages(first, active)
	if second := filepath.Dir(e.Paths[1]); second != first {
		err = errors.Join(err, cleanupOrphanedStages(second, active))
	}
	return err
}

func (t *Transaction) cleanupResolvedStages() {
	if !t.Resolved {
		return
	}
	for _, f := range t.Files {
		if f.Stage != "" && f.Stage != f.Backup && f.Stage != f.Path {
			_ = removeRegular(f.Stage)
		}
	}
}

const spaceMargin = 64 << 20

// Artifacts already occupy disk when Prepare rechecks the backup budget.
func (e *Engine) checkSpace(pair [2]Artifact) error {
	required := make(map[string]uint64)
	for i, path := range e.Paths {
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		required[filepath.Dir(path)] += uint64(info.Size()) + uint64(pair[i].Size)
	}
	space := e.space
	if space == nil {
		space = availableSpace
	}
	for dir, size := range required {
		free, err := space(dir)
		if errors.Is(err, errors.ErrUnsupported) {
			continue
		}
		if err != nil {
			return err
		}
		if free < size+spaceMargin {
			return fmt.Errorf("insufficient space in %s: available %d, required %d", dir, free, size+spaceMargin)
		}
	}
	return nil
}
