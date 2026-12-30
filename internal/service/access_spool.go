package service

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/nlog"
)

const maxAccessSpoolBytes = 32 << 20

type accessSpool struct {
	Version          int                         `json:"version"`
	Identity         string                      `json:"identity"`
	Reports          []controlplane.AccessReport `json:"reports"`
	DroppedEntries   int64                       `json:"dropped_entries"`
	Checksum         string                      `json:"checksum"`
	Receipts         []string                    `json:"receipts,omitempty"`
	ReceiptsChecksum string                      `json:"receipts_checksum,omitempty"`
}

func (s *Service) accessSpoolLocation() (string, string, error) {
	path, identity, err := s.spoolLocation()
	if err != nil || path == "" {
		return "", identity, err
	}
	return filepath.Join(filepath.Dir(path), "access-"+identity+".json"), identity, nil
}

func accessChecksum(v accessSpool) string {
	// Old readers ignore the receipt extension, so retain their exact checksum.
	v.Receipts, v.ReceiptsChecksum = nil, ""
	v.Checksum = ""
	data, _ := json.Marshal(v)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

// The progress file is the commit point. Batch files are immutable while live;
// ACK only advances Head, so draining a backlog never rewrites its payloads.
type accessSpoolProgress struct {
	Version        int      `json:"version"`
	Identity       string   `json:"identity"`
	Head           uint64   `json:"head"`
	Tail           uint64   `json:"tail"`
	Bytes          int      `json:"bytes"`
	DroppedEntries int64    `json:"dropped_entries"`
	Checksum       string   `json:"checksum"`
	Receipts       []string `json:"receipts,omitempty"`
}

func accessProgressChecksum(v accessSpoolProgress) string {
	v.Checksum = ""
	data, _ := json.Marshal(v)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func accessBatchPath(path string, sequence uint64) string {
	return filepath.Join(path+".d", fmt.Sprintf("%020d.json", sequence))
}

func encodeAccessBatch(identity string, report controlplane.AccessReport) ([]byte, error) {
	if err := validateAccessReport(report); err != nil {
		return nil, err
	}
	v := accessSpool{Version: 1, Identity: identity, Reports: []controlplane.AccessReport{report}}
	v.Checksum = accessChecksum(v)
	return json.Marshal(v)
}

func readAccessSpool(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxAccessSpoolBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxAccessSpoolBytes {
		return nil, fmt.Errorf("access spool exceeds size limit (preserved)")
	}
	return data, nil
}

func decodeAccessSpool(data []byte, identity string) (accessSpool, error) {
	var v accessSpool
	if err := json.Unmarshal(data, &v); err != nil {
		return v, fmt.Errorf("invalid access spool (preserved): %w", err)
	}
	if v.Version != 1 || v.Identity != identity || v.Checksum != accessChecksum(v) || v.DroppedEntries < 0 || len(v.Reports) > 512 {
		return v, fmt.Errorf("access spool identity/checksum mismatch (preserved)")
	}
	if err := validateAccessReceipts(v.Receipts); err != nil {
		return v, err
	}
	if (len(v.Receipts) > 0 || v.ReceiptsChecksum != "") && v.ReceiptsChecksum != accessReceiptsChecksum(v) {
		return v, fmt.Errorf("access receipt checksum mismatch (preserved)")
	}
	seen := make(map[string]bool, len(v.Reports))
	for i := range v.Reports {
		report := &v.Reports[i]
		if seen[report.ReportID] {
			return v, fmt.Errorf("duplicate access spool ID (preserved)")
		}
		if err := restoreAccessReport(report); err != nil {
			return v, fmt.Errorf("invalid access spool report (preserved): %w", err)
		}
		seen[report.ReportID] = true
	}
	return v, nil
}

// Receipts record consumed IDs only while a durable billing/deferred source may
// replay them. New readers verify the extension; old readers retain v1 decoding
// and ignore it. An old writer can discard it, so it is not an old-reader ACK.
func accessReceiptsChecksum(v accessSpool) string {
	data, _ := json.Marshal(struct {
		Checksum string   `json:"checksum"`
		Receipts []string `json:"receipts"`
	}{accessChecksum(v), v.Receipts})
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

func validateAccessReceipts(receipts []string) error {
	seen := make(map[string]bool, len(receipts))
	for _, id := range receipts {
		if id == "" || len(id) > 128 || seen[id] {
			return fmt.Errorf("invalid access receipt (preserved)")
		}
		seen[id] = true
	}
	return nil
}

func (s *Service) writeAccessProgress(path string, progress accessSpoolProgress) error {
	progress.Checksum = accessProgressChecksum(progress)
	data, err := json.Marshal(progress)
	if err != nil {
		return err
	}
	return writeAccessSpoolAtomic(path, data, path+".d", s.accessFault)
}

func (s *Service) loadAccessSpoolLocked() error {
	if s.accessSpoolLoaded {
		if s.accessSpoolUncertain {
			path, _, err := s.accessSpoolLocation()
			if err != nil {
				return err
			}
			tempDir := filepath.Dir(path)
			if s.accessProgress.Version == 2 {
				tempDir = path + ".d"
			}
			if err := syncAccessPublication(path, tempDir, s.accessFault); err != nil {
				return err
			}
			s.accessSpoolUncertain = false
			if s.accessProgress.Version == 2 {
				s.cleanupAccessSegments(path, s.accessProgress)
			}
		}
		return s.migrateAccessSpoolLocked()
	}
	if err := s.loadAccessSourcesLocked(); err != nil {
		return err
	}
	path, identity, err := s.accessSpoolLocation()
	if err != nil {
		return err
	}
	progress := accessSpoolProgress{Version: 1, Identity: identity}
	var reports []controlplane.AccessReport
	var sizes []int
	missing := true
	if path != "" {
		data, err := readAccessSpool(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err == nil && len(data) == 0 {
			// A lost v2 progress file must not turn live segments into cleanup candidates.
			entries, dirErr := os.ReadDir(path + ".d")
			if dirErr != nil && !errors.Is(dirErr, os.ErrNotExist) {
				return dirErr
			}
			if len(entries) != 0 {
				return fmt.Errorf("empty access progress with possible pending segments in %s.d (preserved)", path)
			}
			nlog.Core().Warn("zero-byte access spool, no details can be recovered", "path", path)
		} else if err == nil {
			missing = false
			var header struct {
				Version int `json:"version"`
			}
			if err := json.Unmarshal(data, &header); err != nil {
				return fmt.Errorf("invalid access spool (preserved): %w", err)
			}
			switch header.Version {
			case 1:
				legacy, err := decodeAccessSpool(data, identity)
				if err != nil {
					return err
				}
				reports = legacy.Reports
				sizes = make([]int, len(reports))
				progress.Tail = uint64(len(reports))
				progress.Bytes = len(data)
				progress.DroppedEntries = legacy.DroppedEntries
				progress.Receipts = legacy.Receipts
			case 2:
				if err := json.Unmarshal(data, &progress); err != nil {
					return err
				}
				if progress.Identity != identity || progress.Checksum != accessProgressChecksum(progress) || progress.Tail < progress.Head || progress.Tail-progress.Head > 512 || progress.Bytes < 0 || !accessProgressFits(progress) || progress.DroppedEntries < 0 {
					return fmt.Errorf("access progress identity/checksum mismatch (preserved)")
				}
				if err := validateAccessReceipts(progress.Receipts); err != nil {
					return err
				}
				seen := make(map[string]bool)
				total := 0
				for sequence := progress.Head; sequence < progress.Tail; sequence++ {
					encoded, err := readAccessSpool(accessBatchPath(path, sequence))
					if err != nil {
						return err
					}
					batch, err := decodeAccessSpool(encoded, identity)
					if err != nil {
						return err
					}
					if len(batch.Reports) != 1 || batch.DroppedEntries != 0 {
						return fmt.Errorf("invalid access segment (preserved)")
					}
					report := batch.Reports[0]
					if seen[report.ReportID] {
						return fmt.Errorf("duplicate access spool ID (preserved)")
					}
					seen[report.ReportID] = true
					reports = append(reports, report)
					sizes = append(sizes, len(encoded))
					total += len(encoded)
					if total > progress.Bytes {
						return fmt.Errorf("access spool byte count mismatch (preserved)")
					}
				}
				if total != progress.Bytes {
					return fmt.Errorf("access spool byte count mismatch (preserved)")
				}
			default:
				return fmt.Errorf("unsupported access spool version (preserved)")
			}
		}
	}
	s.accessQueue, s.accessSizes, s.accessProgress = reports, sizes, progress
	s.accessDropped += progress.DroppedEntries
	s.accessSpoolLoaded = true
	if missing {
		// No on-disk format has been chosen yet. Gate this choice as well.
		if s.accessUpgradeCommitted() {
			s.accessProgress.Version = 2
		}
	} else if progress.Version == 1 {
		return s.migrateAccessSpoolLocked()
	}
	if path != "" && s.accessProgress.Version == 2 {
		s.cleanupAccessSegments(path, s.accessProgress)
	}
	return nil
}

// Called only under accessMu. Until publication succeeds the v1 file remains
// authoritative, including every ACK, eviction and pending loss committed to it.
func (s *Service) migrateAccessSpoolLocked() error {
	if s.accessProgress.Version != 1 || s.accessInFlight != "" || !s.accessUpgradeCommitted() {
		return nil
	}
	path, _, err := s.accessSpoolLocation()
	if err != nil {
		return err
	}
	progress := accessSpoolProgress{Version: 2, Identity: s.accessProgress.Identity, DroppedEntries: s.accessDropped, Receipts: append([]string(nil), s.accessProgress.Receipts...)}
	reports := append([]controlplane.AccessReport(nil), s.accessQueue...)
	sizes := make([]int, 0, len(reports))
	for i, report := range reports {
		encoded, err := encodeAccessBatch(progress.Identity, report)
		if err != nil {
			return err
		}
		sizes = append(sizes, len(encoded))
		progress.Bytes += len(encoded)
		if path != "" {
			if err := s.writeAccessBatch(accessBatchPath(path, uint64(i)), encoded); err != nil {
				return err
			}
		}
	}
	progress.Tail = uint64(len(reports))
	for !accessProgressFits(progress) && len(reports) > 0 {
		progress.Bytes -= sizes[0]
		progress.DroppedEntries += accessReportLoss(reports[0])
		if s.accessSources[reports[0].ReportID] {
			progress.Receipts = append(progress.Receipts, reports[0].ReportID)
		}
		progress.Head++
		reports[0] = controlplane.AccessReport{}
		reports, sizes = reports[1:], sizes[1:]
	}
	if !accessProgressFits(progress) {
		return fmt.Errorf("access progress exceeds spool capacity")
	}
	var publishErr error
	if path != "" {
		if err := s.writeAccessProgress(path, progress); err != nil {
			if !accessWritePublished(err) {
				return err
			}
			publishErr = err
		}
	}
	clear(s.accessQueue[:int(progress.Head)])
	s.accessQueue, s.accessSizes, s.accessProgress = reports, sizes, progress
	s.accessDropped = progress.DroppedEntries
	s.accessSpoolUncertain = publishErr != nil
	if path != "" && publishErr == nil {
		s.cleanupAccessSegments(path, progress)
	}
	return publishErr
}

func accessProgressFits(progress accessSpoolProgress) bool {
	if progress.Version == 1 {
		return progress.Bytes >= 0 && progress.Bytes <= maxAccessSpoolBytes
	}
	progress.Checksum = accessProgressChecksum(progress)
	data, err := json.Marshal(progress)
	return err == nil && progress.Bytes >= 0 && progress.Bytes <= maxAccessSpoolBytes-max(4096, len(data))
}

func (s *Service) nextAccessProgressLocked(drop int, report *controlplane.AccessReport, encoded []byte, dropped int64) (accessSpoolProgress, error) {
	next := s.accessProgress
	next.Receipts = nil
	seen := make(map[string]bool)
	remember := func(id string) {
		if s.accessSources[id] && !seen[id] {
			seen[id] = true
			next.Receipts = append(next.Receipts, id)
		}
	}
	for _, id := range s.accessProgress.Receipts {
		remember(id)
	}
	for _, old := range s.accessQueue[:drop] {
		remember(old.ReportID)
	}
	next.Head += uint64(drop)
	for _, size := range s.accessSizes[:drop] {
		next.Bytes -= size
	}
	if report != nil {
		if next.Tail == ^uint64(0) {
			return next, fmt.Errorf("access spool sequence exhausted")
		}
		next.Tail++
		next.Bytes += len(encoded)
	}
	next.DroppedEntries = dropped
	if next.Version == 1 {
		data, err := s.encodeLegacyAccessQueueLocked(drop, report, next)
		if err != nil {
			return next, err
		}
		next.Bytes = len(data)
	}
	return next, nil
}

func (s *Service) encodeLegacyAccessQueueLocked(drop int, report *controlplane.AccessReport, next accessSpoolProgress) ([]byte, error) {
	reports := append([]controlplane.AccessReport(nil), s.accessQueue[drop:]...)
	if report != nil {
		reports = append(reports, *report)
	}
	v := accessSpool{Version: 1, Identity: next.Identity, Reports: reports, DroppedEntries: next.DroppedEntries, Receipts: next.Receipts}
	v.Checksum = accessChecksum(v)
	if len(v.Receipts) > 0 {
		v.ReceiptsChecksum = accessReceiptsChecksum(v)
	}
	return json.Marshal(v)
}

// Commit a prefix removal and at most one append. A published progress update
// owns its sequence even when directory durability still needs confirmation.
func (s *Service) commitAccessQueueLocked(drop int, report *controlplane.AccessReport, encoded []byte, dropped int64) error {
	if s.accessSpoolUncertain {
		if err := s.loadAccessSpoolLocked(); err != nil {
			return err
		}
	}
	path, _, err := s.accessSpoolLocation()
	if err != nil {
		return err
	}
	next, err := s.nextAccessProgressLocked(drop, report, encoded, dropped)
	if err != nil {
		return err
	}
	if !accessProgressFits(next) {
		return fmt.Errorf("access progress exceeds spool capacity")
	}
	var publishErr error
	if path != "" {
		if next.Version == 1 {
			data, err := s.encodeLegacyAccessQueueLocked(drop, report, next)
			if err != nil {
				return err
			}
			if err := writeAccessSpoolAtomic(path, data, filepath.Dir(path), s.accessFault); err != nil {
				if !accessWritePublished(err) {
					return err
				}
				publishErr = err
			}
		} else {
			if report != nil {
				if err := s.writeAccessBatch(accessBatchPath(path, s.accessProgress.Tail), encoded); err != nil {
					return err
				}
			}
			if err := s.writeAccessProgress(path, next); err != nil {
				if !accessWritePublished(err) {
					return err
				}
				publishErr = err
			}
			if publishErr == nil {
				for sequence := s.accessProgress.Head; sequence < next.Head; sequence++ {
					s.removeAccessGarbage(accessBatchPath(path, sequence))
				}
			}
		}
	}
	clear(s.accessQueue[:drop])
	s.accessQueue = s.accessQueue[drop:]
	s.accessSizes = s.accessSizes[drop:]
	if report != nil {
		s.accessQueue = append(s.accessQueue, *report)
		s.accessSizes = append(s.accessSizes, len(encoded))
	}
	if len(s.accessQueue) == 0 {
		s.accessQueue, s.accessSizes = nil, nil
	}
	s.accessProgress = next
	s.accessDropped = dropped
	s.accessSpoolUncertain = publishErr != nil
	return publishErr
}

// Cleanup only touches the instance's own segment directory. Shared config-dir
// temp files and unrecognized names are never candidates for deletion.
func (s *Service) cleanupAccessSegments(path string, progress accessSpoolProgress) {
	entries, err := os.ReadDir(path + ".d")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		nlog.Core().Warn("access segment cleanup failed", "error", err)
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		sequence, err := strconv.ParseUint(strings.TrimSuffix(name, ".json"), 10, 64)
		orphan := err == nil && name == fmt.Sprintf("%020d.json", sequence) && (sequence < progress.Head || sequence >= progress.Tail)
		temporary := strings.HasPrefix(name, ".access-") && strings.HasSuffix(name, ".tmp")
		if orphan || temporary {
			s.removeAccessGarbage(filepath.Join(path+".d", name))
		}
	}
}

func (s *Service) removeAccessGarbage(path string) {
	remove := os.Remove
	if s.accessIO != nil && s.accessIO.remove != nil {
		remove = s.accessIO.remove
	}
	if err := remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		nlog.Core().Warn("access segment cleanup failed", "error", err)
	}
}

// The first access worker may start before the accounting worker. Read its
// durable sources without sharing accounting-worker-owned slices across threads.
func (s *Service) loadAccessSourcesLocked() error {
	if s.accessSourcesLoaded {
		return nil
	}
	path, identity, err := s.spoolLocation()
	if err != nil {
		return err
	}
	if s.accessSources == nil {
		s.accessSources = make(map[string]bool)
	}
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		// Match loadReportSpool: a zero-byte file has no replay sources.
		if err == nil && len(data) > 0 {
			var v reportSpool
			if err := json.Unmarshal(data, &v); err != nil {
				return err
			}
			if v.Version != 1 || v.Identity != identity || v.Checksum != spoolChecksum(v) || (v.AccessChecksum != "" && v.AccessChecksum != spoolAccessChecksum(v)) {
				return fmt.Errorf("invalid access replay sources (preserved)")
			}
			hasAccess := v.DeferredAccess != nil
			for _, b := range v.Batches {
				hasAccess = hasAccess || b.Access != nil
			}
			if hasAccess && v.AccessChecksum == "" {
				return fmt.Errorf("access replay source checksum missing (preserved)")
			}
			for _, b := range v.Batches {
				if b.Access != nil {
					s.accessSources[b.Access.ReportID] = true
				}
			}
			for _, report := range v.DeferredAccess {
				s.accessSources[report.ReportID] = true
			}
		}
	}
	s.accessSourcesLoaded = true
	return nil
}

// Restore only after checking all on-disk checksums, including receipts. Old
// collectors overwrote LastSeen on every packet, even across a clock step.
// Keep replay deterministic by using only times stored in this report.
func restoreAccessReport(report *controlplane.AccessReport) error {
	if err := validateAccessEnvelope(*report); err != nil {
		return err
	}
	reordered, unknown := 0, 0
	for i := range report.Entries {
		e := &report.Entries[i]
		if orderAccessTimes(e) {
			reordered++
		}
		if !validAccessInterval(*e, report.ObservedAt) {
			// An entire bucket can be left in the future after a large step.
			// Keep the bytes and all other rows, without inventing timestamps
			// for a known destination. The historical bucket size is unknown.
			at := report.ObservedAt
			*e = access.Entry{UserID: e.UserID, Upload: e.Upload, Download: e.Download,
				Network: "unknown", DomainSource: "unknown", BucketAt: at, FirstSeen: at, LastSeen: at}
			report.Coverage = "partial"
			report.DroppedEntries++
			unknown++
		}
	}
	if err := validateAccessReport(*report); err != nil {
		return err
	}
	if reordered+unknown > 0 {
		nlog.Core().Warn("recovered access timestamps after clock rollback", "reordered", reordered, "unattributed", unknown)
	}
	return nil
}

func validateAccessEnvelope(report controlplane.AccessReport) error {
	if report.Version != 1 || report.ReportID == "" || len(report.ReportID) > 128 || report.BillingReportID == "" || len(report.BillingReportID) > 128 || len(report.Entries) > maxAccessEntries || report.ObservedAt <= 0 || report.ObservedAt > maxAccessTimestamp || report.DroppedEntries < 0 {
		return fmt.Errorf("invalid access report envelope")
	}
	if report.Coverage != "complete" && report.Coverage != "partial" {
		return fmt.Errorf("invalid access coverage")
	}
	return nil
}

func validateAccessReport(report controlplane.AccessReport) error {
	if err := validateAccessEnvelope(report); err != nil {
		return err
	}
	sums := make(map[int][2]int64)
	for _, e := range report.Entries {
		budget, exists := report.Totals[e.UserID]
		if !exists || e.UserID <= 0 || e.Upload < 0 || e.Download < 0 || !validAccessInterval(e, report.ObservedAt) {
			return fmt.Errorf("invalid destination entry")
		}
		sum := sums[e.UserID]
		if e.Upload > budget[0]-sum[0] || e.Download > budget[1]-sum[1] {
			return fmt.Errorf("destination bytes exceed batch total")
		}
		sums[e.UserID] = [2]int64{sum[0] + e.Upload, sum[1] + e.Download}
	}
	for uid, total := range report.Totals {
		if uid <= 0 || total[0] < 0 || total[1] < 0 || sums[uid] != total {
			return fmt.Errorf("destination bytes do not match batch total")
		}
	}
	return nil
}

type accessSpoolIO struct {
	fault  func(path, stage string) error
	remove func(path string) error
}

type accessPublishedError struct{ err error }

func (e *accessPublishedError) Error() string {
	return "access write published; directory confirmation pending: " + e.err.Error()
}
func (e *accessPublishedError) Unwrap() error { return e.err }
func accessWritePublished(err error) bool {
	var published *accessPublishedError
	return errors.As(err, &published)
}

func (s *Service) accessFault(path, stage string) error {
	if s.accessIO != nil && s.accessIO.fault != nil {
		return s.accessIO.fault(path, stage)
	}
	return nil
}

func (s *Service) writeAccessBatch(path string, data []byte) error {
	return writeAccessSpoolAtomic(path, data, filepath.Dir(path), s.accessFault)
}

func writeAccessSpool(path string, data []byte) error {
	return writeAccessSpoolAtomic(path, data, filepath.Dir(path), nil)
}

func syncAccessPublication(path, tempDir string, fault func(string, string) error) error {
	for _, dir := range []string{tempDir, filepath.Dir(path)} {
		if err := syncAccessDirectory(path, dir, fault); err != nil {
			return err
		}
		if dir == filepath.Dir(path) {
			break
		}
	}
	return nil
}

func syncAccessDirectory(path, dir string, fault func(string, string) error) error {
	check := func(stage string) error {
		if fault != nil {
			return fault(path, stage)
		}
		return nil
	}
	if err := check("dir-open"); err != nil {
		return err
	}
	var d *os.File
	if runtime.GOOS != "windows" {
		var err error
		d, err = os.Open(dir)
		if err != nil {
			return err
		}
	}
	syncErr := check("dir-sync")
	if syncErr == nil && d != nil {
		syncErr = d.Sync()
	}
	var closeErr error
	if d != nil {
		closeErr = d.Close()
	}
	closeFault := check("dir-close")
	return errors.Join(syncErr, closeErr, closeFault)
}

func writeAccessSpoolAtomic(path string, data []byte, tempDir string, fault func(string, string) error) error {
	if err := os.MkdirAll(tempDir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(tempDir, ".access-*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if fault != nil {
		if err := fault(path, "before-rename"); err != nil {
			return err
		}
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	if err := syncAccessPublication(path, tempDir, fault); err != nil {
		return &accessPublishedError{err: err}
	}
	return nil
}
