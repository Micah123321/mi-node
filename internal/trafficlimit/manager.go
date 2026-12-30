package trafficlimit

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	StatusNormal    = "normal"
	StatusSuspended = "suspended"

	AccountingModeProxy         = "proxy"
	AccountingModeBidirectional = "bidirectional"
)

type Action int

const (
	ActionNone Action = iota
	ActionSuspend
	ActionResume
)

type Config struct {
	AccountingMode string
	Enabled        bool
	Limit          int64
	ResetDay       int
	ResetTime      string
	Timezone       string
	CurrentUsed    int64
	LastResetAt    int64
	NextResetAt    int64
	SuspendedAt    int64
	Status         string
}

type State struct {
	AccountingMode string `json:"accounting_mode"`
	Used           int64  `json:"used"`
	Suspended      bool   `json:"suspended"`
	LastResetAt    int64  `json:"last_reset_at"`
	NextResetAt    int64  `json:"next_reset_at"`
	SuspendedAt    int64  `json:"suspended_at"`
	Timezone       string `json:"timezone"`
}

type Snapshot struct {
	AccountingMode string `json:"accounting_mode"`
	Enabled        bool   `json:"enabled"`
	Limit          int64  `json:"limit"`
	Used           int64  `json:"used"`
	Suspended      bool   `json:"suspended"`
	LastResetAt    int64  `json:"last_reset_at"`
	NextResetAt    int64  `json:"next_reset_at"`
	SuspendedAt    int64  `json:"suspended_at"`
	Status         string `json:"status"`
}

// This checkpoint survives rewrites by versions whose State has no accounting mode.
// Pending records are written before the legacy-compatible state file.
type accountingCheckpoint struct {
	Version  int    `json:"version"`
	Pending  bool   `json:"pending"`
	State    State  `json:"state"`
	Previous *State `json:"previous,omitempty"`
}

type Manager struct {
	mu               sync.Mutex
	path             string
	now              func() time.Time
	cfg              Config
	state            State
	loadErr          error
	recoveryWarning  error
	persisted        *State
	dirty            bool
	legacyCheckpoint *State
	writeFile        func(string, any) error
}

func New(path string, now func() time.Time) *Manager {
	if now == nil {
		now = time.Now
	}
	m := &Manager{path: path, now: now, writeFile: writeAccountingFile}
	m.loadErr = m.load()
	return m
}

// TakeRecoveryWarning returns and clears the nonfatal startup warning.
func (m *Manager) TakeRecoveryWarning() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	warning := m.recoveryWarning
	m.recoveryWarning = nil
	return warning
}

func (m *Manager) Configure(cfg Config) (Action, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.loadErr != nil {
		return ActionNone, m.loadErr
	}
	cfg = normalizeConfig(cfg)
	wasSuspended := m.state.Suspended
	if err := m.reconcileLegacyLocked(cfg); err != nil {
		return ActionNone, err
	}
	m.cfg = cfg

	if !m.cfg.Enabled {
		m.state = State{AccountingMode: m.cfg.AccountingMode}
		return actionForTransition(wasSuspended, false), m.save()
	}

	now := m.now()
	if m.cfg.LastResetAt > m.state.LastResetAt {
		m.state.Used = maxInt64(0, m.cfg.CurrentUsed)
		m.state.LastResetAt = m.cfg.LastResetAt
		m.state.Suspended = false
		m.state.SuspendedAt = 0
	} else {
		// Convert local usage before comparing the already-converted panel baseline.
		m.state.Used = convertAccountingUsage(m.state.Used, m.state.AccountingMode, m.cfg.AccountingMode)
		if m.cfg.LastResetAt == m.state.LastResetAt {
			// Older cycles must not refill a reset quota.
			m.state.Used = maxInt64(m.state.Used, m.cfg.CurrentUsed)
		}
	}

	m.state.AccountingMode = m.cfg.AccountingMode
	m.state.Timezone = m.cfg.Timezone
	if m.cfg.NextResetAt > m.state.LastResetAt {
		m.state.NextResetAt = m.cfg.NextResetAt
	} else {
		m.refreshNextResetLocked(now)
	}

	if m.state.NextResetAt > 0 && now.Unix() >= m.state.NextResetAt {
		m.resetLocked(now)
	}

	if m.state.Used >= m.cfg.Limit {
		m.state.Suspended = true
		if m.state.SuspendedAt == 0 {
			m.state.SuspendedAt = maxInt64(now.Unix(), m.cfg.SuspendedAt)
		}
	} else {
		m.state.Suspended = false
		m.state.SuspendedAt = 0
	}

	return actionForTransition(wasSuspended, m.state.Suspended), m.save()
}

func (m *Manager) AddTraffic(upload, download int64) (Action, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.loadErr != nil {
		return ActionNone, m.loadErr
	}
	if m.legacyCheckpoint != nil {
		return ActionNone, m.legacyReconciliationError()
	}
	if !m.enabledLocked() {
		return ActionNone, m.retrySaveLocked()
	}

	resetAction, err := m.resetIfDueLocked(m.now())
	if err != nil {
		return resetAction, err
	}

	delta := saturatingAdd(maxInt64(0, upload), maxInt64(0, download))
	if m.cfg.AccountingMode == AccountingModeBidirectional {
		delta = saturatingAdd(delta, delta)
	}
	if delta == 0 {
		return resetAction, m.retrySaveLocked()
	}

	m.state.Used = saturatingAdd(m.state.Used, delta)
	if !m.state.Suspended && m.state.Used >= m.cfg.Limit {
		m.state.Suspended = true
		m.state.SuspendedAt = m.now().Unix()
		return ActionSuspend, m.save()
	}

	return resetAction, m.save()
}

func (m *Manager) CheckReset() (Action, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.loadErr != nil {
		return ActionNone, m.loadErr
	}
	if m.legacyCheckpoint != nil {
		return ActionNone, m.legacyReconciliationError()
	}
	if !m.enabledLocked() {
		return ActionNone, m.retrySaveLocked()
	}

	action, err := m.resetIfDueLocked(m.now())
	if err != nil {
		return action, err
	}
	return action, m.retrySaveLocked()
}

func (m *Manager) CanRun() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loadErr == nil && m.legacyCheckpoint == nil && (!m.enabledLocked() || !m.state.Suspended)
}

func (m *Manager) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	status := StatusNormal
	if m.state.Suspended {
		status = StatusSuspended
	}

	mode := normalizeAccountingMode(m.state.AccountingMode)
	if m.legacyCheckpoint != nil {
		mode = ""
	}
	return Snapshot{
		AccountingMode: mode,
		Enabled:        m.enabledLocked(),
		Limit:          m.cfg.Limit,
		Used:           m.state.Used,
		Suspended:      m.state.Suspended,
		LastResetAt:    m.state.LastResetAt,
		NextResetAt:    m.state.NextResetAt,
		SuspendedAt:    m.state.SuspendedAt,
		Status:         status,
	}
}

func (m *Manager) enabledLocked() bool {
	return m.cfg.Enabled && m.cfg.Limit > 0
}

func (m *Manager) resetIfDueLocked(now time.Time) (Action, error) {
	if m.state.NextResetAt <= 0 || now.Unix() < m.state.NextResetAt {
		return ActionNone, nil
	}
	wasSuspended := m.state.Suspended
	m.resetLocked(now)
	return actionForTransition(wasSuspended, false), m.save()
}

func (m *Manager) resetLocked(now time.Time) {
	m.state.Used = 0
	m.state.Suspended = false
	m.state.SuspendedAt = 0
	// Use the cycle boundary, rather than the later timer tick, as reset identity.
	boundary := scheduledResetAtOrBefore(now, m.cfg).Unix()
	if m.state.NextResetAt > boundary && m.state.NextResetAt <= now.Unix() {
		boundary = m.state.NextResetAt
	}
	m.state.LastResetAt = boundary
	m.state.Timezone = m.cfg.Timezone
	m.state.NextResetAt = nextResetAfter(now, m.cfg).Unix()
}

func (m *Manager) refreshNextResetLocked(now time.Time) {
	if m.cfg.NextResetAt > now.Unix() {
		m.state.NextResetAt = m.cfg.NextResetAt
		return
	}
	if m.state.NextResetAt <= 0 || m.state.NextResetAt <= now.Unix() {
		m.state.NextResetAt = nextResetAfter(now, m.cfg).Unix()
	}
}

// A legacy file can mix a charged baseline with 1x increments. Neither its
// numeric equality with the checkpoint nor a matching current mode proves its
// units: a panel mode change may have occurred while the old writer was active.
func (m *Manager) reconcileLegacyLocked(cfg Config) error {
	checkpoint := m.legacyCheckpoint
	if checkpoint == nil {
		return nil
	}
	if !cfg.Enabled || cfg.LastResetAt > m.state.LastResetAt {
		// Configure will replace the entire usage baseline in these cases.
		m.legacyCheckpoint = nil
		return nil
	}

	// Compare bounds in the requested units, never convert the legacy value as
	// if the historical checkpoint described the legacy writer's current mode.
	upper := convertAccountingUsage(m.state.Used, AccountingModeProxy, cfg.AccountingMode)
	lower := int64(0)
	if checkpoint.LastResetAt == m.state.LastResetAt {
		lower = convertAccountingUsage(checkpoint.Used, checkpoint.AccountingMode, cfg.AccountingMode)
	}
	if cfg.LastResetAt == m.state.LastResetAt {
		lower = maxInt64(lower, cfg.CurrentUsed)
	}
	if lower < upper {
		return m.legacyReconciliationError()
	}
	m.state.Used = lower
	m.state.AccountingMode = cfg.AccountingMode
	m.legacyCheckpoint = nil
	return nil
}

func (m *Manager) legacyReconciliationError() error {
	return fmt.Errorf("legacy traffic accounting units are ambiguous; reconcile %s and its .accounting checkpoint with a current-cycle panel baseline or an explicit reset before restarting", m.path)
}

func (m *Manager) load() error {
	if m.path == "" {
		return nil
	}
	var checkpoint accountingCheckpoint
	checkpointData, err := os.ReadFile(m.path + ".accounting")
	hasCheckpoint := err == nil
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("read traffic accounting checkpoint: %w", err)
	}
	if hasCheckpoint {
		if err := json.Unmarshal(checkpointData, &checkpoint); err != nil {
			return fmt.Errorf("decode traffic accounting checkpoint: %w", err)
		}
		if checkpoint.Version != 1 || checkpoint.State.Used < 0 ||
			(checkpoint.State.AccountingMode != AccountingModeProxy && checkpoint.State.AccountingMode != AccountingModeBidirectional) {
			return fmt.Errorf("invalid traffic accounting checkpoint: version=%d mode=%q", checkpoint.Version, checkpoint.State.AccountingMode)
		}
	}

	data, err := os.ReadFile(m.path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	var state State
	if err == nil {
		err = json.Unmarshal(data, &state)
	}
	if err != nil {
		if hasCheckpoint {
			// Recover the last durable transaction, including a torn legacy write.
			m.state = checkpoint.State
			m.dirty = true
			return nil
		}
		if os.IsNotExist(err) {
			return nil
		}
		// Without a checkpoint, discard even partially decoded legacy fields.
		m.state = State{}
		m.dirty = true
		if len(bytes.TrimSpace(data)) == 0 {
			m.recoveryWarning = fmt.Errorf("empty legacy state file %s", m.path)
		} else {
			m.recoveryWarning = fmt.Errorf("corrupt legacy state file %s: %w", m.path, err)
		}
		return nil
	}

	persisted := state
	m.persisted = &persisted
	m.dirty = !hasCheckpoint || checkpoint.Pending || checkpoint.State != state
	if hasCheckpoint && checkpoint.Pending {
		m.state = checkpoint.State
		// An exact Previous is recoverable even when the target halves usage or
		// disables the quota. Other mode-less files may include intervening traffic.
		if state.AccountingMode == "" && (checkpoint.Previous == nil || state != *checkpoint.Previous) {
			// A legacy writer intervened before commit; its baseline unit is ambiguous.
			return fmt.Errorf("incomplete traffic accounting transaction was changed by a legacy writer; reconcile %s and its .accounting checkpoint before restarting", m.path)
		}
		state = checkpoint.State
	} else if hasCheckpoint && state.AccountingMode == "" {
		if state.LastResetAt < checkpoint.State.LastResetAt {
			state = checkpoint.State
		} else {
			// A checkpoint identifies its own units, not those of a later legacy writer.
			m.legacyCheckpoint = &checkpoint.State
		}
	}
	if m.legacyCheckpoint == nil {
		state.AccountingMode = normalizeAccountingMode(state.AccountingMode)
	}
	state.Used = maxInt64(0, state.Used)
	m.state = state
	return nil
}

func (m *Manager) retrySaveLocked() error {
	// A tick can precede the first panel snapshot. Never checkpoint a blank recovery state.
	if !m.dirty || m.state.AccountingMode == "" {
		return nil
	}
	return m.save()
}

func (m *Manager) save() error {
	if m.path == "" {
		m.dirty = false
		return nil
	}
	if !m.dirty && m.persisted != nil && *m.persisted == m.state {
		return nil
	}
	m.dirty = true
	if err := os.MkdirAll(filepath.Dir(m.path), 0o755); err != nil {
		return err
	}
	checkpoint := accountingCheckpoint{Version: 1, Pending: true, State: m.state, Previous: m.persisted}
	if err := m.writeFile(m.path+".accounting", checkpoint); err != nil {
		return err
	}
	if err := m.writeFile(m.path, m.state); err != nil {
		return err
	}
	persisted := m.state
	m.persisted = &persisted
	checkpoint.Pending = false
	checkpoint.Previous = nil
	if err := m.writeFile(m.path+".accounting", checkpoint); err != nil {
		return err
	}
	m.dirty = false
	return nil
}

func writeAccountingFile(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := file.Chmod(0o644); err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	// Windows does not support syncing a directory through os.File.
	if runtime.GOOS != "windows" {
		dir, err := os.Open(filepath.Dir(path))
		if err != nil {
			return err
		}
		defer dir.Close()
		return dir.Sync()
	}
	return nil
}

func normalizeConfig(cfg Config) Config {
	cfg.AccountingMode = normalizeAccountingMode(cfg.AccountingMode)
	if cfg.Limit <= 0 {
		cfg.Enabled = false
	}
	cfg.ResetDay = clamp(cfg.ResetDay, 1, 31)
	if cfg.ResetDay == 0 {
		cfg.ResetDay = 1
	}
	cfg.ResetTime = normalizeResetTime(cfg.ResetTime)
	cfg.Timezone = normalizeTimezone(cfg.Timezone)
	cfg.CurrentUsed = maxInt64(0, cfg.CurrentUsed)
	return cfg
}

func normalizeAccountingMode(mode string) string {
	if mode == AccountingModeBidirectional {
		return AccountingModeBidirectional
	}
	return AccountingModeProxy
}

func convertAccountingUsage(used int64, fromMode, toMode string) int64 {
	used = maxInt64(0, used)
	fromMode, toMode = normalizeAccountingMode(fromMode), normalizeAccountingMode(toMode)
	if fromMode == toMode {
		return used
	}
	if toMode == AccountingModeBidirectional {
		return saturatingAdd(used, used)
	}
	return used / 2
}

// Both operands are nonnegative byte counts.
func saturatingAdd(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func nextResetAfter(from time.Time, cfg Config) time.Time {
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		loc = time.UTC
	}
	local := from.In(loc)
	hour, minute := parseResetTime(cfg.ResetTime)
	target := targetForMonth(local.Year(), local.Month(), cfg.ResetDay, hour, minute, loc)
	if target.After(local) {
		return target
	}
	next := local.AddDate(0, 1, 0)
	return targetForMonth(next.Year(), next.Month(), cfg.ResetDay, hour, minute, loc)
}

func scheduledResetAtOrBefore(now time.Time, cfg Config) time.Time {
	loc, err := time.LoadLocation(cfg.Timezone)
	if err != nil {
		loc = time.UTC
	}
	local := now.In(loc)
	hour, minute := parseResetTime(cfg.ResetTime)
	target := targetForMonth(local.Year(), local.Month(), cfg.ResetDay, hour, minute, loc)
	if target.After(local) {
		previous := time.Date(local.Year(), local.Month(), 1, 0, 0, 0, 0, loc).AddDate(0, -1, 0)
		return targetForMonth(previous.Year(), previous.Month(), cfg.ResetDay, hour, minute, loc)
	}
	return target
}

func targetForMonth(year int, month time.Month, day, hour, minute int, loc *time.Location) time.Time {

	first := time.Date(year, month, 1, hour, minute, 0, 0, loc)
	lastDay := first.AddDate(0, 1, -1).Day()
	return time.Date(year, month, clamp(day, 1, lastDay), hour, minute, 0, 0, loc)
}

func normalizeResetTime(value string) string {
	hour, minute := parseResetTime(value)
	return fmt.Sprintf("%02d:%02d", hour, minute)
}

func parseResetTime(value string) (int, int) {
	parts := strings.Split(strings.TrimSpace(value), ":")
	if len(parts) != 2 {
		return 0, 0
	}
	hour, errHour := strconv.Atoi(parts[0])
	minute, errMinute := strconv.Atoi(parts[1])
	if errHour != nil || errMinute != nil || hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return 0, 0
	}
	return hour, minute
}

func normalizeTimezone(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "UTC"
	}
	if _, err := time.LoadLocation(value); err != nil {
		return "UTC"
	}
	return value
}

func actionForTransition(wasSuspended, suspended bool) Action {
	switch {
	case !wasSuspended && suspended:
		return ActionSuspend
	case wasSuspended && !suspended:
		return ActionResume
	default:
		return ActionNone
	}
}

func clamp(value, minValue, maxValue int) int {
	if value < minValue {
		return minValue
	}
	if value > maxValue {
		return maxValue
	}
	return value
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
