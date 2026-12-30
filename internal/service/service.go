package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/bandwidthcheck"
	"github.com/micah123321/mi-node/internal/cert"
	"github.com/micah123321/mi-node/internal/cert/dnsproviders"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/gfwcheck"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/kernel/singbox"
	"github.com/micah123321/mi-node/internal/kernel/xray"
	"github.com/micah123321/mi-node/internal/limiter"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/micah123321/mi-node/internal/monitor"
	"github.com/micah123321/mi-node/internal/nlog"
	"github.com/micah123321/mi-node/internal/panel"
	"github.com/micah123321/mi-node/internal/readiness"
	"github.com/micah123321/mi-node/internal/tracker"
	"github.com/micah123321/mi-node/internal/trafficlimit"
)

// ShutdownReportTimeout includes the in-flight report, kernel drain and final send.
const ShutdownReportTimeout = 90 * time.Second

const authoritativeUserInterval = 5 * time.Minute

type Service struct {
	cfg          *config.Config
	source       controlplane.Source
	sink         controlplane.Sink
	kernel       kernel.Kernel
	tracker      *tracker.Tracker
	trafficLimit *trafficlimit.Manager
	limiter      *limiter.Limiter
	speedTracker *limiter.SpeedTracker
	cert         *cert.Manager

	lastConfig *model.NodeSpec
	lastUsers  []model.UserSpec

	// nodeLog is the logger with node context for this service instance.
	nodeLog *nlog.NodeLog

	// appliedState tracks the configuration and users that are currently
	// successfully running in the kernel.
	appliedState struct {
		Config *model.NodeSpec
		Users  []model.UserSpec
	}

	pushInterval int // seconds
	pullInterval int // seconds

	userApplyPending   bool
	stateRevision      uint64     // invalidates polls even when a WS event repeats the same values
	lastUserHash       string     // hash of user list for change detection
	lastConfigHash     string     // hash of protocol settings for change detection
	configApplyPending bool       // retry a config that has not reached the kernel
	pullBackoff        apiBackoff // backoff for panel pull failures
	pushBackoff        apiBackoff // backoff for panel push failures

	// pushActive prevents overlapping push/pull goroutines.
	pushActive           atomic.Bool
	reportMu             sync.Mutex // admission only; never held during HTTP
	reportWG             sync.WaitGroup
	reportStopping       bool
	pendingReport        *controlplane.ReportPayload
	reportQueue          []*controlplane.ReportPayload
	spoolLoaded          bool
	accessMu             sync.Mutex
	accessConfig         access.Config
	accessPending        []access.Entry
	accessDropped        int64 // pending queue losses; moved only by an access commit
	accessSampleDropped  int64
	accessInFlight       string
	accessSources        map[string]bool // billing/deferred IDs that may still replay
	accessSourcesLoaded  bool
	accessSpoolUncertain bool
	accessIO             *accessSpoolIO
	accessCanMigrate     func() bool // nil uses the committed update-agent record
	accessQueue          []controlplane.AccessReport
	accessProgress       accessSpoolProgress
	accessSizes          []int
	accessSpoolLoaded    bool
	deferredAccess       []controlplane.AccessReport
	accessActive         atomic.Bool
	accessBackoff        apiBackoff
	pullActive           atomic.Bool
	gfwCheckActive       atomic.Bool
	// pullResults delivers async pullViaAPI results back to the main goroutine.
	pullResults chan pullResult

	// Only the main loop applies authoritative bandwidth states to the kernel.
	bandwidthBlocked bool
	bandwidthStates  chan bandwidthcheck.State

	wsClient         controlplane.PushClient        // Push client (nil if push is not enabled)
	wsEvents         chan controlplane.Event        // receives data events from push transport
	wsStatusCh       chan controlplane.StatusChange // receives push connectivity notifications
	wsCancel         context.CancelFunc             // cancels the WS client goroutine
	wsDisconnectAt   time.Time                      // when WS last disconnected (zero if connected)
	wsResyncPending  atomic.Bool
	wsResyncRevision uint64 // Main-loop generation of authoritative reconciliation requests.
	machineMailbox   *controlplane.NodeMailbox
	machineMailboxCh <-chan struct{}

	egressProbeMu   sync.RWMutex
	lastEgressProbe EgressDialCheckResult

	// metricsMu: lastUsers, lastConfig, wsClient, wsDisconnectAt (buildMetrics vs main loop).
	metricsMu sync.RWMutex
}

// pullResult carries the outcome of an async pullViaAPI back to the main goroutine.
type pullResult struct {
	config            *model.NodeSpec
	users             []model.UserSpec
	configHash        string
	userHash          string
	baseConfig        *model.NodeSpec
	baseUserHash      string
	baseStateRevision uint64
	stateCaptured     bool
	resyncRevision    uint64
	err               error
}

// apiBackoff implements simple exponential backoff for API failures.
type apiBackoff struct {
	mu            sync.Mutex
	skipRemaining int
	failureDelay  int
}

func cancellationOnly(err error) bool {
	if err == nil {
		return false
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !cancellationOnly(child) {
				return false
			}
		}
		return true
	}
	if wrapped := errors.Unwrap(err); wrapped != nil {
		return cancellationOnly(wrapped)
	}
	return err == context.Canceled
}

func positiveSecondsOrDefault(v, fallback int) time.Duration {
	if v <= 0 {
		v = fallback
	}
	return time.Duration(v) * time.Second
}

func (b *apiBackoff) shouldSkip() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.skipRemaining > 0 {
		b.skipRemaining--
		return true
	}
	return false
}

func (b *apiBackoff) onSuccess() {
	b.mu.Lock()
	b.skipRemaining = 0
	b.failureDelay = 0
	b.mu.Unlock()
}

func (b *apiBackoff) onFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failureDelay == 0 {
		b.failureDelay = 1
	} else if b.failureDelay < 8 {
		b.failureDelay *= 2
	}
	b.skipRemaining = b.failureDelay
}

func New(cfg *config.Config) *Service {
	var cp controlplane.ControlPlane
	if cfg.IsStandalone() {
		cp = controlplane.NewLocalControlPlane(cfg)
	} else {
		cp = controlplane.NewPanelControlPlane(cfg.Panel, cfg.WS, cfg.Kernel)
	}
	return newService(cfg, cp)
}

func NewWithControlPlane(cfg *config.Config, cp controlplane.ControlPlane) *Service {
	return newService(cfg, cp)
}

func newService(cfg *config.Config, cp controlplane.ControlPlane) *Service {
	certMgr := cert.NewManager(cfg.Cert)

	var k kernel.Kernel
	switch cfg.Kernel.Type {
	case "singbox":
		k = singbox.New(cfg.Kernel)
	case "xray":
		k = xray.New(cfg.Kernel)
	default:
		nlog.Core().Warn("unsupported kernel type, defaulting to sing-box", "type", cfg.Kernel.Type)
		k = singbox.New(cfg.Kernel)
	}

	l := limiter.New()
	st := limiter.NewSpeedTracker(l)
	quota := trafficlimit.New(filepath.Join(cfg.Kernel.ConfigDir, "traffic-limit-state.json"), time.Now)
	if warning := quota.TakeRecoveryWarning(); warning != nil {
		nlog.Core().Warn("recovered from invalid legacy traffic limit state without a checkpoint, will rebuild from panel configuration", "reason", warning)
	}

	return &Service{
		cfg:             cfg,
		source:          cp,
		sink:            cp,
		kernel:          k,
		tracker:         tracker.New(),
		trafficLimit:    quota,
		limiter:         l,
		speedTracker:    st,
		cert:            certMgr,
		wsEvents:        make(chan controlplane.Event, 16),
		wsStatusCh:      make(chan controlplane.StatusChange, 4),
		pullResults:     make(chan pullResult, 1),
		bandwidthStates: make(chan bandwidthcheck.State, 1),
	}
}

func (s *Service) Run(ctx context.Context) (runErr error) {
	parentCtx := ctx
	ctx, cancel := context.WithCancel(ctx)
	enteredLoop := false
	defer func() {
		// Reload can retire a sibling while it is still starting. Only its pure
		// cancellation is normal; real startup and final-report failures survive.
		if !enteredLoop && parentCtx.Err() == context.Canceled && cancellationOnly(runErr) {
			runErr = nil
		}
		cancel()
		if panel.IsNodeRemoved(runErr) {
			s.reportMu.Lock()
			s.reportStopping = true
			s.reportMu.Unlock()
			s.reportWG.Wait()
		}
	}()
	if err := s.checkNode(ctx); panel.IsNodeRemoved(err) {
		return err
	}
	readyKey := readiness.Key(s.cfg.InstanceID, s.cfg.Panel.URL, s.cfg.Panel.NodeID)
	readiness.Set(ctx, readyKey, false)
	defer readiness.Set(ctx, readyKey, false)
	stopBandwidth, err := s.startBandwidthRunner(ctx)
	defer stopBandwidth()
	if err != nil {
		return err
	}
	if s.sink.SupportsReporting() {
		if err := s.loadBillingQueue(); err != nil {
			return err
		}
	}
	// Start cert manager (handles auto-TLS or manual cert verification)
	if err := s.cert.Start(ctx); err != nil {
		return fmt.Errorf("cert manager: %w", err)
	}
	defer s.cert.Stop()

	// Handshake: get WS config + initial data in one call
	if err := s.initialSetup(ctx); err != nil {
		return fmt.Errorf("initial setup: %w", err)
	}
	defer s.kernel.Stop()
	stopHostStatus := s.startHostStatus(ctx)
	defer stopHostStatus()

	// Set up tickers
	trackTicker := time.NewTicker(positiveSecondsOrDefault(s.cfg.Node.TrackInterval, 10))
	pushInterval := time.Duration(math.Max(float64(s.pushInterval), 5)) * time.Second
	pullInterval := positiveSecondsOrDefault(s.pullInterval, 60)
	reportTicker := time.NewTicker(pushInterval)
	pullTicker := time.NewTicker(pullInterval)
	userResyncTicker := time.NewTicker(authoritativeUserInterval)
	deviceReportTicker := time.NewTicker(positiveSecondsOrDefault(s.cfg.Node.DeviceReportInterval, 30))
	gfwCheckTicker := time.NewTicker(positiveSecondsOrDefault(s.cfg.Node.GFWCheckInterval, 60))

	// WS discovery: when in REST-only mode, periodically re-handshake to check
	// if WS has been enabled. When WS is disconnected for too long, re-check
	// if it's still available.
	wsDiscoveryTicker := time.NewTicker(positiveSecondsOrDefault(s.cfg.WS.DiscoveryInterval, 300))

	defer trackTicker.Stop()
	defer reportTicker.Stop()
	defer pullTicker.Stop()
	defer userResyncTicker.Stop()
	defer deviceReportTicker.Stop()
	defer gfwCheckTicker.Stop()
	defer wsDiscoveryTicker.Stop()

	s.startWSClient(ctx)
	enteredLoop = true

	for {
		// A nil machine snapshot is not initialized, even when its WS loop is running.
		initialized := s.lastConfig != nil && (s.kernel.IsRunning() || len(s.lastUsers) == 0 || s.runBlocked())
		readiness.Set(ctx, readyKey, initialized)
		select {
		case <-ctx.Done():
			return s.shutdownReports()

		case <-trackTicker.C:
			s.trackAndEnforce(ctx)

		case <-s.cert.RenewalEvents():
			s.applyCertificateRenewal(ctx, s.cert.CertRenewed())

		case <-reportTicker.C:
			s.pushReportAsync()

		case <-deviceReportTicker.C:
			s.reportDevices()

		case <-gfwCheckTicker.C:
			s.pullGFWCheckTask(ctx)

		case <-userResyncTicker.C:
			s.reconcileUsers(ctx)

		case <-pullTicker.C:
			// Push normally replaces polling, but a stale response requires reconciliation.
			if s.wsClient != nil && s.wsClient.IsConnected() && !s.wsResyncPending.Load() && !s.configApplyPending && !s.userApplyPending {
				s.checkNodeAsync(ctx)
				continue
			}
			if s.configApplyPending || s.userApplyPending || s.wsResyncPending.Load() {
				if source, ok := s.source.(interface{ RequestResync() }); ok {
					source.RequestResync()
				}
			}
			nlog.Core().Debug("polling from API for reconciliation")
			s.pullViaAPIAsync(ctx)

		case state := <-s.bandwidthStates:
			s.applyBandwidthState(state)

		case result := <-s.pullResults:
			if result.err != nil {
				return result.err
			}
			s.applyPullResult(ctx, result)

		case <-wsDiscoveryTicker.C:
			s.wsDiscovery(ctx)

		case status := <-s.wsStatusCh:
			s.handleWSStatus(ctx, status)

		case <-s.machineMailboxCh:
			s.drainMachineMailbox(ctx)

		case event := <-s.wsEvents:
			s.handleWSEvent(ctx, event)
		}
	}
}

func (s *Service) initialSetup(ctx context.Context) error {
	// Register speed limit lookup with kernel unconditionally (before push/poll branch).
	s.kernel.SetSpeedLimitFunc(s.speedTracker.GetLimiter)
	s.kernel.SetDeviceLimitFunc(s.limiter.GetDeviceLimitByUUID)

	bootstrap, err := s.source.Initial(ctx, s.wsMetrics, s.wsEvents, s.wsStatusCh)
	if err != nil {
		return err
	}

	if s.cfg.Node.PushInterval == 0 && bootstrap.PushInterval > 0 {
		s.pushInterval = bootstrap.PushInterval
	} else {
		s.pushInterval = s.cfg.Node.PushInterval
	}
	if s.pushInterval == 0 {
		s.pushInterval = 60
	}

	if s.cfg.Node.PullInterval == 0 && bootstrap.PullInterval > 0 {
		s.pullInterval = bootstrap.PullInterval
	} else {
		s.pullInterval = s.cfg.Node.PullInterval
	}
	if s.pullInterval == 0 {
		s.pullInterval = 60
	}

	if bootstrap.Push != nil {
		s.wsClient = bootstrap.Push
	}
	s.machineMailbox = bootstrap.Mailbox
	if s.machineMailbox != nil {
		s.machineMailboxCh = s.machineMailbox.NotifyCh()
	}
	if bootstrap.Config == nil {
		if bootstrap.Push != nil {
			// In machine mode a shared WS client may be available before the first
			// per-node snapshot arrives. In that case we wait for subsequent WS/REST
			// updates instead of failing startup.
			return nil
		}
		return fmt.Errorf("initial config is nil")
	}
	if err := validateNodeRuntime(s.cfg, s.kernel.Protocols(), bootstrap.Config, s.cert.TLSCert()); err != nil {
		return err
	}

	s.metricsMu.Lock()
	s.lastConfig = bootstrap.Config
	s.metricsMu.Unlock()
	s.lastConfigHash = computeConfigHash(bootstrap.Config)
	s.configureTrafficLimit(bootstrap.Config)
	s.configureAccess(bootstrap.Config)
	s.updateUserState(bootstrap.Users)

	nlog.Core().Info("initial snapshot ready",
		"protocol", bootstrap.Config.Protocol,
		"port", bootstrap.Config.ServerPort,
		"users", len(bootstrap.Users),
	)

	if len(bootstrap.Users) == 0 {
		nlog.Core().Warn("no users, kernel will not start until users are available")
		s.markMailboxReadyAndDrain(ctx)
		return nil
	}

	s.applyRemoteOverrides(ctx, bootstrap.Config)
	if s.runBlocked() {
		nlog.Core().Warn("kernel start skipped by node policy")
		s.markMailboxReadyAndDrain(ctx)
		return nil
	}
	if !s.startKernel(bootstrap.Config, bootstrap.Users) {
		return fmt.Errorf("start kernel")
	}
	s.markMailboxReadyAndDrain(ctx)
	return nil
}

// applyRemoteOverrides updates service-level settings (log level, cert config)
// from the panel's NodeConfig. Returns true if cert paths changed (kernel restart needed).
func (s *Service) applyRemoteOverrides(ctx context.Context, nc *model.NodeSpec) bool {
	if nc == nil {
		return false
	}

	// Dynamic Log Level (Kernel)
	if nc.KernelLogLevel != "" && nc.KernelLogLevel != s.cfg.Kernel.LogLevel {
		nlog.Core().Info("cert: kernel log level override", "old", s.cfg.Kernel.LogLevel, "new", nc.KernelLogLevel)
		s.cfg.Kernel.LogLevel = nc.KernelLogLevel
	}

	// Certificate configuration from panel (panel-first: takes precedence over local config)
	if nc.CertConfig != nil {
		return s.applyNodeCert(ctx, nc.CertConfig)
	}

	// Legacy fields (deprecated: prefer cert_config)
	if nc.AutoTLS != s.cfg.Cert.AutoTLS {
		nlog.Core().Info("cert: auto_tls policy changed (deprecated field)", "new", nc.AutoTLS)
		s.cfg.Cert.AutoTLS = nc.AutoTLS
	}
	if nc.Domain != "" && nc.Domain != s.cfg.Cert.Domain {
		s.cfg.Cert.Domain = nc.Domain
	}

	return false
}

func (s *Service) configureTrafficLimit(nc *model.NodeSpec) {
	if s.trafficLimit == nil || nc == nil {
		return
	}
	action, err := s.trafficLimit.Configure(trafficLimitConfigFromSpec(nc.TrafficLimit))
	if err != nil {
		nlog.Core().Warn("traffic limit state update failed", "error", err)
		return
	}
	s.handleTrafficLimitAction(action)
}

func (s *Service) handleTrafficLimitAction(action trafficlimit.Action) {
	switch action {
	case trafficlimit.ActionSuspend:
		if s.kernel.IsRunning() {
			nlog.Core().Warn("stopping kernel because node traffic limit was reached")
			s.kernel.Stop()
		}
	case trafficlimit.ActionResume:
		nlog.Core().Info("node traffic limit reset, attempting to resume kernel")
		if !s.kernel.IsRunning() && s.lastConfig != nil && len(s.lastUsers) > 0 {
			s.startKernel(s.lastConfig, s.lastUsers)
		}
	}
}

func trafficLimitConfigFromSpec(spec *model.TrafficLimitSpec) trafficlimit.Config {
	if spec == nil {
		return trafficlimit.Config{}
	}
	return trafficlimit.Config{
		AccountingMode: spec.AccountingMode,
		Enabled:        spec.Enabled,
		Limit:          spec.Limit,
		ResetDay:       spec.ResetDay,
		ResetTime:      spec.ResetTime,
		Timezone:       spec.Timezone,
		CurrentUsed:    spec.CurrentUsed,
		LastResetAt:    spec.LastResetAt,
		NextResetAt:    spec.NextResetAt,
		SuspendedAt:    spec.SuspendedAt,
		Status:         spec.Status,
	}
}

// applyPanelCert converts a panel CertConfig into the local config format and
// reconfigures the cert manager. Reports whether cert paths changed.
func (s *Service) applyNodeCert(ctx context.Context, newCfg *config.CertConfig) bool {
	if newCfg == nil {
		return false
	}
	cfgCopy := *newCfg
	cfgCopy.CertDir = s.cfg.Cert.CertDir

	changed, err := s.cert.Reconfigure(ctx, cfgCopy)
	if err != nil {
		nlog.Core().Error("failed to apply runtime cert config", "mode", cfgCopy.CertMode, "error", err)
		return false
	}
	s.cfg.Cert = cfgCopy
	if changed {
		msg := fmt.Sprintf("cert: material updated, has_cert=%v", s.cert.HasCert())
		if s.nodeLog != nil {
			s.nodeLog.Info(msg)
		} else {
			nlog.Core().Info(msg)
		}
	}
	return changed
}

// ensureTLSCertificate makes sure TLS-only inbounds have usable certificate
// files before the kernel starts or reloads.
func (s *Service) ensureTLSCertificate(ctx context.Context, nc *model.NodeSpec) error {
	if !nodeNeedsTLSCertificate(nc) {
		return nil
	}

	if certFilesAvailable(s.cert.CertFile(), s.cert.KeyFile()) {
		return nil
	}

	if s.cert.CertFile() != "" || s.cert.KeyFile() != "" {
		return fmt.Errorf("%s requires TLS certificates, but configured files are unavailable (cert=%q key=%q)",
			nc.Protocol, s.cert.CertFile(), s.cert.KeyFile())
	}

	newCfg := s.cfg.Cert
	newCfg.CertMode = "self"
	if newCfg.Domain == "" {
		newCfg.Domain = inferCertificateDomain(nc)
	}

	if _, err := s.cert.Reconfigure(ctx, newCfg); err != nil {
		return fmt.Errorf("auto-generate self-signed certificate: %w", err)
	}
	s.cfg.Cert = newCfg

	if !certFilesAvailable(s.cert.CertFile(), s.cert.KeyFile()) {
		return fmt.Errorf("%s requires TLS certificates, but self-signed fallback did not produce usable files", nc.Protocol)
	}

	slog.Info("cert: auto-enabled self-signed certificate for TLS inbound",
		"protocol", nc.Protocol,
		"domain", newCfg.Domain,
		"cert", s.cert.CertFile(),
	)
	return nil
}

// nodeNeedsTLSCertificate reports whether the node protocol requires a server
// certificate/key pair rather than plaintext or Reality-only settings.
func nodeNeedsTLSCertificate(nc *model.NodeSpec) bool {
	if nc == nil {
		return false
	}

	switch nc.Protocol {
	case "tuic", "hysteria", "anytls":
		return true
	case "vmess", "vless", "trojan", "naive", "http":
		return nc.TLS == 1
	default:
		return false
	}
}

// inferCertificateDomain picks the best host or IP from panel metadata for
// self-signed certificate SAN/CommonName generation.
func inferCertificateDomain(nc *model.NodeSpec) string {
	if nc == nil {
		return "localhost"
	}

	candidates := []string{
		nc.ServerName,
		nc.Host,
		nc.Domain,
	}
	if nc.TLSSettings != nil {
		if sn, ok := nc.TLSSettings["server_name"].(string); ok {
			candidates = append(candidates, sn)
		}
	}
	if nc.CertConfig != nil {
		candidates = append(candidates, nc.CertConfig.Domain)
	}

	for _, candidate := range candidates {
		if domain := normalizeCertificateDomain(candidate); domain != "" {
			return domain
		}
	}

	return "localhost"
}

// normalizeCertificateDomain strips whitespace, ports and IPv6 brackets so
// certificate generation receives a clean host or IP literal.
func normalizeCertificateDomain(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}

	if host, _, err := net.SplitHostPort(value); err == nil {
		return strings.Trim(host, "[]")
	}

	if strings.Contains(value, ",") {
		value = strings.TrimSpace(strings.Split(value, ",")[0])
	}

	return strings.Trim(value, "[]")
}

// certFilesAvailable reports whether both cert/key paths are present on disk.
func certFilesAvailable(certFile, keyFile string) bool {
	if certFile == "" || keyFile == "" {
		return false
	}
	if _, err := os.Stat(certFile); err != nil {
		return false
	}
	if _, err := os.Stat(keyFile); err != nil {
		return false
	}
	return true
}

// startWSClient starts the WS client goroutine if a client is configured.
func (s *Service) startWSClient(ctx context.Context) {
	if s.wsClient == nil {
		return
	}
	wsCtx, wsCancel := context.WithCancel(ctx)
	s.wsCancel = wsCancel
	go s.wsClient.Run(wsCtx)
}

func (s *Service) markMailboxReadyAndDrain(ctx context.Context) {
	if s.machineMailbox == nil {
		return
	}
	// Seed mailbox with bootstrap state so delta events can be applied
	// incrementally instead of always triggering REST reconciliation.
	s.metricsMu.RLock()
	users := s.lastUsers
	config := s.lastConfig
	s.metricsMu.RUnlock()
	s.machineMailbox.SeedBaseline(users, config)
	s.machineMailbox.MarkReady()
	s.drainMachineMailbox(ctx)
}

func (s *Service) drainMachineMailbox(ctx context.Context) {
	if s.machineMailbox == nil {
		return
	}
	state := s.machineMailbox.DrainIfReady()
	if state.HasConfig {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncConfig, Config: state.Config})
	}
	if state.HasUsers {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncUsers, Users: state.Users})
	}
	if state.HasDevices {
		s.handleWSEvent(ctx, controlplane.Event{Type: controlplane.EventSyncDevices, DeviceUsers: state.DeviceUsers})
	}
	if state.NeedsReconcile {
		s.requestWSResync(ctx, "machine_mailbox_reconcile")
	}
}

func (s *Service) reconcileUsers(ctx context.Context) {
	if s.source.SupportsPolling() {
		s.requestWSResync(ctx, "periodic_authoritative_users")
	}
}

func (s *Service) requestWSResync(ctx context.Context, reason string) {
	s.wsResyncRevision++
	s.wsResyncPending.Store(true)
	if source, ok := s.source.(interface{ RequestResync() }); ok {
		source.RequestResync()
	}
	if s.nodeLog != nil {
		s.nodeLog.Warn("ws state may be stale, scheduling REST reconciliation", "reason", reason)
	} else {
		nlog.Core().Warn("ws state may be stale, scheduling REST reconciliation", "reason", reason)
	}
	s.pullViaAPIAsync(ctx)
}

func (s *Service) wsMetrics() map[string]interface{} {
	status := monitor.Collect()
	m := s.buildMetrics(status)
	m["kernel_status"] = s.kernel.IsRunning()
	return m
}

// handleWSStatus reacts to WS connectivity changes.

// - On disconnect: record timestamp, immediately REST poll.
// - On reconnect: clear disconnect timestamp, REST poll to catch missed events.
func (s *Service) handleWSStatus(ctx context.Context, status controlplane.StatusChange) {
	if status.NeedsResync && !status.Connected {
		s.requestWSResync(ctx, "drop_detected")
	}
	if status.Connected {
		s.metricsMu.Lock()
		s.wsDisconnectAt = time.Time{}
		s.metricsMu.Unlock()
		// Use nodeLog if available, otherwise core
		if s.nodeLog != nil {
			s.nodeLog.Info("ws connected")
		} else {
			nlog.Core().Info("ws connected")
		}
		// After reconnect, proactively pull once to ensure we haven't missed
		// any updates during the disconnection window.
		s.requestWSResync(ctx, "reconnected")
	} else {
		s.metricsMu.Lock()
		if s.wsDisconnectAt.IsZero() {
			s.wsDisconnectAt = time.Now()
		}
		s.metricsMu.Unlock()
		if s.nodeLog != nil {
			s.nodeLog.Info("ws disconnected")
		} else {
			nlog.Core().Info("ws disconnected")
		}
		// Clear global device state on disconnect
		s.kernel.ClearGlobalDevices()
		s.pullViaAPIAsync(ctx)
	}
}

// wsDiscovery periodically checks WS availability:
//
//  1. REST-only mode (wsClient == nil): Re-handshake to check if panel now has
//     WS enabled. If so, create and start a WS client. This handles the case
//     where WS was not enabled at startup but enabled later.
//
//  2. WS disconnected for >10 min: Re-handshake to check if WS config changed.
//     If WS is now disabled, stop the WS client and switch to REST-only.
//     If WS config changed (different URL/channel), restart with new config.
func (s *Service) wsDiscovery(ctx context.Context) {
	if !s.source.SupportsDiscovery() {
		return
	}

	needsCheck := false
	if s.wsClient == nil {
		needsCheck = true
		nlog.Core().Debug("push discovery: no push client, checking if control plane enabled push")
	} else if !s.wsDisconnectAt.IsZero() && time.Since(s.wsDisconnectAt) > 10*time.Minute {
		needsCheck = true
		nlog.Core().Debug("push discovery: push disconnected for >10min, re-checking")
	}
	if !needsCheck {
		return
	}

	pushClient, err := s.source.Discover(ctx, s.wsMetrics, s.wsEvents, s.wsStatusCh)
	if err != nil {
		nlog.Core().Debug("push discovery failed", "error", err)
		return
	}
	if s.source.SupportsPolling() {
		s.pullViaAPIAsync(ctx)
	}

	if pushClient != nil {
		if s.wsClient == nil {
			nlog.Core().Info("push discovery: control plane enabled push, creating client")
			s.metricsMu.Lock()
			s.wsClient = pushClient
			s.wsDisconnectAt = time.Time{}
			s.metricsMu.Unlock()
			s.startWSClient(ctx)
		}
	} else if s.wsClient != nil {
		nlog.Core().Info("push discovery: control plane disabled push, switching to polling")
		if s.wsCancel != nil {
			s.wsCancel()
		}
		s.metricsMu.Lock()
		s.wsClient = nil
		s.wsDisconnectAt = time.Time{}
		s.metricsMu.Unlock()
		s.wsCancel = nil
	}
}

// handleWSEvent processes data events received via WebSocket
func (s *Service) handleWSEvent(ctx context.Context, event controlplane.Event) {
	switch event.Type {
	case controlplane.EventSyncConfig:
		if event.Config == nil {
			return
		}
		s.stateRevision++
		if s.applyConfigUpdate(ctx, event.Config, computeConfigHash(event.Config)) {
			s.applyChanges(ctx, true, false)
		}

	case controlplane.EventSyncUsers:
		if event.Users == nil {
			return
		}
		s.stateRevision++
		newHash := computeUserHash(event.Users)
		if newHash == s.lastUserHash && !s.userApplyPending && (s.kernel.IsRunning() || len(event.Users) == 0 || s.runBlocked()) {
			return
		}
		if s.nodeLog != nil {
			s.nodeLog.Info(fmt.Sprintf("users updated, %d users", len(event.Users)))
		}
		s.applyUserUpdate(ctx, event.Users, newHash)

	case controlplane.EventSyncUserDelta:
		if len(event.DeltaUsers) == 0 {
			return
		}
		if s.nodeLog != nil {
			s.nodeLog.Info(fmt.Sprintf("users delta: %s, %d users", event.DeltaAction, len(event.DeltaUsers)))
		}
		s.stateRevision++
		s.applyUserDelta(ctx, event.DeltaAction, event.DeltaUsers)

	case controlplane.EventSyncDevices:
		// Sync global device state
		if event.DeviceUsers != nil {
			s.kernel.UpdateGlobalDevices(event.DeviceUsers)
		}

	case controlplane.EventGFWCheck:
		if event.GFWCheck != nil {
			s.runGFWCheckAsync(ctx, event.GFWCheck)
		}

	default:
		nlog.Core().Debug(fmt.Sprintf("unknown ws event: %v", event.Type))
	}
}

func (s *Service) pullGFWCheckTask(ctx context.Context) {
	if !s.source.SupportsPolling() {
		return
	}
	task, err := s.source.GFWTask(ctx)
	if err != nil {
		nlog.Core().Debug("gfw check task polling failed", "error", err)
		return
	}
	if task == nil {
		return
	}
	s.runGFWCheckAsync(ctx, task)
}

func (s *Service) runGFWCheckAsync(parent context.Context, task *gfwcheck.Task) {
	if task == nil || task.CheckID <= 0 {
		return
	}
	if !s.gfwCheckActive.CompareAndSwap(false, true) {
		nlog.Core().Debug("gfw check already running, skipping", "check_id", task.CheckID)
		return
	}

	go func() {
		defer s.gfwCheckActive.Store(false)

		ctx, cancel := context.WithTimeout(parent, 5*time.Minute)
		defer cancel()

		nlog.Core().Info("gfw check started", "check_id", task.CheckID)
		report := gfwcheck.Run(ctx, *task)
		if err := s.sink.ReportGFWCheck(ctx, report); err != nil {
			nlog.Core().Error("gfw check report failed", "check_id", task.CheckID, "error", err)
			return
		}
		nlog.Core().Info("gfw check reported", "check_id", task.CheckID, "status", report.Status)
	}()
}

// The lightweight V2 existence check also runs while push replaces REST polling.
func (s *Service) checkNode(ctx context.Context) error {
	if source, ok := s.source.(interface{ CheckNode(context.Context) error }); ok {
		return source.CheckNode(ctx)
	}
	return nil
}

func (s *Service) checkNodeAsync(ctx context.Context) {
	if _, ok := s.source.(interface{ CheckNode(context.Context) error }); !ok {
		return
	}
	if !s.pullActive.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer s.pullActive.Store(false)
		if err := s.checkNode(ctx); panel.IsNodeRemoved(err) {
			select {
			case s.pullResults <- pullResult{err: err}:
			case <-ctx.Done():
			}
		}
	}()
}

// pullViaAPIAsync fetches config/users from the panel API in a background
// goroutine and sends the result to pullResults for the main goroutine to apply.
func (s *Service) pullViaAPIAsync(ctx context.Context) {
	if !s.source.SupportsPolling() {
		return
	}
	if !s.pullActive.CompareAndSwap(false, true) {
		nlog.Core().Debug("pull already in progress, skipping")
		return
	}
	if s.pullBackoff.shouldSkip() {
		nlog.Core().Debug("skipping pull due to backoff")
		s.pullActive.Store(false)
		return
	}

	baseConfig := s.lastConfig
	baseUserHash := s.lastUserHash
	resyncRevision := s.wsResyncRevision
	baseStateRevision := s.stateRevision

	go func() {
		var snapshot controlplane.Snapshot
		err := s.checkNode(ctx)
		if !panel.IsNodeRemoved(err) {
			snapshot, err = s.source.Poll(ctx)
		}
		if err != nil {
			var removed *panel.NodeRemovedError
			if errors.As(err, &removed) {
				select {
				case s.pullResults <- pullResult{err: err}:
				case <-ctx.Done():
				}
				s.pullActive.Store(false)
				return
			}
			nlog.Core().Error("poll control plane failed", "error", err)
			s.pullBackoff.onFailure()
			s.pullActive.Store(false)
			return
		}
		s.pullBackoff.onSuccess()

		result := pullResult{baseConfig: baseConfig, baseUserHash: baseUserHash, stateCaptured: true, resyncRevision: resyncRevision, baseStateRevision: baseStateRevision}
		if snapshot.Config != nil {
			result.config = snapshot.Config
			result.configHash = computeConfigHash(snapshot.Config)
		}
		if snapshot.Users != nil {
			result.users = snapshot.Users
			result.userHash = computeUserHash(snapshot.Users)
		}

		select {
		case s.pullResults <- result:
		case <-ctx.Done():
			s.pullActive.Store(false)
		}
	}()
}

// applyPullResult processes the result of an async pullViaAPI on the main goroutine.
func (s *Service) applyPullResult(ctx context.Context, result pullResult) {
	defer s.pullActive.Store(false)
	if result.resyncRevision == s.wsResyncRevision {
		s.wsResyncPending.Store(false)
	}
	if result.stateCaptured {
		stale := result.resyncRevision != s.wsResyncRevision || result.baseStateRevision != s.stateRevision
		if stale {
			// A reconnect/drop request made during this poll requires a later snapshot.
			result.config, result.users = nil, nil
		}
		if result.config != nil && result.baseConfig != s.lastConfig {
			result.config = nil
			stale = true
		}
		if result.users != nil && result.baseUserHash != s.lastUserHash {
			result.users = nil
			stale = true
		}
		if stale {
			if source, ok := s.source.(interface{ RequestResync() }); ok {
				source.RequestResync()
			}
			s.wsResyncPending.Store(true)
		}
	}
	// A 304 response must still retry a configuration whose kernel apply failed.
	configChanged := s.configApplyPending

	if result.config != nil && s.applyConfigUpdate(ctx, result.config, result.configHash) {
		configChanged = true
	}

	if result.users != nil {
		usersChanged := result.userHash != s.lastUserHash || s.userApplyPending || (!s.kernel.IsRunning() && len(result.users) > 0 && !s.runBlocked())

		if usersChanged && !configChanged {
			s.applyUserUpdate(ctx, result.users, result.userHash)
		} else if usersChanged {
			s.updateUserState(result.users)
		}
	}

	if configChanged {
		s.applyChanges(ctx, true, false)
	} else if result.users == nil && s.userApplyPending && !s.wsResyncPending.Load() {
		s.applyUserUpdate(ctx, s.lastUsers, s.lastUserHash)
	}
}

func (s *Service) applyCertificateRenewal(ctx context.Context, renewed bool) {
	if renewed {
		nlog.Core().Info("certificate renewed, applying current TLS material")
		s.applyChanges(ctx, true, false)
	}
}

// applyConfigUpdate keeps quota state current without reloading unchanged protocol settings.
func (s *Service) applyConfigUpdate(ctx context.Context, nc *model.NodeSpec, configHash string) bool {
	if err := validateNodeRuntime(s.cfg, s.kernel.Protocols(), nc, s.cert.TLSCert()); err != nil {
		nlog.Core().Warn("runtime config validation failed", "error", err)
		return false
	}
	if configHash == "" {
		configHash = computeConfigHash(nc)
	}
	configChanged := configHash != s.lastConfigHash || s.configApplyPending
	if s.nodeLog == nil || s.lastConfig == nil || s.lastConfig.Protocol != nc.Protocol || s.lastConfig.ServerPort != nc.ServerPort {
		s.nodeLog = nlog.ForNode(nc.Protocol, nc.ServerPort)
	}
	s.metricsMu.Lock()
	s.lastConfig = nc
	s.metricsMu.Unlock()
	s.lastConfigHash = configHash
	s.configureTrafficLimit(nc)
	s.configureAccess(nc)
	if s.applyRemoteOverrides(ctx, nc) {
		configChanged = true
	}
	if configChanged {
		s.nodeLog.Info(fmt.Sprintf("config updated, %d users", len(s.lastUsers)))
	}
	return configChanged
}

// ─── User state helpers ─────────────────────────────────────────────────────

func (s *Service) updateUserState(users []model.UserSpec) {
	if users == nil {
		users = []model.UserSpec{}
	}
	_, _ = s.prepareUserState(users)
}

func (s *Service) prepareUserState(users []model.UserSpec) (prevUsers []model.UserSpec, prevHash string) {
	if users == nil {
		users = []model.UserSpec{}
	}

	s.metricsMu.RLock()
	prevUsers = append([]model.UserSpec(nil), s.lastUsers...)
	s.metricsMu.RUnlock()
	prevHash = s.lastUserHash

	s.limiter.UpdateUsers(users)
	s.speedTracker.UpdateBuckets()

	s.metricsMu.Lock()
	s.lastUsers = append([]model.UserSpec(nil), users...)
	s.metricsMu.Unlock()
	s.lastUserHash = computeUserHash(users)
	return prevUsers, prevHash
}

func (s *Service) restoreUserState(users []model.UserSpec, hash string) {
	// A rollback must never restore an identity removed by an authoritative update.
	if userSetRevokes(users, s.lastUsers) {
		s.markUserApplyPending()
		s.kernel.Stop()
		s.appliedState.Users = nil
		return
	}
	if users == nil {
		users = []model.UserSpec{}
	}
	s.limiter.UpdateUsers(users)
	s.speedTracker.UpdateBuckets()
	s.metricsMu.Lock()
	s.lastUsers = append([]model.UserSpec(nil), users...)
	s.metricsMu.Unlock()
	s.lastUserHash = hash
	// Hot updates can partially change the auth store before returning an error.
	// Restore the kernel too, then fetch an unconditional authoritative snapshot.
	s.markUserApplyPending()
	if s.runBlocked() {
		return
	}
	if s.kernel.IsRunning() {
		if _, _, err := s.kernel.UpdateUsers(users); err != nil {
			nlog.Core().Error("restore kernel users failed; scheduling reconciliation", "error", err)
		}
	} else {
		s.ensureRunning()
	}
}

func userSetRevokes(previous, desired []model.UserSpec) bool {
	next := make(map[int]string, len(desired))
	for _, user := range desired {
		next[user.ID] = user.UUID
	}
	for _, user := range previous {
		if uuid, exists := next[user.ID]; !exists || uuid != user.UUID {
			return true
		}
	}
	return false
}

func (s *Service) markUserApplyPending() {
	s.userApplyPending = true
	s.wsResyncRevision++
	s.wsResyncPending.Store(true)
	if source, ok := s.source.(interface{ RequestResync() }); ok {
		source.RequestResync()
	}
}

// startKernel starts (or restarts) the kernel with the given config/users and
// records the successfully applied state. Returns false on error.
func (s *Service) startKernel(nc *model.NodeSpec, users []model.UserSpec) bool {
	if s.runBlocked() {
		nlog.Core().Warn("kernel start blocked by node policy", "bandwidth", s.bandwidthBlocked)
		return false
	}

	if err := s.ensureTLSCertificate(context.Background(), nc); err != nil {
		slog.Error("failed to prepare TLS certificate", "error", err)
		return false
	}

	if err := s.kernel.Start(nc, users, s.cert.TLSCert()); err != nil {
		nlog.Core().Error("failed to start kernel", "error", err)
		return false
	}

	s.appliedState.Config = nc
	s.appliedState.Users = users
	s.configApplyPending = false
	s.userApplyPending = false

	slog.Info("kernel started successfully",
		"node_id", s.cfg.Panel.NodeID,
		"protocol", nc.Protocol,
		"port", nc.ServerPort,
		"users", len(users),
	)
	s.logShadowsocksEgressStatus("start")
	s.triggerShadowsocksEgressProbe("start")
	return true
}

// ensureRunning starts the kernel if it is not running and there are users +
// config available. Returns true if the kernel is running afterwards.
func (s *Service) ensureRunning() bool {
	if s.runBlocked() {
		return false
	}
	if s.kernel.IsRunning() {
		return true
	}
	if len(s.lastUsers) > 0 && s.lastConfig != nil {
		return s.startKernel(s.lastConfig, s.lastUsers)
	}
	return false
}

func (s *Service) runBlocked() bool {
	return s.bandwidthBlocked || (s.trafficLimit != nil && !s.trafficLimit.CanRun())
}

// ─── User update entry points ───────────────────────────────────────────────

// applyUserUpdate replaces the full user set and hot-swaps the kernel.
// Called from WS sync.users and REST polling.
func (s *Service) applyUserUpdate(ctx context.Context, users []model.UserSpec, newHash string) {
	if s.runBlocked() {
		s.updateUserState(users)
		if newHash != "" {
			s.lastUserHash = newHash
		}
		return
	}

	if !s.kernel.IsRunning() {
		s.updateUserState(users)
		if newHash != "" {
			s.lastUserHash = newHash
		}
		s.userApplyPending = len(users) > 0 && !s.ensureRunning()
		if len(users) == 0 {
			s.appliedState.Users = nil
		}
		return
	}

	prevUsers, prevHash := s.prepareUserState(users)
	added, removed, err := s.kernel.UpdateUsers(users)
	if err != nil {
		nlog.Core().Warn(fmt.Sprintf("UpdateUsers failed, restarting kernel: %v", err))
		if !s.startKernel(s.lastConfig, users) {
			s.restoreUserState(prevUsers, prevHash)
		}
		return
	}
	s.userApplyPending = false
	s.appliedState.Users = append([]model.UserSpec(nil), users...)
	if newHash != "" {
		s.lastUserHash = newHash
	}
	if s.nodeLog != nil && (added > 0 || removed > 0) {
		s.nodeLog.Info(fmt.Sprintf("users updated: +%d -%d", added, removed))
	}
}

// applyUserDelta applies an incremental user change (add or remove) directly
// via the kernel's atomic user API. Kernel updates run before updateUserState.
func (s *Service) applyUserDelta(ctx context.Context, action string, deltaUsers []model.UserSpec) {
	switch action {
	case "add":
		// Defensive check for empty or nil deltaUsers
		if deltaUsers == nil || len(deltaUsers) == 0 {
			return
		}
		merged := mergeUsers(s.lastUsers, deltaUsers)

		if s.runBlocked() {
			s.updateUserState(merged)
			return
		}

		if !s.kernel.IsRunning() {
			s.updateUserState(merged)
			s.ensureRunning()
			return
		}

		if userDeltaRotatesIdentity(s.lastUsers, deltaUsers) {
			s.applyUserUpdate(ctx, merged, computeUserHash(merged))
			return
		}

		prevUsers, prevHash := s.prepareUserState(merged)
		added, err := s.kernel.AddUsers(deltaUsers)
		if err != nil {
			nlog.Core().Warn(fmt.Sprintf("AddUsers failed: %v, falling back to UpdateUsers", err))
			if _, _, err := s.kernel.UpdateUsers(merged); err != nil {
				nlog.Core().Error(fmt.Sprintf("UpdateUsers fallback failed: %v", err))
				s.restoreUserState(prevUsers, prevHash)
				return
			}
		}
		s.userApplyPending = false
		s.appliedState.Users = append([]model.UserSpec(nil), merged...)
		if s.nodeLog != nil && added > 0 {
			s.nodeLog.Info(fmt.Sprintf("users added: +%d", added))
		}

	case "remove":
		// Defensive check for empty or nil deltaUsers
		if deltaUsers == nil || len(deltaUsers) == 0 {
			return
		}
		deltaUsers = expandAccountUsers(s.lastUsers, deltaUsers)
		filtered := subtractUsers(s.lastUsers, deltaUsers)

		if s.runBlocked() {
			s.updateUserState(filtered)
			return
		}

		if !s.kernel.IsRunning() {
			s.updateUserState(filtered)
			return
		}

		prevUsers, prevHash := s.prepareUserState(filtered)
		removed, err := s.kernel.RemoveUsers(deltaUsers)
		if err != nil {
			nlog.Core().Warn(fmt.Sprintf("RemoveUsers failed: %v, falling back to UpdateUsers", err))
			if _, _, err := s.kernel.UpdateUsers(filtered); err != nil {
				nlog.Core().Error(fmt.Sprintf("UpdateUsers fallback failed: %v", err))
				s.restoreUserState(prevUsers, prevHash)
				return
			}
		}
		s.userApplyPending = false
		s.appliedState.Users = append([]model.UserSpec(nil), filtered...)
		if s.nodeLog != nil && removed > 0 {
			s.nodeLog.Info(fmt.Sprintf("users removed: -%d", removed))
		}

	default:
		nlog.Core().Warn(fmt.Sprintf("unknown user delta action: %s", action))
	}
}

func userDeltaRotatesIdentity(base, delta []model.UserSpec) bool {
	type identity struct {
		uuid        string
		conflicting bool
	}
	identities := make(map[int]identity, len(base))
	for _, user := range base {
		old, exists := identities[user.ID]
		identities[user.ID] = identity{uuid: user.UUID, conflicting: old.conflicting || (exists && old.uuid != user.UUID)}
	}
	for _, user := range delta {
		if old, exists := identities[user.ID]; exists && (old.conflicting || old.uuid != user.UUID) {
			return true
		}
	}
	return false
}

// mergeUsers overlays deltaUsers onto base (keyed by ID). New users are
// appended, existing users have their properties overwritten.
func mergeUsers(base, delta []model.UserSpec) []model.UserSpec {
	// Handle nil slices
	if base == nil {
		base = []model.UserSpec{}
	}
	if delta == nil {
		return base
	}

	m := make(map[int]model.UserSpec, len(base))
	for _, u := range base {
		m[u.ID] = u
	}
	for _, u := range delta {
		m[u.ID] = u
	}
	out := make([]model.UserSpec, 0, len(m))
	for _, u := range m {
		out = append(out, u)
	}
	return out
}

// expandAccountUsers keeps auth-ID removals precise and expands real account removals.
func expandAccountUsers(base, delta []model.UserSpec) []model.UserSpec {
	ids := make(map[int]bool, len(delta))
	for _, u := range delta {
		ids[u.ID] = true
	}
	out := append([]model.UserSpec(nil), delta...)
	for _, u := range base {
		if ids[u.AccountID()] && !ids[u.ID] {
			out = append(out, u)
		}
	}
	return out
}

// subtractUsers returns base with all users in delta removed.
func subtractUsers(base, delta []model.UserSpec) []model.UserSpec {
	if base == nil {
		return nil
	}
	if delta == nil || len(delta) == 0 {
		return base
	}
	removeSet := make(map[int]struct{}, len(delta))
	for _, u := range delta {
		removeSet[u.ID] = struct{}{}
	}
	out := make([]model.UserSpec, 0, len(base))
	for _, u := range base {
		if _, ok := removeSet[u.ID]; !ok {
			out = append(out, u)
		}
	}
	return out
}

// applyChanges applies config changes to the kernel. User-only changes are
// handled by applyUserUpdate/applyUserDelta directly via the atomic user API.
func (s *Service) applyChanges(ctx context.Context, configChanged, usersChanged bool) {
	if len(s.lastUsers) == 0 {
		s.kernel.Stop()
		s.appliedState.Users = nil
		s.configApplyPending = false
		s.userApplyPending = false
		return
	}
	if s.runBlocked() {
		if s.kernel.IsRunning() {
			s.kernel.Stop()
		}
		return
	}
	if !configChanged {
		return
	}

	if s.lastConfig == nil {
		return
	}

	s.configApplyPending = true
	// Revoke on the running configuration first: failed listener replacement
	// may roll back configuration, but must not roll back withdrawn credentials.
	if s.kernel.IsRunning() && userSetRevokes(s.appliedState.Users, s.lastUsers) {
		if _, _, err := s.kernel.UpdateUsers(s.lastUsers); err != nil {
			nlog.Core().Error("revoke users before config reload failed", "error", err)
			s.markUserApplyPending()
			s.kernel.Stop()
			s.appliedState.Users = nil
		} else {
			s.appliedState.Users = append([]model.UserSpec(nil), s.lastUsers...)
			s.userApplyPending = false
		}
	}

	// If config changed, delegate to kernel.Reload. The kernel implementation
	// decides whether to hot-swap users, reconstruct inbounds, or restart itself.
	if configChanged && s.kernel.IsRunning() {
		if err := s.ensureTLSCertificate(ctx, s.lastConfig); err != nil {
			slog.Error("failed to prepare TLS certificate", "error", err)
			return
		}
		if err := s.kernel.Reload(s.lastConfig, s.lastUsers, s.cert.TLSCert()); err != nil {
			nlog.Core().Warn("config reload failed; scheduling retry", "error", err)
			// A kernel that restored its old listeners must keep serving them.
			if !s.kernel.IsRunning() {
				s.startKernel(s.lastConfig, s.lastUsers)
			}
		} else {
			s.appliedState.Config = s.lastConfig
			s.appliedState.Users = s.lastUsers
			s.configApplyPending = false
			s.userApplyPending = false
			s.logShadowsocksEgressStatus("reload")
			s.triggerShadowsocksEgressProbe("reload")
		}
	} else if !s.kernel.IsRunning() {
		s.startKernel(s.lastConfig, s.lastUsers)
	}
}

func (s *Service) trackAndEnforce(ctx context.Context) {
	if s.trafficLimit != nil {
		action, err := s.trafficLimit.CheckReset()
		if err != nil {
			nlog.Core().Warn("traffic limit reset check failed", "error", err)
		}
		s.handleTrafficLimitAction(action)
	}

	traffic, aliveIPs, connCount, err := s.kernel.GetUserTraffic(ctx)
	if err != nil {
		nlog.Core().Debug("get user traffic failed", "error", err)
		return
	}

	uploadDelta, downloadDelta := s.tracker.Process(traffic, aliveIPs, connCount)
	if s.trafficLimit != nil {
		action, err := s.trafficLimit.AddTraffic(uploadDelta, downloadDelta)
		if err != nil {
			nlog.Core().Warn("traffic limit update failed", "error", err)
		}
		s.handleTrafficLimitAction(action)
	}

	// Only log stats if there's actual traffic or connections
	if connCount > 0 || len(traffic) > 0 {
		if s.nodeLog != nil {
			s.nodeLog.Debug(fmt.Sprintf("tracker: %d conns, %d users online", connCount, len(traffic)))
		} else {
			nlog.TrackerStats(connCount, len(traffic))
		}
	}
}

// Only the admitted report worker owns pendingReport. A retry never drains
// tracker traffic: bytes collected meanwhile belong to a different batch.
func (s *Service) prepareReport() error {
	if err := s.loadBillingQueue(); err != nil {
		return err
	}
	s.retryDeferredAccess()
	if s.pendingReport == nil {
		if err := s.appendReport(); err != nil {
			return err
		}
	}
	return s.persistBillingQueue(s.reportQueue)
}

func (s *Service) appendReport() error {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return fmt.Errorf("report ID: %w", err)
	}
	status := monitor.Collect()
	metrics := s.buildMetrics(status)
	metrics["kernel_status"] = s.kernel.IsRunning()
	alive := s.tracker.FlushAliveIPs()
	payload := &controlplane.ReportPayload{
		ReportID: fmt.Sprintf("%x", id), Traffic: s.tracker.FlushTraffic(),
		Alive: alive, Online: s.tracker.CurrentOnline(), CPU: status.CPU,
		Mem: [2]uint64{status.MemTotal, status.MemUsed}, Swap: [2]uint64{status.SwapTotal, status.SwapUsed},
		Disk: [2]uint64{status.DiskTotal, status.DiskUsed}, Metrics: metrics,
	}
	payload.Access = s.prepareAccessReport(payload.ReportID, payload.Traffic)
	s.reportQueue = append(s.reportQueue, payload)
	if s.pendingReport == nil {
		s.pendingReport = payload
	}
	return nil
}

func (s *Service) sendReport(ctx context.Context) error {
	if err := s.prepareReport(); err != nil {
		return err
	}
	if err := s.sink.Report(ctx, *s.pendingReport); err != nil {
		return err
	}
	if s.pendingReport.Access != nil {
		if err := s.enqueueAccessReport(*s.pendingReport.Access); err != nil {
			// Preserve details in the accounting spool while allowing new billing batches.
			s.deferAccessReport(*s.pendingReport.Access)
			nlog.Core().Warn("access spool unavailable; details staged separately from billing progress", "error", err)
		}
	}
	if err := s.persistBillingQueue(s.reportQueue[1:]); err != nil {
		return fmt.Errorf("acknowledge report spool: %w", err)
	}
	// Drop the backing-array reference only after the durable ACK succeeds.
	s.reportQueue[0] = nil
	s.reportQueue = s.reportQueue[1:]
	if len(s.reportQueue) == 0 {
		s.reportQueue = nil
	}
	s.pendingReport = nil
	if len(s.reportQueue) > 0 {
		s.pendingReport = s.reportQueue[0]
	}
	return nil
}

func (s *Service) pushReportAsync() {
	s.reportMu.Lock()
	defer s.reportMu.Unlock()
	if !s.reportStopping {
		s.startAccessWorkerLocked()
	}
	if s.reportStopping || !s.sink.SupportsReporting() || !s.pushActive.CompareAndSwap(false, true) {
		return
	}
	if s.pushBackoff.shouldSkip() {
		s.pushActive.Store(false)
		return
	}
	s.reportWG.Add(1)
	go func() {
		defer s.reportWG.Done()
		defer s.pushActive.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := s.sendReport(ctx); err != nil {
			nlog.Core().Error("failed to push report; retaining batch", "error", err)
			s.pushBackoff.onFailure()
			return
		}
		s.pushBackoff.onSuccess()
	}()
}

func (s *Service) shutdownReports() error {
	s.reportMu.Lock()
	s.reportStopping = true
	s.reportMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), ShutdownReportTimeout)
	defer cancel()
	done := make(chan struct{})
	go func() { s.reportWG.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		return fmt.Errorf("wait for in-flight report: %w", ctx.Err())
	}
	// Stop drains old and current instances; cumulative counters remain readable.
	s.kernel.Stop()
	traffic, alive, count, err := s.kernel.GetUserTraffic(ctx)
	var sampleErr error
	if err != nil {
		sampleErr = fmt.Errorf("final traffic sample: %w", err)
	} else {
		s.tracker.Process(traffic, alive, count)
	}
	if !s.sink.SupportsReporting() {
		return sampleErr
	}
	if err := s.loadBillingQueue(); err != nil {
		return errors.Join(sampleErr, err)
	}
	// Persist the separate tail before any retry. Hard kills before this snapshot
	// can still lose live bytes collected since the last durable batch.
	if s.tracker.HasTraffic() || s.pendingReport == nil {
		if err := s.appendReport(); err != nil {
			return errors.Join(sampleErr, err)
		}
	}
	if err := s.persistBillingQueue(s.reportQueue); err != nil {
		return errors.Join(sampleErr, err)
	}
	for s.pendingReport != nil {
		if err := s.sendReport(ctx); err != nil {
			return errors.Join(sampleErr, fmt.Errorf("final report failed; retaining unacknowledged batches: %w", err))
		}
	}
	if err := s.flushAccessReports(ctx); err != nil {
		nlog.Core().Warn("access reports retained for retry", "error", err)
	}
	return sampleErr
}

// buildMetrics aggregates node-level metrics to be reported to the panel.
// This includes active connections, per-core CPU, GC stats, API call stats,
// WebSocket status, and limiter hit counts.
func (s *Service) buildMetrics(status monitor.Status) map[string]interface{} {
	s.metricsMu.RLock()
	lastUsers := s.lastUsers
	wsClient := s.wsClient
	s.metricsMu.RUnlock()

	m := make(map[string]interface{})
	online := s.tracker.CurrentOnline()

	m["uptime"] = status.Uptime
	m["goroutines"] = status.Goroutines

	// Active connections (last measured during tracker.Process()).
	m["active_connections"] = s.tracker.ActiveConnections()
	m["total_connections"] = s.tracker.TotalConnections()
	m["active_users"] = len(online)
	m["total_users"] = len(model.AccountLimits(lastUsers))

	// Speed
	m["inbound_speed"] = s.tracker.InboundSpeed()
	m["outbound_speed"] = s.tracker.OutboundSpeed()

	// Per-core CPU usage (if available).
	if len(status.CPUPerCore) > 0 {
		m["cpu_per_core"] = status.CPUPerCore
	}

	m["load"] = map[string]interface{}{
		"load1":  status.Load1,
		"load5":  status.Load5,
		"load15": status.Load15,
	}

	// Speed Limiter metrics
	m["speed_limiter"] = map[string]interface{}{
		"has_limits":    s.speedTracker.HasLimits(),
		"limited_users": s.speedTracker.LimitedUserCount(),
	}

	// GC metrics.
	m["gc"] = map[string]interface{}{
		"num_gc":        status.NumGC,
		"last_pause_ms": status.LastPauseMS,
	}

	// API metrics.
	api := s.source.Metrics()
	m["api"] = map[string]interface{}{
		"success": api.Success,
		"failure": api.Failure,
	}

	// WebSocket status.
	wsEnabled := wsClient != nil
	wsConnected := wsEnabled && wsClient.IsConnected()
	m["ws"] = map[string]interface{}{
		"enabled":   wsEnabled,
		"connected": wsConnected,
	}

	// Limiter metrics.
	lm := s.limiter.SnapshotMetrics()
	m["limits"] = map[string]interface{}{
		"device_limit_events": lm.DeviceLimitEvents,
		"speed_limited_users": s.speedTracker.LimitedUserCount(),
	}
	if s.trafficLimit != nil {
		m["traffic_limit"] = s.trafficLimit.Snapshot()
	}

	return m
}

// computeConfigHash tracks settings that require a protocol kernel reload.
func computeConfigHash(cfg *model.NodeSpec) string {
	return kernel.ConfigHash(cfg)
}

// computeUserHash returns a deterministic hash of the user list for change detection.
// Uses direct byte encoding instead of binary.Write to avoid reflection overhead.
func computeUserHash(users []model.UserSpec) string {
	sorted := make([]model.UserSpec, len(users))
	copy(sorted, users)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })

	h := sha256.New()
	var buf [8]byte
	for _, u := range sorted {
		binary.LittleEndian.PutUint64(buf[:], uint64(u.ID))
		h.Write(buf[:])
		io.WriteString(h, u.UUID)
		binary.LittleEndian.PutUint64(buf[:], uint64(u.SpeedLimit))
		h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(u.DeviceLimit))
		h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(u.BillingUserID))
		h.Write(buf[:])
		binary.LittleEndian.PutUint64(buf[:], uint64(u.BillingNodeID))
		h.Write(buf[:])
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// ─── Device management ──────────────────────────────────────────────────

// sendDeviceBatch reports local device snapshot to panel via WS.
func (s *Service) sendDeviceBatch() {
	if s.cfg != nil && s.cfg.Node.LowJitterDisableDeviceReport {
		return
	}
	if s.wsClient == nil || !s.wsClient.IsConnected() {
		return
	}

	devices := s.tracker.FlushAliveIPs()
	// FlushAliveIPs returns nil if no changes since last flush
	if devices == nil {
		nlog.Core().Debug("device snapshot unchanged, skipping")
		return
	}
	s.sink.ReportDevices(s.wsClient, devices)
	nlog.Core().Debug("device snapshot sent", "users", len(devices))
}

// reportDevices periodically reports device snapshot to panel.
func (s *Service) reportDevices() {
	s.sendDeviceBatch()
}

// ─── Runtime validation ─────────────────────────────────────────────────

func validateNodeRuntime(cfg *config.Config, kcfgSupported []string, spec *model.NodeSpec, tls kernel.TLSCert) error {
	if spec == nil {
		return fmt.Errorf("node spec is nil")
	}
	if !containsString(kcfgSupported, spec.Protocol) {
		return fmt.Errorf("protocol %q is not supported by kernel %q", spec.Protocol, cfg.Kernel.Type)
	}
	if err := validateTLSRequirements(spec, tls, cfgKernelType(cfg)); err != nil {
		return err
	}
	if err := validateRuntimeCertConfig(spec); err != nil {
		return err
	}
	return nil
}

func validateTLSRequirements(spec *model.NodeSpec, tls kernel.TLSCert, kernelType string) error {
	needsCert := false
	switch spec.Protocol {
	case "hysteria", "hysteria2", "tuic", "anytls":
		needsCert = true
	case "trojan":
		if spec.TLS != 2 {
			needsCert = true
		}
	}
	if needsCert && !hasUsableTLSConfig(spec, tls) {
		return fmt.Errorf("protocol %q requires TLS certificate files", spec.Protocol)
	}
	if spec.TLS == 2 {
		if err := validateRealityRequirements(spec, kernelType); err != nil {
			return err
		}
	}
	return nil
}

func hasUsableTLSConfig(spec *model.NodeSpec, tls kernel.TLSCert) bool {
	if tls.HasCert() {
		return true
	}
	if spec == nil || spec.CertConfig == nil {
		return false
	}
	mode := strings.ToLower(strings.TrimSpace(spec.CertConfig.CertMode))
	switch mode {
	case "self":
		return true
	case "content":
		return strings.TrimSpace(spec.CertConfig.CertContent) != "" && strings.TrimSpace(spec.CertConfig.KeyContent) != ""
	case "file":
		return strings.TrimSpace(spec.CertConfig.CertFile) != "" && strings.TrimSpace(spec.CertConfig.KeyFile) != ""
	case "http":
		return strings.TrimSpace(spec.CertConfig.Domain) != ""
	case "dns":
		return strings.TrimSpace(spec.CertConfig.Domain) != "" && strings.TrimSpace(spec.CertConfig.DNSProvider) != ""
	default:
		return false
	}
}

func validateRuntimeCertConfig(spec *model.NodeSpec) error {
	if spec == nil || spec.CertConfig == nil {
		return nil
	}
	mode := strings.ToLower(strings.TrimSpace(spec.CertConfig.CertMode))
	if mode != "dns" {
		return nil
	}
	provider := strings.TrimSpace(spec.CertConfig.DNSProvider)
	if provider == "" {
		return fmt.Errorf("dns cert mode requires cert_config.dns_provider")
	}
	if _, ok := dnsproviders.Get(provider); !ok {
		return fmt.Errorf("unsupported cert_config.dns_provider %q (supported: %s)", provider, strings.Join(dnsproviders.CanonicalNames(), ", "))
	}
	return nil
}

func validateRealityRequirements(spec *model.NodeSpec, _ string) error {
	if spec.TLSSettings == nil {
		return fmt.Errorf("reality tls requires tls_settings")
	}
	privateKey := strings.TrimSpace(stringValue(spec.TLSSettings["private_key"]))
	serverName := strings.TrimSpace(stringValue(spec.TLSSettings["server_name"]))
	dest := strings.TrimSpace(stringValue(spec.TLSSettings["dest"]))
	if privateKey == "" {
		return fmt.Errorf("reality tls requires tls_settings.private_key")
	}
	if serverName == "" && dest == "" {
		return fmt.Errorf("reality tls requires tls_settings.server_name or tls_settings.dest")
	}
	return nil
}

func cfgKernelType(cfg *config.Config) string {
	if cfg == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(cfg.Kernel.Type))
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

func stringValue(v any) string {
	switch value := v.(type) {
	case string:
		return value
	default:
		return ""
	}
}
