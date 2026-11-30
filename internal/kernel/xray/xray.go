package xray

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	nativeDispatcher "github.com/xtls/xray-core/app/dispatcher"
	appstats "github.com/xtls/xray-core/app/stats"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/uuid"
	xrayCore "github.com/xtls/xray-core/core"
	featurebandwidth "github.com/xtls/xray-core/features/bandwidth"
	"github.com/xtls/xray-core/features/dns"
	"github.com/xtls/xray-core/features/inbound"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/features/policy"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/features/stats"
	"github.com/xtls/xray-core/infra/conf/serial"
	xrayProxy "github.com/xtls/xray-core/proxy"
	hysteriaAccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/proxy/shadowsocks"
	ss2022 "github.com/xtls/xray-core/proxy/shadowsocks_2022"
	"github.com/xtls/xray-core/proxy/trojan"
	"github.com/xtls/xray-core/proxy/vless"
	"github.com/xtls/xray-core/proxy/vmess"
	"golang.org/x/time/rate"

	_ "github.com/xtls/xray-core/main/distro/all"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/kernel/geodata"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/micah123321/mi-node/internal/nlog"
)

const (
	// drainTimeout bounds connection draining for Stop and instance replacement.
	drainTimeout = 5 * time.Second
	// startTimeout caps how long instance.Start() may block.
	startTimeout = 30 * time.Second
)

// Xray implements kernel.Kernel by embedding xray-core as a Go library.
//
// Lifecycle:  Start  →  running  →  Stop / Reload
//
// Lock discipline:
//   - mu is held only for brief field swaps (microseconds).
//   - instance.Start() and instance.Close() run OUTSIDE the lock.
//   - running (atomic) gates fast-path checks in IsRunning / GetConnections.
type Xray struct {
	cfg             config.KernelConfig
	accessCollector *access.Collector

	// mu protects instance, limitDispatcher, users, protocol, inboundTag,
	// lastKernelHash, and cumTraffic. Never held during slow I/O.
	userMu          sync.Mutex // serializes hot user mutations
	mu              sync.Mutex
	instance        *xrayCore.Instance
	limitDispatcher *LimitDispatcher
	users           []model.UserSpec
	nodeConfig      *model.NodeSpec
	tls             kernel.TLSCert
	protocol        string
	inboundTag      string
	lastKernelHash  string
	cumTraffic      map[int][2]int64
	statsEmails     map[string]int         // active and draining counter identities
	trafficGap      map[int]retiredTraffic // final values awaiting confirmation and absence
	statsTracker    *retiringStatsManager  // dispatcher wrapper; native Feature remains intact
	speedLimitFunc  func(string) *rate.Limiter

	// running is set after a successful Start and cleared before shutdown.
	// Atomic so IsRunning / GetConnections never block.
	running atomic.Bool
}

func New(cfg config.KernelConfig) *Xray {
	globalDisableXrayDeviceGate.Store(cfg.LowJitterDisableDeviceGate)
	return &Xray{
		accessCollector: access.NewCollector(access.Config{}),
		cfg:             cfg,
		cumTraffic:      make(map[int][2]int64),
	}
}

func (x *Xray) Name() string { return "xray" }

func (x *Xray) Capabilities() kernel.Capabilities {
	return kernel.Capabilities{
		PerUserSpeedLimit:    true,
		DeviceLimit:          true,
		BuiltInTrafficStats:  true,
		AliveIPTracking:      true,
		ForceCloseConnection: false,
		ForceCloseUser:       true,
	}
}

func (x *Xray) Protocols() []string {
	return []string{
		"vmess", "vless", "trojan", "shadowsocks",
		"socks", "http", "hysteria",
	}
}

// ─── Lifecycle ──────────────────────────────────────────────────────────────

// Start starts the replacement before closing the old instance. Old counters
// are sampled after bounded draining and added to service-lifetime totals.
// A failed replacement leaves the old instance and counters untouched.
func (x *Xray) Start(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	if err := kernel.ValidateShadowsocks2022Credentials(nodeConfig, users); err != nil {
		return err
	}

	// ── Phase 1: Build config (no shared state) ─────────────────────────
	x.ensureGeoData(nodeConfig)

	data, err := marshalConfig(x.cfg, nodeConfig, users, tls)
	if err != nil {
		return err
	}

	pbConfig, err := serial.LoadJSONConfig(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("parse xray config: %w", err)
	}

	// ── Phase 2: Create instance (global lock for LD capture) ───────────
	xrayCreationMu.Lock()
	globalStatsTracker.Store(nil)
	inst, err := xrayCore.New(pbConfig)
	ld := globalLimitDispatcher.Load()
	statsTracker := globalStatsTracker.Load()
	xrayCreationMu.Unlock()
	if err != nil {
		return fmt.Errorf("create xray: %w", err)
	}

	x.mu.Lock()
	if x.accessCollector == nil {
		x.accessCollector = access.NewCollector(access.Config{})
	}
	collector := x.accessCollector
	x.mu.Unlock()
	if ld != nil {
		ld.access.Store(collector)
		configureDispatcherLimits(ld, users)
	}

	if statsTracker != nil {
		statsTracker.setLateSink(x, nodeConfig.Protocol, users)
	}

	// ── Phase 3: Start new (no lock, potentially slow) ──────────────────
	if err := startWithTimeout(inst, startTimeout); err != nil {
		inst.Close()
		return err
	}

	// Close and sample the old instance before publishing the replacement.
	x.mu.Lock()
	old := x.instance
	oldLD := x.limitDispatcher
	x.mu.Unlock()
	closeOld(old, oldLD)
	x.mu.Lock()
	_, _ = x.aggregateStats()
	x.detachStats()
	x.statsEmails = nil
	x.instance = inst
	x.statsTracker = statsTracker
	x.limitDispatcher = ld
	x.users = users
	x.nodeConfig = nodeConfig
	x.tls = tls
	x.protocol = nodeConfig.Protocol
	x.inboundTag = nodeConfig.Protocol + "-in"
	if x.cumTraffic == nil {
		x.cumTraffic = make(map[int][2]int64)
	}
	x.lastKernelHash = kernel.ComputeHash(nodeConfig, users)
	x.running.Store(true)
	x.mu.Unlock()

	x.updateDispatcherLimits(users)
	x.updateBandwidthLimits(users)

	nlog.Core().Info("xray started",
		"users", len(users),
		"protocol", nodeConfig.Protocol,
	)
	return nil
}

// Reload updates dispatcher limits and handles configuration changes.
// Since Xray does not support granular inbound reconstruction without an
// instance restart for most transport/TLS settings, it triggers a full restart
// if any kernel-affecting fields (hash mismatch) have changed.
func (x *Xray) Reload(nodeConfig *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) error {
	newHash := kernel.ComputeHash(nodeConfig, users)

	x.mu.Lock()
	same := x.lastKernelHash == newHash && tlsEqual(x.tls, tls)
	if same {
		x.users = users
		x.mu.Unlock()
		x.updateDispatcherLimits(users)
		x.updateBandwidthLimits(users)
		nlog.Core().Debug("xray: limits updated, kernel configuration unchanged")
		return nil
	}
	x.mu.Unlock()

	nlog.Core().Info("xray: configuration changed, performing full restart")
	return x.Start(nodeConfig, users, tls)
}

// Stop gracefully shuts down the kernel, draining active connections first.
func (x *Xray) Stop() {
	x.running.Store(false)

	x.mu.Lock()
	inst := x.instance
	ld := x.limitDispatcher
	x.mu.Unlock()
	closeOld(inst, ld)
	x.mu.Lock()
	_, _ = x.aggregateStats()
	x.detachStats()
	x.instance = nil
	x.statsTracker = nil
	x.limitDispatcher = nil
	x.statsEmails = nil
	x.mu.Unlock()
}

func (x *Xray) IsRunning() bool { return x.running.Load() }

func tlsEqual(a, b kernel.TLSCert) bool {
	return bytes.Equal(a.CertPEM, b.CertPEM) && bytes.Equal(a.KeyPEM, b.KeyPEM)
}

// ─── Observability ──────────────────────────────────────────────────────────

// GetUserTraffic returns per-user cumulative traffic from xray's built-in
// stats pipeline and connection state from the admission dispatcher when
// available. Optional access hooks forward native counters unchanged; billing
// traffic accounting continues to come from xray-core itself.
func (x *Xray) GetUserTraffic(_ context.Context) (traffic map[int][2]int64, aliveIPs map[int]map[string]bool, connCount int, err error) {
	x.mu.Lock()
	ld := x.limitDispatcher
	traffic, err = x.aggregateStats()
	if err == nil {
		x.retireTraffic(traffic)
	}
	x.mu.Unlock()
	if err != nil {
		return nil, nil, 0, err
	}

	if ld != nil {
		aliveIPs, connCount = ld.GetConnectionState()
	}
	return traffic, aliveIPs, connCount, nil
}

func (x *Xray) CloseConnection(_ context.Context, _ string) error {
	// No-op: xray doesn't support force-closing individual connections.
	// User removal goes through RemoveUsers which removes the inbound user.
	return nil
}

func (x *Xray) CloseUserConnections(_ context.Context, uuid string) error {
	x.mu.Lock()
	ld := x.limitDispatcher
	x.mu.Unlock()
	if ld != nil {
		ld.CloseUser(uuid)
	}
	return nil
}

// SetSpeedLimitFunc wires xray's patched bandwidth feature to the shared
// per-user limiter callback used by the service layer. Unlike the old no-op
// behavior, xray now consumes this callback to support dynamic speed updates.
func (x *Xray) SetSpeedLimitFunc(fn func(string) *rate.Limiter) {
	x.mu.Lock()
	x.speedLimitFunc = fn
	x.mu.Unlock()
	x.updateBandwidthLimits(nil)
}

// SetDeviceLimitFunc is a no-op for xray — device limits are already
// gate-kept by LimitDispatcher.checkDeviceLimit at Dispatch time.
func (x *Xray) SetDeviceLimitFunc(_ func(string) (int, bool)) {}

// UpdateGlobalDevices is a no-op for xray — xray handles device limits differently.
func (x *Xray) UpdateGlobalDevices(_ map[int][]string) {}

// ClearGlobalDevices is a no-op for xray.
func (x *Xray) ClearGlobalDevices() {}

// ─── User management (non-disruptive where possible) ────────────────────────

// AddUsers adds new users to the running kernel via xray's UserManager API.
// For protocols that support UserManager (vmess, vless, trojan, shadowsocks, hysteria),
// this is truly hitless — no restart, no connection disruption.
// For unsupported protocols (socks, http), falls back to full restart.
//
// Delta "add" events also carry property updates (speed/device limits) for
// existing users, so this method always merges properties and refreshes the
// dispatcher limits — even when no brand-new users need to be added.
func (x *Xray) AddUsers(users []model.UserSpec) (int, error) {
	x.userMu.Lock()
	defer x.userMu.Unlock()
	x.mu.Lock()
	merged := make(map[int]model.UserSpec, len(x.users)+len(users))
	for _, u := range x.users {
		merged[u.ID] = u
	}
	newIDs := 0
	for _, u := range users {
		if _, ok := merged[u.ID]; !ok {
			newIDs++
		}
		merged[u.ID] = u
	}
	x.mu.Unlock()
	desired := make([]model.UserSpec, 0, len(merged))
	for _, u := range merged {
		desired = append(desired, u)
	}
	added, _, err := x.updateUsers(desired)
	if err == nil {
		added = newIDs
	}
	return added, err
}

func (x *Xray) RemoveUsers(users []model.UserSpec) (int, error) {
	x.userMu.Lock()
	defer x.userMu.Unlock()
	remove := make(map[int]bool, len(users))
	for _, u := range users {
		remove[u.ID] = true
	}
	x.mu.Lock()
	kept := make([]model.UserSpec, 0, len(x.users))
	for _, u := range x.users {
		if !remove[u.ID] {
			kept = append(kept, u)
		}
	}
	x.mu.Unlock()
	_, removed, err := x.updateUsers(kept)
	return removed, err
}

// UpdateUsers retains the actual auth-store state after every successful change.
// A failure returns before publishing desired limits, so revoked identities stay
// blocked until a later successful reconciliation explicitly restores them.
func (x *Xray) UpdateUsers(users []model.UserSpec) (added, removed int, err error) {
	x.userMu.Lock()
	defer x.userMu.Unlock()
	return x.updateUsers(users)
}

func (x *Xray) updateUsers(users []model.UserSpec) (added, removed int, err error) {
	x.mu.Lock()
	if x.instance == nil {
		x.mu.Unlock()
		return 0, 0, fmt.Errorf("not running")
	}
	_, _ = x.aggregateStats()
	if err := kernel.ValidateShadowsocks2022Credentials(x.nodeConfig, users); err != nil {
		x.mu.Unlock()
		return 0, 0, err
	}
	toAdd, toRemove := kernel.UserDiff(x.users, users)
	removedIDs := len(toRemove)
	// UserDiff reports replacements as additions; remove the old credential first.
	for _, next := range toAdd {
		for _, old := range x.users {
			if next.ID == old.ID && next.UUID != old.UUID {
				toRemove = append(toRemove, old)
			}
		}
	}
	ld, nc, tls, proto := x.limitDispatcher, x.nodeConfig, x.tls, x.protocol
	um, umErr := x.getUserManager()
	x.mu.Unlock()
	if ld != nil {
		ld.RevokeUsers(toRemove)
	}
	if len(users) == 0 && len(toRemove) > 0 {
		x.Stop()
		x.mu.Lock()
		x.users = nil
		x.mu.Unlock()
		return 0, len(toRemove), nil
	}
	if len(toAdd) == 0 && len(toRemove) == 0 {
		x.mu.Lock()
		x.users = append([]model.UserSpec(nil), users...)
		x.mu.Unlock()
		x.updateDispatcherLimits(users)
		x.updateBandwidthLimits(users)
		return 0, 0, nil
	}
	if umErr != nil {
		if err := x.Start(nc, users, tls); err != nil {
			return 0, 0, err
		}
		return len(toAdd), removedIDs, nil
	}
	added, removed, err = x.updateManagedUsers(um, proto, nc, users, toAdd, toRemove)
	if err == nil {
		removed = removedIDs
	}
	return
}

func (x *Xray) updateManagedUsers(um xrayProxy.UserManager, proto string, nc *model.NodeSpec, users, toAdd, toRemove []model.UserSpec) (added, removed int, err error) {
	ctx := context.Background()
	// Validate all new credentials before mutating the auth store.
	accounts := make([]*protocol.MemoryUser, len(toAdd))
	for i, u := range toAdd {
		accounts[i], err = toMemoryUser(proto, nc, u)
		if err != nil {
			return 0, 0, fmt.Errorf("build user %d: %w", u.ID, err)
		}
	}
	for _, u := range toRemove {
		if err := um.RemoveUser(ctx, userEmail(u.ID)); err != nil {
			return added, removed, fmt.Errorf("remove user %d: %w", u.ID, err)
		}
		x.mu.Lock()
		current := make([]model.UserSpec, 0, len(x.users))
		for _, old := range x.users {
			if old.ID != u.ID {
				current = append(current, old)
			}
		}
		x.users = current
		x.syncStatsUsers()
		x.mu.Unlock()
		removed++
	}
	for i, u := range toAdd {
		if err := um.AddUser(ctx, accounts[i]); err != nil {
			return added, removed, fmt.Errorf("add user %d: %w", u.ID, err)
		}
		x.mu.Lock()
		x.users = append(x.users, u)
		x.syncStatsUsers()
		x.mu.Unlock()
		added++
	}
	x.mu.Lock()
	x.users = append([]model.UserSpec(nil), users...)
	x.lastKernelHash = kernel.ComputeHash(x.nodeConfig, users)
	x.mu.Unlock()
	x.updateDispatcherLimits(users)
	x.updateBandwidthLimits(users)
	return added, removed, nil
}

var _ kernel.Kernel = (*Xray)(nil)

// ─── Internal helpers ───────────────────────────────────────────────────────

// getUserManager extracts the UserManager from the running xray instance's
// inbound handler. Must be called with x.mu held.
// Returns error for protocols that don't support UserManager (socks, http).
func (x *Xray) getUserManager() (xrayProxy.UserManager, error) {
	if x.instance == nil {
		return nil, fmt.Errorf("instance is nil")
	}

	im := x.instance.GetFeature(inbound.ManagerType())
	if im == nil {
		return nil, fmt.Errorf("inbound manager not available")
	}
	inboundMgr, ok := im.(inbound.Manager)
	if !ok {
		return nil, fmt.Errorf("inbound manager type assertion failed")
	}

	handler, err := inboundMgr.GetHandler(context.Background(), x.inboundTag)
	if err != nil {
		return nil, fmt.Errorf("get handler %q: %w", x.inboundTag, err)
	}

	gi, ok := handler.(xrayProxy.GetInbound)
	if !ok {
		return nil, fmt.Errorf("handler does not implement GetInbound")
	}

	um, ok := gi.GetInbound().(xrayProxy.UserManager)
	if !ok {
		return nil, fmt.Errorf("protocol %q does not support UserManager", x.protocol)
	}

	return um, nil
}

// An authentication completed before a UUID rotation must not reuse the new
// generation merely because xray keeps a stable counter email for the user.
func credentialMatches(user *protocol.MemoryUser, token string) bool {
	if user.Account == nil || token == "" {
		return true
	}
	switch account := user.Account.(type) {
	case *vless.MemoryAccount:
		id, err := uuid.ParseString(token)
		return err == nil && account.ID != nil && account.ID.UUID() == id
	case *vmess.MemoryAccount:
		id, err := uuid.ParseString(token)
		return err == nil && account.ID != nil && account.ID.UUID() == id
	case *trojan.MemoryAccount:
		return account.Password == token
	case *shadowsocks.MemoryAccount:
		return account.Password == token
	case *ss2022.MemoryAccount:
		return account.Key == token
	case *hysteriaAccount.MemoryAccount:
		return account.Auth == token
	default:
		return true
	}
}

// toMemoryUser converts a model.UserSpec into an xray protocol.MemoryUser for the
// given protocol. Each protocol needs a different Account type.
func toMemoryUser(proto string, nc *model.NodeSpec, u model.UserSpec) (*protocol.MemoryUser, error) {
	email := userEmail(u.ID)
	mu := &protocol.MemoryUser{Email: email, Level: 0}

	switch proto {
	case "vmess":
		id, err := uuid.ParseString(u.UUID)
		if err != nil {
			return nil, fmt.Errorf("parse vmess UUID: %w", err)
		}
		mu.Account = &vmess.MemoryAccount{
			ID:       protocol.NewID(id),
			Security: protocol.SecurityType_AUTO,
		}

	case "vless":
		id, err := uuid.ParseString(u.UUID)
		if err != nil {
			return nil, fmt.Errorf("parse vless UUID: %w", err)
		}
		account := &vless.MemoryAccount{
			ID:         protocol.NewID(id),
			Encryption: "none",
		}
		if nc.Flow != "" {
			account.Flow = nc.Flow
		}
		mu.Account = account

	case "hysteria":
		if nc == nil || nc.Version != 2 {
			return nil, fmt.Errorf("xray only supports hysteria v2 MemoryUser")
		}
		mu.Account = &hysteriaAccount.MemoryAccount{Auth: u.UUID}

	case "trojan":
		mu.Account = &trojan.MemoryAccount{
			Password: u.UUID,
			Key:      trojanHexSha224(u.UUID),
		}

	case "shadowsocks":
		if strings.HasPrefix(nc.Cipher, "2022-blake3-") {
			// 2022-blake3 multi-user mode
			mu.Account = &ss2022.MemoryAccount{Key: u.UUID}
		} else {
			// Traditional SS — build via getCipher path
			ct := parseCipherType(nc.Cipher)
			cipherObj, err := (&shadowsocks.Account{CipherType: ct, Password: u.UUID}).AsAccount()
			if err != nil {
				return nil, fmt.Errorf("build ss account: %w", err)
			}
			mu.Account = cipherObj
		}

	default:
		return nil, fmt.Errorf("protocol %q does not support MemoryUser", proto)
	}

	return mu, nil
}

// parseCipherType maps a cipher name string to the xray CipherType enum.
func parseCipherType(cipher string) shadowsocks.CipherType {
	switch cipher {
	case "aes-128-gcm":
		return shadowsocks.CipherType_AES_128_GCM
	case "aes-256-gcm":
		return shadowsocks.CipherType_AES_256_GCM
	case "chacha20-ietf-poly1305", "chacha20-poly1305":
		return shadowsocks.CipherType_CHACHA20_POLY1305
	case "xchacha20-ietf-poly1305", "xchacha20-poly1305":
		return shadowsocks.CipherType_XCHACHA20_POLY1305
	case "none", "plain":
		return shadowsocks.CipherType_NONE
	default:
		return shadowsocks.CipherType_AES_256_GCM
	}
}

// trojanHexSha224 computes the SHA-224 hex key used by trojan protocol.
func trojanHexSha224(password string) []byte {
	// Replicates the exact logic from xray-core/proxy/trojan/config.go hexSha224
	h := sha256.New224()
	h.Write([]byte(password))
	buf := make([]byte, 56)
	hexEncode(buf, h.Sum(nil))
	return buf
}

// hexEncode is a minimal hex encoder (avoids importing encoding/hex).
func hexEncode(dst, src []byte) {
	const hextable = "0123456789abcdef"
	for i, v := range src {
		dst[i*2] = hextable[v>>4]
		dst[i*2+1] = hextable[v&0x0f]
	}
}

// ensureGeoData downloads geo databases used by generated Xray routing rules.
func (x *Xray) ensureGeoData(nc *model.NodeSpec) {
	dir := resolveGeoDataDir(x.cfg)
	if dir != "" {
		os.Setenv("XRAY_LOCATION_ASSET", dir)
	}

	needIP, needSite := xrayGeoDataRequirements(x.cfg, nc)
	if !needIP && !needSite {
		return
	}
	if dir == "" {
		nlog.Core().Warn("geo database directory is empty")
		return
	}
	if err := geodata.Ensure(dir, needIP, needSite, "xray"); err != nil {
		nlog.Core().Warn("geo database unavailable", "error", err)
	}
}

func resolveGeoDataDir(kcfg config.KernelConfig) string {
	if dir := strings.TrimSpace(kcfg.GeoDataDir); dir != "" {
		return dir
	}
	return strings.TrimSpace(kcfg.ConfigDir)
}

func xrayGeoDataRequirements(kcfg config.KernelConfig, nc *model.NodeSpec) (bool, bool) {
	needIP := rawRoutesNeedGeoPrefix(kcfg.CustomRoute, "geoip:")
	needSite := rawRoutesNeedGeoPrefix(kcfg.CustomRoute, "geosite:")
	if nc == nil {
		return needIP, needSite
	}
	if kernel.NeedsGeoIP(nc.Routes) || kernel.NeedsGeoIPRules(nc.CustomRouteRules) || rawRoutesNeedGeoPrefix(nc.CustomRoutes, "geoip:") {
		needIP = true
	}
	if kernel.NeedsGeoSite(nc.Routes) || kernel.NeedsGeoSiteRules(nc.CustomRouteRules) || rawRoutesNeedGeoPrefix(nc.CustomRoutes, "geosite:") {
		needSite = true
	}
	return needIP, needSite
}

func rawRoutesNeedGeoPrefix(rules []map[string]any, prefix string) bool {
	for _, rule := range rules {
		if valueHasGeoPrefix(rule, prefix) {
			return true
		}
	}
	return false
}

func valueHasGeoPrefix(value any, prefix string) bool {
	switch v := value.(type) {
	case string:
		return strings.HasPrefix(strings.TrimSpace(v), prefix)
	case []string:
		for _, item := range v {
			if valueHasGeoPrefix(item, prefix) {
				return true
			}
		}
	case []any:
		for _, item := range v {
			if valueHasGeoPrefix(item, prefix) {
				return true
			}
		}
	case map[string]any:
		for _, item := range v {
			if valueHasGeoPrefix(item, prefix) {
				return true
			}
		}
	}
	return false
}

// marshalConfig builds the xray JSON config and returns the raw bytes.
func marshalConfig(cfg config.KernelConfig, nc *model.NodeSpec, users []model.UserSpec, tls kernel.TLSCert) ([]byte, error) {
	cfgMap := buildConfig(cfg, nc, users, tls)
	data, err := json.MarshalIndent(cfgMap, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal config: %w", err)
	}
	nlog.Core().Debug("xray config generated", "len", len(data))
	return data, nil
}

// startWithTimeout runs instance.Start() with a bounded deadline.
func startWithTimeout(inst *xrayCore.Instance, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- inst.Start() }()

	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("start xray: %w", err)
		}
		return nil
	case <-time.After(timeout):
		go inst.Close()
		return fmt.Errorf("start xray: timeout after %v", timeout)
	}
}

// closeOld completes bounded draining before the caller takes the final sample.
func closeOld(inst *xrayCore.Instance, ld *LimitDispatcher) {
	if inst == nil {
		return
	}
	if im, ok := inst.GetFeature(inbound.ManagerType()).(inbound.Manager); ok {
		_ = im.Close()
	}
	if ld != nil {
		drainConns(ld, drainTimeout)
	}
	_ = inst.Close()
	if ld != nil {
		ld.ResetConns()
	}
}

// drainConns waits up to timeout for the dispatcher's active connections to
// reach zero before closing the old instance.
func drainConns(ld *LimitDispatcher, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ld.connCount.Load() == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// aggregateStats drains native counters into the current cumulative epochs.
// Removed identities stay tracked until their final externally consumed sample;
// held native counters then transfer late bytes without a historical user scan.
// Must be called with x.mu held.
func (x *Xray) aggregateStats() (map[int][2]int64, error) {
	if x.cumTraffic == nil {
		x.cumTraffic = make(map[int][2]int64)
	}
	if x.statsEmails == nil {
		x.statsEmails = make(map[string]int)
	}
	if x.instance != nil {
		for _, u := range x.users {
			email := userEmail(u.ID)
			// Native HTTP uses the authenticated username, not the config's email.
			// Pick its actual identity so a username matching another UID stays distinct.
			if x.protocol == "http" {
				email = u.UUID
			}
			if email != "" {
				// Retain old identities until draining completes for late connection bytes.
				x.statsEmails[email] = u.ID
			}
		}
		if mgr, ok := x.instance.GetFeature(stats.ManagerType()).(stats.Manager); ok {
			if x.statsTracker != nil {
				x.statsTracker.setActive(x.users, x.protocol)
				mgr = x.statsTracker
			}
			for email, uid := range x.statsEmails {
				cum := x.cumTraffic[uid]
				for i, direction := range []string{"uplink", "downlink"} {
					if c := mgr.GetCounter(fmt.Sprintf("user>>>%s>>>traffic>>>%s", email, direction)); c != nil {
						cum[i] += c.Set(0)
					}
				}
				x.cumTraffic[uid] = cum
			}
		}
	}
	traffic := make(map[int][2]int64, len(x.cumTraffic))
	for uid, cum := range x.cumTraffic {
		if cum[0] > 0 || cum[1] > 0 {
			traffic[uid] = cum
		}
	}
	return traffic, nil
}

// updateBandwidthLimits configures the patched xray-core bandwidth feature
// with per-user speed limits in bytes per second.
func (x *Xray) updateBandwidthLimits(users []model.UserSpec) {
	x.mu.Lock()
	inst := x.instance
	fn := x.speedLimitFunc
	currentUsers := x.users
	proto := x.protocol
	x.mu.Unlock()
	if inst == nil {
		return
	}
	feat := inst.GetFeature(featurebandwidth.ManagerType())
	if feat == nil {
		return
	}
	bm, ok := feat.(featurebandwidth.Manager)
	if !ok {
		return
	}
	bm.Reset()
	if users == nil {
		users = currentUsers
	}
	for _, u := range users {
		email := userEmail(u.ID)
		if proto == "http" {
			email = u.UUID
		}
		if fn != nil {
			bm.SetUserLimiter(email, fn(u.UUID))
			continue
		}
		bps := int64(u.SpeedLimit) * 1_000_000 / 8
		bm.SetUserLimit(email, bps)
	}
}

// updateDispatcherLimits configures the LimitDispatcher with per-user
// device-limit admission metadata only. Speed limits are enforced by the
// patched xray-core bandwidth feature.
func (x *Xray) updateDispatcherLimits(users []model.UserSpec) {
	x.mu.Lock()
	ld := x.limitDispatcher
	x.mu.Unlock()
	if ld == nil {
		return
	}

	configureDispatcherLimits(ld, users)
}

func configureDispatcherLimits(ld *LimitDispatcher, users []model.UserSpec) {
	emailToUID := make(map[string]int, len(users)*2)
	billing := make(map[string]int, len(users)*2)
	tokens := make(map[string]string, len(users)*2)
	accounts := model.AccountLimits(users)
	deviceLimits := make(map[string]int)

	for _, u := range users {
		email := userEmail(u.ID)
		emailToUID[email] = u.ID
		emailToUID[u.UUID] = u.ID
		tokens[email], tokens[u.UUID] = u.UUID, u.UUID
		billing[email] = u.AccountID()
		billing[u.UUID] = u.AccountID()
		if limit := accounts[u.AccountID()].DeviceLimit; limit > 0 {
			deviceLimits[email] = limit
			deviceLimits[u.UUID] = limit
		}
	}

	ld.updateLimits(emailToUID, deviceLimits, tokens, billing)
}

// xrayCreationMu serialises xrayCore.New() + globalLimitDispatcher capture
// so that concurrent Xray instances in multi-node mode each capture their
// own LimitDispatcher.
var xrayCreationMu sync.Mutex

// Keep the concrete native stats Feature for QueryStats compatibility. Only the
// dispatcher receives the wrapper, through the existing public Init hook; both
// its native SizeStatWriter and splice paths then use retirable counters.
var globalStatsTracker atomic.Pointer[retiringStatsManager]

func init() {
	kind := reflect.TypeOf((*nativeDispatcher.Config)(nil))
	original := typeCreatorRegistry[kind]
	typeCreatorRegistry[kind] = common.ConfigCreator(func(ctx context.Context, cfg interface{}) (interface{}, error) {
		value, err := original(ctx, cfg)
		if err != nil {
			return nil, err
		}
		ld, ok := value.(*LimitDispatcher)
		if !ok {
			return value, nil
		}
		native, ok := ld.inner.(*nativeDispatcher.DefaultDispatcher)
		if !ok {
			return value, nil
		}
		err = xrayCore.RequireFeatures(ctx, func(om outbound.Manager, router routing.Router, pm policy.Manager, sm stats.Manager, bm featurebandwidth.Manager, _ dns.Client) error {
			mgr := &retiringStatsManager{Manager: sm, counters: make(map[string]*retiringCounter)}
			if err := native.Init(cfg.(*nativeDispatcher.Config), &accessOutboundManager{Manager: om}, router, pm, mgr, bm); err != nil {
				return err
			}
			globalStatsTracker.Store(mgr)
			return nil
		})
		return value, err
	})
}

type retiringStatsManager struct {
	stats.Manager
	mu       sync.Mutex
	counters map[string]*retiringCounter
	late     func(string, int64)
	owner    func(string) int
	active   map[string]bool
	detached bool
}

type retiringCounter struct {
	stats.Counter
	mu   sync.Mutex
	late func(int64)
}

func (c *retiringCounter) Add(n int64) int64 {
	c.mu.Lock()
	previous := c.Counter.Add(n)
	late := c.late
	c.mu.Unlock()
	if late != nil {
		late(n)
	}
	return previous
}

func (c *retiringCounter) Set(n int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Counter.Set(n)
}

func (m *retiringStatsManager) RegisterCounter(name string) (stats.Counter, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if email, _ := nativeCounterIdentity(name); m.late != nil && m.owner(email) > 0 && (m.detached || !m.active[email]) {
		// Admission can be revoked after native dispatch has begun but before
		// its counter is registered. Such a counter belongs to the next epoch
		// and must never create an unvisited registry entry.
		sink := m.late
		return &retiringCounter{Counter: new(appstats.Counter), late: func(n int64) { sink(name, n) }}, nil
	}
	c, err := m.Manager.RegisterCounter(name)
	if err != nil {
		return nil, err
	}
	wrapped := &retiringCounter{Counter: c}
	m.counters[name] = wrapped
	return wrapped, nil
}

func (m *retiringStatsManager) GetCounter(name string) stats.Counter {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c := m.counters[name]; c != nil {
		return c
	}
	if c := m.Manager.GetCounter(name); c != nil {
		wrapped := &retiringCounter{Counter: c}
		m.counters[name] = wrapped
		return wrapped
	}
	return nil
}

func (m *retiringStatsManager) UnregisterCounter(name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.counters, name)
	return m.Manager.UnregisterCounter(name)
}

func nativeCounterIdentity(name string) (email string, direction int) {
	if !strings.HasPrefix(name, "user>>>") {
		return "", 0
	}
	name = strings.TrimPrefix(name, "user>>>")
	if email, ok := strings.CutSuffix(name, ">>>traffic>>>uplink"); ok {
		return email, 0
	}
	if email, ok := strings.CutSuffix(name, ">>>traffic>>>downlink"); ok {
		return email, 1
	}
	return "", 0
}

func (m *retiringStatsManager) setActive(users []model.UserSpec, protocol string) {
	active := make(map[string]bool, len(users))
	for _, user := range users {
		email := userEmail(user.ID)
		if protocol == "http" {
			email = user.UUID
		}
		active[email] = true
	}
	m.mu.Lock()
	m.active = active
	m.mu.Unlock()
}

func (m *retiringStatsManager) setLateSink(x *Xray, protocol string, users []model.UserSpec) {
	// Native HTTP usernames are fixed for this instance; managed protocols
	// use reversible canonical emails across hot user updates.
	owners := make(map[string]int)
	if protocol == "http" {
		for _, user := range users {
			owners[user.UUID] = user.ID
		}
	}
	owner := func(email string) int {
		if protocol == "http" {
			return owners[email]
		}
		id, err := strconv.Atoi(strings.TrimPrefix(email, "user@"))
		if err == nil && userEmail(id) == email {
			return id
		}
		return 0
	}
	m.owner = owner
	m.late = func(name string, n int64) {
		email, direction := nativeCounterIdentity(name)
		uid := owner(email)
		if uid <= 0 {
			return
		}
		x.mu.Lock()
		cum := x.cumTraffic[uid]
		cum[direction] += n
		x.cumTraffic[uid] = cum
		x.mu.Unlock()
	}
	m.setActive(users, protocol)
}

// Drain under the Add lock before redirecting late callbacks. Removing only
// the registry entry would orphan counters already held by native writers.
func (m *retiringStatsManager) retireCounter(name string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.counters[name]
	if c == nil {
		return 0
	}
	c.mu.Lock()
	tail := c.Counter.Set(0)
	sink := m.late
	c.late = func(n int64) {
		if sink != nil {
			sink(name, n)
		}
	}
	c.mu.Unlock()
	delete(m.counters, name)
	_ = m.Manager.UnregisterCounter(name)
	return tail
}

type retiredTraffic struct {
	total     [2]int64
	confirmed bool
}

// Only externally consumed snapshots advance retirement. Publish the final value
// and a confirmation before absence; internal reads do not advance either phase.
func (x *Xray) retireTraffic(traffic map[int][2]int64) {
	gap := x.trafficGap
	x.trafficGap = make(map[int]retiredTraffic)
	active := make(map[int]bool, len(x.users))
	if x.instance != nil {
		for _, user := range x.users {
			active[user.ID] = true
		}
	}
	for uid, previous := range gap {
		cum := x.cumTraffic[uid]
		if active[uid] || cum[0] > 0 || cum[1] > 0 {
			// Even a re-add with no new bytes keeps the old epoch until absence.
			cum[0] += previous.total[0]
			cum[1] += previous.total[1]
			x.cumTraffic[uid] = cum
			traffic[uid] = cum
		} else if !previous.confirmed {
			traffic[uid] = previous.total
			previous.confirmed = true
			x.trafficGap[uid] = previous
		}
	}
	mgr := x.statsTracker
	// An externally supplied manager cannot forward held counters. Preserve
	// those counters instead of assuming zero connections proves a final write.
	if x.instance != nil && mgr == nil {
		return
	}
	candidates := make(map[int]bool)
	for uid := range x.cumTraffic {
		if !active[uid] {
			candidates[uid] = true
		}
	}
	if len(candidates) == 0 {
		return
	}
	// No per-connection walk on ordinary ticks; only revoked users can need
	// this drain check. Late writes remain forwarded after their leases end.
	if ld := x.limitDispatcher; ld != nil {
		ld.mu.RLock()
		for lease := range ld.links {
			if lease.identity != nil {
				delete(candidates, lease.identity.uid)
			}
		}
		ld.mu.RUnlock()
	}
	// Visit identities once so a large removal remains O(users + streams).
	for email, uid := range x.statsEmails {
		if !candidates[uid] {
			continue
		}
		if mgr != nil {
			cum := x.cumTraffic[uid]
			for i, direction := range []string{"uplink", "downlink"} {
				cum[i] += mgr.retireCounter(fmt.Sprintf("user>>>%s>>>traffic>>>%s", email, direction))
			}
			x.cumTraffic[uid] = cum
			_ = mgr.UnregisterOnlineMap("user>>>" + email + ">>>online")
		}
		delete(x.statsEmails, email)
	}
	for uid := range candidates {
		cum := x.cumTraffic[uid]
		if cum[0] > 0 || cum[1] > 0 {
			traffic[uid] = cum
		}
		delete(x.cumTraffic, uid)
		if cum[0] > 0 || cum[1] > 0 {
			x.trafficGap[uid] = retiredTraffic{total: cum}
		}
	}
}

// A stopped/replaced instance must also redirect counters still held by a
// shutting-down writer. Totals stay in the service epoch until sampled.
func (x *Xray) detachStats() {
	if x.instance == nil {
		return
	}
	mgr := x.statsTracker
	if mgr == nil {
		return
	}
	mgr.mu.Lock()
	mgr.detached = true
	mgr.mu.Unlock()
	for email, uid := range x.statsEmails {
		cum := x.cumTraffic[uid]
		for i, direction := range []string{"uplink", "downlink"} {
			cum[i] += mgr.retireCounter(fmt.Sprintf("user>>>%s>>>traffic>>>%s", email, direction))
		}
		x.cumTraffic[uid] = cum
	}
}

// Called under x.mu immediately after a partial successful auth-store change.
// New connections can then use native atomics instead of the late-byte path.
func (x *Xray) syncStatsUsers() {
	if x.statsTracker != nil {
		x.statsTracker.setActive(x.users, x.protocol)
	}
}
