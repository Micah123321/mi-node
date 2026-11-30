package xray

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"sync/atomic"
	_ "unsafe"

	xrayDispatcher "github.com/xtls/xray-core/app/dispatcher"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/bandwidth"
	"github.com/xtls/xray-core/features/routing"
	"github.com/xtls/xray-core/transport"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/micah123321/mi-node/internal/nlog"
)

// Access xray's internal config creator registry so we can replace the
// default dispatcher factory with ours. This runs AFTER xray's init()
// functions because our package imports xray (dependency order guarantee).
//
//go:linkname typeCreatorRegistry github.com/xtls/xray-core/common.typeCreatorRegistry
var typeCreatorRegistry map[reflect.Type]common.ConfigCreator

var origDispatcherFactory common.ConfigCreator

// globalLimitDispatcher is set when the factory creates a LimitDispatcher.
// The Xray kernel reads it to configure limits and get connections.
var globalLimitDispatcher atomic.Pointer[LimitDispatcher]
var globalDisableXrayDeviceGate atomic.Bool

func init() {
	configType := reflect.TypeOf((*xrayDispatcher.Config)(nil))
	origDispatcherFactory = typeCreatorRegistry[configType]
	typeCreatorRegistry[configType] = limitDispatcherFactory
}

func limitDispatcherFactory(ctx context.Context, config interface{}) (interface{}, error) {
	orig, err := origDispatcherFactory(ctx, config)
	if err != nil {
		return nil, err
	}
	inner, ok := orig.(routing.Dispatcher)
	if !ok {
		return orig, nil
	}
	ld := &LimitDispatcher{
		inner:             orig,
		innerDisp:         inner,
		limitedIPs:        make(map[string]map[string]int),
		disableDeviceGate: globalDisableXrayDeviceGate.Load(),
	}
	if err := installAccessOutboundHook(ctx, config, orig); err != nil {
		return nil, err
	}
	globalLimitDispatcher.Store(ld)
	nlog.Core().Debug("xray: limit dispatcher installed")
	return ld, nil
}

// LimitDispatcher wraps xray's DefaultDispatcher to enforce per-user
// admission checks before a request is dispatched into xray-core.
//
// Dispatch retains the native pipe reader required by mux/XUDP close paths.
// Access collection decorates native writer counters and the routed outbound
// handoff; DispatchLink retains the core's own timeout/sniff reader wrappers.
type LimitDispatcher struct {
	inner     interface{}        // original DefaultDispatcher (Feature + Dispatcher)
	innerDisp routing.Dispatcher // same object, typed as Dispatcher
	access    atomic.Pointer[access.Collector]

	// limitedUsers: users with device limit > 0, protected by mu.
	// Needs deterministic IP ordering for kick decisions.
	mu             sync.RWMutex
	limitedIPs     map[string]map[string]int // email → sourceIP → refcount
	deviceLimits   map[string]int            // email → max devices
	emailToAccount map[string]int
	accountIDs     map[string]int
	emailToUID     map[string]int // email → panel user ID

	// unlimitedIPs: per-user containers; membership changes under their own lock.
	// Each entry is *ipCounter{ips sync.Map}.
	unlimitedIPs sync.Map // email → *ipCounter

	connCount         atomic.Int64 // total active connections tracked by dispatcher
	disableDeviceGate bool
	connEpoch         uint64 // protected by mu; invalidates leases on reset
	identities        map[string]*dispatchIdentity
	links             map[*connectionLease]*transport.Link
}

type dispatchIdentity struct {
	uid   int
	token string
}

// ipCounter serializes admission and retirement for a single unlimited user.
type ipCounter struct {
	mu      sync.Mutex
	refs    int
	retired bool
	ips     sync.Map // sourceIP -> *atomic.Int64 (refcount)
}

// connectionLease owns the exact admission state, independent of later limits.
type connectionLease struct {
	email, sourceIP string
	authEmail       string
	identity        *dispatchIdentity
	accountID       int
	cancel          context.CancelFunc
	inbound         net.Conn
	epoch           uint64
	limited         map[string]int
	unlimited       *ipCounter
	tracked         bool // protected by dispatcher.mu
	closed          atomic.Bool
}

// aliveIPs returns a snapshot of distinct IPs.
func (ic *ipCounter) aliveIPs() map[string]bool {
	result := make(map[string]bool)
	ic.ips.Range(func(key, _ interface{}) bool {
		if rv, ok := ic.ips.Load(key); ok && rv.(*atomic.Int64).Load() > 0 {
			result[key.(string)] = true
		}
		return true
	})
	return result
}

// ─── routing.Dispatcher ──────────────────────────────────────────────────────

func (d *LimitDispatcher) Dispatch(ctx context.Context, dest net.Destination) (*transport.Link, error) {
	email, lease, err := d.identifyAndCheck(ctx, dest)
	if err != nil {
		return nil, err
	}

	if lease != nil {
		ctx, lease.cancel = context.WithCancel(ctx)
		lease.inbound = session.InboundFromContext(ctx).Conn
	}
	ctx, flow := d.accessContext(ctx, dest, email)
	link, err := d.innerDisp.Dispatch(ctx, dest)
	if err != nil {
		if lease != nil && lease.cancel != nil {
			lease.cancel()
		}
		d.delConn(lease)
		return nil, err
	}

	if flow != nil {
		link.Writer = wrapAccessWriter(link.Writer, flow, destinationTarget(dest), true)
	}
	if email != "" {
		if !d.trackLink(link, lease) {
			return nil, errors.New("user revoked")
		}
	}
	return link, nil
}

func (d *LimitDispatcher) DispatchLink(ctx context.Context, dest net.Destination, link *transport.Link) error {
	email, lease, err := d.identifyAndCheck(ctx, dest)
	if err != nil {
		return err
	}

	if lease != nil {
		ctx, lease.cancel = context.WithCancel(ctx)
		lease.inbound = session.InboundFromContext(ctx).Conn
	}
	ctx, flow := d.accessContext(ctx, dest, email)
	if flow != nil {
		// Native DispatchLink always puts its own TimeoutWrapperReader around
		// this supplied reader. Dispatch/mux pipe readers are never replaced.
		link.Reader = &accessReader{Reader: link.Reader, flow: flow, target: destinationTarget(dest)}
	}
	if email != "" {
		if !d.trackLink(link, lease) {
			return errors.New("user revoked")
		}
	}
	err = d.innerDisp.DispatchLink(ctx, dest, link)
	if err != nil {
		d.delConn(lease)
	}
	return err
}

// identifyAndCheck extracts identity and binds lifecycle to admission state.
func (d *LimitDispatcher) identifyAndCheck(ctx context.Context, dest net.Destination) (email string, lease *connectionLease, err error) {
	si := session.InboundFromContext(ctx)
	if si == nil || si.User == nil || len(si.User.Email) == 0 {
		return "", nil, nil
	}
	email = si.User.Email
	d.mu.RLock()
	identity, exists := d.identities[email]
	accountID := d.emailToAccount[email]
	managed := d.identities != nil
	d.mu.RUnlock()
	if managed && (!exists || !credentialMatches(si.User, identity.token)) {
		return "", nil, errors.New("user revoked")
	}
	if inst := core.FromContext(ctx); inst != nil {
		if bm, ok := inst.GetFeature(bandwidth.ManagerType()).(bandwidth.Manager); ok && bm.GetUserLimiter(email) != nil {
			// Raw splice bypasses RateLimitWriter and cannot see its nested stats counter.
			// Keep limited streams on the native buffered path for both limits and billing.
			si.CanSpliceCopy = 3
		}
	}
	if d.disableDeviceGate {
		d.mu.RLock()
		lease = &connectionLease{epoch: d.connEpoch, authEmail: email, identity: identity, accountID: accountID}
		d.mu.RUnlock()
		return email, lease, nil
	}
	sourceIP := si.Source.Address.IP().String()
	lease, rejected := d.checkDeviceLimit(email, sourceIP, dest.Network == net.Network_TCP)
	if rejected {
		nlog.Core().Debug("xray: device limit exceeded", "email", email, "ip", sourceIP)
		return "", nil, errors.New("device limit exceeded for " + email)
	}
	lease.authEmail, lease.identity, lease.accountID = email, identity, accountID
	return email, lease, nil
}

// trackLink leaves core-owned readers intact for mux/XUDP close paths.
func (d *LimitDispatcher) trackLink(link *transport.Link, lease *connectionLease) bool {
	link.Writer = &closeTrackingWriter{Writer: link.Writer, onClose: func() { d.delConn(lease) }}
	d.mu.Lock()
	valid := lease.epoch == d.connEpoch && !lease.closed.Load() &&
		(lease.authEmail == "" || d.identities == nil || (lease.identity != nil && d.identities[lease.authEmail] == lease.identity))
	if valid && !lease.tracked {
		lease.tracked = true
		d.connCount.Add(1)
		if d.links == nil {
			d.links = make(map[*connectionLease]*transport.Link)
		}
		d.links[lease] = &transport.Link{Reader: link.Reader, Writer: link.Writer}
	}
	d.mu.Unlock()
	if !valid {
		d.closeLink(link, lease)
	}
	return valid
}

func (d *LimitDispatcher) closeLink(link *transport.Link, lease *connectionLease) {
	if lease.cancel != nil {
		lease.cancel()
	}
	if lease.inbound != nil {
		_ = lease.inbound.Close()
	}
	// Interrupt both native pipe ends; keep their concrete reader types intact.
	common.Interrupt(link.Reader)
	common.Interrupt(link.Writer)
	d.delConn(lease)
}

// RevokeUsers invalidates pending admissions before touching the inbound auth store.
func (d *LimitDispatcher) RevokeUsers(users []model.UserSpec) {
	d.mu.Lock()
	if d.identities == nil {
		d.identities = make(map[string]*dispatchIdentity)
	}
	for _, u := range users {
		delete(d.identities, userEmail(u.ID))
		delete(d.identities, u.UUID)
	}
	closing := make(map[*connectionLease]*transport.Link)
	for lease, link := range d.links {
		if lease.authEmail != "" && d.identities[lease.authEmail] != lease.identity {
			closing[lease] = link
		}
	}
	d.mu.Unlock()
	for lease, link := range closing {
		d.closeLink(link, lease)
	}
}

func (d *LimitDispatcher) CloseUser(uuid string) {
	d.mu.RLock()
	accountID := 0
	if identity := d.identities[uuid]; identity != nil && identity.uid == d.emailToAccount[uuid] {
		accountID = identity.uid
	}
	closing := make(map[*connectionLease]*transport.Link)
	for lease, link := range d.links {
		exact := lease.authEmail == uuid || (lease.identity != nil && lease.identity.token == uuid)
		if exact || (accountID > 0 && lease.accountID == accountID) {
			closing[lease] = link
		}
	}
	d.mu.RUnlock()
	for lease, link := range closing {
		d.closeLink(link, lease)
	}
}

// ─── features.Feature (delegated) ───────────────────────────────────────────

func (d *LimitDispatcher) Type() interface{} { return routing.DispatcherType() }

func (d *LimitDispatcher) Start() error {
	if s, ok := d.inner.(interface{ Start() error }); ok {
		return s.Start()
	}
	return nil
}

func (d *LimitDispatcher) Close() error {
	if c, ok := d.inner.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

// ─── Limit management (called by Xray kernel) ──────────────────────────────

func (d *LimitDispatcher) UpdateLimits(emailToUID map[string]int, deviceLimits, _ map[string]int, billing ...map[string]int) {
	d.updateLimits(emailToUID, deviceLimits, nil, billing...)
}

func (d *LimitDispatcher) updateLimits(emailToUID map[string]int, deviceLimits map[string]int, tokens map[string]string, billing ...map[string]int) {
	d.mu.Lock()
	identities := make(map[string]*dispatchIdentity, len(emailToUID))
	for email, uid := range emailToUID {
		identity := d.identities[email]
		if identity == nil || identity.uid != uid || (tokens != nil && identity.token != tokens[email]) {
			identity = &dispatchIdentity{uid: uid}
			if tokens != nil {
				identity.token = tokens[email]
			}
		}
		identities[email] = identity
	}
	d.identities = identities
	closing := make(map[*connectionLease]*transport.Link)
	for lease, link := range d.links {
		if lease.authEmail != "" && identities[lease.authEmail] != lease.identity {
			closing[lease] = link
		}
	}
	if d.emailToUID == nil {
		d.emailToUID = make(map[string]int)
	}
	if d.emailToAccount == nil {
		d.emailToAccount = make(map[string]int)
	}
	if d.accountIDs == nil {
		d.accountIDs = make(map[string]int)
	}
	limits := make(map[string]int, len(deviceLimits))
	for email, limit := range deviceLimits {
		limits[email] = limit
	}
	for email, uid := range emailToUID {
		// Retain identity metadata for streams admitted before user removal.
		d.emailToUID[email] = uid
		key, accountID := email, uid
		if len(billing) > 0 && billing[0][email] > 0 {
			accountID = billing[0][email]
			d.emailToAccount[email] = accountID
			key = userEmail(accountID)
		}
		d.accountIDs[key] = accountID
		if limit := deviceLimits[email]; limit > 0 && (limits[key] == 0 || limit < limits[key]) {
			limits[key] = limit
		}
	}
	d.deviceLimits = limits
	d.mu.Unlock()
	for lease, link := range closing {
		d.closeLink(link, lease)
	}
}

func (d *LimitDispatcher) ResetConns() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.connEpoch++
	d.limitedIPs = make(map[string]map[string]int)
	d.unlimitedIPs.Clear()
	d.links = nil
	d.connCount.Store(0)
}

// GetConnectionState returns dispatcher-tracked alive IPs and connection count.
// Traffic bytes are intentionally left to xray's built-in stats pipeline.
func (d *LimitDispatcher) GetConnectionState() (aliveIPs map[int]map[string]bool, connCount int) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	emailToUID := d.accountIDs
	limitedIPs := d.limitedIPs

	aliveIPs = make(map[int]map[string]bool)

	// Collect IPs from limited users (under RLock snapshot).
	for email, ipsMap := range limitedIPs {
		uid := emailToUID[email]
		if uid == 0 {
			continue
		}
		ipSet := make(map[string]bool, len(ipsMap))
		for ip := range ipsMap {
			ipSet[ip] = true
		}
		if len(ipSet) > 0 {
			aliveIPs[uid] = ipSet
		}
	}

	// Collect unlimited IPs while reset and the UID mapping remain stable.
	d.unlimitedIPs.Range(func(key, value interface{}) bool {
		email := key.(string)
		uid := emailToUID[email]
		if uid == 0 {
			return true
		}
		ic := value.(*ipCounter)
		if ips := ic.aliveIPs(); len(ips) > 0 {
			// Merge with limited IPs if any
			if existing, ok := aliveIPs[uid]; ok {
				for ip := range ips {
					existing[ip] = true
				}
			} else {
				aliveIPs[uid] = ips
			}
		}
		return true
	})

	connCount = int(d.connCount.Load())
	return
}

// ─── Internal helpers ───────────────────────────────────────────────────────

// checkDeviceLimit returns a lease for the actual admission container.
func (d *LimitDispatcher) checkDeviceLimit(email, sourceIP string, isTCP bool) (*connectionLease, bool) {
	d.mu.RLock()
	if id := d.emailToAccount[email]; id > 0 {
		email = userEmail(id)
	}
	d.mu.RUnlock()
	for {
		d.mu.RLock()
		limit := d.deviceLimits[email]
		if limit <= 0 {
			lease := &connectionLease{email: email, sourceIP: sourceIP, epoch: d.connEpoch}
			if isTCP {
				for {
					v, ok := d.unlimitedIPs.Load(email)
					if !ok {
						v, _ = d.unlimitedIPs.LoadOrStore(email, &ipCounter{})
					}
					ic := v.(*ipCounter)
					ic.mu.Lock()
					if ic.retired {
						ic.mu.Unlock()
						continue
					}
					rv, ok := ic.ips.Load(sourceIP)
					if !ok {
						rv = &atomic.Int64{}
						ic.ips.Store(sourceIP, rv)
					}
					rv.(*atomic.Int64).Add(1)
					ic.refs++
					lease.unlimited = ic
					ic.mu.Unlock()
					break
				}
			}
			d.mu.RUnlock()
			return lease, false
		}
		d.mu.RUnlock()

		// Check and register atomically; limits may change during lock upgrade.
		d.mu.Lock()
		limit = d.deviceLimits[email]
		if limit <= 0 {
			d.mu.Unlock()
			continue
		}
		ips := d.limitedIPs[email]
		active := ips
		if v, ok := d.unlimitedIPs.Load(email); ok {
			active = make(map[string]int, len(ips))
			for ip, count := range ips {
				active[ip] = count
			}
			for ip := range v.(*ipCounter).aliveIPs() {
				active[ip]++
			}
		}
		if active[sourceIP] <= 0 && len(active) >= limit {
			// Preserve the original lexicographic admission policy.
			ipList := make([]string, 0, len(active)+1)
			for ip := range active {
				ipList = append(ipList, ip)
			}
			ipList = append(ipList, sourceIP)
			sort.Strings(ipList)
			allowed := false
			for _, ip := range ipList[:limit] {
				if ip == sourceIP {
					allowed = true
					break
				}
			}
			if !allowed {
				d.mu.Unlock()
				return nil, true
			}
		}
		lease := &connectionLease{email: email, sourceIP: sourceIP, epoch: d.connEpoch}
		if isTCP {
			if ips == nil {
				ips = make(map[string]int)
				d.limitedIPs[email] = ips
			}
			ips[sourceIP]++
			lease.limited = ips
		}
		d.mu.Unlock()
		return lease, false
	}
}

// delConn releases a lease once, without consulting the current device limit.
func (d *LimitDispatcher) delConn(lease *connectionLease) {
	if lease == nil || !lease.closed.CompareAndSwap(false, true) {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.links, lease)
	if lease.epoch != d.connEpoch {
		return
	}
	if ic := lease.unlimited; ic != nil {
		ic.mu.Lock()
		if rv, ok := ic.ips.Load(lease.sourceIP); ok {
			if rv.(*atomic.Int64).Add(-1) == 0 {
				ic.ips.Delete(lease.sourceIP)
			}
		}
		ic.refs--
		if ic.refs == 0 {
			// Admissions that already loaded this container must retry.
			ic.retired = true
			d.unlimitedIPs.CompareAndDelete(lease.email, ic)
		}
		ic.mu.Unlock()
	}
	if ips := lease.limited; ips != nil {
		ips[lease.sourceIP]--
		if ips[lease.sourceIP] == 0 {
			delete(ips, lease.sourceIP)
		}
		if len(ips) == 0 {
			delete(d.limitedIPs, lease.email)
		}
	}
	if lease.tracked {
		d.connCount.Add(-1)
	}
}

type closeTrackingWriter struct {
	buf.Writer
	onClose func()
	closed  atomic.Bool
}

func (w *closeTrackingWriter) Close() error {
	if w.closed.CompareAndSwap(false, true) {
		w.onClose()
	}
	return common.Close(w.Writer)
}

func (w *closeTrackingWriter) Interrupt() {
	if w.closed.CompareAndSwap(false, true) {
		w.onClose()
	}
	common.Interrupt(w.Writer)
}
