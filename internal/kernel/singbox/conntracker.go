package singbox

import (
	"context"
	"io"
	"net"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	singM "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/time/rate"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/nlog"
)

// ipPool caches ipSnapshot maps to reduce allocations.
var ipPool = sync.Pool{
	New: func() interface{} {
		return make(map[string]struct{}, 16)
	},
}

// ─── Per-user statistics ────────────────────────────────────────────────────

// userStats holds per-user traffic counters and alive IP tracking.
// Packet counters use atomics under a per-user retirement barrier.
// IP tracking uses a lightweight mutex (only touched at connect/disconnect).
type userStats struct {
	upload   atomic.Int64
	download atomic.Int64

	counterMu sync.RWMutex
	retired   bool
	refs      int // auth streams, protected by usersMu

	admissionMu sync.Mutex
	mu          sync.RWMutex   // RWMutex for concurrent reads
	ips         map[string]int // sourceIP → refcount (number of active conns from that IP)
	connCount   int            // total active connections
}

// addConn registers a new connection from sourceIP.
func (u *userStats) addConn(sourceIP string) {
	u.mu.Lock()
	u.connCount++
	if u.ips == nil {
		u.ips = make(map[string]int)
	}
	u.ips[sourceIP]++
	u.mu.Unlock()
}

// removeConn unregisters a connection from sourceIP.
func (u *userStats) removeConn(sourceIP string) {
	u.mu.Lock()
	u.connCount--
	u.ips[sourceIP]--
	if u.ips[sourceIP] <= 0 {
		delete(u.ips, sourceIP)
	}
	if u.connCount == 0 {
		// Clearing keys alone retains the map's capacity after an IP burst.
		u.ips = nil
	}
	u.mu.Unlock()
}

// distinctIPs returns the number of distinct IPs currently connected.
func (u *userStats) distinctIPs() int {
	u.mu.Lock()
	n := len(u.ips)
	u.mu.Unlock()
	return n
}

// ipSnapshot returns a pooled copy of the current IP set.
func (u *userStats) ipSnapshot() map[string]struct{} {
	cp := ipPool.Get().(map[string]struct{})
	for k := range cp {
		delete(cp, k)
	}
	u.mu.Lock()
	for ip := range u.ips {
		cp[ip] = struct{}{}
	}
	u.mu.Unlock()
	return cp
}

// releaseIPSnapshot returns the snapshot to pool.
// Large maps are discarded to prevent memory bloat.
func releaseIPSnapshot(m map[string]struct{}) {
	// Discard large maps to prevent pool memory bloat
	if len(m) > 64 {
		return
	}
	ipPool.Put(m)
}

// aliveIPList returns the set of alive IPs as a boolean map (for reporting).
func (u *userStats) aliveIPList() map[string]bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	if len(u.ips) == 0 {
		return nil
	}
	result := make(map[string]bool, len(u.ips))
	for ip := range u.ips {
		result[ip] = true
	}
	return result
}

// ─── ConnTracker ────────────────────────────────────────────────────────────

// ConnTracker provides per-user traffic counting, alive IP tracking, device
// limit gate-keeping, and per-user speed limiting for the sing-box kernel.
//
// Architecture: instead of maintaining a per-connection map (O(connections)),
// it maintains per-user atomic counters and IP refcount sets (O(users)).
// This means:
//   - GetUserTraffic is O(users), not O(connections)
//   - No Snapshot/pending buffer needed
//   - No per-connection map lock contention
//   - Bytes are counted directly into per-user atomics via CountFunc callbacks
//
// The per-connection wrapper (trackedConn) is still needed for:
//   - Hooking into sing's ReadCounter/WriteCounter for zero-copy byte counting
//   - Close callback to decrement IP refcounts
//   - Per-connection rate limit token accumulation (amortized WaitN)
type ConnTracker struct {
	access     *access.Collector
	usersMu    sync.RWMutex
	users      map[int]*userStats  // auth ID -> byte counters
	trafficGap map[int][2]int64    // final values awaiting an absent snapshot
	authUUID   map[int]string      // auth ID -> UUID for numeric Naive usernames
	accountIDs map[int]int         // auth ID -> real account ID
	accounts   map[int]*userStats  // account ID -> shared IP references
	uuidMap    map[string]int      // UUID → userID (for lookup in RoutedConnection)
	connMap    map[string]net.Conn // connID → conn (only for force-close support)
	connPeak   int                 // highest occupancy since the last index rebuild
	packetMap  map[string]*trackedPacketConn

	idCounter atomic.Int64

	// Size fresh snapshots from recent activity, rather than all configured users.
	lastTrafficUsers atomic.Int64
	lastOnlineUsers  atomic.Int64

	// speedLimitFunc resolves a user UUID to a *rate.Limiter.
	speedLimitFunc atomic.Pointer[func(uuid string) *rate.Limiter]

	// deviceLimitFunc resolves a user UUID to their device limit.
	deviceLimitFunc atomic.Pointer[func(uuid string) (int, bool)]

	disableDeviceGate bool

	// Multi-node device state from panel
	globalDevices    map[int]map[string]bool // userID → IP → exists
	globalMu         sync.RWMutex
	globalLastUpdate time.Time
}

// NewConnTracker creates a tracker.
func NewConnTracker(_ int) *ConnTracker {
	return &ConnTracker{
		access:        access.NewCollector(access.Config{}),
		users:         make(map[int]*userStats),
		trafficGap:    make(map[int][2]int64),
		uuidMap:       make(map[string]int),
		accountIDs:    make(map[int]int),
		accounts:      make(map[int]*userStats),
		connMap:       make(map[string]net.Conn),
		packetMap:     make(map[string]*trackedPacketConn),
		globalDevices: make(map[int]map[string]bool),
	}
}

func (t *ConnTracker) SetDisableDeviceGate(disable bool) {
	t.disableDeviceGate = disable
}

// SetSpeedLimitFunc configures the per-user speed limit lookup.
func (t *ConnTracker) SetSpeedLimitFunc(fn func(uuid string) *rate.Limiter) {
	t.speedLimitFunc.Store(&fn)
}

// SetDeviceLimitFunc configures the per-user device limit lookup for gate-keeping.
func (t *ConnTracker) SetDeviceLimitFunc(fn func(uuid string) (int, bool)) {
	t.deviceLimitFunc.Store(&fn)
}

// SetUserMap replaces the UUID→userID mapping and ensures per-user stats
// structs exist for all users. Old users that are no longer present keep
// their stats until their connections drain.
func (t *ConnTracker) SetUserMap(m map[string]int, billing ...map[int]int) {
	t.usersMu.Lock()
	// Publish the admission barrier before collecting old streams. Close outside
	// usersMu: Close removes its own index entry. Counters survive revocation.
	next := make(map[string]int, len(m))
	for uuid, uid := range m {
		next[uuid] = uid
	}
	t.uuidMap = next
	t.authUUID = make(map[int]string, len(m))
	for uuid, uid := range m {
		t.authUUID[uid] = uuid
		if _, ok := t.users[uid]; !ok {
			t.users[uid] = &userStats{}
		}
	}
	t.accountIDs = make(map[int]int, len(m))
	for _, uid := range m {
		id := uid
		if len(billing) > 0 && billing[0][uid] > 0 {
			id = billing[0][uid]
		}
		t.accountIDs[uid] = id
		if t.accounts[id] == nil {
			t.accounts[id] = t.users[id]
			if t.accounts[id] == nil {
				t.accounts[id] = &userStats{}
			}
		}
	}
	var revoked []io.Closer
	for _, conn := range t.connMap {
		if c, ok := conn.(*trackedConn); ok && (next[c.uuid] != c.userID) {
			revoked = append(revoked, c)
		}
	}
	for _, c := range t.packetMap {
		if next[c.uuid] != c.userID {
			revoked = append(revoked, c)
		}
	}
	t.usersMu.Unlock()
	for _, conn := range revoked {
		_ = conn.Close()
	}
}

// UpdateGlobalDevices syncs global device state from panel.
func (t *ConnTracker) UpdateGlobalDevices(users map[int][]string) {
	t.globalMu.Lock()
	t.globalDevices = make(map[int]map[string]bool, len(users))
	for uid, ips := range users {
		m := make(map[string]bool, len(ips))
		for _, ip := range ips {
			m[ip] = true
		}
		t.globalDevices[uid] = m
	}
	t.globalLastUpdate = time.Now()
	t.globalMu.Unlock()
	nlog.Core().Debug("global device state updated", "users", len(users))
}

// ClearGlobalDevices resets global device state (on WS disconnect).
func (t *ConnTracker) ClearGlobalDevices() {
	t.globalMu.Lock()
	t.globalDevices = make(map[int]map[string]bool)
	t.globalLastUpdate = time.Time{}
	t.globalMu.Unlock()
	nlog.Core().Debug("global device state cleared")
}

// ─── adapter.ConnectionTracker ──────────────────────────────────────────────

// RoutedConnection wraps a TCP conn to count bytes per-user, track IPs,
// and optionally rate-limit. Gate-keeps device limits at connection time.
func (t *ConnTracker) RoutedConnection(
	ctx context.Context, conn net.Conn,
	metadata adapter.InboundContext,
	_ adapter.Rule, outbound adapter.Outbound,
) net.Conn {
	if t.access.Enabled() && canSniffAccess(outbound, &metadata) {
		conn = sniffAccessStream(ctx, conn, &metadata)
	}
	uuid := metadata.User
	sourceIP := metadata.Source.Addr.String()

	t.usersMu.Lock()
	uid := t.uuidMap[uuid]
	// Naive retains its numeric username while limits resolve the original UUID.
	if uid == 0 {
		if id, err := strconv.Atoi(uuid); err == nil && t.accountIDs[id] > 0 {
			uid, uuid = id, t.authUUID[id]
		}
	}
	us := t.users[uid]
	accountID := t.accountIDs[uid]
	account := t.accounts[accountID]

	if uid == 0 || account == nil || t.admitAccount(account, accountID, uuid, sourceIP) {
		t.usersMu.Unlock()
		conn.Close()
		return conn
	}

	connID := t.nextID()

	var lim *rate.Limiter
	if slf := t.speedLimitFunc.Load(); slf != nil {
		lim = (*slf)(uuid)
	}

	flow, directPort := t.newAccessFlow(uid, metadata, "tcp", outbound)
	tracked := &trackedConn{
		Conn:       conn,
		accessFlow: flow,
		directPort: directPort,
		tracker:    t,
		us:         us,
		account:    account,
		userID:     uid,
		uuid:       uuid,
		accountID:  accountID,
		connID:     connID,
		sourceIP:   sourceIP,
		limiter:    lim,
		ctx:        ctx,
	}
	us.refs++
	t.connMap[connID] = tracked
	if size := len(t.connMap); size > t.connPeak {
		t.connPeak = size
	}
	t.usersMu.Unlock()
	return tracked
}

// RoutedPacketConnection shares the admission barrier and close index with TCP.
func (t *ConnTracker) RoutedPacketConnection(
	ctx context.Context, conn N.PacketConn,
	metadata adapter.InboundContext,
	_ adapter.Rule, outbound adapter.Outbound,
) N.PacketConn {
	uuid := metadata.User
	sourceIP := metadata.Source.Addr.String()

	t.usersMu.Lock()
	uid := t.uuidMap[uuid]
	// Naive retains its numeric username while limits resolve the original UUID.
	if uid == 0 {
		if id, err := strconv.Atoi(uuid); err == nil && t.accountIDs[id] > 0 {
			uid, uuid = id, t.authUUID[id]
		}
	}
	us := t.users[uid]
	accountID := t.accountIDs[uid]
	account := t.accounts[accountID]

	if uid == 0 || account == nil || t.admitAccount(account, accountID, uuid, sourceIP) {
		t.usersMu.Unlock()
		conn.Close()
		return conn
	}

	connID := t.nextID()

	var lim *rate.Limiter
	if slf := t.speedLimitFunc.Load(); slf != nil {
		lim = (*slf)(uuid)
	}

	flow, directPort := t.newAccessFlow(uid, metadata, "udp", outbound)
	tracked := &trackedPacketConn{
		PacketConn: conn,
		accessFlow: flow,
		directPort: directPort,
		tracker:    t,
		us:         us,
		account:    account,
		userID:     uid,
		uuid:       uuid,
		accountID:  accountID,
		connID:     connID,
		sourceIP:   sourceIP,
		limiter:    lim,
		ctx:        ctx,
	}
	if canSniffAccess(outbound, &metadata) {
		tracked.sniffDest.Store(&quicSniffState{dest: metadata.Destination})
	}
	us.refs++
	t.packetMap[connID] = tracked
	t.usersMu.Unlock()
	return tracked
}

// admitAccount serializes the check and registration across all aliases.
func (t *ConnTracker) admitAccount(account *userStats, id int, uuid, ip string) bool {
	if account == nil {
		return false
	}
	account.admissionMu.Lock()
	defer account.admissionMu.Unlock()
	if !t.disableDeviceGate {
		if fn := t.deviceLimitFunc.Load(); fn != nil {
			if limit, ok := (*fn)(uuid); ok && t.checkDeviceGate(account, id, ip, limit) {
				return true
			}
		}
	}
	account.addConn(ip)
	return false
}

// checkDeviceGate rejects connections exceeding device limit.
// Strategy: merge local + global state when fresh; local-only when stale.
func (t *ConnTracker) checkDeviceGate(us *userStats, userID int, sourceIP string, limit int) bool {
	if us == nil || limit <= 0 {
		return false
	}

	us.mu.RLock()
	localIPs := make(map[string]bool, len(us.ips))
	for ip := range us.ips {
		localIPs[ip] = true
	}
	localCount := len(us.ips)
	us.mu.RUnlock()

	// Already known locally
	if localIPs[sourceIP] {
		return false
	}

	// Check global state freshness
	t.globalMu.RLock()
	globalStale := time.Since(t.globalLastUpdate) > 60*time.Second
	globalIPs := t.globalDevices[userID]
	t.globalMu.RUnlock()

	// Stale or missing global state → local-only check
	if globalStale || globalIPs == nil {
		if localCount < limit {
			return false
		}
		ipList := make([]string, 0, localCount+1)
		for ip := range localIPs {
			ipList = append(ipList, ip)
		}
		ipList = append(ipList, sourceIP)
		sort.Strings(ipList)
		for i := 0; i < limit && i < len(ipList); i++ {
			if ipList[i] == sourceIP {
				return false
			}
		}
		nlog.Core().Debug("device limit: local over limit, rejecting",
			"userID", userID, "ip", sourceIP, "localIPs", localCount, "limit", limit)
		return true
	}

	// Known globally (from other node)
	if globalIPs[sourceIP] {
		return false
	}

	// Merge local + global
	allIPs := make(map[string]bool)
	for ip := range localIPs {
		allIPs[ip] = true
	}
	for ip := range globalIPs {
		allIPs[ip] = true
	}

	if len(allIPs) < limit {
		return false
	}

	// Over limit → lexicographic selection
	ipList := make([]string, 0, len(allIPs)+1)
	for ip := range allIPs {
		ipList = append(ipList, ip)
	}
	ipList = append(ipList, sourceIP)
	sort.Strings(ipList)

	for i := 0; i < limit && i < len(ipList); i++ {
		if ipList[i] == sourceIP {
			return false
		}
	}
	nlog.Core().Debug("device limit: total over limit, rejecting",
		"userID", userID, "ip", sourceIP, "totalIPs", len(allIPs), "limit", limit)
	return true
}

func (t *ConnTracker) nextID() string {
	return "sb-" + formatInt36(t.idCounter.Add(1))
}

func formatInt36(n int64) string {
	const digits = "0123456789abcdefghijklmnopqrstuvwxyz"
	if n == 0 {
		return "0"
	}
	var buf [13]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = digits[n%36]
		n /= 36
	}
	return string(buf[i:])
}

// ─── Public API ─────────────────────────────────────────────────────────────

// GetUserTraffic returns per-user cumulative traffic and alive IPs.
// This is O(users), not O(connections).
func (t *ConnTracker) GetUserTraffic() (traffic map[int][2]int64, aliveIPs map[int]map[string]bool, connCount int) {
	t.usersMu.Lock()
	gap := t.trafficGap
	t.trafficGap = make(map[int][2]int64)
	traffic = make(map[int][2]int64, min(len(t.users), int(t.lastTrafficUsers.Load())))
	aliveIPs = make(map[int]map[string]bool, min(len(t.users), int(t.lastOnlineUsers.Load())))
	for uid, us := range t.users {
		us.counterMu.Lock()
		up := us.upload.Load()
		down := us.download.Load()
		if previous, pending := gap[uid]; pending && (up > 0 || down > 0) {
			// A re-add or tail before the absent snapshot continues the old
			// epoch. In particular, a final shutdown sample must not defer bytes.
			up = us.upload.Add(previous[0])
			down = us.download.Add(previous[1])
		}
		if up > 0 || down > 0 {
			traffic[uid] = [2]int64{up, down}
		}
		// Publish the final cumulative value first. Its offset survives only
		// until the next sample: merge new bytes, or omit an idle ID to reset
		// Tracker's baseline before a fresh epoch becomes visible.
		if _, admitted := t.authUUID[uid]; !admitted && us.refs == 0 {
			us.retired = true
			delete(t.users, uid)
			if up > 0 || down > 0 {
				t.trafficGap[uid] = [2]int64{up, down}
			}
		}
		us.counterMu.Unlock()
	}
	configuredAccounts := make(map[int]bool, len(t.accountIDs))
	for _, id := range t.accountIDs {
		configuredAccounts[id] = true
	}
	for uid, us := range t.accounts {
		ips := us.aliveIPList()
		if ips != nil {
			aliveIPs[uid] = ips
		}

		us.mu.Lock()
		connCount += us.connCount
		if us.connCount == 0 && !configuredAccounts[uid] {
			delete(t.accounts, uid)
		}
		us.mu.Unlock()
	}
	t.lastTrafficUsers.Store(int64(len(traffic)))
	t.lastOnlineUsers.Store(int64(len(aliveIPs)))
	t.usersMu.Unlock()
	return
}

// countTraffic transfers late callbacks from retired streams to the current
// epoch. Only callbacks holding the old stream retain the old stats object;
// periodic sampling never scans historical objects.
func (t *ConnTracker) countTraffic(us *userStats, uid int, n int64, upload bool) {
	us.counterMu.RLock()
	if us.retired {
		us.counterMu.RUnlock()
		t.usersMu.Lock()
		current := t.users[uid]
		if current == nil {
			current = &userStats{}
			t.users[uid] = current
		}
		if upload {
			current.upload.Add(n)
		} else {
			current.download.Add(n)
		}
		t.usersMu.Unlock()
		return
	}
	if upload {
		us.upload.Add(n)
	} else {
		us.download.Add(n)
	}
	us.counterMu.RUnlock()
}

// CloseByID force-closes a connection by its ID.
func (t *ConnTracker) CloseByID(id string) bool {
	t.usersMu.RLock()
	conn, ok := t.connMap[id]
	packet := t.packetMap[id]
	t.usersMu.RUnlock()
	if packet != nil {
		_ = packet.Close()
		return true
	}
	if !ok {
		return false
	}
	if conn != nil {
		conn.Close()
	}
	return true
}

// CloseByUUID force-closes ALL connections for a given user UUID.
func (t *ConnTracker) CloseByUUID(uuid string) int {
	t.usersMu.RLock()
	var conns []io.Closer
	accountID := 0
	if uid := t.uuidMap[uuid]; uid > 0 && uid == t.accountIDs[uid] {
		accountID = uid
	}
	// Identity is stored on each stream, independent of the current auth map.
	for _, conn := range t.connMap {
		if c, ok := conn.(*trackedConn); ok && c.uuid == uuid && c.userID == c.accountID {
			accountID = c.accountID
		}
	}
	for _, c := range t.packetMap {
		if c.uuid == uuid && c.userID == c.accountID {
			accountID = c.accountID
		}
	}
	for _, conn := range t.connMap {
		if c, ok := conn.(*trackedConn); ok && (c.uuid == uuid || (accountID > 0 && c.accountID == accountID)) {
			conns = append(conns, c)
		}
	}
	for _, c := range t.packetMap {
		if c.uuid == uuid || (accountID > 0 && c.accountID == accountID) {
			conns = append(conns, c)
		}
	}
	t.usersMu.RUnlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
	return len(conns)
}

// ActiveCount returns the total number of active connections.
func (t *ConnTracker) ActiveCount() int {
	t.usersMu.RLock()
	total := 0
	for _, us := range t.accounts {
		us.mu.Lock()
		total += us.connCount
		us.mu.Unlock()
	}
	t.usersMu.RUnlock()
	return total
}

// removeConnRef removes the connection reference from connMap on close.
func (t *ConnTracker) removeConnRef(connID string) {
	t.usersMu.Lock()
	if c, ok := t.connMap[connID].(*trackedConn); ok && c.us != nil {
		c.us.refs--
	}
	if c := t.packetMap[connID]; c != nil && c.us != nil {
		c.us.refs--
	}
	delete(t.connMap, connID)
	delete(t.packetMap, connID)
	// Map deletion does not release peak capacity. Rebuild only after a fourfold
	// drop, keeping small tables to avoid reallocating on every short connection.
	if t.connPeak >= 256 && len(t.connMap) < t.connPeak/4 {
		remaining := make(map[string]net.Conn, len(t.connMap))
		for id, conn := range t.connMap {
			remaining[id] = conn
		}
		t.connMap = remaining
		t.connPeak = len(remaining)
	}
	t.usersMu.Unlock()
}

// ─── trackedConn (TCP) ──────────────────────────────────────────────────────

// RateLimitedWriter wraps a Writer with non-blocking rate limiting.
// Uses AllowN for instant checks and context-aware waiting when needed.
type RateLimitedWriter struct {
	writer  io.Writer
	limiter *rate.Limiter
	ctx     context.Context
}

// Write implements io.Writer with rate limiting.
func (w *RateLimitedWriter) Write(b []byte) (int, error) {
	// Truncate to burst size
	if burst := w.limiter.Burst(); len(b) > burst {
		b = b[:burst]
	}

	// Fast path: check if tokens available (non-blocking)
	if w.limiter.AllowN(time.Now(), len(b)) {
		return w.writer.Write(b)
	}

	// Slow path: wait for tokens with context cancellation support
	resv := w.limiter.ReserveN(time.Now(), len(b))
	if delay := resv.Delay(); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			// Tokens available, proceed
		case <-w.ctx.Done():
			resv.Cancel()
			return 0, w.ctx.Err()
		}
	}

	return w.writer.Write(b)
}

// RateLimitedReadCloser wraps a Reader with non-blocking rate limiting.
type RateLimitedReadCloser struct {
	reader  io.Reader
	limiter *rate.Limiter
	ctx     context.Context
}

// Read implements io.Reader with rate limiting.
func (r *RateLimitedReadCloser) Read(b []byte) (int, error) {
	// Truncate to burst size
	if burst := r.limiter.Burst(); len(b) > burst {
		b = b[:burst]
	}

	n, err := r.reader.Read(b)
	if n > 0 && r.limiter != nil {
		// Fast path: check if tokens available
		if !r.limiter.AllowN(time.Now(), n) {
			// Slow path: wait with context cancellation
			resv := r.limiter.ReserveN(time.Now(), n)
			if delay := resv.Delay(); delay > 0 {
				timer := time.NewTimer(delay)
				defer timer.Stop()
				select {
				case <-timer.C:
					// Tokens available
				case <-r.ctx.Done():
					resv.Cancel()
					return n, r.ctx.Err()
				}
			}
		}
	}
	return n, err
}

type trackedConn struct {
	net.Conn
	accessFlow *access.Flow
	directPort uint16
	tracker    *ConnTracker
	account    *userStats
	us         *userStats // auth identity byte counters
	userID     int        // auth ID for connection closure
	uuid       string
	accountID  int
	connID     string
	sourceIP   string
	limiter    *rate.Limiter
	ctx        context.Context
	closed     atomic.Bool
}

func (c *trackedConn) Read(b []byte) (int, error) {
	if c.limiter != nil {
		if burst := c.limiter.Burst(); len(b) > burst {
			b = b[:burst]
		}
	}
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.accessFlow.Add(int64(n), 0)
		if c.us != nil {
			c.tracker.countTraffic(c.us, c.userID, int64(n), true) // 从入站读取 = 用户上传
		}
		if c.limiter != nil {
			// Non-blocking rate limiting
			if !c.limiter.AllowN(time.Now(), n) {
				resv := c.limiter.ReserveN(time.Now(), n)
				if delay := resv.Delay(); delay > 0 {
					timer := time.NewTimer(delay)
					defer timer.Stop()
					select {
					case <-timer.C:
						// Tokens available
					case <-c.ctx.Done():
						resv.Cancel()
						return n, c.ctx.Err()
					}
				}
			}
		}
	}
	return n, err
}

func (c *trackedConn) Write(b []byte) (int, error) {
	// Apply rate limiting before write
	if c.limiter != nil {
		if burst := c.limiter.Burst(); len(b) > burst {
			b = b[:burst]
		}
		// Non-blocking check first
		if !c.limiter.AllowN(time.Now(), len(b)) {
			resv := c.limiter.ReserveN(time.Now(), len(b))
			if delay := resv.Delay(); delay > 0 {
				timer := time.NewTimer(delay)
				defer timer.Stop()
				select {
				case <-timer.C:
					// Tokens available
				case <-c.ctx.Done():
					resv.Cancel()
					return 0, c.ctx.Err()
				}
			}
		}
	}

	n, err := c.Conn.Write(b)
	if n > 0 {
		c.accessFlow.Add(0, int64(n))
	}
	if n > 0 && c.us != nil {
		c.tracker.countTraffic(c.us, c.userID, int64(n), false) // 向入站写入 = 用户下载
	}
	return n, err
}

func (c *trackedConn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		if c.account != nil {
			c.account.removeConn(c.sourceIP)
		}
		c.tracker.removeConnRef(c.connID)
	}
	return c.Conn.Close()
}

// makeCountFunc builds a CountFunc for zero-copy byte counting via sing's
// ReadCounter/WriteCounter unwrap interfaces.
func (c *trackedConn) makeCountFunc(counter *atomic.Int64, upload bool) N.CountFunc {
	countAccess := func(n int64) {
		if upload {
			c.accessFlow.Add(n, 0)
		} else {
			c.accessFlow.Add(0, n)
		}
	}
	if c.limiter == nil {
		return func(n int64) { c.tracker.countTraffic(c.us, c.userID, n, upload); countAccess(n) }
	}
	return func(n int64) {
		c.tracker.countTraffic(c.us, c.userID, n, upload)
		countAccess(n)
		// Non-blocking rate limiting with context cancellation
		if !c.limiter.AllowN(time.Now(), int(n)) {
			resv := c.limiter.ReserveN(time.Now(), int(n))
			if delay := resv.Delay(); delay > 0 {
				timer := time.NewTimer(delay)
				defer timer.Stop()
				select {
				case <-timer.C:
					// Tokens available
				case <-c.ctx.Done():
					resv.Cancel()
				}
			}
		}
	}
}

func (c *trackedConn) UnwrapReader() (io.Reader, []N.CountFunc) {
	if c.us == nil {
		return c.Conn, nil
	}
	return c.Conn, []N.CountFunc{c.makeCountFunc(&c.us.upload, true)} // 从入站读取 = 用户上传
}

func (c *trackedConn) UnwrapWriter() (io.Writer, []N.CountFunc) {
	if c.us == nil {
		return c.Conn, nil
	}
	return c.Conn, []N.CountFunc{c.makeCountFunc(&c.us.download, false)} // 向入站写入 = 用户下载
}

func (c *trackedConn) Upstream() any           { return c.Conn }
func (c *trackedConn) ReaderReplaceable() bool { return true }
func (c *trackedConn) WriterReplaceable() bool { return true }

// ─── trackedPacketConn (UDP / QUIC) ─────────────────────────────────────────

type trackedPacketConn struct {
	N.PacketConn
	sniffDest  atomic.Pointer[quicSniffState]
	accessFlow *access.Flow
	directPort uint16
	tracker    *ConnTracker
	account    *userStats
	us         *userStats
	userID     int
	uuid       string
	accountID  int
	connID     string
	sourceIP   string
	limiter    *rate.Limiter
	ctx        context.Context
	closed     atomic.Bool
}

func (c *trackedPacketConn) ReadPacket(buffer *buf.Buffer) (singM.Socksaddr, error) {
	dest, err := c.PacketConn.ReadPacket(buffer)
	if err == nil {
		err = c.onPacketRead(buffer, dest)
	}
	return dest, err
}

func (c *trackedPacketConn) onPacketRead(buffer *buf.Buffer, dest singM.Socksaddr) error {
	n := int64(buffer.Len())
	if c.accessFlow != nil && c.tracker.access.Enabled() {
		c.sniffAccessPacket(buffer.Bytes(), dest)
		c.accessFlow.AddTo(packetAccessTarget(dest), n, 0)
	}
	if c.us != nil {
		c.tracker.countTraffic(c.us, c.userID, n, true)
	}
	return c.waitPacket(n)
}

// TUIC returns the reassembled datagram directly. Keep the native waiter and
// its read options so the copy loop doesn't impose its default buffer size.
func (c *trackedPacketConn) CreateReadWaiter() (N.PacketReadWaiter, bool) {
	waiter, ok := bufio.CreatePacketReadWaiter(c.PacketConn)
	if !ok {
		return nil, false
	}
	return &trackedPacketReadWaiter{waiter, c}, true
}

type trackedPacketReadWaiter struct {
	N.PacketReadWaiter
	conn *trackedPacketConn
}

func (w *trackedPacketReadWaiter) WaitReadPacket() (*buf.Buffer, singM.Socksaddr, error) {
	buffer, dest, err := w.PacketReadWaiter.WaitReadPacket()
	if err != nil {
		return nil, dest, err
	}
	if err := w.conn.onPacketRead(buffer, dest); err != nil {
		buffer.Release() // The copy loop takes ownership only on success.
		return nil, dest, err
	}
	return buffer, dest, nil
}

func (c *trackedPacketConn) WritePacket(buffer *buf.Buffer, dest singM.Socksaddr) error {
	n := int64(buffer.Len())
	if err := c.waitPacket(n); err != nil {
		return err
	}

	err := c.PacketConn.WritePacket(buffer, dest)
	if err == nil && c.accessFlow != nil && c.tracker.access.Enabled() {
		c.accessFlow.AddTo(packetAccessTarget(dest), 0, n)
	}
	if err == nil && c.us != nil {
		c.tracker.countTraffic(c.us, c.userID, n, false) // 向入站写入 = 用户下载
	}
	return err
}

func (c *trackedPacketConn) Close() error {
	if c.closed.CompareAndSwap(false, true) {
		c.sniffDest.Store(nil)
		if c.account != nil {
			c.account.removeConn(c.sourceIP)
		}
		c.tracker.removeConnRef(c.connID)
	}
	return c.PacketConn.Close()
}

// UDP datagrams are indivisible. Cap only the token charge, keeping the
// original payload length for both forwarding and billing.
func (c *trackedPacketConn) waitPacket(n int64) error {
	if c.limiter == nil || n <= 0 {
		return nil
	}
	charge := int(min(n, int64(c.limiter.Burst())))
	if charge <= 0 || c.limiter.AllowN(time.Now(), charge) {
		return nil
	}
	now := time.Now()
	resv := c.limiter.ReserveN(now, charge)
	if !resv.OK() { // The burst can change concurrently.
		return nil
	}
	delay := resv.DelayFrom(now)
	if delay == rate.InfDuration {
		resv.CancelAt(now)
		return nil
	}
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-c.ctx.Done():
		resv.Cancel()
		return c.ctx.Err()
	}
}

func (c *trackedPacketConn) makeCountFunc(upload bool) N.CountFunc {
	return func(n int64) {
		c.tracker.countTraffic(c.us, c.userID, n, upload)
		_ = c.waitPacket(n)
	}
}

// sing v0.8 checks PacketReadCounter even on non-replaceable readers. Hide
// both counter interfaces on the copy path, so every packet goes through the
// tracked methods exactly once. Keep Upstream for headroom/MTU discovery.
type packetCopyConn interface {
	N.PacketConn
	N.PacketReadWaitCreator
}

type packetCopyView struct{ packetCopyConn }

func (v packetCopyView) Upstream() any { return v.packetCopyConn }

func (c *trackedPacketConn) UnwrapPacketReader() (N.PacketReader, []N.CountFunc) {
	if !c.ReaderReplaceable() {
		return packetCopyView{c}, nil
	}
	if c.us == nil {
		return c.PacketConn, nil
	}
	return c.PacketConn, []N.CountFunc{c.makeCountFunc(true)}
}

func (c *trackedPacketConn) UnwrapPacketWriter() (N.PacketWriter, []N.CountFunc) {
	if c.accessFlow != nil {
		return packetCopyView{c}, nil
	}
	if c.us == nil {
		return c.PacketConn, nil
	}
	return c.PacketConn, []N.CountFunc{c.makeCountFunc(false)}
}

func (c *trackedPacketConn) Upstream() any           { return c.PacketConn }
func (c *trackedPacketConn) ReaderReplaceable() bool { return c.accessFlow == nil }

// sing unwraps replaceable writers before checking PacketWriteCounter, which
// would bypass billing and throttling even on the counter-only path.
func (c *trackedPacketConn) WriterReplaceable() bool { return false }
