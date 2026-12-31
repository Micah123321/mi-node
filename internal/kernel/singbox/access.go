package singbox

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/sniff"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	singM "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func (s *SingBox) ConfigureAccess(cfg access.Config) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.connTracker == nil {
		s.connTracker = NewConnTracker(0)
		s.connTracker.SetDisableDeviceGate(s.cfg.LowJitterDisableDeviceGate)
	}
	s.connTracker.access.Configure(cfg)
}

func (s *SingBox) DrainAccess() access.Snapshot {
	ct := s.connTrackerSafe()
	if ct == nil {
		return access.Snapshot{Entries: []access.Entry{}}
	}
	return ct.access.Drain()
}

// Default and explicit routes use the same side channel. The parsers only
// see a private copy after route selection, so Host/SNI cannot affect routing.
func canSniffAccess(outbound adapter.Outbound, m *adapter.InboundContext) bool {
	return outbound != nil && outbound.Type() != C.TypeBlock &&
		m.Destination.IsIP() && !m.RouteOriginalDestination.IsValid() && m.Protocol == "" && m.SniffError == nil && !sniff.Skip(m)
}

func sniffAccessStream(ctx context.Context, conn net.Conn, m *adapter.InboundContext) net.Conn {
	b := buf.NewPacket()
	m.SniffError = sniff.PeekStream(ctx, m, conn, nil, b, 300*time.Millisecond, sniff.TLSClientHello, sniff.HTTPHost)
	if b.IsEmpty() {
		b.Release()
		return conn
	}
	// Replay all bytes, including incomplete or unrecognized handshakes.
	return bufio.NewCachedConn(conn, b)
}

const maxQUICSniffPackets = 4

type quicSniffState struct {
	mu        sync.Mutex
	dest      singM.Socksaddr
	packets   int
	fragments any
}

// A malformed CRYPTO frame can panic inside the parser. Only suppress that
// parser failure, leaving forwarding, billing and rate limiting untouched.
func parseAccessQUIC(ctx context.Context, m *adapter.InboundContext, packet []byte) (err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("malformed QUIC Initial")
		}
	}()
	return sniff.QUICClientHello(ctx, m, packet)
}

func (c *trackedPacketConn) sniffAccessPacket(packet []byte, dest singM.Socksaddr) {
	state := c.sniffDest.Load()
	if state == nil {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if c.sniffDest.Load() != state {
		return
	}
	if dest != state.dest {
		c.sniffDest.Store(nil)
		return
	}
	state.packets++
	m := adapter.InboundContext{Destination: dest, SniffContext: state.fragments}
	err := parseAccessQUIC(c.ctx, &m, packet)
	if errors.Is(err, sniff.ErrNeedMoreData) && state.packets < maxQUICSniffPackets {
		state.fragments = m.SniffContext
		return
	}
	c.sniffDest.Store(nil)
	if err == nil && m.Domain != "" {
		c.accessFlow.SetTarget(accessTarget(m, "udp"))
	}
}

func packetAccessTarget(dest singM.Socksaddr) access.Target {
	t := access.Target{Port: int(dest.Port), Network: "udp"}
	if dest.IsFqdn() {
		t.Domain = dest.Fqdn
		t.DomainSource = "request"
	}
	if dest.Addr.IsValid() {
		t.IP = dest.Addr.String()
	}
	return t
}

// Keep a dormant flow even while disabled. Existing copy loops consult the
// collector on every observation, so enabling access needs no reconnect.
// A nonzero port identifies an unmodified direct request eligible for backfill.
func (t *ConnTracker) newAccessFlow(uid int, m adapter.InboundContext, network string, outbound adapter.Outbound) (*access.Flow, uint16) {
	var directPort uint16
	if outbound != nil && outbound.Type() == C.TypeDirect && !m.FakeIP &&
		m.Destination.IsFqdn() && (!m.RouteOriginalDestination.IsValid() || m.RouteOriginalDestination == m.Destination) {
		directPort = m.Destination.Port
	} else {
		m.DestinationAddresses = nil
	}
	return t.access.NewFlow(uid, accessTarget(m, network)), directPort
}

// sing-box reports success after choosing the winning socket and before
// copying even the cached handshake payload. Forward the native handshake
// (including its error) without interposing on TCP reads or writes.
func (c *trackedConn) ConnHandshakeSuccess(remote net.Conn) error {
	if c.directPort != 0 && remote != nil {
		setAccessPeer(c.accessFlow, remote.RemoteAddr(), c.directPort, "tcp")
	}
	return N.ReportConnHandshakeSuccess(c.Conn, remote)
}

func (c *trackedPacketConn) PacketConnHandshakeSuccess(remote net.PacketConn) error {
	// UDPConnect's UnbindPacketConn exposes RemoteAddr. An unconnected
	// ListenPacket socket has no peer, so never use its local address.
	if peer, ok := remote.(interface{ RemoteAddr() net.Addr }); c.directPort != 0 && ok {
		setAccessPeer(c.accessFlow, peer.RemoteAddr(), c.directPort, "udp")
	}
	return N.ReportPacketConnHandshakeSuccess(c.PacketConn, remote)
}

func setAccessPeer(flow *access.Flow, addr net.Addr, port uint16, network string) {
	// Compare the socket port before narrowing to uint16. A local forwarder
	// can expose a perfectly valid unicast IP on a different port.
	switch peer := addr.(type) {
	case *net.TCPAddr:
		if peer == nil || network != "tcp" || peer.Port != int(port) || peer.Zone != "" {
			return
		}
	case *net.UDPAddr:
		if peer == nil || network != "udp" || peer.Port != int(port) || peer.Zone != "" {
			return
		}
	case singM.Socksaddr:
		if peer.Port != port {
			return
		}
	default:
		return
	}
	if ip := singM.AddrFromNet(addr).Unmap(); ip.IsGlobalUnicast() {
		flow.SetResolvedIP(ip.String())
	}
}

func accessTarget(m adapter.InboundContext, network string) access.Target {
	dest := m.Destination
	// RouteOriginalDestination retains the request before route overrides.
	if m.RouteOriginalDestination.IsValid() {
		dest = m.RouteOriginalDestination
	}
	// QUIC inbounds also put their listener address here; only fake-IP
	// translation makes OriginDestination a client-requested endpoint.
	if m.FakeIP && m.OriginDestination.IsValid() {
		dest = m.OriginDestination
	}
	t := packetAccessTarget(dest)
	t.Network = network
	// Resolution belongs to the current route host. Keep only an unambiguous
	// address, never an override's address or an arbitrary DNS candidate.
	if t.Domain != "" && t.IP == "" && dest == m.Destination && !m.FakeIP && len(m.DestinationAddresses) == 1 {
		ip := m.DestinationAddresses[0].Unmap()
		if ip.IsGlobalUnicast() {
			t.IP = ip.String()
		}
	}
	// Domain alone can come from the core's reverse DNS cache. These
	// successful sniffers explicitly overwrite it with Host/SNI metadata.
	if t.Domain == "" && m.SniffError == nil && m.Domain != "" && (m.Protocol == "http" || m.Protocol == "tls" || m.Protocol == "quic") {
		if _, err := netip.ParseAddr(m.Domain); err == nil {
			return t
		}
		t.Domain = m.Domain
		t.DomainSource = "sniff"
	}
	return t
}
