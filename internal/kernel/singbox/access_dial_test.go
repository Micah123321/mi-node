package singbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	Maddr "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/time/rate"
)

type accessOutbound struct {
	adapter.Outbound
	kind string
}

func (o accessOutbound) Type() string { return o.kind }
func (o accessOutbound) Tag() string  { return "direct" }

type accessPeer struct {
	net.Conn
	addr net.Addr
}

func (p accessPeer) RemoteAddr() net.Addr { return p.addr }

type handshakeConn struct {
	accessCopyConn
	peer net.Conn
	err  error
}

func (c *handshakeConn) ConnHandshakeSuccess(peer net.Conn) error { c.peer = peer; return c.err }

func TestAccessDialBeforeOptimizedCopy(t *testing.T) {
	for _, tc := range []struct {
		name, kind, ip, want string
		override             bool
	}{
		{"CDN second address", "direct", "192.0.2.6", "192.0.2.6", false},
		{"IPv6", "direct", "2001:db8::1", "2001:db8::1", false},
		{"proxy with direct tag", "socks", "192.0.2.6", "", false},
		{"override", "direct", "192.0.2.6", "", true},
		{"loopback", "direct", "127.0.0.1", "", false},
		{"unspecified", "direct", "::", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ct := accessTracker()
			m := accessMetadata()
			m.DestinationAddresses = []netip.Addr{netip.MustParseAddr("192.0.2.5"), netip.MustParseAddr("192.0.2.6")}
			if tc.kind != "direct" {
				m.DestinationAddresses = m.DestinationAddresses[:1]
			}
			if tc.override {
				m.RouteOriginalDestination = m.Destination
				m.Destination.Fqdn = "override.example"
			}
			base := &handshakeConn{}
			base.reader = bytes.NewReader([]byte("payload"))
			conn := ct.RoutedConnection(context.Background(), base, m, nil, accessOutbound{kind: tc.kind})
			defer conn.Close()
			remote := &accessPeer{addr: &net.TCPAddr{IP: net.ParseIP(tc.ip), Port: 443}}
			if err := N.ReportConnHandshakeSuccess(conn, remote); err != nil || base.peer != remote {
				t.Fatalf("handshake not forwarded: %v", err)
			}
			if n, err := bufio.Copy(io.Discard, conn); n != 7 || err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("copy %d %v", n, err)
			}
			s := ct.access.Drain()
			if len(s.Entries) != 1 || s.Entries[0].IP != tc.want || s.Entries[0].Domain != "video.example" || s.Entries[0].DomainSource != "request" || s.Entries[0].Upload != 7 {
				t.Fatalf("dial target %+v", s)
			}
		})
	}
}

func TestAccessHandshakeErrorPropagated(t *testing.T) {
	ct := accessTracker()
	base := &handshakeConn{err: errors.New("write handshake")}
	conn := ct.RoutedConnection(context.Background(), base, accessMetadata(), nil, accessOutbound{kind: "direct"})
	defer conn.Close()
	if err := N.ReportConnHandshakeSuccess(conn, accessPeer{}); err != base.err {
		t.Fatalf("handshake error = %v", err)
	}
	if len(ct.access.Drain().Entries) != 0 {
		t.Fatal("handshake without traffic created a row")
	}
}

type handshakePacketConn struct {
	accessPacketConn
	peer net.PacketConn
}

func (c *handshakePacketConn) PacketConnHandshakeSuccess(peer net.PacketConn) error {
	c.peer = peer
	return nil
}

func TestAccessUDPConnectedAndQUICCopy(t *testing.T) {
	for _, connected := range []bool{true, false} {
		ct := accessTracker()
		lim := rate.NewLimiter(0, 100)
		ct.SetSpeedLimitFunc(func(string) *rate.Limiter { return lim })
		m := accessMetadata()
		m.UDPConnect = connected
		ip := netip.MustParseAddr("192.0.2.9")
		if connected {
			m.DestinationAddresses = []netip.Addr{netip.MustParseAddr("192.0.2.8"), ip}
		} else {
			m.Destination = Maddr.Socksaddr{Addr: ip, Port: 443}
			m.Protocol, m.Domain = "quic", "quic.example"
		}
		base := &handshakePacketConn{}
		base.dests = []Maddr.Socksaddr{m.Destination, {}}
		base.packets = [][]byte{[]byte("first"), []byte("two")}
		conn := ct.RoutedPacketConnection(context.Background(), base, m, nil, accessOutbound{kind: "direct"})
		if connected {
			peer := bufio.NewUnbindPacketConn(accessPeer{addr: &net.UDPAddr{IP: ip.AsSlice(), Port: 443}})
			if err := N.ReportPacketConnHandshakeSuccess(conn, peer); err != nil || base.peer != peer {
				t.Fatalf("UDP handshake %v", err)
			}
		}
		if n, err := bufio.CopyPacket(&accessPacketConn{}, conn); n != 8 || !errors.Is(err, io.EOF) {
			t.Fatalf("upload %d %v", n, err)
		}
		down := &accessPacketConn{dests: []Maddr.Socksaddr{{Addr: ip, Port: 443}}, packets: [][]byte{[]byte("down")}}
		if n, err := bufio.CopyPacket(conn, down); n != 4 || !errors.Is(err, io.EOF) {
			t.Fatalf("download %d %v", n, err)
		}
		conn.Close()
		rows := ct.access.Drain().Entries
		if len(rows) != 1 {
			t.Fatalf("split packet targets %+v", rows)
		}
		e := rows[0]
		if e.IP != ip.String() || e.Network != "udp" || e.Port != 443 || e.Upload != 8 || e.Download != 4 || e.Connections != 1 {
			t.Fatalf("packet target %+v", e)
		}
		if connected && (e.Domain != "video.example" || e.DomainSource != "request") || !connected && (e.Domain != "quic.example" || e.DomainSource != "sniff") {
			t.Fatalf("packet source %+v", e)
		}
		if raw, _, _ := ct.GetUserTraffic(); raw[123] != [2]int64{8, 4} || lim.Tokens() != 88 {
			t.Fatalf("billing %+v, remaining tokens %v", raw, lim.Tokens())
		}
	}
}

func TestAccessDialRejectsForwarderPort(t *testing.T) {
	ct := accessTracker()
	m := accessMetadata()
	out := accessOutbound{kind: "direct"}
	ip := net.ParseIP("10.0.0.2")
	tcp := ct.RoutedConnection(t.Context(), &testConn{}, m, nil, out)
	defer tcp.Close()
	if err := N.ReportConnHandshakeSuccess(tcp, accessPeer{addr: &net.TCPAddr{IP: ip, Port: 1080}}); err != nil {
		t.Fatal(err)
	}
	if _, err := tcp.Write([]byte("tcp")); err != nil {
		t.Fatal(err)
	}
	m.UDPConnect = true
	udp := ct.RoutedPacketConnection(t.Context(), &accessPacketConn{}, m, nil, out)
	defer udp.Close()
	peer := bufio.NewUnbindPacketConn(accessPeer{addr: &net.UDPAddr{IP: ip, Port: 1080}})
	if err := N.ReportPacketConnHandshakeSuccess(udp, peer); err != nil {
		t.Fatal(err)
	}
	if err := udp.WritePacket(buf.As([]byte("udp")), m.Destination); err != nil {
		t.Fatal(err)
	}
	rows := ct.access.Drain().Entries
	if len(rows) != 2 {
		t.Fatalf("expected TCP and UDP rows: %+v", rows)
	}
	for _, row := range rows {
		if row.IP != "" || row.Domain != "video.example" || row.Port != 443 {
			t.Fatalf("forwarder attributed to request: %+v", row)
		}
	}
}

func TestAccessEnableOnExistingConnections(t *testing.T) {
	s := New(config.KernelConfig{})
	s.ConfigureAccess(access.Config{})
	ct := s.connTracker
	ct.SetUserMap(map[string]int{"uuid-1": 123})
	m := accessMetadata()
	tcp := ct.RoutedConnection(t.Context(), &testConn{}, m, nil, accessOutbound{kind: "direct"})
	defer tcp.Close()
	if err := N.ReportConnHandshakeSuccess(tcp, accessPeer{addr: &net.TCPAddr{IP: net.ParseIP("192.0.2.9"), Port: 443}}); err != nil {
		t.Fatal(err)
	}
	dest := Maddr.ParseSocksaddr("192.0.2.8:53")
	base := &accessPacketConn{dests: []Maddr.Socksaddr{dest, dest}, packets: [][]byte{[]byte("off"), []byte("on")}}
	udp := ct.RoutedPacketConnection(t.Context(), base, m, nil, nil)
	defer udp.Close()
	// Copy loops unwrap once. Keep the same views and callbacks across toggles.
	_, counts := N.UnwrapCountWriter(tcp, nil)
	reader, read := N.UnwrapCountPacketReader(udp, nil)
	writer, write := N.UnwrapCountPacketWriter(udp, nil)
	if len(counts) != 1 || len(read) != 0 || len(write) != 0 || reader == base || writer == base {
		t.Fatal("copy loop would bypass live tracking")
	}
	for _, enabled := range []bool{false, true} {
		s.ConfigureAccess(access.Config{Enabled: enabled})
		counts[0](7)
		b := buf.NewPacket()
		addr, err := reader.ReadPacket(b)
		if err != nil {
			b.Release()
			t.Fatal(err)
		}
		if err := writer.WritePacket(b, addr); err != nil {
			t.Fatal(err)
		}
		if !enabled && len(s.DrainAccess().Entries) != 0 {
			t.Fatal("disabled bytes collected")
		}
	}
	rows := s.DrainAccess().Entries
	if len(rows) != 2 {
		t.Fatalf("missing live connections: %+v", rows)
	}
	for _, e := range rows {
		if e.Connections != 1 || e.Network == "tcp" && (e.IP != "192.0.2.9" || e.Download != 7 || e.Domain != "video.example") ||
			e.Network == "udp" && (e.IP != "192.0.2.8" || e.Port != 53 || e.Upload != 2 || e.Download != 2) {
			t.Fatalf("live connection: %+v", e)
		}
	}
	if raw, _, _ := ct.GetUserTraffic(); raw[123] != [2]int64{5, 19} {
		t.Fatalf("billing across toggle: %+v", raw)
	}
}

func TestAccessUDPFailedWrite(t *testing.T) {
	ct := accessTracker()
	base := &accessPacketConn{writeError: io.ErrClosedPipe}
	conn := ct.RoutedPacketConnection(context.Background(), base, accessMetadata(), nil, nil)
	defer conn.Close()
	writer, _ := N.UnwrapCountPacketWriter(conn, nil)
	if err := writer.WritePacket(buf.As([]byte("drop")), accessMetadata().Destination); err != io.ErrClosedPipe {
		t.Fatalf("write: %v", err)
	}
	if raw, _, _ := ct.GetUserTraffic(); len(raw) != 0 || len(ct.access.Drain().Entries) != 0 {
		t.Fatalf("failed packet billed %+v", raw)
	}
}
