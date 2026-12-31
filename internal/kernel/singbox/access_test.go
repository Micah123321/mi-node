package singbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	singM "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/time/rate"
)

func accessTotals(s access.Snapshot) (u, d int64) {
	for _, e := range s.Entries {
		u += e.Upload
		d += e.Download
	}
	return
}
func accessMetadata() adapter.InboundContext {
	m := testInboundContext("uuid-1", "198.51.100.99")
	m.Destination = singM.Socksaddr{Fqdn: "Video.Example.", Port: 443}
	return m
}
func accessTracker() *ConnTracker {
	ct := NewConnTracker(0)
	ct.SetUserMap(map[string]int{"uuid-1": 123})
	ct.access.Configure(access.Config{Enabled: true})
	return ct
}

type accessCopyConn struct {
	testConn
	reader io.Reader
}

func (c *accessCopyConn) Read(b []byte) (int, error) { return c.reader.Read(b) }

type accessPacketConn struct {
	net.Conn
	dests      []singM.Socksaddr
	packets    [][]byte
	writeError error
}

func (c *accessPacketConn) ReadPacket(b *buf.Buffer) (singM.Socksaddr, error) {
	if len(c.packets) == 0 {
		return singM.Socksaddr{}, io.EOF
	}
	b.Write(c.packets[0])
	dest := c.dests[0]
	c.packets = c.packets[1:]
	c.dests = c.dests[1:]
	return dest, nil
}
func (c *accessPacketConn) WritePacket(b *buf.Buffer, _ singM.Socksaddr) error {
	b.Release()
	return c.writeError
}
func (c *accessPacketConn) Close() error { return nil }

func TestAccessTCPDirectAndRealOptimizedCopyCountOnce(t *testing.T) {
	ct := accessTracker()
	base := &accessCopyConn{reader: bytes.NewReader([]byte("hello"))}
	conn := ct.RoutedConnection(context.Background(), base, accessMetadata(), nil, nil)
	if _, err := conn.Read(make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	conn.Write([]byte("bye"))
	base.reader = bytes.NewReader([]byte("optimized-up"))
	n, err := bufio.Copy(io.Discard, conn)
	if n != 12 || err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("upload copy %d %v", n, err)
	}
	n, err = bufio.Copy(conn, bytes.NewReader([]byte("optimized-down")))
	if n != 14 || err != nil && !errors.Is(err, io.EOF) {
		t.Fatalf("download copy %d %v", n, err)
	}
	s := ct.access.Drain()
	if u, d := accessTotals(s); u != 17 || d != 17 {
		t.Fatalf("access bytes %d/%d", u, d)
	}
	if len(s.Entries) != 1 || s.Entries[0].Domain != "video.example" || s.Entries[0].UserID != 123 || s.Entries[0].Connections != 1 || s.Entries[0].IP != "" {
		t.Fatalf("metadata %+v", s)
	}
	if raw, _, _ := ct.GetUserTraffic(); raw[123] != [2]int64{17, 17} {
		t.Fatalf("billing changed %+v", raw)
	}
	conn.Close()
	if u, d := accessTotals(ct.access.Drain()); u != 0 || d != 0 {
		t.Fatal("close duplicated tail")
	}
}

func TestAccessUDPPerPacketAndUnwrap(t *testing.T) {
	ct := accessTracker()
	domain := singM.Socksaddr{Fqdn: "dns.example", Port: 53}
	ip := singM.Socksaddr{Addr: netip.MustParseAddr("192.0.2.8"), Port: 443}
	base := &accessPacketConn{dests: []singM.Socksaddr{domain, ip}, packets: [][]byte{[]byte("abc"), []byte("12345")}}
	conn := ct.RoutedPacketConnection(context.Background(), base, accessMetadata(), nil, nil)
	for i := 0; i < 2; i++ {
		b := buf.NewPacket()
		if _, err := conn.ReadPacket(b); err != nil {
			t.Fatal(err)
		}
		b.Release()
	}
	b := buf.As([]byte("down"))
	if err := conn.WritePacket(b, ip); err != nil {
		t.Fatal(err)
	}
	s := ct.access.Drain()
	if len(s.Entries) != 2 {
		t.Fatalf("packet destinations %+v", s)
	}
	for _, e := range s.Entries {
		switch {
		case e.Domain == "dns.example":
			if e.Upload != 3 || e.Download != 0 || e.DomainSource != "request" {
				t.Fatalf("domain %+v", e)
			}
		case e.IP == "192.0.2.8":
			if e.Upload != 5 || e.Download != 4 || e.DomainSource != "ip" {
				t.Fatalf("IP %+v", e)
			}
		default:
			t.Fatalf("unexpected destination %+v", e)
		}
	}
	reader, read := N.UnwrapCountPacketReader(conn, nil)
	writer, write := N.UnwrapCountPacketWriter(conn, nil)
	if len(read) != 0 || len(write) != 0 || reader == base || writer == base {
		t.Fatal("packet copy bypasses tracking or counts packets twice")
	}
	if raw, _, _ := ct.GetUserTraffic(); raw[123] != [2]int64{8, 4} {
		t.Fatalf("packet billing %+v", raw)
	}
	conn.Close()
}

func TestAccessUDPActualOptimizedCopy(t *testing.T) {
	ct := accessTracker()
	addr := singM.Socksaddr{Fqdn: "udp.example", Port: 53}
	source := &accessPacketConn{dests: []singM.Socksaddr{addr}, packets: [][]byte{[]byte("packet")}}
	trackedSource := ct.RoutedPacketConnection(context.Background(), source, accessMetadata(), nil, nil)
	sink := &accessPacketConn{}
	trackedSink := ct.RoutedPacketConnection(context.Background(), sink, accessMetadata(), nil, nil)
	n, err := bufio.CopyPacket(trackedSink, trackedSource)
	if n != 6 || !errors.Is(err, io.EOF) {
		t.Fatalf("packet copy %d %v", n, err)
	}
	s := ct.access.Drain()
	if u, d := accessTotals(s); u != 6 || d != 6 {
		t.Fatalf("optimized packet count %d/%d", u, d)
	}
	if len(s.Entries) != 1 || s.Entries[0].DomainSource != "request" || s.Entries[0].Domain != addr.Fqdn || s.Entries[0].Port != 53 {
		t.Fatalf("optimized packet lost destination %+v", s)
	}
	if raw, _, _ := ct.GetUserTraffic(); raw[123] != [2]int64{6, 6} {
		t.Fatalf("packet billing %+v", raw)
	}
	trackedSource.Close()
	trackedSink.Close()
}

type accessWaitSource struct{ accessPacketConn }

func (s *accessWaitSource) CreateReadWaiter() (N.PacketReadWaiter, bool) {
	return &accessPacketWaiter{source: s}, true
}

type accessPacketWaiter struct {
	source      *accessWaitSource
	initialized bool
}

func (w *accessPacketWaiter) InitializeReadWaiter(N.ReadWaitOptions) bool {
	w.initialized = true
	return false
}

func (w *accessPacketWaiter) WaitReadPacket() (*buf.Buffer, singM.Socksaddr, error) {
	if !w.initialized {
		return nil, singM.Socksaddr{}, errors.New("native waiter not initialized")
	}
	s := w.source
	if len(s.packets) == 0 {
		return nil, singM.Socksaddr{}, io.EOF
	}
	b, dest := buf.As(s.packets[0]), s.dests[0]
	s.packets, s.dests = s.packets[1:], s.dests[1:]
	return b, dest, nil
}

type accessPacketSink struct {
	payload []byte
	dest    singM.Socksaddr
}

func (s *accessPacketSink) WritePacket(b *buf.Buffer, dest singM.Socksaddr) error {
	s.payload, s.dest = bytes.Clone(b.Bytes()), dest
	b.Release()
	return nil
}

func TestAccessUDPNativeWaiterLargePacket(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 2048) // 32 KiB
	dest := singM.ParseSocksaddr("192.0.2.42:443")
	for _, enabled := range []bool{false, true} {
		ct := accessTracker()
		ct.access.Configure(access.Config{Enabled: enabled})
		lim := rate.NewLimiter(0, 65536)
		ct.SetSpeedLimitFunc(func(string) *rate.Limiter { return lim })
		source := &accessWaitSource{accessPacketConn{dests: []singM.Socksaddr{dest}, packets: [][]byte{payload}}}
		conn := ct.RoutedPacketConnection(t.Context(), source, accessMetadata(), nil, nil)
		sink := &accessPacketSink{}
		n, err := bufio.CopyPacket(sink, conn)
		conn.Close()
		if !errors.Is(err, io.EOF) || n != int64(len(payload)) || sink.dest != dest || !bytes.Equal(sink.payload, payload) {
			t.Fatalf("enabled=%v copied %d bytes to %v, err=%v", enabled, n, sink.dest, err)
		}
		if raw, _, _ := ct.GetUserTraffic(); raw[123] != [2]int64{n, 0} || lim.Tokens() != float64(65536-n) {
			t.Fatalf("enabled=%v billing=%v tokens=%v", enabled, raw, lim.Tokens())
		}
		rows := ct.access.Drain().Entries
		if enabled && (len(rows) != 1 || rows[0].IP != dest.Addr.String() || rows[0].Upload != n) || !enabled && len(rows) != 0 {
			t.Fatalf("enabled=%v access=%+v", enabled, rows)
		}
	}
}

func TestAccessUDPCopyBillingAndRateLimit(t *testing.T) {
	domain := singM.Socksaddr{Fqdn: "dns.example", Port: 53}
	ip := singM.Socksaddr{Addr: netip.MustParseAddr("192.0.2.8"), Port: 443}
	for _, enabled := range []bool{false, true} {
		ct := accessTracker()
		ct.access.Configure(access.Config{Enabled: enabled})
		lim := rate.NewLimiter(0, 100)
		ct.SetSpeedLimitFunc(func(string) *rate.Limiter { return lim })
		up := &accessPacketConn{dests: []singM.Socksaddr{domain, ip}, packets: [][]byte{[]byte("abc"), []byte("12345")}}
		down := &accessPacketConn{dests: []singM.Socksaddr{ip, domain}, packets: [][]byte{[]byte("down"), []byte("ok")}}
		conn := ct.RoutedPacketConnection(context.Background(), up, accessMetadata(), nil, nil)
		if n, err := bufio.CopyPacket(&accessPacketConn{}, conn); n != 8 || !errors.Is(err, io.EOF) || lim.Tokens() != 92 {
			t.Fatalf("enabled=%v upload=%d err=%v tokens=%v", enabled, n, err, lim.Tokens())
		}
		if n, err := bufio.CopyPacket(conn, down); n != 6 || !errors.Is(err, io.EOF) || lim.Tokens() != 86 {
			t.Fatalf("enabled=%v download=%d err=%v tokens=%v", enabled, n, err, lim.Tokens())
		}
		conn.Close()
		if raw, _, _ := ct.GetUserTraffic(); raw[123] != [2]int64{8, 6} {
			t.Fatalf("enabled=%v billing=%v", enabled, raw)
		}
		rows := ct.access.Drain().Entries
		if !enabled {
			if len(rows) != 0 {
				t.Fatalf("disabled access collected packets %+v", rows)
			}
			continue
		}
		if len(rows) != 2 {
			t.Fatalf("packet destinations %+v", rows)
		}
		for _, e := range rows {
			switch {
			case e.Domain == domain.Fqdn && e.Port == 53 && e.Upload == 3 && e.Download == 2:
			case e.IP == ip.Addr.String() && e.Port == 443 && e.Upload == 5 && e.Download == 4:
			default:
				t.Fatalf("incorrect packet destination or bytes %+v", e)
			}
		}
	}
}

func TestAccessUDPOversizedPacketRateLimit(t *testing.T) {
	const size = 4096
	for _, path := range []string{"read", "write", "counter"} {
		t.Run(path, func(t *testing.T) {
			ct := accessTracker()
			lim := rate.NewLimiter(0, 8)
			ct.SetSpeedLimitFunc(func(string) *rate.Limiter { return lim })
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			dest := accessMetadata().Destination
			base := &accessPacketConn{dests: []singM.Socksaddr{dest}, packets: [][]byte{make([]byte, size)}}
			conn := ct.RoutedPacketConnection(ctx, base, accessMetadata(), nil, nil).(*trackedPacketConn)
			defer conn.Close()
			want := [2]int64{size, 0}
			switch path {
			case "read":
				b := buf.NewPacket()
				defer b.Release()
				if _, err := conn.ReadPacket(b); err != nil || b.Len() != size {
					t.Fatalf("oversized read len=%d err=%v", b.Len(), err)
				}
			case "write":
				want = [2]int64{0, size}
				if err := conn.WritePacket(buf.As(make([]byte, size)), dest); err != nil {
					t.Fatal(err)
				}
			case "counter":
				conn.makeCountFunc(true)(size)
			}
			// With the zero-rate bucket now empty, even a valid-sized
			// reservation can yield InfDuration. Never arm that timer.
			if err := conn.waitPacket(size); err != nil || ctx.Err() != nil {
				t.Fatalf("exhausted limiter blocked: %v (context: %v)", err, ctx.Err())
			}
			if raw, _, _ := ct.GetUserTraffic(); ctx.Err() != nil || raw[123] != want || lim.Tokens() != 0 {
				t.Fatalf("oversized packet err=%v billing=%v tokens=%v", ctx.Err(), raw, lim.Tokens())
			}
		})
	}
}

func TestAccessResolutionUsesOnlyOneAddressForOriginalHost(t *testing.T) {
	m := accessMetadata()
	m.OriginDestination = singM.Socksaddr{Addr: netip.IPv6Unspecified(), Port: 30525}
	m.DestinationAddresses = []netip.Addr{netip.MustParseAddr("192.0.2.5")}
	got := accessTarget(m, "tcp").Normalize()
	if got.Domain != "video.example" || got.IP != "192.0.2.5" || got.Port != 443 {
		t.Fatalf("resolution/listener mixed up: %+v", got)
	}
	m.DestinationAddresses = append(m.DestinationAddresses, netip.MustParseAddr("192.0.2.6"))
	if got := accessTarget(m, "tcp").Normalize(); got.IP != "" {
		t.Fatalf("ambiguous DNS candidate: %+v", got)
	}
	m.RouteOriginalDestination = singM.Socksaddr{Fqdn: "original.example", Port: 443}
	m.DestinationAddresses = m.DestinationAddresses[:1]
	if got := accessTarget(m, "tcp").Normalize(); got.Domain != "original.example" || got.IP != "" {
		t.Fatalf("override IP attributed to request: %+v", got)
	}
}

func TestAccessTargetUsesOnlyProvenSniffMetadata(t *testing.T) {
	m := accessMetadata()
	m.Destination = singM.Socksaddr{Addr: netip.MustParseAddr("192.0.2.1"), Port: 443}
	m.Domain = "reverse.example"
	if target := accessTarget(m, "tcp"); target.Domain != "" || target.IP != "192.0.2.1" {
		t.Fatalf("reverse mapping used %+v", target)
	}
	m.Protocol = "tls"
	m.Domain = "sni.example"
	target := accessTarget(m, "tcp").Normalize()
	if target.Domain != "sni.example" || target.DomainSource != "sniff" || target.IP != "192.0.2.1" {
		t.Fatalf("SNI %+v", target)
	}
	m.SniffError = errors.New("failed sniff")
	if target := accessTarget(m, "tcp"); target.Domain != "" {
		t.Fatalf("failed sniff %+v", target)
	}
}

func TestAccessSharedThroughRealSingBoxRestartReloadAndDisable(t *testing.T) {
	s := New(config.KernelConfig{Type: "sing-box", ConfigDir: t.TempDir()})
	s.ConfigureAccess(access.Config{Enabled: true})
	users := []model.UserSpec{{ID: 123, UUID: "11111111-1111-1111-1111-111111111111"}}
	nc := trafficTestNode(t)
	if err := s.Start(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	m := accessMetadata()
	m.User = users[0].UUID
	conn := s.connTracker.RoutedConnection(context.Background(), &testConn{}, m, nil, nil)
	conn.Write([]byte("first"))
	if _, d := accessTotals(s.DrainAccess()); d != 5 {
		t.Fatal("live connection not sliced")
	}
	old := s.connTracker.access
	if err := s.Reload(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(trafficTestNode(t), users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	if s.connTracker.access != old {
		t.Fatal("collector replaced")
	}
	conn.Write([]byte("tail"))
	conn.Close()
	s.recycleWG.Wait()
	s.ConfigureAccess(access.Config{})
	if _, d := accessTotals(s.DrainAccess()); d != 4 {
		t.Fatal("disabled tail lost")
	}
	conn.Write([]byte("disabled"))
	if len(s.DrainAccess().Entries) != 0 {
		t.Fatal("disabled collector active")
	}
}

type accessConcurrentConn struct{ net.Conn }

func (*accessConcurrentConn) Write(b []byte) (int, error) { return len(b), nil }
func (*accessConcurrentConn) Close() error                { return nil }
func TestAccessTargetIgnoresQUICListenerAndPreservesOriginalRequest(t *testing.T) {
	for _, port := range []uint16{0, 30443} {
		m := accessMetadata()
		m.OriginDestination = singM.Socksaddr{Addr: netip.MustParseAddr("127.0.0.1"), Port: port}
		if got := accessTarget(m, "tcp"); got.Domain != "Video.Example." || got.Port != 443 {
			t.Fatalf("listener replaced request: %+v", got)
		}
		m.RouteOriginalDestination = m.Destination
		m.Destination = singM.Socksaddr{Addr: netip.MustParseAddr("192.0.2.5"), Port: 8443}
		if got := accessTarget(m, "tcp"); got.Domain != "Video.Example." || got.Port != 443 {
			t.Fatalf("route override replaced original request: %+v", got)
		}
	}
	m := accessMetadata()
	m.FakeIP = true
	m.OriginDestination = singM.Socksaddr{Addr: netip.MustParseAddr("198.18.0.1"), Port: 443}
	if got := accessTarget(m, "tcp"); got.IP != "198.18.0.1" || got.Port != 443 || got.Domain != "" {
		t.Fatalf("fake-IP original destination was lost: %+v", got)
	}
}

func TestAccessConcurrentDrainAndClose(t *testing.T) {
	ct := accessTracker()
	conn := ct.RoutedConnection(context.Background(), &accessConcurrentConn{}, accessMetadata(), nil, nil)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			conn.Write([]byte("abc"))
		}
	}()
	go func() { defer wg.Done(); conn.Close() }()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	var total int64
	for {
		select {
		case <-done:
			_, d := accessTotals(ct.access.Drain())
			total += d
			if total != 3000 {
				t.Fatalf("concurrent drain %d", total)
			}
			return
		default:
			_, d := accessTotals(ct.access.Drain())
			total += d
			runtime.Gosched()
		}
	}
}
