package singbox

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/cert"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/kernel"
	quic "github.com/sagernet/quic-go"
	"github.com/sagernet/sing-box/adapter"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/bufio"
	singJSON "github.com/sagernet/sing/common/json"
	singM "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"
)

func TestAccessSniffInboundStartup(t *testing.T) {
	cm := cert.NewManager(config.CertConfig{CertMode: "self", CertDir: t.TempDir(), Domain: "node.example.invalid"})
	if err := cm.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cm.Stop)
	for _, protocol := range []string{"anytls", "shadowsocks", "hysteria2", "vless", "vmess", "trojan"} {
		t.Run(protocol, func(t *testing.T) {
			node := dualTransportTestNode(t)
			node.Protocol, node.ServerName, node.Cipher = protocol, "node.example.invalid", "aes-128-gcm"
			if protocol == "trojan" || protocol == "anytls" || protocol == "hysteria2" {
				node.TLS = 1
			}
			users := childTestUsers(t)[:1]
			s := New(config.KernelConfig{ConfigDir: t.TempDir(), LogLevel: "error"})
			before := buildConfig(s.cfg, node, users, cm.TLSCert())["route"].(M)["rules"].([]M)
			node.AccessLog = &access.Config{Enabled: true}
			cfg := buildConfig(s.cfg, node, users, cm.TLSCert())
			in := cfg["inbounds"].([]M)[0]
			if in["type"] != protocol || in["sniff"] != nil || in["sniff_override_destination"] != nil {
				t.Fatal("unexpected inbound sniff options")
			}
			rules := cfg["route"].(M)["rules"].([]M)
			if !reflect.DeepEqual(rules, before) {
				t.Fatalf("access changed native routing rules: %+v", rules)
			}
			if protocol == "hysteria2" && !C.WithQUIC {
				t.Skip("Hysteria2 startup requires -tags with_quic")
			}
			s.ConfigureAccess(*node.AccessLog)
			if err := s.Start(node, users, cm.TLSCert()); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			if len(s.inbounds) != 1 || s.inbounds[0].Type != protocol {
				t.Fatal("wrong native listener")
			}
		})
	}
}

type accessSelectedRule struct{ adapter.Rule }

type sniffProbeConn struct {
	testConn
	deadlines int
}

func (c *sniffProbeConn) SetReadDeadline(time.Time) error {
	c.deadlines++
	return nil
}

func TestAccessDisableSkipsFirstRead(t *testing.T) {
	s := New(config.KernelConfig{})
	s.ConfigureAccess(access.Config{Enabled: true})
	s.connTracker.SetUserMap(map[string]int{"uuid-1": 123})
	m := accessMetadata()
	m.Destination = singM.ParseSocksaddr("192.0.2.1:80")
	payload := []byte("GET / HTTP/1.1\r\nHost: video.example\r\n\r\n")
	for _, rule := range []adapter.Rule{nil, accessSelectedRule{}} {
		for _, enabled := range []bool{false, true} {
			s.ConfigureAccess(access.Config{Enabled: enabled})
			base := &sniffProbeConn{testConn: testConn{reads: [][]byte{payload}}}
			conn := s.connTracker.RoutedConnection(t.Context(), base, m, rule, accessOutbound{kind: "direct"})
			if !enabled && (base.deadlines != 0 || len(base.reads) != 1) {
				t.Fatalf("disabled access touched first read: deadlines=%d remaining=%d", base.deadlines, len(base.reads))
			}
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(conn, got); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("first payload changed: %q, %v", got, err)
			}
			conn.Close()
			rows := s.DrainAccess().Entries
			if enabled {
				if len(rows) != 1 || rows[0].Domain != "video.example" || rows[0].IP != "192.0.2.1" || rows[0].Upload != int64(len(payload)) {
					t.Fatalf("hot-enabled HTTP sniff: %+v", rows)
				}
			} else if len(rows) != 0 {
				t.Fatalf("disabled access recorded traffic: %+v", rows)
			}
		}
	}
}

func captureQUICInitials(t *testing.T, curve tls.CurveID, count int) [][]byte {
	t.Helper()
	listener, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	_ = listener.SetReadDeadline(deadline)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = quic.DialAddr(ctx, listener.LocalAddr().String(), &tls.Config{ServerName: "video.example", NextProtos: []string{"h3"}, CurvePreferences: []tls.CurveID{curve}}, &quic.Config{InitialPacketSize: 1200})
	}()
	defer func() { cancel(); <-done }()
	packets := make([][]byte, count)
	for i := range packets {
		packet := make([]byte, 2048)
		n, _, err := listener.ReadFromUDP(packet)
		if err != nil {
			t.Fatal(err)
		}
		packets[i] = packet[:n]
	}
	return packets
}

func TestAccessQUICInitialOnExplicitRoute(t *testing.T) {
	packet := captureQUICInitials(t, tls.X25519, 1)[0]
	n := len(packet)
	m := accessMetadata()
	m.Destination = singM.ParseSocksaddr("192.0.2.1:443")
	for _, rule := range []adapter.Rule{nil, accessSelectedRule{}} {
		ct := accessTracker()
		ct.access.Configure(access.Config{})
		base := &accessPacketConn{dests: []singM.Socksaddr{m.Destination, m.Destination}, packets: [][]byte{packet[:n], packet[:n]}}
		conn := ct.RoutedPacketConnection(t.Context(), base, m, rule, accessOutbound{kind: "direct"})
		defer conn.Close()
		for _, enabled := range []bool{false, true} {
			ct.access.Configure(access.Config{Enabled: enabled})
			b := buf.NewPacket()
			defer b.Release()
			if dest, err := conn.ReadPacket(b); err != nil || dest != m.Destination || !bytes.Equal(b.Bytes(), packet[:n]) {
				t.Fatalf("QUIC Initial changed: %v %v", dest, err)
			}
			rows := ct.access.Drain().Entries
			if !enabled {
				if len(rows) != 0 || conn.(*trackedPacketConn).sniffDest.Load() == nil {
					t.Fatal("disabled access consumed the QUIC sniff attempt")
				}
				continue
			}
			if len(rows) != 1 || rows[0].Domain != "video.example" || rows[0].DomainSource != "sniff" || rows[0].IP != "192.0.2.1" || rows[0].Upload != int64(n) {
				t.Fatalf("QUIC Initial: %+v", rows)
			}
		}
	}
}

func TestAccessQUICFragmentedInitial(t *testing.T) {
	packets := captureQUICInitials(t, tls.X25519MLKEM768, 2)
	m := accessMetadata()
	m.Destination = singM.ParseSocksaddr("192.0.2.1:443")
	ct := accessTracker()
	source := &accessWaitSource{accessPacketConn{dests: []singM.Socksaddr{m.Destination, m.Destination}, packets: packets}}
	conn := ct.RoutedPacketConnection(t.Context(), source, m, nil, accessOutbound{kind: "direct"}).(*trackedPacketConn)
	defer conn.Close()
	want := int64(len(packets[0]) + len(packets[1]))
	if n, err := bufio.CopyPacket(&accessPacketConn{}, conn); n != want || err != io.EOF {
		t.Fatalf("copy fragmented Initial: n=%d err=%v", n, err)
	}
	snapshot := ct.access.Drain()
	if u, d := accessTotals(snapshot); u != want || d != 0 || conn.sniffDest.Load() != nil {
		t.Fatalf("unexpected totals or retained fragments: %+v", snapshot)
	}
	for _, row := range snapshot.Entries {
		if row.Domain == "video.example" && row.DomainSource == "sniff" && row.IP == m.Destination.Addr.String() && row.Upload == int64(len(packets[1])) {
			return
		}
	}
	t.Fatalf("missing reassembled SNI: %+v", snapshot)
}

func TestAccessQUICFragmentLimit(t *testing.T) {
	packet := captureQUICInitials(t, tls.X25519MLKEM768, 1)[0]
	m := accessMetadata()
	m.Destination = singM.ParseSocksaddr("192.0.2.1:443")
	ct := accessTracker()
	base := &accessPacketConn{}
	conn := ct.RoutedPacketConnection(t.Context(), base, m, nil, accessOutbound{kind: "direct"}).(*trackedPacketConn)
	defer conn.Close()
	for i := 1; i <= maxQUICSniffPackets; i++ {
		conn.sniffAccessPacket(packet, m.Destination)
		if (conn.sniffDest.Load() != nil) != (i < maxQUICSniffPackets) {
			t.Fatalf("unexpected sniff state after %d incomplete packets", i)
		}
	}
}

func TestAccessQUICMalformedInitial(t *testing.T) {
	packet := captureQUICInitials(t, tls.X25519, 1)[0]
	m := accessMetadata()
	m.Destination = singM.ParseSocksaddr("192.0.2.1:443")
	for _, data := range [][]byte{{0xc0}, packet[:10], packet[:len(packet)-1], packet} {
		ct := accessTracker()
		base := &accessPacketConn{dests: []singM.Socksaddr{m.Destination}, packets: [][]byte{data}}
		conn := ct.RoutedPacketConnection(t.Context(), base, m, nil, accessOutbound{kind: "direct"}).(*trackedPacketConn)
		defer conn.Close()
		if len(data) == len(packet) {
			// An invalid opaque context forces a real panic in the parser's
			// fragment type assertion, even when truncated inputs return errors.
			conn.sniffDest.Load().fragments = struct{}{}
		}
		b := buf.NewPacket()
		defer b.Release()
		if dest, err := conn.ReadPacket(b); err != nil || dest != m.Destination || !bytes.Equal(b.Bytes(), data) {
			t.Fatalf("sniff failure altered %d-byte datagram: %v", len(data), err)
		}
		rows := ct.access.Drain().Entries
		if len(rows) != 1 || rows[0].Domain != "" || rows[0].Upload != int64(len(data)) || conn.sniffDest.Load() != nil {
			t.Fatalf("failed sniff retained state or lost bytes: %+v", rows)
		}
	}
}

func TestAccessNativeSniffPreservesDestination(t *testing.T) {
	s := New(config.KernelConfig{ConfigDir: t.TempDir(), LogLevel: "error"})
	node := trafficTestNode(t)
	users := childTestUsers(t)[:1]
	s.ConfigureAccess(access.Config{Enabled: true})
	if err := s.Start(node, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	router := service.FromContext[adapter.Router](s.ctx)
	// A sniffed Host must never send an IP request to the block outbound.
	data, err := json.Marshal([]M{{"domain": "sniff.example.invalid", "outbound": "block"}})
	if err != nil {
		t.Fatal(err)
	}
	opts, err := singJSON.UnmarshalExtendedContext[[]option.Rule](s.ctx, data)
	if err != nil {
		t.Fatal(err)
	}
	if err := router.UpdateRules(opts, nil); err != nil {
		t.Fatal(err)
	}
	for _, proto := range []string{"http", "tls", "explicit-route"} {
		t.Run(proto, func(t *testing.T) {
			if proto == "explicit-route" {
				explicit, err := singJSON.UnmarshalExtendedContext[[]option.Rule](s.ctx, []byte(`[{"ip_cidr":"127.0.0.0/8","outbound":"direct"}]`))
				if err != nil {
					t.Fatal(err)
				}
				if err := router.UpdateRules(explicit, nil); err != nil {
					t.Fatal(err)
				}
			}
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok")) }))
			if proto == "tls" {
				server.StartTLS()
			} else {
				server.Start()
			}
			defer server.Close()
			m := testInboundContext(users[0].UUID, "198.51.100.10")
			m.Destination = singM.SocksaddrFromNet(server.Listener.Addr())
			client, in := net.Pipe()
			defer client.Close()
			_ = client.SetDeadline(time.Now().Add(5 * time.Second))
			done := make(chan error, 1)
			go router.RouteConnectionEx(s.ctx, in, m, func(err error) { done <- err })
			if proto == "tls" {
				client = tls.Client(client, &tls.Config{ServerName: "sniff.example.invalid", InsecureSkipVerify: true})
			}
			if _, err := io.WriteString(client, "GET / HTTP/1.1\r\nHost: sniff.example.invalid\r\nConnection: close\r\n\r\n"); err != nil {
				t.Fatal(err)
			}
			if b, err := io.ReadAll(client); err != nil || len(b) < 2 || string(b[len(b)-2:]) != "ok" {
				t.Fatalf("original IP server not reached: %q %v", b, err)
			}
			client.Close()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("copy did not finish")
			}
			rows := s.DrainAccess().Entries
			if len(rows) != 1 || rows[0].IP != m.Destination.Addr.String() || rows[0].Port != int(m.Destination.Port) || rows[0].Domain != "sniff.example.invalid" || rows[0].DomainSource != "sniff" || rows[0].Download == 0 || rows[0].Upload == 0 {
				t.Fatalf("native sniff %+v", rows)
			}
		})
	}
}
