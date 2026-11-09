package singbox

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/cert"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/include"
	singLog "github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/buf"
	sbufio "github.com/sagernet/sing/common/bufio"
	singJSON "github.com/sagernet/sing/common/json"
	singM "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/service"
	"golang.org/x/net/proxy"
)

func revocationTCPPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	client, err := net.DialTimeout("tcp", l.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	server, err := l.Accept()
	if err != nil {
		client.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close(); server.Close() })
	return server, client
}

func revocationExchange(t *testing.T, conn, peer net.Conn) {
	t.Helper()
	conn.SetDeadline(time.Now().Add(time.Second))
	peer.SetDeadline(time.Now().Add(time.Second))
	if _, err := peer.Write([]byte("tail")); err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 4)
	if _, err := io.ReadFull(conn, b); err != nil {
		t.Fatal(err)
	}
	if string(b) != "tail" {
		t.Fatalf("payload %q", b)
	}
}

func TestRevocationSingBoxRealTCPAndUDP(t *testing.T) {
	for _, change := range []string{"delete", "snapshot", "replace"} {
		t.Run(change, func(t *testing.T) {
			s := New(config.KernelConfig{Type: "singbox", ConfigDir: t.TempDir(), LogLevel: "error"})
			users := []model.UserSpec{{ID: 1, UUID: "11111111-1111-4111-8111-111111111111"}, {ID: 2, UUID: "22222222-2222-4222-8222-222222222222"}}
			if err := s.Start(trafficTestNode(t), users, kernel.TLSCert{}); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			ct := s.connTracker
			raw, peer := revocationTCPPair(t)
			conn := ct.RoutedConnection(context.Background(), raw, testInboundContext(users[0].UUID, "127.0.0.1"), nil, nil)
			otherRaw, otherPeer := revocationTCPPair(t)
			other := ct.RoutedConnection(context.Background(), otherRaw, testInboundContext(users[1].UUID, "127.0.0.1"), nil, nil)
			defer other.Close()
			revocationExchange(t, conn, peer)
			socket, err := net.ListenPacket("udp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer socket.Close()
			packet := ct.RoutedPacketConnection(context.Background(), sbufio.NewPacketConn(socket), testInboundContext(users[0].UUID, "127.0.0.1"), nil, nil)
			sender, err := net.Dial("udp", socket.LocalAddr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer sender.Close()
			sender.Write([]byte("udp-tail"))
			socket.SetReadDeadline(time.Now().Add(time.Second))
			b := buf.NewPacket()
			defer b.Release()
			if _, err := packet.ReadPacket(b); err != nil {
				t.Fatal(err)
			}
			next := append([]model.UserSpec(nil), users[1:]...)
			switch change {
			case "delete":
				_, err = s.RemoveUsers(users[:1])
			case "snapshot":
				_, _, err = s.UpdateUsers(next)
			case "replace":
				next = append(next, model.UserSpec{ID: 1, UUID: "33333333-3333-4333-8333-333333333333"})
				_, _, err = s.UpdateUsers(next)
			}
			if err != nil {
				t.Fatal(err)
			}
			peer.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := peer.Read(make([]byte, 1)); err == nil {
				t.Fatal("revoked TCP remained open")
			} else if e, ok := err.(net.Error); ok && e.Timeout() {
				t.Fatal("TCP was not disconnected")
			}
			if _, err := packet.ReadPacket(b); err == nil {
				t.Fatal("revoked UDP remained open")
			} else if e, ok := err.(net.Error); ok && e.Timeout() {
				t.Fatal("UDP socket was not closed")
			}
			deniedRaw, deniedPeer := revocationTCPPair(t)
			ct.RoutedConnection(context.Background(), deniedRaw, testInboundContext(users[0].UUID, "127.0.0.1"), nil, nil)
			deniedPeer.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := deniedPeer.Read(make([]byte, 1)); err == nil {
				t.Fatal("revoked credential admitted")
			} else if e, ok := err.(net.Error); ok && e.Timeout() {
				t.Fatal("new admission stayed open")
			}
			revocationExchange(t, other, otherPeer)
			traffic, _, _ := ct.GetUserTraffic()
			if traffic[1][0] != 12 || traffic[2][0] != 4 {
				t.Fatalf("tail/account isolation: %v", traffic)
			}
		})
	}
}

func TestRevocationSingBoxNativeAuthentication(t *testing.T) {
	disabled := false
	s := New(config.KernelConfig{Type: "singbox", ConfigDir: t.TempDir(), LogLevel: "error", Egress: config.EgressConfig{EnableDefaultRules: &disabled}, CustomRoute: []map[string]any{{"ip_cidr": []string{"127.0.0.1/32"}, "outbound": "direct"}}})
	nc := trafficTestNode(t)
	nc.Protocol = "socks"
	nc.ListenIP = "127.0.0.1"
	users := []model.UserSpec{{ID: 1, UUID: "native-one"}, {ID: 2, UUID: "native-two"}}
	if err := s.Start(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	target, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	dial := func(u model.UserSpec) (net.Conn, error) {
		d, err := proxy.SOCKS5("tcp", net.JoinHostPort("127.0.0.1", fmt.Sprint(nc.ServerPort)), &proxy.Auth{User: u.UUID, Password: u.UUID}, &net.Dialer{Timeout: time.Second})
		if err != nil {
			return nil, err
		}
		return d.Dial("tcp", target.Addr().String())
	}
	client, err := dial(users[0])
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	peer, err := target.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if _, err := s.RemoveUsers(users[:1]); err != nil {
		t.Fatal(err)
	}
	client.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := client.Read(make([]byte, 1)); err == nil {
		t.Fatal("native TCP stayed open")
	} else if e, ok := err.(net.Error); ok && e.Timeout() {
		t.Fatal("native TCP did not close")
	}
	if c, err := dial(users[0]); err == nil {
		c.Close()
		t.Fatal("deleted native auth accepted")
	}
	other, err := dial(users[1])
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
}

// Dial through the real protocol and exchange bytes: several protocols defer
// authentication until the first read/write, so DialContext alone proves nothing.
func revocationNativeDial(s *SingBox, user model.UserSpec, destination net.Addr) (net.Conn, func(), error) {
	protocol := s.nodeConfig.Protocol
	cfg := M{"type": protocol, "server": "127.0.0.1", "server_port": s.nodeConfig.ServerPort}
	switch protocol {
	case "socks", "http":
		cfg["username"], cfg["password"] = user.UUID, user.UUID
	case "vmess":
		cfg["uuid"], cfg["security"] = user.UUID, "auto"
	case "vless":
		cfg["uuid"] = user.UUID
	case "shadowsocks":
		cfg["method"], cfg["password"] = s.nodeConfig.Cipher, user.UUID
	case "trojan", "anytls":
		cfg["password"] = user.UUID
		cfg["tls"] = M{"enabled": true, "server_name": s.nodeConfig.ServerName, "certificate": []string{string(s.tls.CertPEM)}}
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		return nil, nil, err
	}
	opts, err := singJSON.UnmarshalExtendedContext[option.Outbound](s.ctx, data)
	if err != nil {
		return nil, nil, err
	}
	client, err := include.OutboundRegistry().CreateOutbound(s.ctx, service.FromContext[adapter.Router](s.ctx),
		singLog.NewNOPFactory().NewLogger("revocation-test"), "revocation-test", opts.Type, opts.Options)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	conn, err := client.DialContext(ctx, "tcp", singM.SocksaddrFromNet(destination))
	if err != nil {
		_ = common.Close(client)
		return nil, nil, err
	}
	closeClient := func() { _ = conn.Close(); _ = common.Close(client) }
	if err := revocationNativeEcho(conn); err != nil {
		closeClient()
		return nil, nil, err
	}
	return conn, closeClient, nil
}

func revocationNativeEcho(conn net.Conn) error {
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		return err
	}
	if _, err := conn.Write([]byte("ping")); err != nil {
		return err
	}
	var reply [4]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		return err
	}
	if string(reply[:]) != "ping" {
		return fmt.Errorf("unexpected echo %q", reply)
	}
	return nil
}

// Check rejection at the wire boundary. The upstream AnyTLS outbound races
// Stream.Write against session teardown when authentication fails.
func revocationAnyTLSRejected(s *SingBox, user model.UserSpec) error {
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(s.tls.CertPEM) {
		return fmt.Errorf("invalid test certificate")
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp",
		net.JoinHostPort("127.0.0.1", fmt.Sprint(s.nodeConfig.ServerPort)),
		&tls.Config{RootCAs: roots, ServerName: s.nodeConfig.ServerName})
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	digest := sha256.Sum256([]byte(user.UUID))
	request := append(digest[:], 0, 0) // password digest followed by zero padding length
	if _, err := conn.Write(request); err != nil {
		return err
	}
	var reply [1]byte
	if _, err := conn.Read(reply[:]); err == nil {
		return fmt.Errorf("revoked AnyTLS credential received a session response")
	} else if e, ok := err.(net.Error); ok && e.Timeout() {
		return fmt.Errorf("revoked AnyTLS credential remained connected: %w", err)
	}
	return nil
}

func TestRevocationSingBoxConcurrentNativeUsers(t *testing.T) {
	certManager := cert.NewManager(config.CertConfig{CertMode: "self", CertDir: t.TempDir(), Domain: "node.example.invalid"})
	if err := certManager.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer certManager.Stop()
	for _, protocol := range []string{"socks", "http", "vmess", "vless", "trojan", "shadowsocks", "anytls"} {
		t.Run(protocol, func(t *testing.T) {
			disabled := false
			s := New(config.KernelConfig{Type: "singbox", ConfigDir: t.TempDir(), LogLevel: "error",
				Egress:      config.EgressConfig{EnableDefaultRules: &disabled, PreferIPv4: &disabled},
				CustomRoute: []map[string]any{{"ip_cidr": []string{"127.0.0.1/32"}, "outbound": "direct"}}})
			node := trafficTestNode(t)
			if protocol == "shadowsocks" {
				// TCP port allocation alone does not exclude Windows UDP reservations.
				for attempt := 0; ; attempt++ {
					packet, err := net.ListenPacket("udp", fmt.Sprintf(":%d", node.ServerPort))
					if err == nil {
						_ = packet.Close()
						break
					}
					if attempt == 20 {
						t.Fatal(err)
					}
					node = trafficTestNode(t)
				}
			}
			node.Protocol, node.ServerName, node.Cipher = protocol, "node.example.invalid", "aes-128-gcm"
			if protocol == "trojan" || protocol == "anytls" {
				node.TLS = 1
			}
			users := []model.UserSpec{{ID: 1, UUID: "11111111-1111-4111-8111-111111111111"}, {ID: 2, UUID: "22222222-2222-4222-8222-222222222222"}}
			if err := s.Start(node, users, certManager.TLSCert()); err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			echo := mieruEchoServer(t)
			revoked, closeRevoked, err := revocationNativeDial(s, users[0], echo)
			if err != nil {
				t.Fatal(err)
			}
			defer closeRevoked()
			kept, closeKept, err := revocationNativeDial(s, users[1], echo)
			if err != nil {
				t.Fatal(err)
			}
			defer closeKept()
			var wg sync.WaitGroup
			start := make(chan struct{})
			for range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for range 8 {
						// A listener replacement may briefly reject a new TCP dial.
						if _, closeConn, err := revocationNativeDial(s, users[1], echo); err == nil {
							closeConn()
						}
					}
				}()
			}
			close(start)
			defer wg.Wait()
			for range 4 {
				if _, err := s.RemoveUsers(users[:1]); err != nil {
					t.Fatal(err)
				}
				if err := revocationNativeEcho(kept); err != nil {
					t.Fatalf("unrelated user's existing stream was interrupted: %v", err)
				}
				if _, err := s.AddUsers(users[:1]); err != nil {
					t.Fatal(err)
				}
			}
			wg.Wait()
			if _, _, err := s.UpdateUsers(users[1:]); err != nil {
				t.Fatal(err)
			}
			revoked.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := revoked.Read(make([]byte, 1)); err == nil {
				t.Fatal("revoked native stream remained open")
			} else if e, ok := err.(net.Error); ok && e.Timeout() {
				t.Fatal("revoked native stream was not disconnected")
			}
			if protocol == "anytls" {
				if err := revocationAnyTLSRejected(s, users[0]); err != nil {
					t.Fatal(err)
				}
			} else if _, closeConn, err := revocationNativeDial(s, users[0], echo); err == nil {
				closeConn()
				t.Fatal("revoked credential still authenticated")
			}
			if err := revocationNativeEcho(kept); err != nil {
				t.Fatalf("unrelated user lost its old authentication snapshot: %v", err)
			}
			_, closeConn, err := revocationNativeDial(s, users[1], echo)
			if err != nil {
				t.Fatalf("retained credential failed: %v", err)
			}
			closeConn()
		})
	}
}

func TestRevocationSingBoxAdmissionBarrier(t *testing.T) {
	ct := NewConnTracker(0)
	ct.SetUserMap(map[string]int{"one": 1, "two": 2})
	entered, release := make(chan struct{}), make(chan struct{})
	ct.SetDeviceLimitFunc(func(string) (int, bool) { close(entered); <-release; return 0, true })
	raw, peer := revocationTCPPair(t)
	admitted := make(chan net.Conn, 1)
	go func() {
		admitted <- ct.RoutedConnection(context.Background(), raw, testInboundContext("one", "127.0.0.1"), nil, nil)
	}()
	<-entered
	revoked := make(chan struct{})
	go func() { ct.SetUserMap(map[string]int{"two": 2}); close(revoked) }()
	select {
	case <-revoked:
		close(release)
		t.Fatal("revocation passed an unfinished admission")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case <-revoked:
	case <-time.After(time.Second):
		t.Fatal("admission/revocation deadlocked")
	}
	conn := <-admitted
	defer conn.Close()
	peer.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := peer.Read(make([]byte, 1)); err == nil {
		t.Fatal("racing admission remained open")
	} else if e, ok := err.(net.Error); ok && e.Timeout() {
		t.Fatal("racing admission escaped revoke")
	}
	if ct.ActiveCount() != 0 {
		t.Fatal("admission reference leaked")
	}
}
