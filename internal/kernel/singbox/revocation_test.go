package singbox

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/sagernet/sing/common/buf"
	sbufio "github.com/sagernet/sing/common/bufio"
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
