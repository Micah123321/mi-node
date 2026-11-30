package xray

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	gonet "net"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/model"
	appPolicy "github.com/xtls/xray-core/app/policy"
	"github.com/xtls/xray-core/common"
	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/protocol"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/common/uuid"
	"github.com/xtls/xray-core/core"
	xproxy "github.com/xtls/xray-core/proxy"
	"github.com/xtls/xray-core/proxy/hysteria"
	hysteriaAccount "github.com/xtls/xray-core/proxy/hysteria/account"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/pipe"
)

func revocationKernel(t *testing.T) (*Xray, *model.NodeSpec, []model.UserSpec, *gonet.TCPListener) {
	t.Helper()
	target, err := gonet.ListenTCP("tcp4", &gonet.TCPAddr{IP: gonet.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { target.Close() })
	disabled := false
	x := New(config.KernelConfig{Type: "xray", ConfigDir: t.TempDir(), LogLevel: "error", Egress: config.EgressConfig{EnableDefaultRules: &disabled}, CustomRoute: []map[string]any{{"type": "field", "ip": []string{"127.0.0.1/32"}, "outboundTag": "direct"}}})
	nc := trafficTestNode(t)
	nc.ListenIP = "127.0.0.1"
	users := []model.UserSpec{{ID: 1, UUID: "11111111-1111-4111-8111-111111111111"}, {ID: 2, UUID: "22222222-2222-4222-8222-222222222222"}}
	if err := x.Start(nc, users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.Stop)
	return x, nc, users, target
}

func revocationVLESS(t *testing.T, nc *model.NodeSpec, u model.UserSpec, target *gonet.TCPListener) (gonet.Conn, gonet.Conn) {
	t.Helper()
	client, err := gonet.DialTimeout("tcp4", gonet.JoinHostPort("127.0.0.1", fmt.Sprint(nc.ServerPort)), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	client.SetDeadline(time.Now().Add(3 * time.Second))
	id, err := uuid.ParseString(u.UUID)
	if err != nil {
		t.Fatal(err)
	}
	header := append([]byte{0}, id.Bytes()...)
	header = append(header, 0, 1, 0, 0, 1, 127, 0, 0, 1)
	binary.BigEndian.PutUint16(header[19:21], uint16(target.Addr().(*gonet.TCPAddr).Port))
	if _, err := client.Write(append(header, []byte("warm")...)); err != nil {
		t.Fatal(err)
	}
	target.SetDeadline(time.Now().Add(3 * time.Second))
	peer, err := target.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	peer.SetDeadline(time.Now().Add(3 * time.Second))
	b := make([]byte, 4)
	if _, err := io.ReadFull(peer, b); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Write(b); err != nil {
		t.Fatal(err)
	}
	response := make([]byte, 6)
	if _, err := io.ReadFull(client, response); err != nil {
		t.Fatal(err)
	}
	if string(response[2:]) != "warm" {
		t.Fatalf("response %v", response)
	}
	return client, peer
}

func revocationMustClose(t *testing.T, conn gonet.Conn) {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("revoked stream remained open")
	} else if e, ok := err.(gonet.Error); ok && e.Timeout() {
		t.Fatal("revocation did not disconnect stream")
	}
}

func TestRevocationXrayNativeTCP(t *testing.T) {
	for _, change := range []string{"delete", "snapshot", "replace"} {
		t.Run(change, func(t *testing.T) {
			x, nc, users, target := revocationKernel(t)
			client, peer := revocationVLESS(t, nc, users[0], target)
			other, otherPeer := revocationVLESS(t, nc, users[1], target)
			// Leave the last bytes unsampled until after revocation.
			client.Write([]byte("last"))
			if _, err := io.ReadFull(peer, make([]byte, 4)); err != nil {
				t.Fatal(err)
			}
			var err error
			next := append([]model.UserSpec(nil), users[1:]...)
			switch change {
			case "delete":
				_, err = x.RemoveUsers(users[:1])
			case "snapshot":
				_, _, err = x.UpdateUsers(next)
			case "replace":
				next = append(next, model.UserSpec{ID: 1, UUID: "33333333-3333-4333-8333-333333333333"})
				_, _, err = x.UpdateUsers(next)
			}
			if err != nil {
				t.Fatal(err)
			}
			revocationMustClose(t, client)
			revocationMustClose(t, peer)
			other.Write([]byte("kept"))
			b := make([]byte, 4)
			if _, err := io.ReadFull(otherPeer, b); err != nil {
				t.Fatal(err)
			}
			if string(b) != "kept" {
				t.Fatal("other user payload changed")
			}
			// A real fresh VLESS request with the old credential must fail before payload.
			denied, err := gonet.DialTimeout("tcp4", gonet.JoinHostPort("127.0.0.1", fmt.Sprint(nc.ServerPort)), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer denied.Close()
			id, _ := uuid.ParseString(users[0].UUID)
			header := append([]byte{0}, id.Bytes()...)
			header = append(header, 0, 1, 0, 80, 1, 127, 0, 0, 1)
			denied.Write(append(header, []byte("denied")...))
			revocationMustClose(t, denied)
			deadline := time.Now().Add(time.Second)
			for {
				traffic, _, _, err := x.GetUserTraffic(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				if traffic[1] == [2]int64{8, 4} && traffic[2][0] == 8 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("tail/isolation %v", traffic)
				}
				time.Sleep(time.Millisecond)
			}
			if change == "replace" {
				revocationVLESS(t, nc, next[1], target)
			}
		})
	}
}

func revocationDispatchContext(x *Xray, id int) context.Context {
	ctx := session.ContextWithInbound(context.Background(), &session.Inbound{Source: xnet.TCPDestination(xnet.LocalHostIP, 12345), User: &protocol.MemoryUser{Email: userEmail(id)}})
	return session.SetForcedOutboundTagToContext(context.WithValue(ctx, core.XrayKey(1), x.instance), "direct")
}

func TestRevocationXrayRealUDP(t *testing.T) {
	x, _, users, _ := revocationKernel(t)
	dest := udpAccessEcho(t)
	ctx := revocationDispatchContext(x, 1)
	link, err := x.limitDispatcher.Dispatch(ctx, dest)
	if err != nil {
		t.Fatal(err)
	}
	defer common.Interrupt(link.Reader)
	defer common.Interrupt(link.Writer)
	b := buf.FromBytes([]byte("udp-tail"))
	b.UDP = &dest
	if err := link.Writer.WriteMultiBuffer(buf.MultiBuffer{b}); err != nil {
		t.Fatal(err)
	}
	mb, err := link.Reader.(*pipe.Reader).ReadMultiBufferTimeout(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	buf.ReleaseMulti(mb)
	if _, err := x.RemoveUsers(users[:1]); err != nil {
		t.Fatal(err)
	}
	if mb, err := link.Reader.(*pipe.Reader).ReadMultiBufferTimeout(time.Second); err == nil || errors.Is(err, buf.ErrReadTimeout) {
		buf.ReleaseMulti(mb)
		t.Fatal("UDP reader remained open")
	}
	if _, err := x.limitDispatcher.Dispatch(ctx, dest); err == nil {
		t.Fatal("revoked UDP admitted")
	}
	got, _, _, err := x.GetUserTraffic(context.Background())
	if err != nil || got[1] != [2]int64{8, 8} {
		t.Fatalf("UDP tail=%v err=%v", got, err)
	}
	other, err := x.limitDispatcher.Dispatch(revocationDispatchContext(x, 2), dest)
	if err != nil {
		t.Fatal("other UDP rejected", err)
	}
	common.Interrupt(other.Reader)
	common.Interrupt(other.Writer)
}

type revocationFailManager struct {
	xproxy.UserManager
	removeFail bool
	addFail    bool
}

func (m *revocationFailManager) RemoveUser(ctx context.Context, email string) error {
	if m.removeFail {
		return errors.New("remove fixture failure")
	}
	return m.UserManager.RemoveUser(ctx, email)
}
func (m *revocationFailManager) AddUser(ctx context.Context, u *protocol.MemoryUser) error {
	if m.addFail {
		return errors.New("add fixture failure")
	}
	return m.UserManager.AddUser(ctx, u)
}

func TestRevocationXrayUserManagerFailureAndRecovery(t *testing.T) {
	for _, operation := range []string{"remove", "add"} {
		t.Run(operation, func(t *testing.T) {
			x, nc, users, target := revocationKernel(t)
			client, _ := revocationVLESS(t, nc, users[0], target)
			x.mu.Lock()
			um, err := x.getUserManager()
			x.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			next := append([]model.UserSpec(nil), users...)
			next[0].UUID = "33333333-3333-4333-8333-333333333333"
			x.limitDispatcher.RevokeUsers(users[:1])
			manager := &revocationFailManager{UserManager: um, removeFail: operation == "remove", addFail: operation == "add"}
			_, _, err = x.updateManagedUsers(manager, "vless", nc, next, next[:1], users[:1])
			if err == nil {
				t.Fatal("failure swallowed")
			}
			revocationMustClose(t, client)
			if _, err := x.limitDispatcher.Dispatch(revocationDispatchContext(x, 1), xnet.TCPDestination(xnet.LocalHostIP, 80)); err == nil {
				t.Fatal("failed revoke reopened admission")
			}
			if operation == "remove" && len(x.users) != 2 {
				t.Fatal("failed removal committed kept users")
			}
			if operation == "add" && len(x.users) != 1 {
				t.Fatal("successful removal missing from recovery state")
			}
			if _, _, err := x.UpdateUsers(users); err != nil {
				t.Fatal("recovery", err)
			}
			revocationVLESS(t, nc, users[0], target)
		})
	}
}

func TestRevocationXrayPendingAdmission(t *testing.T) {
	d := newTestDispatcher()
	users := []model.UserSpec{{ID: 1, UUID: "one"}, {ID: 2, UUID: "two"}}
	configureDispatcherLimits(d, users)
	ctx := session.ContextWithInbound(context.Background(), &session.Inbound{Source: xnet.TCPDestination(xnet.LocalHostIP, 1), User: &protocol.MemoryUser{Email: userEmail(1)}})
	_, lease, err := d.identifyAndCheck(ctx, xnet.TCPDestination(xnet.LocalHostIP, 80))
	if err != nil {
		t.Fatal(err)
	}
	configureDispatcherLimits(d, users[1:])
	configureDispatcherLimits(d, users)
	reader, writer := pipe.New()
	link := &transport.Link{Reader: reader, Writer: writer}
	if d.trackLink(link, lease) {
		t.Fatal("old lease crossed remove/re-add generation")
	}
	assertDispatcherEmpty(t, d)
}

func TestRevocationXrayAuthenticatedOldCredentialCannotUseNewGeneration(t *testing.T) {
	for _, nc := range []model.NodeSpec{
		{Protocol: "vless"},
		{Protocol: "vmess"},
		{Protocol: "trojan"},
		{Protocol: "shadowsocks", Cipher: "aes-128-gcm"},
		{Protocol: "shadowsocks", Cipher: "2022-blake3-aes-128-gcm"},
		{Protocol: "hysteria", Version: 2},
	} {
		for _, disabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%s/device-gate-disabled=%v", nc.Protocol, nc.Cipher, disabled), func(t *testing.T) {
				d := newTestDispatcher()
				d.disableDeviceGate = disabled
				old := model.UserSpec{ID: 1, UUID: "11111111-1111-4111-8111-111111111111"}
				authenticated, err := toMemoryUser(nc.Protocol, &nc, old)
				if err != nil {
					t.Fatal(err)
				}
				next := old
				next.UUID = "22222222-2222-4222-8222-222222222222"
				configureDispatcherLimits(d, []model.UserSpec{next})
				ctx := session.ContextWithInbound(context.Background(), &session.Inbound{Source: xnet.TCPDestination(xnet.LocalHostIP, 1), User: authenticated})
				if _, _, err := d.identifyAndCheck(ctx, xnet.TCPDestination(xnet.LocalHostIP, 80)); err == nil {
					t.Fatal("old authentication crossed UUID rotation")
				}
				current, err := toMemoryUser(nc.Protocol, &nc, next)
				if err != nil {
					t.Fatal(err)
				}
				ctx = session.ContextWithInbound(context.Background(), &session.Inbound{Source: xnet.TCPDestination(xnet.LocalHostIP, 1), User: current})
				_, lease, err := d.identifyAndCheck(ctx, xnet.TCPDestination(xnet.LocalHostIP, 80))
				if err != nil {
					t.Fatal("current authentication rejected", err)
				}
				d.delConn(lease)
				assertDispatcherEmpty(t, d)
			})
		}
	}
}

func TestRevocationXrayHysteriaProtocolMapping(t *testing.T) {
	user := model.UserSpec{ID: 1, UUID: "hysteria-auth"}
	for _, version := range []int{-1, 0, 1, 3} {
		if _, err := toMemoryUser("hysteria", &model.NodeSpec{Version: version}, user); err == nil {
			t.Fatalf("unsupported Hysteria version %d accepted", version)
		}
	}
	if _, err := toMemoryUser("hysteria", nil, user); err == nil {
		t.Fatal("missing Hysteria version accepted")
	}
	for _, proto := range []string{"hysteria2", "hy2", "unknown"} {
		if _, err := toMemoryUser(proto, &model.NodeSpec{Version: 2}, user); err == nil {
			t.Fatalf("unsupported protocol %q accepted", proto)
		}
	}
}

func TestRevocationXrayHysteriaUserManagerRotation(t *testing.T) {
	ctx := context.Background()
	inst := new(core.Instance)
	pm, err := appPolicy.New(ctx, &appPolicy.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := inst.AddFeature(pm); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { inst.Close() })
	manager, err := hysteria.NewServer(context.WithValue(ctx, core.XrayKey(1), inst), &hysteria.ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	nc := &model.NodeSpec{Protocol: "hysteria", Version: 2}
	users := []model.UserSpec{{ID: 1, UUID: "old-auth"}, {ID: 2, UUID: "kept-auth"}}
	for _, user := range users {
		account, err := toMemoryUser("hysteria", nc, user)
		if err != nil {
			t.Fatal(err)
		}
		if err := manager.AddUser(ctx, account); err != nil {
			t.Fatal(err)
		}
	}
	validator := manager.HysteriaInboundValidator()
	oldAuthentication := validator.Get(users[0].UUID)
	keptAuthentication := validator.Get(users[1].UUID)
	if oldAuthentication == nil || keptAuthentication == nil {
		t.Fatal("initial Hysteria authentication missing")
	}
	x := New(config.KernelConfig{Type: "xray"})
	x.instance, x.nodeConfig, x.users = inst, nc, users
	x.limitDispatcher = newTestDispatcher()
	configureDispatcherLimits(x.limitDispatcher, users)
	next := append([]model.UserSpec(nil), users...)
	next[0].UUID = "new-auth"
	x.limitDispatcher.RevokeUsers(users[:1])
	added, removed, err := x.updateManagedUsers(manager, "hysteria", nc, next, next[:1], users[:1])
	if err != nil || added != 1 || removed != 1 {
		t.Fatalf("managed credential rotation: added=%d removed=%d err=%v", added, removed, err)
	}
	current := validator.Get(next[0].UUID)
	if validator.Get(users[0].UUID) != nil || current == nil || manager.GetUsersCount(ctx) != 2 || validator.Get(users[1].UUID) != keptAuthentication {
		t.Fatal("Hysteria auth store rotation changed the wrong identities")
	}
	if account, ok := current.Account.(*hysteriaAccount.MemoryAccount); !ok || account.Auth != next[0].UUID || current.Email != userEmail(next[0].ID) {
		t.Fatalf("unexpected Hysteria account: %+v", current)
	}
	for _, authenticated := range []*protocol.MemoryUser{oldAuthentication, current, keptAuthentication} {
		ctx := session.ContextWithInbound(ctx, &session.Inbound{Source: xnet.TCPDestination(xnet.LocalHostIP, 1), User: authenticated})
		_, lease, err := x.limitDispatcher.identifyAndCheck(ctx, xnet.TCPDestination(xnet.LocalHostIP, 80))
		if authenticated == oldAuthentication {
			if err == nil {
				t.Fatal("cached old Hysteria authentication crossed UUID rotation")
			}
		} else if err != nil {
			t.Fatal("current Hysteria authentication rejected", err)
		} else {
			x.limitDispatcher.delConn(lease)
		}
	}
	assertDispatcherEmpty(t, x.limitDispatcher)
}
