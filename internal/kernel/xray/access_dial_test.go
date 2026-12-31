package xray

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/kernel"
	"github.com/micah123321/mi-node/internal/model"
	"github.com/xtls/xray-core/common/buf"
	xnet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// Stop after the native UDP dial, before sending a packet to the example IP.
type stopAfterDial struct{}

func (stopAfterDial) ReadMultiBuffer() (buf.MultiBuffer, error) { return nil, io.ErrUnexpectedEOF }

func TestAccessNativeFreedomDialAndProxyExclusions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dns.json")
	if err := os.WriteFile(path, []byte(`{"dns":{"hosts":{"multi.example":["192.0.2.1","192.0.2.2"]}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	x := New(config.KernelConfig{Type: "xray", ConfigDir: dir, CustomConfig: path, CustomOutbound: []M{
		{"protocol": "socks", "tag": "direct", "settings": M{"servers": []M{{"address": "192.0.2.8", "port": 1080}}}},
		{"protocol": "freedom", "tag": "plain", "settings": M{"domainStrategy": "ForceIPv4"}},
		{"protocol": "freedom", "tag": "chain", "proxySettings": M{"tag": "direct"}},
		{"protocol": "freedom", "tag": "via", "streamSettings": M{"sockopt": M{"dialerProxy": "direct"}}},
		{"protocol": "freedom", "tag": "redirect", "settings": M{"redirect": "192.0.2.3:443"}},
		{"protocol": "freedom", "tag": "mux", "mux": M{"enabled": true}},
	}})
	x.ConfigureAccess(access.Config{Enabled: true})
	users := []model.UserSpec{{ID: 123, UUID: "11111111-1111-1111-1111-111111111111"}}
	if err := x.Start(trafficTestNode(t), users, kernel.TLSCert{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(x.Stop)
	manager := x.instance.GetFeature(outbound.ManagerType()).(outbound.Manager)
	dest := xnet.UDPDestination(xnet.DomainAddress("multi.example"), 443)
	ob := &session.Outbound{OriginalTarget: dest, Target: dest}
	ctx, cancel := context.WithTimeout(context.WithValue(accessSession(), core.XrayKey(1), x.instance), 3*time.Second)
	defer cancel()
	ctx = session.ContextWithOutbounds(ctx, []*session.Outbound{ob})
	ctx, flow := x.limitDispatcher.accessContext(ctx, dest, userEmail(123))
	for _, tag := range []string{"direct", "chain", "via", "redirect", "mux", "block"} {
		h := manager.GetHandler(tag)
		if h == nil || directDialContext(ctx, h, flow) != ctx {
			t.Fatalf("unsafe outbound %q eligible for direct IP attribution or missing", tag)
		}
	}
	plain := manager.GetHandler("plain")
	chain := session.ContextWithOutbounds(ctx, []*session.Outbound{{}, ob})
	if directDialContext(chain, plain, flow) != chain {
		t.Fatal("nested Freedom hop eligible for IP attribution")
	}
	ob.Target.Address = xnet.DomainAddress("other.example")
	if directDialContext(ctx, plain, flow) != ctx {
		t.Fatal("rewritten destination eligible for IP attribution")
	}
	ob.Target = dest
	accessHandler(plain).Dispatch(ctx, &transport.Link{Reader: stopAfterDial{}, Writer: buf.Discard})
	if ob.Conn == nil {
		t.Fatal("native UDP dial missing")
	}
	peer := ob.Conn.RemoteAddr().(*net.UDPAddr).IP.String()
	if peer != "192.0.2.1" && peer != "192.0.2.2" {
		t.Fatalf("unexpected native peer %s", peer)
	}
	flow.AddTo(destinationTarget(dest), 3, 0)
	flow.AddTo(access.Target{Network: "udp", Port: 443, IP: peer}, 0, 5)
	flow.AddTo(access.Target{Network: "udp", Port: 443, IP: "192.0.2.99"}, 0, 7)
	s := x.DrainAccess()
	if len(s.Entries) != 2 || s.Entries[0].IP != "192.0.2.99" || s.Entries[0].Domain != "" || s.Entries[0].Download != 7 {
		t.Fatalf("different UDP peer conflated with default: %+v", s)
	}
	e := s.Entries[1]
	if e.Domain != "multi.example" || e.DomainSource != "request" || e.IP != peer || e.Upload != 3 || e.Download != 5 || e.Connections != 1 {
		t.Fatalf("actual UDP peer %s missing from %+v", peer, s)
	}
}

type accessTestConn struct {
	net.Conn
	peer net.Addr
}

func (c *accessTestConn) RemoteAddr() net.Addr { return c.peer }

type accessTestDialer struct {
	internet.Dialer
	conn stat.Connection
	err  error
}

func (d *accessTestDialer) Dial(context.Context, xnet.Destination) (stat.Connection, error) {
	return d.conn, d.err
}

func TestAccessUDPDialRejectsForwarderPort(t *testing.T) {
	request := xnet.UDPDestination(xnet.DomainAddress("video.example"), 443)
	c := access.NewCollector(access.Config{Enabled: true})
	flow := c.NewFlow(123, destinationTarget(request))
	peer := &net.UDPAddr{IP: net.ParseIP("10.0.0.2"), Port: 1080}
	native := &accessTestDialer{conn: &accessTestConn{peer: peer}}
	d := &accessDialer{Dialer: native, flow: flow, request: request}
	if conn, err := d.Dial(t.Context(), request); err != nil || conn != native.conn {
		t.Fatalf("UDP dial changed: %v", err)
	}
	flow.Add(3, 5)
	if rows := c.Drain().Entries; len(rows) != 1 || rows[0].IP != "" || rows[0].Port != 443 || rows[0].Domain != "video.example" {
		t.Fatalf("UDP forwarder attributed to request: %+v", rows)
	}
}

func TestAccessDialOnlyReportsSuccessfulMatchingPeer(t *testing.T) {
	request := xnet.TCPDestination(xnet.DomainAddress("multi.example"), 443)
	peer := &net.TCPAddr{IP: net.ParseIP("192.0.2.8"), Port: 443}
	for _, tc := range []struct {
		name string
		dest xnet.Address
		peer net.Addr
		want string
	}{
		{"system winner", request.Address, peer, "192.0.2.8"},
		{"native resolver winner", xnet.ParseAddress("192.0.2.8"), peer, "192.0.2.8"},
		{"IPv6", request.Address, &net.TCPAddr{IP: net.ParseIP("2001:db8::8"), Port: 443}, "2001:db8::8"},
		{"different domain", xnet.DomainAddress("other.example"), peer, ""},
		{"different IP", xnet.ParseAddress("192.0.2.9"), peer, ""},
		{"different port", request.Address, &net.TCPAddr{IP: peer.IP, Port: 1080}, ""},
		{"wrong network", request.Address, &net.UDPAddr{IP: peer.IP, Port: 443}, ""},
		{"loopback", request.Address, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 443}, ""},
		{"unspecified", request.Address, &net.TCPAddr{IP: net.IPv6zero, Port: 443}, ""},
		{"multicast", request.Address, &net.TCPAddr{IP: net.ParseIP("ff02::1"), Port: 443}, ""},
		{"zone", request.Address, &net.TCPAddr{IP: net.ParseIP("2001:db8::8"), Port: 443, Zone: "eth0"}, ""},
		{"missing", request.Address, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := access.NewCollector(access.Config{Enabled: true})
			flow := c.NewFlow(123, destinationTarget(request))
			native := &accessTestDialer{conn: &stat.CounterConnection{}, err: io.ErrUnexpectedEOF}
			d := &accessDialer{Dialer: native, flow: flow, request: request}
			if conn, err := d.Dial(t.Context(), xnet.TCPDestination(xnet.ParseAddress("192.0.2.1"), 443)); conn != native.conn || err != native.err {
				t.Fatal("failed dial result changed")
			}
			flow.Add(1, 0)
			if s := c.Drain(); len(s.Entries) != 1 || s.Entries[0].IP != "" {
				t.Fatalf("failed attempt attributed: %+v", s)
			}
			native.conn, native.err = &stat.CounterConnection{Connection: &accessTestConn{peer: tc.peer}}, nil
			if conn, err := d.Dial(t.Context(), xnet.TCPDestination(tc.dest, 443)); conn != native.conn || err != nil {
				t.Fatal("successful dial result changed")
			}
			flow.Add(3, 5)
			if s := c.Drain(); len(s.Entries) != 1 || s.Entries[0].IP != tc.want || s.Entries[0].Domain != "multi.example" || s.Entries[0].Connections != 0 {
				t.Fatalf("want peer %q, got %+v", tc.want, s)
			}
		})
	}
}
