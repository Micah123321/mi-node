package xray

import (
	"context"
	"net/netip"
	"reflect"

	"github.com/micah123321/mi-node/internal/access"
	"github.com/xtls/xray-core/app/proxyman"
	proxymanout "github.com/xtls/xray-core/app/proxyman/outbound"
	"github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/session"
	"github.com/xtls/xray-core/features/outbound"
	"github.com/xtls/xray-core/proxy/freedom"
	"github.com/xtls/xray-core/transport"
	"github.com/xtls/xray-core/transport/internet"
	"github.com/xtls/xray-core/transport/internet/stat"
)

// Use the same factory registry as LimitDispatcher. Check the actual Freedom
// configuration once at construction, since even a tag named "direct" may be
// a proxy. Leave the system dialer, retries and connection wrappers intact.
func init() {
	kind := reflect.TypeOf((*freedom.Config)(nil))
	original := typeCreatorRegistry[kind]
	typeCreatorRegistry[kind] = func(ctx context.Context, cfg any) (any, error) {
		value, err := original(ctx, cfg)
		h, ok := value.(*freedom.Handler)
		if err != nil || !ok || !directFreedom(session.FullHandlerFromContext(ctx), cfg.(*freedom.Config)) {
			return value, err
		}
		return &accessFreedom{h}, nil
	}
}

func directFreedom(handler outbound.Handler, cfg *freedom.Config) bool {
	// PROXY headers can fail and trigger a retry after a successful Dial.
	if handler == nil || cfg.DestinationOverride != nil || cfg.ProxyProtocol != 0 {
		return false
	}
	settings := handler.SenderSettings()
	if settings == nil {
		return false
	}
	value, err := settings.GetInstance()
	sender, ok := value.(*proxyman.SenderConfig)
	if err != nil || !ok || sender.ProxySettings.HasTag() || sender.MultiplexSettings.GetEnabled() {
		return false
	}
	stream := sender.StreamSettings
	socket := stream.GetSocketSettings()
	return stream.GetEffectiveProtocol() == "tcp" && stream.GetAddress() == nil && stream.GetPort() == 0 &&
		socket.GetDialerProxy() == "" && socket.GetAddressPortStrategy() == internet.AddressPortStrategy_None
}

type accessFreedom struct{ *freedom.Handler }

// Bind only the selected first hop, before native sender DNS may change Target
// to an IP. A nested Freedom hop must never report an upstream proxy's address.
func directDialContext(ctx context.Context, handler outbound.Handler, flow *access.Flow) context.Context {
	h, ok := handler.(*proxymanout.Handler)
	if !ok {
		return ctx
	}
	direct, ok := h.GetOutbound().(*accessFreedom)
	obs := session.OutboundsFromContext(ctx)
	if !ok || len(obs) != 1 || obs[0].Target != obs[0].OriginalTarget {
		return ctx
	}
	return context.WithValue(ctx, direct, &accessDialer{Dialer: h, flow: flow, request: obs[0].OriginalTarget})
}

func (h *accessFreedom) Process(ctx context.Context, link *transport.Link, dialer internet.Dialer) error {
	if d, ok := ctx.Value(h).(*accessDialer); ok && d.Dialer == dialer && len(session.OutboundsFromContext(ctx)) == 1 {
		dialer = d
	}
	return h.Handler.Process(ctx, link, dialer)
}

type accessDialer struct {
	internet.Dialer
	flow    *access.Flow
	request net.Destination
}

func (d *accessDialer) Dial(ctx context.Context, dest net.Destination) (stat.Connection, error) {
	conn, err := d.Dialer.Dial(ctx, dest)
	// Dial has already selected the winner of any parallel address attempts.
	// A failed dial may still return a stats wrapper containing a nil socket.
	if err == nil && conn != nil && dest.Network == d.request.Network && dest.Port == d.request.Port && dest.Address != nil {
		if ip := directPeerIP(conn.RemoteAddr(), dest); ip.IsValid() && (dest.Address.Family().IsIP() || dest.Address == d.request.Address) {
			d.flow.SetResolvedIP(ip.String())
		}
	}
	return conn, err
}

func directPeerIP(remote net.Addr, dest net.Destination) netip.Addr {
	var peer netip.AddrPort
	switch addr := remote.(type) {
	case *net.TCPAddr:
		if addr == nil || dest.Network != net.Network_TCP || addr.Port != int(dest.Port) || addr.Zone != "" {
			return netip.Addr{}
		}
		peer = addr.AddrPort()
	case *net.UDPAddr:
		if addr == nil || dest.Network != net.Network_UDP || addr.Port != int(dest.Port) || addr.Zone != "" {
			return netip.Addr{}
		}
		peer = addr.AddrPort()
	default:
		return netip.Addr{}
	}
	ip := peer.Addr().Unmap()
	if dest.Port == 0 || !ip.IsGlobalUnicast() || (dest.Address.Family().IsIP() && !dest.Address.IP().Equal(ip.AsSlice())) {
		return netip.Addr{}
	}
	return ip
}
