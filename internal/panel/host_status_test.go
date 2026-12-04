package panel

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/monitor"
)

type hostStatusTransport func(*http.Request) (*http.Response, error)

func (f hostStatusTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func hostResponse(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func TestHostStatusNegotiation(t *testing.T) {
	for _, tc := range []struct {
		name, handshake string
		machine         int
		enabled         bool
	}{
		{"old", `{"settings":[],"websocket":{"enabled":false}}`, 0, false},
		{"disabled", `{"host_status":{"enabled":false}}`, 0, false},
		{"enabled", `{"host_status":{"enabled":true}}`, 0, true},
		{"machine remains legacy", `{"host_status":{"enabled":true}}`, 7, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := NewClient(config.PanelConfig{URL: "http://synthetic.invalid", Token: "synthetic", NodeID: 12, MachineID: tc.machine})
			calls := 0
			client.httpClient = &http.Client{Transport: hostStatusTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.URL.Path != "/api/v2/server/handshake" {
					t.Fatal("extra request")
				}
				return hostResponse(200, tc.handshake), nil
			})}
			if _, err := client.Handshake(); err != nil {
				t.Fatal(err)
			}
			if client.HostStatusEnabled() != tc.enabled {
				t.Fatal("capability mismatch")
			}
			if !tc.enabled {
				if _, err := client.ReportHostStatus(context.Background(), nil); !errors.Is(err, ErrHostStatusUnsupported) {
					t.Fatal(err)
				}
			}
			if calls != 1 {
				t.Fatalf("calls=%d", calls)
			}
			client.httpClient = &http.Client{Transport: hostStatusTransport(func(*http.Request) (*http.Response, error) { return hostResponse(200, `{"settings":[]}`), nil })}
			if _, err := client.Handshake(); err != nil {
				t.Fatal(err)
			}
			if client.HostStatusEnabled() {
				t.Fatal("stale capability retained")
			}
		})
	}
}

func TestHostStatusProtocolAndFailureIsolation(t *testing.T) {
	sample := &monitor.HostStatusSample{HostID: strings.Repeat("a", 64), CPU: 12.5, Mem: [2]uint64{100, 20}, Swap: [2]uint64{200, 30}, Disk: [2]uint64{300, 40}, Counters: &monitor.MachineTrafficCounters{SampledAt: 1800000000, BootID: "12345678-1234-4234-8234-123456789abc", Interfaces: []monitor.MachineInterfaceCounters{{Name: "eth0", RXBytes: 0, TXBytes: 9007199254740993}}}}
	for _, tc := range []struct {
		name string
		code int
		body string
		want error
	}{
		{"success", 200, `{"data":{"machine_id":42}}`, nil},
		{"unsupported", 404, "synthetic-secret", ErrHostStatusUnsupported},
		{"conflict", 409, "synthetic-secret", ErrHostStatusConflict},
		{"authentication", 403, "synthetic-secret", ErrHostStatusRejected},
		{"server error", 500, "synthetic-secret", ErrHostStatusTemporary},
		{"bad acknowledgement", 200, `{"data":true}`, errors.New("invalid acknowledgement")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := NewClient(config.PanelConfig{URL: "http://synthetic.invalid", Token: "synthetic-token", NodeID: 12})
			client.hostStatusEnabled.Store(true)
			hostCalls, billingCalls := 0, 0
			client.httpClient = &http.Client{Transport: hostStatusTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.RawQuery != "" {
					t.Fatal("credentials entered URL")
				}
				if r.URL.Path == "/api/v2/server/report" {
					billingCalls++
					return hostResponse(200, `{"data":true}`), nil
				}
				hostCalls++
				if r.URL.Path != "/api/v2/server/host/status" || r.Method != "POST" {
					t.Fatal("wrong host endpoint")
				}
				var payload map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Fatal(err)
				}
				if string(payload["node_id"]) != "12" || string(payload["token"]) != `"synthetic-token"` || string(payload["host_id"]) != `"`+sample.HostID+`"` || string(payload["cpu"]) != "12.5" {
					t.Fatalf("payload=%s", payload)
				}
				for _, key := range []string{"machine_id", "report_id", "traffic", "update_inventory"} {
					if _, ok := payload[key]; ok {
						t.Fatalf("unexpected %s", key)
					}
				}
				raw := string(payload["net"])
				if !strings.Contains(raw, `"rx_bytes":0`) || !strings.Contains(raw, `"tx_bytes":9007199254740993`) || !strings.Contains(raw, `"sampled_at":1800000000`) {
					t.Fatalf("network=%s", raw)
				}
				return hostResponse(tc.code, tc.body), nil
			})}
			id, err := client.ReportHostStatus(context.Background(), sample)
			if tc.want == nil {
				if err != nil || id != 42 {
					t.Fatalf("id=%d err=%v", id, err)
				}
			} else if err == nil || strings.Contains(err.Error(), "synthetic-secret") {
				t.Fatalf("err=%v", err)
			}
			if tc.code != 200 && !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
			if tc.code == 404 {
				if _, err := client.ReportHostStatus(context.Background(), sample); !errors.Is(err, ErrHostStatusUnsupported) {
					t.Fatal(err)
				}
			}
			if err := client.Report(context.Background(), "billing-1", map[int][2]int64{1: {2, 3}}, nil, nil, 0, [2]uint64{}, [2]uint64{}, [2]uint64{}, nil); err != nil {
				t.Fatalf("billing affected: %v", err)
			}
			if hostCalls != 1 || billingCalls != 1 || client.machineID != 0 {
				t.Fatalf("host=%d billing=%d mode=%d", hostCalls, billingCalls, client.machineID)
			}
		})
	}
}

func TestHostStatusCancellation(t *testing.T) {
	client := NewClient(config.PanelConfig{URL: "http://synthetic.invalid", Token: "synthetic", NodeID: 1})
	client.hostStatusEnabled.Store(true)
	client.httpClient = &http.Client{Transport: hostStatusTransport(func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() })}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.ReportHostStatus(ctx, &monitor.HostStatusSample{HostID: strings.Repeat("a", 64)}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
