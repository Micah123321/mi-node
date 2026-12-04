package panel

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/micah123321/mi-node/internal/config"
	"gopkg.in/yaml.v3"
)

type machineTrafficTransport func(*http.Request) (*http.Response, error)

func (f machineTrafficTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestMachineTrafficStatusPayload(t *testing.T) {
	sample := &MachineTrafficCounters{SampledAt: 1800000000, BootID: "12345678-1234-4234-8234-123456789abc", Interfaces: []MachineInterfaceCounters{{Name: "eth0", RXBytes: 0, TXBytes: 9007199254740993}}}
	for _, tc := range []struct {
		name     string
		in, out  float64
		counters *MachineTrafficCounters
		legacy   bool
	}{
		{"legacy rates", 12, 34, nil, true},
		{"legacy unavailable", -1, -1, nil, true},
		{"counters without rates", -1, -1, sample, false},
		{"counters with partial rates", 0, -1, sample, false},
		{"real zero rates", 0, 0, sample, false},
		{"counter failure keeps status", 12, 34, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := NewClient(config.PanelConfig{URL: "http://synthetic.invalid", Token: "synthetic-token", MachineID: 7})
			client.httpClient = &http.Client{Transport: machineTrafficTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "POST" || r.URL.Path != "/api/v2/server/machine/status" {
					t.Fatalf("wrong endpoint %s %s", r.Method, r.URL.Path)
				}
				var payload map[string]json.RawMessage
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Fatal(err)
				}
				if string(payload["cpu"]) != "12.5" || string(payload["machine_id"]) != "7" || string(payload["token"]) != "\"synthetic-token\"" {
					t.Fatalf("legacy identity/status changed: %s", payload)
				}
				for _, key := range []string{"mem", "swap", "disk"} {
					if string(payload[key]) != "{\"total\":100,\"used\":20}" {
						t.Fatalf("%s changed: %s", key, payload[key])
					}
				}
				var network map[string]json.RawMessage
				if raw, ok := payload["net"]; ok {
					if err := json.Unmarshal(raw, &network); err != nil {
						t.Fatal(err)
					}
				}
				validRate := tc.in >= 0 && tc.out >= 0
				if _, ok := network["in_speed"]; ok != validRate {
					t.Fatalf("in_speed presence=%v", ok)
				}
				if _, ok := network["out_speed"]; ok != validRate {
					t.Fatalf("out_speed presence=%v", ok)
				}
				if _, ok := payload["net"]; ok != (validRate || tc.counters != nil) {
					t.Fatalf("net presence=%v", ok)
				}
				raw, ok := network["counters"]
				if ok != (tc.counters != nil) {
					t.Fatalf("counters presence=%v", ok)
				}
				if ok {
					expected := "{\"sampled_at\":1800000000,\"boot_id\":\"12345678-1234-4234-8234-123456789abc\",\"interfaces\":[{\"name\":\"eth0\",\"rx_bytes\":0,\"tx_bytes\":9007199254740993}]}"
					if string(raw) != expected {
						t.Fatalf("counter payload lost zero/precision or shape: %s", raw)
					}
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("{\"data\":true}")), Header: make(http.Header)}, nil
			})}
			var err error
			if tc.legacy {
				err = client.ReportMachineStatus(12.5, [2]uint64{100, 20}, [2]uint64{100, 20}, [2]uint64{100, 20}, tc.in, tc.out)
			} else {
				err = client.ReportMachineStatus(12.5, [2]uint64{100, 20}, [2]uint64{100, 20}, [2]uint64{100, 20}, tc.in, tc.out, tc.counters)
			}
			if err != nil || calls != 1 {
				t.Fatalf("report err=%v calls=%d", err, calls)
			}
		})
	}
}

func TestMachineTrafficConfig(t *testing.T) {
	var cfg config.Config
	if err := yaml.Unmarshal([]byte("machine:\n  machine_id: 7\n  traffic_host_proc: /host/proc\n  traffic_interfaces: [eth0, ens3]\n"), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Machine == nil || cfg.Machine.TrafficHostProc != "/host/proc" || len(cfg.Machine.TrafficInterfaces) != 2 || cfg.Machine.TrafficInterfaces[0] != "eth0" || cfg.Machine.TrafficInterfaces[1] != "ens3" {
		t.Fatalf("config=%+v", cfg.Machine)
	}
	var old config.Config
	if err := yaml.Unmarshal([]byte("machine:\n  machine_id: 7\n"), &old); err != nil {
		t.Fatal(err)
	}
	if old.Machine.TrafficHostProc != "" || len(old.Machine.TrafficInterfaces) != 0 {
		t.Fatalf("legacy config enables counters: %+v", old.Machine)
	}
}
