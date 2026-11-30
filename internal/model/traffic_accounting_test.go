package model

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/micah123321/mi-node/internal/panel"
)

func TestTrafficAccountingPanelModelRoundTrip(t *testing.T) {
	for _, mode := range []string{"", "proxy", "bidirectional", "future-mode"} {
		name := mode
		if name == "" {
			name = "legacy-without-mode"
		}
		t.Run(name, func(t *testing.T) {
			data := []byte(`{"traffic_limit":{"enabled":true,"limit":100,"current_used":41,"reset_day":1,"reset_time":"00:00","timezone":"UTC","last_reset_at":100,"next_reset_at":200,"suspended_at":0,"status":"normal"}}`)
			var original panel.NodeConfig
			if err := json.Unmarshal(data, &original); err != nil {
				t.Fatal(err)
			}
			if mode != "" {
				var payload map[string]map[string]any
				if err := json.Unmarshal(data, &payload); err != nil {
					t.Fatal(err)
				}
				payload["traffic_limit"]["accounting_mode"] = mode
				var err error
				data, err = json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(data, &original); err != nil {
					t.Fatal(err)
				}
			}
			spec := NodeSpecFromPanel(&original)
			if spec.TrafficLimit == nil || spec.TrafficLimit.AccountingMode != mode || spec.TrafficLimit.CurrentUsed != 41 {
				t.Fatalf("NodeSpecFromPanel(): traffic limit=%+v, want mode=%q and unscaled baseline=41", spec.TrafficLimit, mode)
			}
			converted := spec.ToPanel()
			if !reflect.DeepEqual(converted.TrafficLimit, original.TrafficLimit) {
				t.Fatalf("ToPanel(): got=%+v, want=%+v", converted.TrafficLimit, original.TrafficLimit)
			}
			data, err := json.Marshal(converted)
			if err != nil {
				t.Fatal(err)
			}
			var payload struct {
				TrafficLimit struct {
					AccountingMode string `json:"accounting_mode"`
					CurrentUsed    int64  `json:"current_used"`
				} `json:"traffic_limit"`
			}
			if err := json.Unmarshal(data, &payload); err != nil {
				t.Fatal(err)
			}
			if payload.TrafficLimit.AccountingMode != mode || payload.TrafficLimit.CurrentUsed != 41 {
				t.Fatalf("panel JSON lost mode or changed usage: %+v", payload.TrafficLimit)
			}
		})
	}
}
