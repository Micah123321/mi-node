package panel

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/micah123321/mi-node/internal/monitor"
)

var (
	ErrHostStatusUnsupported = errors.New("host status is not supported")
	ErrHostStatusConflict    = errors.New("host binding conflict; existing binding retained")
	ErrHostStatusRejected    = errors.New("host status authentication rejected")
	ErrHostStatusTemporary   = errors.New("host status temporarily unavailable")
)

func (c *Client) HostStatusEnabled() bool { return c.hostStatusEnabled.Load() && c.machineID == 0 }

// ReportHostStatus uses node credentials and never changes the client's node/machine mode.
func (c *Client) ReportHostStatus(ctx context.Context, sample *monitor.HostStatusSample) (int, error) {
	if !c.HostStatusEnabled() {
		return 0, ErrHostStatusUnsupported
	}
	if sample == nil || len(sample.HostID) != 64 {
		return 0, errors.New("invalid host status identity")
	}
	if _, err := hex.DecodeString(sample.HostID); err != nil {
		return 0, errors.New("invalid host status identity")
	}
	for _, char := range sample.HostID {
		if char >= 'A' && char <= 'F' {
			return 0, errors.New("invalid host status identity")
		}
	}
	payload := map[string]interface{}{
		"host_id": sample.HostID, "cpu": sample.CPU,
		"mem":  map[string]uint64{"total": sample.Mem[0], "used": sample.Mem[1]},
		"swap": map[string]uint64{"total": sample.Swap[0], "used": sample.Swap[1]},
		"disk": map[string]uint64{"total": sample.Disk[0], "used": sample.Disk[1]},
	}
	if sample.Counters != nil {
		counters := &MachineTrafficCounters{SampledAt: sample.Counters.SampledAt, BootID: sample.Counters.BootID}
		for _, item := range sample.Counters.Interfaces {
			counters.Interfaces = append(counters.Interfaces, MachineInterfaceCounters{Name: item.Name, RXBytes: item.RXBytes, TXBytes: item.TXBytes})
		}
		payload["net"] = map[string]interface{}{"counters": counters}
	}
	c.injectAuth(payload)
	body, err := json.Marshal(payload)
	if err != nil {
		return 0, errors.New("invalid host status payload")
	}
	response, err := c.doRequestContext(ctx, http.MethodPost, "/api/v2/server/host/status", body, "")
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, ErrHostStatusTemporary
	}
	defer drainAndClose(response.Body)
	switch response.StatusCode {
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		c.hostStatusEnabled.Store(false)
		return 0, ErrHostStatusUnsupported
	case http.StatusConflict:
		return 0, ErrHostStatusConflict
	case http.StatusUnauthorized, http.StatusForbidden:
		return 0, ErrHostStatusRejected
	case http.StatusOK:
	default:
		return 0, ErrHostStatusTemporary
	}
	var result struct {
		Data struct {
			MachineID int `json:"machine_id"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&result) != nil || result.Data.MachineID <= 0 {
		return 0, errors.New("invalid host status acknowledgement")
	}
	return result.Data.MachineID, nil
}
