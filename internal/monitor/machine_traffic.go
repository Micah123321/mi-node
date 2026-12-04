package monitor

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

// MachineTrafficCounters is one host network sample, independent of rate baselines.
type MachineTrafficCounters struct {
	SampledAt  int64
	BootID     string
	Interfaces []MachineInterfaceCounters
}

type MachineInterfaceCounters struct {
	Name    string
	RXBytes uint64
	TXBytes uint64
}

// CollectMachineTraffic requires an explicitly configured host procfs view.
// PID 1's network view is used because proc/net follows the reader's namespace,
// even when procfs itself is bind-mounted from the host. No process ID or uptime
// is substituted for the kernel boot ID: agent restarts must keep the same ID.
func CollectMachineTraffic(hostProc string, interfaces []string) (*MachineTrafficCounters, error) {
	if hostProc == "" {
		return nil, nil
	}
	if runtime.GOOS != "linux" {
		return nil, fmt.Errorf("machine traffic requires Linux host procfs")
	}
	if !filepath.IsAbs(hostProc) {
		return nil, fmt.Errorf("machine traffic host procfs path must be absolute")
	}
	return collectMachineTraffic(hostProc, interfaces, os.ReadFile, time.Now)
}

func collectMachineTraffic(hostProc string, interfaces []string, readFile func(string) ([]byte, error), now func() time.Time) (*MachineTrafficCounters, error) {
	bootPath := filepath.Join(hostProc, "sys/kernel/random/boot_id")
	before, err := readFile(bootPath)
	if err != nil {
		return nil, fmt.Errorf("read host boot ID: %w", err)
	}
	bootID, err := machineBootID(before)
	if err != nil {
		return nil, err
	}
	data, err := readFile(filepath.Join(hostProc, "1/net/dev"))
	if err != nil {
		return nil, fmt.Errorf("read host network counters: %w", err)
	}
	sampledAt := now().Unix()
	after, err := readFile(bootPath)
	if err != nil {
		return nil, fmt.Errorf("recheck host boot ID: %w", err)
	}
	finalBootID, err := machineBootID(after)
	if err != nil {
		return nil, err
	}
	if bootID != finalBootID {
		return nil, fmt.Errorf("host boot ID changed during sampling")
	}
	if sampledAt <= 0 {
		return nil, fmt.Errorf("machine traffic sample time is invalid")
	}
	counters, err := parseMachineTraffic(data, interfaces)
	if err != nil {
		return nil, err
	}
	return &MachineTrafficCounters{SampledAt: sampledAt, BootID: bootID, Interfaces: counters}, nil
}

func machineBootID(data []byte) (string, error) {
	id := strings.TrimSpace(string(data))
	if len(id) != 36 {
		return "", fmt.Errorf("invalid host boot ID")
	}
	for i, c := range id {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return "", fmt.Errorf("invalid host boot ID")
			}
		} else if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return "", fmt.Errorf("invalid host boot ID")
		}
	}
	if id == "00000000-0000-0000-0000-000000000000" {
		return "", fmt.Errorf("empty host boot ID")
	}
	return strings.ToLower(id), nil
}

func parseMachineTraffic(data []byte, interfaces []string) ([]MachineInterfaceCounters, error) {
	requested := make(map[string]bool, len(interfaces))
	for _, name := range interfaces {
		if name == "" || strings.TrimSpace(name) != name || strings.ContainsAny(name, ":/\\ \t\r\n") || requested[name] {
			return nil, fmt.Errorf("invalid or duplicate traffic interface %q", name)
		}
		requested[name] = true
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) < 2 || !strings.Contains(lines[0], "Receive") || !strings.Contains(lines[0], "Transmit") || !strings.Contains(lines[1], "bytes") {
		return nil, fmt.Errorf("invalid host network counters header")
	}
	var result []MachineInterfaceCounters
	seen := make(map[string]bool)
	for _, line := range lines[2:] {
		if strings.TrimSpace(line) == "" {
			continue
		}
		name, raw, ok := strings.Cut(line, ":")
		name = strings.TrimSpace(name)
		if !ok || name == "" || seen[name] {
			return nil, fmt.Errorf("invalid or duplicate host network interface row")
		}
		seen[name] = true
		if len(requested) > 0 {
			if !requested[name] {
				continue
			}
		} else if skipInterface(name) {
			continue
		}
		fields := strings.Fields(raw)
		if len(fields) != 16 {
			return nil, fmt.Errorf("incomplete host network counters for %q", name)
		}
		var values [16]uint64
		for i, field := range fields {
			value, err := strconv.ParseUint(field, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid host network counter for %q: %w", name, err)
			}
			values[i] = value
		}
		result = append(result, MachineInterfaceCounters{Name: name, RXBytes: values[0], TXBytes: values[8]})
	}
	for name := range requested {
		if !seen[name] {
			return nil, fmt.Errorf("requested host network interface %q is missing", name)
		}
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("no eligible host network interfaces")
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}
