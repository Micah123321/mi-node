package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"

	"github.com/shirou/gopsutil/v4/disk"
)

type HostStatusOptions struct {
	ProcPath      string
	MachineIDPath string
	Interfaces    []string
}

type HostStatusSample struct {
	HostID          string
	CPU             float64
	Mem, Swap, Disk [2]uint64
	Counters        *MachineTrafficCounters
}

// HostCollector has its own CPU baseline and never changes process-wide HOST_PROC.
// Calls must be serialized by the host telemetry owner.
type HostCollector struct {
	options     HostStatusOptions
	hostID      string
	total, idle uint64
	bootID      string
}

func NewHostCollector(options HostStatusOptions) (*HostCollector, error) {
	if runtime.GOOS != "linux" {
		return nil, errors.New("host status requires Linux")
	}
	options, id, err := resolveHostSource(options, os.ReadFile, os.Readlink, os.Getenv)
	if err != nil {
		return nil, err
	}
	return &HostCollector{options: options, hostID: id}, nil
}

func (c *HostCollector) HostID() string { return c.hostID }

func (c *HostCollector) SourceKey() string {
	interfaces := append([]string(nil), c.options.Interfaces...)
	sort.Strings(interfaces)
	return c.options.ProcPath + "|" + c.options.MachineIDPath + "|" + strings.Join(interfaces, ",")
}

func hostIdentity(data []byte) (string, error) {
	id := strings.TrimSpace(string(data))
	if len(id) != 32 || id == strings.Repeat("0", 32) {
		return "", errors.New("invalid host machine identity")
	}
	if _, err := hex.DecodeString(id); err != nil {
		return "", errors.New("invalid host machine identity")
	}
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:]), nil
}

func resolveHostSource(options HostStatusOptions, read func(string) ([]byte, error), readlink func(string) (string, error), getenv func(string) string) (HostStatusOptions, string, error) {
	if options.ProcPath == "" {
		options.ProcPath = "/proc"
	}
	if options.MachineIDPath == "" {
		options.MachineIDPath = "/etc/machine-id"
	}
	if !filepath.IsAbs(options.ProcPath) || !filepath.IsAbs(options.MachineIDPath) {
		return options, "", errors.New("host paths must be absolute")
	}
	options.ProcPath, options.MachineIDPath = filepath.Clean(options.ProcPath), filepath.Clean(options.MachineIDPath)
	explicitHost := options.ProcPath != "/proc" && options.MachineIDPath != "/etc/machine-id"
	if options.ProcPath != "/proc" && !explicitHost {
		return options, "", errors.New("host procfs requires an explicit host machine-id mount")
	}
	if !explicitHost {
		if err := verifyNativeHost(read, readlink, getenv); err != nil {
			return options, "", err
		}
	} else {
		for _, name := range []string{"1/cgroup", "1/mountinfo"} {
			data, err := read(filepath.Join(options.ProcPath, name))
			if err != nil || (name == "1/cgroup" && containerText(data)) || (name == "1/mountinfo" && !nativeRootMount(data)) {
				return options, "", errors.New("explicit procfs does not verify as a host view")
			}
		}
	}
	data, err := read(options.MachineIDPath)
	if err != nil {
		return options, "", errors.New("host machine identity unavailable")
	}
	id, err := hostIdentity(data)
	if err != nil {
		return options, "", err
	}
	// PID 1's root must corroborate the mounted identity; never hash a container ID.
	data, err = read(filepath.Join(options.ProcPath, "1/root/etc/machine-id"))
	if err != nil {
		return options, "", errors.New("host PID 1 identity unavailable")
	}
	observed, err := hostIdentity(data)
	if err != nil || observed != id {
		return options, "", errors.New("host procfs and machine identity disagree")
	}
	comm, err := read(filepath.Join(options.ProcPath, "1/comm"))
	if err != nil || !hostInitName(strings.TrimSpace(string(comm))) {
		return options, "", errors.New("host PID 1 is not a recognized host init")
	}
	return options, id, nil
}

func hostInitName(name string) bool {
	switch name {
	case "systemd", "init", "openrc-init", "runit":
		return true
	}
	return false
}

func containerText(data []byte) bool {
	text := strings.ToLower(string(data))
	for _, marker := range []string{"docker", "kubepods", "containerd", "libpod", "podman", "lxc", "openvz"} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}

func nativeRootMount(data []byte) bool {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 5 && fields[4] == "/" {
			return !strings.Contains(line, " - overlay ") && !strings.Contains(line, " - aufs ")
		}
	}
	return false
}

func verifyNativeHost(read func(string) ([]byte, error), readlink func(string) (string, error), getenv func(string) string) error {
	unavailable := errors.New("native host could not be verified; explicit host mounts are required")
	if getenv("container") != "" || getenv("KUBERNETES_SERVICE_HOST") != "" {
		return unavailable
	}
	for _, marker := range []string{"/.dockerenv", "/run/.containerenv", "/run/systemd/container", "/proc/vz/veinfo"} {
		_, err := read(marker)
		if !os.IsNotExist(err) {
			return unavailable
		}
	}
	for _, path := range []string{"/proc/self/cgroup", "/proc/1/cgroup", "/proc/self/mountinfo"} {
		data, err := read(path)
		if err != nil {
			return unavailable
		}
		if strings.HasSuffix(path, "mountinfo") {
			if !nativeRootMount(data) {
				return unavailable
			}
		} else if containerText(data) {
			return unavailable
		}
	}
	data, err := read("/proc/self/status")
	if err != nil {
		return unavailable
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "NSpid:") && len(strings.Fields(line)) > 2 {
			return unavailable
		}
	}
	// Native systemd hardening may isolate mounts without isolating the host.
	for _, ns := range []string{"pid", "user"} {
		self, err := readlink("/proc/self/ns/" + ns)
		if err != nil {
			return unavailable
		}
		init, err := readlink("/proc/1/ns/" + ns)
		if err != nil || init != self {
			return unavailable
		}
	}
	return nil
}

func (c *HostCollector) Collect(ctx context.Context) (*HostStatusSample, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(c.options.MachineIDPath)
	if err != nil {
		return nil, errors.New("host machine identity unavailable")
	}
	id, err := hostIdentity(data)
	if err != nil || id != c.hostID {
		return nil, errors.New("host identity changed; telemetry suspended")
	}
	data, err = os.ReadFile(filepath.Join(c.options.ProcPath, "1/root/etc/machine-id"))
	if err != nil {
		return nil, errors.New("host PID 1 identity unavailable")
	}
	id, err = hostIdentity(data)
	if err != nil || id != c.hostID {
		return nil, errors.New("host procfs identity changed; telemetry suspended")
	}
	counters, err := CollectMachineTraffic(c.options.ProcPath, c.options.Interfaces)
	if err != nil {
		return nil, err
	}
	stat, err := os.ReadFile(filepath.Join(c.options.ProcPath, "stat"))
	if err != nil {
		return nil, errors.New("host CPU counters unavailable")
	}
	total, idle, err := hostCPU(stat)
	if err != nil {
		return nil, err
	}
	info, err := os.ReadFile(filepath.Join(c.options.ProcPath, "meminfo"))
	if err != nil {
		return nil, errors.New("host memory counters unavailable")
	}
	memory, swap, err := hostMemory(info)
	if err != nil {
		return nil, err
	}
	usage, err := disk.UsageWithContext(ctx, filepath.Join(c.options.ProcPath, "1/root"))
	if err != nil {
		return nil, errors.New("host root disk unavailable")
	}
	percent := float64(0)
	if c.bootID == counters.BootID && total > c.total && idle >= c.idle {
		delta, idleDelta := total-c.total, idle-c.idle
		if idleDelta <= delta {
			percent = 100 * float64(delta-idleDelta) / float64(delta)
		}
	}
	c.total, c.idle, c.bootID = total, idle, counters.BootID
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &HostStatusSample{HostID: c.hostID, CPU: percent, Mem: memory, Swap: swap, Disk: [2]uint64{usage.Total, usage.Used}, Counters: counters}, nil
}

func hostCPU(data []byte) (uint64, uint64, error) {
	fields := strings.Fields(strings.SplitN(string(data), "\n", 2)[0])
	invalid := errors.New("invalid host CPU counters")
	if len(fields) < 5 || fields[0] != "cpu" {
		return 0, 0, invalid
	}
	var total, idle uint64
	// guest and guest_nice are already included in user/nice.
	for i := 1; i < len(fields) && i <= 8; i++ {
		value, err := strconv.ParseUint(fields[i], 10, 64)
		if err != nil || math.MaxUint64-total < value {
			return 0, 0, invalid
		}
		total += value
		if i == 4 || i == 5 {
			idle += value
		}
	}
	if total == 0 {
		return 0, 0, invalid
	}
	return total, idle, nil
}

func hostMemory(data []byte) ([2]uint64, [2]uint64, error) {
	values := make(map[string]uint64)
	invalid := errors.New("invalid host memory counters")
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		name := strings.TrimSuffix(fields[0], ":")
		switch name {
		case "MemTotal", "MemAvailable", "MemFree", "Buffers", "Cached", "SwapTotal", "SwapFree":
		default:
			continue
		}
		if len(fields) != 3 || fields[2] != "kB" {
			return [2]uint64{}, [2]uint64{}, invalid
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil || value > math.MaxUint64/1024 {
			return [2]uint64{}, [2]uint64{}, invalid
		}
		values[name] = value * 1024
	}
	for _, name := range []string{"MemTotal", "SwapTotal", "SwapFree"} {
		if _, ok := values[name]; !ok {
			return [2]uint64{}, [2]uint64{}, invalid
		}
	}
	available, ok := values["MemAvailable"]
	if !ok {
		for _, name := range []string{"MemFree", "Buffers", "Cached"} {
			value, present := values[name]
			if !present || math.MaxUint64-available < value {
				return [2]uint64{}, [2]uint64{}, invalid
			}
			available += value
		}
	}
	if values["MemTotal"] == 0 || available > values["MemTotal"] || values["SwapFree"] > values["SwapTotal"] {
		return [2]uint64{}, [2]uint64{}, invalid
	}
	return [2]uint64{values["MemTotal"], values["MemTotal"] - available}, [2]uint64{values["SwapTotal"], values["SwapTotal"] - values["SwapFree"]}, nil
}
