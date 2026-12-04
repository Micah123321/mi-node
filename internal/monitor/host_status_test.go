package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const syntheticMachineID = "1234567890abcdef1234567890abcdef"
const syntheticBootID = "12345678-1234-4234-8234-123456789abc"

func hostSourceFixture() map[string]string {
	return map[string]string{
		"/etc/machine-id":             syntheticMachineID + "\n",
		"/proc/1/root/etc/machine-id": syntheticMachineID + "\n",
		"/proc/1/comm":                "systemd\n",
		"/proc/self/cgroup":           "0::/\n",
		"/proc/1/cgroup":              "0::/\n",
		"/proc/self/mountinfo":        "1 0 8:1 / / rw - ext4 /dev/sda rw\n",
		"/proc/self/status":           "Name: mi-node\nNSpid: 123\n",
	}
}

func fixtureReader(files map[string]string) func(string) ([]byte, error) {
	return func(path string) ([]byte, error) {
		if text, ok := files[filepath.ToSlash(path)]; ok {
			return []byte(text), nil
		}
		return nil, os.ErrNotExist
	}
}

func TestHostStatusIdentityAndSource(t *testing.T) {
	sum := sha256.Sum256([]byte(syntheticMachineID))
	want := hex.EncodeToString(sum[:])
	for _, text := range []string{syntheticMachineID, syntheticMachineID + "\n"} {
		got, err := hostIdentity([]byte(text))
		if err != nil || got != want {
			t.Fatalf("id=%q err=%v", got, err)
		}
	}
	for _, text := range []string{"", strings.Repeat("0", 32), "uninitialized", strings.Repeat("x", 32), syntheticMachineID + "junk"} {
		if got, err := hostIdentity([]byte(text)); err == nil || got != "" {
			t.Fatalf("accepted invalid identity: %q", got)
		}
	}
	if runtime.GOOS != "linux" {
		t.Skip("source paths target Linux")
	}
	for _, tc := range []struct {
		name      string
		mutate    func(map[string]string)
		env       string
		namespace string
		bad       bool
	}{
		{name: "native"},
		{name: "native systemd private mounts", namespace: "mnt"},
		{name: "different PID namespace", namespace: "pid", bad: true},
		{name: "different user namespace", namespace: "user", bad: true},
		{name: "private mounts with container marker", namespace: "mnt", mutate: func(m map[string]string) { m["/.dockerenv"] = "" }, bad: true},
		{name: "native host runs docker", mutate: func(m map[string]string) {
			m["/proc/self/mountinfo"] += "2 1 0:2 / /var/lib/docker/overlay2 rw - overlay overlay rw\n"
		}},
		{name: "docker marker", mutate: func(m map[string]string) { m["/.dockerenv"] = "" }, bad: true},
		{name: "hidden cgroup v2 container", mutate: func(m map[string]string) { m["/proc/self/mountinfo"] = "1 0 0:1 / / rw - overlay overlay rw\n" }, bad: true},
		{name: "pod cgroup", mutate: func(m map[string]string) { m["/proc/1/cgroup"] = "0::/kubepods.slice/pod\n" }, bad: true},
		{name: "nested pid namespace", mutate: func(m map[string]string) { m["/proc/self/status"] = "NSpid: 123 1\n" }, bad: true},
		{name: "container environment", env: "docker", bad: true},
		{name: "missing evidence", mutate: func(m map[string]string) { delete(m, "/proc/1/cgroup") }, bad: true},
		{name: "identity mismatch", mutate: func(m map[string]string) { m["/proc/1/root/etc/machine-id"] = "abcdef1234567890abcdef1234567890" }, bad: true},
		{name: "container PID1", mutate: func(m map[string]string) { m["/proc/1/comm"] = "mi-node\n" }, bad: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files := hostSourceFixture()
			if tc.mutate != nil {
				tc.mutate(files)
			}
			_, id, err := resolveHostSource(HostStatusOptions{}, fixtureReader(files), func(path string) (string, error) {
				if path == "/proc/self/ns/"+tc.namespace {
					return "ns:[2]", nil
				}
				return "ns:[1]", nil
			}, func(string) string { return tc.env })
			if (err != nil) != tc.bad {
				t.Fatalf("id=%s err=%v", id, err)
			}
			if !tc.bad && id != want {
				t.Fatalf("id=%s", id)
			}
		})
	}
	files := hostSourceFixture()
	files["/.dockerenv"] = ""
	files["/host/machine-id"] = syntheticMachineID
	files["/host/proc/1/root/etc/machine-id"] = syntheticMachineID
	files["/host/proc/1/comm"] = "systemd\n"
	files["/host/proc/1/cgroup"] = "0::/\n"
	files["/host/proc/1/mountinfo"] = "1 0 8:1 / / rw - ext4 /dev/sda rw\n"
	for _, tc := range []struct {
		options HostStatusOptions
		bad     bool
	}{
		{HostStatusOptions{ProcPath: "/host/proc", MachineIDPath: "/host/machine-id"}, false},
		{HostStatusOptions{ProcPath: "/host/proc"}, true},
		{HostStatusOptions{MachineIDPath: "/host/machine-id"}, true},
	} {
		_, _, err := resolveHostSource(tc.options, fixtureReader(files), func(string) (string, error) { return "ns:[1]", nil }, func(string) string { return "docker" })
		if (err != nil) != tc.bad {
			t.Fatalf("options=%+v err=%v", tc.options, err)
		}
	}
	files["/host/proc/1/cgroup"] = "0::/docker/container\n"
	if _, _, err := resolveHostSource(HostStatusOptions{ProcPath: "/host/proc", MachineIDPath: "/host/machine-id"}, fixtureReader(files), nil, nil); err == nil {
		t.Fatal("container procfs accepted as host")
	}
}

func TestHostStatusCollectExactInterfaces(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux procfs fixture")
	}
	root := t.TempDir()
	proc := filepath.Join(root, "proc")
	identity := filepath.Join(root, "machine-id")
	files := map[string]string{
		identity: syntheticMachineID,
		filepath.Join(proc, "1/root/etc/machine-id"):     syntheticMachineID,
		filepath.Join(proc, "1/comm"):                    "systemd\n",
		filepath.Join(proc, "1/cgroup"):                  "0::/\n",
		filepath.Join(proc, "1/mountinfo"):               "1 0 8:1 / / rw - ext4 /dev/sda rw\n",
		filepath.Join(proc, "sys/kernel/random/boot_id"): syntheticBootID,
		filepath.Join(proc, "stat"):                      "cpu 100 0 50 800 50 0 0 0 0 0\n",
		filepath.Join(proc, "meminfo"):                   "MemTotal: 1000 kB\nMemAvailable: 400 kB\nSwapTotal: 200 kB\nSwapFree: 100 kB\n",
		filepath.Join(proc, "1/net/dev"):                 "Inter-| Receive | Transmit\n face |bytes packets errs drop fifo frame compressed multicast|bytes packets errs drop fifo colls carrier compressed\n eth0: 1 0 0 0 0 0 0 0 2 0 0 0 0 0 0 0\n eth01: 99 0 0 0 0 0 0 0 88 0 0 0 0 0 0 0\n tun0: 9007199254740993 0 0 0 0 0 0 0 9 0 0 0 0 0 0 0\n",
	}
	for path, text := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	collector, err := NewHostCollector(HostStatusOptions{ProcPath: proc, MachineIDPath: identity, Interfaces: []string{"tun0"}})
	if err != nil {
		t.Fatal(err)
	}
	sample, err := collector.Collect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(sample.Counters.Interfaces) != 1 || sample.Counters.Interfaces[0].Name != "tun0" || sample.Counters.Interfaces[0].RXBytes != 9007199254740993 || sample.Mem != [2]uint64{1024000, 614400} || sample.Swap != [2]uint64{204800, 102400} {
		t.Fatalf("sample=%+v", sample)
	}
	if err := os.WriteFile(filepath.Join(proc, "stat"), []byte("cpu 120 0 70 850 60 0 0 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	sample, err = collector.Collect(context.Background())
	if err != nil || sample.CPU != 40 {
		t.Fatalf("CPU=%v err=%v", sample, err)
	}
	if err := os.WriteFile(filepath.Join(proc, "1/root/etc/machine-id"), []byte("abcdef1234567890abcdef1234567890"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Collect(context.Background()); err == nil {
		t.Fatal("procfs identity changed silently")
	}
	if err := os.WriteFile(filepath.Join(proc, "1/root/etc/machine-id"), []byte(syntheticMachineID), 0600); err != nil {
		t.Fatal(err)
	}
	collector.options.Interfaces = []string{"eth"}
	if _, err := collector.Collect(context.Background()); err == nil {
		t.Fatal("prefix matched exact interface")
	}
	if err := os.WriteFile(identity, []byte("abcdef1234567890abcdef1234567890"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Collect(context.Background()); err == nil {
		t.Fatal("identity changed silently")
	}
}

func TestHostStatusResourceParsing(t *testing.T) {
	if total, idle, err := hostCPU([]byte("cpu 100 10 20 300 40 5 5 20 50 5\n")); err != nil || total != 500 || idle != 340 {
		t.Fatalf("cpu %d %d %v", total, idle, err)
	}
	for _, text := range []string{"cpu 1 2 3", "cpu x 0 0 0", "cpu 18446744073709551615 1 0 0"} {
		if _, _, err := hostCPU([]byte(text)); err == nil {
			t.Fatal("invalid CPU accepted")
		}
	}
	for _, text := range []string{"", "MemTotal: 100 kB\nMemAvailable: 101 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n"} {
		if _, _, err := hostMemory([]byte(text)); err == nil {
			t.Fatal("invalid memory accepted")
		}
	}
}
