package monitor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const trafficBootID = "12345678-1234-4234-8234-123456789abc"
const trafficHeader = "Inter-|   Receive                                                |  Transmit\n face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n"

func trafficRow(name, rx, tx string) string {
	return fmt.Sprintf("%s: %s 0 0 0 0 0 0 0 %s 0 0 0 0 0 0 0\n", name, rx, tx)
}

func TestMachineTrafficSelection(t *testing.T) {
	data := trafficHeader + trafficRow("eth1", "18446744073709551615", "9007199254740993") + trafficRow("eth0", "0", "0")
	for _, name := range []string{"lo", "docker0", "veth123", "br-test", "virbr0", "vnet0", "tun0", "tap0"} {
		data += trafficRow(name, "10", "20")
	}
	got, err := parseMachineTraffic([]byte(data), nil)
	want := []MachineInterfaceCounters{{Name: "eth0"}, {Name: "eth1", RXBytes: ^uint64(0), TXBytes: 9007199254740993}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("default selection: got=%+v err=%v", got, err)
	}
	got, err = parseMachineTraffic([]byte(data), []string{"tun0", "eth0"})
	want = []MachineInterfaceCounters{{Name: "eth0"}, {Name: "tun0", RXBytes: 10, TXBytes: 20}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("exact selection: got=%+v err=%v", got, err)
	}
}

func TestMachineTrafficRejectsIncompleteSamples(t *testing.T) {
	good := trafficHeader + trafficRow("eth0", "0", "0")
	for _, tc := range []struct {
		name, data string
		interfaces []string
	}{
		{"empty", "", nil},
		{"no rows", trafficHeader, nil},
		{"only excluded", trafficHeader + trafficRow("lo", "0", "0"), nil},
		{"missing requested", good, []string{"eth0", "eth1"}},
		{"exact not prefix", good, []string{"eth"}},
		{"case sensitive", good, []string{"ETH0"}},
		{"duplicate config", good, []string{"eth0", "eth0"}},
		{"empty name", good, []string{""}},
		{"whitespace name", good, []string{" eth0"}},
		{"duplicate row", good + trafficRow("eth0", "1", "2"), nil},
		{"truncated", trafficHeader + "eth0: 0 1\n", nil},
		{"negative", trafficHeader + trafficRow("eth0", "-1", "0"), nil},
		{"invalid tx", trafficHeader + trafficRow("eth0", "0", "oops"), nil},
		{"overflow", trafficHeader + trafficRow("eth0", "18446744073709551616", "0"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sample, err := parseMachineTraffic([]byte(tc.data), tc.interfaces)
			if err == nil || sample != nil {
				t.Fatalf("expected unavailable, got=%+v err=%v", sample, err)
			}
		})
	}
}

func writeTrafficFixture(t *testing.T, root, path, data string) {
	t.Helper()
	path = filepath.Join(root, path)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestMachineTrafficHostViewAndRestart(t *testing.T) {
	root := t.TempDir()
	writeTrafficFixture(t, root, "sys/kernel/random/boot_id", trafficBootID+"\n")
	writeTrafficFixture(t, root, "1/net/dev", trafficHeader+trafficRow("ens3", "123", "456"))
	// The reader's container namespace is a decoy, never a fallback.
	writeTrafficFixture(t, root, "net/dev", trafficHeader+trafficRow("eth0", "999", "999"))
	clock := func() time.Time { return time.Unix(1800000000, 999) }
	first, err := collectMachineTraffic(root, nil, os.ReadFile, clock)
	if err != nil {
		t.Fatal(err)
	}
	if first.BootID != trafficBootID || first.SampledAt != 1800000000 || len(first.Interfaces) != 1 || first.Interfaces[0].Name != "ens3" || first.Interfaces[0].RXBytes != 123 || first.Interfaces[0].TXBytes != 456 {
		t.Fatalf("sample=%+v", first)
	}
	restarted, err := collectMachineTraffic(root, nil, os.ReadFile, clock)
	if err != nil || !reflect.DeepEqual(first, restarted) {
		t.Fatalf("agent restart changed sample: %+v %v", restarted, err)
	}
	// A system reboot changes the kernel ID and may reset counters to real zero.
	rebootID := "abcdefab-1234-4234-8234-123456789abc"
	writeTrafficFixture(t, root, "sys/kernel/random/boot_id", rebootID)
	writeTrafficFixture(t, root, "1/net/dev", trafficHeader+trafficRow("ens3", "0", "0"))
	rebooted, err := collectMachineTraffic(root, nil, os.ReadFile, clock)
	if err != nil || rebooted.BootID != rebootID || rebooted.Interfaces[0].RXBytes != 0 || rebooted.Interfaces[0].TXBytes != 0 {
		t.Fatalf("reboot=%+v err=%v", rebooted, err)
	}
}

func TestMachineTrafficReadFailuresAndBootConsistency(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failAt    int
		bootAfter string
		timestamp int64
	}{
		{"boot unreadable", 1, trafficBootID, 1},
		{"network unreadable", 2, trafficBootID, 1},
		{"boot recheck unreadable", 3, trafficBootID, 1},
		{"boot changed", 0, "abcdefab-1234-4234-8234-123456789abc", 1},
		{"boot malformed", 0, "not-a-boot-id", 1},
		{"clock invalid", 0, trafficBootID, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			reader := func(path string) ([]byte, error) {
				calls++
				if calls == tc.failAt {
					return nil, errors.New("synthetic read failure")
				}
				if strings.HasSuffix(path, "boot_id") {
					if calls == 1 {
						return []byte(trafficBootID), nil
					}
					return []byte(tc.bootAfter), nil
				}
				return []byte(trafficHeader + trafficRow("eth0", "0", "0")), nil
			}
			sample, err := collectMachineTraffic(t.TempDir(), nil, reader, func() time.Time { return time.Unix(tc.timestamp, 0) })
			if err == nil || sample != nil {
				t.Fatalf("expected unavailable, sample=%+v err=%v", sample, err)
			}
		})
	}
}

func TestMachineTrafficMissingHostViewDoesNotFallback(t *testing.T) {
	root := t.TempDir()
	writeTrafficFixture(t, root, "sys/kernel/random/boot_id", trafficBootID)
	writeTrafficFixture(t, root, "net/dev", trafficHeader+trafficRow("eth0", "0", "0"))
	sample, err := collectMachineTraffic(root, nil, os.ReadFile, time.Now)
	if err == nil || sample != nil {
		t.Fatalf("unexpected fallback: %+v %v", sample, err)
	}
	if sample, err = CollectMachineTraffic("", []string{"eth0"}); sample != nil || err != nil {
		t.Fatalf("disabled collector: %+v %v", sample, err)
	}
}

func TestMachineTrafficBootIDValidation(t *testing.T) {
	for _, id := range []string{"", "process-123", "00000000-0000-0000-0000-000000000000", "g2345678-1234-4234-8234-123456789abc", "12345678_1234-4234-8234-123456789abc"} {
		if _, err := machineBootID([]byte(id)); err == nil {
			t.Fatalf("accepted %q", id)
		}
	}
	if id, err := machineBootID([]byte(" \n" + strings.ToUpper(trafficBootID) + "\n")); err != nil || id != trafficBootID {
		t.Fatalf("normalized ID=%q err=%v", id, err)
	}
}
