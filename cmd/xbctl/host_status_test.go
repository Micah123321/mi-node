package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/micah123321/mi-node/internal/config"
)

func TestHostStatusConfigRoundTripAndInheritance(t *testing.T) {
	disabled := false
	root := &config.RootConfig{Config: config.Config{HostStatus: config.HostStatusConfig{Enabled: &disabled, ProcPath: "/host/proc", MachineIDPath: "/host/machine-id", Interfaces: []string{"eth0", "tun0"}}}, Instances: []config.Config{
		{Panel: config.PanelConfig{URL: "https://synthetic.invalid", NodeID: 1, TokenEnv: "HOST_STATUS_TEST_TOKEN"}, Cert: config.CertConfig{CertMode: "none"}},
		{Panel: config.PanelConfig{URL: "https://synthetic.invalid", NodeID: 2, TokenEnv: "HOST_STATUS_TEST_TOKEN"}, HostStatus: config.HostStatusConfig{Interfaces: []string{"ens3"}}},
		{Panel: config.PanelConfig{URL: "https://synthetic.invalid", NodeID: 3, TokenEnv: "HOST_STATUS_TEST_TOKEN"}, HostStatus: config.HostStatusConfig{Interfaces: []string{}}},
	}}
	t.Setenv("HOST_STATUS_TEST_TOKEN", "synthetic")
	path := filepath.Join(t.TempDir(), "config.yml")
	if err := writeRootConfig(path, root); err != nil {
		t.Fatal(err)
	}
	raw, err := loadWritableRootConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(raw.HostStatus, root.HostStatus) || !reflect.DeepEqual(raw.Instances[1].HostStatus, root.Instances[1].HostStatus) {
		t.Fatal("host config lost on write")
	}
	loaded, err := config.LoadRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	for i, inst := range loaded.Instances {
		if inst.HostStatus.IsEnabled() || inst.HostStatus.ProcPath != "/host/proc" || inst.HostStatus.MachineIDPath != "/host/machine-id" {
			t.Fatalf("inheritance %d: %+v", i, inst.HostStatus)
		}
	}
	if !reflect.DeepEqual(loaded.Instances[0].HostStatus.Interfaces, []string{"eth0", "tun0"}) || !reflect.DeepEqual(loaded.Instances[1].HostStatus.Interfaces, []string{"ens3"}) {
		t.Fatal("interfaces inheritance lost")
	}
	if loaded.Instances[2].HostStatus.Interfaces == nil || len(loaded.Instances[2].HostStatus.Interfaces) != 0 {
		t.Fatal("explicit empty interface override lost")
	}
	if !(config.HostStatusConfig{}).IsEnabled() {
		t.Fatal("new node default disabled")
	}
}

func TestHostStatusConfigReinstallPreservesOverride(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	disabled := false
	root := &config.RootConfig{Instances: []config.Config{{Panel: config.PanelConfig{URL: "https://synthetic.invalid", NodeID: 1}, HostStatus: config.HostStatusConfig{Enabled: &disabled, ProcPath: "/host/proc", MachineIDPath: "/host/machine-id", Interfaces: []string{"eth0"}}, Cert: config.CertConfig{CertMode: "none"}}}}
	if err := writeRootConfig(path, root); err != nil {
		t.Fatal(err)
	}
	if err := runConfigInit([]string{"--mode", "node", "--panel-url", "https://synthetic.invalid", "--node-id", "1", "--token", "synthetic", "--config", path, "--output", path, "--credentials-out", filepath.Join(dir, "credentials.env"), "--meta", filepath.Join(dir, "meta.json"), "--install-root", dir}); err != nil {
		t.Fatal(err)
	}
	loaded, err := loadWritableRootConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Instances) != 1 || !reflect.DeepEqual(loaded.Instances[0].HostStatus, root.Instances[0].HostStatus) {
		t.Fatal("reinstall lost host override")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}
