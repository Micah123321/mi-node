package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/micah123321/mi-node/internal/config"
	"github.com/micah123321/mi-node/internal/controlplane"
	"github.com/micah123321/mi-node/internal/monitor"
	"github.com/micah123321/mi-node/internal/panel"
)

type syntheticHostSampler struct {
	calls   atomic.Int32
	err     error
	source  string
	collect func(context.Context) (*monitor.HostStatusSample, error)
}

func (s *syntheticHostSampler) HostID() string    { return strings.Repeat("a", 64) }
func (s *syntheticHostSampler) SourceKey() string { return s.source }
func (s *syntheticHostSampler) Collect(ctx context.Context) (*monitor.HostStatusSample, error) {
	s.calls.Add(1)
	if s.collect != nil {
		return s.collect(ctx)
	}
	return &monitor.HostStatusSample{HostID: s.HostID()}, s.err
}

type syntheticHostReporter struct {
	controlplane.Source
	calls     atomic.Int32
	enabled   bool
	machineID int
	err       error
	send      func(context.Context) (int, error)
}

func (r *syntheticHostReporter) HostStatusEnabled() bool { return r.enabled }
func (r *syntheticHostReporter) ReportHostStatus(ctx context.Context, _ *monitor.HostStatusSample) (int, error) {
	r.calls.Add(1)
	if r.send != nil {
		return r.send(ctx)
	}
	return r.machineID, r.err
}

func TestHostStatusRegistryThrottleAndCleanup(t *testing.T) {
	registry := hostStatusRegistry{entries: make(map[string]*hostStatusEntry)}
	sampler := &syntheticHostSampler{}
	reporter := &syntheticHostReporter{machineID: 7}
	key := hostPanelKey("https://PANEL.example/", sampler.HostID())
	if key != hostPanelKey("https://panel.example", sampler.HostID()) {
		t.Fatal("panel URL not normalized")
	}
	entry := registry.acquire(key, sampler)
	duplicate := registry.acquire(key, &syntheticHostSampler{})
	if entry != duplicate {
		t.Fatal("host not shared")
	}
	if registry.acquire(key, &syntheticHostSampler{source: "different-interface"}) != nil {
		t.Fatal("conflicting sampling configuration ignored")
	}
	now := time.Unix(1800000000, 0)
	for _, node := range []int{1, 2, 1, 2, 1} {
		if err := registry.report(context.Background(), entry, node, reporter, now); err != nil {
			t.Fatal(err)
		}
	}
	if sampler.calls.Load() != 1 || reporter.calls.Load() != 2 {
		t.Fatalf("initial collect=%d sends=%d", sampler.calls.Load(), reporter.calls.Load())
	}
	for _, node := range []int{1, 2} {
		if err := registry.report(context.Background(), entry, node, reporter, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if sampler.calls.Load() != 2 || reporter.calls.Load() != 3 {
		t.Fatalf("periodic collect=%d sends=%d", sampler.calls.Load(), reporter.calls.Load())
	}
	registry.release(key, entry)
	if len(registry.entries) != 1 {
		t.Fatal("early deletion")
	}
	registry.release(key, entry)
	if len(registry.entries) != 0 {
		t.Fatal("cache leaked")
	}
}

func TestHostStatusRegistryFailuresAndConflict(t *testing.T) {
	registry := hostStatusRegistry{entries: make(map[string]*hostStatusEntry)}
	sampler := &syntheticHostSampler{}
	reporter := &syntheticHostReporter{err: panel.ErrHostStatusTemporary, machineID: 7}
	entry := registry.acquire("host", sampler)
	now := time.Unix(1800000000, 0)
	if err := registry.report(context.Background(), entry, 1, reporter, now); !errors.Is(err, panel.ErrHostStatusTemporary) {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		_ = registry.report(context.Background(), entry, 1, reporter, now.Add(10*time.Second))
	}
	if reporter.calls.Load() != 1 || sampler.calls.Load() != 1 {
		t.Fatal("failed request was not throttled")
	}
	reporter.err = nil
	if err := registry.report(context.Background(), entry, 1, reporter, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	reporter.machineID = 9
	if err := registry.report(context.Background(), entry, 2, reporter, now.Add(time.Minute)); !errors.Is(err, panel.ErrHostStatusConflict) {
		t.Fatal(err)
	}
	calls := reporter.calls.Load()
	if err := registry.report(context.Background(), entry, 1, reporter, now.Add(2*time.Minute)); !errors.Is(err, panel.ErrHostStatusConflict) {
		t.Fatal(err)
	}
	if reporter.calls.Load() != calls || entry.machineID != 7 {
		t.Fatal("conflict rebound host")
	}
}

type hostBillingSink struct {
	controlplane.LocalControlPlane
	bytes int64
}

func (s *hostBillingSink) SupportsReporting() bool { return true }
func (s *hostBillingSink) Report(_ context.Context, payload controlplane.ReportPayload) error {
	s.bytes += payload.Traffic[1][0]
	return nil
}

func TestHostStatusRegistryConcurrentAndCancel(t *testing.T) {
	registry := hostStatusRegistry{entries: make(map[string]*hostStatusEntry)}
	sampler := &syntheticHostSampler{}
	entry := registry.acquire("host", sampler)
	started := make(chan struct{})
	reporter := &syntheticHostReporter{send: func(ctx context.Context) (int, error) { close(started); <-ctx.Done(); return 0, ctx.Err() }}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	now := time.Unix(1800000000, 0)
	go func() { done <- registry.report(ctx, entry, 1, reporter, now) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("report never started")
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = registry.report(context.Background(), entry, 2, reporter, now) }()
	}
	wg.Wait()
	if reporter.calls.Load() != 1 || sampler.calls.Load() != 1 {
		t.Fatal("overlapping host sends")
	}
	sink := &hostBillingSink{}
	service := reportService(sink)
	service.tracker.Process(map[int][2]int64{1: {100, 20}}, nil, 0)
	billingDone := make(chan error, 1)
	go func() { billingDone <- service.sendReport(context.Background()) }()
	select {
	case err := <-billingDone:
		if err != nil || service.pendingReport != nil || len(service.reportQueue) != 0 || sink.bytes != 100 {
			t.Fatalf("billing ACK affected: err=%v bytes=%d", err, sink.bytes)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("billing waited for host telemetry")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("host send leaked after cancellation")
	}
	if entry.busy {
		t.Fatal("busy flag leaked")
	}
}

func TestHostStatusRegistrySamplingCancelAllowsSibling(t *testing.T) {
	for _, cached := range []bool{false, true} {
		name := "initial sample"
		if cached {
			name = "refresh preserves previous sample"
		}
		t.Run(name, func(t *testing.T) {
			registry := hostStatusRegistry{entries: make(map[string]*hostStatusEntry)}
			sampler := &syntheticHostSampler{}
			entry := registry.acquire("host", sampler)
			now := time.Unix(1800000000, 0)
			if cached {
				if err := registry.report(context.Background(), entry, 3, &syntheticHostReporter{machineID: 7}, now.Add(-hostStatusInterval)); err != nil {
					t.Fatal(err)
				}
			}
			previousSample, previousSampled, previousAttempt := entry.sample, entry.sampled, entry.attempted
			previousNodeAttempt := entry.nodeAttempts[1]
			previousCalls := sampler.calls.Load()
			started := make(chan struct{})
			sampler.collect = func(ctx context.Context) (*monitor.HostStatusSample, error) {
				if sampler.calls.Load() == previousCalls+1 {
					close(started)
					<-ctx.Done()
					return nil, ctx.Err()
				}
				return &monitor.HostStatusSample{HostID: sampler.HostID()}, nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reporterA := &syntheticHostReporter{machineID: 7}
			reporterB := &syntheticHostReporter{machineID: 7}
			doneA := make(chan error, 1)
			go func() { doneA <- registry.report(ctx, entry, 1, reporterA, now) }()
			select {
			case <-started:
			case <-time.After(time.Second):
				t.Fatal("node A never started sampling")
			}
			if err := registry.report(context.Background(), entry, 2, reporterB, now); err != nil {
				t.Fatal(err)
			}
			if sampler.calls.Load() != previousCalls+1 || reporterB.calls.Load() != 0 {
				t.Fatal("node B overlapped active sampling")
			}
			cancel()
			select {
			case err := <-doneA:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("node A cancellation: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("node A sampling leaked after cancellation")
			}
			if entry.busy || entry.sample != previousSample || entry.sampleErr != nil || entry.sampled != previousSampled {
				t.Fatal("canceled sampling changed shared cache")
			}
			if entry.attempted != previousAttempt || entry.nodeAttempts[1] != previousNodeAttempt || !entry.nodeAttempts[2].IsZero() || reporterA.calls.Load() != 0 {
				t.Fatal("unsent sampling consumed attempt throttle")
			}
			doneB := make(chan error, 1)
			go func() { doneB <- registry.report(context.Background(), entry, 2, reporterB, now) }()
			select {
			case err := <-doneB:
				if err != nil {
					t.Fatalf("node B retry: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("node B waited after node A cancellation")
			}
			if sampler.calls.Load() != previousCalls+2 || reporterB.calls.Load() != 1 || !entry.bound[2] || entry.machineID != 7 || entry.sample == nil || entry.sample == previousSample || entry.sampled != now || entry.sampleErr != nil {
				t.Fatal("node B did not immediately collect and register")
			}
			if err := registry.report(context.Background(), entry, 1, reporterA, now); err != nil {
				t.Fatal(err)
			}
			if reporterA.calls.Load() != 1 || !entry.bound[1] || sampler.calls.Load() != previousCalls+2 {
				t.Fatal("node A retry was throttled or missed the fresh shared sample")
			}
		})
	}
}

func TestHostStatusEnabledLifecycleStopsInflight(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux host fixture")
	}
	dir := t.TempDir()
	proc := filepath.Join(dir, "proc")
	identity := filepath.Join(dir, "machine-id")
	machineID := "1234567890abcdef1234567890abcdef"
	files := map[string]string{
		identity: machineID,
		filepath.Join(proc, "1/root/etc/machine-id"):     machineID,
		filepath.Join(proc, "1/comm"):                    "systemd\n",
		filepath.Join(proc, "1/cgroup"):                  "0::/\n",
		filepath.Join(proc, "1/mountinfo"):               "1 0 8:1 / / rw - ext4 /dev/sda rw\n",
		filepath.Join(proc, "sys/kernel/random/boot_id"): "12345678-1234-4234-8234-123456789abc",
		filepath.Join(proc, "stat"):                      "cpu 100 0 50 800 50 0 0 0\n",
		filepath.Join(proc, "meminfo"):                   "MemTotal: 1000 kB\nMemAvailable: 400 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n",
		filepath.Join(proc, "1/net/dev"):                 "Inter-| Receive | Transmit\n face |bytes packets errs drop fifo frame compressed multicast|bytes packets errs drop fifo colls carrier compressed\n eth0: 1 0 0 0 0 0 0 0 2 0 0 0 0 0 0 0\n",
	}
	for path, text := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	started := make(chan struct{})
	reporter := &syntheticHostReporter{enabled: true, send: func(ctx context.Context) (int, error) { close(started); <-ctx.Done(); return 0, ctx.Err() }}
	cfg := &config.Config{Panel: config.PanelConfig{URL: "https://lifecycle.synthetic.invalid", NodeID: 1}, HostStatus: config.HostStatusConfig{ProcPath: proc, MachineIDPath: identity, Interfaces: []string{"eth0"}}}
	service := &Service{cfg: cfg, source: reporter}
	stop := service.startHostStatus(context.Background())
	defer stop()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("enabled host reporter did not start")
	}
	done := make(chan struct{})
	go func() { stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("enabled host reporter did not stop")
	}
	processHostStatus.Lock()
	remaining := len(processHostStatus.entries)
	processHostStatus.Unlock()
	if remaining != 0 {
		t.Fatal("host cache remained after worker stopped")
	}
}

func TestHostStatusOldHandshakeAndDisabledLifecycle(t *testing.T) {
	disabled := false
	for _, tc := range []struct {
		cfg     *config.Config
		enabled bool
	}{
		{&config.Config{Panel: config.PanelConfig{NodeID: 1}}, false},
		{&config.Config{Panel: config.PanelConfig{NodeID: 1}, HostStatus: config.HostStatusConfig{Enabled: &disabled}}, true},
		{&config.Config{Panel: config.PanelConfig{MachineID: 7, NodeID: 1}}, true},
		{&config.Config{Machine: &config.MachineConfig{MachineID: 7}}, true},
	} {
		reporter := &syntheticHostReporter{enabled: tc.enabled}
		service := &Service{cfg: tc.cfg, source: reporter}
		stop := service.startHostStatus(context.Background())
		done := make(chan struct{})
		go func() { stop(); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("worker leaked")
		}
		if reporter.calls.Load() != 0 {
			t.Fatal("old or disabled node sent host telemetry")
		}
	}
}
