package cloudsigma

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudsigma/cloudsigma-sdk-go/cloudsigma"
	"github.com/hashicorp/terraform-plugin-sdk/v2/terraform"
)

func TestRollingCoordinator_SerializesSameGroup(t *testing.T) {
	coord := newRollingCoordinator()
	var active atomic.Int32
	var maxActive atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			release, err := coord.Acquire(context.Background(), "prod-workers")
			if err != nil {
				t.Errorf("worker %d acquire failed: %v", idx, err)
				return
			}
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			active.Add(-1)
			release("node", nil)
		}(i)
	}

	wg.Wait()
	if got := maxActive.Load(); got != 1 {
		t.Fatalf("max concurrent in same rolling group = %d, want 1", got)
	}
}

func TestRollingCoordinator_AllowsDifferentGroupsConcurrently(t *testing.T) {
	coord := newRollingCoordinator()
	entered := make(chan struct{}, 2)
	proceed := make(chan struct{})

	var wg sync.WaitGroup
	for _, group := range []string{"cluster1-nodes", "cluster2-nodes"} {
		wg.Add(1)
		go func(g string) {
			defer wg.Done()
			release, err := coord.Acquire(context.Background(), g)
			if err != nil {
				t.Errorf("group %s acquire failed: %v", g, err)
				return
			}
			entered <- struct{}{}
			<-proceed
			release(g, nil)
		}(group)
	}

	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("different rolling groups blocked each other")
		}
	}
	close(proceed)
	wg.Wait()
}

func TestRollingCoordinator_CircuitBreakerHaltsRemainingPeers(t *testing.T) {
	coord := newRollingCoordinator()

	release1, err := coord.Acquire(context.Background(), "prod-nodes")
	if err != nil {
		t.Fatalf("first acquire failed: %v", err)
	}

	peerErr := make(chan error, 1)
	go func() {
		release2, err := coord.Acquire(context.Background(), "prod-nodes")
		if err == nil {
			release2("cp2", nil)
		}
		peerErr <- err
	}()

	time.Sleep(10 * time.Millisecond)
	release1("talos-prod-cp1", errors.New("etcd health check timed out"))

	err = <-peerErr
	if err == nil {
		t.Fatal("expected second peer to abort after circuit breaker tripped, got nil")
	}
	if !strings.Contains(err.Error(), "talos-prod-cp1") || !strings.Contains(err.Error(), "etcd health check timed out") {
		t.Fatalf("unexpected circuit breaker error: %v", err)
	}

	// Unrelated group must remain healthy.
	releaseOther, err := coord.Acquire(context.Background(), "dev-nodes")
	if err != nil {
		t.Fatalf("unrelated group was unexpectedly halted: %v", err)
	}
	releaseOther("w1", nil)
}

func TestRollingCoordinator_ContextCancelWhileWaiting(t *testing.T) {
	coord := newRollingCoordinator()
	release, err := coord.Acquire(context.Background(), "prod-nodes")
	if err != nil {
		t.Fatal(err)
	}
	defer release("w1", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err = coord.Acquire(ctx, "prod-nodes")
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded error, got %v", err)
	}
}

func TestRollingCoordinator_EmptyGroupIsNoop(t *testing.T) {
	coord := newRollingCoordinator()
	release, err := coord.Acquire(context.Background(), "")
	if err != nil {
		t.Fatalf("empty group acquire failed: %v", err)
	}
	release("srv", errors.New("ignored"))

	release2, err := coord.Acquire(context.Background(), "")
	if err != nil {
		t.Fatalf("second empty group acquire failed: %v", err)
	}
	release2("srv2", nil)
}

func TestRunRestartHook_SuccessAndEnv(t *testing.T) {
	env := serverHookEnv("srv-uuid", "talos-prod-w1", "talos-prod-nodes", map[string]interface{}{
		"private_ip": "10.10.0.13",
	})
	cmd := `test "$CLOUDSIGMA_SERVER_ID" = "srv-uuid" && test "$CLOUDSIGMA_SERVER_NAME" = "talos-prod-w1" && test "$CLOUDSIGMA_ROLLING_GROUP" = "talos-prod-nodes" && test "$CLOUDSIGMA_SERVER_PRIVATE_IP" = "10.10.0.13" && test "$CLOUDSIGMA_RESTART_PHASE" = "pre_restart"`
	if err := runRestartHook(context.Background(), "pre_restart", cmd, env); err != nil {
		t.Fatalf("expected hook to succeed, got %v", err)
	}
}

func TestRunRestartHook_FailureCapturesOutput(t *testing.T) {
	err := runRestartHook(context.Background(), "post_restart", `echo "node not ready" >&2; exit 1`, map[string]string{
		"CLOUDSIGMA_SERVER_NAME": "talos-prod-w1",
	})
	if err == nil {
		t.Fatal("expected hook failure, got nil")
	}
	if !strings.Contains(err.Error(), "post_restart") || !strings.Contains(err.Error(), "node not ready") {
		t.Fatalf("expected error to include phase and stderr output, got: %v", err)
	}
}

func TestRunRestartHook_CancelKillsProcessGroup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()

	start := time.Now()
	// Spawns a descendant process that inherits stdout/stderr; without Setpgid
	// + process-group kill, CombinedOutput would hang until sleep finishes.
	err := runRestartHook(ctx, "pre_restart", `sleep 30 & wait`, map[string]string{
		"CLOUDSIGMA_SERVER_NAME": "talos-prod-w1",
	})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected cancellation error, got nil")
	}
	if elapsed > 3*time.Second {
		t.Fatalf("hook took %s to exit after cancel; descendant likely kept pipe open", elapsed)
	}
}

func TestFilterManagedDrives(t *testing.T) {
	live := []cloudsigma.ServerDrive{
		{Device: "scsi", Drive: &cloudsigma.Drive{UUID: "csi-vol-1"}},
		{Device: "scsi", Drive: &cloudsigma.Drive{UUID: "boot-1"}},
		{Device: "scsi", Drive: &cloudsigma.Drive{UUID: "csi-vol-2"}},
		{Device: "virtio", Drive: &cloudsigma.Drive{UUID: "boot-2"}},
	}
	tracked := []interface{}{
		map[string]interface{}{"uuid": "boot-2", "device": "virtio"},
		map[string]interface{}{"uuid": "boot-1", "device": "scsi"},
	}

	got := filterManagedDrives(live, tracked)
	want := []cloudsigma.ServerDrive{
		{Device: "virtio", Drive: &cloudsigma.Drive{UUID: "boot-2"}},
		{Device: "scsi", Drive: &cloudsigma.Drive{UUID: "boot-1"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("filterManagedDrives() = %#v, want %#v", got, want)
	}
}

func TestIsUnmanagedDrivePrune(t *testing.T) {
	dr := func(uuid, device string) interface{} {
		return map[string]interface{}{"uuid": uuid, "device": device}
	}
	live := []cloudsigma.ServerDrive{
		{BootOrder: 1, Device: "scsi", Drive: &cloudsigma.Drive{UUID: "boot"}},
		{BootOrder: 2, Device: "scsi", Drive: &cloudsigma.Drive{UUID: "data"}},
		{Device: "scsi", Drive: &cloudsigma.Drive{UUID: "csi"}},
		{Device: "scsi", Drive: &cloudsigma.Drive{UUID: "data-no-boot-order"}},
	}
	// Apply that enables ignore_unmanaged_drives: boot_order tells them apart.
	cases := []struct {
		name     string
		old, new []interface{}
		want     bool
	}{
		{"drop_csi", []interface{}{dr("boot", "scsi"), dr("csi", "scsi")}, []interface{}{dr("boot", "scsi")}, true},
		{"drop_only_csi_to_empty", []interface{}{dr("csi", "scsi")}, []interface{}{}, true},
		{"drop_detached", []interface{}{dr("boot", "scsi"), dr("gone", "scsi")}, []interface{}{dr("boot", "scsi")}, true},
		{"drop_managed_data_drive", []interface{}{dr("boot", "scsi"), dr("data", "scsi")}, []interface{}{dr("boot", "scsi")}, false},
		{"reorder", []interface{}{dr("boot", "scsi"), dr("data", "scsi")}, []interface{}{dr("data", "scsi"), dr("boot", "scsi")}, false},
		{"device_change", []interface{}{dr("boot", "scsi")}, []interface{}{dr("boot", "virtio")}, false},
		{"replace_boot", []interface{}{dr("boot", "scsi")}, []interface{}{dr("new", "scsi")}, false},
		{"add_drive", []interface{}{dr("boot", "scsi")}, []interface{}{dr("boot", "scsi"), dr("new", "scsi")}, false},
	}
	for _, tc := range cases {
		if got := isUnmanagedDrivePrune(tc.old, tc.new, live, false); got != tc.want {
			t.Errorf("enabling/%s: isUnmanagedDrivePrune() = %v, want %v", tc.name, got, tc.want)
		}
	}
	// Already enabled: state holds only managed drives, boot_order is not consulted.
	steady := []struct {
		name     string
		old, new []interface{}
		want     bool
	}{
		{"drop_data_without_boot_order", []interface{}{dr("boot", "scsi"), dr("data-no-boot-order", "scsi")}, []interface{}{dr("boot", "scsi")}, false},
		{"drop_detached", []interface{}{dr("boot", "scsi"), dr("gone", "scsi")}, []interface{}{dr("boot", "scsi")}, true},
		{"reorder", []interface{}{dr("boot", "scsi"), dr("data", "scsi")}, []interface{}{dr("data", "scsi"), dr("boot", "scsi")}, false},
	}
	for _, tc := range steady {
		if got := isUnmanagedDrivePrune(tc.old, tc.new, live, true); got != tc.want {
			t.Errorf("steady/%s: isUnmanagedDrivePrune() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMergeUnmanagedDrives_SkipsUnmanagedDevChannels(t *testing.T) {
	live := []byte(`{
		"uuid": "srv-1",
		"drives": [
			{"boot_order": 1, "dev_channel": "0:1", "device": "scsi", "drive": {"uuid": "boot"}},
			{"dev_channel": "0:2", "device": "scsi", "drive": {"uuid": "csi"}}
		]
	}`)
	managed := []cloudsigma.ServerDrive{
		{BootOrder: 1, DevChannel: "0:1", Device: "scsi", Drive: &cloudsigma.Drive{UUID: "boot"}},
		{BootOrder: 2, DevChannel: "0:2", Device: "scsi", Drive: &cloudsigma.Drive{UUID: "data"}},
	}
	oldManaged := []interface{}{map[string]interface{}{"uuid": "boot", "device": "scsi"}}
	merged, err := mergeUnmanagedDrives(live, managed, oldManaged, true)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(merged)
	var got []struct {
		DevChannel string                `json:"dev_channel"`
		Drive      struct{ UUID string } `json:"drive"`
	}
	_ = json.Unmarshal(raw, &got)
	channels := map[string]string{}
	for _, g := range got {
		if prev, dup := channels[g.DevChannel]; dup {
			t.Fatalf("dev_channel %s used by both %s and %s: %s", g.DevChannel, prev, g.Drive.UUID, raw)
		}
		channels[g.DevChannel] = g.Drive.UUID
	}
	if channels["0:1"] != "boot" || channels["0:2"] != "csi" || channels["0:3"] != "data" {
		t.Fatalf("unexpected channels %v", channels)
	}
}

func TestMergeUnmanagedDrives_RenumbersKeptBootOrder(t *testing.T) {
	live := []byte(`{
		"uuid": "srv-1",
		"drives": [
			{"boot_order": 1, "dev_channel": "0:1", "device": "scsi", "drive": {"uuid": "old-boot"}},
			{"boot_order": 5, "dev_channel": "0:2", "device": "scsi", "drive": {"uuid": "ui-b"}},
			{"boot_order": 1, "dev_channel": "0:3", "device": "scsi", "drive": {"uuid": "ui-a"}},
			{"dev_channel": "0:4", "device": "scsi", "drive": {"uuid": "csi"}}
		]
	}`)
	managed := []cloudsigma.ServerDrive{
		{BootOrder: 1, DevChannel: "0:1", Device: "scsi", Drive: &cloudsigma.Drive{UUID: "new-boot"}},
	}
	oldManaged := []interface{}{map[string]interface{}{"uuid": "old-boot", "device": "scsi"}}
	merged, err := mergeUnmanagedDrives(live, managed, oldManaged, true)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(merged)
	var got []struct {
		BootOrder int                   `json:"boot_order"`
		Drive     struct{ UUID string } `json:"drive"`
	}
	_ = json.Unmarshal(raw, &got)
	order := map[string]int{}
	for _, g := range got {
		order[g.Drive.UUID] = g.BootOrder
	}
	want := map[string]int{"new-boot": 1, "ui-a": 2, "ui-b": 3, "csi": 0}
	if !maps.Equal(order, want) {
		t.Fatalf("boot orders = %v, want %v (%s)", order, want, raw)
	}
}

func TestMergeUnmanagedDrives(t *testing.T) {
	live := []byte(`{
		"uuid": "srv-1",
		"drives": [
			{"boot_order": 1, "dev_channel": "0:1", "device": "scsi", "drive": {"uuid": "old-boot"}},
			{"dev_channel": "0:2", "device": "scsi", "drive": {"uuid": "csi-pv-1"}}
		]
	}`)
	managed := []cloudsigma.ServerDrive{
		{BootOrder: 1, DevChannel: "0:1", Device: "scsi", Drive: &cloudsigma.Drive{UUID: "new-boot"}},
	}

	t.Run("steady_state_after_scrub", func(t *testing.T) {
		oldManaged := []interface{}{
			map[string]interface{}{"uuid": "old-boot", "device": "scsi"},
		}
		merged, err := mergeUnmanagedDrives(live, managed, oldManaged, true)
		if err != nil {
			t.Fatalf("mergeUnmanagedDrives() error = %v", err)
		}
		if len(merged) != 2 {
			t.Fatalf("len(merged) = %d, want 2 (new-boot + csi-pv-1)", len(merged))
		}
		raw, _ := json.Marshal(merged)
		s := string(raw)
		if !strings.Contains(s, `"new-boot"`) || !strings.Contains(s, `"csi-pv-1"`) || strings.Contains(s, `"old-boot"`) {
			t.Fatalf("unexpected merged drives JSON: %s", s)
		}
	})

	t.Run("transition_with_stale_csi_in_old_state", func(t *testing.T) {
		// Regression test for H1: even if old state still carried csi-pv-1 from
		// before ignore_unmanaged_drives was enabled, a simultaneous boot-drive
		// update must NOT drop csi-pv-1 (which has no boot_order).
		oldManagedWithStaleCSI := []interface{}{
			map[string]interface{}{"uuid": "old-boot", "device": "scsi"},
			map[string]interface{}{"uuid": "csi-pv-1", "device": "scsi"},
		}
		merged, err := mergeUnmanagedDrives(live, managed, oldManagedWithStaleCSI, false)
		if err != nil {
			t.Fatalf("mergeUnmanagedDrives() error = %v", err)
		}
		if len(merged) != 2 {
			t.Fatalf("len(merged) = %d, want 2 (new-boot + csi-pv-1)", len(merged))
		}
		raw, _ := json.Marshal(merged)
		s := string(raw)
		if !strings.Contains(s, `"new-boot"`) || !strings.Contains(s, `"csi-pv-1"`) || strings.Contains(s, `"old-boot"`) {
			t.Fatalf("stale CSI drive was detached during transition: %s", s)
		}
	})
}

// TestIgnoreUnmanagedDrives_MigrationAndRefresh exercises the full SDKv2
// Diff -> Apply (Update) -> Refresh (Read) lifecycle against a mock CloudSigma
// HTTP server to prevent regressions on C1 and H1.
func TestIgnoreUnmanagedDrives_MigrationAndRefresh(t *testing.T) {
	var putCalls atomic.Int32
	var actionCalls atomic.Int32
	var liveJSON atomic.Value
	liveJSON.Store(`{
		"uuid": "srv-1",
		"name": "talos-prod-w1",
		"status": "running",
		"cpu": 4000,
		"mem": 8589934592,
		"smp": 2,
		"vnc_password": "secret",
		"meta": {"managed_by": "terraform", "private_ip": "10.10.0.13"},
		"nics": [{"mac": "22:aa:00:00:00:13", "vlan": {"uuid": "vlan-1"}}],
		"drives": [
			{"boot_order": 1, "dev_channel": "0:1", "device": "scsi", "drive": {"uuid": "boot-1"}},
			{"dev_channel": "0:2", "device": "scsi", "drive": {"uuid": "csi-pv-1"}}
		],
		"tags": [],
		"epcs": []
	}`)

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/servers/srv-1/":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(liveJSON.Load().(string)))
		case r.Method == http.MethodPut:
			putCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/action/"):
			actionCalls.Add(1)
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected HTTP request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	baseURL, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			cloned := req.Clone(req.Context())
			cloned.URL.Scheme = baseURL.Scheme
			cloned.URL.Host = baseURL.Host
			cloned.URL.Path = strings.TrimPrefix(cloned.URL.Path, "/api/2.0")
			return ts.Client().Transport.RoundTrip(cloned)
		}),
	}
	client := cloudsigma.NewClient(
		cloudsigma.NewTokenCredentialsProvider("test-token"),
		cloudsigma.WithHTTPClient(httpClient),
	)

	pc := &providerClient{client: client, rolling: newRollingCoordinator()}
	res := resourceCloudSigmaServer()

	// Prior state from before ignore_unmanaged_drives existed: contains BOTH
	// boot-1 and hot-plugged csi-pv-1.
	priorState := &terraform.InstanceState{
		ID: "srv-1",
		Attributes: map[string]string{
			"id":                      "srv-1",
			"name":                    "talos-prod-w1",
			"cpu":                     "4000",
			"memory":                  "8589934592",
			"smp":                     "2",
			"vnc_password":            "secret",
			"ignore_unmanaged_drives": "false",
			"drive.#":                 "2",
			"drive.0.uuid":            "boot-1",
			"drive.0.device":          "scsi",
			"drive.1.uuid":            "csi-pv-1",
			"drive.1.device":          "scsi",
			"network.#":               "1",
			"network.0.vlan_uuid":     "vlan-1",
			"network.0.mac":           "22:aa:00:00:00:13",
			"meta.%":                  "2",
			"meta.managed_by":         "terraform",
			"meta.private_ip":         "10.10.0.13",
		},
	}

	cfg := terraform.NewResourceConfigRaw(map[string]interface{}{
		"name":                    "talos-prod-w1",
		"cpu":                     4000,
		"memory":                  8589934592,
		"vnc_password":            "secret",
		"ignore_unmanaged_drives": true,
		"rolling_group":           "talos-prod-nodes",
		"drive": []interface{}{
			map[string]interface{}{"uuid": "boot-1", "device": "scsi"},
		},
		"network": []interface{}{
			map[string]interface{}{"vlan_uuid": "vlan-1"},
		},
		"meta": map[string]interface{}{
			"managed_by": "terraform",
			"private_ip": "10.10.0.13",
		},
	})

	// 1. Diff MUST succeed (C1 regression check — previously errored on diff.Clear("drive")).
	diff, err := res.Diff(context.Background(), priorState, cfg, pc)
	if err != nil {
		t.Fatalf("Diff failed on migration from ignore_unmanaged_drives=false -> true: %v", err)
	}
	if diff == nil || diff.Empty() {
		t.Fatal("expected non-empty migration diff")
	}

	// 2. Apply (Update) MUST NOT send any PUT or stop/start, and MUST scrub csi-pv-1 out of state (H1).
	newState, diags := res.Apply(context.Background(), priorState, diff, pc)
	if diags.HasError() {
		t.Fatalf("Apply failed: %v", diags)
	}
	if putCalls.Load() != 0 || actionCalls.Load() != 0 {
		t.Fatalf("migration apply sent unexpected API mutations: puts=%d actions=%d", putCalls.Load(), actionCalls.Load())
	}
	if got := newState.Attributes["drive.#"]; got != "1" {
		t.Fatalf("post-migration state drive.# = %q, want 1 (csi-pv-1 must be scrubbed)", got)
	}
	if got := newState.Attributes["drive.0.uuid"]; got != "boot-1" {
		t.Fatalf("post-migration state drive.0.uuid = %q, want boot-1", got)
	}

	// 3. Subsequent Refresh when a SECOND CSI PV attaches MUST keep drive.# == 1 (zero drift!).
	liveJSON.Store(`{
		"uuid": "srv-1",
		"name": "talos-prod-w1",
		"status": "running",
		"cpu": 4000,
		"mem": 8589934592,
		"smp": 2,
		"vnc_password": "secret",
		"meta": {"managed_by": "terraform", "private_ip": "10.10.0.13"},
		"nics": [{"mac": "22:aa:00:00:00:13", "vlan": {"uuid": "vlan-1"}}],
		"drives": [
			{"boot_order": 1, "dev_channel": "0:1", "device": "scsi", "drive": {"uuid": "boot-1"}},
			{"dev_channel": "0:2", "device": "scsi", "drive": {"uuid": "csi-pv-1"}},
			{"dev_channel": "0:3", "device": "scsi", "drive": {"uuid": "csi-pv-2"}}
		],
		"tags": [],
		"epcs": []
	}`)

	refreshed, diags := res.RefreshWithoutUpgrade(context.Background(), newState, pc)
	if diags.HasError() {
		t.Fatalf("Refresh failed: %v", diags)
	}
	if got := refreshed.Attributes["drive.#"]; got != "1" {
		t.Fatalf("post-refresh drive.# = %q, want 1 (CSI PVs must not re-enter state)", got)
	}
	diff2, err := res.Diff(context.Background(), refreshed, cfg, pc)
	if err != nil {
		t.Fatalf("second Diff failed: %v", err)
	}
	if diff2 != nil && !diff2.Empty() {
		t.Fatalf("expected empty diff after refresh with new CSI PV attached, got: %v", diff2)
	}

	// 4. With no drive blocks at all, refresh must keep state empty instead of
	// pulling in every live drive (which the next apply would detach).
	noDrives := newState.DeepCopy()
	noDrives.Attributes["drive.#"] = "0"
	delete(noDrives.Attributes, "drive.0.uuid")
	delete(noDrives.Attributes, "drive.0.device")
	refreshed, diags = res.RefreshWithoutUpgrade(context.Background(), noDrives, pc)
	if diags.HasError() {
		t.Fatalf("Refresh failed: %v", diags)
	}
	if got := refreshed.Attributes["drive.#"]; got != "0" {
		t.Fatalf("refresh without drive blocks: drive.# = %q, want 0", got)
	}
}

// TestDriveResize_FailedWaitRestartsServers: a resize that fails after the
// mounted server was stopped must start it again, not leave it down.
func TestDriveResize_FailedWaitRestartsServers(t *testing.T) {
	var status atomic.Value
	status.Store("running")
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/servers/srv-1/":
			_, _ = w.Write([]byte(`{"uuid": "srv-1", "name": "w1", "status": "` + status.Load().(string) + `", "meta": {}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/servers/srv-1/action/":
			do := r.URL.Query().Get("do")
			if do == "stop" {
				status.Store("stopped")
			} else {
				status.Store("running")
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"action": "` + do + `", "result": "success", "uuid": "srv-1"}`))
		case r.Method == http.MethodPut && r.URL.Path == "/drives/drv-1/":
			_, _ = w.Write([]byte(`{"uuid": "drv-1", "status": "resizing"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/drives/drv-1/":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			t.Errorf("unexpected HTTP request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()
	baseURL, _ := url.Parse(ts.URL)
	client := cloudsigma.NewClient(
		cloudsigma.NewTokenCredentialsProvider("test-token"),
		cloudsigma.WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			cloned := req.Clone(req.Context())
			cloned.URL.Scheme, cloned.URL.Host = baseURL.Scheme, baseURL.Host
			cloned.URL.Path = strings.TrimPrefix(cloned.URL.Path, "/api/2.0")
			return ts.Client().Transport.RoundTrip(cloned)
		})}),
	)
	pc := &providerClient{client: client, rolling: newRollingCoordinator()}
	res := resourceCloudSigmaDrive()

	prior := &terraform.InstanceState{ID: "drv-1", Attributes: map[string]string{
		"id": "drv-1", "name": "data", "media": "disk", "size": "10737418240", "storage_type": "dssd",
		"mounted_on.#": "1", "mounted_on.0.uuid": "srv-1", "mounted_on.0.resource_uri": "/api/2.0/servers/srv-1/",
	}}
	cfg := terraform.NewResourceConfigRaw(map[string]interface{}{
		"name": "data", "media": "disk", "size": 21474836480,
	})
	diff, err := res.Diff(context.Background(), prior, cfg, pc)
	if err != nil {
		t.Fatal(err)
	}
	_, diags := res.Apply(context.Background(), prior, diff, pc)
	if !diags.HasError() {
		t.Fatal("expected the resize wait to fail")
	}
	if len(diags) != 1 || !strings.Contains(diags[0].Summary, "to be updated") {
		t.Fatalf("want only the resize wait error, got %v", diags)
	}
	if got := status.Load().(string); got != "running" {
		t.Fatalf("server status after failed resize = %q, want running", got)
	}
}

func TestDriveResize_LeavesStoppedServerStopped(t *testing.T) {
	var started atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/servers/srv-1/":
			_, _ = w.Write([]byte(`{"uuid": "srv-1", "name": "w1", "status": "stopped", "meta": {}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/servers/srv-1/action/":
			if r.URL.Query().Get("do") == "start" {
				started.Store(true)
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"result": "success", "uuid": "srv-1"}`))
		case r.Method == http.MethodPut && r.URL.Path == "/drives/drv-1/":
			_, _ = w.Write([]byte(`{"uuid": "drv-1", "status": "resizing"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/drives/drv-1/":
			_, _ = w.Write([]byte(`{"uuid": "drv-1", "name": "data", "media": "disk", "size": 21474836480, "status": "mounted"}`))
		default:
			t.Errorf("unexpected HTTP request: %s %s", r.Method, r.URL.String())
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()
	baseURL, _ := url.Parse(ts.URL)
	client := cloudsigma.NewClient(
		cloudsigma.NewTokenCredentialsProvider("test-token"),
		cloudsigma.WithHTTPClient(&http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			cloned := req.Clone(req.Context())
			cloned.URL.Scheme, cloned.URL.Host = baseURL.Scheme, baseURL.Host
			cloned.URL.Path = strings.TrimPrefix(cloned.URL.Path, "/api/2.0")
			return ts.Client().Transport.RoundTrip(cloned)
		})}),
	)
	pc := &providerClient{client: client, rolling: newRollingCoordinator()}
	res := resourceCloudSigmaDrive()

	marker := filepath.Join(t.TempDir(), "post-ran")
	prior := &terraform.InstanceState{ID: "drv-1", Attributes: map[string]string{
		"id": "drv-1", "name": "data", "media": "disk", "size": "10737418240", "storage_type": "dssd",
		"mounted_on.#": "1", "mounted_on.0.uuid": "srv-1", "mounted_on.0.resource_uri": "/api/2.0/servers/srv-1/",
	}}
	cfg := terraform.NewResourceConfigRaw(map[string]interface{}{
		"name": "data", "media": "disk", "size": 21474836480,
		"post_restart_command": "touch " + marker,
	})
	diff, err := res.Diff(context.Background(), prior, cfg, pc)
	if err != nil {
		t.Fatal(err)
	}
	if _, diags := res.Apply(context.Background(), prior, diff, pc); diags.HasError() {
		t.Fatalf("apply: %v", diags)
	}
	if started.Load() {
		t.Fatal("resize started a server that was stopped before the update")
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("post_restart_command ran for a server that was never stopped by the update")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestServerLocks_SerializesOverlappingServers: a second resize touching a
// server already locked waits for the first, and gives up when ctx ends.
func TestServerLocks_SerializesOverlappingServers(t *testing.T) {
	var locks serverLocks
	unlock, err := locks.lockAll(context.Background(), []string{"srv-b", "srv-a", "srv-a"})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := locks.lockAll(ctx, []string{"srv-c", "srv-a"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("overlapping lockAll err = %v, want deadline exceeded", err)
	}
	// The failed call must not keep srv-c locked.
	unlockC, err := locks.lockAll(context.Background(), []string{"srv-c"})
	if err != nil {
		t.Fatal(err)
	}
	unlockC()

	unlock()
	unlockA, err := locks.lockAll(context.Background(), []string{"srv-a"})
	if err != nil {
		t.Fatalf("lockAll after unlock: %v", err)
	}
	unlockA()
}

// TestFilterManagedDrives_LiveBootOrderWins: a boot order swapped outside
// Terraform must reach state, so the plan shows it as drift.
func TestFilterManagedDrives_LiveBootOrderWins(t *testing.T) {
	live := []cloudsigma.ServerDrive{
		{BootOrder: 2, Drive: &cloudsigma.Drive{UUID: "boot"}},
		{BootOrder: 1, Drive: &cloudsigma.Drive{UUID: "data"}},
		{Drive: &cloudsigma.Drive{UUID: "no-order"}},
	}
	tracked := []interface{}{
		map[string]interface{}{"uuid": "no-order"},
		map[string]interface{}{"uuid": "boot"},
		map[string]interface{}{"uuid": "data"},
	}
	var got []string
	for _, dr := range filterManagedDrives(live, tracked) {
		got = append(got, dr.Drive.UUID)
	}
	if want := []string{"data", "boot", "no-order"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// TestRollingCoordinator_CancelledCtxNeverTakesSlot: a free slot must not win
// over an expired ctx, and the refusal must leave the slot free.
func TestRollingCoordinator_CancelledCtxNeverTakesSlot(t *testing.T) {
	coord := newRollingCoordinator()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for i := 0; i < 200; i++ { // select picks randomly; repeat to hit both cases
		if _, err := coord.Acquire(ctx, "g"); !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire with cancelled ctx: err = %v", err)
		}
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	release, err := coord.Acquire(ctx2, "g")
	if err != nil {
		t.Fatalf("slot leaked by cancelled Acquire: %v", err)
	}
	release("m", nil)
}

// TestRunRestartHook_InheritedVarsDropped: an unset hook variable must not
// leak in from the provider's own environment.
func TestRunRestartHook_InheritedVarsDropped(t *testing.T) {
	t.Setenv("CLOUDSIGMA_SERVER_PRIVATE_IP", "10.9.9.9")
	env := serverHookEnv("id", "n", "g", nil)
	if err := runRestartHook(context.Background(), "pre_restart", `test -z "$CLOUDSIGMA_SERVER_PRIVATE_IP"`, env); err != nil {
		t.Fatalf("inherited CLOUDSIGMA_SERVER_PRIVATE_IP reached the hook: %v", err)
	}
}
