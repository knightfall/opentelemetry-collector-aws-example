//go:build integration && reconcile

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog"
)

// Start the verified binary on a private directory and an ephemeral loopback
// port. One exporter consumer keeps the next batch pending behind a held reply.
func overlapCollector(t *testing.T, binary, dir, endpoint string) (*exec.Cmd, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	config := filepath.Join(t.TempDir(), "config.yaml")
	raw := fmt.Sprintf(`extensions:
  file_storage/wal: {directory: "%s", fsync: true, recreate: false}
receivers:
  otlp:
    protocols:
      http: {endpoint: "%s"}
exporters:
  otlp_http/a:
    endpoint: "%s"
    compression: none
    timeout: 30s
    sending_queue:
      enabled: true
      storage: file_storage/wal
      sizer: bytes
      queue_size: 1048576
      num_consumers: 1
service:
  extensions: [file_storage/wal]
  telemetry:
    metrics: {level: none}
  pipelines:
    logs: {receivers: [otlp], exporters: [otlp_http/a]}
`, dir, address, endpoint)
	if err := os.WriteFile(config, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	cmd := exec.CommandContext(ctx, binary, "--config="+config)
	cmd.Env = []string{"AWS_EC2_METADATA_DISABLED=true"}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
	})
	for range 100 {
		c, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if err == nil {
			c.Close()
			return cmd, "http://" + address + "/v1/logs"
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("fixture receiver did not listen")
	return nil, ""
}

// One sink has directly witnessed the first record. The unanswered request
// alone would never be evidence for a production exclusion. This test supplies
// the selection a controller would only derive after independent review.
func TestRealCollectorDeliveredOverlap(t *testing.T) {
	binary := verifiedCollector(t)
	original := t.TempDir()
	received := make(chan string, 8)
	waitFor := func() string {
		t.Helper()
		select {
		case value := <-received:
			return value
		case <-time.After(10 * time.Second):
			t.Fatal("missing synthetic delivery")
		}
		return ""
	}
	hold := make(chan struct{})
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(io.LimitReader(r.Body, 1<<16))
		logs, decodeErr := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(data)
		if err != nil || decodeErr != nil || r.URL.Path != "/v1/logs" || logs.LogRecordCount() != 1 {
			t.Error("unexpected synthetic OTLP payload")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body := logs.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str()
		select {
		case received <- body:
		default:
			t.Error("excess deliveries")
		}
		select {
		case <-hold:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	first, url := overlapCollector(t, binary, original, sink.URL)
	client := http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	defer client.CloseIdleConnections()
	for _, name := range []string{"delivered", "pending"} {
		payload := fmt.Sprintf(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"%s"}}]}]}]}`, name)
		response, err := client.Post(url, "application/json", strings.NewReader(payload))
		if err != nil {
			t.Fatal("fixture post failed")
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatal("ingress refused record")
		}
		if name == "delivered" && waitFor() != name {
			t.Fatal("first sink identity mismatch")
		}
	}
	if err := first.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = first.Wait()
	release()
	if len(received) != 0 {
		t.Fatal("pending request already reached the sink")
	}

	const id = "exporter_otlp_http_a_logs"
	read := func(dir string) []byte {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(dir, id))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	frozen := read(original)
	clone := func() string {
		t.Helper()
		path := t.TempDir()
		if err := os.WriteFile(filepath.Join(path, id), frozen, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	inspection, replay := clone(), clone()
	before, err := readQueue(inspection, id, 0)
	if err != nil || before.Items != 2 || before.Pending != 1 || before.Dispatched != 1 ||
		before.Excluded == nil || before.Excluded.Items != 1 {
		t.Fatal("unexpected first-dispatch inventory")
	}
	input := instructions(t, inspection, id+"@0")
	if err := reconcile(replay, bytes.NewReader(input)); err != nil {
		t.Fatal("clone reconciliation failed")
	}
	pending, err := readQueue(replay, id)
	if err != nil || pending.Items != 1 || pending.Pending != 1 || pending.Dispatched != 0 ||
		pending.ItemDigest != before.Excluded.RemainingDigest {
		t.Fatal("pending identity changed")
	}

	check := func(dir string, want ...string) {
		t.Helper()
		cmd, _ := overlapCollector(t, binary, dir, sink.URL)
		got := make([]string, len(want))
		for i := range got {
			got[i] = waitFor()
		}
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Fatal("reopened collector failed to shut down cleanly")
		}
		slices.Sort(got)
		if !slices.Equal(got, want) || len(received) != 0 {
			t.Fatal("incorrect replay identities")
		}
		empty, err := readQueue(dir, id)
		if err != nil || empty.Items != 0 || empty.Pending != 0 || empty.Dispatched != 0 {
			t.Fatal("queue did not drain")
		}
	}
	check(clone(), "delivered", "pending")
	check(replay, "pending")
	if !bytes.Equal(read(original), frozen) || !bytes.Equal(read(inspection), frozen) {
		t.Fatal("original or inspection bytes changed")
	}
}
