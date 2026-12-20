//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func verifiedCollector(t *testing.T) string {
	t.Helper()
	collector := os.Getenv("OTELCOL_BINARY")
	source, err := os.Open(collector)
	if err != nil {
		t.Fatal("OTELCOL_BINARY must identify the verified Contrib release")
	}
	digest := sha256.New()
	if _, err = io.Copy(digest, source); err != nil {
		t.Fatal("binary read failed")
	}
	source.Close()
	if fmt.Sprintf("%x", digest.Sum(nil)) != "febca994f386b476fc8548931f7b0fc1947a6b4f112496af029de0db37d37cc5" {
		t.Fatal("unexpected binary")
	}
	return collector
}

// Create the stores using the reviewed binary itself. Hold local exports open
// and interrupt only this disposable child after all, one or no signals arrive.
func TestRealCollectorCrashCopy(t *testing.T) {
	collector := verifiedCollector(t)
	for _, inputs := range []int{3, 1, 0} {
		t.Run(fmt.Sprintf("%d-signals", inputs), func(t *testing.T) {
			inspectCrashCopy(t, collector, inputs)
		})
	}
}

func inspectCrashCopy(t *testing.T, collector string, inputs int) {
	t.Helper()
	bind := func() net.Listener {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return listener
	}
	sink, receiver, scrape := bind(), bind(), bind()
	defer sink.Close()
	address := receiver.Addr().String()
	metrics := scrape.Addr().String()
	metricsPort := scrape.Addr().(*net.TCPAddr).Port
	receiver.Close()
	scrape.Close()
	dir := t.TempDir()
	config := filepath.Join(t.TempDir(), "config.yaml")
	contents := fmt.Sprintf(`extensions:
  file_storage/wal: { directory: "%s", create_directory: false, fsync: true, recreate: false }
receivers:
  otlp:
    protocols:
      http:
        endpoint: "%s"
exporters:
  otlp_http/a:
    endpoint: "http://%s"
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
    metrics:
      level: normal
      readers:
        - pull:
            exporter:
              prometheus: { host: "127.0.0.1", port: %d }
  pipelines:
    traces: { receivers: [otlp], exporters: [otlp_http/a] }
    metrics: { receivers: [otlp], exporters: [otlp_http/a] }
    logs: { receivers: [otlp], exporters: [otlp_http/a] }
`, dir, address, sink.Addr().String(), metricsPort)
	if err := os.WriteFile(config, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, collector, "--config="+config)
	cmd.Env = []string{"AWS_EC2_METADATA_DISABLED=true"}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	client := http.Client{Timeout: time.Second, Transport: &http.Transport{Proxy: nil}}
	observe := func(active bool) {
		t.Helper()
		for range 100 {
			resp, err := client.Get("http://" + metrics + "/metrics")
			if err != nil {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusOK {
				t.Fatal("scrape failed")
			}
			names := map[string]int{}
			for _, line := range strings.Split(string(data), "\n") {
				if !strings.HasPrefix(line, "otelcol_") {
					continue
				}
				name := strings.Fields(strings.SplitN(line, "{", 2)[0])[0]
				if strings.HasPrefix(name, "otelcol_exporter_") &&
					(!strings.Contains(line, `exporter="otlp_http/a"`) ||
						!strings.Contains(line, `data_type="`)) {
					continue
				}
				names[name]++
			}
			if names["otelcol_process_uptime"] != 1 ||
				names["otelcol_exporter_queue_size"] != 3 || names["otelcol_exporter_queue_capacity"] != 3 {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			if !active && (names["otelcol_exporter_in_flight_requests"] != 0 ||
				names["otelcol_receiver_accepted_log_records"] != 0) {
				t.Fatal("unexpected idle metrics")
			}
			if active && (names["otelcol_exporter_in_flight_requests"] != inputs ||
				names["otelcol_receiver_accepted_log_records"] == 0 ||
				(inputs == 3 && (names["otelcol_receiver_accepted_metric_points"] == 0 ||
					names["otelcol_receiver_accepted_spans"] == 0))) {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			t.Logf("active=%v queue_size=%d capacity=%d in_flight=%d", active, names["otelcol_exporter_queue_size"],
				names["otelcol_exporter_queue_capacity"], names["otelcol_exporter_in_flight_requests"])
			return
		}
		t.Fatal("runtime metrics unavailable or incompatible")
	}
	observe(false)
	var ids []string
	for signal, data := range map[string]string{
		"logs":    `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"body":{"stringValue":"synthetic"}},{"body":{"stringValue":"second"}}]}]}]}`,
		"traces":  `{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"01010101010101010101010101010101","spanId":"0101010101010101","name":"fixture"}]}]}]}`,
		"metrics": `{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"test","gauge":{"dataPoints":[{"asInt":"1"}]}}]}]}]}`,
	} {
		ids = append(ids, "exporter_otlp_http_a_"+signal)
		if inputs == 0 || (inputs == 1 && signal != "logs") {
			continue
		}
		accepted := false
		for range 100 {
			resp, err := client.Post("http://"+address+"/v1/"+signal, "application/json", strings.NewReader(data))
			if err == nil {
				resp.Body.Close()
				accepted = resp.StatusCode == 200
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !accepted {
			t.Fatal("Collector did not accept " + signal)
		}
	}
	if inputs > 0 {
		observe(true)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	reports, err := inspect(dir, ids)
	if err != nil || len(reports) != 3 {
		t.Fatal("real inventory incompatible")
	}
	for _, r := range reports {
		if inputs == 0 || (inputs == 1 && !strings.HasSuffix(r.ID, "_logs")) {
			if !r.Uninitialized || r.Decodable || r.Items != 0 || r.Pending != 0 || r.Dispatched != 0 {
				t.Fatal("unused queue was not isolated for journal verification")
			}
			continue
		}
		items := uint64(1)
		if r.ID == "exporter_otlp_http_a_logs" {
			items = 2
		}
		if r.Pending+uint64(r.Dispatched) != 1 || r.Items != items || !r.Decodable {
			t.Fatal("missing accepted work")
		}
	}
}
