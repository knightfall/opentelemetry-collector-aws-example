// Synthetic durability characterization. Only files created by testing.T.TempDir
// are opened. Use the public exporterhelper and file_storage APIs unchanged.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/filestorage"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/metric/noop"
	trace "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"
)

const queueFile = "exporter_otlp_http_a_logs"
const recordID = "accepted-synthetic-log"

type localHost map[component.ID]component.Component

func (h localHost) GetExtensions() map[component.ID]component.Component { return h }

type store struct {
	storage.Extension
	client *probe
}

func (s *store) GetClient(ctx context.Context, kind component.Kind, id component.ID, signal string) (storage.Client, error) {
	c, err := s.Extension.GetClient(ctx, kind, id, signal)
	if err != nil {
		return nil, err
	}
	s.client.Client = c
	return s.client, nil
}

type probe struct {
	storage.Client
	dir, fault            string
	offer, clean          chan struct{}
	receipts              atomic.Int32
	hit, hadItem, removed atomic.Bool
	interrupted           []byte
}

func (p *probe) Get(ctx context.Context, k string) ([]byte, error) {
	if k == "qmv0" && p.fault == "metadata-read" && p.hit.CompareAndSwap(false, true) {
		return nil, syscall.EIO
	}
	return p.Client.Get(ctx, k)
}
func (p *probe) Batch(ctx context.Context, ops ...*storage.Operation) error {
	if len(ops) == 1 && ops[0].Type == storage.Delete {
		if err := p.Client.Batch(ctx, ops...); err != nil {
			return err
		}
		// Freeze an image at the precise delete-before-requeue boundary.
		image, err := os.ReadFile(filepath.Join(p.dir, queueFile))
		if err != nil {
			return err
		}
		p.interrupted = image
		return nil
	}
	if len(ops) != 2 || ops[0].Type != storage.Set || ops[0].Key != "qmv0" {
		return p.Client.Batch(ctx, ops...)
	}
	switch ops[1].Type {
	case storage.Set:
		if p.fault == "enqueue-full" || p.fault == "unwritable" || p.fault == "requeue-full" {
			p.hit.Store(true)
			if p.fault == "unwritable" {
				return syscall.EROFS
			}
			return syscall.ENOSPC
		}
	case storage.Get:
		<-p.offer
		data, err := p.Client.Get(ctx, ops[1].Key)
		if err != nil {
			return err
		}
		p.hadItem.Store(len(data) > 0)
		switch p.fault {
		case "dispatch-read":
			p.hit.Store(true)
			return syscall.EIO
		case "dispatch-metadata":
			p.hit.Store(true)
			return syscall.ENOSPC
		case "dispatch-decode":
			if err = p.Client.Batch(ctx, ops...); err != nil {
				return err
			}
			p.hit.Store(true)
			ops[1].Value = []byte{0xff} // This dispatch's return value only.
			return nil
		}
	case storage.Delete:
		if err := p.Client.Batch(ctx, ops...); err != nil {
			return err
		}
		after, err := p.Client.Get(ctx, ops[1].Key)
		p.removed.Store(err == nil && len(after) == 0)
		close(p.clean)
		return err
	}
	return p.Client.Batch(ctx, ops...)
}

func checked(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func waitFor(t *testing.T, c <-chan struct{}) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(5 * time.Second):
		t.Fatal("queue checkpoint timeout")
	}
}
func start(t *testing.T, seed []byte, fault string) (*probe, exporter.Logs, func()) {
	t.Helper()
	dir := t.TempDir()
	if len(seed) > 0 {
		checked(t, os.WriteFile(filepath.Join(dir, queueFile), seed, 0600))
	}
	p := &probe{dir: dir, fault: fault, offer: make(chan struct{}), clean: make(chan struct{})}
	ctx := context.Background()
	tele := component.TelemetrySettings{Logger: zap.NewNop(), TracerProvider: trace.NewTracerProvider(), MeterProvider: noop.NewMeterProvider()}
	id := component.MustNewIDWithName("file_storage", "wal")
	factory := filestorage.NewFactory()
	cfg := factory.CreateDefaultConfig().(*filestorage.Config)
	cfg.Directory, cfg.FSync, cfg.Recreate = dir, true, false
	checked(t, cfg.Validate())
	ext, err := factory.Create(ctx, extension.Settings{ID: id, TelemetrySettings: tele}, cfg)
	checked(t, err)
	h := localHost{id: &store{ext.(storage.Extension), p}}
	checked(t, ext.Start(ctx, h))
	q := exporterhelper.QueueBatchConfig{QueueSize: 4194304, NumConsumers: 1, Sizer: exporterhelper.RequestSizerTypeBytes,
		StorageID: configoptional.Some(configstorage.ID(id))}
	set := exporter.Settings{ID: component.MustNewIDWithName("otlp_http", "a"), TelemetrySettings: tele}
	logs, err := exporterhelper.NewLogs(ctx, set, &q, func(_ context.Context, log plog.Logs) error {
		if log.LogRecordCount() != 1 || log.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Body().Str() != recordID {
			return errors.New("record mismatch")
		}
		if fault == "in-flight" {
			data, e := os.ReadFile(filepath.Join(dir, queueFile))
			if e != nil {
				return e
			}
			p.interrupted = data
		}
		p.receipts.Add(1)
		return nil
	}, exporterhelper.WithQueue(configoptional.Some(q)))
	checked(t, err)
	checked(t, logs.Start(ctx, h))
	return p, logs, func() { checked(t, logs.Shutdown(ctx)); checked(t, ext.Shutdown(ctx)) }
}
func offer(t *testing.T, p *probe, q exporter.Logs) error {
	t.Helper()
	logs := plog.NewLogs()
	logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr(recordID)
	err := q.ConsumeLogs(context.Background(), logs)
	close(p.offer)
	return err
}
func TestDurableDispatch(t *testing.T) {
	for _, fault := range []string{"success", "dispatch-read", "dispatch-metadata", "dispatch-decode", "enqueue-full", "unwritable"} {
		t.Run(fault, func(t *testing.T) {
			p, q, stop := start(t, nil, fault)
			err := offer(t, p, q)
			refused := fault == "enqueue-full" || fault == "unwritable"
			if !refused {
				waitFor(t, p.clean)
			}
			stop()
			if (err != nil) != refused || p.hit.Load() != (fault != "success") {
				t.Fatal("missing fault or wrong acceptance")
			}
			if refused {
				if p.receipts.Load() != 0 {
					t.Fatal("unexpected delivery")
				}
				return
			}
			if !p.hadItem.Load() || !p.removed.Load() {
				t.Fatal("unexpected stored item lifecycle")
			}
			row, readErr := readQueue(p.dir, queueFile)
			if fault == "success" {
				if readErr != nil || row.Items != 0 || p.receipts.Load() != 1 {
					t.Fatal("control run failed")
				}
				return
			}
			// This characterizes the pinned build. A future change must be reviewed
			// before updating its production qualification gate.
			if p.receipts.Load() != 0 || readErr != nil || row.Items != 0 || row.Pending != 0 || row.Dispatched != 0 {
				t.Fatalf("re-qualify queue behavior: %d receipts, %d remaining items, read error %v", p.receipts.Load(), row.Items, readErr)
			}
			t.Log("admitted=1 delivered=0 persisted=0 inventory=empty qualification=blocked")
		})
	}
}
func TestRecoveryCopies(t *testing.T) {
	p, q, stop := start(t, nil, "in-flight")
	checked(t, offer(t, p, q))
	waitFor(t, p.clean)
	stop()
	image := p.interrupted
	if len(image) == 0 {
		t.Fatal("empty test image")
	}
	digest := sha256.Sum256(image)
	for _, fault := range []string{"requeue-full", "metadata-read", "restore"} {
		t.Run(fault, func(t *testing.T) {
			a, _, stop := start(t, image, fault)
			close(a.offer)
			if fault == "restore" {
				waitFor(t, a.clean)
			}
			stop()
			if sha256.Sum256(image) != digest {
				t.Fatal("the reference changed")
			}
			if fault == "restore" {
				if a.receipts.Load() != 1 || len(a.interrupted) == 0 {
					t.Fatal("missing restored record")
				}
				interrupted := t.TempDir()
				checked(t, os.WriteFile(filepath.Join(interrupted, queueFile), a.interrupted, 0600))
				if _, err := readQueue(interrupted, queueFile); err == nil {
					t.Fatal("interrupted requeue was certified")
				}
			} else if !a.hit.Load() || a.receipts.Load() != 0 {
				t.Fatal("unexpected recovery response")
			}
		})
	}
}
