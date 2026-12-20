package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/xpdata/request"
	"google.golang.org/protobuf/encoding/protowire"
)

func makeRequest(signal string) ([]byte, int) {
	ctx := context.Background()
	switch signal {
	case "logs":
		logs := plog.NewLogs()
		logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty().Body().SetStr("PRIVATE_TEST_RECORD")
		data, _ := request.MarshalLogs(ctx, logs)
		return data, (&plog.ProtoMarshaler{}).LogsSize(logs)
	case "traces":
		traces := ptrace.NewTraces()
		traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty().SetName("test")
		data, _ := request.MarshalTraces(ctx, traces)
		return data, (&ptrace.ProtoMarshaler{}).TracesSize(traces)
	default:
		metrics := pmetric.NewMetrics()
		metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints().AppendEmpty().SetIntValue(1)
		data, _ := request.MarshalMetrics(ctx, metrics)
		return data, (&pmetric.ProtoMarshaler{}).MetricsSize(metrics)
	}
}

func fixture(t *testing.T, signal string, fault string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	id := "exporter_otlp_http_a_" + signal
	db, err := bbolt.Open(filepath.Join(dir, id), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		bucket, err := tx.CreateBucket([]byte("default"))
		if err != nil {
			return err
		}
		data, size := makeRequest(signal)
		var meta []byte
		for i, value := range []uint64{2, uint64(2 * size), 4, 5} {
			meta = protowire.AppendFixed64(protowire.AppendTag(meta, protowire.Number(i+1), protowire.Fixed64Type), value)
		}
		dispatched := protowire.AppendFixed64(nil, 2)
		if fault == "duplicate" {
			dispatched = append(dispatched, dispatched...)
		}
		meta = protowire.AppendBytes(protowire.AppendTag(meta, 5, protowire.BytesType), dispatched)
		if fault == "unknown" {
			meta = append(meta, 0x30, 0x01)
		}
		if fault == "meta" {
			meta = []byte{0xff}
		}
		if fault != "missing" {
			if err = bucket.Put([]byte("qmv0"), meta); err != nil {
				return err
			}
		}
		if fault == "decode" {
			data = []byte("bad")
		}
		if err = bucket.Put([]byte("2"), data); err != nil {
			return err
		}
		if fault == "gap" {
			return nil
		}
		if fault == "orphan" {
			if err = bucket.Put([]byte("3"), data); err != nil {
				return err
			}
		}
		return bucket.Put([]byte("4"), data)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	return dir, id
}

func TestInventory(t *testing.T) {
	for _, signal := range []string{"logs", "metrics", "traces"} {
		dir, id := fixture(t, signal, "")
		before, _ := os.ReadFile(filepath.Join(dir, id))
		reports, err := inspect(dir, []string{id})
		if err != nil || len(reports) != 1 || reports[0].Pending != 1 ||
			reports[0].Dispatched != 1 || reports[0].Items != 2 || !reports[0].Decodable || len(reports[0].Digest) != 64 {
			t.Fatalf("invalid %s report %v %v", signal, reports, err)
		}
		data, _ := makeRequest(signal)
		wrapper := sha256.Sum256(data)
		ids := fmt.Sprintf("%s\x002.%x.0\x004.%x.0\x00", id, wrapper, wrapper)
		want := fmt.Sprintf("%x", sha256.Sum256([]byte(ids)))
		if reports[0].ItemDigest != want {
			t.Fatal("reader disagrees with the independent journal over physical item IDs")
		}
		after, _ := os.ReadFile(filepath.Join(dir, id))
		if !bytes.Equal(before, after) {
			t.Fatal("reader mutated database")
		}
		if _, err := inspect(dir, []string{"../" + id}); err == nil {
			t.Fatal("accepted path")
		}
		if _, err := inspect(dir, []string{id, id}); err == nil {
			t.Fatal("duplicate identity")
		}
	}
}
func TestHoldOnAmbiguity(t *testing.T) {
	for _, fault := range []string{"gap", "duplicate", "decode", "missing", "meta", "unknown", "orphan"} {
		dir, id := fixture(t, "logs", fault)
		if _, err := inspect(dir, []string{id}); err == nil {
			t.Fatal("accepted fault " + fault)
		}
	}
}
func TestRejectLink(t *testing.T) {
	dir, id := fixture(t, "logs", "")
	other := t.TempDir()
	if err := os.Symlink(filepath.Join(dir, id), filepath.Join(other, id)); err != nil {
		t.Fatal(err)
	}
	if _, err := inspect(other, []string{id}); err == nil {
		t.Fatal("accepted symlink")
	}
}

func TestUnwrittenQueueNeedsIndependentProof(t *testing.T) {
	dir := t.TempDir()
	id := "exporter_otlp_http_a_metrics"
	for _, fault := range []string{"no bucket", "empty metadata", "extra bucket", "empty default bucket"} {
		path := filepath.Join(dir, id)
		db, err := bbolt.Open(path, 0600, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = db.Update(func(tx *bbolt.Tx) error {
			if fault == "no bucket" {
				return nil
			}
			b, err := tx.CreateBucket([]byte("default"))
			if err != nil {
				return err
			}
			switch fault {
			case "empty metadata":
				return b.Put([]byte("qmv0"), []byte{})
			case "extra bucket":
				_, err = tx.CreateBucket([]byte("unexpected"))
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		rows, err := inspect(dir, []string{id})
		if fault == "empty default bucket" {
			if err != nil || len(rows) != 1 || !rows[0].Uninitialized || rows[0].Decodable || rows[0].Items != 0 ||
				rows[0].ItemDigest != fmt.Sprintf("%x", sha256.Sum256([]byte(id+"\x00"))) {
				t.Fatalf("missing uninitialized inventory marker: %v %v", rows, err)
			}
		} else if err == nil {
			t.Fatalf("accepted %s", fault)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
}
