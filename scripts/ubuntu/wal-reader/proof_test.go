package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/xpdata/request"
	"google.golang.org/protobuf/encoding/protowire"
)

func queueBytes(t *testing.T, dir, id string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, id))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestOptionalDeliveryProof(t *testing.T) {
	for _, signal := range []string{"logs", "metrics", "traces"} {
		dir, id := fixture(t, signal, "")
		before := queueBytes(t, dir, id)
		normal, err := inspect(dir, []string{id})
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := json.Marshal(normal[0])
		if bytes.Contains(raw, []byte("excluded")) {
			t.Fatal("changed legacy report")
		}
		absent, err := inspect(dir, []string{id + "@0,1,3"})
		if err != nil {
			t.Fatalf("historical ordinals with no surviving keys: %v", err)
		}
		unchanged, _ := json.Marshal(absent[0])
		if !bytes.Equal(raw, unchanged) {
			t.Fatal("absent ordinals altered inventory")
		}
		present, err := inspect(dir, []string{id + "@0,1,2,3"})
		if err != nil {
			t.Fatal(err)
		}
		wrapper, _ := makeRequest(signal)
		batch := fmt.Sprintf("%s\x002.%x.1\x00", id, sha256.Sum256(wrapper))
		remaining := fmt.Sprintf("%s\x004.%x.0\x00", id, sha256.Sum256(wrapper))
		want := fmt.Sprintf(`%s,"excluded":{"ordinals":[2],"items":1,"batchDigest":"%x","remainingDigest":"%x"}}`, raw[:len(raw)-1], sha256.Sum256([]byte(batch)), sha256.Sum256([]byte(remaining)))
		got, _ := json.Marshal(present[0])
		if string(got) != want {
			t.Fatalf("unexpected %s proof", signal)
		}
		if !bytes.Equal(before, queueBytes(t, dir, id)) {
			t.Fatal("inspection changed a file")
		}
	}
}

func TestRefuseAmbiguousOrdinals(t *testing.T) {
	dir, id := fixture(t, "logs", "")
	before := queueBytes(t, dir, id)
	for _, bad := range []string{"", ",", "0,", "1,,2", "2,2", "2,1", "-1", "+2", "2 ", "02", "2.0", "2@2", "4", "5", "9007199254740992"} {
		if _, err := inspect(dir, []string{id + "@" + bad}); err == nil {
			t.Fatalf("accepted invalid selection %q", bad)
		}
	}
	if !bytes.Equal(before, queueBytes(t, dir, id)) {
		t.Fatal("bad request changed database")
	}
}

func orderedFixture(t *testing.T, dir, signal string) (id string, wrapper []byte, count, size int) {
	t.Helper()
	id = "exporter_clickhouse_main_" + signal
	count = 1
	wrapper, size = makeRequest(signal)
	if signal == "logs" {
		data := plog.NewLogs()
		records := data.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
		for _, value := range []string{"one", "two", "three"} {
			records.AppendEmpty().Body().SetStr(value)
		}
		var err error
		wrapper, err = request.MarshalLogs(context.Background(), data)
		if err != nil {
			t.Fatal(err)
		}
		size = (&plog.ProtoMarshaler{}).LogsSize(data)
		count = 3
	}
	db, err := bbolt.Open(filepath.Join(dir, id), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte("default"))
		if err != nil {
			return err
		}
		var encoded, dispatch []byte
		for i, v := range []int{7 * count, 7 * size, 21, 23} {
			encoded = protowire.AppendFixed64(protowire.AppendTag(encoded, protowire.Number(i+1), protowire.Fixed64Type), uint64(v))
		}
		for _, ordinal := range []int{2, 10, 20, 3, 0, 21, 22} {
			if ordinal < 21 {
				dispatch = protowire.AppendFixed64(dispatch, uint64(ordinal))
			}
			if err := b.Put([]byte(strconv.Itoa(ordinal)), wrapper); err != nil {
				return err
			}
		}
		return b.Put([]byte("qmv0"), protowire.AppendBytes(protowire.AppendTag(encoded, 5, protowire.BytesType), dispatch))
	})
	if closeErr := db.Close(); err != nil || closeErr != nil {
		t.Fatal("fixture storage failure")
	}
	return
}

func TestDigestUsesBoltOrderForWholeWrappers(t *testing.T) {
	dir := t.TempDir()
	id, wrapper, count, _ := orderedFixture(t, dir, "logs")
	rows, err := inspect(dir, []string{id + "@0,1,2,10"})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(rows[0])
	var batch, remaining strings.Builder
	batch.WriteString(id + "\x00")
	remaining.WriteString(id + "\x00")
	for _, index := range []int{0, 10, 2} {
		fmt.Fprintf(&batch, "%d.%x.%d\x00", index, sha256.Sum256(wrapper), count)
	}
	for _, index := range []int{20, 21, 22, 3} {
		for pos := 0; pos < count; pos++ {
			fmt.Fprintf(&remaining, "%d.%x.%d\x00", index, sha256.Sum256(wrapper), pos)
		}
	}
	want := fmt.Sprintf(`"excluded":{"ordinals":[0,2,10],"items":9,"batchDigest":"%x","remainingDigest":"%x"}}`, sha256.Sum256([]byte(batch.String())), sha256.Sum256([]byte(remaining.String())))
	if !strings.HasSuffix(string(got), want) {
		t.Fatal("wrong ordering or partial batch")
	}
}

// Make only dispatches, with no unconsumed keys. The last deletion must
// preserve first and next even when both counters become zero.
func dispatchOnly(t *testing.T, dir, signal string, count int) string {
	t.Helper()
	id := "exporter_clickhouse_main_" + signal
	data, size := makeRequest(signal)
	db, err := bbolt.Open(filepath.Join(dir, id), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte("default"))
		if err != nil {
			return err
		}
		var meta, packed []byte
		for i, v := range []int{count, size * count, count, count} {
			meta = protowire.AppendFixed64(protowire.AppendTag(meta, protowire.Number(i+1), protowire.Fixed64Type), uint64(v))
		}
		for i := range count {
			packed = protowire.AppendFixed64(packed, uint64(i))
			if err := b.Put([]byte(strconv.Itoa(i)), data); err != nil {
				return err
			}
		}
		return b.Put([]byte("qmv0"), protowire.AppendBytes(protowire.AppendTag(meta, 5, protowire.BytesType), packed))
	})
	if db.Close() != nil || err != nil {
		t.Fatal("cannot create synthetic queue")
	}
	return id
}

func subset(count int) string {
	selected := make([]string, count)
	for i := range count {
		selected[i] = strconv.Itoa(i)
	}
	return "@" + strings.Join(selected, ",")
}

func TestOrdinalBudgetAcrossQueues(t *testing.T) {
	dir := t.TempDir()
	a, b := dispatchOnly(t, dir, "logs", 33), dispatchOnly(t, dir, "traces", 33)
	if _, err := inspect(dir, []string{a + subset(32), b + subset(32)}); err != nil {
		t.Fatal(err)
	}
	if _, err := inspect(dir, []string{a + subset(33), b + subset(32)}); err == nil {
		t.Fatal("accepted over-budget selection")
	}
}
