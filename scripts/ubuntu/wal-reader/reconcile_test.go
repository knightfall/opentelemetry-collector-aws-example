//go:build reconcile

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.etcd.io/bbolt"
)

// The synthetic controller copies only approved fields from the read-only
// inventory. No test ever supplies a disk or production path to the CLI.
func instructions(t *testing.T, dir string, args ...string) []byte {
	t.Helper()
	rows, err := inspect(dir, args)
	if err != nil {
		t.Fatal(err)
	}
	var queues []map[string]any
	for _, r := range rows {
		if r.Excluded == nil {
			continue
		}
		queues = append(queues, map[string]any{
			"id": r.ID, "first": r.First, "next": r.Next, "pending": r.Pending,
			"dispatched": r.Dispatched, "items": r.Items, "digest": r.Digest, "excluded": r.Excluded,
		})
	}
	data, err := json.Marshal(map[string]any{"schemaVersion": 1, "queues": queues})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestReconcileSubset(t *testing.T) {
	for _, signal := range []string{"logs", "metrics", "traces"} {
		source := t.TempDir()
		id, wrapper, n, size := orderedFixture(t, source, signal)
		before := queueBytes(t, source, id)
		input := instructions(t, source, id+"@0,2,10")
		report, err := readQueue(source, id, 0, 2, 10)
		if err != nil {
			t.Fatal(err)
		}
		clone := t.TempDir()
		path := filepath.Join(clone, id)
		if err := os.WriteFile(path, before, 0600); err != nil {
			t.Fatal(err)
		}
		if err := reconcile(clone, bytes.NewReader(input)); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, queueBytes(t, source, id)) {
			t.Fatal("source modified")
		}
		after, err := readQueue(clone, id)
		if err != nil || after.First != 21 || after.Next != 23 || after.Pending != 2 || after.Dispatched != 2 ||
			after.Items != uint64(4*n) || after.ItemDigest != report.Excluded.RemainingDigest || after.Digest == report.Digest {
			t.Fatal("wrong projection")
		}
		db, err := bbolt.Open(path, 0, &bbolt.Options{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		err = db.View(func(tx *bbolt.Tx) error {
			b := tx.Bucket([]byte("default"))
			meta, err := parseMetadata(b.Get([]byte("qmv0")))
			if err != nil || !slices.Equal(meta.order, []uint64{20, 3}) || meta.size != uint64(4*size) {
				return invalid
			}
			for _, key := range []string{"3", "20", "21", "22"} {
				if !bytes.Equal(b.Get([]byte(key)), wrapper) {
					return invalid
				}
			}
			for _, key := range []string{"0", "2", "10"} {
				if b.Get([]byte(key)) != nil {
					return invalid
				}
			}
			return nil
		})
		if db.Close() != nil || err != nil {
			t.Fatal("unexpected queue mutation")
		}
		committed := queueBytes(t, clone, id)
		if reconcile(clone, bytes.NewReader(input)) == nil || !bytes.Equal(committed, queueBytes(t, clone, id)) {
			t.Fatal("reused a consumed plan")
		}
	}
}

func TestRejectMalformedReconciliation(t *testing.T) {
	dir := t.TempDir()
	id, _, _, _ := orderedFixture(t, dir, "logs")
	plan := string(instructions(t, dir, id+"@0,2,10"))
	original := queueBytes(t, dir, id)
	for _, change := range [][2]string{
		{"schemaVersion", "wrong"},
		{`"schemaVersion":1`, `"schemaVersion":2`},
		{`"schemaVersion":1`, `"schemaVersion":1,"schemaVersion":1`},
		{`"id":`, `"Id":`},
		{`"first":21`, `"first":21,"first":21`},
		{`,"pending":2`, ""},
		{`"pending":2`, `"pending":null`},
		{`"pending":2`, `"pending":3`},
		{`"items":21`, `"items":22`},
		{`"dispatched":5`, `"dispatched":4`},
		{`"first":21`, `"first":22`},
		{`"next":23`, `"next":24`},
		{`"items":9`, `"items":8`},
		{`"batchDigest":"`, `"batchDigest":"x`},
		{`"remainingDigest":"`, `"remainingDigest":"x`},
		{`"digest":"`, `"digest":"x`},
		{"[0,2,10]", "[null,2,10]"},
		{"[0,2,10]", "[0,10,2]"},
		{"[0,2,10]", "[0,0,10]"},
		{"[0,2,10]", "[0,2,11]"},
		{"[0,2,10]", "[0,2,22]"},
		{"[0,2,10]", "[]"},
		{"[0,2,10]", "[-1]"},
		{"[0,2,10]", "[9007199254740992]"},
		{id, "../" + id},
		{id, id + "@0,2,10"},
	} {
		malformed := strings.Replace(plan, change[0], change[1], 1)
		if malformed == plan || reconcile(dir, strings.NewReader(malformed)) == nil {
			t.Fatalf("accepted malformed %s", change[0])
		}
	}
	for _, bad := range []string{"", plan + "{}", strings.Repeat(" ", 16<<10) + plan, `{"schemaVersion":1,"queues":[]}`} {
		if reconcile(dir, strings.NewReader(bad)) == nil {
			t.Fatal("invalid input accepted")
		}
	}
	if !bytes.Equal(original, queueBytes(t, dir, id)) {
		t.Fatal("a rejected request wrote to storage")
	}
}

func TestAllQueuesValidatedBeforeMutation(t *testing.T) {
	dir := t.TempDir()
	logs, _, _, _ := orderedFixture(t, dir, "logs")
	metrics, _, _, _ := orderedFixture(t, dir, "metrics")
	traces, _, _, _ := orderedFixture(t, dir, "traces")
	input := instructions(t, dir, traces+"@2", metrics, logs+"@10")
	before := queueBytes(t, dir, logs)
	untouched := queueBytes(t, dir, metrics)
	alternate := instructions(t, dir, logs, metrics, traces+"@20")
	if err := reconcile(dir, bytes.NewReader(alternate)); err != nil {
		t.Fatal(err)
	}
	after := queueBytes(t, dir, traces)
	if reconcile(dir, bytes.NewReader(input)) == nil {
		t.Fatal("accepted stale proof")
	}
	if !bytes.Equal(before, queueBytes(t, dir, logs)) || !bytes.Equal(untouched, queueBytes(t, dir, metrics)) || !bytes.Equal(after, queueBytes(t, dir, traces)) {
		t.Fatal("changed an earlier file before checking all proofs")
	}
}

func TestRollbackAfterLogicalPrune(t *testing.T) {
	dir, id := fixture(t, "logs", "")
	input := instructions(t, dir, id+"@2")
	plan, err := readPlan(bytes.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, id)
	before := queueBytes(t, dir, id)
	db, err := bbolt.Open(path, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	stopped := errors.New("interrupted")
	err = db.Update(func(tx *bbolt.Tx) error {
		if err := apply(tx, plan[0]); err != nil {
			return err
		}
		if tx.Bucket([]byte("default")).Get([]byte("2")) != nil {
			return invalid
		}
		return stopped
	})
	if err != stopped || db.Close() != nil || !bytes.Equal(before, queueBytes(t, dir, id)) {
		t.Fatal("partial transaction escaped rollback")
	}
}

func TestRemoveFinalDispatchInEachQueue(t *testing.T) {
	dir := t.TempDir()
	a, b := dispatchOnly(t, dir, "logs", 32), dispatchOnly(t, dir, "traces", 32)
	raw := instructions(t, dir, b+subset(32), a+subset(32))
	if err := reconcile(dir, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	rows, err := inspect(dir, []string{a, b})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if !r.Decodable || r.Uninitialized || r.First != 32 || r.Next != 32 || r.Pending != 0 ||
			r.Items != 0 || r.Dispatched != 0 || r.Excluded != nil {
			t.Fatal("last deletion lost queue identity")
		}
	}
}

func TestInterruptedMultiQueuePlanCannotResume(t *testing.T) {
	dir := t.TempDir()
	a, b := dispatchOnly(t, dir, "logs", 2), dispatchOnly(t, dir, "traces", 2)
	all := instructions(t, dir, a+"@1", b+"@1")
	firstOnly := instructions(t, dir, a+"@1", b)
	if err := reconcile(dir, bytes.NewReader(firstOnly)); err != nil {
		t.Fatal(err)
	}
	first, second := queueBytes(t, dir, a), queueBytes(t, dir, b)
	if reconcile(dir, bytes.NewReader(all)) == nil || !bytes.Equal(first, queueBytes(t, dir, a)) || !bytes.Equal(second, queueBytes(t, dir, b)) {
		t.Fatal("continued a partially changed clone")
	}
}

func TestRecheckProofUnderExclusiveTransaction(t *testing.T) {
	dir, id := fixture(t, "logs", "")
	input := instructions(t, dir, id+"@2")
	plan, err := readPlan(bytes.NewReader(input))
	if err != nil {
		t.Fatal(err)
	}
	before := queueBytes(t, dir, id)
	db, err := bbolt.Open(filepath.Join(dir, id), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"physical", "matched", "remaining"} {
		q := plan[0]
		switch field {
		case "physical":
			q.Digest = strings.Repeat("f", 64)
		case "matched":
			q.Excluded.BatchDigest = strings.Repeat("f", 64)
		case "remaining":
			q.Excluded.RemainingDigest = strings.Repeat("f", 64)
		}
		if err := db.Update(func(tx *bbolt.Tx) error { return apply(tx, q) }); err == nil {
			t.Fatal("accepted stale " + field + " proof")
		}
	}
	if db.Close() != nil || !bytes.Equal(before, queueBytes(t, dir, id)) {
		t.Fatal("stale evidence altered disk")
	}
}

func TestRefuseMissingOrLinkedCloneFiles(t *testing.T) {
	src, id := fixture(t, "logs", "")
	before := queueBytes(t, src, id)
	input := instructions(t, src, id+"@2")
	for _, kind := range []string{"missing", "empty", "symlink", "hardlink"} {
		dir := t.TempDir()
		from, to := filepath.Join(src, id), filepath.Join(dir, id)
		var err error
		switch kind {
		case "empty":
			err = os.WriteFile(to, nil, 0600)
		case "symlink":
			err = os.Symlink(from, to)
		case "hardlink":
			err = os.Link(from, to)
		}
		if err != nil {
			t.Fatal(err)
		}
		if reconcile(dir, bytes.NewReader(input)) == nil {
			t.Fatal("accepted " + kind)
		}
		if !bytes.Equal(before, queueBytes(t, src, id)) {
			t.Fatal("linked file changed")
		}
		if kind == "missing" {
			if _, err := os.Lstat(to); !os.IsNotExist(err) {
				t.Fatal("created a file")
			}
		}
		if kind == "empty" && len(queueBytes(t, dir, id)) > 0 {
			t.Fatal("initialized a file")
		}
	}
}
