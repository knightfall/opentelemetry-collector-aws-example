//go:build reconcile

// Separate replay-clone helper. The host verifies the snapshot, replay grant,
// mount identity and isolation before exposing this one writable filesystem.
package main

import (
	"bytes"
	"encoding/json"
	"encoding/json/jsontext"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"syscall"
	"time"

	"go.etcd.io/bbolt"
	"google.golang.org/protobuf/encoding/protowire"
)

const maxPlan = 16 << 10

var digestHex = regexp.MustCompile("^[a-f0-9]{64}$")

type instruction struct {
	ID         string    `json:"id"`
	First      uint64    `json:"first"`
	Next       uint64    `json:"next"`
	Pending    uint64    `json:"pending"`
	Dispatched int       `json:"dispatched"`
	Items      uint64    `json:"items"`
	Digest     string    `json:"digest"`
	Excluded   exclusion `json:"excluded"`
}

func readPlan(in io.Reader) ([]instruction, error) {
	raw, err := io.ReadAll(io.LimitReader(in, maxPlan+1))
	var plan struct {
		SchemaVersion int           `json:"schemaVersion"`
		Queues        []instruction `json:"queues"`
	}
	if err != nil || len(raw) > maxPlan || json.Unmarshal(raw, &plan) != nil ||
		plan.SchemaVersion != 1 || len(plan.Queues) < 1 || len(plan.Queues) > 9 {
		return nil, invalid
	}
	// The exact schema includes zero-valued fields. Round-trip equality after
	// object-key ordering rejects nulls, unknown/omitted and duplicate fields.
	encoded, err := json.Marshal(plan)
	original, expected := jsontext.Value(raw), jsontext.Value(encoded)
	if err != nil || original.Format(jsontext.ReorderRawObjects(true)) != nil ||
		expected.Format(jsontext.ReorderRawObjects(true)) != nil || !bytes.Equal(original, expected) {
		return nil, invalid
	}
	total := 0
	for i, q := range plan.Queues {
		e := q.Excluded
		total += len(e.Ordinals)
		if !name.MatchString(q.ID) || (i > 0 && q.ID <= plan.Queues[i-1].ID) ||
			q.First > q.Next || q.Next > maxSafe || q.Pending != q.Next-q.First ||
			q.Dispatched <= 0 || uint64(q.Dispatched) > q.First || q.Items > maxSafe ||
			total > maxOrdinals || len(e.Ordinals) == 0 || len(e.Ordinals) > q.Dispatched ||
			e.Items < uint64(len(e.Ordinals)) || e.Items > q.Items ||
			q.Items-e.Items < q.Pending+uint64(q.Dispatched-len(e.Ordinals)) ||
			!digestHex.MatchString(q.Digest) || !digestHex.MatchString(e.BatchDigest) ||
			!digestHex.MatchString(e.RemainingDigest) {
			return nil, invalid
		}
		for j, idx := range e.Ordinals {
			if idx >= q.First || (j > 0 && idx <= e.Ordinals[j-1]) {
				return nil, invalid
			}
		}
	}
	return plan.Queues, nil
}

func (q instruction) matches(r report) bool {
	e := r.Excluded
	return r.Decodable && r.ID == q.ID && r.First == q.First && r.Next == q.Next &&
		r.Pending == q.Pending && r.Dispatched == q.Dispatched && r.Items == q.Items &&
		r.Digest == q.Digest && e != nil && e.Items == q.Excluded.Items &&
		e.BatchDigest == q.Excluded.BatchDigest && e.RemainingDigest == q.Excluded.RemainingDigest &&
		slices.Equal(e.Ordinals, q.Excluded.Ordinals)
}

// Preserve read/write indices and the order of unresolved dispatches. The
// counters use decoded OTLP item and byte sizes, never wrapper byte lengths.
func encodeMetadata(m metadata) []byte {
	var data, packed []byte
	for i, value := range []uint64{m.items, m.size, m.read, m.write} {
		if value != 0 {
			data = protowire.AppendFixed64(protowire.AppendTag(data, protowire.Number(i+1), protowire.Fixed64Type), value)
		}
	}
	for _, idx := range m.order {
		if m.dispatched[idx] {
			packed = protowire.AppendFixed64(packed, idx)
		}
	}
	if len(packed) > 0 {
		data = protowire.AppendBytes(protowire.AppendTag(data, 5, protowire.BytesType), packed)
	}
	return data
}

func apply(tx *bbolt.Tx, q instruction) error {
	if err := checkPages(tx); err != nil {
		return err
	}
	before, err := scanQueue(tx, q.ID, q.Excluded.Ordinals)
	if err != nil || !q.matches(before.report) {
		return invalid
	}
	b := tx.Bucket([]byte("default"))
	meta := before.meta
	for _, idx := range q.Excluded.Ordinals {
		if !meta.dispatched[idx] || b.Delete(strconv.AppendUint(nil, idx, 10)) != nil {
			return invalid
		}
		delete(meta.dispatched, idx)
	}
	meta.items -= q.Excluded.Items
	meta.size -= before.removedBytes
	if err := b.Put([]byte("qmv0"), encodeMetadata(meta)); err != nil {
		return invalid
	}
	// Verify the modified view before bbolt is permitted to commit it.
	after, err := scanQueue(tx, q.ID, nil)
	if err != nil || !after.Decodable || after.First != q.First || after.Next != q.Next ||
		after.Pending != q.Pending || after.Dispatched != q.Dispatched-len(q.Excluded.Ordinals) ||
		after.Items != meta.items || after.meta.size != meta.size || after.ItemDigest != q.Excluded.RemainingDigest {
		return invalid
	}
	return nil
}

func rewrite(dir string, original syscall.Stat_t, q instruction) (err error) {
	db, err := bbolt.Open(filepath.Join(dir, q.ID), 0, &bbolt.Options{
		Timeout: time.Second,
		// Suppress bbolt's optional freelist conversion transaction on open.
		// The sole authorized update below uses ordinary synced commits.
		NoFreelistSync: true,
		OpenFile: func(path string, _ int, _ os.FileMode) (*os.File, error) {
			f, err := openExisting(path, os.O_RDWR)
			if err != nil {
				return nil, invalid
			}
			var st syscall.Stat_t
			if syscall.Fstat(int(f.Fd()), &st) != nil || st.Dev != original.Dev ||
				st.Ino != original.Ino || st.Uid != uint32(os.Geteuid()) {
				f.Close()
				return nil, invalid
			}
			return f, nil
		},
	})
	if err != nil {
		return invalid
	}
	defer func() {
		if db.Close() != nil {
			err = invalid
		}
	}()
	db.NoFreelistSync = false
	return db.Update(func(tx *bbolt.Tx) error { return apply(tx, q) })
}

func reconcile(dir string, in io.Reader) error {
	plan, err := readPlan(in)
	if err != nil {
		return invalid
	}
	files, err := queueFiles(dir)
	if err != nil {
		return invalid
	}
	var root syscall.Stat_t
	if syscall.Lstat(dir, &root) != nil || root.Mode&syscall.S_IFMT != syscall.S_IFDIR {
		return invalid
	}
	// Validate every approved queue read-only before the first mutation.
	// Keep one database open at a time. Cross-file commits are not atomic.
	identities := make([]syscall.Stat_t, len(plan))
	for i, q := range plan {
		info := &identities[i]
		if !files[q.ID] || syscall.Lstat(filepath.Join(dir, q.ID), info) != nil ||
			info.Dev != root.Dev || info.Uid != uint32(os.Geteuid()) {
			return invalid
		}
		r, err := readQueue(dir, q.ID, q.Excluded.Ordinals...)
		if err != nil || !q.matches(r) {
			return invalid
		}
	}
	for i, q := range plan {
		if rewrite(dir, identities[i], q) != nil {
			return invalid
		}
	}
	return nil
}

func main() {
	defer func() {
		if recover() != nil {
			os.Exit(1)
		}
	}()
	var fs syscall.Statfs_t
	var parent, mount syscall.Stat_t
	if len(os.Args) != 1 || os.Getuid() != 981 || os.Geteuid() != 981 ||
		syscall.Statfs(wal, &fs) != nil || fs.Type != 0x58465342 || fs.Flags&1 != 0 ||
		syscall.Lstat(wal, &mount) != nil || syscall.Stat(filepath.Dir(wal), &parent) != nil ||
		mount.Dev == parent.Dev || reconcile(wal, os.Stdin) != nil {
		os.Exit(1)
	}
	if _, err := io.WriteString(os.Stdout, "RECONCILED\n"); err != nil {
		os.Exit(1)
	}
}
