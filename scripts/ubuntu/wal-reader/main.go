// Read-only inspection for Contrib v0.167.0, file_storage layout 1.
// This binary never mounts, repairs, initializes or writes a database.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/xpdata/request"
	"google.golang.org/protobuf/encoding/protowire"
)

const wal = "/var/lib/otelcol/wal"
const maxSafe = 1<<53 - 1

var invalid = errors.New("invalid or incomplete queue")
var name = regexp.MustCompile("^exporter_(clickhouse_main|otlp_http_[ab])_(logs|metrics|traces)$")

type metadata struct {
	items, size, read, write uint64
	dispatched               map[uint64]bool
}

// Decode only the pinned qmv0 schema in exporterhelper/internal/queue/meta.proto.
// For this layout a missing metadata record cannot certify an empty store.
func parseMetadata(data []byte) (metadata, error) {
	meta := metadata{dispatched: map[uint64]bool{}}
	if len(data) == 0 || len(data) > 1<<20 {
		return meta, invalid
	}
	fields := []*uint64{nil, &meta.items, &meta.size, &meta.read, &meta.write}
	var seen [6]bool
	for len(data) > 0 {
		n, typ, used := protowire.ConsumeTag(data)
		if used < 0 || n < 1 || n > 5 || seen[n] {
			return meta, invalid
		}
		seen[n] = true
		data = data[used:]
		if n <= 4 {
			if typ != protowire.Fixed64Type {
				return meta, invalid
			}
			v, size := protowire.ConsumeFixed64(data)
			if size < 0 || v > maxSafe {
				return meta, invalid
			}
			*fields[n] = v
			data = data[size:]
			continue
		}
		if typ != protowire.BytesType {
			return meta, invalid
		}
		packed, size := protowire.ConsumeBytes(data)
		if size < 0 || len(packed)%8 != 0 {
			return meta, invalid
		}
		for len(packed) > 0 {
			idx := binary.LittleEndian.Uint64(packed)
			if meta.dispatched[idx] {
				return meta, invalid
			}
			meta.dispatched[idx] = true
			packed = packed[8:]
		}
		data = data[size:]
	}
	if meta.read > meta.write {
		return meta, invalid
	}
	for idx := range meta.dispatched {
		if idx >= meta.read {
			return meta, invalid
		}
	}
	return meta, nil
}

func decode(signal string, value []byte) (int, int, error) {
	if len(value) == 0 || len(value) > 8<<20 {
		return 0, 0, invalid
	}
	// Only v1 wrappers written by this release are accepted. A legacy payload
	// requires its own qualified reader, even if a newer writer can migrate it.
	switch signal {
	case "logs":
		_, logs, err := request.UnmarshalLogs(value)
		if err != nil {
			return 0, 0, invalid
		}
		return logs.LogRecordCount(), (&plog.ProtoMarshaler{}).LogsSize(logs), nil
	case "metrics":
		_, metrics, err := request.UnmarshalMetrics(value)
		if err != nil {
			return 0, 0, invalid
		}
		return metrics.DataPointCount(), (&pmetric.ProtoMarshaler{}).MetricsSize(metrics), nil
	case "traces":
		_, traces, err := request.UnmarshalTraces(value)
		if err != nil {
			return 0, 0, invalid
		}
		return traces.SpanCount(), (&ptrace.ProtoMarshaler{}).TracesSize(traces), nil
	default:
		return 0, 0, invalid
	}
}

type report struct {
	ID            string `json:"id"`
	First         uint64 `json:"first"`
	Next          uint64 `json:"next"`
	Pending       uint64 `json:"pending"`
	Dispatched    int    `json:"dispatched"`
	Items         uint64 `json:"items"`
	Decodable     bool   `json:"decodable"`
	Digest        string `json:"digest"`
	ItemDigest    string `json:"itemDigest"`
	Uninitialized bool   `json:"uninitialized,omitempty"`
}

func readQueue(dir, id string) (result report, err error) {
	db, err := bbolt.Open(filepath.Join(dir, id), 0, &bbolt.Options{
		ReadOnly: true, Timeout: time.Second,
		OpenFile: func(path string, flags int, mode os.FileMode) (*os.File, error) {
			if flags&(os.O_RDWR|os.O_WRONLY|os.O_CREATE|os.O_TRUNC) != 0 {
				return nil, invalid
			}
			return os.OpenFile(path, flags|syscall.O_NOFOLLOW, mode)
		},
	})
	if err != nil {
		return result, invalid
	}
	defer func() {
		if db.Close() != nil {
			err = invalid
		}
	}()
	signal := id[strings.LastIndexByte(id, '_')+1:]
	err = db.View(func(tx *bbolt.Tx) error {
		// Check page ownership as well as the visible logical entries.
		broken := false
		for range tx.Check() {
			broken = true
		}
		if broken {
			return invalid
		}
		if err := tx.ForEach(func(key []byte, _ *bbolt.Bucket) error {
			if string(key) != "default" {
				return invalid
			}
			return nil
		}); err != nil {
			return invalid
		}
		b := tx.Bucket([]byte("default"))
		if b == nil {
			return invalid
		}
		// The pinned extension creates the bucket before the first offer. An
		// empty bucket is an observation only. The independent journal must
		// still prove the queue has never held work in this volume lineage.
		if key, _ := b.Cursor().First(); key == nil && b.Sequence() == 0 {
			result = report{ID: id, Uninitialized: true,
				Digest:     fmt.Sprintf("%x", sha256.Sum256(nil)),
				ItemDigest: fmt.Sprintf("%x", sha256.Sum256([]byte(id+"\x00")))}
			return nil
		}
		meta, err := parseMetadata(b.Get([]byte("qmv0")))
		if err != nil {
			return invalid
		}
		var count, items, size uint64
		hash := sha256.New()
		identities := sha256.New()
		identities.Write([]byte(id + "\x00"))
		err = b.ForEach(func(key, value []byte) error {
			if value == nil {
				return invalid
			}
			// Length-delimit both values to bind the complete ordered inventory.
			var lengths [16]byte
			binary.BigEndian.PutUint64(lengths[:8], uint64(len(key)))
			binary.BigEndian.PutUint64(lengths[8:], uint64(len(value)))
			hash.Write(lengths[:])
			hash.Write(key)
			hash.Write(value)
			if bytes.Equal(key, []byte("qmv0")) {
				return nil
			}
			idx, err := strconv.ParseUint(string(key), 10, 64)
			if err != nil || strconv.FormatUint(idx, 10) != string(key) ||
				!(meta.dispatched[idx] || (idx >= meta.read && idx < meta.write)) {
				return invalid
			}
			n, s, err := decode(signal, value)
			if err != nil || n <= 0 || s <= 0 {
				return invalid
			}
			// Journal order is bbolt byte order, including dispatched items.
			// Bind the original ordinal, exact stored wrapper and item position
			// without copying payloads or sorting an entire volume in memory.
			wrapper := sha256.Sum256(value)
			prefix := string(key) + "." + hex.EncodeToString(wrapper[:]) + "."
			for pos := 0; pos < n; pos++ {
				identities.Write([]byte(prefix))
				identities.Write(strconv.AppendInt(nil, int64(pos), 10))
				identities.Write([]byte{0})
			}
			count++
			items += uint64(n)
			size += uint64(s)
			if items > meta.items || size > meta.size {
				return invalid
			}
			return nil
		})
		// Canonical bbolt keys are unique. Exact set cardinality after the
		// membership check proves no authorized ordinal was omitted.
		if err != nil || count != meta.write-meta.read+uint64(len(meta.dispatched)) ||
			items != meta.items || size != meta.size {
			return invalid
		}
		result = report{ID: id, First: meta.read, Next: meta.write, Pending: meta.write - meta.read,
			Dispatched: len(meta.dispatched), Items: items, Decodable: true,
			Digest: hex.EncodeToString(hash.Sum(nil)), ItemDigest: hex.EncodeToString(identities.Sum(nil))}
		return nil
	})
	return result, err
}

func inspect(dir string, ids []string) ([]report, error) {
	if len(ids) == 0 || len(ids) > 9 {
		return nil, invalid
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != len(ids) {
		return nil, invalid
	}
	sort.Strings(ids)
	for i, id := range ids {
		if !name.MatchString(id) || entries[i].Name() != id || !entries[i].Type().IsRegular() {
			return nil, invalid
		}
	}
	reports := make([]report, 0, len(ids))
	for _, id := range ids {
		item, err := readQueue(dir, id)
		if err != nil {
			return nil, invalid
		}
		reports = append(reports, item)
	}
	return reports, nil
}

func main() {
	defer func() {
		if recover() != nil {
			os.Exit(1)
		}
	}()
	var fs syscall.Statfs_t
	if os.Geteuid() != 981 || syscall.Statfs(wal, &fs) != nil || fs.Type != 0x58465342 || fs.Flags&1 == 0 {
		os.Exit(1)
	}
	reports, err := inspect(wal, os.Args[1:])
	if err != nil {
		os.Exit(1)
	}
	output, err := json.Marshal(reports)
	if err != nil {
		os.Exit(1)
	}
	if _, err = fmt.Println(string(output)); err != nil {
		os.Exit(1)
	}
}
