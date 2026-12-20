package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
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
const maxOrdinals = 64

var invalid = errors.New("invalid or incomplete queue")
var name = regexp.MustCompile("^exporter_(clickhouse_main|otlp_http_[ab])_(logs|metrics|traces)$")

type metadata struct {
	items, size, read, write uint64
	dispatched               map[uint64]bool
	order                    []uint64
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
			meta.order = append(meta.order, idx)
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

type exclusion struct {
	Ordinals        []uint64 `json:"ordinals"`
	Items           uint64   `json:"items"`
	BatchDigest     string   `json:"batchDigest"`
	RemainingDigest string   `json:"remainingDigest"`
}

type report struct {
	ID            string     `json:"id"`
	First         uint64     `json:"first"`
	Next          uint64     `json:"next"`
	Pending       uint64     `json:"pending"`
	Dispatched    int        `json:"dispatched"`
	Items         uint64     `json:"items"`
	Decodable     bool       `json:"decodable"`
	Digest        string     `json:"digest"`
	ItemDigest    string     `json:"itemDigest"`
	Uninitialized bool       `json:"uninitialized,omitempty"`
	Excluded      *exclusion `json:"excluded,omitempty"`
}

func readQueue(dir, id string, requested ...uint64) (result report, err error) {
	if !name.MatchString(id) {
		return result, invalid
	}
	db, err := bbolt.Open(filepath.Join(dir, id), 0, &bbolt.Options{
		ReadOnly: true, Timeout: time.Second,
		OpenFile: func(path string, flags int, mode os.FileMode) (*os.File, error) {
			if flags&(os.O_RDWR|os.O_WRONLY|os.O_CREATE|os.O_TRUNC) != 0 {
				return nil, invalid
			}
			return openExisting(path, flags)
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
	err = db.View(func(tx *bbolt.Tx) error {
		if err := checkPages(tx); err != nil {
			return err
		}
		image, err := scanQueue(tx, id, requested)
		result = image.report
		return err
	})
	return result, err
}

// Never follow a link or let bbolt initialize an empty file. The path is
// always an allowlisted queue name under the fixed, host-verified mount.
func openExisting(path string, flags int) (*os.File, error) {
	if flags != os.O_RDONLY && flags != os.O_RDWR {
		return nil, invalid
	}
	file, err := os.OpenFile(path, flags|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, invalid
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Sys().(*syscall.Stat_t).Nlink != 1 {
		file.Close()
		return nil, invalid
	}
	return file, nil
}

func checkPages(tx *bbolt.Tx) error {
	// Drain all errors without exposing file contents in a diagnostic.
	var err error
	for range tx.Check() {
		err = invalid
	}
	return err
}

type queueImage struct {
	report
	meta         metadata
	removedBytes uint64
}

func identityHash(id string) hash.Hash {
	h := sha256.New()
	h.Write([]byte(id + "\x00"))
	return h
}

func scanQueue(tx *bbolt.Tx, id string, requested []uint64) (queueImage, error) {
	var result queueImage
	if !name.MatchString(id) || len(requested) > maxOrdinals {
		return result, invalid
	}
	signal := id[strings.LastIndexByte(id, '_')+1:]
	if err := tx.ForEach(func(key []byte, _ *bbolt.Bucket) error {
		if string(key) != "default" {
			return invalid
		}
		return nil
	}); err != nil {
		return result, invalid
	}
	b := tx.Bucket([]byte("default"))
	if b == nil {
		return result, invalid
	}
	// The pinned extension creates the bucket before the first offer. An
	// empty bucket is an observation only. The independent journal must
	// still prove the queue has never held work in this volume lineage.
	if key, _ := b.Cursor().First(); key == nil && b.Sequence() == 0 {
		if len(requested) != 0 {
			return result, invalid
		}
		result.report = report{ID: id, Uninitialized: true,
			Digest:     fmt.Sprintf("%x", sha256.Sum256(nil)),
			ItemDigest: fmt.Sprintf("%x", sha256.Sum256([]byte(id+"\x00")))}
		return result, nil
	}
	meta, err := parseMetadata(b.Get([]byte("qmv0")))
	if err != nil {
		return result, invalid
	}
	// Only whole wrappers still listed as dispatched can be subtracted.
	// An older missing ordinal is already gone. The full scan below rejects
	// unlisted keys as well as dispatch entries with missing wrappers.
	selected := make(map[uint64]bool)
	var excluded *exclusion
	for i, idx := range requested {
		if idx >= meta.read || (i > 0 && idx <= requested[i-1]) {
			return result, invalid
		}
		if meta.dispatched[idx] {
			if excluded == nil {
				excluded = &exclusion{}
			}
			excluded.Ordinals = append(excluded.Ordinals, idx)
			selected[idx] = true
		}
	}
	var batch, remaining hash.Hash
	if excluded != nil {
		batch = identityHash(id)
		remaining = identityHash(id)
	}
	var count, items, size uint64
	physical := sha256.New()
	identities := identityHash(id)
	err = b.ForEach(func(key, value []byte) error {
		if value == nil {
			return invalid
		}
		// Length-delimit both values to bind the complete ordered inventory.
		var lengths [16]byte
		binary.BigEndian.PutUint64(lengths[:8], uint64(len(key)))
		binary.BigEndian.PutUint64(lengths[8:], uint64(len(value)))
		physical.Write(lengths[:])
		physical.Write(key)
		physical.Write(value)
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
		prefix := make([]byte, 0, len(key)+2+sha256.Size*2+21)
		prefix = append(prefix, key...)
		prefix = hex.AppendEncode(append(prefix, '.'), wrapper[:])
		prefix = append(prefix, '.')
		exclude := selected[idx]
		if exclude {
			batch.Write(prefix)
			batch.Write(strconv.AppendInt(nil, int64(n), 10))
			batch.Write([]byte{0})
			excluded.Items += uint64(n)
			result.removedBytes += uint64(s)
		}
		for pos := 0; pos < n; pos++ {
			item := append(strconv.AppendInt(prefix, int64(pos), 10), 0)
			identities.Write(item)
			if remaining != nil && !exclude {
				remaining.Write(item)
			}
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
		return result, invalid
	}
	if excluded != nil {
		excluded.BatchDigest = hex.EncodeToString(batch.Sum(nil))
		excluded.RemainingDigest = hex.EncodeToString(remaining.Sum(nil))
	}
	result.report = report{ID: id, First: meta.read, Next: meta.write, Pending: meta.write - meta.read,
		Dispatched: len(meta.dispatched), Items: items, Decodable: true, Excluded: excluded,
		Digest: hex.EncodeToString(physical.Sum(nil)), ItemDigest: hex.EncodeToString(identities.Sum(nil))}
	result.meta = meta
	return result, nil
}

func queueFiles(dir string) (map[string]bool, error) {
	folder, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_DIRECTORY, 0)
	if err != nil {
		return nil, invalid
	}
	defer folder.Close()
	entries, err := folder.ReadDir(10)
	if (err != nil && err != io.EOF) || len(entries) == 0 || len(entries) > 9 {
		return nil, invalid
	}
	files := make(map[string]bool)
	for _, entry := range entries {
		if !name.MatchString(entry.Name()) || !entry.Type().IsRegular() {
			return nil, invalid
		}
		files[entry.Name()] = true
	}
	return files, nil
}

func inspect(dir string, args []string) ([]report, error) {
	if len(args) == 0 || len(args) > 9 {
		return nil, invalid
	}
	files, err := queueFiles(dir)
	if err != nil || len(files) != len(args) {
		return nil, invalid
	}
	requests := make(map[string][]uint64)
	ids := make([]string, 0, len(args))
	total := 0
	for _, arg := range args {
		id, raw, has := strings.Cut(arg, "@")
		if !files[id] {
			return nil, invalid
		}
		delete(files, id)
		ids = append(ids, id)
		if !has {
			continue
		}
		if len(raw) > maxOrdinals*17 {
			return nil, invalid
		}
		for text := range strings.SplitSeq(raw, ",") {
			idx, err := strconv.ParseUint(text, 10, 53)
			total++
			if err != nil || strconv.FormatUint(idx, 10) != text || total > maxOrdinals {
				return nil, invalid
			}
			requests[id] = append(requests[id], idx)
		}
	}
	sort.Strings(ids)
	reports := make([]report, 0, len(ids))
	for _, id := range ids {
		item, err := readQueue(dir, id, requests[id]...)
		if err != nil {
			return nil, invalid
		}
		reports = append(reports, item)
	}
	return reports, nil
}
