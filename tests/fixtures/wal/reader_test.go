// This entry point exists only in the synthetic inspection test executable.
// The production reader's root, UID, XFS and mount checks remain unchanged.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInspectDisposable(t *testing.T) {
	dir, queue := os.Getenv("TEST_CLONE"), os.Getenv("TEST_QUEUE")
	if !filepath.IsAbs(dir) || (!strings.HasPrefix(filepath.Base(dir), "synthetic-") && !strings.HasPrefix(filepath.Base(dir), "wal-copy-")) || !name.MatchString(queue) {
		t.Fatal("not a disposable queue")
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() {
		t.Fatal("invalid clone")
	}
	row, err := readQueue(dir, queue)
	if err != nil {
		t.Fatal("indeterminate WAL")
	}
	bytes, err := json.Marshal(row)
	if err != nil {
		t.Fatal("invalid report")
	}
	fmt.Printf("FIXTURE %s\n", bytes)
}
