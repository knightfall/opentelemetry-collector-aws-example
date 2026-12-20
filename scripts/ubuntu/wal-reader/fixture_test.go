//go:build fixture

package main

import (
	"os"
	"path/filepath"
	"testing"
)

// Export only synthetic data into a new, private VM harness directory.
func TestExportFixture(t *testing.T) {
	dir := os.Getenv("WAL_FIXTURE_DIR")
	if !filepath.IsAbs(dir) || filepath.Base(dir) != "queues" {
		t.Fatal("missing fixture directory")
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, signal := range []string{"logs", "traces", "metrics"} {
		source, id := fixture(t, signal, "")
		data, err := os.ReadFile(filepath.Join(source, id))
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(dir, id), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
}
