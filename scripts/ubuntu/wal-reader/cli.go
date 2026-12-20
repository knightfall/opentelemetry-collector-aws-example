//go:build !reconcile

// Read-only inspection for Contrib v0.167.0, file_storage layout 1.
// This binary never mounts, repairs, initializes or writes a database.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"syscall"
)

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
