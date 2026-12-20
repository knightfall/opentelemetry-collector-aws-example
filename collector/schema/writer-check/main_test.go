package main

import (
	"testing"
)

func TestRejectUntrustedEndpoint(t *testing.T) {
	for _, host := range []string{"https://example.invalid", "user@host.invalid", "127.0.0.1", "fake:9440", "a..invalid"} {
		if validHost(host) {
			t.Fatal("accepted an untrusted authority")
		}
	}
	if !validHost("example.clickhouse.invalid") {
		t.Fatal("expected DNS authority")
	}
}
