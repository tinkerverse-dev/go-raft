package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCLISmokeCluster(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := run(&out, &errBuf); code != 0 {
		t.Fatalf("expected exit 0, got %d (stderr=%s)", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "Leader=") || !strings.Contains(out.String(), "committed_idx=1") {
		t.Fatalf("unexpected CLI output: %q", out.String())
	}
}
