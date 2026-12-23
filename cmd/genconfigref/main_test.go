package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hrbn/understudy/internal/config"
)

func TestRenderTable(t *testing.T) {
	entries := []config.Entry{
		{Key: "listen", Default: ":6432", Description: "Client-facing listen address."},
		{Key: "settings.allowlist", Default: "[search_path, TimeZone]", Description: "Settings copied into shadow jobs."},
		{Key: "odd", Default: "a|b", Description: "A value with a pipe."},
	}
	const golden = "| Key | Default | Description |\n" +
		"| --- | --- | --- |\n" +
		"| `listen` | `:6432` | Client-facing listen address. |\n" +
		"| `settings.allowlist` | `[search_path, TimeZone]` | Settings copied into shadow jobs. |\n" +
		"| `odd` | `a\\|b` | A value with a pipe. |\n"
	if got := renderTable(entries); got != golden {
		t.Fatalf("table:\n%s\nwant:\n%s", got, golden)
	}
}

func TestRunCheck(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config-reference.md")
	if err := run(file, true); err == nil {
		t.Fatal("check of a missing file: no error")
	}
	if err := os.WriteFile(file, []byte("stale\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(file, true); err == nil || !strings.Contains(err.Error(), "out of date") {
		t.Fatalf("check of a stale file: %v", err)
	}
	if err := run(file, false); err != nil {
		t.Fatal(err)
	}
	if err := run(file, true); err != nil {
		t.Fatalf("check after writing: %v", err)
	}
	written, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(written), header) || !strings.HasSuffix(string(written), renderTable(config.Defaults)) {
		t.Fatalf("written file is not the header and the table:\n%s", written)
	}
}

func TestRunCreatesTheFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "config-reference.md")
	if err := run(file, false); err != nil {
		t.Fatal(err)
	}
	if err := run(file, true); err != nil {
		t.Fatalf("check after creating: %v", err)
	}
}
