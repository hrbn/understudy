package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

func keyFile(t *testing.T, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "primary.key")
	if err := os.WriteFile(path, []byte("key"), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func minimalYAML(keyPath string) string {
	return `
primary:
  address: db.internal:5432
  server_name: db.internal
  ca_file: /etc/understudy/ca.pem
  cert_file: /etc/understudy/primary.pem
  key_file: ` + keyPath + `
roles:
  recheck_dsn: ${UNDERSTUDY_RECHECK_DSN}
  catalog_dsn: postgres://understudy_catalog@db.internal/app
  shadow_dsn: postgres://understudy_shadow@shadow.internal/app
  shadow_catalog_dsn: postgres://understudy_catalog@shadow.internal/app
replication:
  publication: understudy_pub
  subscription: understudy_sub
`
}

func environment(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func TestParseAppliesDefaultsAndResolvesEnvironment(t *testing.T) {
	cfg, err := Parse([]byte(minimalYAML(keyFile(t, 0o600))+"gate:\n  max_age: 45s\n"),
		environment(map[string]string{"UNDERSTUDY_RECHECK_DSN": "postgres://understudy_recheck@db.internal/app"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Roles.RecheckDSN != "postgres://understudy_recheck@db.internal/app" {
		t.Errorf("reference not resolved: %q", cfg.Roles.RecheckDSN)
	}
	if cfg.Gate.MaxAge.Std() != 45*time.Second {
		t.Errorf("gate.max_age = %v, want the file's 45s", cfg.Gate.MaxAge)
	}
	if cfg.Gate.MaxBytes != 64<<20 || cfg.Listen != ":6432" || cfg.Recheck.MaxRounds != 3 {
		t.Errorf("defaults not applied: %+v", cfg.Gate)
	}
	if len(cfg.Settings.Allowlist) != 8 || cfg.Settings.Allowlist[0] != "search_path" {
		t.Errorf("settings.allowlist default = %v", cfg.Settings.Allowlist)
	}
}

func TestSecretsFileTakesPrecedence(t *testing.T) {
	secrets := filepath.Join(t.TempDir(), "secrets.yaml")
	if err := os.WriteFile(secrets, []byte("UNDERSTUDY_RECHECK_DSN: from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Parse([]byte(minimalYAML(keyFile(t, 0o600))+"secrets_file: "+secrets+"\n"),
		environment(map[string]string{"UNDERSTUDY_RECHECK_DSN": "from-env"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Roles.RecheckDSN != "from-file" {
		t.Errorf("got %q, want the secrets file's value", cfg.Roles.RecheckDSN)
	}
}

func TestValidationFailures(t *testing.T) {
	env := environment(map[string]string{"UNDERSTUDY_RECHECK_DSN": "dsn"})
	cases := map[string]struct {
		yaml string
		want string
	}{
		"unresolved reference": {minimalYAML(keyFile(t, 0o600)), "UNDERSTUDY_RECHECK_DSN"},
		"missing required key": {strings.Replace(minimalYAML(keyFile(t, 0o600)), "  publication: understudy_pub\n", "", 1), "replication.publication is required"},
		"loose key file mode":  {minimalYAML(keyFile(t, 0o644)), "must be 0600 or stricter"},
		"zero duration":        {minimalYAML(keyFile(t, 0o600)) + "gate:\n  max_age: 0s\n", "gate.max_age must be positive"},
		"negative run length":  {minimalYAML(keyFile(t, 0o600)) + "run:\n  duration: -1s\n", "run.duration must not be negative"},
		"negative second confirm delay": {minimalYAML(keyFile(t, 0o600)) + "recheck:\n  second_confirm_delay: -1s\n",
			"recheck.second_confirm_delay must not be negative"},
		"overlapping settings": {minimalYAML(keyFile(t, 0o600)) + "settings:\n  ignore: [TimeZone]\n", "both settings.allowlist and settings.ignore"},
		"unknown key":          {minimalYAML(keyFile(t, 0o600)) + "gate:\n  max_jobs: 10\n", "max_jobs"},
		"bad byte size":        {minimalYAML(keyFile(t, 0o600)) + "gate:\n  max_bytes: 64MB\n", "invalid byte size"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			lookup := env
			if name == "unresolved reference" {
				lookup = environment(nil)
			}
			_, err := Parse([]byte(tc.yaml), lookup)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want it to mention %q", err, tc.want)
			}
		})
	}
}

func TestZeroSecondConfirmDelayAllowed(t *testing.T) {
	cfg, err := Parse([]byte(minimalYAML(keyFile(t, 0o600))+"recheck:\n  second_confirm_delay: 0s\n"),
		environment(map[string]string{"UNDERSTUDY_RECHECK_DSN": "dsn"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Recheck.SecondConfirmDelay != 0 {
		t.Fatalf("second_confirm_delay = %v, want 0", cfg.Recheck.SecondConfirmDelay)
	}
}

func TestZeroWarmupAllowed(t *testing.T) {
	_, err := Parse([]byte(minimalYAML(keyFile(t, 0o600))+"run:\n  warmup: 0s\n"),
		environment(map[string]string{"UNDERSTUDY_RECHECK_DSN": "dsn"}))
	if err != nil {
		t.Fatal(err)
	}
}

// TestEveryDefaultApplied checks that each defaults table entry reaches the
// field with its key, so the table and the struct can't drift apart.
func TestEveryDefaultApplied(t *testing.T) {
	data, err := yaml.Marshal(Default())
	if err != nil {
		t.Fatal(err)
	}
	var tree map[string]any
	if err := yaml.Unmarshal(data, &tree); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, entry := range Defaults {
		if seen[entry.Key] {
			t.Errorf("duplicate key %s", entry.Key)
		}
		seen[entry.Key] = true
		var value any = tree
		for _, part := range strings.Split(entry.Key, ".") {
			section, ok := value.(map[string]any)
			if !ok {
				t.Fatalf("%s: %v isn't a section", entry.Key, value)
			}
			value, ok = section[part]
			if !ok {
				t.Fatalf("%s isn't a field of Config", entry.Key)
			}
		}
		var want any
		if err := yaml.Unmarshal([]byte(entry.Default), &want); err != nil {
			t.Fatalf("%s: default %q isn't YAML: %v", entry.Key, entry.Default, err)
		}
		if got, wantText := yamlText(t, value), yamlText(t, want); got != wantText && !equivalentDuration(got, wantText) {
			t.Errorf("%s = %s, want %s", entry.Key, got, wantText)
		}
		if entry.Description == "" {
			t.Errorf("%s has no description", entry.Key)
		}
	}
}

func yamlText(t *testing.T, value any) string {
	t.Helper()
	data, err := yaml.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(data))
}

// equivalentDuration treats "5m" and "5m0s" as equal.
func equivalentDuration(got, want string) bool {
	left, errLeft := time.ParseDuration(strings.Trim(got, `"`))
	right, errRight := time.ParseDuration(strings.Trim(want, `"`))
	return errLeft == nil && errRight == nil && left == right
}

func TestExampleConfigDecodes(t *testing.T) {
	data, err := os.ReadFile("../../examples/config.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := Default()
	if err := decodeStrict(data, &cfg); err != nil {
		t.Fatal(err)
	}
	lookup := func(name string) (string, bool) { return "postgres://" + name, true }
	if err := resolveReferences(&cfg, lookup); err != nil {
		t.Fatal(err)
	}
	// The key file doesn't exist outside the demo container, so validate
	// everything else.
	cfg.Primary.KeyFile = ""
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "primary.key_file is required") ||
		strings.Count(err.Error(), ";") != 0 {
		t.Fatalf("validation: %v; want only the cleared key file reported", err)
	}
	if len(cfg.Compare.AllowColumnShape) != 0 {
		t.Error("the demo must leave allow_column_shape empty so planted defect 1 stays visible")
	}
}
