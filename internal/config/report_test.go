package config

import (
	"strings"
	"testing"
)

func TestReportSettingsCoverTheDefaultsTable(t *testing.T) {
	cfg := Default()
	cfg.Roles.RecheckDSN = "postgres://understudy_recheck:hunter2@primary/app"
	cfg.Classify.DeniedViews = []string{"app.audit_log", "app.sessions"}
	settings, err := cfg.ReportSettings()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := len(settings), len(Defaults)-len(unreportedKeys); got != want {
		t.Errorf("%d settings, want %d", got, want)
	}
	if settings["recheck.budget_fraction"] != "0.01" {
		t.Errorf("recheck.budget_fraction = %q", settings["recheck.budget_fraction"])
	}
	if settings["recheck.confirm_delay"] != "100ms" {
		t.Errorf("recheck.confirm_delay = %q", settings["recheck.confirm_delay"])
	}
	if settings["recheck.second_confirm_delay"] != "1s" {
		t.Errorf("recheck.second_confirm_delay = %q", settings["recheck.second_confirm_delay"])
	}
	if settings["classify.denied_views"] != "[app.audit_log, app.sessions]" {
		t.Errorf("classify.denied_views = %q", settings["classify.denied_views"])
	}
	for key, value := range settings {
		if strings.Contains(value, "hunter2") {
			t.Errorf("%s carries the DSN's password", key)
		}
	}
	if _, found := settings["listen"]; found {
		t.Error("listen is reported")
	}
}
