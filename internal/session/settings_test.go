package session

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/hrbn/understudy/internal/outcome"
)

func TestStartupAndParameterStatusReachTheRecord(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.client(&pgproto3.Query{String: "SELECT 1"})
	fixture.server(complete("SELECT 0"), readyFor('I'))
	record := fixture.statements()[0]
	if user, _ := record.Startup.Parameter("user"); user != "app" {
		t.Errorf("startup user = %q", user)
	}
	if reportedValue(record, "DateStyle") != "ISO, MDY" || reportedValue(record, "TimeZone") != "UTC" {
		t.Errorf("reported = %v", record.Reported)
	}
}

func TestReportedSettingsAreSharedAndNeverChanged(t *testing.T) {
	tracker := settingsTracker{}
	tracker.report("TimeZone", "UTC")
	before := tracker.snapshot()
	tracker.report("TimeZone", "UTC")
	if &tracker.snapshot()[0] != &before[0] {
		t.Errorf("an unchanged value copied the slice")
	}
	tracker.report("TimeZone", "Europe/Oslo")
	if before[0].Value != "UTC" {
		t.Errorf("a change rewrote a snapshot already handed out")
	}
	tracker.report("DateStyle", "ISO")
	if len(before) != 1 || len(tracker.snapshot()) != 2 {
		t.Errorf("append changed an old snapshot")
	}
}

func TestTooLargeRecordBecomesStub(t *testing.T) {
	fixture := newObserverFixture(t).ready()
	fixture.observer.emitter.maxRecordBytes = 100
	sql := "SELECT " + strings.Repeat("1", 200)
	fixture.client(&pgproto3.Query{String: sql})
	fixture.server(complete("SELECT 0"), readyFor('I'))
	record := fixture.statements()[0]
	if record.Reason != outcome.TooLarge || record.SQL != "" || record.CommandTag != "SELECT 0" || record.UnitPosition != 1 {
		t.Fatalf("stub = %+v", record)
	}
}
