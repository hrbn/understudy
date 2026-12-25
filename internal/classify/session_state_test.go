package classify

import (
	"slices"
	"testing"

	"github.com/hrbn/understudy/internal/model"
)

const readAccounts = "SELECT id FROM accounts"

// TestTransactionStates drives every arrow of the transaction state
// diagram (design, Transaction tracking).
func TestTransactionStates(t *testing.T) {
	t.Run("idle to clean unit and back", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.expect(h.run(readAccounts), "shadowed")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "shadowed")
	})
	t.Run("clean unit stays clean through reads and allowed SETs", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.reported = []model.Setting{{Name: "TimeZone", Value: "Europe/Berlin"}}
		h.run("BEGIN")
		h.status = 'T'
		h.runHeld(readAccounts)
		h.expect(h.run("SET TimeZone = 'UTC'"), "not_select")
		h.runHeld(readAccounts)
		if names := eventNames(h.endBlock("COMMIT")); !slices.Equal(names, []string{"shadowed", "shadowed"}) {
			t.Errorf("COMMIT released %v", names)
		}
	})
	dirtying := map[string]string{
		"write":       "UPDATE accounts SET id = id",
		"unparseable": "UPDAT accounts",
		"savepoint":   "SAVEPOINT before_change",
		"volatile":    "SELECT touch()",
	}
	for name, sql := range dirtying {
		t.Run("clean to dirty on "+name, func(t *testing.T) {
			h := newHarness(t, loadFixtureCatalog(t))
			h.run("BEGIN")
			h.status = 'T'
			h.run(sql)
			h.expect(h.run(readAccounts), "after_write")
			h.expect(h.run(readAccounts), "after_write")
			h.run("COMMIT")
			h.newUnit('I')
			h.expect(h.run(readAccounts), "shadowed")
		})
	}
	t.Run("locking read changes no data", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		h.expect(h.run("SELECT id FROM accounts FOR UPDATE"), "locking_read")
		h.expect(h.decideInBlock(readAccounts), "shadowed")
	})
	t.Run("failed and back to idle after rollback", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		failing := h.statement("SELECT 1 / 0 FROM accounts")
		failing.SQLSTATE = "22012"
		h.runRecord(failing)
		h.status = 'E'
		aborted := h.statement(readAccounts)
		aborted.SQLSTATE = "25P02"
		h.expect(h.runRecord(aborted), "failed_transaction")
		h.run("ROLLBACK")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "shadowed")
	})
	t.Run("a write in a multi-statement query dirties the rest", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		// The first read is held until the Query's implicit transaction
		// ends, so its decision comes last.
		events := h.runQuery("SELECT id FROM accounts; DELETE FROM audit_log; SELECT id FROM accounts", 3)
		if names := eventNames(events); !slices.Equal(names, []string{"not_select", "after_write", "shadowed"}) {
			t.Errorf("decisions = %v", names)
		}
	})
}

func jobSetting(t *testing.T, event decisionEvent, name string) string {
	t.Helper()
	if event.job == nil {
		t.Fatalf("decision = %s, want a job", event.name())
	}
	for _, setting := range event.job.Query.Settings {
		if setting.Name == name {
			return setting.Value
		}
	}
	return ""
}

func TestSettings(t *testing.T) {
	t.Run("allowlisted SET is copied into later jobs", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("SET search_path = public, audit")
		h.newUnit('I')
		if got := jobSetting(t, h.run(readAccounts), "search_path"); got != "public, audit" {
			t.Errorf("search_path = %q", got)
		}
		h.newUnit('I')
		h.run("RESET search_path")
		h.newUnit('I')
		if got := jobSetting(t, h.run(readAccounts), "search_path"); got != `"app", public` {
			t.Errorf("search_path after RESET = %q", got)
		}
	})
	t.Run("user replacement", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run(`SET search_path = "$user", public`)
		h.newUnit('I')
		if got := jobSetting(t, h.run(readAccounts), "search_path"); got != `"app", public` {
			t.Errorf("search_path = %q", got)
		}
	})
	t.Run("ignored SET doesn't taint", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("SET application_name = 'billing'")
		h.run("SET statement_timeout = '5s'")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "shadowed")
	})
	t.Run("unlisted SET taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("SET enable_seqscan = off")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "session_tainted")
	})
	t.Run("unlisted startup parameter taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.startup.Options = []model.Setting{{Name: "geqo", Value: "off"}}
		h.expect(h.run(readAccounts), "session_tainted")
	})
	t.Run("allowlisted startup parameter is copied", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.startup.Parameters = append(h.startup.Parameters, model.Setting{Name: "DateStyle", Value: "German"})
		if got := jobSetting(t, h.run(readAccounts), "DateStyle"); got != "German" {
			t.Errorf("DateStyle = %q", got)
		}
	})
	t.Run("SET then SELECT in one query, unreported", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		events := h.runQuery("SET search_path = public, audit; SELECT id FROM accounts", 2)
		if got := jobSetting(t, events[1], "search_path"); got != "public, audit" {
			t.Errorf("search_path = %q", got)
		}
	})
	t.Run("SET then SELECT in one query, reported", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.reported = []model.Setting{{Name: "TimeZone", Value: "UTC"}}
		events := h.runQuery("SET TimeZone = 'Asia/Tokyo'; SELECT id FROM accounts", 2)
		if got := jobSetting(t, events[1], "TimeZone"); got != "Asia/Tokyo" {
			t.Errorf("TimeZone before ParameterStatus = %q", got)
		}
		// The server's report arrives before the next ReadyForQuery.
		h.reported = []model.Setting{{Name: "TimeZone", Value: "Asia/Tokyo"}}
		h.newUnit('I')
		if got := jobSetting(t, h.run(readAccounts), "TimeZone"); got != "Asia/Tokyo" {
			t.Errorf("TimeZone after ParameterStatus = %q", got)
		}
	})
	t.Run("set_config taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.expect(h.run("SELECT set_config('TimeZone', 'UTC', false)"), "denied_function")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "session_tainted")
	})
	t.Run("SET LOCAL dirties only its unit", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		h.run("SET LOCAL TimeZone = 'UTC'")
		h.expect(h.run(readAccounts), "after_write")
		h.run("COMMIT")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "shadowed")
	})
	t.Run("unlisted SET LOCAL dirties only its unit", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		h.run("SET LOCAL enable_seqscan = off")
		h.expect(h.run(readAccounts), "after_write")
		h.run("COMMIT")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "shadowed")
	})
	t.Run("unreported SET in a block taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		h.run("SET search_path = public, audit")
		h.run("ROLLBACK")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "session_tainted")
	})
	t.Run("unreported SET then a failure in one query taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		sql := "SET search_path = public, audit; SELECT 1 / 0 FROM accounts"
		record := h.statement(sql)
		record.QueryIndex, record.CommandTag = 0, "SET"
		h.send(record)
		record = h.statement(sql)
		record.QueryIndex, record.SQLSTATE = 1, "22012"
		h.send(record)
		h.sequence++
		h.send(model.StatementRecord{Kind: model.RecordQueryEnd, SessionID: 1, Sequence: h.sequence, UnitID: h.unitID, StatementCount: 2})
		h.newUnit('I')
		h.expect(h.run(readAccounts), "session_tainted")
	})
	t.Run("reported RESET dirties the unit", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.reported = []model.Setting{{Name: "TimeZone", Value: "Asia/Tokyo"}}
		events := h.runQuery("RESET TimeZone; SELECT id FROM accounts", 2)
		h.expect(events[1], "after_write")
	})
	t.Run("RESET ALL taints and DISCARD ALL clears", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("SET search_path = public, audit")
		h.newUnit('I')
		h.run("RESET ALL")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "session_tainted")
		h.newUnit('I')
		h.run("DISCARD ALL")
		h.newUnit('I')
		event := h.run(readAccounts)
		if got := jobSetting(t, event, "search_path"); got != `"app", public` {
			t.Errorf("search_path after DISCARD ALL = %q", got)
		}
	})
	t.Run("a failed SET changes nothing", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		record := h.statement("SET search_path = public, audit")
		record.SQLSTATE = "22023"
		h.runRecord(record)
		h.newUnit('I')
		if got := jobSetting(t, h.run(readAccounts), "search_path"); got != `"app", public` {
			t.Errorf("search_path = %q", got)
		}
	})
	t.Run("temporary table taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("CREATE TEMP TABLE notes (id int)")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "session_tainted")
	})
}

func TestIsolation(t *testing.T) {
	cases := map[string]struct {
		setup   func(h *harness)
		inBlock []string
		want    string
	}{
		"server default": {want: "shadowed"},
		"role default": {
			setup: func(h *harness) { h.startup.Parameters[0].Value = "reporting" },
			want:  "isolation",
		},
		"startup option over role default": {
			setup: func(h *harness) {
				h.startup.Parameters[0].Value = "reporting"
				h.startup.Options = []model.Setting{{Name: "default_transaction_isolation", Value: "read committed"}}
			},
			want: "shadowed",
		},
		"startup option": {
			setup: func(h *harness) {
				h.startup.Options = []model.Setting{{Name: "default_transaction_isolation", Value: "serializable"}}
			},
			want: "isolation",
		},
		"SET over startup option": {
			setup: func(h *harness) {
				h.startup.Options = []model.Setting{{Name: "default_transaction_isolation", Value: "serializable"}}
				h.run("SET default_transaction_isolation = 'read committed'")
				h.newUnit('I')
			},
			want: "shadowed",
		},
		"SET SESSION CHARACTERISTICS": {
			setup: func(h *harness) {
				h.run("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ")
				h.newUnit('I')
			},
			want: "isolation",
		},
		"SET default_transaction_isolation TO DEFAULT": {
			setup: func(h *harness) {
				h.run("SET default_transaction_isolation = 'serializable'")
				h.newUnit('I')
				h.run("SET default_transaction_isolation TO DEFAULT")
				h.newUnit('I')
			},
			want: "shadowed",
		},
		"BEGIN ISOLATION LEVEL":     {inBlock: []string{"BEGIN ISOLATION LEVEL REPEATABLE READ"}, want: "isolation"},
		"SET TRANSACTION":           {inBlock: []string{"BEGIN", "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"}, want: "isolation"},
		"SET transaction_isolation": {inBlock: []string{"BEGIN", "SET transaction_isolation = 'repeatable read'"}, want: "isolation"},
		"READ UNCOMMITTED":          {inBlock: []string{"BEGIN ISOLATION LEVEL READ UNCOMMITTED"}, want: "shadowed"},
		"BEGIN over session default": {
			setup: func(h *harness) {
				h.run("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE")
				h.newUnit('I')
			},
			inBlock: []string{"BEGIN ISOLATION LEVEL READ COMMITTED"},
			want:    "shadowed",
		},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, loadFixtureCatalog(t))
			if test.setup != nil {
				test.setup(h)
			}
			for _, sql := range test.inBlock {
				h.run(sql)
				h.status = 'T'
			}
			h.expect(h.decideInBlock(readAccounts), test.want)
		})
	}
	t.Run("session default in a block taints", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN")
		h.status = 'T'
		h.run("SET default_transaction_isolation = 'serializable'")
		h.run("ROLLBACK")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "session_tainted")
	})
	t.Run("block isolation ends with the unit", func(t *testing.T) {
		h := newHarness(t, loadFixtureCatalog(t))
		h.run("BEGIN ISOLATION LEVEL SERIALIZABLE")
		h.status = 'T'
		h.expect(h.run(readAccounts), "isolation")
		h.run("COMMIT")
		h.newUnit('I')
		h.expect(h.run(readAccounts), "shadowed")
	})
}
