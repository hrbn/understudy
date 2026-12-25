package classify

import (
	"slices"
	"testing"
	"time"

	"github.com/hrbn/understudy/internal/model"
	"github.com/hrbn/understudy/internal/testutil"
)

// Reads in a transaction's write-free prefix are held until it ends, and
// skipped with own_write if it wrote a table they depend on: the shadow
// would usually apply that write before running the read.
func TestHeldReadsAndOwnWrites(t *testing.T) {
	cases := []struct {
		name   string
		reads  []string
		writes []string
		end    string
		want   []string
	}{
		{"write to the read's table", []string{readAccounts}, []string{"UPDATE accounts SET id = id"}, "COMMIT", []string{"own_write"}},
		{"write to another table", []string{readAccounts}, []string{"DELETE FROM audit_log"}, "COMMIT", []string{"shadowed"}},
		{"rolled back", []string{readAccounts}, []string{"UPDATE accounts SET id = id"}, "ROLLBACK", []string{"shadowed"}},
		{"no write", []string{readAccounts, "SELECT id FROM measurements"}, nil, "COMMIT", []string{"shadowed", "shadowed"}},
		{"only the read that depends on it", []string{readAccounts, "SELECT id FROM measurements"}, []string{"INSERT INTO measurements DEFAULT VALUES"}, "COMMIT", []string{"shadowed", "own_write"}},
		{"through a view", []string{"SELECT id FROM account_totals"}, []string{"DELETE FROM ledger_entries"}, "COMMIT", []string{"own_write"}},
		{"to a partition of the read's table", []string{"SELECT id FROM events"}, []string{"DELETE FROM events_a"}, "COMMIT", []string{"own_write"}},
		{"to the parent of the read's partition", []string{"SELECT id FROM events_a"}, []string{"DELETE FROM events"}, "COMMIT", []string{"own_write"}},
		{"truncate of another table", []string{readAccounts}, []string{"TRUNCATE audit_log"}, "COMMIT", []string{"shadowed"}},
		// CASCADE also truncates tables with foreign keys to audit_log, which
		// the catalog doesn't list.
		{"truncate cascade of another table", []string{readAccounts}, []string{"TRUNCATE audit_log CASCADE"}, "COMMIT", []string{"own_write"}},
		{"a write the classifier can't follow", []string{readAccounts}, []string{"CALL refresh_everything()"}, "COMMIT", []string{"own_write"}},
		{"a data-modifying CTE", []string{readAccounts}, []string{"WITH gone AS (DELETE FROM accounts RETURNING id) INSERT INTO audit_log SELECT id FROM gone"}, "COMMIT", []string{"own_write"}},
		{"a read of no table", []string{"SELECT 1"}, []string{"CALL refresh_everything()"}, "COMMIT", []string{"shadowed"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t, loadFixtureCatalog(t))
			h.run("BEGIN")
			h.status = 'T'
			for _, read := range test.reads {
				h.runHeld(read)
			}
			for _, write := range test.writes {
				h.run(write)
			}
			if names := eventNames(h.endBlock(test.end)); !slices.Equal(names, test.want) {
				t.Errorf("%s released %v, want %v", test.end, names, test.want)
			}
		})
	}
}

func TestAFailedWriteWritesNothing(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.run("BEGIN")
	h.status = 'T'
	h.runHeld(readAccounts)
	failed := h.statement("UPDATE accounts SET id = id")
	failed.SQLSTATE = "23505"
	h.runRecord(failed)
	h.status = 'E'
	// COMMIT of a failed transaction is tagged ROLLBACK.
	rollback := h.statement("COMMIT")
	rollback.CommandTag = "ROLLBACK"
	before := len(h.decisions.list())
	h.send(rollback)
	if names := eventNames(h.decisions.list()[before+1:]); !slices.Equal(names, []string{"shadowed"}) {
		t.Errorf("released %v, want the read shadowed", names)
	}
}

func TestAutocommitReadsAreNotHeld(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.expect(h.run(readAccounts), "shadowed")
}

func TestHeldJobIsCreatedAtRelease(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.run("BEGIN")
	h.status = 'T'
	h.runHeld(readAccounts)
	h.classifier.clock.(*testutil.ManualClock).Advance(5 * time.Second)
	released := h.classifier.clock.Now()
	events := h.endBlock("COMMIT")
	if len(events) != 1 || events[0].job == nil || !events[0].job.Created.Equal(released) {
		t.Fatalf("released %+v, want one job created at release", events)
	}
}

func TestSessionEndReleasesAsRollback(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.run("BEGIN")
	h.status = 'T'
	h.runHeld(readAccounts)
	h.run("UPDATE accounts SET id = id")
	before := len(h.decisions.list())
	h.sequence++
	h.send(model.StatementRecord{Kind: model.RecordSessionEnd, SessionID: 1, Sequence: h.sequence})
	// The server rolls back an open transaction at disconnect, so the
	// update never reaches the shadow.
	if names := eventNames(h.decisions.list()[before:]); !slices.Equal(names, []string{"shadowed"}) {
		t.Errorf("session end released %v", names)
	}
}

func TestDrainDropsHeldReads(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.run("BEGIN")
	h.status = 'T'
	h.runHeld(readAccounts)
	h.worker.dropPending()
	events := h.decisions.list()
	if last := events[len(events)-1]; last.name() != "drain" {
		t.Errorf("held read ended %s, want drain", last.name())
	}
	if held := h.classifier.held.Load(); held != 0 {
		t.Errorf("held bytes %d after the drain, want 0", held)
	}
}

func TestHoldIsBoundedByHeldBytes(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.classifier.config.MaxHeldBytes = recordCost(model.StatementRecord{Size: len(readAccounts)})
	h.run("BEGIN")
	h.status = 'T'
	h.runHeld(readAccounts)
	h.expect(h.run(readAccounts), "hold_full")
	if names := eventNames(h.endBlock("COMMIT")); !slices.Equal(names, []string{"shadowed"}) {
		t.Errorf("COMMIT released %v", names)
	}
	if held := h.classifier.held.Load(); held != 0 {
		t.Errorf("held bytes %d after release, want 0", held)
	}
}

// Held reads have their own allowance, so a full hold can't refuse the
// COMMIT that would release it.
func TestHeldReadsLeaveRoomForTheRecordsThatReleaseThem(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	cost := recordCost(model.StatementRecord{Size: len(readAccounts)})
	h.classifier.config.MaxInflightBytes, h.classifier.config.MaxHeldBytes = cost, cost
	h.run("BEGIN")
	h.status = 'T'
	h.runHeld(readAccounts)
	h.sequence++
	commit := model.StatementRecord{Kind: model.RecordStatement, SessionID: 1, Sequence: h.sequence, SQL: "COMMIT", Size: len(readAccounts), QueryIndex: -1}
	if !h.classifier.Send(commit) {
		t.Fatal("Send refused the COMMIT while a read was held")
	}
}

// Executes sent before one Sync from idle are one implicit transaction. A
// read that isn't last in it is held until the last arrives, and skipped
// with own_write if the unit then wrote its table. Each case's decisions
// are the last statement's, then the held read's.
func TestPipelinedExecutesAreOneUnit(t *testing.T) {
	cases := []struct {
		name string
		last string
		code model.SQLSTATE
		want []string
	}{
		{"a later write to the read's table", "UPDATE accounts SET id = id", "", []string{"not_select", "own_write"}},
		{"a later write to another table", "DELETE FROM audit_log", "", []string{"not_select", "shadowed"}},
		{"a later read", readAccounts, "", []string{"shadowed", "shadowed"}},
		{"a failed write rolls the unit back", "UPDATE accounts SET id = id", "23505", []string{"not_select", "shadowed"}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			h := newHarness(t, loadFixtureCatalog(t))
			before := len(h.decisions.list())
			h.send(h.pipelined(readAccounts))
			if after := len(h.decisions.list()); after != before {
				t.Fatalf("the pipelined read got %d decisions, want it held", after-before)
			}
			last := h.statement(test.last)
			last.SQLSTATE = test.code
			h.send(last)
			if names := eventNames(h.decisions.list()[before:]); !slices.Equal(names, test.want) {
				t.Errorf("the unit's end gave %v, want %v", names, test.want)
			}
		})
	}
}

// A single Execute and Sync from idle ends its unit, so its read isn't held.
func TestSingleExecuteIsNotHeld(t *testing.T) {
	h := newHarness(t, loadFixtureCatalog(t))
	h.expect(h.run(readAccounts), "shadowed")
}
