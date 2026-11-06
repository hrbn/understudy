package session

// transactionTracker marks transaction units (design, Transaction tracking).
// A unit starts at the first statement after a ReadyForQuery with status I
// and ends at the next one. It parses no SQL: whether a unit is clean, and
// its isolation level, are decided by the classifier from the records in
// order.
type transactionTracker struct {
	// status is the last ReadyForQuery status: 'I', 'T' or 'E', or 0 before
	// the first.
	status     byte
	unitID     uint64
	position   int
	isUnitOpen bool
}

// unitPosition is where a statement falls in its unit.
type unitPosition struct {
	unitID       uint64
	position     int
	statusBefore byte
}

// nextStatement places a completed statement in its unit, starting a new
// unit if the last ReadyForQuery was I.
func (t *transactionTracker) nextStatement() unitPosition {
	if !t.isUnitOpen {
		t.unitID++
		t.position = 0
		t.isUnitOpen = true
	}
	t.position++
	return unitPosition{unitID: t.unitID, position: t.position, statusBefore: t.status}
}

// ready records a ReadyForQuery. Status I closes the unit.
func (t *transactionTracker) ready(status byte) {
	t.status = status
	if status == 'I' {
		t.isUnitOpen = false
	}
}
