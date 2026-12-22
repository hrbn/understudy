package session

import "time"

// requestKind is what a frontend message asks the server for, and so which
// backend messages answer it (design item 22).
type requestKind uint8

const (
	requestParse             requestKind = iota + 1 // ParseComplete
	requestBind                                     // BindComplete
	requestDescribeStatement                        // ParameterDescription, then RowDescription or NoData
	requestDescribePortal                           // RowDescription or NoData
	requestExecute                                  // DataRows, then CommandComplete, EmptyQueryResponse or PortalSuspended; or COPY
	requestClose                                    // CloseComplete
	requestSync                                     // ReadyForQuery
	requestQuery                                    // per statement: rows or COPY, then CommandComplete or EmptyQueryResponse; then ReadyForQuery
	requestFunctionCall                             // FunctionCallResponse, then ReadyForQuery
	// requestCopyEnd marks a client's CopyDone or CopyFail. It expects no
	// reply; it tells the end of a COPY FROM which Syncs the server ignored.
	requestCopyEnd
)

var requestKindNames = map[requestKind]string{
	requestParse: "Parse", requestBind: "Bind", requestDescribeStatement: "Describe statement",
	requestDescribePortal: "Describe portal", requestExecute: "Execute", requestClose: "Close",
	requestSync: "Sync", requestQuery: "Query", requestFunctionCall: "FunctionCall",
	requestCopyEnd: "CopyDone",
}

func (k requestKind) String() string { return requestKindNames[k] }

type copyState uint8

const (
	copyNone copyState = iota
	copyIn
	copyOut
)

// request is one pending frontend message. Only the fields its kind uses are
// set.
type request struct {
	kind   requestKind
	sentAt time.Time
	// isLarge marks a message over session.max_decoded_message, observed by
	// its prefix only.
	isLarge bool

	// Parse, Bind, Describe and Close name a statement or a portal.
	statementName string
	portalName    string
	// Close and Describe target 'S' (statement) or 'P' (portal).
	target byte

	// Parse and Query carry SQL.
	sql       string
	paramOIDs []uint32

	// Bind carries deep-copied parameters.
	params        [][]byte
	paramFormats  []int16
	resultFormats []int16

	// Execute's row limit, 0 for none.
	rowLimit int32

	// Progress while the request is at the head of the queue.
	hasFirstReply bool
	copy          copyState
	// Query only: statements completed so far, and whether an error ended
	// the rest.
	statementsDone int
	hasFailed      bool
}

// maxPendingRequests bounds the queue. A client that pipelines more than
// this without reading replies switches the session to pass-through, which
// frees the queue, so a session's memory doesn't grow with pipeline depth.
const maxPendingRequests = 100_000

// pendingQueue is the FIFO of requests awaiting replies. The client-to-
// primary loop pushes and the primary-to-client loop pops, both holding the
// observer's mutex.
type pendingQueue struct {
	requests []*request
}

func (q *pendingQueue) push(pending *request) { q.requests = append(q.requests, pending) }

func (q *pendingQueue) len() int { return len(q.requests) }

func (q *pendingQueue) head() *request {
	if len(q.requests) == 0 {
		return nil
	}
	return q.requests[0]
}

func (q *pendingQueue) pop() *request {
	if len(q.requests) == 0 {
		return nil
	}
	head := q.requests[0]
	q.requests[0] = nil
	q.requests = q.requests[1:]
	if len(q.requests) == 0 {
		// Reuse the backing array from the start.
		q.requests = q.requests[:0:0]
	}
	return head
}

func (q *pendingQueue) clear() { q.requests = nil }

// dropStaleCopyEnds pops CopyDone markers at the head. A marker reaches the
// head only when the server ignored the CopyDone (after a COPY that had
// already failed), so it expects nothing.
func (q *pendingQueue) dropStaleCopyEnds() {
	for head := q.head(); head != nil && head.kind == requestCopyEnd; head = q.head() {
		q.pop()
	}
}

// finishCopyIn runs when a COPY FROM ends. The server ignores Sync and Flush
// during copy-in, and libpq sends a Sync before it knows the command was a
// COPY, so Syncs between the COPY's request and the client's CopyDone got no
// reply. They and the marker are removed.
func (q *pendingQueue) finishCopyIn() {
	markerIndex := -1
	for i := 1; i < len(q.requests); i++ {
		if q.requests[i].kind == requestCopyEnd {
			markerIndex = i
			break
		}
	}
	if markerIndex < 0 {
		return
	}
	kept := q.requests[:1]
	for i := 1; i < len(q.requests); i++ {
		if i < markerIndex && q.requests[i].kind == requestSync {
			continue
		}
		if i == markerIndex {
			continue
		}
		kept = append(kept, q.requests[i])
	}
	for i := len(kept); i < len(q.requests); i++ {
		q.requests[i] = nil
	}
	q.requests = kept
}

// discardUntilSync pops the requests the server skips after an error in
// the extended protocol: everything up to the next Sync. It reports whether
// a Sync was found; if not, the client hasn't sent it yet.
func (q *pendingQueue) discardUntilSync() (skipped []*request, hasSync bool) {
	for head := q.head(); head != nil; head = q.head() {
		if head.kind == requestSync {
			return skipped, true
		}
		skipped = append(skipped, q.pop())
	}
	return skipped, false
}
