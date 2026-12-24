package shadow

import "github.com/hrbn/understudy/internal/jobconn"

// Conn is one shadow connection, under the shadow role. The recheck pool
// uses the same type on the primary, so both sides of a comparison run the
// job transaction the same way.
type Conn = jobconn.Conn

// Dialer opens a shadow connection under the shadow role.
type Dialer = jobconn.Dialer

// ResultLimits are the compare.* settings a shadow result needs.
type ResultLimits = jobconn.ResultLimits

// PgDialer returns a Dialer that connects with pgconn.
var PgDialer = jobconn.PgDialer
