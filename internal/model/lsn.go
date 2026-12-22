package model

import (
	"fmt"
	"strconv"
	"strings"
)

// LSN is a Postgres write-ahead log position.
type LSN uint64

// ParseLSN parses the X/Y hexadecimal form Postgres prints.
func ParseLSN(text string) (LSN, error) {
	high, low, ok := strings.Cut(text, "/")
	if !ok {
		return 0, fmt.Errorf("lsn %q: missing '/'", text)
	}
	highValue, err := strconv.ParseUint(high, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("lsn %q: %w", text, err)
	}
	lowValue, err := strconv.ParseUint(low, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("lsn %q: %w", text, err)
	}
	return LSN(highValue<<32 | lowValue), nil
}

func (l LSN) String() string {
	return fmt.Sprintf("%X/%X", uint64(l)>>32, uint64(l)&0xFFFFFFFF)
}

// BytesAfter returns how many bytes l is past other, or 0 when it isn't.
func (l LSN) BytesAfter(other LSN) uint64 {
	if l <= other {
		return 0
	}
	return uint64(l - other)
}
