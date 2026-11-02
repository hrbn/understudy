package digest

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"unsafe"
)

// Type OIDs of the values that have a canonical form.
const (
	oidFloat4  = 700
	oidFloat8  = 701
	oidNumeric = 1700
)

type valueKind uint8

const (
	kindOther valueKind = iota
	kindNumericText
	kindNumericBinary
	kindFloat4Text
	kindFloat8Text
	kindFloat4Binary
	kindFloat8Binary
)

func kindOf(typeOID uint32, format int16) valueKind {
	isBinary := format == 1
	switch typeOID {
	case oidNumeric:
		if isBinary {
			return kindNumericBinary
		}
		return kindNumericText
	case oidFloat4:
		if isBinary {
			return kindFloat4Binary
		}
		return kindFloat4Text
	case oidFloat8:
		if isBinary {
			return kindFloat8Binary
		}
		return kindFloat8Text
	}
	return kindOther
}

// canonicalize appends the canonical form of value to scratch and returns it.
// It returns value unchanged when the kind has no canonical form or the value
// can't be parsed, so a malformed value is compared raw.
func canonicalize(kind valueKind, value []byte, scratch []byte) []byte {
	switch kind {
	case kindNumericText:
		return canonicalNumericText(value)
	case kindFloat4Text:
		return canonicalFloatText(value, 32, scratch)
	case kindFloat8Text:
		return canonicalFloatText(value, 64, scratch)
	case kindNumericBinary:
		return canonicalNumericBinary(value, scratch)
	case kindFloat4Binary:
		return canonicalFloat4Binary(value, scratch)
	case kindFloat8Binary:
		return canonicalFloat8Binary(value, scratch)
	}
	return value
}

// canonicalNumericText strips trailing fractional zeros and turns negative
// zero into zero. It returns a subslice of value, so it never allocates.
func canonicalNumericText(value []byte) []byte {
	dot := bytes.IndexByte(value, '.')
	if dot >= 0 && !bytes.ContainsAny(value, "eE") {
		end := len(value)
		for end > dot+1 && value[end-1] == '0' {
			end--
		}
		if end == dot+1 {
			end = dot
		}
		value = value[:end]
	}
	if len(value) >= 2 && value[0] == '-' && isAllZeros(value[1:]) {
		return value[1:]
	}
	return value
}

func isAllZeros(digits []byte) bool {
	for _, digit := range digits {
		if digit != '0' {
			return false
		}
	}
	return len(digits) > 0
}

// canonicalFloatText re-formats a float as the shortest decimal that parses
// back to the same value. NaN and the infinities are kept as Postgres prints
// them, and negative zero becomes zero.
func canonicalFloatText(value []byte, bitSize int, scratch []byte) []byte {
	if len(value) == 0 || isSpecialFloat(value) {
		return value
	}
	// ParseFloat doesn't keep its argument, so a string view of value is safe
	// and avoids an allocation per value.
	parsed, err := strconv.ParseFloat(unsafe.String(&value[0], len(value)), bitSize) //nolint:gosec // G103: read-only view, not kept past the call.
	if err != nil {
		return value
	}
	if parsed == 0 {
		parsed = 0
	}
	return strconv.AppendFloat(scratch[:0], parsed, 'g', -1, bitSize)
}

func isSpecialFloat(value []byte) bool {
	switch string(value) {
	case "NaN", "Infinity", "-Infinity":
		return true
	}
	return false
}

// canonicalNumericBinary rewrites a binary numeric with its display scale
// dropped and trailing zero digit groups removed. Zero, including negative
// zero, has one form. Layout: int16 ndigits, int16 weight, uint16 sign,
// uint16 dscale, then ndigits base-10000 int16 digits.
func canonicalNumericBinary(value []byte, scratch []byte) []byte {
	const header = 8
	if len(value) < header {
		return value
	}
	digitCount := int(int16(binary.BigEndian.Uint16(value[0:2]))) //nolint:gosec // G115: the wire field is a signed int16.
	weight := binary.BigEndian.Uint16(value[2:4])
	sign := binary.BigEndian.Uint16(value[4:6])
	if digitCount < 0 || len(value) != header+2*digitCount {
		return value
	}
	const (
		signPositive         = 0x0000
		signNegative         = 0x4000
		signNaN              = 0xC000
		signPositiveInfinity = 0xD000
		signNegativeInfinity = 0xF000
	)
	switch sign {
	case signPositive, signNegative:
	case signNaN, signPositiveInfinity, signNegativeInfinity:
		// NaN and the infinities carry no digits.
		return appendNumeric(scratch, nil, 0, sign)
	default:
		return value
	}
	digits := value[header:]
	for digitCount > 0 && digits[2*(digitCount-1)] == 0 && digits[2*(digitCount-1)+1] == 0 {
		digitCount--
	}
	if digitCount == 0 {
		return appendNumeric(scratch, nil, 0, signPositive)
	}
	return appendNumeric(scratch, digits[:2*digitCount], weight, sign)
}

func appendNumeric(scratch []byte, digits []byte, weight, sign uint16) []byte {
	out := scratch[:0]
	out = binary.BigEndian.AppendUint16(out, uint16(len(digits)/2)) //nolint:gosec // G115: at most the input's int16 digit count.
	out = binary.BigEndian.AppendUint16(out, weight)
	out = binary.BigEndian.AppendUint16(out, sign)
	out = binary.BigEndian.AppendUint16(out, 0)
	return append(out, digits...)
}

func canonicalFloat4Binary(value []byte, scratch []byte) []byte {
	if len(value) != 4 {
		return value
	}
	number := math.Float32frombits(binary.BigEndian.Uint32(value))
	switch {
	case number == 0:
		number = 0
	case number != number:
		number = float32(math.NaN())
	}
	return binary.BigEndian.AppendUint32(scratch[:0], math.Float32bits(number))
}

func canonicalFloat8Binary(value []byte, scratch []byte) []byte {
	if len(value) != 8 {
		return value
	}
	number := math.Float64frombits(binary.BigEndian.Uint64(value))
	switch {
	case number == 0:
		number = 0
	case math.IsNaN(number):
		number = math.NaN()
	}
	return binary.BigEndian.AppendUint64(scratch[:0], math.Float64bits(number))
}
