package digest

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
)

func TestCanonicalNumericText(t *testing.T) {
	cases := map[string]string{
		"1.500":     "1.5",
		"1.000":     "1",
		"100":       "100",
		"-0":        "0",
		"-0.000":    "0",
		"-1.10":     "-1.1",
		"0.000100":  "0.0001",
		"NaN":       "NaN",
		"Infinity":  "Infinity",
		"-Infinity": "-Infinity",
	}
	for input, want := range cases {
		got := canonicalize(kindNumericText, []byte(input), make([]byte, 0, 64))
		if string(got) != want {
			t.Errorf("numeric %q: got %q, want %q", input, got, want)
		}
	}
}

func TestCanonicalFloatText(t *testing.T) {
	cases := []struct {
		input string
		kind  valueKind
		want  string
	}{
		{"0.1", kindFloat8Text, "0.1"},
		{"0.10000000000000001", kindFloat8Text, "0.1"},
		{"-0", kindFloat8Text, "0"},
		{"1e+20", kindFloat8Text, "1e+20"},
		{"100000000000000000000", kindFloat8Text, "1e+20"},
		{"NaN", kindFloat8Text, "NaN"},
		{"-Infinity", kindFloat4Text, "-Infinity"},
		{"3.4028235e+38", kindFloat4Text, "3.4028235e+38"},
	}
	for _, tc := range cases {
		got := canonicalize(tc.kind, []byte(tc.input), make([]byte, 0, 64))
		if string(got) != tc.want {
			t.Errorf("float %q: got %q, want %q", tc.input, got, tc.want)
		}
	}
}

func binaryNumeric(weight, sign, displayScale uint16, digits ...uint16) []byte {
	out := binary.BigEndian.AppendUint16(nil, uint16(len(digits)))
	out = binary.BigEndian.AppendUint16(out, weight)
	out = binary.BigEndian.AppendUint16(out, sign)
	out = binary.BigEndian.AppendUint16(out, displayScale)
	for _, digit := range digits {
		out = binary.BigEndian.AppendUint16(out, digit)
	}
	return out
}

func TestCanonicalNumericBinary(t *testing.T) {
	scratch := make([]byte, 0, 64)
	// 1.5 with display scale 1 and 1.50 with display scale 2 and a trailing
	// zero group.
	oneAndHalf := canonicalize(kindNumericBinary, binaryNumeric(0, 0, 1, 1, 5000), scratch)
	oneAndHalf = append([]byte(nil), oneAndHalf...)
	padded := canonicalize(kindNumericBinary, binaryNumeric(0, 0, 6, 1, 5000, 0), make([]byte, 0, 64))
	if !bytes.Equal(oneAndHalf, padded) {
		t.Errorf("1.5 and 1.500000 differ: %x vs %x", oneAndHalf, padded)
	}
	positiveZero := append([]byte(nil), canonicalize(kindNumericBinary, binaryNumeric(0, 0, 2), scratch)...)
	negativeZero := canonicalize(kindNumericBinary, binaryNumeric(0, 0x4000, 2, 0), make([]byte, 0, 64))
	if !bytes.Equal(positiveZero, negativeZero) {
		t.Errorf("0.00 and -0 differ: %x vs %x", positiveZero, negativeZero)
	}
	malformed := []byte{0, 5, 0, 0}
	if got := canonicalize(kindNumericBinary, malformed, scratch); !bytes.Equal(got, malformed) {
		t.Error("a malformed numeric must be hashed as is")
	}
}

func TestCanonicalFloatBinary(t *testing.T) {
	negativeZero := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.Copysign(0, -1)))
	positiveZero := binary.BigEndian.AppendUint64(nil, 0)
	if got := canonicalize(kindFloat8Binary, negativeZero, make([]byte, 0, 8)); !bytes.Equal(got, positiveZero) {
		t.Errorf("-0 wasn't normalized: %x", got)
	}
	otherNaN := binary.BigEndian.AppendUint64(nil, 0x7FF8000000000001)
	defaultNaN := binary.BigEndian.AppendUint64(nil, math.Float64bits(math.NaN()))
	if got := canonicalize(kindFloat8Binary, otherNaN, make([]byte, 0, 8)); !bytes.Equal(got, defaultNaN) {
		t.Errorf("NaN payload wasn't normalized: %x", got)
	}
}

func FuzzCanonical(f *testing.F) {
	for _, seed := range []string{"1.500", "-0", "0.1", "NaN", "1e+20", "", "-", "1.2.3"} {
		f.Add(seed, uint8(kindNumericText))
		f.Add(seed, uint8(kindFloat8Text))
	}
	f.Add(string(binaryNumeric(0, 0, 2, 1, 5000, 0)), uint8(kindNumericBinary))
	f.Fuzz(func(t *testing.T, input string, kindNumber uint8) {
		kind := valueKind(kindNumber % 7)
		once := append([]byte(nil), canonicalize(kind, []byte(input), make([]byte, 0, len(input)+32))...)
		twice := canonicalize(kind, once, make([]byte, 0, len(once)+32))
		if !bytes.Equal(once, twice) {
			t.Fatalf("not idempotent for kind %d: %q -> %q -> %q", kind, input, once, twice)
		}
	})
}
