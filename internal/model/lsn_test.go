package model

import "testing"

func TestParseLSN(t *testing.T) {
	cases := []struct {
		text string
		want LSN
	}{
		{"0/0", 0},
		{"0/16B3748", 0x16B3748},
		{"1/0", 1 << 32},
		{"FFFFFFFF/FFFFFFFF", LSN(^uint64(0))},
		{"a/b", 0xA<<32 | 0xB},
	}
	for _, tc := range cases {
		got, err := ParseLSN(tc.text)
		if err != nil {
			t.Fatalf("ParseLSN(%q): %v", tc.text, err)
		}
		if got != tc.want {
			t.Errorf("ParseLSN(%q) = %v, want %v", tc.text, got, tc.want)
		}
		if again, _ := ParseLSN(got.String()); again != got {
			t.Errorf("String round trip of %q gave %v", tc.text, again)
		}
	}
}

func TestParseLSNRejectsMalformed(t *testing.T) {
	for _, text := range []string{"", "16B3748", "0/", "/1", "G/1", "1/100000000"} {
		if _, err := ParseLSN(text); err == nil {
			t.Errorf("ParseLSN(%q) succeeded", text)
		}
	}
}

func TestBytesAfter(t *testing.T) {
	if got := LSN(100).BytesAfter(40); got != 60 {
		t.Errorf("BytesAfter = %d, want 60", got)
	}
	if got := LSN(40).BytesAfter(100); got != 0 {
		t.Errorf("BytesAfter of an earlier position = %d, want 0", got)
	}
}
