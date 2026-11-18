package main

import (
	"bytes"
	"math/rand/v2"
	"regexp"
	"testing"
	"time"
)

func TestMixWeightsSumTo100(t *testing.T) {
	total := 0
	for _, part := range mix {
		total += part.weight
	}
	if total != 100 {
		t.Fatalf("mix weights sum to %d", total)
	}
}

func TestPickKindFollowsTheWeights(t *testing.T) {
	countByKind := map[queryKind]int{}
	for roll := range 100 {
		countByKind[pickKind(roll)]++
	}
	for _, part := range mix {
		if countByKind[part.kind] != part.weight {
			t.Errorf("%s: %d of 100 rolls, want %d", part.kind, countByKind[part.kind], part.weight)
		}
	}
}

// Writes are the autocommit insert and update plus the transaction's insert:
// 35% of queries, so 70 a second at the default 200.
func TestWriteShareIs35Percent(t *testing.T) {
	writes := 0
	for _, part := range mix {
		switch part.kind {
		case insertEntry, updateAccount, readBeforeWrite:
			writes += part.weight
		}
	}
	if writes != 35 {
		t.Fatalf("write share %d%%, want 35%%", writes)
	}
}

func TestMonthStarts(t *testing.T) {
	now := time.Date(2026, time.March, 15, 10, 0, 0, 0, time.UTC)
	starts := monthStarts(now, 13)
	if len(starts) != 13 {
		t.Fatalf("got %d months", len(starts))
	}
	if want := time.Date(2025, time.March, 1, 0, 0, 0, 0, time.UTC); !starts[0].Equal(want) {
		t.Errorf("first month %v, want %v", starts[0], want)
	}
	if want := time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC); !starts[12].Equal(want) {
		t.Errorf("last month %v, want %v", starts[12], want)
	}
}

func TestAmountFormat(t *testing.T) {
	valid := regexp.MustCompile(`^-?\d{1,3}\.\d{6}$`)
	generator := &client{random: rand.New(rand.NewPCG(1, 2))}
	hasSubCent, hasWholeCents := false, false
	for range 1000 {
		amount := generator.amount()
		if !valid.MatchString(amount) {
			t.Fatalf("amount %q", amount)
		}
		if amount[len(amount)-4:] == "0000" {
			hasWholeCents = true
		} else {
			hasSubCent = true
		}
	}
	if !hasSubCent || !hasWholeCents {
		t.Fatalf("sub-cent %v, whole cents %v: want both", hasSubCent, hasWholeCents)
	}
}

func TestRunRejectsMissingDSN(t *testing.T) {
	t.Setenv("UNDERSTUDY_LOADGEN_DSN", "")
	var logs bytes.Buffer
	if code := run(nil, &bytes.Buffer{}, &logs); code != 2 {
		t.Fatalf("exit %d, want 2; log: %s", code, logs.String())
	}
}
