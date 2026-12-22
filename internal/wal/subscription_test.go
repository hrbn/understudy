package wal

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/hrbn/understudy/internal/model"
)

type fakeValueQuerier struct {
	value     string
	isPresent bool
	err       error

	lastSQL    string
	lastParams []string
}

func (f *fakeValueQuerier) QueryValue(_ context.Context, sql string, params ...string) (string, bool, error) {
	f.lastSQL, f.lastParams = sql, params
	return f.value, f.isPresent, f.err
}

func TestSubscriptionQueryByVersion(t *testing.T) {
	cases := []struct {
		versionNum      int
		wantLeaderCheck bool
	}{
		{150007, false},
		{160000, true},
		{180001, true},
		{190000, true},
	}
	for _, tc := range cases {
		querier := &fakeValueQuerier{value: "0/1", isPresent: true}
		source, err := NewSubscriptionSource(querier, "understudy_sub", tc.versionNum)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := source.Applied(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := strings.Contains(querier.lastSQL, "leader_pid IS NULL"); got != tc.wantLeaderCheck {
			t.Errorf("version %d: leader_pid filter = %v, want %v (%s)", tc.versionNum, got, tc.wantLeaderCheck, querier.lastSQL)
		}
		if !strings.Contains(querier.lastSQL, "relid IS NULL") {
			t.Errorf("version %d: table-sync workers aren't filtered out: %s", tc.versionNum, querier.lastSQL)
		}
		if len(querier.lastParams) != 1 || querier.lastParams[0] != "understudy_sub" {
			t.Errorf("params = %v", querier.lastParams)
		}
	}
}

func TestSubscriptionSourceRejectsOldShadow(t *testing.T) {
	if _, err := NewSubscriptionSource(&fakeValueQuerier{}, "understudy_sub", 140011); err == nil {
		t.Fatal("Postgres 14 shadow accepted")
	}
}

func TestSubscriptionSourceApplied(t *testing.T) {
	ctx := context.Background()
	querier := &fakeValueQuerier{value: "1/01C916D8", isPresent: true}
	source, err := NewSubscriptionSource(querier, "understudy_sub", 190000)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := source.Applied(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if want := model.LSN(1<<32 | 0x01C916D8); applied != want {
		t.Errorf("applied = %s, want %s", applied, want)
	}

	querier.isPresent = false
	if _, err := source.Applied(ctx); !errors.Is(err, ErrNoProgress) {
		t.Errorf("missing row or NULL: error %v, want ErrNoProgress", err)
	}

	connectionLost := errors.New("connection lost")
	querier.err = connectionLost
	if _, err := source.Applied(ctx); !errors.Is(err, connectionLost) {
		t.Errorf("query error: got %v", err)
	}

	querier.err, querier.isPresent, querier.value = nil, true, "not an lsn"
	if _, err := source.Applied(ctx); err == nil || errors.Is(err, ErrNoProgress) {
		t.Errorf("malformed value: error %v, want a parse error", err)
	}
}
