package session

import "github.com/hrbn/understudy/internal/model"

// settingsTracker keeps the ParameterStatus values the server has reported.
// It parses no SQL: the allowlist, the ignore list and the taint are the
// classifier's (design item 36a).
//
// The current values are an immutable slice, replaced on every change, so
// records can share it without copying.
type settingsTracker struct {
	reported []model.Setting
}

// report records a ParameterStatus value.
func (t *settingsTracker) report(name, value string) {
	for i, setting := range t.reported {
		if setting.Name != name {
			continue
		}
		if setting.Value == value {
			return
		}
		updated := make([]model.Setting, len(t.reported))
		copy(updated, t.reported)
		updated[i].Value = value
		t.reported = updated
		return
	}
	updated := make([]model.Setting, len(t.reported), len(t.reported)+1)
	copy(updated, t.reported)
	t.reported = append(updated, model.Setting{Name: name, Value: value})
}

// snapshot returns the current values. The caller must not change them.
func (t *settingsTracker) snapshot() []model.Setting { return t.reported }
