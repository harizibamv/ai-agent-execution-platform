package model

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// This copy of the table in docs/DESIGN.md is written out again on purpose, so that a change to the
// code must be made twice.
func TestR2_OnlyListedTransitionsAreAllowed(t *testing.T) {
	allowed := map[State][]State{
		"CREATED":              {"QUEUED"},
		"QUEUED":               {"RUNNING", "CANCELLED", "TIMED_OUT", "FAILED"},
		"RUNNING":              {"WAITING_FOR_TOOL", "WAITING_FOR_APPROVAL", "QUEUED", "PAUSED", "COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"},
		"WAITING_FOR_TOOL":     {"RUNNING", "QUEUED", "FAILED"},
		"WAITING_FOR_APPROVAL": {"QUEUED", "CANCELLED", "TIMED_OUT"},
		"PAUSED":               {"QUEUED", "CANCELLED", "TIMED_OUT"},
	}
	assert.Len(t, States, 10)
	for _, from := range States {
		for _, to := range States {
			assert.Equal(t, assert.ObjectsAreEqual(true, contains(allowed[from], to)), CanTransition(from, to), "%s to %s", from, to)
		}
	}
	assert.False(t, CanTransition("QUEUED", "NONSENSE"))
	assert.False(t, CanTransition("NONSENSE", "QUEUED"))
}

func contains(list []State, s State) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
