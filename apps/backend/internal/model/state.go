package model

import "slices"

// States lists every state of a run.
var States = []State{
	StateCreated, StateQueued, StateRunning, StateWaitingForTool, StateWaitingForApproval,
	StatePaused, StateCompleted, StateFailed, StateCancelled, StateTimedOut,
}

// transitions is the state table. The database trigger holds the same list.
var transitions = map[State][]State{
	StateCreated: {StateQueued},
	StateQueued:  {StateRunning, StateCancelled, StateTimedOut, StateFailed},
	StateRunning: {
		StateWaitingForTool, StateWaitingForApproval, StateQueued, StatePaused,
		StateCompleted, StateFailed, StateCancelled, StateTimedOut,
	},
	StateWaitingForTool:     {StateRunning, StateQueued, StateFailed},
	StateWaitingForApproval: {StateQueued, StateCancelled, StateTimedOut},
	StatePaused:             {StateQueued, StateCancelled, StateTimedOut},
}

func CanTransition(from, to State) bool { return slices.Contains(transitions[from], to) }

// Held means that a worker owns the run and has a lease on it.
func (s State) Held() bool { return s == StateRunning || s == StateWaitingForTool }

func (s State) Terminal() bool {
	return s == StateCompleted || s == StateFailed || s == StateCancelled || s == StateTimedOut
}
