// Package idgen creates identifiers behind an interface so tests can make them predictable.
package idgen

import "github.com/google/uuid"

type Generator interface {
	New() (uuid.UUID, error)
}

// V7 creates time-ordered UUIDs, which keep B-tree inserts local and make the ID usable as a cursor.
type V7 struct{}

func (V7) New() (uuid.UUID, error) { return uuid.NewV7() }
