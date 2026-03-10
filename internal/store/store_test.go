package store

import (
	"testing"

	"minidynamo/internal/vectorclock"
)

func TestMergeVersionsDropsDominated(t *testing.T) {
	old := NewVersion("old", vectorclock.Clock{"n1": 1}, false)
	newer := NewVersion("new", vectorclock.Clock{"n1": 2}, false)
	merged := MergeVersions([]Version{old}, []Version{newer})
	if len(merged) != 1 || merged[0].Value != "new" {
		t.Fatalf("unexpected merge: %#v", merged)
	}
}

func TestMergeVersionsKeepsConcurrentSiblings(t *testing.T) {
	a := NewVersion("a", vectorclock.Clock{"n1": 1}, false)
	b := NewVersion("b", vectorclock.Clock{"n2": 1}, false)
	merged := MergeVersions([]Version{a}, []Version{b})
	if len(merged) != 2 {
		t.Fatalf("expected siblings, got %#v", merged)
	}
}
