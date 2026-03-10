package vectorclock

import "testing"

func TestCompare(t *testing.T) {
	a := Clock{"n1": 2}
	b := Clock{"n1": 1}
	if Compare(a, b) != After {
		t.Fatalf("expected a after b")
	}
	if Compare(b, a) != Before {
		t.Fatalf("expected b before a")
	}
	c := Clock{"n2": 1}
	if Compare(a, c) != Concurrent {
		t.Fatalf("expected concurrent clocks")
	}
	if Compare(a, Clock{"n1": 2}) != Equal {
		t.Fatalf("expected equal clocks")
	}
}

func TestMergeAndIncrement(t *testing.T) {
	c := Clock{"a": 1}.Increment("b")
	merged := Merge(c, Clock{"a": 3, "b": 1})
	if merged["a"] != 3 || merged["b"] != 1 {
		t.Fatalf("unexpected merge: %#v", merged)
	}
}
