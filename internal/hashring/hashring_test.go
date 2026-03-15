package hashring

import (
	"testing"

	"minidynamo/internal/cluster"
)

func TestPreferenceList(t *testing.T) {
	nodes := []cluster.Node{{ID: "a", APIAddr: "a"}, {ID: "b", APIAddr: "b"}, {ID: "c", APIAddr: "c"}, {ID: "d", APIAddr: "d"}}
	r := New(nodes, 32)
	prefs := r.PreferenceList("user:1", 3)
	if len(prefs) != 3 {
		t.Fatalf("expected 3 replicas, got %d", len(prefs))
	}
	seen := map[string]bool{}
	for _, n := range prefs {
		if seen[n.ID] {
			t.Fatalf("duplicate node %s", n.ID)
		}
		seen[n.ID] = true
	}
	if got := r.PreferenceList("user:1", 3); got[0].ID != prefs[0].ID {
		t.Fatalf("placement should be stable")
	}
}
