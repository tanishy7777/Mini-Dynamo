package node

import (
	"testing"

	"minidynamo/internal/cluster"
	"minidynamo/internal/store"
	"minidynamo/internal/vectorclock"
)

func TestLocalReadWriteQuorum(t *testing.T) {
	cfg := cluster.DefaultConfig()
	cfg.NodeID = "n1"
	cfg.ReplicationN = 1
	cfg.ReadR = 1
	cfg.WriteW = 1
	cfg.Nodes = []cluster.Node{{ID: "n1", APIAddr: "http://127.0.0.1:1"}}
	st, _ := store.NewMemory("")
	n := New(cfg, st)
	resp := n.writeQuorum("k", []store.Version{store.NewVersion("v", vectorclock.Clock{"n1": 1}, false)}, 1)
	if !resp.OK {
		t.Fatalf("write failed: %#v", resp)
	}
	got := n.readQuorum("k", 1)
	if !got.OK || len(got.Versions) != 1 || got.Versions[0].Value != "v" {
		t.Fatalf("unexpected read: %#v", got)
	}
}

func TestCoordinatorClockIsMonotonic(t *testing.T) {
	cfg := cluster.DefaultConfig()
	cfg.NodeID = "n1"
	cfg.Nodes = []cluster.Node{{ID: "n1", APIAddr: "http://127.0.0.1:1"}}
	st, _ := store.NewMemory("")
	n := New(cfg, st)

	first := n.nextClock(vectorclock.Clock{})
	second := n.nextClock(vectorclock.Clock{})
	if first["n1"] != 1 || second["n1"] != 2 {
		t.Fatalf("expected monotonic coordinator clock, got %#v then %#v", first, second)
	}
}
