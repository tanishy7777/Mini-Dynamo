package node

import (
	"context"

	"minidynamo/internal/store"
	"minidynamo/internal/vectorclock"
	kvstorepb "minidynamo/proto"
)

func (n *Node) ReplicaPut(ctx context.Context, req *kvstorepb.ReplicaPutRequest) (*kvstorepb.ReplicaPutResponse, error) {
	versions := versionsFromPB(req.Versions)
	if err := n.store.Put(req.Key, versions); err != nil {
		return &kvstorepb.ReplicaPutResponse{Ok: false, Error: err.Error()}, nil
	}
	if req.Hinted && req.TargetReplica != "" {
		n.addHint(req.Key, versions, req.TargetReplica)
	}
	return &kvstorepb.ReplicaPutResponse{Ok: true}, nil
}

func (n *Node) ReplicaGet(ctx context.Context, req *kvstorepb.ReplicaGetRequest) (*kvstorepb.ReplicaGetResponse, error) {
	versions, _ := n.store.Get(req.Key)
	return &kvstorepb.ReplicaGetResponse{Ok: true, Key: req.Key, Versions: versionsToPB(versions)}, nil
}

func (n *Node) Health(ctx context.Context, req *kvstorepb.HealthRequest) (*kvstorepb.HealthResponse, error) {
	return &kvstorepb.HealthResponse{Status: "ok", NodeId: n.cfg.NodeID}, nil
}

func versionsToPB(versions []store.Version) []*kvstorepb.Version {
	out := make([]*kvstorepb.Version, 0, len(versions))
	for _, version := range versions {
		out = append(out, &kvstorepb.Version{
			Value:              version.Value,
			Clock:              clockToPB(version.Clock),
			TimestampUnixNanos: version.Timestamp,
			Tombstone:          version.Tombstone,
		})
	}
	return out
}

func versionsFromPB(versions []*kvstorepb.Version) []store.Version {
	out := make([]store.Version, 0, len(versions))
	for _, version := range versions {
		out = append(out, store.Version{
			Value:     version.Value,
			Clock:     clockFromPB(version.Clock),
			Timestamp: version.TimestampUnixNanos,
			Tombstone: version.Tombstone,
		})
	}
	return out
}

func clockToPB(clock vectorclock.Clock) []*kvstorepb.VectorClockEntry {
	out := make([]*kvstorepb.VectorClockEntry, 0, len(clock))
	for nodeID, counter := range clock {
		out = append(out, &kvstorepb.VectorClockEntry{NodeId: nodeID, Counter: counter})
	}
	return out
}

func clockFromPB(entries []*kvstorepb.VectorClockEntry) vectorclock.Clock {
	clock := vectorclock.Clock{}
	for _, entry := range entries {
		clock[entry.NodeId] = entry.Counter
	}
	return clock
}
