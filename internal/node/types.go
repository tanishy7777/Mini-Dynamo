package node

import (
	"minidynamo/internal/store"
	"minidynamo/internal/vectorclock"
)

type PutRequest struct {
	Key     string            `json:"key"`
	Value   string            `json:"value"`
	Context vectorclock.Clock `json:"context,omitempty"`
	W       int               `json:"w,omitempty"`
}

type PutResponse struct {
	OK          bool              `json:"ok"`
	Acks        int               `json:"acks"`
	Required    int               `json:"required"`
	Clock       vectorclock.Clock `json:"clock,omitempty"`
	Replicas    []string          `json:"replicas,omitempty"`
	HintedNodes []string          `json:"hinted_nodes,omitempty"`
	Error       string            `json:"error,omitempty"`
}

type GetResponse struct {
	OK       bool            `json:"ok"`
	Key      string          `json:"key"`
	Versions []store.Version `json:"versions,omitempty"`
	Acks     int             `json:"acks"`
	Required int             `json:"required"`
	Replicas []string        `json:"replicas,omitempty"`
	Conflict bool            `json:"conflict"`
	Error    string          `json:"error,omitempty"`
}

type DeleteRequest struct {
	Key     string            `json:"key"`
	Context vectorclock.Clock `json:"context,omitempty"`
	W       int               `json:"w,omitempty"`
}

type ReplicaPutRequest struct {
	Key           string          `json:"key"`
	Versions      []store.Version `json:"versions"`
	TargetReplica string          `json:"target_replica,omitempty"`
	Hinted        bool            `json:"hinted"`
}

type ReplicaGetResponse struct {
	OK       bool            `json:"ok"`
	Key      string          `json:"key"`
	Versions []store.Version `json:"versions,omitempty"`
	Error    string          `json:"error,omitempty"`
}

type Metrics struct {
	NodeID             string `json:"node_id"`
	Requests           int64  `json:"requests"`
	Errors             int64  `json:"errors"`
	QuorumTimeouts     int64  `json:"quorum_timeouts"`
	StaleReads         int64  `json:"stale_reads"`
	Conflicts          int64  `json:"conflicts"`
	ReadRepairs        int64  `json:"read_repairs"`
	AntiEntropyRepairs int64  `json:"anti_entropy_repairs"`
	HintsQueued        int64  `json:"hints_queued"`
	P50Millis          int64  `json:"p50_ms"`
	P95Millis          int64  `json:"p95_ms"`
	P99Millis          int64  `json:"p99_ms"`
}

type hint struct {
	Key           string          `json:"key"`
	Versions      []store.Version `json:"versions"`
	TargetReplica string          `json:"target_replica"`
	CreatedAt     int64           `json:"created_at"`
}
