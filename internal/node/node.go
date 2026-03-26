package node

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"minidynamo/internal/cluster"
	"minidynamo/internal/hashring"
	"minidynamo/internal/store"
	"minidynamo/internal/vectorclock"
	kvstorepb "minidynamo/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Node struct {
	kvstorepb.UnimplementedReplicaServiceServer

	cfg    cluster.Config
	ring   hashring.Ring
	store  store.Store
	client *http.Client

	hintsMu sync.Mutex
	hints   []hint
	conns   sync.Map

	requests           atomic.Int64
	errors             atomic.Int64
	quorumTimeouts     atomic.Int64
	staleReads         atomic.Int64
	conflicts          atomic.Int64
	readRepairs        atomic.Int64
	antiEntropyRepairs atomic.Int64
	localCounter       atomic.Uint64

	latMu     sync.Mutex
	latencies []int64
}

func New(cfg cluster.Config, st store.Store) *Node {
	timeout := time.Duration(cfg.ReplicaTimeoutMS) * time.Millisecond
	return &Node{
		cfg:    cfg,
		ring:   hashring.New(cfg.Nodes, cfg.VNodes),
		store:  st,
		client: &http.Client{Timeout: timeout},
	}
}

func (n *Node) Serve(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /kv/", n.handlePut)
	mux.HandleFunc("GET /kv/", n.handleGet)
	mux.HandleFunc("DELETE /kv/", n.handleDelete)
	mux.HandleFunc("PUT /internal/replica", n.handleReplicaPut)
	mux.HandleFunc("GET /internal/replica/", n.handleReplicaGet)
	mux.HandleFunc("GET /internal/keys", n.handleKeys)
	mux.HandleFunc("GET /internal/digest", n.handleDigest)
	mux.HandleFunc("GET /healthz", n.handleHealth)
	mux.HandleFunc("GET /metrics", n.handleMetrics)

	server := &http.Server{Addr: n.cfg.ListenAddr, Handler: n.withMetrics(mux)}
	grpcServer, grpcErr := n.startGRPC(ctx)
	if grpcErr != nil {
		return grpcErr
	}
	go n.hintedHandoffLoop(ctx)
	go n.antiEntropyLoop(ctx)
	go func() {
		<-ctx.Done()
		n.closeReplicaConns()
		grpcServer.GracefulStop()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	log.Printf("node=%s http=%s grpc=%s", n.cfg.NodeID, n.cfg.ListenAddr, n.cfg.GRPCAddr)
	err := server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

func (n *Node) startGRPC(ctx context.Context) (*grpc.Server, error) {
	lis, err := net.Listen("tcp", n.cfg.GRPCAddr)
	if err != nil {
		return nil, err
	}
	server := grpc.NewServer()
	kvstorepb.RegisterReplicaServiceServer(server, n)
	go func() {
		if err := server.Serve(lis); err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				log.Printf("grpc server stopped: %v", err)
			}
		}
	}()
	return server, nil
}

func (n *Node) withMetrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		n.requests.Add(1)
		next.ServeHTTP(w, r)
		n.recordLatency(time.Since(start).Milliseconds())
	})
}

func (n *Node) handlePut(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	var req PutRequest
	req.Key = key
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, PutResponse{Error: err.Error()})
		return
	}
	if req.Key == "" {
		req.Key = key
	}
	if req.Key == "" {
		writeJSON(w, http.StatusBadRequest, PutResponse{Error: "key is required"})
		return
	}
	clock := n.nextClock(req.Context)
	version := store.NewVersion(req.Value, clock, false)
	resp := n.writeQuorum(req.Key, []store.Version{version}, quorumOrDefault(req.W, n.cfg.WriteW))
	resp.Clock = clock
	status := http.StatusOK
	if !resp.OK {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, resp)
}

func (n *Node) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	var req DeleteRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	if req.Key == "" {
		req.Key = key
	}
	if req.Key == "" {
		writeJSON(w, http.StatusBadRequest, PutResponse{Error: "key is required"})
		return
	}
	clock := n.nextClock(req.Context)
	version := store.NewVersion("", clock, true)
	resp := n.writeQuorum(req.Key, []store.Version{version}, quorumOrDefault(req.W, n.cfg.WriteW))
	resp.Clock = clock
	status := http.StatusOK
	if !resp.OK {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, resp)
}

func (n *Node) handleGet(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	required := n.cfg.ReadR
	if raw := r.URL.Query().Get("r"); raw != "" {
		required = quorumOrDefault(mustAtoi(raw), n.cfg.ReadR)
	}
	resp := n.readQuorum(key, required)
	status := http.StatusOK
	if !resp.OK {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, resp)
}

func (n *Node) writeQuorum(key string, versions []store.Version, required int) PutResponse {
	preferred := n.ring.PreferenceList(key, n.cfg.ReplicationN)
	type result struct {
		nodeID string
		err    error
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(n.cfg.ReplicaTimeoutMS)*time.Millisecond)
	defer cancel()
	ch := make(chan result, len(preferred))
	for _, replica := range preferred {
		replica := replica
		go func() {
			err := n.replicaPut(ctx, replica, key, versions, "", false)
			ch <- result{nodeID: replica.ID, err: err}
		}()
	}
	acks := 0
	replicas := []string{}
	hintedNodes := []string{}
	failedPreferred := []string{}
	for i := 0; i < len(preferred); i++ {
		select {
		case res := <-ch:
			if res.err == nil {
				acks++
				replicas = append(replicas, res.nodeID)
				if acks >= required {
					return PutResponse{OK: true, Acks: acks, Required: required, Replicas: replicas, HintedNodes: hintedNodes}
				}
			} else {
				failedPreferred = append(failedPreferred, res.nodeID)
			}
		case <-ctx.Done():
			n.quorumTimeouts.Add(1)
			for _, replica := range preferred {
				if !containsString(replicas, replica.ID) && !containsString(failedPreferred, replica.ID) {
					failedPreferred = append(failedPreferred, replica.ID)
				}
			}
			return n.trySloppyQuorum(key, versions, required, acks, replicas, hintedNodes, preferred, failedPreferred)
		}
	}
	return n.trySloppyQuorum(key, versions, required, acks, replicas, hintedNodes, preferred, failedPreferred)
}

func (n *Node) trySloppyQuorum(key string, versions []store.Version, required, acks int, replicas, hintedNodes []string, preferred []cluster.Node, failedPreferred []string) PutResponse {
	if acks >= required {
		return PutResponse{OK: true, Acks: acks, Required: required, Replicas: replicas, HintedNodes: hintedNodes}
	}
	fallbacks := n.fallbackCandidates(preferred)
	if len(failedPreferred) == 0 {
		for _, replica := range preferred {
			if !containsString(replicas, replica.ID) {
				failedPreferred = append(failedPreferred, replica.ID)
			}
		}
	}
	hintIdx := 0
	for _, fallback := range fallbacks {
		if acks >= required {
			break
		}
		if hintIdx >= len(failedPreferred) {
			break
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(n.cfg.ReplicaTimeoutMS)*time.Millisecond)
		target := failedPreferred[hintIdx]
		err := n.replicaPut(ctx, fallback, key, versions, target, true)
		cancel()
		if err == nil {
			acks++
			replicas = append(replicas, fallback.ID)
			hintedNodes = append(hintedNodes, fallback.ID+"->"+target)
			hintIdx++
		}
	}
	if acks >= required {
		return PutResponse{OK: true, Acks: acks, Required: required, Replicas: replicas, HintedNodes: hintedNodes}
	}
	n.errors.Add(1)
	return PutResponse{OK: false, Acks: acks, Required: required, Replicas: replicas, HintedNodes: hintedNodes, Error: "insufficient write quorum"}
}

func (n *Node) readQuorum(key string, required int) GetResponse {
	preferred := n.ring.PreferenceList(key, n.cfg.ReplicationN)
	type result struct {
		node     cluster.Node
		versions []store.Version
		err      error
	}
	ch := make(chan result, len(preferred))
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(n.cfg.ReplicaTimeoutMS)*time.Millisecond)
	defer cancel()
	for _, replica := range preferred {
		replica := replica
		go func() {
			versions, err := n.replicaGet(ctx, replica, key)
			ch <- result{node: replica, versions: versions, err: err}
		}()
	}
	acks := 0
	replicas := []string{}
	merged := []store.Version{}
	staleTargets := []cluster.Node{}
	for i := 0; i < len(preferred); i++ {
		select {
		case res := <-ch:
			if res.err == nil {
				acks++
				replicas = append(replicas, res.node.ID)
				before := len(merged)
				merged = store.MergeVersions(merged, res.versions)
				if before > 0 && !sameVersions(merged, res.versions) {
					staleTargets = append(staleTargets, res.node)
				}
				if acks >= required {
					conflict := len(nonTombstone(merged)) > 1
					if conflict {
						n.conflicts.Add(1)
					}
					n.repairAsync(key, merged, preferred, staleTargets)
					return GetResponse{OK: true, Key: key, Versions: nonTombstone(merged), Acks: acks, Required: required, Replicas: replicas, Conflict: conflict}
				}
			}
		case <-ctx.Done():
			n.quorumTimeouts.Add(1)
			n.errors.Add(1)
			return GetResponse{OK: false, Key: key, Acks: acks, Required: required, Replicas: replicas, Error: "read quorum timeout"}
		}
	}
	n.errors.Add(1)
	return GetResponse{OK: false, Key: key, Acks: acks, Required: required, Replicas: replicas, Error: "insufficient read quorum"}
}

func (n *Node) fallbackCandidates(preferred []cluster.Node) []cluster.Node {
	out := []cluster.Node{}
	seen := map[string]bool{}
	for _, p := range preferred {
		seen[p.ID] = true
	}
	for _, candidate := range n.cfg.Nodes {
		if !seen[candidate.ID] {
			out = append(out, candidate)
			seen[candidate.ID] = true
		}
	}
	return out
}

func (n *Node) replicaPut(ctx context.Context, replica cluster.Node, key string, versions []store.Version, target string, hinted bool) error {
	if replica.ID == n.cfg.NodeID {
		if err := n.store.Put(key, versions); err != nil {
			return err
		}
		if hinted {
			n.addHint(key, versions, target)
		}
		return nil
	}
	if replica.GRPCAddr == "" {
		return fmt.Errorf("missing grpc address for %s", replica.ID)
	}
	conn, err := n.replicaConn(ctx, replica.GRPCAddr)
	if err != nil {
		return err
	}
	client := kvstorepb.NewReplicaServiceClient(conn)
	resp, err := client.ReplicaPut(ctx, &kvstorepb.ReplicaPutRequest{
		Key:           key,
		Versions:      versionsToPB(versions),
		TargetReplica: target,
		Hinted:        hinted,
	})
	if err != nil {
		return err
	}
	if !resp.Ok {
		return fmt.Errorf("replica put failed: %s", resp.Error)
	}
	return nil
}

func (n *Node) replicaGet(ctx context.Context, replica cluster.Node, key string) ([]store.Version, error) {
	if replica.ID == n.cfg.NodeID {
		versions, _ := n.store.Get(key)
		return versions, nil
	}
	if replica.GRPCAddr == "" {
		return nil, fmt.Errorf("missing grpc address for %s", replica.ID)
	}
	conn, err := n.replicaConn(ctx, replica.GRPCAddr)
	if err != nil {
		return nil, err
	}
	client := kvstorepb.NewReplicaServiceClient(conn)
	resp, err := client.ReplicaGet(ctx, &kvstorepb.ReplicaGetRequest{Key: key})
	if err != nil {
		return nil, err
	}
	if !resp.Ok {
		return nil, fmt.Errorf("replica get failed: %s", resp.Error)
	}
	return versionsFromPB(resp.Versions), nil
}

func (n *Node) handleReplicaPut(w http.ResponseWriter, r *http.Request) {
	var req ReplicaPutRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := n.store.Put(req.Key, req.Versions); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if req.Hinted && req.TargetReplica != "" {
		n.addHint(req.Key, req.Versions, req.TargetReplica)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (n *Node) handleReplicaGet(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/internal/replica/")
	versions, _ := n.store.Get(key)
	writeJSON(w, http.StatusOK, ReplicaGetResponse{OK: true, Key: key, Versions: versions})
}

func (n *Node) handleKeys(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, n.store.Keys())
}

func (n *Node) handleDigest(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"digest": n.store.Digest()})
}

func (n *Node) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "node_id": n.cfg.NodeID})
}

func (n *Node) handleMetrics(w http.ResponseWriter, r *http.Request) {
	n.hintsMu.Lock()
	hints := int64(len(n.hints))
	n.hintsMu.Unlock()
	p50, p95, p99 := n.percentiles()
	writeJSON(w, http.StatusOK, Metrics{
		NodeID: n.cfg.NodeID, Requests: n.requests.Load(), Errors: n.errors.Load(),
		QuorumTimeouts: n.quorumTimeouts.Load(), StaleReads: n.staleReads.Load(),
		Conflicts: n.conflicts.Load(), ReadRepairs: n.readRepairs.Load(),
		AntiEntropyRepairs: n.antiEntropyRepairs.Load(), HintsQueued: hints,
		P50Millis: p50, P95Millis: p95, P99Millis: p99,
	})
}

func (n *Node) addHint(key string, versions []store.Version, target string) {
	n.hintsMu.Lock()
	defer n.hintsMu.Unlock()
	n.hints = append(n.hints, hint{Key: key, Versions: versions, TargetReplica: target, CreatedAt: time.Now().UnixNano()})
}

func (n *Node) hintedHandoffLoop(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.replayHints()
		}
	}
}

func (n *Node) replayHints() {
	n.hintsMu.Lock()
	hints := append([]hint{}, n.hints...)
	n.hintsMu.Unlock()
	if len(hints) == 0 {
		return
	}
	remaining := []hint{}
	for _, h := range hints {
		target, ok := n.lookupNode(h.TargetReplica)
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(n.cfg.ReplicaTimeoutMS)*time.Millisecond)
		err := n.replicaPut(ctx, target, h.Key, h.Versions, "", false)
		cancel()
		if err != nil {
			remaining = append(remaining, h)
		}
	}
	n.hintsMu.Lock()
	n.hints = remaining
	n.hintsMu.Unlock()
}

func (n *Node) repairAsync(key string, versions []store.Version, preferred, staleTargets []cluster.Node) {
	if len(versions) == 0 {
		return
	}
	for _, replica := range preferred {
		replica := replica
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(n.cfg.ReplicaTimeoutMS)*time.Millisecond)
			defer cancel()
			if err := n.replicaPut(ctx, replica, key, versions, "", false); err == nil {
				n.readRepairs.Add(1)
			}
		}()
	}
	if len(staleTargets) > 0 {
		n.staleReads.Add(1)
	}
}

func (n *Node) antiEntropyLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.runAntiEntropyOnce()
		}
	}
}

func (n *Node) runAntiEntropyOnce() {
	for _, key := range n.store.Keys() {
		preferred := n.ring.PreferenceList(key, n.cfg.ReplicationN)
		versions, _ := n.store.Get(key)
		for _, replica := range preferred {
			if replica.ID == n.cfg.NodeID {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Duration(n.cfg.ReplicaTimeoutMS)*time.Millisecond)
			err := n.replicaPut(ctx, replica, key, versions, "", false)
			cancel()
			if err == nil {
				n.antiEntropyRepairs.Add(1)
			}
		}
	}
}

func (n *Node) lookupNode(id string) (cluster.Node, bool) {
	for _, node := range n.cfg.Nodes {
		if node.ID == id {
			return node, true
		}
	}
	return cluster.Node{}, false
}

func (n *Node) recordLatency(ms int64) {
	n.latMu.Lock()
	defer n.latMu.Unlock()
	n.latencies = append(n.latencies, ms)
	if len(n.latencies) > 10000 {
		n.latencies = n.latencies[len(n.latencies)-10000:]
	}
}

func (n *Node) replicaConn(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	if cached, ok := n.conns.Load(addr); ok {
		return cached.(*grpc.ClientConn), nil
	}
	conn, err := grpc.DialContext(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		return nil, err
	}
	actual, loaded := n.conns.LoadOrStore(addr, conn)
	if loaded {
		_ = conn.Close()
		return actual.(*grpc.ClientConn), nil
	}
	return conn, nil
}

func (n *Node) closeReplicaConns() {
	n.conns.Range(func(_, value any) bool {
		_ = value.(*grpc.ClientConn).Close()
		return true
	})
}

func (n *Node) nextClock(context vectorclock.Clock) vectorclock.Clock {
	clock := context.Clone()
	for {
		current := n.localCounter.Load()
		base := current
		if clock[n.cfg.NodeID] > base {
			base = clock[n.cfg.NodeID]
		}
		next := base + 1
		if n.localCounter.CompareAndSwap(current, next) {
			clock[n.cfg.NodeID] = next
			return clock
		}
	}
}

func (n *Node) percentiles() (int64, int64, int64) {
	n.latMu.Lock()
	defer n.latMu.Unlock()
	if len(n.latencies) == 0 {
		return 0, 0, 0
	}
	cp := append([]int64{}, n.latencies...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	return cp[len(cp)*50/100], cp[len(cp)*95/100], cp[len(cp)*99/100]
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func quorumOrDefault(v, fallback int) int {
	if v <= 0 {
		return fallback
	}
	return v
}

func mustAtoi(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

func containsNode(nodes []cluster.Node, id string) bool {
	for _, n := range nodes {
		if n.ID == id {
			return true
		}
	}
	return false
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func sameVersions(a, b []store.Version) bool {
	aj, _ := json.Marshal(store.MergeVersions(nil, a))
	bj, _ := json.Marshal(store.MergeVersions(nil, b))
	return string(aj) == string(bj)
}

func nonTombstone(in []store.Version) []store.Version {
	out := make([]store.Version, 0, len(in))
	for _, v := range in {
		if !v.Tombstone {
			out = append(out, v)
		}
	}
	return out
}
