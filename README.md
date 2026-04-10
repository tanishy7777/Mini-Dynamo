# Mini-Dynamo

Mini-Dynamo is a Dynamo-inspired, always-writable distributed key-value store built in Go. It implements gRPC node-to-node replication, consistent hashing, 3-way replication, tunable quorum reads/writes, vector-clock conflict tracking, sloppy quorum, hinted handoff, read repair, anti-entropy repair, Docker-based chaos testing, and benchmark reporting.

In local 5-node Docker benchmarks, Mini-Dynamo sustained ~1.28K RPS with ~28.5 ms p95 latency and 100% write success during a single-node failure, then converged recovered replicas through hinted handoff, read repair, and anti-entropy repair.

## Quick Start

Run tests:

```powershell
go test ./...
```

Run one local node:

```powershell
go run ./cmd/minidynamo -config configs/node1.yaml
```

Run the 5-node Docker cluster:

```powershell
docker compose up --build
```

Write and read:

```powershell
$body = @{ value = "Ada" } | ConvertTo-Json
Invoke-RestMethod -Method Put -Uri http://localhost:8081/kv/user-1 -Body $body -ContentType "application/json"
Invoke-RestMethod -Method Get -Uri http://localhost:8081/kv/user-1
```

Benchmark:

```powershell
python scripts/benchmark.py --ops 2000 --concurrency 64 --write-ratio 0.25
```

Chaos demo:

```powershell
python scripts/chaos.py
```

## Architecture

Any node can coordinate a client request. The public demo/benchmark API is HTTP/JSON, while node-to-node replica reads/writes use gRPC generated from `proto/kvstore.proto`. For a key, the coordinator:

1. Uses consistent hashing to find the key's preference list.
2. Sends the operation to `N = 3` replicas.
3. Returns success after the configured quorum succeeds, default `R = 2`, `W = 2`.
4. Uses sloppy quorum when a preferred replica is down.
5. Stores hinted handoff records for unavailable preferred replicas.
6. Repairs stale replicas through read repair and periodic anti-entropy.

```mermaid
flowchart LR
    C["Client"] --> A["Coordinator node"]
    A --> H["Consistent hash ring"]
    H --> R1["Preferred replica 1"]
    H --> R2["Preferred replica 2"]
    H --> R3["Preferred replica 3"]
    A --> Q["Quorum: R/W"]
    Q --> S["Success after enough ACKs"]
    R3 -. "down/slow" .-> F["Fallback replica"]
    F --> HH["Hinted handoff"]
    HH --> R3
    A --> RR["Read repair"]
    RR --> R1
    RR --> R2
    RR --> R3
```

## API

The runnable API is HTTP/JSON:

```text
PUT    /kv/{key}
GET    /kv/{key}?r=2
DELETE /kv/{key}
GET    /healthz
GET    /metrics
```

The internal gRPC contract is captured in `proto/kvstore.proto` and generated into `proto/kvstore.pb.go` plus `proto/kvstore_grpc.pb.go`.

## Latest Local Benchmark

Against the 5-node Docker cluster:

```json
{
  "ops": 500,
  "success": 500,
  "success_rate": 1.0,
  "rps": 1282.46,
  "p50_ms": 23.44,
  "p95_ms": 28.5,
  "p99_ms": 33.98
}
```

Chaos test: killed `minidynamo-node4`, wrote successfully during failure, restarted the node, and confirmed final reads converged to the latest value.
