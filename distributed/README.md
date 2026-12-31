# Distributed KVStore Extension

This extension runs three independent instances of the original C++ KVStore and places a Python TCP gateway in front of them.

## Implemented

- SHA-256 consistent-hash ring with 64 virtual nodes per storage node.
- Per-key placement on a primary and a second replica (replication factor 2 by default).
- Synchronous writes: `SET` succeeds only when every selected replica acknowledges the write.
- Reads query selected replicas and reject conflicting values rather than silently choosing one.
- `DEL` is replicated; `LIST` merges and de-duplicates records from all nodes.
- `CLUSTER` reports node reachability.
- Gateway handles multiple client connections with a threaded TCP server.

## Run

```bash
make
./distributed/start_cluster.sh
```

In another terminal:

```bash
./build/kvcli -h 127.0.0.1 -p 7070 -c "SET course distributed-systems"
./build/kvcli -h 127.0.0.1 -p 7070 -c "GET course"
./build/kvcli -h 127.0.0.1 -p 7070 -c "CLUSTER"
./build/kvcli -h 127.0.0.1 -p 7070 -c "LIST"
```

If the existing `kvcli` does not accept `-h`/`-p`, use `nc 127.0.0.1 7070` and enter commands one per line.

## Design limits (important)

This is an educational distributed-storage prototype, not a production database. It does **not** implement consensus, leader election, quorum reads, version vectors, durable replication logs, anti-entropy repair, or atomic transactions across shards. A write that reaches one replica but not the other can leave partial state; the gateway reports a failed write but does not yet roll it back. Reads reject divergent replicas rather than guessing which value is newest. `MSET` is a sequence of per-key replicated writes and is not atomic across keys. Node health is checked on demand, not by a background failure detector. Do not describe this as linearizable or strongly consistent.

Each original C++ node still uses its own local block store, buffer pool, scheduling and synchronization subsystems. The gateway provides a consistent-hash placement and replication layer above those nodes.

## Architecture

```mermaid
flowchart TD
  C[CLI / Dashboard / TCP Client] --> G[Python TCP Gateway]
  G --> R[Consistent Hash Ring]
  R --> N1[Storage Node 1: C++ KVStore]
  R --> N2[Storage Node 2: C++ KVStore]
  R --> N3[Storage Node 3: C++ KVStore]
  N1 --> D1[(node1/data.db)]
  N2 --> D2[(node2/data.db)]
  N3 --> D3[(node3/data.db)]
```

A key maps to two distinct nodes. The gateway forwards writes to both and returns success only when both acknowledge. A read checks both selected replicas and returns an error if their values disagree.
