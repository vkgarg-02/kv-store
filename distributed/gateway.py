#!/usr/bin/env python3
"""Consistent-hash TCP gateway with synchronous two-node replication for KVStore.

This is an educational distributed extension around the existing C++ storage nodes.
It deliberately does not claim consensus or linearizability. Writes require both
replicas by default; reads fail closed on conflicting replica values.
"""
from __future__ import annotations
import hashlib
import json
import os
import socket
import socketserver
import threading
from dataclasses import dataclass
from typing import Iterable

END = b"END"

@dataclass(frozen=True)
class Node:
    host: str
    port: int
    @property
    def name(self) -> str:
        return f"{self.host}:{self.port}"

class ConsistentHashRing:
    def __init__(self, nodes: Iterable[Node], virtual_nodes: int = 64):
        self.nodes = list(nodes)
        if not self.nodes:
            raise ValueError("at least one storage node is required")
        if virtual_nodes < 1:
            raise ValueError("virtual_nodes must be positive")
        self._ring: list[tuple[int, Node]] = []
        for node in self.nodes:
            for replica in range(virtual_nodes):
                token = self._hash(f"{node.name}#{replica}")
                self._ring.append((token, node))
        self._ring.sort(key=lambda item: item[0])

    @staticmethod
    def _hash(value: str) -> int:
        return int.from_bytes(hashlib.sha256(value.encode()).digest()[:8], "big")

    def owners(self, key: str, count: int = 2) -> list[Node]:
        count = max(1, min(count, len(self.nodes)))
        token = self._hash(key)
        start = next((i for i, (point, _) in enumerate(self._ring) if point >= token), 0)
        chosen: list[Node] = []
        seen: set[str] = set()
        for offset in range(len(self._ring)):
            node = self._ring[(start + offset) % len(self._ring)][1]
            if node.name not in seen:
                chosen.append(node)
                seen.add(node.name)
                if len(chosen) == count:
                    break
        return chosen

class NodeClient:
    def __init__(self, timeout: float = 1.5):
        self.timeout = timeout

    def command(self, node: Node, command: str) -> list[str]:
        with socket.create_connection((node.host, node.port), timeout=self.timeout) as sock:
            sock.settimeout(self.timeout)
            payload = (command.strip() + "\n").encode()
            sock.sendall(payload)
            stream = sock.makefile("rb")
            lines: list[str] = []
            while True:
                raw = stream.readline(65537)
                if not raw:
                    raise ConnectionError(f"{node.name} closed before END")
                line = raw.decode("utf-8", errors="replace").rstrip("\r\n")
                if line == "END" or line.startswith("END "):
                    return lines
                lines.append(line)

class DistributedKV:
    def __init__(self, nodes: list[Node], replicas: int = 2, timeout: float = 1.5):
        self.ring = ConsistentHashRing(nodes)
        self.replicas = max(1, min(replicas, len(nodes)))
        self.client = NodeClient(timeout)

    def owners(self, key: str) -> list[Node]:
        return self.ring.owners(key, self.replicas)

    def set(self, key: str, value: str) -> str:
        owners = self.owners(key)
        successes, errors = [], []
        for node in owners:
            try:
                reply = self.client.command(node, f"SET {key} {value}")
                if reply and reply[0].startswith("OK"):
                    successes.append(node.name)
                else:
                    errors.append(f"{node.name}: {reply[0] if reply else 'empty reply'}")
            except OSError as exc:
                errors.append(f"{node.name}: {exc}")
        if len(successes) == len(owners):
            return f"OK replicas={len(successes)} owners={','.join(successes)}"
        return "ERR write quorum not met; successful=" + str(len(successes)) + "; " + "; ".join(errors)

    def get(self, key: str) -> str:
        replies: list[tuple[str, str]] = []
        errors = []
        for node in self.owners(key):
            try:
                result = self.client.command(node, f"GET {key}")
                value = result[0] if result else "ERR empty reply"
                replies.append((node.name, value))
            except OSError as exc:
                errors.append(f"{node.name}: {exc}")
        if not replies:
            return "ERR all replicas unavailable; " + "; ".join(errors)
        values = {value for _, value in replies}
        if len(values) > 1:
            return "ERR replica divergence detected; refusing to return an arbitrary value"
        value = replies[0][1]
        if errors:
            return value + " (DEGRADED_READ)"
        return value

    def delete(self, key: str) -> str:
        owners = self.owners(key)
        results, errors = [], []
        for node in owners:
            try:
                reply = self.client.command(node, f"DEL {key}")
                results.append(reply[0] if reply else "ERR empty reply")
            except OSError as exc:
                errors.append(f"{node.name}: {exc}")
        if len(results) != len(owners):
            return "ERR delete replication incomplete; " + "; ".join(errors)
        if any(r.startswith("DELETED") for r in results):
            return f"DELETED replicas={len(results)}"
        if all(r.startswith("NOT_FOUND") for r in results):
            return "NOT_FOUND"
        return "ERR inconsistent delete replies: " + " | ".join(results)

    def list_all(self) -> list[str]:
        merged: dict[str, str] = {}
        for node in self.ring.nodes:
            rows = self.client.command(node, "LIST")
            for row in rows[1:]:
                if " " in row:
                    key, value = row.split(" ", 1)
                    if key in merged and merged[key] != value:
                        raise RuntimeError(f"replica divergence for key {key}")
                    merged[key] = value
        return [f"{key} {merged[key]}" for key in sorted(merged)]

    def cluster_status(self) -> dict:
        status = []
        for node in self.ring.nodes:
            try:
                self.client.command(node, "PING")
                status.append({"node": node.name, "status": "UP"})
            except OSError as exc:
                status.append({"node": node.name, "status": "DOWN", "error": str(exc)})
        return {"replication_factor": self.replicas, "nodes": status}

class GatewayHandler(socketserver.StreamRequestHandler):
    def handle(self):
        while True:
            raw = self.rfile.readline(16385)
            if not raw:
                return
            if len(raw) > 16384:
                self.wfile.write(b"ERR command too long\nEND\n")
                return
            line = raw.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            try:
                response = self.dispatch(line)
            except Exception as exc:
                response = [f"ERR gateway failure: {str(exc)[:180]}"]
            for item in response:
                self.wfile.write(item.encode("utf-8", errors="replace") + b"\n")
            self.wfile.write(b"END\n")
            self.wfile.flush()

    def dispatch(self, line: str) -> list[str]:
        store: DistributedKV = self.server.store  # type: ignore[attr-defined]
        parts = line.split()
        command = parts[0].upper()
        if command == "PING":
            return ["PONG"]
        if command == "CLUSTER":
            return [json.dumps(store.cluster_status(), sort_keys=True)]
        if command == "SET":
            if len(parts) < 3: return ["ERR usage: SET key value"]
            key = parts[1]
            value = line.split(None, 2)[2]
            return [store.set(key, value)]
        if command == "GET":
            if len(parts) != 2: return ["ERR usage: GET key"]
            return [store.get(parts[1])]
        if command == "DEL":
            if len(parts) != 2: return ["ERR usage: DEL key"]
            return [store.delete(parts[1])]
        if command == "MSET":
            if len(parts) < 3 or len(parts) % 2 == 0: return ["ERR usage: MSET k1 v1 [k2 v2 ...]"]
            results = []
            for i in range(1, len(parts), 2):
                results.append(f"{parts[i]}: {store.set(parts[i], parts[i+1])}")
            failed = sum(1 for item in results if "ERR" in item)
            return [f"MSET completed={len(results)-failed} failed={failed}"] + results
        if command == "LIST":
            rows = store.list_all()
            return [f"KEYS {len(rows)}"] + rows
        if command in {"HELP", "INFO"}:
            return ["Distributed KVStore gateway: SET GET DEL MSET LIST PING CLUSTER", "MSET is per-key, not cross-shard atomic; CLUSTER reports node health."]
        return [f"ERR unsupported gateway command {command}"]

class ThreadedGateway(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    def __init__(self, address, store):
        self.store = store
        super().__init__(address, GatewayHandler)

def parse_nodes(raw: str) -> list[Node]:
    nodes = []
    for item in raw.split(","):
        host, sep, port = item.strip().rpartition(":")
        if not sep or not host:
            raise ValueError(f"invalid node {item!r}; expected host:port")
        nodes.append(Node(host, int(port)))
    return nodes

def main():
    nodes = parse_nodes(os.getenv("KV_NODES", "127.0.0.1:7071,127.0.0.1:7072,127.0.0.1:7073"))
    replicas = int(os.getenv("KV_REPLICAS", "2"))
    host = os.getenv("KV_GATEWAY_HOST", "127.0.0.1")
    port = int(os.getenv("KV_GATEWAY_PORT", "7070"))
    timeout = float(os.getenv("KV_NODE_TIMEOUT", "1.5"))
    store = DistributedKV(nodes, replicas, timeout)
    print(f"Distributed KVStore gateway listening on {host}:{port}; nodes={[n.name for n in nodes]}; replicas={store.replicas}", flush=True)
    with ThreadedGateway((host, port), store) as server:
        try: server.serve_forever()
        except KeyboardInterrupt: pass

if __name__ == "__main__":
    main()
