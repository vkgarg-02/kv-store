import socketserver
import threading
import unittest
from distributed.gateway import DistributedKV, Node, ConsistentHashRing

class FakeNode(socketserver.StreamRequestHandler):
    def handle(self):
        store = self.server.store
        while True:
            line = self.rfile.readline()
            if not line: return
            parts = line.decode().strip().split(None, 2)
            if not parts: continue
            cmd = parts[0].upper()
            if cmd == "PING": out = ["PONG"]
            elif cmd == "SET" and len(parts) == 3:
                store[parts[1]] = parts[2]; out = ["OK"]
            elif cmd == "GET" and len(parts) == 2:
                out = ["VALUE " + store[parts[1]]] if parts[1] in store else ["NOT_FOUND"]
            elif cmd == "DEL" and len(parts) == 2:
                out = ["DELETED"] if store.pop(parts[1], None) is not None else ["NOT_FOUND"]
            elif cmd == "LIST":
                rows = [f"{k} {v}" for k, v in sorted(store.items())]
                out = [f"KEYS {len(rows)}"] + rows
            else: out = ["ERR unsupported"]
            for item in out: self.wfile.write(item.encode() + b"\n")
            self.wfile.write(b"END\n"); self.wfile.flush()

class FakeServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

class DistributedGatewayTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.servers = []
        cls.threads = []
        cls.nodes = []
        for _ in range(3):
            server = FakeServer(("127.0.0.1", 0), FakeNode)
            server.store = {}
            cls.servers.append(server)
            cls.nodes.append(Node("127.0.0.1", server.server_address[1]))
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start(); cls.threads.append(thread)
        cls.kv = DistributedKV(cls.nodes, replicas=2, timeout=0.5)

    @classmethod
    def tearDownClass(cls):
        for server in cls.servers: server.shutdown(); server.server_close()

    def setUp(self):
        for server in self.servers:
            server.store.clear()

    def test_ring_selects_distinct_replicas(self):
        owners = ConsistentHashRing(self.nodes).owners("alpha", 2)
        self.assertEqual(len(owners), 2)
        self.assertNotEqual(owners[0], owners[1])

    def test_set_get_and_delete_replicated(self):
        self.assertTrue(self.kv.set("alpha", "one two").startswith("OK"))
        self.assertEqual(self.kv.get("alpha"), "VALUE one two")
        self.assertEqual(self.kv.delete("alpha"), "DELETED replicas=2")
        self.assertEqual(self.kv.get("alpha"), "NOT_FOUND")

    def test_list_merges_replicas_without_duplicates(self):
        self.kv.set("list-key", "list-value")
        rows = self.kv.list_all()
        self.assertEqual(rows.count("list-key list-value"), 1)

    def test_conflicting_replicas_fail_closed(self):
        owners = self.kv.owners("conflict")
        self.kv.client.command(owners[0], "SET conflict first")
        self.kv.client.command(owners[1], "SET conflict second")
        self.assertIn("replica divergence", self.kv.get("conflict"))

if __name__ == "__main__": unittest.main()
