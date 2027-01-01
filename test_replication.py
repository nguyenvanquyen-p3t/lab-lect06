"""Run: python -m unittest -v. The lab uses a deterministic in-memory model."""

import json
import threading
import unittest
from io import BytesIO, TextIOWrapper
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from replication import Lab, Replica, Unavailable
from server import create_server


class ReplicationTests(unittest.TestCase):
    def test_log_flushes_each_event_and_survives_reset(self):
        for encoding in ("utf-8", "cp1258"):
            with self.subTest(encoding=encoding), TextIOWrapper(BytesIO(), encoding=encoding) as stream:
                lab = Lab(log_stream=stream)
                self.assertIn(b"#1 [RESET]", stream.buffer.getvalue())
                lab.write("C1", 0, "Alice")
                self.assertIn(b"#2 [WRITE]", stream.buffer.getvalue())
                lab.reset()
                self.assertEqual(stream.buffer.getvalue().count(b"#1 [RESET]"), 2)
                self.assertIn("rỗng", lab.logs[0]["message"])

    def test_strict_quorum_checks_all_pairs_before_applying(self):
        lab = Lab()
        for r in range(1, 6):
            for w in range(1, 6):
                if r + w > 5 and w >= 3:
                    lab.configure(r, w, "none", strict=True)
                    self.assertEqual((lab.read_quorum, lab.write_quorum), (r, w))
                else:
                    before = lab.state()
                    with self.assertRaises(ValueError):
                        lab.configure(r, w, "none", strict=True)
                    self.assertEqual(before, lab.state())

    def test_quorum_workloads_and_crash(self):
        lab = Lab()
        lab.demo("read_heavy")
        self.assertEqual(sum(e["kind"] == "READ" for e in lab.logs), 5)
        self.assertEqual(lab.last["value"], "Alice")
        lab.demo("write_heavy")
        self.assertEqual(lab.last["version"], 5)
        self.assertEqual(lab.last["value"], "x5")
        lab.demo("crash")
        self.assertEqual(lab.version, 1)
        self.assertEqual(lab.last["value"], "Alice")
        self.assertEqual([r.applied for r in lab.replicas], [[1], [1], [1], [], []])
        with self.assertRaises(Unavailable):
            lab.read("C2", 0)

    def test_initial_state_and_valid_quorum_rules(self):
        lab = Lab()
        self.assertEqual(len(lab.replicas), 5)
        self.assertTrue(lab.state()["converged"])
        for read, write, expected in [(1, 5, True), (3, 3, True), (2, 2, False), (5, 1, False)]:
            lab.configure(read, write, "none")
            checks = lab.state()["quorum"]
            self.assertEqual(checks["read_write"] and checks["write_write"], expected)

    def test_all_safe_configurations_read_latest_from_each_start(self):
        for read in range(1, 6):
            for write in range(1, 6):
                if read + write <= 5 or 2 * write <= 5:
                    continue
                with self.subTest(read=read, write=write):
                    lab = Lab()
                    lab.configure(read, write, "none")
                    lab.write("C1", 0, "Mới nhất")
                    for start in range(5):
                        lab.read("C2", start)
                        self.assertEqual(lab.last["version"], 1)
                        self.assertTrue(lab.last["overlap"])

    def test_invalid_2_2_allows_disjoint_read(self):
        lab = Lab()
        lab.demo("unsafe")
        self.assertEqual(lab.last_write["replicas"], [0, 1])
        self.assertEqual(lab.last["replicas"], [2, 3])
        self.assertEqual(lab.last["overlap"], [])
        self.assertEqual(lab.last["version"], 0)

    def test_read_your_writes_repairs_stale_target(self):
        lab = Lab()
        lab.demo("stale")
        self.assertEqual(lab.last["version"], 0)
        self.assertTrue(lab.last["warnings"])
        lab.demo("ryw")
        self.assertEqual(lab.last["version"], 1)
        self.assertEqual(lab.last["warnings"], [])
        self.assertTrue(any(entry["kind"] == "FETCH" for entry in lab.logs))

    def test_monotonic_reads_uses_observed_history_of_other_client(self):
        lab = Lab()
        lab.demo("mr")
        self.assertEqual(lab.last["version"], 1)
        self.assertEqual(lab.sessions["C2"]["read"], {1})
        self.assertEqual(lab.sessions["C2"]["write"], set())
        self.assertEqual(lab.last["warnings"], [])

    def test_ryw_alone_does_not_claim_monotonic_reads(self):
        lab = Lab()
        lab.write("C1", 0, "a")
        lab.read("C2", 0)
        lab.configure(1, 1, "ryw")
        lab.read("C2", 1)
        self.assertEqual(lab.last["version"], 0)
        self.assertTrue(any("Monotonic Reads" in warning for warning in lab.last["warnings"]))

    def test_monotonic_writes_and_dependency_buffer(self):
        lab = Lab()
        lab.demo("mw")
        self.assertEqual(lab.replicas[1].applied, [1, 2])
        first = lab.replicas[1].writes[1]
        second = lab.replicas[1].writes[2]
        self.assertEqual(second.dependencies, frozenset({1}))
        late = Replica(4)
        late.merge([second])
        self.assertIsNone(late.current())
        self.assertEqual(list(late.pending), [2])
        late.merge([first])
        self.assertEqual(late.applied, [1, 2])

    def test_writes_follow_reads_tracks_other_clients_write(self):
        lab = Lab()
        lab.demo("wfr")
        record = lab.replicas[1].writes[2]
        self.assertEqual(record.client, "C2")
        self.assertEqual(record.dependencies, frozenset({1}))
        self.assertEqual(lab.replicas[1].applied, [1, 2])
        self.assertEqual(lab.sessions["C1"]["write"], {1})

    def test_all_session_guarantees_across_replica_hops(self):
        lab = Lab()
        lab.configure(1, 1, "all")
        lab.write("C1", 0, "v1")
        lab.read("C1", 1)
        lab.write("C1", 2, "v2")
        lab.read("C1", 3)
        self.assertEqual(lab.last["version"], 2)
        self.assertEqual(lab.last["warnings"], [])
        self.assertEqual(lab.sessions["C1"]["read"], {1, 2})
        self.assertEqual(lab.sessions["C2"]["read"], set())

    def test_missing_session_dependency_blocks_instead_of_reading_offline_data(self):
        lab = Lab()
        lab.write("C1", 0, "Chỉ S1 có")
        lab.toggle(0)
        lab.configure(1, 1, "all")
        with self.assertRaises(Unavailable):
            lab.read("C1", 1)
        with self.assertRaises(Unavailable):
            lab.write("C1", 1, "Không được ghi")
        self.assertEqual(lab.version, 1)
        self.assertEqual(lab.replicas[1].applied, [])
        self.assertEqual(lab.sessions["C1"]["read"], set())

    def test_two_failures_with_majority_and_no_partial_write_without_quorum(self):
        lab = Lab()
        lab.configure(3, 3, "none")
        lab.toggle(0)
        lab.toggle(1)
        lab.write("C1", 0, "Vẫn đủ 3 phiếu")
        lab.read("C2", 0)
        self.assertEqual(lab.last["version"], 1)
        lab.toggle(2)
        before = [replica.applied.copy() for replica in lab.replicas]
        with self.assertRaises(Unavailable):
            lab.write("C1", 0, "Thiếu phiếu")
        self.assertEqual(lab.version, 1)
        self.assertEqual([replica.applied for replica in lab.replicas], before)

    def test_push_pull_and_push_pull_directions(self):
        for mode in ["push", "pull", "push-pull"]:
            with self.subTest(mode=mode):
                lab = Lab()
                lab.write("C1", 0, "a")
                lab.write("C2", 1, "b")
                lab.sync(0, 1, mode)
                self.assertEqual(set(lab.replicas[0].writes), {1, 2} if mode != "push" else {1})
                self.assertEqual(set(lab.replicas[1].writes), {1, 2} if mode != "pull" else {2})

    def test_gossip_converges_and_tombstone_prevents_resurrection(self):
        lab = Lab()
        lab.write("C1", 0, "Giá trị cũ")
        lab.sync(0, 4)
        lab.toggle(4)
        lab.write("C1", 0, deleted=True)
        for _ in range(20):
            lab.gossip()
            if lab.state()["converged"]:
                break
        self.assertTrue(lab.state()["converged"])
        self.assertEqual(lab.replicas[4].current().version, 1)
        lab.toggle(4)
        lab.sync(4, 0)  # Late old data arrives at the deleted replica.
        self.assertTrue(lab.replicas[0].current().deleted)
        for _ in range(20):
            lab.gossip()
            if lab.state()["converged"]:
                break
        self.assertTrue(lab.state()["converged"])
        self.assertTrue(all(replica.current().deleted for replica in lab.replicas))


class HTTPTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = create_server(port=0)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=2)

    def post(self, data, path="/api/action"):
        payload = data if isinstance(data, bytes) else json.dumps(data).encode()
        try:
            response = urlopen(Request(self.base + path, data=payload,
                                      headers={"Content-Type": "application/json"}), timeout=5)
        except HTTPError as error:
            response = error
        with response:
            return response.status, json.load(response)

    def setUp(self):
        self.post({"action": "reset"})

    def test_static_and_five_replica_state(self):
        for path in ["/", "/static/style.css", "/static/app.js"]:
            with urlopen(self.base + path) as response:
                self.assertEqual(response.status, 200)
                self.assertTrue(response.read())
        with urlopen(self.base + "/api/state") as response:
            self.assertEqual(len(json.load(response)["replicas"]), 5)

    def test_all_scenarios_and_utf8_log(self):
        for scenario in ["stale", "ryw", "mr", "mw", "wfr", "quorum", "unsafe",
                         "read_heavy", "write_heavy", "crash", "tombstone"]:
            with self.subTest(scenario=scenario):
                status, result = self.post({"action": "demo", "scenario": scenario})
                self.assertEqual(status, 200)
                self.assertIsNotNone(result["state"]["last"])
        with urlopen(self.base + "/api/log") as response:
            self.assertIn("TOMBSTONE", response.read().decode("utf-8"))

    def test_unavailable_returns_state_and_503(self):
        self.post({"action": "configure", "read": 3, "write": 3, "policy": "none"})
        for rid in [0, 1, 2]:
            self.post({"action": "toggle", "replica": rid})
        status, result = self.post({"action": "write", "client": "C1", "replica": 3, "value": "x"})
        self.assertEqual(status, 503)
        self.assertIn("quorum", result["message"])
        self.assertTrue(all(replica["version"] == 0 for replica in result["state"]["replicas"]))

    def test_bad_inputs(self):
        invalid = [{}, [], {"action": "unknown"}, {"action": "read", "client": "C1", "replica": True},
                   {"action": "write", "client": "C3", "replica": 0, "value": "a"},
                   {"action": "write", "client": "C1", "replica": 0, "value": " "},
                   {"action": "configure", "read": 0, "write": 3, "policy": "all"},
                   {"action": "configure", "read": 3, "write": True, "policy": "none"},
                   {"action": "configure", "read": 3, "write": 3, "policy": []},
                   {"action": "sync", "source": 0, "target": 0},
                   {"action": "sync", "source": 0, "target": 1, "mode": []},
                   {"action": "toggle", "replica": 5}, {"action": "demo", "scenario": "missing"},
                   b"invalid", b"\xff", b"x" * 4097]
        for payload in invalid:
            with self.subTest(payload=payload):
                self.assertEqual(self.post(payload)[0], 400)
        self.assertEqual(self.post({}, "/missing")[0], 404)


if __name__ == "__main__":
    unittest.main()
