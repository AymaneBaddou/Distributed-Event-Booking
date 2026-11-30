# coordination/Tests/test_election.py
import time
import unittest
from unittest.mock import patch

from flask import Flask

import config
from coordination import election


class TestElection(unittest.TestCase):
    def setUp(self):
        config.set_my_id(1)
        with election._lock:
            election._coordinator_id = None
            election._alive = {1, 2, 3}
            election._last_seen = {1: time.monotonic(), 2: time.monotonic(), 3: time.monotonic()}
            election._election_in_progress = False
            election._on_node_dead = None
            election._on_stale_version = None
            election._get_map_version = lambda: 0

        self.app = Flask(__name__)
        election.register_routes(self.app)
        self.client = self.app.test_client()

    def test_highest_node_crowns_itself_immediately(self):
        """Node 3 has no higher peers, so it immediately becomes coordinator."""
        config.set_my_id(3)
        with patch("net.broadcast", return_value={1: {"ok": True}, 2: {"ok": True}}) as mock_bcast:
            election._run_election()
            self.assertEqual(election.coordinator_id(), 3)
            mock_bcast.assert_called_once_with(
                "/election/coordinator",
                {"coordinatorId": 3},
                timeout=election.ELECTION_RPC_TIMEOUT,
            )

    def test_lower_node_wins_when_higher_peers_dead(self):
        """Node 1 becomes coordinator when Nodes 2 and 3 do not answer ELECTION."""
        config.set_my_id(1)
        with patch("net.send", return_value=None), \
             patch("net.broadcast", return_value={2: None, 3: None}) as mock_bcast:
            election._run_election()
            self.assertEqual(election.coordinator_id(), 1)
            mock_bcast.assert_called_once_with(
                "/election/coordinator",
                {"coordinatorId": 1},
                timeout=election.ELECTION_RPC_TIMEOUT,
            )

    def test_lower_node_defers_to_higher_node(self):
        """Node 1 steps back when Node 3 answers ELECTION and broadcasts COORDINATOR."""
        config.set_my_id(1)

        def fake_send(pid, path, payload=None, timeout=1.0, method="POST"):
            if pid == 3 and path == "/election/election":
                # Simulate Node 3 broadcasting COORDINATOR right after answering
                with election._lock:
                    election._coordinator_id = 3
                return {"answer": True}
            return None

        with patch("net.send", side_effect=fake_send), \
             patch("net.broadcast") as mock_bcast:
            election._run_election()
            self.assertEqual(election.coordinator_id(), 3)
            mock_bcast.assert_not_called()

    def test_bully_overrides_lower_coordinator_announcement(self):
        """If Node 1 claims coordinator while Node 3 is alive, Node 3 rejects and starts election."""
        config.set_my_id(3)
        with patch.object(election, "trigger_election") as mock_trigger:
            res = self.client.post("/election/coordinator", json={"coordinatorId": 1})
            self.assertEqual(res.status_code, 200)
            self.assertNotEqual(election.coordinator_id(), 1)
            mock_trigger.assert_called_once()

    def test_split_brain_healing_on_lower_heartbeat(self):
        """If a healed Node 3 receives a heartbeat from Node 2, it triggers a new election."""
        config.set_my_id(3)
        with patch.object(election, "trigger_election") as mock_trigger:
            res = self.client.post("/election/heartbeat", json={"coordinatorId": 2, "mapVersion": 1})
            self.assertEqual(res.status_code, 200)
            mock_trigger.assert_called_once()

    def test_heartbeat_detects_stale_map_version(self):
        """Receiving a heartbeat with remote mapVersion > local version invokes stale callback."""
        config.set_my_id(1)
        seen_drift = []
        election.set_callbacks(
            get_map_version=lambda: 2,
            on_stale_version=lambda coord, remote_ver: seen_drift.append((coord, remote_ver)),
        )
        res = self.client.post("/election/heartbeat", json={"coordinatorId": 3, "mapVersion": 5})
        self.assertEqual(res.status_code, 200)
        time.sleep(0.05)
        self.assertEqual(election.coordinator_id(), 3)
        self.assertEqual(seen_drift, [(3, 5)])

    def test_mark_peer_dead_updates_alive_set_and_fires_failover_hook(self):
        """Declaring a peer dead removes it from alive_nodes() and triggers on_node_dead once."""
        config.set_my_id(3)
        dead_events = []
        election.set_callbacks(on_node_dead=lambda pid: dead_events.append(pid))

        election.mark_peer_dead(2, reason="test_crash")
        election.mark_peer_dead(2, reason="duplicate_call")  # Idempotent: must not fire twice
        time.sleep(0.05)

        self.assertEqual(election.alive_nodes(), {1, 3})
        self.assertEqual(dead_events, [2])


if __name__ == "__main__":
    unittest.main(verbosity=2)