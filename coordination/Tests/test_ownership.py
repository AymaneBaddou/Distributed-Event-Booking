# coordination/Tests/test_ownership.py
import time
import unittest
from unittest.mock import patch

from flask import Flask

import config
from coordination import election, ownership


class TestOwnership(unittest.TestCase):
    def setUp(self):
        config.set_my_id(3)
        with election._lock:
            election._coordinator_id = 3
            election._alive = {1, 2, 3}
            election._last_seen = {1: time.monotonic(), 2: time.monotonic(), 3: time.monotonic()}
            election._election_in_progress = False

        with ownership._lock:
            ownership._map = {"version": 0, "events": {}}
            ownership._pending_tx.clear()
            ownership._in_flight_keys.clear()
            ownership._rr_counter = 0

        self.app = Flask(__name__)
        ownership.register_routes(self.app)
        self.client = self.app.test_client()

    def test_2pc_create_commits_across_alive_nodes(self):
        """Coordinator runs 2PC CREATE, bumps version to 1, and lookup resolves owner/backup."""
        sent_messages = []

        def fake_send(pid, path, payload=None, timeout=1.0, method="POST"):
            sent_messages.append((pid, path, payload))
            if path == "/map/prepare":
                return {"vote": "YES"}
            if path == "/map/commit":
                return {"ok": True}
            return None

        with patch("net.send", side_effect=fake_send):
            ok = ownership.register_event("E1", 100)

        self.assertTrue(ok)
        self.assertEqual(ownership.version(), 1)
        self.assertEqual(ownership.lookup("E1", 1), {"owner": 3, "backup": 1})
        self.assertEqual(ownership.lookup("E1", 100), {"owner": 3, "backup": 1})
        self.assertIsNone(ownership.lookup("E1", 101))

        prepare_targets = {pid for pid, path, _ in sent_messages if path == "/map/prepare"}
        commit_targets = {pid for pid, path, _ in sent_messages if path == "/map/commit"}
        self.assertEqual(prepare_targets, {1, 2})
        self.assertEqual(commit_targets, {1, 2})

    def test_2pc_aborts_when_participant_votes_no(self):
        """If any participant votes NO during PREPARE, coordinator broadcasts ABORT and keeps version."""
        sent_paths = []

        def fake_send(pid, path, payload=None, timeout=1.0, method="POST"):
            sent_paths.append((pid, path))
            if path == "/map/prepare":
                return {"vote": "NO"} if pid == 2 else {"vote": "YES"}
            return {"ok": True}

        with patch("net.send", side_effect=fake_send):
            ok = ownership.register_event("E1", 100)

        self.assertFalse(ok)
        self.assertEqual(ownership.version(), 0)
        self.assertEqual(ownership.get_map()["events"], {})
        self.assertIn((1, "/map/abort"), sent_paths)
        self.assertIn((2, "/map/abort"), sent_paths)

    def test_split_prepare_exports_transfers_and_drops_on_commit(self):
        """On SPLIT, old owner freezes/transfers during PREPARE and drops block on COMMIT."""
        config.set_my_id(1)
        with ownership._lock:
            ownership._map = {
                "version": 1,
                "events": {"E1": [{"seats": [1, 100], "owner": 1, "backup": 2}]},
            }

        change = {"type": "SPLIT", "eventId": "E1", "seats": [51, 100], "from": 1, "to": 2}
        fake_export = {"eventId": "E1", "seats": [51, 100], "seatState": {}, "bookings": {}}

        with patch("data.store.export_block", return_value=fake_export, create=True) as mock_export, \
             patch("data.store.drop_block", create=True) as mock_drop, \
             patch("net.send", return_value={"ack": True}) as mock_transfer:
            prep_res = self.client.post("/map/prepare", json={"txId": "tx-1", "newVersion": 2, "change": change})
            self.assertEqual(prep_res.get_json(), {"vote": "YES"})
            mock_export.assert_called_once_with("E1", [51, 100])
            mock_transfer.assert_called_once_with(2, "/data/transfer", fake_export, timeout=2.0)

            commit_res = self.client.post("/map/commit", json={"txId": "tx-1"})
            self.assertEqual(commit_res.get_json(), {"ok": True})
            mock_drop.assert_called_once_with("E1", [51, 100])

        self.assertEqual(ownership.version(), 2)
        self.assertEqual(ownership.lookup("E1", 50), {"owner": 1, "backup": 2})
        self.assertEqual(ownership.lookup("E1", 51), {"owner": 2, "backup": 1})

    def test_split_aborts_and_unfreezes_when_transfer_fails(self):
        """If /data/transfer fails during PREPARE, old owner votes NO and unfreezes the block."""
        config.set_my_id(1)
        with ownership._lock:
            ownership._map = {
                "version": 1,
                "events": {"E1": [{"seats": [1, 100], "owner": 1, "backup": 2}]},
            }

        change = {"type": "SPLIT", "eventId": "E1", "seats": [51, 100], "from": 1, "to": 2}
        with patch("data.store.export_block", return_value={"eventId": "E1"}, create=True), \
             patch("data.store.unfreeze_block", create=True) as mock_unfreeze, \
             patch("net.send", return_value=None):
            prep_res = self.client.post("/map/prepare", json={"txId": "tx-fail", "newVersion": 2, "change": change})
            self.assertEqual(prep_res.get_json(), {"vote": "NO"})
            mock_unfreeze.assert_called_once_with("E1", [51, 100])
            self.assertEqual(ownership.version(), 1)

    def test_merge_coalesces_adjacent_blocks_on_commit(self):
        """Merging [51, 100] from Node 2 back into Node 1 coalesces [1, 50] + [51, 100] -> [1, 100]."""
        config.set_my_id(3)
        with ownership._lock:
            ownership._map = {
                "version": 2,
                "events": {
                    "E1": [
                        {"seats": [1, 50], "owner": 1, "backup": 2},
                        {"seats": [51, 100], "owner": 2, "backup": 1},
                    ]
                },
            }

        change = {"type": "MERGE", "eventId": "E1", "seats": [51, 100], "from": 2, "to": 1}
        self.client.post("/map/prepare", json={"txId": "tx-merge", "newVersion": 3, "change": change})
        self.client.post("/map/commit", json={"txId": "tx-merge"})

        self.assertEqual(ownership.version(), 3)
        blocks = ownership.get_map()["events"]["E1"]
        self.assertEqual(blocks, [{"seats": [1, 100], "owner": 1, "backup": 2}])

    def test_failover_promotes_backup_and_assigns_new_backup(self):
        """When Node 1 dies, coordinator commits FAILOVER and new owner promotes its backup."""
        config.set_my_id(3)
        with election._lock:
            election._alive = {2, 3}
        with ownership._lock:
            ownership._map = {
                "version": 1,
                "events": {"E1": [{"seats": [1, 100], "owner": 1, "backup": 2}]},
            }

        with patch("net.send", side_effect=lambda pid, path, payload=None, timeout=1.0, method="POST":
                   {"vote": "YES"} if path == "/map/prepare" else {"ok": True}):
            ownership._handle_node_dead(1)

        self.assertEqual(ownership.version(), 2)
        self.assertEqual(ownership.lookup("E1", 10), {"owner": 2, "backup": 3})

        # Verify participant-side promote_backup on Node 2
        config.set_my_id(2)
        with ownership._lock:
            ownership._map = {
                "version": 1,
                "events": {"E1": [{"seats": [1, 100], "owner": 1, "backup": 2}]},
            }
        failover_change = {
            "type": "FAILOVER",
            "eventId": "E1",
            "seats": [1, 100],
            "deadNode": 1,
            "newOwner": 2,
            "newBackup": 3,
        }
        with patch("data.store.promote_backup", create=True) as mock_promote:
            self.client.post("/map/prepare", json={"txId": "tx-fo", "newVersion": 2, "change": failover_change})
            self.client.post("/map/commit", json={"txId": "tx-fo"})
            mock_promote.assert_called_once_with("E1", [1, 100])

    def test_blocking_mitigation_aborts_stale_prepared_tx(self):
        """If coordinator crashes after PREPARE, participant expires stale tx and unfreezes block."""
        config.set_my_id(1)
        with ownership._lock:
            ownership._pending_tx["tx-stuck"] = {
                "newVersion": 2,
                "change": {"type": "SPLIT", "eventId": "E1", "seats": [51, 100], "from": 1, "to": 2},
                "preparedAt": time.monotonic() - (ownership.PENDING_EXPIRY + 1.0),
                "frozenLocally": True,
            }

        with patch("data.store.unfreeze_block", create=True) as mock_unfreeze:
            ownership._local_abort("tx-stuck")
            mock_unfreeze.assert_called_once_with("E1", [51, 100])
            self.assertNotIn("tx-stuck", ownership._pending_tx)


if __name__ == "__main__":
    unittest.main(verbosity=2)