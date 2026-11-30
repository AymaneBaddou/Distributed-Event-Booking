# coordination/test_balancer.py
import unittest
from unittest.mock import patch

import config
from coordination import balancer, election, ownership


class TestBalancer(unittest.TestCase):
    def setUp(self):
        config.set_my_id(1)
        balancer._last_action_ts.clear()

    def test_no_split_below_threshold(self):
        """Load <= 20 req/s must not trigger a split."""
        fake_map = {
            "version": 1,
            "events": {"E1": [{"seats": [1, 100], "owner": 1, "backup": 2}]},
        }
        with patch("data.store.load_stats", return_value={"E1": 18.0}), \
             patch.object(ownership, "get_map", return_value=fake_map), \
             patch.object(election, "alive_nodes", return_value={1, 2, 3}), \
             patch.object(ownership, "request_split") as mock_split:
            balancer._evaluate_once()
            mock_split.assert_not_called()

    def test_split_triggered_above_threshold(self):
        """Load > 20 req/s splits the upper half [51, 100] of the owned block."""
        fake_map = {
            "version": 1,
            "events": {"E1": [{"seats": [1, 100], "owner": 1, "backup": 2}]},
        }
        with patch("data.store.load_stats", return_value={"E1": 28.5}), \
             patch.object(ownership, "get_map", return_value=fake_map), \
             patch.object(election, "alive_nodes", return_value={1, 2, 3}), \
             patch.object(ownership, "request_split", return_value=True) as mock_split:
            balancer._evaluate_once()
            mock_split.assert_called_once_with("E1", [51, 100], from_node=1)

    def test_cooldown_prevents_thrashing(self):
        """Immediate re-evaluation within COOLDOWN_SEC must not re-trigger split."""
        fake_map = {
            "version": 1,
            "events": {"E1": [{"seats": [1, 100], "owner": 1, "backup": 2}]},
        }
        with patch("data.store.load_stats", return_value={"E1": 35.0}), \
             patch.object(ownership, "get_map", return_value=fake_map), \
             patch.object(election, "alive_nodes", return_value={1, 2, 3}), \
             patch.object(ownership, "request_split", return_value=True) as mock_split:
            balancer._evaluate_once()
            balancer._evaluate_once()
            self.assertEqual(mock_split.call_count, 1)

    def test_minimum_block_size_guard(self):
        """A 1-seat block [42, 42] cannot be split further."""
        fake_map = {
            "version": 4,
            "events": {"E1": [{"seats": [42, 42], "owner": 1, "backup": 2}]},
        }
        with patch("data.store.load_stats", return_value={"E1": 50.0}), \
             patch.object(ownership, "get_map", return_value=fake_map), \
             patch.object(election, "alive_nodes", return_value={1, 2, 3}), \
             patch.object(ownership, "request_split") as mock_split:
            balancer._evaluate_once()
            mock_split.assert_not_called()

    def test_asymmetric_merge_only_by_secondary_owner(self):
        """When load < 5 req/s, Node 2 (secondary) merges into Node 1, while Node 1 waits."""
        split_map = {
            "version": 2,
            "events": {
                "E1": [
                    {"seats": [1, 50], "owner": 1, "backup": 2},
                    {"seats": [51, 100], "owner": 2, "backup": 1},
                ]
            },
        }
        # 1. Primary owner (Node 1) should NOT initiate a merge
        config.set_my_id(1)
        with patch("data.store.load_stats", return_value={"E1": 2.0}), \
             patch.object(ownership, "get_map", return_value=split_map), \
             patch.object(election, "alive_nodes", return_value={1, 2, 3}), \
             patch.object(ownership, "request_merge") as mock_merge:
            balancer._evaluate_once()
            mock_merge.assert_not_called()

        # 2. Secondary owner (Node 2) MUST initiate merge of [51, 100] back to Node 1
        config.set_my_id(2)
        with patch("data.store.load_stats", return_value={"E1": 2.0}), \
             patch.object(ownership, "get_map", return_value=split_map), \
             patch.object(election, "alive_nodes", return_value={1, 2, 3}), \
             patch.object(ownership, "request_merge", return_value=True) as mock_merge:
            balancer._evaluate_once()
            mock_merge.assert_called_once_with("E1", [51, 100], from_node=2, to_node=1)


if __name__ == "__main__":
    unittest.main(verbosity=2)