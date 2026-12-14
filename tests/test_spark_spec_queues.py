import importlib.util
import unittest
import json
import tempfile
from collections import Counter
from pathlib import Path
from unittest.mock import patch

path = Path(__file__).resolve().parents[1] / "scripts/spark_spec_queues.py"
spec = importlib.util.spec_from_file_location("steering", path)
steering = importlib.util.module_from_spec(spec)
spec.loader.exec_module(steering)


class SparkQueues(unittest.TestCase):
    def test_full_contract_matches_worker_order(self):
        counts = Counter()
        for board, cpus in [(1, (5, 7, 6)), (130, (15, 18, 19))]:
            table = steering.six_worker_queues(board)
            self.assertEqual(set(table), set(range(16)))
            counts.update(table.values())
            claimed = set()
            for index, cpu in enumerate(cpus):
                flows = [table[(8 + i) % 16] for i in range(index, 16, 3)]
                self.assertEqual(len(flows), 6 if index == 0 else 5)
                self.assertEqual(len(set(flows)), 3)
                self.assertTrue(claimed.isdisjoint(flows))
                claimed.update(flows)
            remote = {b: q for b, q in table.items() if q // 10 != cpus[0] // 10}
            self.assertEqual(remote, {5: 15, 6: 17} if board == 1 else {})
        expected = [2, 2, 2, 2, 2, 0, 0, 0, 2, 2, 2, 2, 2, 2, 2, 1, 2, 3, 1, 1]
        self.assertEqual([counts[i] for i in range(20)], expected)

    def test_half_band_returns_all_flows_to_small_cores(self):
        for board, offset in [(1, 0), (130, 5)]:
            expected = (0, 1, 2, 3, 4, 10, 11, 12, 13, 14)
            self.assertEqual(steering.initial_queues(board),
                             {b: expected[(b + offset) % 10] for b in range(16)})

    def test_each_table_requires_matching_worker_profile(self):
        for full, rx, prep in [(False, [5, 15, 7, 18, 6, 19], 8), (True, [5, 6, 7, 8], 15)]:
            config = {"requested_affinity": {"rx_cpus": rx, "rx_workers_per_cpu": 1,
                                            "prepare_cpu": prep, "gpu_cpu": 16}}
            with tempfile.TemporaryDirectory() as temp, patch.object(steering, "verify_idle"), patch.object(
                steering, "command", return_value=json.dumps(config)
            ) as command:
                with self.assertRaisesRegex(RuntimeError, "CPU preset"):
                    steering.apply(Path(temp), full_band=full)
                self.assertEqual(command.call_count, 1)
                self.assertFalse(list(Path(temp).iterdir()))

    def test_rejects_live_receiver_before_any_port_commands(self):
        with patch.object(steering, "command") as command, patch.object(
            steering.urllib.request, "urlopen"
        ) as request:
            request.return_value.__enter__.return_value.read.return_value = b'{"state":"RECEIVING"}'
            with self.assertRaisesRegex(RuntimeError, "active workload"):
                steering.verify_idle()
            command.assert_not_called()
