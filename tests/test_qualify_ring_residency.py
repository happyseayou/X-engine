import importlib.util
import unittest
from pathlib import Path

script = Path(__file__).resolve().parents[1] / "scripts/qualify_ring_residency.py"
spec = importlib.util.spec_from_file_location("gate", script)
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


def reports(*rates):
    return [
        {"profiles": [
            {"inputs": n, "channels": c, "realtime_multiple": rate if n <= 64 else 0.8,
             "exact_products": "PASS", "recording": {"acquisition_result": "PASS"}}
            for n, c in sorted(gate.PROFILES)
        ]}
        for rate in rates
    ]


class ThroughputGateTests(unittest.TestCase):
    def setUp(self):
        self.old = reports(2.1, 2.0, 1.8)

    def test_median_per_profile_with_diagnostic_128_input_case(self):
        new = reports(1.8, 3.5, 1.7)
        new[1]["profiles"].reverse()
        rows = gate.summarize(self.old, new)
        self.assertEqual(len(rows), 6)
        self.assertEqual(rows[2]["inputs"], 16)
        self.assertEqual(rows[2]["realtime_multiple"], 1.8)
        self.assertEqual(rows[2]["relative_to_baseline"], 0.9)
        self.assertEqual(rows[-1]["realtime_multiple"], 0.8)

    def test_one_slow_profile_fails_even_when_others_are_fast(self):
        for baseline, current in [(2.0, 1.79), (1.56, 1.49)]:
            with self.subTest(rate=current):
                new = reports(3.0, 3.0, 3.0)
                for sample in new[:2]:
                    sample["profiles"][2]["realtime_multiple"] = current
                with self.assertRaisesRegex(RuntimeError, "16, 2048"):
                    gate.summarize(reports(*([baseline] * 3)), new)

    def test_missing_or_duplicate_profile_fails(self):
        with self.assertRaises(ValueError):
            gate.summarize(self.old[:2], self.old)
        new = reports(2.0, 2.0, 2.0)
        new[2]["profiles"][2] = new[2]["profiles"][1]
        with self.assertRaises(ValueError):
            gate.summarize(self.old, new)

    def test_bad_product_or_seal_fails_even_if_not_in_median(self):
        for key in ("recording", "exact_products"):
            with self.subTest(key=key):
                new = reports(2.0, 2.0, 8.0)
                row = new[2]["profiles"][-1]
                row[key] = {"acquisition_result": "FAIL"} if key == "recording" else "FAIL"
                with self.assertRaises(ValueError):
                    gate.summarize(self.old, new)


if __name__ == "__main__":
    unittest.main()
