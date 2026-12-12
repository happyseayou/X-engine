#!/usr/bin/env python3
"""Read paired raw and bgcal HDF5 files locally, one integration at a time.

Run xengine --review-node on the raw file separately to verify its content seal.
This checks identity, axes, interval coverage, support, flags and auto power.
It does not qualify the sky signal or independently refit the background.
"""
import argparse
import json
from pathlib import Path

import h5py
import numpy as np


def require(condition, message):
    if not condition:
        raise ValueError(message)


def review(raw_path, corrected_path):
    with h5py.File(raw_path, "r") as raw, h5py.File(corrected_path, "r") as bg:
        contract = json.loads(bytes(raw["observation/contract"][:]))
        meta = json.loads(bytes(bg["metadata_json"][:]))
        science = contract["science"]
        reference = meta["reference"]
        require(raw["integrity/seal"].size == 32, "raw file has no seal")
        candidate = meta["candidate"]
        if meta["schema"] == "bgcal.offline.v1":
            window = meta
            link = science["metadata"]["calibration"]
            require(link["background_applied"] is False and
                    bytes(raw["integrity/seal"][:]).hex() == meta["raw_seal"], "wrong raw file")
            require(meta["template_id"] == reference["template_id"], "template ID differs")
            if not meta["explicit_override"]:
                receipt = link["reference"]
                for key in ("template_id", "template_sha256", "validation_sha256", "validation_passed"):
                    require(receipt[key] == meta[key], f"receipt differs for {key}")
            require(candidate is True or (candidate is False and meta["validation_passed"] is True
                    and reference["inspection_only"] is False), "unqualified subtraction")
        else:
            # Read previously sealed, paired live files for historical review.
            require(meta["schema"] == "bgcal.archive.v1", "unknown archive schema")
            window = meta["window"]
            request = science["metadata"]["background_archive"]
            require(window["request"] == request and window["owner_generation"] == contract["owner_generation"]
                    and request["template_id"] == reference["template_id"], "background request differs")
            require(candidate == (request["mode"] == "candidate")
                    and meta["validation_passed"] == request["validation_passed"]
                    and (request["accept_candidate"] is True if candidate else
                         request["mode"] == "applied" and meta["validation_passed"] is True),
                    "invalid validation or candidate label")
        require(window["recording_id"] == contract["observation_id"]
                and window["observation_id"] == science["receiver_observation_id"]
                and meta["node_id"] == contract["node_id"], "observation, recording or node differs")
        require(contract["inputs"] == meta["inputs"]
                and np.array_equal(raw["axes/raw_bin_index"][:], meta["bins"]),
                "input or frequency axes differ")
        i, j = np.triu_indices(len(meta["inputs"]))
        require(np.array_equal(raw["axes/baseline_pairs"][:], np.column_stack([i, j])),
                "baseline order differs")
        auto = np.tile(i == j, len(meta["bins"]))
        rows = raw["time/start_sample0"].shape[0]
        require(rows and bg["sample_bounds"].shape == (rows, 2), "row count differs")
        for name in ("count", "real", "imag", "raw_flags", "quality"):
            require(bg[name].shape == (rows, len(auto)), f"unexpected shape for {name}")
        codes = meta["quality_codes"]
        require(len(set(codes)) == len(codes), "ambiguous quality labels")
        expected = codes.index("CANDIDATE" if candidate else "APPLIED")
        forbidden = codes.index("APPLIED" if candidate else "CANDIDATE")
        counts = np.zeros(len(codes), dtype=np.int64)
        cursor = int(contract["start_sample0"])
        changed = 0
        for row in range(rows):
            start, end = map(int, bg["sample_bounds"][row])
            require(cursor == start == int(raw["time/start_sample0"][row])
                    and start < end == int(raw["time/end_sample0"][row]),
                    f"inconsistent interval at row {row}")
            cursor = end
            count = bg["count"][row]
            flags = bg["raw_flags"][row]
            require(np.array_equal(count, raw["visibility/valid_count"][row].reshape(-1))
                    and np.array_equal(flags, raw["visibility/flags"][row].reshape(-1)),
                    f"support differs at row {row}")
            q = bg["quality"][row]
            require(np.all(q < len(codes)) and not np.any(q == forbidden),
                    f"unexpected quality code at row {row}")
            counts += np.bincount(q, minlength=len(codes))
            ok = q == expected
            power = q == codes.index("AUTO_POWER")
            valid = (count > 0) & (flags == 0)
            require(np.array_equal(power, auto & valid)
                    and not np.any(ok & (auto | ~valid)), f"quality mismatch at row {row}")
            sums = raw["visibility/sum"][row].reshape(-1, 2)
            use = power | ok
            differs = np.zeros(len(q), dtype=bool)
            for axis, key in enumerate(("real", "imag")):
                values = bg[key][row]
                mean = sums[:, axis] / np.maximum(count, 1)
                require(np.all(np.isfinite(values[use])) and np.all(np.isnan(values[~use])),
                        f"invalid {key} mask at row {row}")
                require(np.array_equal(mean[power], values[power]), f"auto power differs at row {row}")
                differs |= ok & (mean != values)
            changed += int(differs.sum())
        return {
            "paired_file_checks": "PASS",
            "observation_id": window["observation_id"],
            "recording_id": window["recording_id"],
            "template_id": reference["template_id"],
            "mode": "candidate" if candidate else "applied",
            "validation_passed": meta["validation_passed"],
            "rows": rows,
            "start_sample0": contract["start_sample0"],
            "actual_end_sample0": str(cursor),
            "quality": dict(zip(codes, counts.tolist())),
            "changed_cross_cells": changed,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("corrected", type=Path)
    args = parser.parse_args()
    print(json.dumps(review(args.raw, args.corrected), indent=2))
