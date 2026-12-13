#!/usr/bin/env python3
"""Native Spark offline gates. Run only after the managed observation drains."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess

PROFILES = {(1,4096),(8,4096),(16,2048),(32,1024),(64,512),(128,256)}


def summarize(baseline, candidate):
    def samples(reports):
        if len(reports) != 3:
            raise ValueError("three measurements required")
        result = {}
        for v in reports:
            rows = v["profiles"]
            if len(rows) != len(PROFILES) or {(p["inputs"],p["channels"]) for p in rows} != PROFILES:
                raise ValueError("missing profile")
            for p in rows:
                if p["exact_products"] != "PASS" or p["recording"]["acquisition_result"] != "PASS":
                    raise ValueError("offline product or recording failure")
                result.setdefault((p["inputs"],p["channels"]), []).append(p["realtime_multiple"])
        return {k: statistics.median(values) for k, values in result.items()}

    old, new = samples(baseline), samples(candidate)
    result = []
    for k in sorted(PROFILES):
        ratio = new[k] / old[k]
        if k[0] <= 64 and not (new[k] >= 1.5 and ratio >= .9):
            raise RuntimeError(f"throughput gate failed for {k}, {new[k]}x relative {ratio}")
        result.append(dict(inputs=k[0], channels=k[1], baseline=old[k],
                           realtime_multiple=new[k], relative_to_baseline=ratio))
    return result


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("directory", type=Path, help="contains baseline-test, candidate-test and xengine")
    args = ap.parse_args()
    root = args.directory.resolve()
    out = root / "qualification"
    out.mkdir()
    installed = Path("/opt/xengine/current/bin/xengine")
    settings = ["--current-config", "/etc/xengine/current-managed.yaml", "--validate-config"]
    cfg = json.loads(subprocess.check_output([installed, *settings]))
    if cfg != json.loads(subprocess.check_output([root / "xengine", *settings])):
        raise ValueError("current profile changed")
    aff = cfg["requested_affinity"]
    env = dict(os.environ, XENGINE_GPU_CHECK_CPU=str(aff["gpu_cpu"]),
               XENGINE_GPU_CHECK_DEVICE=str(cfg["gpu_device"]), XENGINE_GPU_MEMORY_MODE=cfg["gpu_memory_mode"],
               XENGINE_PREPARE_CPU=str(aff["prepare_cpu"]), XENGINE_GPU_BATCH=str(cfg["gpu_batch"]),
               XENGINE_WRITER_CPU=str(cfg["writer_cpu"]), XENGINE_RX_CPUS=json.dumps(aff["rx_cpus"]))

    def test(which, label, name):
        print(label, flush=True)
        log = out / (label + ".log")
        with log.open("x") as stream:
            subprocess.run([root / (which + "-test"), "node_v3::" + name, "--exact", "--ignored",
                            "--nocapture", "--test-threads=1"], env=env, stdout=stream,
                           stderr=subprocess.STDOUT, timeout=600, check=True)
        if "1 passed; 0 failed" not in log.read_text():
            raise RuntimeError("test not executed: " + name)

    for name in ("integer_window_batch_diagnostics", "integer_windows_gpu_exact_oracle",
                 "streaming_missing_data_matches_masked_cpu_reference",
                 "streaming_empty_window_keeps_zero_joint_count_and_missing_flags"):
        test("candidate", name, "mapped_tests::" + name)
    results = {"baseline": [], "candidate": []}
    for i in range(3):
        for side in (("baseline","candidate") if i % 2 == 0 else ("candidate","baseline")):
            label = f"{side}-{i}"
            path = out / (label + ".json")
            env["XENGINE_PIPELINE_REPORT"] = str(path)
            test(side, label, "tests::full_packet_pipeline_throughput")
            report = json.loads(path.read_text())
            if report["gpu_batch"] != cfg["gpu_batch"] or report["compute_cpu"] != aff["gpu_cpu"]:
                raise ValueError("placement or batch changed")
            results[side].append(report)
    profiles = summarize(**results)
    gate = dict(schema="xengine.ring-residency-gate.v1", status="PASS", candidate_sha256=sha(root/"xengine"),
                baseline_sha256=sha(installed), integer_window_diagnostics="PASS", integer_oracle="PASS",
                pipeline_profiles=profiles, samples_per_build=3, statistic="median",
                scope="synthetic SPEC, native CUDA and archive; no NIC or hardware science qualification")
    (out/"gate.json").write_text(json.dumps(gate, indent=2, allow_nan=False)+"\n")
    print(json.dumps(gate),flush=True)


if __name__ == "__main__":
    main()
