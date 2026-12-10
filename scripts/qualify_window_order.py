#!/usr/bin/env python3
"""Finite, receiver-local window-order regression and throughput gate.

No control writes. Reuse the existing packet-path benchmark and startup guard;
do not launch a separate CPU/GPU IQ numerical qualification.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess


def save(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def build_gate(baseline, candidate, sha):
    old = {p["inputs"]: p for p in baseline["pipeline"]["profiles"]}
    profiles = []
    for profile in candidate["pipeline"]["profiles"]:
        p = {k: profile[k] for k in ("inputs", "channels", "memory_mode", "realtime_multiple")}
        p["relative_to_baseline"] = p["realtime_multiple"] / old[p["inputs"]]["realtime_multiple"]
        if p["inputs"] <= 64:
            if p["realtime_multiple"] < 1.5 or p["relative_to_baseline"] < .9:
                raise RuntimeError("packet-path throughput gate failed: " + str(p))
        profiles.append(p)
    required = {(1, 4096), (8, 4096), (16, 2048), (32, 1024), (64, 512), (128, 256)}
    if len(profiles) != 6 or {(p["inputs"], p["channels"]) for p in profiles} != required:
        raise RuntimeError("incomplete packet-path throughput profiles")
    current = statistics.median(p["realtime_multiple"] for p in candidate["window_benchmarks"])
    previous = statistics.median(p["realtime_multiple"] for p in baseline["window_benchmarks"])
    window = {"inputs": 16, "channels": 2048, "batch_spectra": 4096, "integration_spectra": 16000,
              "realtime_multiple": current, "baseline_realtime_multiple": previous,
              "relative_to_baseline": current / previous, "samples": 3}
    if current < 1.2 or window["relative_to_baseline"] < .9:
        raise RuntimeError("window-path throughput gate failed: " + str(window))
    return {"schema": "xengine.window-order-gate.v1", "status": "PASS", "candidate_sha256": sha,
            "counter_regression": "PASS", "old_negative_control": "EXPECTED_MISMATCH",
            "window_throughput": window, "pipeline_profiles": profiles,
            "required_full_pipeline_multiple": 1.5, "minimum_relative_throughput": .9,
            "scope": "offline ordering/count and capacity; no NIC or scientific qualification",
            "separate_cpu_iq_qualification": False, "existing_startup_selfcheck": "retained"}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", type=Path, required=True)
    ap.add_argument("--directory", type=Path, required=True)
    ap.add_argument("--probe", type=Path, required=True)
    ap.add_argument("--baseline", type=Path)
    ap.add_argument("--target", type=Path, default=Path("/home/astrolab/X-engine/target"))
    args = ap.parse_args()
    source, out = args.source.resolve(), args.directory.resolve()
    out.mkdir(parents=True, exist_ok=False)
    env = os.environ.copy()
    env.update(PATH="/home/astrolab/.cargo/bin:/usr/local/cuda/bin:" + env["PATH"],
               CUDA_HOME="/usr/local/cuda", XENGINE_CUDA_ARCHITECTURES="121",
               CARGO_TARGET_DIR=str(args.target), CARGO_BUILD_JOBS="4", CARGO_TERM_COLOR="never")

    def run(label, argv, timeout=900, capture=False):
        print(json.dumps({"step": label, "state": "RUNNING", "source": str(source)}), flush=True)
        save(out / (label + "-intent.json"), {"argv": list(map(str, argv)), "source": str(source)})
        with (out / (label + ".log")).open("x") as log:
            subprocess.run(list(map(str, argv)), cwd=source, env=env, stdout=log,
                           stderr=subprocess.STDOUT, timeout=timeout, check=True)
        return (out / (label + ".log")).read_text() if capture else None

    try:
        probe = out / "window-order"
        run("compile-probe", ["/usr/local/cuda/bin/nvcc", "-O3", "-std=c++17", "-arch=sm_121",
            "-I" + str(source / "cuda/include"), source / "cuda/src/xengine_cuda.cu", args.probe,
            "-Xlinker", "--wrap=cudaMemcpy", "-Xlinker", "--wrap=cudaMemcpyAsync", "-o", probe], 180)
        argv = [probe] + ([] if args.baseline else ["--expect-defect"])
        rows = [json.loads(s) for s in run("counter-regression", argv, 45, True).splitlines()]
        summaries = [r for r in rows if "checked_windows" in r]
        assert len(summaries) == 6
        assert all(r["result"] == "MATCH" for r in summaries[:3])
        assert all(r["result"] == ("MATCH" if args.baseline else "COUNT_MISMATCH") for r in summaries[3:])
        if args.baseline:
            assert all(r["injected"] == 1 and r["ordered_upload"] for r in summaries[3:])
        benchmarks = []
        for i in range(3):
            benchmarks.append(json.loads(run("window-throughput-" + str(i), [probe, "--benchmark"], 45, True)))

        installed = Path("/opt/xengine/current/bin/xengine")
        cfg = json.loads(run("config", [installed, "--current-config",
            "/etc/xengine/current-managed.yaml", "--validate-config"], 20, True))
        placement = cfg["requested_affinity"]
        env.update(XENGINE_GPU_CHECK_CPU=str(placement["gpu_cpu"]),
                   XENGINE_GPU_CHECK_DEVICE=str(cfg["gpu_device"]),
                   XENGINE_GPU_MEMORY_MODE=cfg["gpu_memory_mode"],
                   XENGINE_PREPARE_CPU="" if placement.get("prepare_cpu") is None else str(placement["prepare_cpu"]),
                   XENGINE_GPU_BATCH=str(cfg["gpu_batch"]),
                   XENGINE_WRITER_CPU=str(cfg["writer_cpu"]),
                   XENGINE_RX_CPUS=json.dumps(placement["rx_cpus"]),
                   XENGINE_PIPELINE_REPORT=str(out / "pipeline.json"))
        if args.baseline:
            run("output-tests", ["cargo", "test", "--offline", "--locked", "--release",
                "-p", "xengine-output"], 900)
            run("build-engine", ["cargo", "build", "--offline", "--locked", "--release", "-p", "xengine"], 900)
            candidate = out / "xengine"
            import shutil
            shutil.copy2(args.target / "release/xengine", candidate)
        # Same full path, original profile set and 1.5x gate as build_current.sh.
        run("packet-pipeline", ["cargo", "test", "--offline", "--locked", "--release", "-p",
            "xengine-live", "--lib", "node_v3::tests::full_packet_pipeline_throughput", "--",
            "--exact", "--ignored", "--nocapture", "--test-threads=1"], 900)
        pipeline = json.loads((out / "pipeline.json").read_text())
        result = {"status": "PASS", "negative_control": args.baseline is None,
                  "counter_cases": summaries, "window_benchmarks": benchmarks, "pipeline": pipeline,
                  "cuda_source_sha256": hashlib.sha256((source / "cuda/src/xengine_cuda.cu").read_bytes()).hexdigest()}
        if args.baseline:
            sha = hashlib.sha256(candidate.read_bytes()).hexdigest()
            result["candidate_sha256"] = sha
            gate = build_gate(json.loads((args.baseline / "result.json").read_text()), result, sha)
            save(out / "gate.json", gate)
        save(out / "result.json", result)
        print(json.dumps({"state": "PASS", "directory": str(out),
                          "negative_control": args.baseline is None}), flush=True)
    except BaseException as error:
        save(out / "result.json", {"status": "FAIL", "error": str(error), "automatic_retry": False})
        raise


if __name__ == "__main__":
    main()
