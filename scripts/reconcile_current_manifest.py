#!/usr/bin/env python3
"""Reconcile already deployed binaries against pinned publication evidence.

Only metadata changes. Unknown drift, altered receipts/artifacts and concurrent
manifest writes fail closed. The caller must retire receiver/recording ownership.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import subprocess


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def reconcile(current, proof, evidence):
    current, evidence = Path(current), Path(evidence)
    release = current / "release.json"
    before = release.read_bytes()
    if hashlib.sha256(before).hexdigest() != proof["release_before_sha256"]:
        raise ValueError("release changed since audit")
    metadata = json.loads(before)
    allowed = proof["components"]
    verified = {}
    for name, item in allowed.items():
        if name not in ("bin/bgcal", "bin/xengine-monitor"):
            raise ValueError("component outside this metadata repair")
        if metadata["files"][name] != item["manifest_before_sha256"]:
            raise ValueError("manifest entry changed: " + name)
        receipt = Path(item["publication"])
        if digest(receipt) != item["publication_sha256"]:
            raise ValueError("publication changed: " + name)
        publication = json.loads(receipt.read_text())
        if publication.get("status") != "PASS":
            raise ValueError("publication not confirmed: " + name)
        declared = publication
        for key in item["hash_path"]:
            declared = declared[key]
        if declared != item["sha256"] or digest(item["artifact"]) != declared:
            raise ValueError("published artifact mismatch: " + name)
        if digest(current / name) != declared:
            raise ValueError("installed binary differs from published artifact: " + name)
        verified[name] = {**item, "binary_modified": False}
    # Retain the full integrity check; the supplied proof explains only these
    # already deployed components. No other entry can be silently rebased.
    for name, sha in metadata["files"].items():
        expected = allowed[name]["sha256"] if name in allowed else sha
        if digest(current / name) != expected:
            raise ValueError("unexplained installed drift: " + name)
    evidence.mkdir(parents=True, exist_ok=False)
    (evidence / "release-before.json").write_bytes(before)
    for name, item in allowed.items():
        metadata["files"][name] = item["sha256"]
    metadata["manifest_reconciliation"] = {
        "updated_at_utc": datetime.now(timezone.utc).isoformat(),
        "release_before_sha256": proof["release_before_sha256"],
        "scope": "record prior confirmed monitor/bgcal publications; no binary replacement",
        "components": verified,
    }
    if release.read_bytes() != before:
        raise ValueError("concurrent release write")
    temporary = current / ".release.reconcile-next"
    try:
        with temporary.open("x") as stream:
            json.dump(metadata, stream, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        temporary.replace(release)
        fd = os.open(current, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)
    result = {"status": "PASS", "release_after_sha256": digest(release),
              "components": verified, "binary_writes": 0}
    (evidence / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--proof", type=Path, required=True)
    ap.add_argument("--evidence", type=Path, required=True)
    args = ap.parse_args()
    for unit in ("xengine.service", "t510-time-rx.service"):
        state = subprocess.check_output(
            ["systemctl", "show", unit, "--property=ActiveState", "--value"], text=True).strip()
        if state != "inactive":
            raise RuntimeError("service is not retired: " + unit)
    session = Path("/var/lib/xengine/bgcal/session.json")
    if session.exists() and json.loads(session.read_text()) is not None:
        raise RuntimeError("background session is still owned")
    print(json.dumps(reconcile("/opt/xengine/current", json.loads(args.proof.read_text()), args.evidence)))


if __name__ == "__main__":
    main()
