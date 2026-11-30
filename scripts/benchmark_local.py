#!/usr/bin/env python3
"""Build, measure and crash three real node processes on one local machine."""
import argparse
import datetime
import hashlib
import json
import os
import pathlib
import platform
import signal
import socket
import subprocess
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="bench-results/three-node-local.json")
    parser.add_argument("--operations", type=int, default=1000)
    parser.add_argument("--trials", type=int, default=3)
    args = parser.parse_args()
    if not 1 <= args.trials <= 10 or not 1 <= args.operations <= 2000:
        parser.error("use 1-10 trials and 1-2000 operations (retained-log baseline)")
    output = (ROOT / args.output).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    processes = {}
    logs = {}
    report = {"scope": "three OS processes, same host, local disks and loopback network",
              "started_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
              "platform": platform.platform(), "trials": [],
              "source_sha256": {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                                for p in sorted(ROOT.rglob("*.go"))},
              "notes": ["Working-tree measurements; source hashes identify the measured code.",
                        "No AWS, cross-AZ, power-loss or sustained production-load claim.",
                        "All throughput and latency figures include client routing and durable quorum barriers."]}
    with tempfile.TemporaryDirectory(prefix="rivet-bench-") as directory:
        work = pathlib.Path(directory)
        for binary in ("rivet-node", "rivet-client", "rivet-bench"):
            subprocess.run(["go", "build", "-o", str(work / binary), "./cmd/" + binary],
                           cwd=ROOT, check=True)
        reservations = []
        for _ in range(3):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            reservations.append(sock)
        addresses = [f"127.0.0.1:{s.getsockname()[1]}" for s in reservations]
        members = ",".join(f"{i + 1}={a}" for i, a in enumerate(addresses))
        for sock in reservations:
            sock.close()

        def start(node_id):
            log = open(work / f"node-{node_id}.log", "ab", buffering=0)
            logs[node_id] = log
            processes[node_id] = subprocess.Popen(
                [str(work / "rivet-node"), "-id", str(node_id), "-data-dir",
                 str(work / f"data-{node_id}"), "-peers", members, "-cluster", "local-benchmark"],
                cwd=ROOT, stdout=log, stderr=log)

        def stop(node_id):
            process = processes.pop(node_id, None)
            if process:
                process.kill()
                process.wait(timeout=10)
                logs.pop(node_id).close()

        def cli(*arguments, timeout=15):
            result = subprocess.run([str(work / "rivet-client"), "-nodes", ",".join(addresses),
                                     "-timeout", "10s", *arguments], cwd=ROOT, check=True,
                                    capture_output=True, text=True, timeout=timeout)
            return result.stdout

        def statuses():
            return [json.loads(line) for line in cli("status").splitlines() if line.strip()]

        try:
            for node_id in range(1, 4):
                start(node_id)
            cli("put", "acknowledged", "survives")  # also waits for election
            report["initial_nodes"] = statuses()
            for write_percent in (100, 50, 0):
                for trial in range(args.trials):
                    result = subprocess.run(
                        [str(work / "rivet-bench"), "-nodes", ",".join(addresses),
                         "-operations", str(args.operations), "-clients", "4",
                         "-write-percent", str(write_percent), "-seed", str(trial + 1)],
                        cwd=ROOT, check=True, capture_output=True, text=True, timeout=180)
                    measurement = json.loads(result.stdout)
                    measurement["trial"] = trial + 1
                    report["trials"].append(measurement)
                    print(f"writes={write_percent}% trial={trial + 1}: "
                          f"{measurement['operations_per_second']:.1f} ops/s, "
                          f"p99={measurement['p99_ms']:.2f} ms", flush=True)
            leader = next(s["node_id"] for s in statuses() if s["role"] == "Leader")
            start_time = time.monotonic()
            stop(leader)
            read = json.loads(cli("get", "acknowledged"))
            report["leader_sigkill_to_successful_read_ms"] = (time.monotonic() - start_time) * 1000
            if not read.get("found") or read.get("value") != "c3Vydml2ZXM=":
                raise RuntimeError("acknowledged data missing after leader SIGKILL")
            start_time = time.monotonic()
            start(leader)
            # Catch-up includes every retained entry, even those before checkpoints.
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                states = statuses()
                current = next((s for s in states if s.get("node_id") == leader), {})
                target = max(s.get("commit_index", 0) for s in states)
                if current.get("applied_index", 0) >= target > 0:
                    break
                time.sleep(.05)
            else:
                raise RuntimeError("restarted replica never caught up")
            report["replica_restart_to_caught_up_ms"] = (time.monotonic() - start_time) * 1000
            report["before_cluster_restart"] = statuses()
            for node_id in range(1, 4):
                stop(node_id)
            start_time = time.monotonic()
            for node_id in range(1, 4):
                start(node_id)
            read = json.loads(cli("get", "acknowledged"))
            if not read.get("found") or read.get("value") != "c3Vydml2ZXM=":
                raise RuntimeError("acknowledged data missing after all-node SIGKILL")
            report["cluster_restart_to_successful_read_ms"] = (time.monotonic() - start_time) * 1000
            report["final_nodes"] = statuses()
            report["completed_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            report["recovery_checks"] = "passed"
        finally:
            for node_id in list(processes):
                stop(node_id)
            report["node_logs"] = {str(i): (work / f"node-{i}.log").read_text(errors="replace")
                                   for i in range(1, 4) if (work / f"node-{i}.log").exists()}
            output.write_text(json.dumps(report, indent=2) + "\n")
    print(f"Results: {output}", flush=True)


if __name__ == "__main__":
    main()
