"""P3.3 offline replay throughput: the whole long capture through the file source.

Each run is a fresh checker pinned (with ``perf stat``) to the checker CPU,
reading the capture through the adapter's file-source input config and
writing its outputs to a stdout file. Records ``instructions:u`` and
``task-clock`` (perf), absolute peak RSS (wait4 ru_maxrss, which covers the
waited-for checker, plus sampled VmHWM of perf's child), wall time, and
records/s and cycles/s. Default: 1 warm-up + 3 measured runs, each behind the
quiet-CPU gate.
"""
from __future__ import annotations

import argparse
import csv
import json
import pathlib
import platform
import socket
import statistics
import sys
import time
from typing import Any

import common
import steady


def children_of(pid: int) -> list[int]:
    found = []
    try:
        for task in pathlib.Path(f"/proc/{pid}/task").iterdir():
            text = (task / "children").read_text().split()
            found.extend(int(item) for item in text)
    except OSError:
        pass
    return found


def parse_perf(path: pathlib.Path) -> dict[str, Any]:
    values: dict[str, Any] = {}
    if not path.is_file():
        return values
    for line in path.read_text().splitlines():
        if not line or line.startswith("#"):
            continue
        fields = line.split(",")
        if len(fields) < 3:
            continue
        raw, unit, event = fields[0], fields[1], fields[2]
        try:
            value = float(raw)
        except ValueError:
            value = None
        values[event] = {"value": value, "unit": unit, "raw": line}
    return values


def count_outputs(path: pathlib.Path) -> dict[str, Any]:
    """Lines, bytes and per-output `= true` counts of the checker's stdout."""
    lines = size = 0
    trues: dict[str, int] = {}
    with path.open("rb") as stream:
        for line in stream:
            lines += 1
            size += len(line)
            if line.endswith(b"= true\n"):
                name = line.split(b"[", 1)[0].decode(errors="replace")
                trues[name] = trues.get(name, 0) + 1
    return {"lines": lines, "bytes": size, "true_counts": trues}


def one_run(args: argparse.Namespace, adapter: Any, index: int, role: str, spec: pathlib.Path,
            input_path: pathlib.Path, info: dict[str, Any]) -> dict[str, Any]:
    label = f"{index:02d}-{role}"
    run_dir = args.out / "runs" / label
    run_dir.mkdir(parents=True)
    gate = common.wait_for_quiet(args.quiet_cpus, args.quiet_timeout, args.quiet_interval,
                                 args.quiet_max_busy)
    common.json_write(run_dir / "quiet-gate.json", gate)
    common.host_snapshot(run_dir / "host-snapshot.json")
    row: dict[str, Any] = {"variant": args.variant, "index": index, "role": role, "run": label,
                           "quiet_gate_passed": gate["passed"]}
    if not gate["passed"]:
        row.update(status="error", error=f"quiet CPU gate failed: {gate.get('reason')}")
        return row
    checker = common.checker_command(args.checker_entry["path"], spec, input_path, None,
                                     adapter.checker_flags(), args.semantics)
    perf_out = run_dir / "perf.csv"
    command = ["perf", "stat", "-x", ",", "-e", "instructions:u,task-clock", "-o", str(perf_out), "--",
               *checker]
    common.json_write(run_dir / "command.json", {"command": command, "cwd": str(spec.parent)})
    stdout = run_dir / "checker.stdout.log"
    started = time.perf_counter_ns()
    pid = common.exec_child(command, cwd=spec.parent, stdout=stdout, stderr=run_dir / "checker.stderr.log",
                            cpu=args.checker_cpu)
    sampled_hwm = 0
    child_affinity = None
    waited = None
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        waited = common.wait4_nohang(pid)
        if waited is not None:
            break
        for child in children_of(pid):
            hwm = common.proc_rss(child)["vm_hwm_kib"]
            if hwm:
                sampled_hwm = max(sampled_hwm, hwm)
            child_affinity = child_affinity or common.process_affinity(child)
        time.sleep(0.02)
    if waited is None:
        waited = common.stop_child(pid)
        row["timeout"] = True
    wall_s = (time.perf_counter_ns() - started) / 1e9
    perf = parse_perf(perf_out)
    # Hybrid CPUs report cpu_core/instructions/u and cpu_atom/instructions/u.
    counted = [v["value"] for k, v in perf.items() if "instructions" in k and v["value"] is not None]
    instructions = sum(counted) if counted else None
    task_clock_ms = next((v["value"] for k, v in perf.items() if "task-clock" in k), None)
    outputs = count_outputs(stdout)
    if not args.keep_stdout:
        stdout.unlink()
    stderr = (run_dir / "checker.stderr.log").read_text(errors="replace").strip()
    records = info["records"]
    rpc = args.rpc
    exit_ok = waited is not None and waited.get("status") == "exited" and waited.get("code") == 0
    row.update({
        "status": "complete" if exit_ok and not row.get("timeout") else "error",
        "exit": waited, "checker_affinity": child_affinity,
        "wall_seconds": wall_s,
        "task_clock_ms": task_clock_ms, "instructions_u": instructions,
        "peak_rss_kib": max(filter(None, [(waited or {}).get("ru_maxrss_kib"), sampled_hwm or None]),
                            default=None),
        "peak_rss_wait4_kib": (waited or {}).get("ru_maxrss_kib"), "peak_rss_sampled_kib": sampled_hwm or None,
        "records": records, "cycles": records / rpc if rpc else None,
        "records_per_sec_wall": records / wall_s if wall_s else None,
        "records_per_sec_task_clock": records / (task_clock_ms / 1000) if task_clock_ms else None,
        "cycles_per_sec_wall": common.per_cycle(records / wall_s if wall_s else None, rpc),
        "cycles_per_sec_task_clock": common.per_cycle(
            records / (task_clock_ms / 1000) if task_clock_ms else None, rpc),
        "instructions_per_record": instructions / records if instructions else None,
        "perf": perf, "stdout": outputs, "stderr_tail": stderr[-2000:],
    })
    if row["status"] != "complete":
        row["error"] = stderr.splitlines()[-1] if stderr else f"exit {waited}"
    return row


def run(args: argparse.Namespace, adapter: Any) -> int:
    capture, meta = steady.resolve_capture(args, adapter)
    info = common.read_capture(capture, common.manifest_clock(args.manifest))
    if meta.get("sha256") and meta["sha256"] != info["sha256"]:
        raise common.DriverError(f"capture sha256 {info['sha256']} differs from manifest {meta['sha256']}")
    descriptor = steady.descriptor_for(capture, meta)
    args.rpc, rpc_source = common.records_per_cycle("steady", args.records_per_cycle,
                                                    meta.get("records_per_cycle"), capture, adapter)
    if args.limit_records and args.limit_records < info["records"]:
        # The file source rejects records after `through`, so replay a prefix copy.
        prefix = args.out / f"capture-first-{args.limit_records}.jsonl"
        with capture.open("rb") as source, prefix.open("wb") as target:
            for number, line in enumerate(source, 1):
                if number > args.limit_records:
                    break
                target.write(line)
        meta = {**meta, "limited_from": str(capture), "limited_from_sha256": info["sha256"]}
        capture = prefix
        info = {**common.read_capture(prefix, common.manifest_clock(args.manifest)), "limited": True}
    workload = {"kind": "replay", "capture": str(capture), "records": info["records"],
                "through": info["records"], "epoch": info["epoch"], "journal_clock": info["journal_clock"],
                "descriptor": descriptor, "after": 0}
    spec = common.stage_spec(adapter, args.out / "staging" / "replay.spec", [], workload)
    input_path = args.out / "input.json"
    common.json_write(input_path, adapter.input_config(None, info["epoch"], None, None, workload))
    protocol = {
        "schema_version": 1, "experiment": "journal-version-comparison-20261010", "mode": "replay",
        "variant": args.variant, "adapter": args.adapter,
        "capture": {**info, "selection": meta}, "records_per_cycle": {"value": args.rpc, "source": rpc_source},
        "runs": {"warmups": args.warmups, "measured": args.repeats},
        "measurement": ("perf stat -x, -e instructions:u,task-clock, perf and checker pinned to the checker "
                        "CPU; peak RSS = max(wait4 ru_maxrss of perf incl. its waited checker, sampled "
                        "VmHWM of perf's child); outputs to a stdout file (counted, then deleted)"),
        "checker": args.checker_entry, "checker_command_flags": adapter.checker_flags(),
        "semantics_override": args.semantics, "checker_cpu": args.checker_cpu,
        "staged_spec": {"spec": str(spec), "files_sha256": common.sha256_tree(spec.parent, "*.dsrv")},
        "quiet_cpu_gate": {"cpus": list(args.quiet_cpus), "max_busy_fraction": args.quiet_max_busy,
                           "interval_seconds": args.quiet_interval, "timeout_seconds": args.quiet_timeout},
        "environment": {"hostname": socket.gethostname(), "platform": platform.platform(),
                        "python": sys.version},
        "artifacts": common.driver_hashes(adapter),
    }
    common.json_write(args.out / "protocol.json", protocol)
    rows = []
    roles = ["warmup"] * args.warmups + ["measurement"] * args.repeats
    for index, role in enumerate(roles, 1):
        row = one_run(args, adapter, index, role, spec, input_path, info)
        rows.append(row)
        common.write_row(args.out / "runs.jsonl", row)
        print(f"replay {row['run']}: {row['status']} wall={row.get('wall_seconds')} "
              f"records/s={row.get('records_per_sec_wall')} rss_kib={row.get('peak_rss_kib')} "
              f"{row.get('error', '')}", flush=True)
        if row["status"] != "complete":
            break
    measured = [r for r in rows if r["role"] == "measurement" and r["status"] == "complete"]

    def med(key: str) -> float | None:
        values = [r[key] for r in measured if r.get(key) is not None]
        return statistics.median(values) if values else None
    summary = {"variant": args.variant, "records": info["records"], "records_per_cycle": args.rpc,
               "measured_complete": len(measured), "measured_expected": args.repeats,
               **{f"median_{key}": med(key) for key in (
                   "wall_seconds", "task_clock_ms", "instructions_u", "peak_rss_kib",
                   "records_per_sec_wall", "records_per_sec_task_clock", "cycles_per_sec_wall",
                   "cycles_per_sec_task_clock", "instructions_per_record")}}
    common.json_write(args.out / "summary.json", summary)
    with (args.out / "replay-summary.csv").open("w", newline="") as stream:
        fields = ["variant", "run", "role", "status", "records", "cycles", "wall_seconds", "task_clock_ms",
                  "instructions_u", "instructions_per_record", "peak_rss_mib", "records_per_sec_wall",
                  "records_per_sec_task_clock", "cycles_per_sec_wall", "cycles_per_sec_task_clock"]
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for r in rows:
            writer.writerow({**r, "peak_rss_mib": r["peak_rss_kib"] / 1024 if r.get("peak_rss_kib") else None})
    print(json.dumps(summary, indent=2))
    return 0 if len(measured) == args.repeats else 1
