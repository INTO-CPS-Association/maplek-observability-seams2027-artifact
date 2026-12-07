"""P3.1 latency sweep: the Codex pilot's ``run_latency.py`` protocol, per variant.

Timing starts immediately before the adapter's ``admit`` of the manifest's
decisive record and ends when the independent Pub/Sub receiver gets the named
finding's first true Bool, paired by the staged receipt helper with that exact
journal sequence. Per case and rate: 1 warm-up (nominal), 1 quiet control
(nominal) and 3 measured fault trials; one fresh checker, namespace, sender
and receiver per trial; schedule shuffled with seed 20261009.
"""
from __future__ import annotations

import argparse
import csv
import json
import multiprocessing
import os
import pathlib
import platform
import random
import re
import signal
import socket
import statistics
import subprocess
import sys
import time
import uuid
from typing import Any

import common
import workers

try:
    import redis
except ImportError:
    redis = None


def safe_relative(base: pathlib.Path, value: str, label: str) -> pathlib.Path:
    candidate = pathlib.Path(value)
    resolved = candidate if candidate.is_absolute() else (base / candidate)
    resolved = resolved.resolve()
    if not resolved.is_file():
        raise common.DriverError(f"{label} does not exist: {resolved}")
    return resolved


def load_manifest(path: pathlib.Path) -> dict[str, Any]:
    """Read a P2 manifest (``nominal``, ``cases[]`` with fault/control files)."""
    try:
        manifest = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise common.DriverError(f"cannot read workload manifest {path}: {error}") from error
    if not isinstance(manifest, dict) or not isinstance(manifest.get("cases"), list):
        raise common.DriverError("manifest must contain a cases array")
    base = path.parent.resolve()
    descriptor = (safe_relative(base, manifest["descriptor"], "descriptor")
                  if manifest.get("descriptor") else None)
    nominal = manifest.get("nominal")
    if not isinstance(nominal, dict):
        raise common.DriverError("manifest nominal must be an object with a file")
    nominal_file = safe_relative(base, nominal.get("file", ""), "nominal.file")
    nominal_info = common.read_capture(nominal_file)
    clock = manifest.get("journal_clock")
    if not nominal_info["journal_clock"]:
        if not isinstance(clock, str) or not clock:
            raise common.DriverError("classic fixtures require a frozen manifest journal_clock")
        nominal_info["journal_clock"] = clock
    infos: dict[pathlib.Path, dict[str, Any]] = {nominal_file: nominal_info}
    names: set[str] = set()
    cases: list[dict[str, Any]] = []
    for item in manifest["cases"]:
        name, finding = item.get("name"), item.get("finding")
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
            raise common.DriverError(f"invalid case name: {name!r}")
        if name in names:
            raise common.DriverError(f"duplicate case name: {name}")
        names.add(name)
        if not isinstance(finding, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", finding):
            raise common.DriverError(f"invalid finding output name for {name}: {finding!r}")
        loaded: dict[str, Any] = {"name": name, "finding": finding,
                                  "first_mutation_seq": item.get("first_mutation_seq"),
                                  "source_manifest_case": item}
        for kind in ("fault", "control"):
            spec = item.get(kind)
            if not isinstance(spec, dict):
                raise common.DriverError(f"{name}.{kind} must contain file and target_seq")
            input_file = safe_relative(base, spec.get("file", ""), f"{name}.{kind}.file")
            target_seq = spec.get("target_seq")
            if not isinstance(target_seq, int) or isinstance(target_seq, bool) or target_seq < 1:
                raise common.DriverError(f"{name}.{kind}.target_seq must be a positive integer")
            if target_seq != item["fault"]["target_seq"]:
                raise common.DriverError(f"{name}.{kind}.target_seq must match the fault target")
            info = infos.get(input_file) or common.read_capture(input_file)
            if not info["journal_clock"]:
                info["journal_clock"] = nominal_info["journal_clock"]
            infos[input_file] = info
            if target_seq > info["records"]:
                raise common.DriverError(f"{name}.{kind}.target_seq {target_seq} exceeds {info['records']}")
            if (info["epoch"], info["journal_clock"]) != (nominal_info["epoch"], nominal_info["journal_clock"]):
                raise common.DriverError(f"{name}.{kind} uses an epoch or clock different from nominal")
            loaded[kind] = {"file": input_file, "target_seq": target_seq, **info}
        cases.append(loaded)
    if len(cases) != 6:
        raise common.DriverError(f"P2 requires six domain witnesses; manifest has {len(cases)}")
    return {
        "path": path.resolve(), "raw": manifest, "descriptor": descriptor,
        "descriptor_sha256": common.sha256_file(descriptor) if descriptor else None,
        "nominal_file": nominal_file, "nominal": nominal_info,
        "epoch": nominal_info["epoch"], "clock": nominal_info["journal_clock"],
        "cases": cases, "manifest_sha256": common.sha256_file(path),
        "records_per_cycle": manifest.get("records_per_cycle"),
    }


def workload_for(manifest: dict[str, Any], capture: dict[str, Any], role: str) -> dict[str, Any]:
    return {"kind": "latency", "role": role, "capture": capture["file"],
            "records": capture["records"], "epoch": capture["epoch"],
            "journal_clock": capture["journal_clock"],
            "descriptor": str(manifest["descriptor"]) if manifest["descriptor"] else None,
            "manifest": str(manifest["path"]), "after": 0}


def stage_cases(args: argparse.Namespace, adapter: Any, manifest: dict[str, Any]) -> dict[str, Any]:
    stage_info: dict[str, Any] = {}
    for case in manifest["cases"]:
        stage_dir = args.out / "staging" / f"{case['name']}.spec"
        workload = workload_for(manifest, case["fault"], "stage")
        spec = common.stage_spec(adapter, stage_dir, [case["finding"]], workload)
        names = common.output_names(spec)
        finding = case["finding"]
        if finding not in names:
            raise common.DriverError(f"{finding!r} is not an output of the staged spec for {case['name']}")
        if common.HELPER_OUTPUT not in names or common.CURSOR_OUTPUT not in names:
            raise common.DriverError(f"staged spec lacks {common.HELPER_OUTPUT} or {common.CURSOR_OUTPUT}: {spec}")
        if common.HELPER_OUTPUT >= finding:
            raise common.DriverError(f"helper {common.HELPER_OUTPUT!r} must sort before {finding!r}")
        latency_stage = {
            "spec": str(spec), "finding": finding,
            "helper_output": common.HELPER_OUTPUT, "cursor_output": common.CURSOR_OUTPUT,
            "staged_spec_sha256": common.sha256_file(spec),
            "staged_files_sha256": common.sha256_tree(spec.parent, "*.dsrv"),
            "outputs": names,
            "status_outputs": common.status_outputs(adapter, names),
            "receipt_contract": "separate Redis Pub/Sub channels carry the helper Option<{sequence,finding:true}> and direct finding Bool; the staged helper sorts before the named finding, and the independent receiver pairs messages in observed Pub/Sub order while timestamping the direct Bool",
        }
        common.json_write(stage_dir / "latency-staging.json", latency_stage)
        case.update({"spec": spec, "stage_dir": stage_dir, "output_names": names,
                     "spec_sha256": latency_stage["staged_spec_sha256"],
                     "status_outputs": latency_stage["status_outputs"]})
        stage_info[case["name"]] = latency_stage
    return stage_info


# P2's witness order: every variant's manifest is scheduled in this order so
# that one seed gives every variant the same trial sequence.
CANONICAL_CASES = ("uncertainty", "model", "acceptance", "effect", "deadline", "recovery")


def make_schedule(cases: list[dict[str, Any]], rates: tuple[int, ...], seed: int,
                  replicates: int = common.MEASUREMENTS_PER_CELL) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    if all(case["name"] in CANONICAL_CASES for case in cases):
        cases = sorted(cases, key=lambda case: CANONICAL_CASES.index(case["name"]))
    cells = [(case, rate) for case in cases for rate in rates]
    rng.shuffle(cells)
    schedule: list[dict[str, Any]] = []
    for case, rate in cells:
        for role, replicate in [("warmup", None), ("control", 0),
                                *(("measurement", i) for i in range(1, replicates + 1))]:
            schedule.append({"case": case["name"], "finding": case["finding"], "rate_hz": rate,
                             "role": role, "replicate": replicate,
                             "target_seq": case["fault"]["target_seq"]})
    for index, row in enumerate(schedule, 1):
        row["trial_index"] = index
    return schedule


def output_config(namespace: str, host: str, port: int, names: list[str]) -> dict[str, Any]:
    return {"destinations": {"results": {"kind": "redis", "host": host, "port": port,
                                         "routes": {name: f"{namespace}:out:{name}" for name in names}}}}


def check_coverage(state: dict[str, Any], outputs: list[str], sent: int) -> tuple[bool, dict[str, Any]]:
    received = dict(state.get("output_counts", {}))
    coverage = {name: {"expected": sent, "received": received.get(name, 0),
                       "complete": received.get(name, 0) == sent} for name in outputs}
    complete = sent > 0 and state.get("last_sequence", 0) == sent and all(
        entry["complete"] for entry in coverage.values())
    complete = complete and state.get("unmatched_helper_sequences", 0) == 0
    complete = complete and state.get("unmatched_direct_true", 0) == 0
    complete = complete and state.get("helper_count", 0) == state.get("finding_true_count", 0)
    return complete, coverage


def fmt(value: Any) -> str:
    return "NA" if value is None else f"{value:.3f}"


def summarize_rows(rows: list[dict[str, Any]], rates: tuple[int, ...], cases: list[dict[str, Any]],
                   rpc: float | None, replicates: int = common.MEASUREMENTS_PER_CELL) -> tuple[dict[str, Any], str]:
    measurements = [row for row in rows if row.get("role") == "measurement"]

    def group(items: list[dict[str, Any]], expected: int) -> dict[str, Any]:
        valid = [float(row["latency_ms"]) for row in items
                 if row.get("measurement_status") == "valid" and row.get("latency_ms") is not None]
        return {"valid": len(valid), "expected": expected,
                "incomplete_traces": sum(1 for row in items if not row.get("trace_complete", False)),
                "median_ms": statistics.median(valid) if valid else None,
                "p95_nearest_rank_ms": common.percentile_nearest_rank(valid, 0.95),
                "max_ms": max(valid) if valid else None}

    by_rate = {str(rate): {**group([r for r in measurements if r.get("rate_hz") == rate],
                                   len(cases) * replicates),
                           "cycles_per_sec": common.per_cycle(rate, rpc)} for rate in rates}
    by_witness = {case["name"]: group([r for r in measurements if r.get("case") == case["name"]],
                                      len(rates) * replicates) for case in cases}
    summary = {"metric": "target admit before-call to first true named-finding Redis Pub/Sub receipt",
               "percentile_method": "nearest rank: sorted[ceil(p*n)-1]",
               "records_per_cycle": rpc, "by_rate_hz": by_rate, "by_witness": by_witness}
    lines = ["Latency summary (valid measured fault trials only; milliseconds)",
             "Rate (records/s) | cycles/s | valid/expected | median | p95 nearest-rank | max",
             "-----------------|----------|----------------|--------|------------------|----"]
    for rate, value in by_rate.items():
        lines.append(f"{rate} | {fmt(value['cycles_per_sec'])} | {value['valid']}/{value['expected']} | "
                     f"{fmt(value['median_ms'])} | {fmt(value['p95_nearest_rank_ms'])} | {fmt(value['max_ms'])}")
    lines += ["", "Witness | valid/expected | median | p95 nearest-rank | max",
              "--------|----------------|--------|------------------|----"]
    for witness, value in by_witness.items():
        lines.append(f"{witness} | {value['valid']}/{value['expected']} | {fmt(value['median_ms'])} | "
                     f"{fmt(value['p95_nearest_rank_ms'])} | {fmt(value['max_ms'])}")
    return summary, "\n".join(lines) + "\n"


def write_completion(args: argparse.Namespace, rows: list[dict[str, Any]], selected_trials: int,
                     full_matrix_trials: int, rates: tuple[int, ...], cases: list[dict[str, Any]],
                     rpc: float | None, fatal: str | None = None) -> dict[str, Any]:
    measured = [row for row in rows if row.get("role") == "measurement"]
    controls = [row for row in rows if row.get("role") == "control"]
    warmups = [row for row in rows if row.get("role") == "warmup"]
    replicates = getattr(args, "replicates", common.MEASUREMENTS_PER_CELL)
    completion = {
        "schema_version": 1, "variant": args.variant,
        "full_matrix_trials": full_matrix_trials, "selected_schedule_trials": selected_trials,
        "executed_trials": len(rows), "remaining_selected_trials": max(0, selected_trials - len(rows)),
        "schedule_complete": len(rows) >= selected_trials,
        "full_matrix_complete": (set(rates) == set(common.LATENCY_RATES) and len(cases) == 6
                                 and replicates == common.PAPER_REPLICATES
                                 and len(rows) == selected_trials == full_matrix_trials),
        "expected_measurements_selected": len(cases) * len(rates) * replicates,
        "measurements_executed": len(measured),
        "valid_measurements": sum(1 for r in measured if r.get("measurement_status") == "valid"),
        "controls_executed": len(controls),
        "controls_quiet": sum(1 for r in controls if r.get("control_status") == "quiet"),
        "warmups_executed": len(warmups),
        "warmups_quiet": sum(1 for r in warmups if r.get("warmup_status") == "quiet"),
        "trace_incomplete": sum(1 for r in rows if not r.get("trace_complete", False)),
        "trial_errors": sum(1 for r in rows if r.get("status") == "error"),
        "finding_timeouts": sum(1 for r in rows if r.get("finding_status") == "timeout"),
        "no_finding_trials": sum(1 for r in rows if r.get("finding_status") == "none"),
        "invalid_measurements": sum(1 for r in measured if r.get("measurement_status") != "valid"),
        "fatal_error": fatal,
    }
    common.json_write(args.out / "completion.json", completion)
    summary, text = summarize_rows(rows, rates, cases, rpc, replicates)
    common.json_write(args.out / "summary.json", summary)
    (args.out / "summary.txt").write_text(text)
    with (args.out / "latency-summary.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["variant", "records_per_sec", "cycles_per_sec", "n", "expected",
                         "median_ms", "p95_ms", "max_ms", "incomplete_traces"])
        for rate, value in summary["by_rate_hz"].items():
            writer.writerow([args.variant, rate, value["cycles_per_sec"], value["valid"], value["expected"],
                             value["median_ms"], value["p95_nearest_rank_ms"], value["max_ms"],
                             value["incomplete_traces"]])
    with (args.out / "latency-by-witness.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["variant", "witness", "n", "expected", "median_ms", "p95_ms", "max_ms"])
        for witness, value in summary["by_witness"].items():
            writer.writerow([args.variant, witness, value["valid"], value["expected"], value["median_ms"],
                             value["p95_nearest_rank_ms"], value["max_ms"]])
    return completion


def trial_label(index: int, item: dict[str, Any]) -> str:
    case = re.sub(r"[^A-Za-z0-9_.-]", "_", item["case"])
    return f"{index:03d}-{case}-{item['rate_hz']}hz-{item['role']}"


def run_one(args: argparse.Namespace, adapter: Any, item: dict[str, Any], index: int, run_id: str,
            manifest: dict[str, Any], case: dict[str, Any], host: str, port: int,
            client: Any, ctx: Any) -> dict[str, Any]:
    label = trial_label(index, item)
    trial_dir = args.out / "trials" / label
    trial_dir.mkdir(parents=True, exist_ok=False)
    common.host_snapshot(trial_dir / "host-snapshot.json")
    namespace = f"tccmp:{args.variant}:{run_id}:{index:03d}"
    target_seq = None if item["role"] == "warmup" else case["fault"]["target_seq"]
    capture = (manifest["nominal"] if item["role"] in ("warmup", "control") else case["fault"])
    capture_path = pathlib.Path(capture["file"])
    workload = workload_for(manifest, capture, item["role"])
    outputs = case["output_names"]
    status = case["status_outputs"]
    row: dict[str, Any] = {
        "trial_index": index, "trial_id": label, "variant": args.variant,
        "case": case["name"], "finding": case["finding"], "role": item["role"],
        "replicate": item["replicate"], "rate_hz": item["rate_hz"], "target_seq": target_seq,
        "fault_target_seq": case["fault"]["target_seq"],
        "target_definition": ("no decisive target for healthy nominal warmup" if target_seq is None else
                              "manifest position where the offline fault source first makes the named finding true"),
        "capture_file": str(capture_path), "capture_sha256": capture["sha256"],
        "capture_records": capture["records"], "source_epoch": capture["epoch"],
        "journal_clock": capture["journal_clock"], "staged_spec_sha256": case["spec_sha256"],
        "namespace": namespace, "status": "running", "finding_status": "not_started",
        "measurement_status": "not_applicable", "latency_ms": None,
    }
    processes: list[Any] = []
    observer_pipe = sender_pipe = observer_stop = checker_proc = None
    sender_result: dict[str, Any] | None = None
    target_before = ctx.Value("q", 0, lock=False)
    last_sent = ctx.Value("q", 0, lock=False)
    observer_state: dict[str, Any] = {"output_counts": {name: 0 for name in outputs},
                                     "helper_count": 0, "finding_true_count": 0,
                                     "journal_invalid_true": 0, "incomplete_true": 0,
                                     "last_sequence": 0, "finding_sequence_mismatches": [],
                                     "decode_errors": []}
    try:
        if any(True for _ in client.scan_iter(f"{namespace}:*", count=100)):
            raise common.DriverError(f"fresh trial namespace unexpectedly exists: {namespace}")
        input_path, output_path = trial_dir / "input.json", trial_dir / "output.json"
        common.json_write(input_path, adapter.input_config(namespace, capture["epoch"], host, port, workload))
        common.json_write(output_path, output_config(namespace, host, port, outputs))
        observer_stop = ctx.Event()
        recv_conn, send_conn = ctx.Pipe(duplex=False)
        observer_pipe = recv_conn
        observer = ctx.Process(target=workers.observer_worker,
                               args=(host, port, namespace, case["finding"], outputs, None, status,
                                     args.observer_cpu, 0.10, observer_stop, send_conn),
                               name=f"latency-observer-{index}")
        observer.start()
        processes.append(observer)
        send_conn.close()
        deadline = time.monotonic() + args.startup_timeout
        ready = False
        while time.monotonic() < deadline:
            if observer_pipe.poll(0.05):
                event = observer_pipe.recv()
                if event.get("kind") == "observer_ready":
                    observer_state.update(event.get("state", {}))
                    ready = True
                    break
                if event.get("kind") == "observer_error":
                    raise common.DriverError(event.get("state", {}).get("fatal_error", "observer failed"))
        if not ready:
            raise common.DriverError("independent Pub/Sub receiver did not become ready")

        baseline_ids = workers.process_client_ids(client)
        command = common.checker_command(args.checker_entry["path"], case["spec"], input_path,
                                         output_path, adapter.checker_flags(), args.semantics)
        common.json_write(trial_dir / "command.json", {"command": command, "cwd": str(case["spec"].parent)})
        with (trial_dir / "checker.stdout.log").open("wb") as out_log, \
                (trial_dir / "checker.stderr.log").open("wb") as err_log:
            checker_proc = subprocess.Popen(
                command, cwd=case["spec"].parent, stdin=subprocess.DEVNULL, stdout=out_log,
                stderr=err_log, start_new_session=True,
                preexec_fn=lambda: common.set_affinity(args.checker_cpu))
        row["checker_pid"] = checker_proc.pid
        row["checker_affinity"] = common.process_affinity(checker_proc.pid)
        ready_connections = int(getattr(adapter, "READY_CONNECTIONS", common.DEFAULT_READY_CONNECTIONS))
        deadline = time.monotonic() + args.startup_timeout
        checker_ready = False
        while time.monotonic() < deadline:
            observer_state = workers.drain_observer(observer_pipe, observer_state)
            if checker_proc.poll() is not None:
                break
            if len(workers.process_client_ids(client) - baseline_ids) >= ready_connections:
                checker_ready = True
                break
            time.sleep(0.05)
        row["checker_redis_connections_ready"] = checker_ready
        if not checker_ready:
            raise common.CheckerStartupError(
                f"checker did not establish {ready_connections} Redis connections (exit={checker_proc.poll()})")

        sender_recv, sender_send = ctx.Pipe(duplex=False)
        sender_pipe = sender_recv
        sender = ctx.Process(target=workers.sender_worker,
                             args=(host, port, namespace, str(capture_path), adapter.__file__,
                                   item["rate_hz"], args.sender_cpu, target_seq, 0, None,
                                   target_before, last_sent, None, None, None, 0.0, sender_send),
                             name=f"latency-sender-{index}")
        sender.start()
        processes.append(sender)
        sender_send.close()
        sender_timeout = max(30.0, capture["records"] / item["rate_hz"] * 4 + 15.0)
        send_deadline = time.monotonic() + sender_timeout
        row["max_source_backlog_records"] = 0
        while sender.is_alive() and time.monotonic() < send_deadline:
            observer_state = workers.drain_observer(observer_pipe, observer_state)
            row["max_source_backlog_records"] = max(
                row["max_source_backlog_records"],
                max(0, int(last_sent.value) - int(observer_state.get("last_sequence", 0))))
            sender.join(0.02)
        if sender.is_alive():
            sender.terminate()
            sender.join(2)
            row["sender_timeout"] = True
        if sender_pipe.poll(1.0):
            sender_result = sender_pipe.recv().get("result")
        if sender_result is None:
            sender_result = {"ok": False, "error": "sender exited without a result"}
        row["sender"] = sender_result
        if sender_result.get("error"):
            row["sender_error"] = sender_result["error"]

        target_ns = int(target_before.value)
        row["target_xadd_before_ns"] = target_ns or None
        row["sender_records_sent"] = int(sender_result.get("records_sent", 0))
        drain_deadline = time.monotonic() + args.drain_timeout
        if target_ns:
            drain_deadline = max(drain_deadline, target_ns / 1e9 + args.finding_timeout)
        trace_complete = False
        while time.monotonic() < drain_deadline:
            observer_state = workers.drain_observer(observer_pipe, observer_state)
            sent = int(sender_result.get("records_sent", 0))
            trace_complete, _ = check_coverage(observer_state, outputs, sent)
            row["max_source_backlog_records"] = max(
                row["max_source_backlog_records"],
                max(0, int(last_sent.value) - int(observer_state.get("last_sequence", 0))))
            if trace_complete:
                time.sleep(0.05)  # let the final synchronous batch's publications arrive
                observer_state = workers.drain_observer(observer_pipe, observer_state)
                trace_complete, _ = check_coverage(observer_state, outputs, sent)
                if trace_complete:
                    if (item["role"] != "control" and observer_state.get("first_true") is None and target_ns
                            and time.perf_counter_ns() < target_ns + int(args.finding_timeout * 1e9)):
                        time.sleep(0.02)
                        continue
                    break
            if checker_proc.poll() is not None:
                break
            time.sleep(0.02)
        observer_state = workers.drain_observer(observer_pipe, observer_state)
        trace_complete, coverage = check_coverage(observer_state, outputs,
                                                  int(sender_result.get("records_sent", 0)))
        row["trace_complete"] = trace_complete
        row["output_coverage"] = coverage
        if checker_proc.poll() is not None:
            row["checker_exited_before_stop"] = checker_proc.returncode
        if checker_proc.poll() is None:
            checker_proc.send_signal(signal.SIGINT)
            try:
                checker_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                checker_proc.kill()
                checker_proc.wait()
        row["checker_exit_code"] = checker_proc.returncode
        row["checker_stderr_log"] = str((trial_dir / "checker.stderr.log").relative_to(args.out))

        observer_stop.set()
        observer.join(2)
        if observer.is_alive():
            observer.terminate()
            observer.join(2)
        observer_state = workers.drain_observer(observer_pipe, observer_state)
        row["observer"] = observer_state
        first_true = observer_state.get("first_true")
        row["first_true_finding"] = first_true
        row["journal_invalid_true_rows"] = observer_state.get("journal_invalid_true", 0)
        row["incomplete_true_rows"] = observer_state.get("incomplete_true", 0)
        row["observer_decode_errors"] = observer_state.get("decode_errors", [])

        if sender_result.get("error") or not sender_result.get("ok"):
            row.update(status="error", finding_status="not_reached", measurement_status="invalid_sender")
        elif item["role"] in ("control", "warmup"):
            clean = (first_true is None and row["journal_invalid_true_rows"] == 0
                     and row["incomplete_true_rows"] == 0 and not row["observer_decode_errors"])
            row["control_status" if item["role"] == "control" else "warmup_status"] = (
                "quiet" if clean else "unexpected_finding_or_status")
            row["finding_status"] = "quiet" if first_true is None else "unexpected"
            row["status"] = "complete" if trace_complete and clean else "incomplete"
        elif first_true is None:
            timed_out = bool(target_ns and time.perf_counter_ns() >= target_ns + int(args.finding_timeout * 1e9))
            row.update(finding_status="timeout" if timed_out else "none",
                       finding_timeout_seconds=args.finding_timeout, measurement_status="no_finding",
                       status="complete" if trace_complete else "incomplete")
        else:
            row["finding_status"] = "found"
            row["first_true_sequence"] = first_true.get("sequence")
            row["first_true_received_ns"] = first_true.get("received_monotonic_ns")
            row["latency_ns"] = (first_true["received_monotonic_ns"] - target_ns
                                 if target_ns and first_true.get("received_monotonic_ns") else None)
            row["latency_ms"] = row["latency_ns"] / 1e6 if row["latency_ns"] is not None else None
            reasons = []
            if not trace_complete:
                reasons.append("observer trace was incomplete")
            if first_true.get("sequence") is None:
                reasons.append("finding receipt was not paired with an explicit journal sequence")
            elif first_true.get("sequence") != case["fault"]["target_seq"]:
                reasons.append(f"first true finding sequence {first_true.get('sequence')} "
                               f"did not match target {case['fault']['target_seq']}")
            if target_ns and first_true.get("received_monotonic_ns", 0) < target_ns:
                reasons.append("finding receipt preceded decisive admit")
            if target_ns and first_true.get("received_monotonic_ns", 0) > target_ns + int(args.finding_timeout * 1e9):
                reasons.append("finding receipt exceeded the configured timeout")
            if row["journal_invalid_true_rows"]:
                reasons.append("journal_invalid was true in received output rows")
            if row["incomplete_true_rows"]:
                reasons.append("a startup/incomplete status output was true in received output rows")
            if row["observer_decode_errors"]:
                reasons.append("observer received malformed output payloads")
            if observer_state.get("finding_sequence_mismatches"):
                reasons.append("a true finding Bool had no preceding sequence helper")
            row["measurement_status"] = "invalid" if reasons else (
                "valid" if item["role"] == "measurement" else "warmup_found")
            row["measurement_invalid_reasons"] = reasons
            row["status"] = "complete" if trace_complete else "incomplete"
        row["actual_achieved_rate_hz"] = sender_result.get("actual_achieved_rate_hz")
        row["send_lag_ns"] = {"target": sender_result.get("target_send_lag_ns"),
                              "mean": sender_result.get("mean_send_lag_ns"),
                              "p95_nearest_rank": sender_result.get("p95_send_lag_ns"),
                              "max": sender_result.get("max_send_lag_ns")}
        return row
    except BaseException as error:
        row.update(status="error", error=f"{type(error).__name__}: {error}", finding_status="error",
                   measurement_status="invalid_error", observer=observer_state, sender=sender_result)
        if isinstance(error, common.CheckerStartupError):
            row["abort_campaign"] = True
        return row
    finally:
        if sender_pipe is not None:
            sender_pipe.close()
        if observer_stop is not None:
            observer_stop.set()
        if checker_proc is not None and checker_proc.poll() is None:
            checker_proc.send_signal(signal.SIGINT)
            try:
                checker_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                checker_proc.kill()
                checker_proc.wait()
        for process in processes:
            if process.is_alive():
                process.terminate()
                process.join(2)
        if observer_pipe is not None:
            observer_pipe.close()
        try:
            deleted = client.delete(*[key for key in client.scan_iter(f"{namespace}:*")] or [f"{namespace}:journal"])
            row["cleanup"] = {"namespace_keys_deleted": int(deleted)}
        except BaseException as error:
            row["cleanup"] = {"error": str(error)}


def run(args: argparse.Namespace, adapter: Any) -> int:
    rows: list[dict[str, Any]] = []
    fatal: str | None = None
    schedule: list[dict[str, Any]] = []
    selected_cases: list[dict[str, Any]] = []
    rates = args.rates
    full_matrix_trials = 6 * len(common.LATENCY_RATES) * (common.WARMUPS_PER_CELL + common.CONTROLS_PER_CELL
                                                  + common.PAPER_REPLICATES)
    rpc = None
    try:
        if redis is None:
            raise common.DriverError("redis-py is unavailable; activate the experiment Python environment")
        manifest = load_manifest(args.manifest)
        rpc, rpc_source = common.records_per_cycle("latency", args.records_per_cycle,
                                                   manifest["records_per_cycle"], None, adapter)
        selected_cases = manifest["cases"]
        if args.cases:
            unknown = set(args.cases) - {case["name"] for case in selected_cases}
            if unknown:
                raise common.DriverError(f"unknown --case names: {sorted(unknown)}")
            selected_cases = [case for case in selected_cases if case["name"] in set(args.cases)]
        stage_info = stage_cases(args, adapter, manifest)  # before the gate: outside all trials
        schedule = make_schedule(selected_cases, rates, args.seed,
                                 getattr(args, "replicates", common.MEASUREMENTS_PER_CELL))
        execution = schedule[:args.max_trials] if args.max_trials else schedule
        host, port = common.redis_address(args.redis)
        protocol = {
            "schema_version": 1, "experiment": "journal-version-comparison-20261010",
            "mode": "latency", "variant": args.variant, "adapter": args.adapter,
            "protocol_default": {"rates_hz": list(common.LATENCY_RATES), "domain_witnesses": 6,
                                 "measured_repetitions_per_cell": common.PAPER_REPLICATES,
                                 "warmups_per_cell": common.WARMUPS_PER_CELL,
                                 "controls_per_cell": common.CONTROLS_PER_CELL,
                                 "full_matrix_trials": full_matrix_trials, "seed": common.SEED},
            "selected_run": {"rates_hz": list(rates), "cases": [c["name"] for c in selected_cases],
                             "scheduled_trials": len(schedule), "execution_limit": args.max_trials,
                             "seed": args.seed},
            "records_per_cycle": {"value": rpc, "source": rpc_source},
            "checker": args.checker_entry,
            "checker_command_flags": adapter.checker_flags(), "semantics_override": args.semantics,
            "metric": {
                "start": "time.perf_counter_ns immediately before the sender's adapter.admit of manifest target_seq",
                "end": "time.perf_counter_ns in the independent Pub/Sub receiver immediately after receipt of the selected finding Bool true",
                "finding_sequence": "the staged receipt helper carries the true Bool's exact journal sequence; it must equal manifest target_seq",
                "timing_source": "same-host monotonic clock; checker stdout is not used for timing",
                "percentile": "nearest rank ceil(p*n)"},
            "sender": {"paced": True, "one_record_per_admit": True, "admit": f"adapters/{args.adapter}.admit",
                       "post_target": "continue at requested pace through the full capture without checker gates"},
            "receiver": {"separate_process": True, "redis_pubsub": True, "subscribes_to_all_outputs": True},
            "isolation": {"fresh_namespace_per_trial": True, "fresh_checker_process_per_trial": True,
                          "fresh_sender_process_per_trial": True, "fresh_receiver_process_per_trial": True,
                          "redis_cleanup": "delete only this trial's namespace keys; no database flush"},
            "environment": {"hostname": socket.gethostname(), "platform": platform.platform(),
                            "python_executable": sys.executable, "python_version": sys.version,
                            "redis_py_version": getattr(redis, "__version__", None)},
            "quiet_cpu_gate": {"cpus": list(args.quiet_cpus), "max_busy_fraction": args.quiet_max_busy,
                               "interval_seconds": args.quiet_interval, "timeout_seconds": args.quiet_timeout,
                               "mode": "per trial: two consecutive quiet windows; failure aborts the campaign"},
            "role_affinities": {"redis_host_pid": args.redis_pid, "redis_cpu_expected": args.redis_cpu,
                                "checker": args.checker_cpu, "sender": args.sender_cpu,
                                "observer": args.observer_cpu, "sampler_reserved": args.sampler_cpu},
            "source": {"manifest": str(manifest["path"]), "manifest_sha256": manifest["manifest_sha256"],
                       "descriptor": str(manifest["descriptor"]) if manifest["descriptor"] else None,
                       "descriptor_sha256": manifest["descriptor_sha256"],
                       "epoch": manifest["epoch"], "journal_clock": manifest["clock"],
                       "nominal_sha256": manifest["nominal"]["sha256"],
                       "case_sha256": {c["name"]: c["fault"]["sha256"] for c in manifest["cases"]}},
            "staged_specs": stage_info,
            "artifacts": common.driver_hashes(adapter),
        }
        common.json_write(args.out / "protocol.json", protocol)
        common.json_write(args.out / "schedule.json", {
            "schema_version": 1, "seed": args.seed, "planned_trials": schedule,
            "execution_trial_indices": [r["trial_index"] for r in execution]})
        (args.out / "trials.jsonl").write_text("")
        client = redis.Redis(host=host, port=port, db=0, decode_responses=True,
                             socket_connect_timeout=5, socket_timeout=30)
        client.ping()
        if args.pin_redis and args.redis_pid and hasattr(os, "sched_setaffinity"):
            if args.redis_cpu in os.sched_getaffinity(0):
                os.sched_setaffinity(args.redis_pid, {args.redis_cpu})
            elif args.quiet_max_busy < 1:
                raise common.DriverError(f"Redis CPU {args.redis_cpu} unavailable in this CPU set")
            else:
                print(f"Relaxed protocol: Redis CPU {args.redis_cpu} unavailable", file=sys.stderr)
        protocol["observed_affinities"] = {
            "runner": common.process_affinity(os.getpid()),
            "redis": {"host_pid": args.redis_pid, "guest_pid": client.info("server").get("process_id"),
                      "host_cpus": common.process_affinity(args.redis_pid),
                      "redis_version": client.info("server").get("redis_version")}}
        common.json_write(args.out / "protocol.json", protocol)
        ctx = multiprocessing.get_context("spawn")
        run_id = uuid.uuid4().hex[:8]
        for current, item in enumerate(execution, 1):
            case = next(c for c in selected_cases if c["name"] == item["case"])
            gate = common.wait_for_quiet(args.quiet_cpus, args.quiet_timeout, args.quiet_interval,
                                         args.quiet_max_busy)
            if not gate["passed"]:
                fatal = f"trial {current} aborted before launch: quiet CPU gate failed: {gate.get('reason')}"
                row = {"trial_index": current, "trial_id": trial_label(current, item), "variant": args.variant,
                       "case": case["name"], "finding": case["finding"], "role": item["role"],
                       "replicate": item["replicate"], "rate_hz": item["rate_hz"], "status": "error",
                       "trial_error": fatal, "finding_status": "not_started",
                       "measurement_status": "invalid_quiet_gate", "latency_ms": None,
                       "trial_quiet_gate": gate}
                rows.append(row)
                common.write_row(args.out / "trials.jsonl", row)
                break
            row = run_one(args, adapter, item, current, run_id, manifest, case, host, port, client, ctx)
            row["trial_quiet_gate"] = gate
            if row.get("abort_campaign"):
                fatal = f"trial {current} aborted after checker startup failure: {row.get('error')}"
            rows.append(row)
            common.write_row(args.out / "trials.jsonl", row)
            write_completion(args, rows, len(execution), full_matrix_trials, rates, selected_cases, rpc, fatal)
            print(f"[{current}/{len(execution)}] {row['trial_id']}: {row.get('status')} "
                  f"{row.get('measurement_status')} latency_ms={row.get('latency_ms')}", flush=True)
            if fatal:
                break
        client.close()
    except KeyboardInterrupt:
        fatal = "interrupted by user"
    except BaseException as error:
        fatal = f"{type(error).__name__}: {error}"
        if not (args.out / "protocol.json").exists():
            common.json_write(args.out / "protocol.json", {"schema_version": 1, "setup_error": fatal})
    selected = len(schedule[:args.max_trials] if args.max_trials else schedule)
    completion = write_completion(args, rows, selected, full_matrix_trials, rates, selected_cases, rpc, fatal)
    print(f"Latency artifacts: {args.out}")
    print(f"Completed {completion['executed_trials']} of {completion['selected_schedule_trials']} selected "
          f"trials; valid measurements {completion['valid_measurements']}; controls quiet "
          f"{completion['controls_quiet']}/{completion['controls_executed']}.")
    if fatal:
        print(f"Run stopped: {fatal}", file=sys.stderr)
        return 2
    if completion["trial_errors"] or completion["invalid_measurements"] or completion["trace_incomplete"] \
            or completion["controls_quiet"] != completion["controls_executed"]:
        return 1
    return 0
