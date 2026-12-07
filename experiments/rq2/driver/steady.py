"""P3.2 steady delivery: pace a variant's recorded long healthy capture into Redis.

Replaces the pilot's live-producer memory run (``run_memory.py``) so that every
version is driven identically. Per rate, in a fresh Redis 7 container pinned to
the Redis CPU: start the independent receiver and the checker; pace a warm-up
prefix (max(256, rate x warm-up seconds) records) at the target rate; wait for
the checker to publish through it; then pace the next rate x 60 s records from
a fresh schedule that never reads checker progress; then drain. Records the
checker's, Redis's and the sender's absolute peak RSS (startup included),
the published-cursor backlog and per-record send-to-receipt lag, and whether
the checker keeps up.
"""
from __future__ import annotations

import argparse
import csv
import math
import multiprocessing
import os
import pathlib
import socket
import platform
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

STEADY_WATCH = ("journal_invalid", "incomplete", "startup_incomplete", "ever_violation",
                "ever_warning", "response_late", "responsibility_late")


def resolve_capture(args: argparse.Namespace, adapter: Any) -> tuple[pathlib.Path, dict[str, Any]]:
    """--capture, else the manifest's ``steady``/``long_capture``, else the adapter default."""
    meta: dict[str, Any] = {}
    if args.capture is not None:
        return args.capture.resolve(), {"source": "command line"}
    manifest_path = args.manifest
    if manifest_path is not None and manifest_path.is_file():
        import json
        manifest = json.loads(manifest_path.read_text())
        for key in ("steady", "long_capture"):
            entry = manifest.get(key)
            if isinstance(entry, dict) and entry.get("file"):
                path = pathlib.Path(entry["file"])
                path = path if path.is_absolute() else manifest_path.parent / path
                meta = {"source": f"manifest {key}", "manifest": str(manifest_path), **entry}
                return path.resolve(), meta
    default = getattr(adapter, "DEFAULT_STEADY_CAPTURE", None)
    if default:
        return pathlib.Path(default).resolve(), {"source": f"adapters/{args.adapter}.DEFAULT_STEADY_CAPTURE"}
    raise common.DriverError("no steady capture: pass --capture or add `steady.file` to the manifest")


def descriptor_for(capture: pathlib.Path, meta: dict[str, Any]) -> str | None:
    if meta.get("descriptor"):
        return str(pathlib.Path(meta["descriptor"]).resolve())
    stem = capture.name[:-len(".jsonl")] if capture.name.endswith(".jsonl") else capture.stem
    sidecar = capture.with_name(f"{stem}.contract.json")
    return str(sidecar) if sidecar.is_file() else None


def warmup_records(rate: int, args: argparse.Namespace) -> int:
    return max(args.warmup_min_records, math.ceil(rate * args.warmup_seconds))


SAMPLE_FIELDS = ["t_ns", "phase", "sent_through", "published_through", "backlog_records",
                 "backlog_seconds", "checker_vm_rss_kib", "checker_vm_hwm_kib",
                 "redis_vm_rss_kib", "redis_vm_hwm_kib", "sender_vm_rss_kib", "sender_vm_hwm_kib"]


def rate_trial(args: argparse.Namespace, adapter: Any, rate: int, capture: pathlib.Path,
               info: dict[str, Any], workload: dict[str, Any], spec: pathlib.Path,
               outputs: list[str], status: list[str], watch: list[str] | None,
               run_id: str, ctx: Any) -> dict[str, Any]:
    run_dir = args.out / f"rate-{rate}"
    run_dir.mkdir()
    warm = warmup_records(rate, args)
    wanted_steady = int(round(rate * args.duration_seconds))
    available = info["records"] - warm
    result: dict[str, Any] = {"variant": args.variant, "target_records_per_sec": rate,
                              "warmup_records": warm, "requested_steady_records": wanted_steady,
                              "capture_records": info["records"], "status": "running", "failures": []}
    if available < wanted_steady:
        result["capture_sufficient"] = False
        if not args.allow_short_capture or available < rate:
            result.update(status="skipped", classification="capture_too_short",
                          failures=[f"capture has {info['records']} records; this rate needs "
                                    f"{warm + wanted_steady}"])
            common.json_write(run_dir / "rate-result.json", result)
            return result
        steady_records = available
    else:
        result["capture_sufficient"] = True
        steady_records = wanted_steady
    result["steady_records"] = steady_records
    total = warm + steady_records
    namespace = f"tccmp:{args.variant}:{run_id}:steady-{rate}"
    container = f"tccmp-{args.variant}-{run_id}-{rate}"
    host, port = args.redis_host, args.redis_port
    redis_pid = checker_pid = None
    redis_started = False
    checker_wait = None
    observer_proc = sender_proc = observer_pipe = sender_pipe = None
    observer_stop = ctx.Event()
    warmup_done, go = ctx.Event(), ctx.Event()
    target_before = ctx.Value("q", 0, lock=False)
    last_sent = ctx.Value("q", 0, lock=False)
    send_times = ctx.RawArray("q", total + 1)
    observer_state: dict[str, Any] = {}
    sender_result: dict[str, Any] | None = None
    peaks: dict[str, int] = {}
    phase = "setup"
    phase_marks: dict[str, int] = {}
    samples_file = (run_dir / "samples.csv").open("w", newline="")
    writer = csv.DictWriter(samples_file, fieldnames=SAMPLE_FIELDS)
    writer.writeheader()
    steady_backlogs: list[int] = []
    client = None
    original_affinity = os.sched_getaffinity(0)

    def sample() -> None:
        nonlocal observer_state
        if observer_pipe is not None:
            observer_state = workers.drain_observer(observer_pipe, observer_state)
        sent = int(last_sent.value)
        published = int(observer_state.get("last_sequence", 0))
        backlog = max(0, sent - published)
        row: dict[str, Any] = {"t_ns": time.perf_counter_ns(), "phase": phase, "sent_through": sent,
                               "published_through": published, "backlog_records": backlog,
                               "backlog_seconds": f"{backlog / rate:.6f}"}
        for name, pid in (("checker", checker_pid), ("redis", redis_pid),
                          ("sender", sender_proc.pid if sender_proc is not None else None)):
            rss = common.proc_rss(pid)
            row[f"{name}_vm_rss_kib"] = rss["vm_rss_kib"]
            row[f"{name}_vm_hwm_kib"] = rss["vm_hwm_kib"]
            if rss["vm_hwm_kib"] is not None:
                peaks[name] = max(peaks.get(name, 0), rss["vm_hwm_kib"])
        if phase == "steady":
            steady_backlogs.append(backlog)
        writer.writerow(row)

    def wait_phase(seconds: float, until) -> bool:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            sample()
            if until():
                return True
            time.sleep(args.sample_period)
        return False

    try:
        gate = common.wait_for_quiet(args.quiet_cpus, args.quiet_timeout, args.quiet_interval,
                                     args.quiet_max_busy)
        common.json_write(run_dir / "quiet-gate.json", gate)
        common.host_snapshot(run_dir / "host-snapshot.json")
        result["quiet_gate_passed"] = gate["passed"]
        if not gate["passed"]:
            raise common.DriverError(f"quiet CPU gate failed: {gate.get('reason')}")
        common.set_affinity(args.sampler_cpu)  # the parent is the sampler during the trial
        phase = "redis_startup"
        redis_started = True
        redis_pid, redis_info = common.start_redis(container=container, host=host, port=port,
                                                   image=args.redis_image, cpu=args.redis_cpu,
                                                   directory=run_dir)
        result["redis"] = redis_info
        client = redis.Redis(host=host, port=port, decode_responses=True, socket_timeout=30)
        sample()
        input_path, output_path = run_dir / "input.json", run_dir / "output.json"
        common.json_write(input_path, adapter.input_config(namespace, info["epoch"], host, port, workload))
        common.json_write(output_path, {"destinations": {"results": {
            "kind": "redis", "host": host, "port": port,
            "routes": {name: f"{namespace}:out:{name}" for name in outputs}}}})
        recv_conn, send_conn = ctx.Pipe(duplex=False)
        observer_pipe = recv_conn
        first_steady = warm + 1
        observer_proc = ctx.Process(target=workers.observer_worker,
                                    args=(host, port, namespace, None, outputs, watch, status,
                                          args.observer_cpu, args.sample_period, observer_stop, send_conn,
                                          send_times, (first_steady, total)),
                                    name=f"steady-observer-{rate}")
        observer_proc.start()
        send_conn.close()
        if not observer_pipe.poll(args.startup_timeout):
            raise common.DriverError("independent Pub/Sub receiver did not become ready")
        observer_state = workers.drain_observer(observer_pipe, observer_state)
        if observer_state.get("fatal_error") or not observer_state.get("subscribed"):
            raise common.DriverError(f"receiver failed: {observer_state.get('fatal_error')}")

        phase = "checker_startup"
        baseline = workers.process_client_ids(client)
        command = common.checker_command(args.checker_entry["path"], spec, input_path, output_path,
                                         adapter.checker_flags(), args.semantics)
        common.json_write(run_dir / "command.json", {"command": command, "cwd": str(spec.parent)})
        checker_pid = common.exec_child(command, cwd=spec.parent, stdout=run_dir / "checker.stdout.log",
                                        stderr=run_dir / "checker.stderr.log", cpu=args.checker_cpu)
        ready_connections = int(getattr(adapter, "READY_CONNECTIONS", common.DEFAULT_READY_CONNECTIONS))

        def checker_ready() -> bool:
            nonlocal checker_wait
            checker_wait = checker_wait or common.wait4_nohang(checker_pid)
            if checker_wait is not None:
                raise common.CheckerStartupError(f"checker exited during startup: {checker_wait}")
            return len(workers.process_client_ids(client) - baseline) >= ready_connections
        if not wait_phase(args.startup_timeout, checker_ready):
            raise common.CheckerStartupError(f"checker did not open {ready_connections} Redis connections")
        phase_marks["checker_ready_ns"] = time.perf_counter_ns()
        result["checker_affinity"] = common.process_affinity(checker_pid)

        phase = "warmup"
        sender_recv, sender_send = ctx.Pipe(duplex=False)
        sender_pipe = sender_recv
        sender_proc = ctx.Process(target=workers.sender_worker,
                                  args=(host, port, namespace, str(capture), adapter.__file__, rate,
                                        args.sender_cpu, None, warm, steady_records, target_before,
                                        last_sent, send_times, warmup_done, go,
                                        args.warmup_drain_timeout + 30.0, sender_send),
                                  name=f"steady-sender-{rate}")
        sender_proc.start()
        sender_send.close()

        def alive_or_fail() -> None:
            nonlocal checker_wait
            checker_wait = checker_wait or common.wait4_nohang(checker_pid)
            if checker_wait is not None:
                raise common.DriverError(f"checker exited early: {checker_wait}")
        if not wait_phase(warm / rate * 4 + 30.0,
                          lambda: (alive_or_fail(), warmup_done.is_set() or not sender_proc.is_alive())[1]):
            raise common.DriverError("sender did not finish the warm-up prefix")
        phase = "warmup_drain"
        if not wait_phase(args.warmup_drain_timeout,
                          lambda: (alive_or_fail(), observer_state.get("last_sequence", 0) >= warm)[1]):
            raise common.DriverError(f"checker did not publish through the warm-up prefix ({warm}) "
                                     f"within {args.warmup_drain_timeout} s")
        phase_marks["warmup_drained_ns"] = time.perf_counter_ns()
        phase = "steady"
        go.set()
        steady_deadline = time.monotonic() + steady_records / rate * 1.5 + 30.0
        while sender_proc.is_alive() and time.monotonic() < steady_deadline:
            sample()
            checker_wait = checker_wait or common.wait4_nohang(checker_pid)
            time.sleep(args.sample_period)
        phase_marks["sender_finished_ns"] = time.perf_counter_ns()
        if sender_proc.is_alive():
            sender_proc.terminate()
            result["failures"].append("sender_timeout")
        sender_proc.join(5)
        if sender_pipe.poll(2.0):
            sender_result = sender_pipe.recv().get("result")
        sender_result = sender_result or {"ok": False, "error": "sender exited without a result"}
        sent = int(sender_result.get("records_sent", 0))
        phase = "drain"
        sample()
        backlog_at_end = steady_backlogs[-1] if steady_backlogs else None
        drained = wait_phase(args.drain_timeout,
                             lambda: checker_wait is not None or observer_state.get("last_sequence", 0) >= sent)
        phase_marks["drain_finished_ns"] = time.perf_counter_ns()
        drain_seconds = (phase_marks["drain_finished_ns"] - phase_marks["sender_finished_ns"]) / 1e9
        time.sleep(0.2)  # the final tick's remaining publications
        phase = "checker_shutdown"
        sample()
        if checker_wait is None:
            checker_wait = common.stop_child(checker_pid)
        else:
            result["checker_exited_before_stop"] = True
        checker_pid = None
        observer_stop.set()
        observer_proc.join(10)
        observer_state = workers.drain_observer(observer_pipe, observer_state)
        phase = "finished"

        steady = sender_result.get("steady", {})
        achieved = steady.get("achieved_rate_hz")
        lo, hi = args.minimum_rate_fraction * rate, args.maximum_rate_fraction * rate
        rate_ok = achieved is not None and lo <= achieved <= hi
        published = int(observer_state.get("last_sequence", 0))
        max_backlog = max(steady_backlogs) if steady_backlogs else None
        true_findings = {k: v for k, v in observer_state.get("true_counts", {}).items()
                         if v and k not in status}
        failures = result["failures"]
        if sender_result.get("error"):
            failures.append(f"sender_error: {sender_result['error']}")
        if not rate_ok:
            failures.append("achieved_rate_outside_target_band")
        if published < sent:
            failures.append("checker_did_not_publish_final_record")
        if observer_state.get("cursor_gap"):
            failures.append("published_cursor_gap")
        if any(observer_state.get("status_true", {}).values()):
            failures.append("status_output_true")
        if true_findings:
            failures.append("finding_true_on_healthy_capture")
        if observer_state.get("decode_errors") or observer_state.get("fatal_error"):
            failures.append("receiver_error")
        if result.get("checker_exited_before_stop"):
            failures.append("checker_exited_early")
        lag_ok = max_backlog is not None and max_backlog / rate <= args.max_lag_seconds
        if not lag_ok:
            failures.append("steady_backlog_exceeds_max_lag")
        if not result["capture_sufficient"]:
            failures.append("capture_too_short_for_full_window")
        keeps_up = not [f for f in failures if f != "capture_too_short_for_full_window"]
        stderr_text = (run_dir / "checker.stderr.log").read_text(errors="replace").strip()
        result.update({
            "status": "complete",
            "classification": "keeps_up" if keeps_up else "falls_behind_or_failed",
            "keeps_up": keeps_up, "rate_band_valid": rate_ok,
            "target_band_records_per_sec": [lo, hi],
            "records_per_cycle": args.rpc, "target_cycles_per_sec": common.per_cycle(rate, args.rpc),
            "steady_window": {
                "requested_seconds": args.duration_seconds, "records": steady.get("records"),
                "first_seq": steady.get("first_seq"), "last_seq": steady.get("last_seq"),
                "seconds": (steady.get("elapsed_ns") or 0) / 1e9 or None,
                "achieved_records_per_sec": achieved,
                "achieved_cycles_per_sec": common.per_cycle(achieved, args.rpc),
                "max_backlog_records": max_backlog,
                "max_backlog_seconds": max_backlog / rate if max_backlog is not None else None,
                "backlog_at_window_end_records": backlog_at_end,
                "samples": len(steady_backlogs), "sample_period_seconds": args.sample_period,
                "send_lag_ns": {k: steady.get(k) for k in ("mean_send_lag_ns", "p95_send_lag_ns",
                                                           "max_send_lag_ns")},
                "record_lag_ms": observer_state.get("record_lag_ms"),
            },
            "delivery": {"sent_through": sent, "published_through": published,
                         "drained": drained and published >= sent, "drain_seconds": drain_seconds,
                         "cursor_gap": observer_state.get("cursor_gap")},
            "rss_peak_kib": {
                "checker_kernel_vm_hwm_sampled": peaks.get("checker"),
                "checker_wait4_ru_maxrss": (checker_wait or {}).get("ru_maxrss_kib"),
                "redis_kernel_vm_hwm_sampled": peaks.get("redis"),
                "sender_kernel_vm_hwm_sampled": peaks.get("sender"),
                "sender_self_ru_maxrss": sender_result.get("ru_maxrss_kib"),
            },
            "checker_wait4": checker_wait, "checker_stderr": stderr_text[-2000:],
            "sender": sender_result, "receiver": {k: v for k, v in observer_state.items()
                                                  if k not in ("first_true",)},
            "true_findings": true_findings, "phase_marks_ns": phase_marks,
        })
        result["failures"] = sorted(set(failures))
        return result
    except BaseException as error:
        result.update(status="error", classification="harness_failure", keeps_up=False,
                      detail=f"{type(error).__name__}: {error}")
        result["failures"].append(result["detail"])
        result["rss_peak_kib_sampled"] = peaks
        result["checker_wait4"] = checker_wait
        result["sender"] = sender_result
        result["receiver"] = observer_state
        return result
    finally:
        os.sched_setaffinity(0, original_affinity)
        go.set()
        observer_stop.set()
        if checker_pid is not None:
            checker_wait = common.stop_child(checker_pid)
            result.setdefault("checker_wait4", checker_wait)
        for process in (sender_proc, observer_proc):
            if process is not None and process.is_alive():
                process.terminate()
                process.join(2)
        for pipe in (sender_pipe, observer_pipe):
            if pipe is not None:
                pipe.close()
        if client is not None:
            client.close()
        samples_file.close()
        if redis_started:
            result.setdefault("redis", {})["cleanup_error"] = common.stop_redis(container, run_dir)
        common.json_write(run_dir / "rate-result.json", result)


def mib(value: Any) -> float | None:
    return None if value is None else value / 1024


def write_summary(args: argparse.Namespace, results: list[dict[str, Any]]) -> dict[str, Any]:
    passing = [r["target_records_per_sec"] for r in results if r.get("keeps_up")]
    contiguous = None
    for r in sorted(results, key=lambda r: r["target_records_per_sec"]):
        if not r.get("keeps_up"):
            break
        contiguous = r["target_records_per_sec"]
    rows = []
    for r in results:
        peaks = r.get("rss_peak_kib", {})
        window = r.get("steady_window", {})
        delivery = r.get("delivery", {})
        lag = window.get("record_lag_ms") or {}

        def peak(*keys):
            values = [peaks.get(k) for k in keys if peaks.get(k) is not None]
            return mib(max(values)) if values else None
        rows.append({
            "variant": args.variant, "records_per_sec": r["target_records_per_sec"],
            "cycles_per_sec": common.per_cycle(r["target_records_per_sec"], args.rpc),
            "achieved_records_per_sec": window.get("achieved_records_per_sec"),
            "achieved_cycles_per_sec": window.get("achieved_cycles_per_sec"),
            "steady_delivery_valid": bool(r.get("keeps_up")),
            "peak_role": "headline" if r.get("keeps_up") else "diagnostic: checker did not keep up or run failed",
            "checker_peak_mib": peak("checker_kernel_vm_hwm_sampled", "checker_wait4_ru_maxrss"),
            "sender_peak_mib": peak("sender_kernel_vm_hwm_sampled", "sender_self_ru_maxrss"),
            "redis_peak_mib": peak("redis_kernel_vm_hwm_sampled"),
            "rate_band_valid": r.get("rate_band_valid"),
            "steady_max_backlog": window.get("max_backlog_records"),
            "steady_max_backlog_seconds": window.get("max_backlog_seconds"),
            "backlog_at_window_end": window.get("backlog_at_window_end_records"),
            "record_lag_median_ms": lag.get("median"), "record_lag_p99_ms": lag.get("p99_nearest_rank"),
            "record_lag_max_ms": lag.get("max"),
            "final_published_sequence": delivery.get("published_through"),
            "final_sent_sequence": delivery.get("sent_through"),
            "drain_seconds": delivery.get("drain_seconds"),
            "capture_sufficient": r.get("capture_sufficient"),
            "failures": ";".join(r.get("failures", [])),
            "checker_error": ((r.get("checker_stderr") or "").splitlines() or [""])[-1],
        })
    with (args.out / "steady-summary.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]) if rows else ["variant"])
        writer.writeheader()
        writer.writerows(rows)
    summary = {"variant": args.variant, "highest_passing_rate": max(passing) if passing else None,
               "highest_contiguous_passing_rate": contiguous, "records_per_cycle": args.rpc,
               "rows": rows}
    common.json_write(args.out / "summary.json", summary)
    return summary


def run(args: argparse.Namespace, adapter: Any) -> int:
    if redis is None:
        raise common.DriverError("redis-py is unavailable; activate the experiment Python environment")
    capture, meta = resolve_capture(args, adapter)
    info = common.read_capture(capture, common.manifest_clock(args.manifest))
    if meta.get("sha256") and meta["sha256"] != info["sha256"]:
        raise common.DriverError(f"capture sha256 {info['sha256']} differs from manifest {meta['sha256']}")
    args.rpc, rpc_source = common.records_per_cycle("steady", args.records_per_cycle,
                                                    meta.get("records_per_cycle"), capture, adapter)
    workload = {"kind": "steady", "capture": str(capture), "records": info["records"],
                "epoch": info["epoch"], "journal_clock": info["journal_clock"],
                "descriptor": descriptor_for(capture, meta), "after": 0}
    spec = common.stage_spec(adapter, args.out / "staging" / "steady.spec", [], workload)
    outputs = common.output_names(spec)
    if common.CURSOR_OUTPUT not in outputs:
        raise common.DriverError(f"staged spec lacks {common.CURSOR_OUTPUT}")
    status = common.status_outputs(adapter, outputs)
    watch = None if args.steady_watch == "all" else [
        name for name in (common.CURSOR_OUTPUT, *STEADY_WATCH) if name in outputs]
    needed = max(warmup_records(r, args) + int(round(r * args.duration_seconds)) for r in args.rates)
    campaign = {
        "schema_version": 1, "experiment": "journal-version-comparison-20261010", "mode": "steady",
        "variant": args.variant, "adapter": args.adapter,
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "rates_records_per_sec": list(args.rates), "steady_window_seconds": args.duration_seconds,
        "warmup": {"records": "max(warmup_min_records, ceil(rate * warmup_seconds))",
                   "warmup_seconds": args.warmup_seconds, "warmup_min_records": args.warmup_min_records,
                   "paced_at_target_rate": True,
                   "then": "wait until the checker publishes the warm-up's last harness_sequence"},
        "capture": {**info, "selection": meta, "needed_for_all_rates": needed,
                    "sufficient_for_all_rates": info["records"] >= needed},
        "records_per_cycle": {"value": args.rpc, "source": rpc_source},
        "rate_band_fraction": [args.minimum_rate_fraction, args.maximum_rate_fraction],
        "keeps_up_definition": ("achieved steady rate within the band; checker published every sent "
                                "record's harness_sequence contiguously with no status output or finding "
                                f"true; steady-window max backlog <= {args.max_lag_seconds} s of records "
                                "at the target rate"),
        "receiver_subscription": watch if watch is not None else "all outputs",
        "clock_samples": "none (records only), as in the latency replay",
        "redis": {"image": args.redis_image, "fresh_container_per_rate": True, "port": args.redis_port,
                  "cpu": args.redis_cpu, "trimming": "none; adapter.admit only"},
        "affinity": {"checker": args.checker_cpu, "sender": args.sender_cpu,
                     "observer": args.observer_cpu, "sampler_parent": args.sampler_cpu,
                     "redis": args.redis_cpu},
        "quiet_cpu_gate": {"cpus": list(args.quiet_cpus), "max_busy_fraction": args.quiet_max_busy,
                           "interval_seconds": args.quiet_interval, "timeout_seconds": args.quiet_timeout},
        "memory_accounting": ("absolute peak RSS, startup to shutdown: checker = max(sampled VmHWM, wait4 "
                              "ru_maxrss); Redis = sampled VmHWM of the container's host PID; sender = "
                              "max(sampled VmHWM, its own getrusage ru_maxrss)"),
        "checker": args.checker_entry, "checker_command_flags": adapter.checker_flags(),
        "semantics_override": args.semantics,
        "staged_spec": {"spec": str(spec), "outputs": outputs, "status_outputs": status,
                        "files_sha256": common.sha256_tree(spec.parent, "*.dsrv")},
        "environment": {"hostname": socket.gethostname(), "platform": platform.platform(),
                        "python": sys.version, "redis_py_version": getattr(redis, "__version__", None)},
        "artifacts": common.driver_hashes(adapter), "rates": [],
    }
    common.json_write(args.out / "campaign.json", campaign)
    ctx = multiprocessing.get_context("spawn")
    run_id = uuid.uuid4().hex[:8]
    results = []
    for rate in args.rates:
        print(f"rate {rate} records/s: starting", flush=True)
        outcome = rate_trial(args, adapter, rate, capture, info, workload, spec, outputs, status, watch,
                             run_id, ctx)
        results.append(outcome)
        campaign["rates"].append({k: outcome.get(k) for k in (
            "target_records_per_sec", "status", "classification", "keeps_up", "failures")})
        common.json_write(args.out / "campaign.json", campaign)
        write_summary(args, results)
        window = outcome.get("steady_window", {})
        print(f"rate {rate}: {outcome.get('classification')} achieved={window.get('achieved_records_per_sec')} "
              f"max_backlog={window.get('max_backlog_records')} failures={outcome.get('failures')}", flush=True)
        if outcome.get("classification") == "harness_failure" and "quiet CPU gate" in str(outcome.get("detail")):
            print("stopping: quiet CPU gate failed", file=sys.stderr)
            break
    summary = write_summary(args, results)
    campaign["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    campaign["highest_passing_rate"] = summary["highest_passing_rate"]
    campaign["highest_contiguous_passing_rate"] = summary["highest_contiguous_passing_rate"]
    common.json_write(args.out / "campaign.json", campaign)
    print(f"Steady artifacts: {args.out}; highest contiguous passing rate: "
          f"{summary['highest_contiguous_passing_rate']}")
    return 0 if all(r.get("status") in ("complete", "skipped") for r in results) else 1
