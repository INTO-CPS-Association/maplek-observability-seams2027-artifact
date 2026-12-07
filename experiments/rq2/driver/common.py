"""Shared pieces of the matched v2/v3/v4 measurement driver.

Generalized from the Codex v3 pilot
(``latency-v3-pilot-20261009/run_latency.py`` and ``run_memory.py``): the
quiet-CPU gate, CPU placement, provenance hashing, capture validation, Redis
container handling and RSS sampling are the pilot's, unchanged in behaviour.
Everything version-specific lives in ``adapters/<name>.py``; see
``load_adapter`` for the interface the driver relies on.
"""
from __future__ import annotations

import hashlib
import importlib.util
import inspect
import json
import math
import os
import pathlib
import re
import socket
import subprocess
import time
from typing import Any, Iterable

DRIVER_DIR = pathlib.Path(__file__).resolve().parent
ROOT = DRIVER_DIR.parent
ADAPTER_DIR = DRIVER_DIR / "adapters"
BINARIES = ROOT / "binaries.json"

# P3: shared protocol constants.
LATENCY_RATES = (128, 256, 512, 768, 1024, 1152, 1280, 1408, 1536)
RATES = (*LATENCY_RATES, 2048)
SEED = 20261009
PAPER_REPLICATES = 30
MEASUREMENTS_PER_CELL = int(os.environ.get("TC_MEASUREMENTS_PER_CELL", PAPER_REPLICATES))
if MEASUREMENTS_PER_CELL <= 0:
    raise ValueError("TC_MEASUREMENTS_PER_CELL must be positive")
WARMUPS_PER_CELL = 1
CONTROLS_PER_CELL = 1
QUIET_CPUS = (2, 3, 8, 9, 12, 13, 14, 15, 23)
REDIS_CPU = 2
CHECKER_CPU = 8
SENDER_CPU = 12
OBSERVER_CPU = 14
SAMPLER_CPU = 23
REDIS_IMAGE = "docker.io/library/redis:7"

# Harness-only outputs every adapter's staged spec must provide.
HELPER_OUTPUT = "aa_latency_receipt"
CURSOR_OUTPUT = "harness_sequence"
# Boolean outputs whose truth means the run itself is invalid (not a finding).
DEFAULT_STATUS_OUTPUTS = ("journal_invalid", "incomplete", "startup_incomplete")
DEFAULT_READY_CONNECTIONS = 3

REQUIRED_ADAPTER_FUNCTIONS = ("input_config", "admit", "stage_spec", "checker_flags")


class DriverError(RuntimeError):
    pass


class CheckerStartupError(DriverError):
    pass


# --------------------------------------------------------------------------
# Files and provenance


def json_write(path: pathlib.Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(value, indent=2, sort_keys=True, allow_nan=False, default=str) + "\n")
    tmp.replace(path)


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with pathlib.Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def sha256_tree(directory: pathlib.Path, pattern: str = "*") -> dict[str, str]:
    return {str(p.relative_to(directory)): sha256_file(p)
            for p in sorted(directory.rglob(pattern)) if p.is_file()}


def driver_hashes(adapter: Any) -> dict[str, str]:
    hashes = {f"driver/{p.name}": sha256_file(p) for p in sorted(DRIVER_DIR.glob("*.py"))}
    hashes[f"driver/adapters/{pathlib.Path(adapter.__file__).name}"] = sha256_file(
        pathlib.Path(adapter.__file__))
    return hashes


def write_row(path: pathlib.Path, row: dict[str, Any]) -> None:
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(row, sort_keys=True, allow_nan=False, default=str) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def git_revision(path: pathlib.Path) -> dict[str, Any]:
    try:
        head = subprocess.run(["git", "-C", str(path), "rev-parse", "HEAD"], capture_output=True,
                              text=True, timeout=10, check=True).stdout.strip()
        dirty = subprocess.run(["git", "-C", str(path), "status", "--porcelain", "--untracked-files=no"],
                               capture_output=True, text=True, timeout=10).stdout.strip()
        return {"path": str(path), "head": head, "dirty_tracked": bool(dirty)}
    except (OSError, subprocess.SubprocessError) as error:
        return {"path": str(path), "error": str(error)}


# --------------------------------------------------------------------------
# Adapters and binaries


def load_module(path: pathlib.Path, name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise DriverError(f"cannot load module {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def adapter_name_for(variant: str) -> str:
    """`v2-orig`/`v2-perf` -> `v2`, `v3-perf` -> `v3`, `v4` -> `v4`."""
    return variant.split("-", 1)[0]


def load_adapter(name: str, variant: str, binary: dict[str, Any] | None) -> Any:
    """Load ``adapters/<name>.py`` and check the P4 interface.

    Required (P4): ``input_config(namespace, epoch, redis_host, redis_port,
    workload) -> dict`` (the whole ``--input-config`` document),
    ``admit(client, namespace, record_bytes, seq)``,
    ``stage_spec(out_dir, finding_names) -> path`` and ``checker_flags()``.

    Optional, with defaults: ``stage_spec`` may also accept a ``workload=``
    keyword (passed only when declared); ``STATUS_OUTPUTS``;
    ``READY_CONNECTIONS``; ``DEFAULT_MANIFEST``; ``DEFAULT_STEADY_CAPTURE``;
    ``RECORDS_PER_CYCLE`` ({"latency": x, "steady": y}). Before use the driver
    sets ``VARIANT`` (e.g. ``v2-perf``) and ``BINARY`` (the variant's
    binaries.json entry) on the module.
    """
    path = ADAPTER_DIR / f"{name}.py"
    if not path.is_file():
        raise DriverError(f"no adapter {path}")
    module = load_module(path, f"adapter_{name}")
    missing = [fn for fn in REQUIRED_ADAPTER_FUNCTIONS if not callable(getattr(module, fn, None))]
    if missing:
        raise DriverError(f"adapter {name} lacks {missing}")
    module.VARIANT = variant
    module.BINARY = binary or {}
    return module


def stage_spec(adapter: Any, out_dir: pathlib.Path, finding_names: list[str],
               workload: dict[str, Any]) -> pathlib.Path:
    parameters = inspect.signature(adapter.stage_spec).parameters
    if "workload" in parameters:
        path = adapter.stage_spec(out_dir, finding_names, workload=workload)
    else:
        path = adapter.stage_spec(out_dir, finding_names)
    path = pathlib.Path(path).resolve()
    if not path.is_file():
        raise DriverError(f"adapter staged no spec file: {path}")
    return path


def status_outputs(adapter: Any, outputs: Iterable[str]) -> list[str]:
    names = getattr(adapter, "STATUS_OUTPUTS", DEFAULT_STATUS_OUTPUTS)
    present = set(outputs)
    return [name for name in names if name in present]


def load_binaries(path: pathlib.Path = BINARIES) -> dict[str, Any]:
    if not path.is_file():
        return {}
    return json.loads(path.read_text())


def checker_entry(variant: str, override: pathlib.Path | None) -> dict[str, Any]:
    entries = load_binaries()
    entry = dict(entries.get(variant, {}))
    if override is not None:
        entry = {**entry, "path": str(override.resolve()), "override": True}
    path = entry.get("path") or entry.get("checker")
    if not path:
        raise DriverError(f"no checker for {variant!r} in {BINARIES}; pass --checker")
    entry["path"] = str(pathlib.Path(path).resolve())
    if not pathlib.Path(entry["path"]).is_file():
        raise DriverError(f"checker binary does not exist: {entry['path']}")
    actual = sha256_file(pathlib.Path(entry["path"]))
    if entry.get("sha256") and entry["sha256"] != actual and not entry.get("override"):
        raise DriverError(f"checker sha256 {actual} differs from binaries.json {entry['sha256']}")
    entry["sha256_observed"] = actual
    return entry


def checker_command(checker: str, spec: pathlib.Path, input_path: pathlib.Path,
                    output_path: pathlib.Path | None, flags: list[str],
                    semantics: str | None) -> list[str]:
    flags = list(flags)
    if semantics is not None:
        if "--semantics" in flags:
            flags[flags.index("--semantics") + 1] = semantics
        else:
            flags += ["--semantics", semantics]
    command = [checker, str(spec), "--input-config", str(input_path)]
    if output_path is not None:
        command += ["--output-config", str(output_path)]
    return command + flags


def output_names(spec: pathlib.Path) -> list[str]:
    names = re.findall(r"^\s*out\s+([A-Za-z_][A-Za-z0-9_]*)\s*:", spec.read_text(), re.MULTILINE)
    return list(dict.fromkeys(names))


def receipt_helper_text(finding: str, name: str = HELPER_OUTPUT,
                        sequence: str = "tick.sequence") -> str:
    """The pilot's latency receipt: the true finding's exact journal sequence."""
    return (
        "\n// Latency harness output: carry the exact input journal sequence with a true finding.\n"
        "// This is instrumentation, not a domain property; its staged hash is recorded.\n"
        f"out {name}: Option<Struct<sequence: Int, finding: Bool>> =\n"
        f"  match(Tuple({sequence}, {finding})) {{\n"
        "    (Some(sequence), true) -> Some({sequence, finding: true}),\n"
        "    _ -> None,\n"
        "  }\n"
    )


def helper_name(finding_names: list[str], finding: str) -> str:
    return HELPER_OUTPUT if len(finding_names) == 1 else f"{HELPER_OUTPUT}__{finding}"


# --------------------------------------------------------------------------
# Workloads


def read_capture(path: pathlib.Path, journal_clock: str | None = None) -> dict[str, Any]:
    """Validate a JSONL capture without retaining it.

    Version-generic: every line is LF-terminated JSON; when a record carries
    ``position.seq`` it must equal its line number, and ``position.epoch`` /
    ``arrival.journal_clock`` must be constant. Returns the record count,
    epoch, clock and sha256.
    """
    epoch = clock = None
    count = 0
    digest = hashlib.sha256()
    previous_time = -math.inf
    with path.open("rb") as stream:
        for line_number, line in enumerate(stream, 1):
            digest.update(line)
            if not line.endswith(b"\n"):
                raise DriverError(f"{path}:{line_number} is not LF-terminated")
            if not line.strip():
                raise DriverError(f"{path}:{line_number} is blank")
            try:
                record = json.loads(line)
            except json.JSONDecodeError as error:
                raise DriverError(f"{path}:{line_number} is invalid JSON: {error}") from error
            position = record.get("position") if isinstance(record, dict) else None
            arrival = record.get("arrival") if isinstance(record, dict) else None
            if isinstance(position, dict):
                if position.get("seq") != line_number:
                    raise DriverError(f"{path}:{line_number} has position seq {position.get('seq')!r}")
                record_epoch = position.get("epoch")
                record_clock = arrival.get("journal_clock") if isinstance(arrival, dict) else None
                record_time = arrival.get("journal_time") if isinstance(arrival, dict) else None
                if line_number == 1:
                    epoch, clock = record_epoch, record_clock
                elif (record_epoch, record_clock) != (epoch, clock):
                    raise DriverError(f"{path}:{line_number} changes its epoch or journal clock")
                if isinstance(record_time, (int, float)) and not isinstance(record_time, bool):
                    if record_time < previous_time:
                        raise DriverError(f"{path}:{line_number} has a backwards journal time")
                    previous_time = float(record_time)
            elif isinstance(record,dict) and record.get("schema_version")==2:
                payload=record.get("payload",{})
                if record.get("$tag")=="Knowledge":
                    record_epoch=payload.get("version",{}).get("ref",{}).get("store_epoch")
                else:
                    record_epoch=payload.get("activation",{}).get("run_id")
                arrival=payload.get("arrival",{})
                record_clock=arrival.get("journal_clock")
                record_time=arrival.get("journal_time")
                if not isinstance(record_epoch,str) or not record_epoch:
                    raise DriverError(f"{path}:{line_number} lacks a classic run identity")
                if line_number==1:
                    epoch,clock=record_epoch,record_clock
                elif (record_epoch,record_clock)!=(epoch,clock):
                    raise DriverError(f"{path}:{line_number} changes its epoch or journal clock")
                if not isinstance(record_time,(int,float)) or isinstance(record_time,bool):
                    raise DriverError(f"{path}:{line_number} lacks a classic admission time")
                if record_time<previous_time:
                    raise DriverError(f"{path}:{line_number} has a backwards journal time")
                previous_time=float(record_time)
            count = line_number
    if count == 0:
        raise DriverError(f"capture is empty: {path}")
    if journal_clock and clock and clock != journal_clock:
        raise DriverError(f"capture clock {clock!r} differs from frozen manifest clock {journal_clock!r}")
    return {"file": str(path.resolve()), "records": count, "epoch": epoch,
            "journal_clock": clock or journal_clock, "sha256": digest.hexdigest()}


def sidecar_records_per_cycle(capture: pathlib.Path) -> tuple[float | None, str | None]:
    stem = capture.name[:-len(".jsonl")] if capture.name.endswith(".jsonl") else capture.stem
    for candidate in (capture.with_name(f"{stem}.trial.json"), capture.with_name("producer-result.json"),
                      capture.with_name(f"{stem}.json")):
        if not candidate.is_file():
            continue
        try:
            data = json.loads(candidate.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        scenario = data.get("scenario", {}) if isinstance(data, dict) else {}
        for value in (scenario.get("memory_pilot", {}).get("steady_records_per_cycle"),
                      scenario.get("records_per_cycle"), data.get("records_per_cycle"),
                      data.get("warmup_records_per_cycle")):
            if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
                return float(value), str(candidate)
    return None, None


def records_per_cycle(kind: str, cli: float | None, manifest_value: Any,
                      capture: pathlib.Path | None, adapter: Any) -> tuple[float | None, str]:
    """Resolve records/cycle so every summary can report cycles/s (P3)."""
    if cli:
        return float(cli), "command line"
    key = "nominal_overall" if kind == "latency" else "healthy_steady"
    if isinstance(manifest_value, (int, float)) and not isinstance(manifest_value, bool):
        return float(manifest_value), "manifest records_per_cycle"
    if isinstance(manifest_value, dict) and isinstance(manifest_value.get(key), (int, float)):
        return float(manifest_value[key]), f"manifest records_per_cycle.{key}"
    if capture is not None and kind != "latency":
        value, source = sidecar_records_per_cycle(capture)
        if value:
            return value, f"capture sidecar {source}"
    defaults = getattr(adapter, "RECORDS_PER_CYCLE", {}) or {}
    if isinstance(defaults.get(kind), (int, float)):
        return float(defaults[kind]), f"adapter RECORDS_PER_CYCLE[{kind!r}]"
    return None, "unknown"


def per_cycle(value: float | None, rpc: float | None) -> float | None:
    return None if value is None or not rpc else value / rpc


# --------------------------------------------------------------------------
# CPU placement, quiet gate and host snapshots


def parse_cpu_list(value: str) -> tuple[int, ...]:
    selected = set()
    for item in value.split(","):
        item = item.strip()
        if not item:
            continue
        match = re.fullmatch(r"(\d+)(?:-(\d+))?", item)
        if match is None:
            raise ValueError(f"invalid CPU list {value!r}")
        first, last = int(match.group(1)), int(match.group(2) or match.group(1))
        selected.update(range(first, last + 1))
    if not selected:
        raise ValueError("CPU list must not be empty")
    return tuple(sorted(selected))


def cpu_stat(cpus: Iterable[int]) -> dict[int, tuple[int, int]]:
    wanted = set(cpus)
    found: dict[int, tuple[int, int]] = {}
    with pathlib.Path("/proc/stat").open() as stream:
        for line in stream:
            fields = line.split()
            if not fields or not fields[0].startswith("cpu") or fields[0] == "cpu":
                continue
            try:
                cpu = int(fields[0][3:])
            except ValueError:
                continue
            if cpu not in wanted:
                continue
            values = [int(value) for value in fields[1:]]
            idle = values[3] + (values[4] if len(values) > 4 else 0)
            found[cpu] = (sum(values), idle)
    return found


def wait_for_quiet(cpus: tuple[int, ...], timeout_s: float, interval_s: float,
                   max_busy: float) -> dict[str, Any]:
    """The pilot's per-trial gate: two consecutive windows with every CPU quiet."""
    affinity = sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else []
    if max_busy >= 1.0:
        return {"passed": True, "reason": "disabled (max_busy >= 1.0)", "cpus": list(cpus),
                "runner_affinity": affinity, "max_busy_fraction": max_busy,
                "consecutive_intervals_required": 0, "samples": [], "samples_total": 0}
    unavailable = sorted(set(cpus) - set(affinity)) if affinity else list(cpus)
    if unavailable:
        return {"passed": False, "reason": f"quiet CPU IDs are outside runner affinity: {unavailable}",
                "cpus": list(cpus), "runner_affinity": affinity, "samples": []}
    samples: list[dict[str, Any]] = []
    consecutive = 0
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        before = cpu_stat(cpus)
        started = time.time_ns()
        time.sleep(interval_s)
        after = cpu_stat(cpus)
        busy: dict[str, float | None] = {}
        for cpu in cpus:
            if cpu not in before or cpu not in after:
                busy[str(cpu)] = None
                continue
            total_delta = after[cpu][0] - before[cpu][0]
            idle_delta = after[cpu][1] - before[cpu][1]
            busy[str(cpu)] = (total_delta - idle_delta) / total_delta if total_delta > 0 else 1.0
        passed = all(value is not None and value <= max_busy for value in busy.values())
        samples.append({"started_unix_ns": started, "interval_seconds": interval_s,
                        "busy_fraction_by_cpu": busy, "passed": passed})
        consecutive = consecutive + 1 if passed else 0
        if consecutive >= 2:
            return {"passed": True, "reason": None, "cpus": list(cpus),
                    "runner_affinity": affinity, "max_busy_fraction": max_busy,
                    "consecutive_intervals_required": 2, "samples": samples[-20:],
                    "samples_total": len(samples)}
    return {"passed": False, "reason": "quiet CPU gate timed out", "cpus": list(cpus),
            "runner_affinity": affinity, "max_busy_fraction": max_busy,
            "consecutive_intervals_required": 2, "samples": samples[-20:],
            "samples_total": len(samples)}


def host_snapshot(path: pathlib.Path) -> None:
    """Host load plus the top processes by CPU, retained per trial (P3)."""
    try:
        loadavg = pathlib.Path("/proc/loadavg").read_text().strip()
    except OSError:
        loadavg = None
    try:
        ps = subprocess.run(["ps", "-eo", "pid,psr,pcpu,rss,etimes,comm", "--sort=-pcpu"],
                            capture_output=True, text=True, timeout=10).stdout.splitlines()[:26]
    except (OSError, subprocess.SubprocessError) as error:
        ps = [f"ps failed: {error}"]
    json_write(path, {"unix_time": time.time(), "loadavg": loadavg, "top_processes": ps})


def set_affinity(cpu: int | None) -> None:
    if cpu is not None and hasattr(os, "sched_setaffinity"):
        available = os.sched_getaffinity(0)
        if cpu in available:
            os.sched_setaffinity(0, {cpu})


def process_affinity(pid: int | None) -> list[int] | None:
    if pid is None or not hasattr(os, "sched_getaffinity"):
        return None
    try:
        return sorted(os.sched_getaffinity(pid))
    except (OSError, ProcessLookupError):
        return None


def percentile_nearest_rank(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(p * len(ordered)) - 1)]


def redis_address(address: str) -> tuple[str, int]:
    host, sep, port_text = address.rpartition(":")
    if not sep or not host:
        raise DriverError("--redis must be HOST:PORT")
    port = int(port_text)
    if not 1 <= port <= 65535:
        raise DriverError("--redis port is outside 1..65535")
    return host, port


# --------------------------------------------------------------------------
# Processes: exact wait4 RSS and /proc sampling (run_memory.py)


def exec_child(argv: list[str], *, cwd: pathlib.Path, stdout: pathlib.Path,
               stderr: pathlib.Path, cpu: int | None, env: dict[str, str] | None = None) -> int:
    """Fork and exec so the parent can collect exact wait4 ru_maxrss."""
    pid = os.fork()
    if pid == 0:
        try:
            os.chdir(cwd)
            out_fd = os.open(stdout, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            err_fd = os.open(stderr, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            os.dup2(out_fd, 1)
            os.dup2(err_fd, 2)
            os.close(out_fd)
            os.close(err_fd)
            null = os.open(os.devnull, os.O_RDONLY)
            os.dup2(null, 0)
            os.close(null)
            os.setsid()
            if cpu is not None:
                os.sched_setaffinity(0, {cpu})
            os.execvpe(argv[0], argv, env if env is not None else os.environ.copy())
        except BaseException:
            os._exit(127)
    return pid


def wait4_nohang(pid: int | None) -> dict[str, Any] | None:
    if not pid:
        return None
    try:
        waited, status, usage = os.wait4(pid, os.WNOHANG)
    except ChildProcessError:
        return {"pid": pid, "status": "already-reaped", "ru_maxrss_kib": None}
    if waited == 0:
        return None
    if os.WIFEXITED(status):
        code, label = os.WEXITSTATUS(status), "exited"
    elif os.WIFSIGNALED(status):
        code, label = os.WTERMSIG(status), "signaled"
    else:
        code, label = status, "unknown"
    return {"pid": waited, "status": label, "code": code, "ru_maxrss_kib": int(usage.ru_maxrss),
            "ru_utime_s": usage.ru_utime, "ru_stime_s": usage.ru_stime}


def stop_child(pid: int | None, timeout: float = 10.0) -> dict[str, Any] | None:
    """SIGINT, then SIGKILL; returns the wait4 record."""
    import signal
    if not pid:
        return None
    end = time.monotonic() + timeout
    sent = False
    while time.monotonic() < end:
        result = wait4_nohang(pid)
        if result is not None:
            return result
        if not sent:
            try:
                os.kill(pid, signal.SIGINT)
            except ProcessLookupError:
                pass
            sent = True
        time.sleep(0.02)
    try:
        os.kill(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    end = time.monotonic() + 5.0
    while time.monotonic() < end:
        result = wait4_nohang(pid)
        if result is not None:
            result["killed"] = True
            return result
        time.sleep(0.02)
    return None


def proc_rss(pid: int | None) -> dict[str, int | None]:
    result: dict[str, int | None] = {"vm_hwm_kib": None, "vm_rss_kib": None}
    if not pid or pid <= 0:
        return result
    try:
        lines = pathlib.Path(f"/proc/{pid}/status").read_text().splitlines()
    except OSError:
        return result
    for line in lines:
        if line.startswith("VmHWM:"):
            result["vm_hwm_kib"] = int(line.split()[1])
        elif line.startswith("VmRSS:"):
            result["vm_rss_kib"] = int(line.split()[1])
    return result


# --------------------------------------------------------------------------
# Redis containers (rootless Podman), pinned to the Redis CPU


def port_available(host: str, port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.settimeout(0.2)
        return probe.connect_ex((host, port)) != 0


def podman(args: list[str], timeout: float = 60.0) -> subprocess.CompletedProcess:
    return subprocess.run(["podman", *args], check=True, capture_output=True, text=True,
                          timeout=timeout)


def start_redis(*, container: str, host: str, port: int, image: str, cpu: int | None,
                directory: pathlib.Path, startup_timeout: float = 30.0) -> tuple[int, dict[str, Any]]:
    """Start a fresh Redis 7 container and pin its host PID; returns (pid, info)."""
    import redis
    if not port_available(host, port):
        raise DriverError(f"Redis port {host}:{port} is already in use")
    command = ["run", "--detach", "--name", container, "--publish", f"{host}:{port}:6379",
               image, "redis-server", "--bind", "0.0.0.0", "--port", "6379",
               "--protected-mode", "no", "--save", "", "--appendonly", "no"]
    container_id = podman(command).stdout.strip()
    deadline = time.monotonic() + startup_timeout
    host_pid = 0
    while time.monotonic() < deadline:
        try:
            host_pid = int(podman(["inspect", "--format", "{{.State.Pid}}", container]).stdout.strip())
        except (ValueError, subprocess.SubprocessError):
            host_pid = 0
        if host_pid > 0:
            break
        time.sleep(0.05)
    if host_pid <= 0:
        raise DriverError(f"Redis container {container} did not expose its host PID")
    affinity_text = None
    if cpu is not None:
        pinned = subprocess.run(["taskset", "-apc", str(cpu), str(host_pid)], capture_output=True,
                                text=True, timeout=10)
        if pinned.returncode != 0:
            raise DriverError(f"could not pin Redis PID {host_pid} to CPU {cpu}: {pinned.stderr.strip()}")
        affinity_text = pinned.stdout.strip()
    client = redis.Redis(host=host, port=port, socket_timeout=1.0, socket_connect_timeout=1.0)
    try:
        while time.monotonic() < deadline:
            try:
                if client.ping():
                    image_id = podman(["inspect", "--format", "{{.Image}}", container]).stdout.strip()
                    info = {"container": container, "container_id": container_id, "image": image,
                            "image_id": image_id, "host": host, "port": port, "host_pid": host_pid,
                            "cpu": cpu, "affinity": affinity_text,
                            "host_cpus": process_affinity(host_pid),
                            "redis_version": client.info("server").get("redis_version")}
                    json_write(directory / "redis.json", info)
                    return host_pid, info
            except redis.RedisError:
                pass
            time.sleep(0.05)
    finally:
        client.close()
    raise DriverError(f"Redis {host}:{port} did not become ready")


def stop_redis(container: str, directory: pathlib.Path) -> str | None:
    try:
        logs = subprocess.run(["podman", "logs", container], capture_output=True, text=True, timeout=20)
        (directory / "redis.log").write_text(logs.stdout + logs.stderr)
    except (OSError, subprocess.SubprocessError) as error:
        (directory / "redis.log").write_text(f"could not read container logs: {error}\n")
    try:
        removed = subprocess.run(["podman", "rm", "--force", container], capture_output=True,
                                 text=True, timeout=30)
        if removed.returncode != 0 and "no such container" not in removed.stderr.lower():
            return removed.stderr.strip() or removed.stdout.strip()
    except (OSError, subprocess.SubprocessError) as error:
        return f"{type(error).__name__}: {error}"
    return None


def manifest_clock(path: pathlib.Path) -> str:
    value=json.loads(path.read_text()).get("journal_clock")
    if not isinstance(value,str) or not value:
        raise DriverError("matched captures require an explicit frozen manifest journal_clock")
    return value
