"""Current paper roots over classic Phase + Knowledge Redis streams.

The matched measurement driver is retained, while staging freezes the current
property facade and source hashes. Replay positions count source records;
Knowledge write counters and activation UUIDs retain their native meanings.
"""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import re
import shutil
import subprocess
from typing import Any, Mapping, Optional, Sequence

#: ScrewDetection revision and files of the v2 spec (perf-comparison.md P1).
SPEC_REVISION = "0c10d85"
SPEC_FILES = {
    "screw_detection.dsrv": "4aa70b9f76eaf974e4fe02bf6f103d0b8755ef3e7829c21f26c228cb27811022",
    "detection.dsrv": "49321bbe01c0dea5d11c78aec930578bbf64b59cae60fbf4b5da85208f4ebc6d",
}
ROOT_SPEC = "case_study.dsrv"
INPUT_VARIABLE = "journal_input"
JOURNAL_CLOCK = "classic-journal"
HELPER_OUTPUT = "aa_latency_receipt"
CURSOR_OUTPUT = "harness_sequence"
DEFAULT_SEMANTICS = "gradual-typed-untimed"

_HERE = pathlib.Path(__file__).resolve()
EXPERIMENT = _HERE.parents[2]

# Optional driver hooks (driver/common.py load_adapter).
DEFAULT_MANIFEST = EXPERIMENT / "fixtures" / "manifest.json"
#: The v2 spec has no journal_invalid/incomplete/startup outputs.
STATUS_OUTPUTS = ("journal_invalid", "startup_incomplete", "journal_incomplete")
#: Checker connections before it is ready: record XREAD + Pub/Sub output sink.
READY_CONNECTIONS = 2
#: Fallbacks only; the manifest's records_per_cycle takes precedence.
RECORDS_PER_CYCLE = {"latency": 1684 / 65, "steady": 25.0}
VARIANT = "v2"
BINARY: dict = {}
#: Longest input silence the v2 live source survives (see item 7 above).
LIVE_IDLE_LIMIT_S = 0.5
_KNOWLEDGE_PREFIX = b'{"$tag":"Knowledge"'
_JOURNAL_TIME = re.compile(rb'"journal_time":(-?[0-9][0-9.eE+-]*)')
_ANCHOR = "aux current_record: Option<Record> = rpio::journal::timing::record_of(observation)\n"


def stream_keys(namespace: str) -> tuple[str, str]:
    """The (phase, knowledge) Redis stream keys of one trial."""
    return f"{namespace}:phase", f"{namespace}:knowledge"


def input_config(namespace: Optional[str], epoch: Optional[str], redis_host: Optional[str],
                 redis_port: Optional[int], workload: Any = None) -> dict:
    """Matched synthetic delivery has no periodic clock; replay gets the file source."""
    workload = workload if isinstance(workload, Mapping) else {}
    clock = workload.get("journal_clock") or JOURNAL_CLOCK
    if workload.get("kind") == "replay" or namespace is None:
        config = file_input_config([workload["capture"]])
        config["sources"]["journal"]["journal_clock"] = clock
        for check in config["sources"]["journal"]["capture_checks"]:
            check["journal_clock"] = clock
        return config
    phase, knowledge = stream_keys(namespace)
    return {"sources": {"journal": {
        "kind": "rpio-observation-clock",
        "variable": INPUT_VARIABLE,
        "host": redis_host,
        "port": int(redis_port),
        "database": 0,
        "phase_stream": phase,
        "knowledge_stream": knowledge,
        "journal_clock": clock,
    }}}


def admit(client, namespace: str, record_bytes: bytes, seq: int):
    """XADD one v2 record to its stream; return the admitted ID.

    Workload records are canonical JSON (sorted keys, no spaces), so the tag
    is the leading member and the first ``journal_time`` member is the
    record's arrival time (``activation`` sorts before ``arrival`` and holds
    no time). No JSON parse happens on the timed path.
    """
    phase, knowledge = stream_keys(namespace)
    stream = knowledge if record_bytes.startswith(_KNOWLEDGE_PREFIX) else phase
    match = _JOURNAL_TIME.search(record_bytes)
    if match is None:
        raise ValueError(f"record {seq} has no arrival journal_time")
    expected = f"{seq}-0"
    admitted = client.xadd(stream, {b"record": record_bytes, b"journal_time": match.group(1),
                                    b"journal_clock": JOURNAL_CLOCK.encode()}, id=expected)
    if admitted not in (expected, expected.encode()):
        raise RuntimeError(f"Redis admitted unexpected stream ID {admitted!r} at seq {seq}")
    return admitted


def _case_study_root() -> pathlib.Path:
    return EXPERIMENT.parents[1] / "case-study"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _harness_block(finding_names: Sequence[str]) -> str:
    block = (
        "\n// Latency harness outputs of this staged copy (instrumentation, not properties).\n"
        "// harness_sequence: the 1-based count of journal records on a record tick (the\n"
        "// workload's line number); None on a clock-only tick.\n"
        "aux harness_records: Int = default(harness_records[1], 0)\n"
        "  + (if std::option::is_some(current_record) then 1 else 0)\n"
        f"out {CURSOR_OUTPUT}: Option<Int> =\n"
        "  if std::option::is_some(current_record) then Some(harness_records) else None\n"
    )
    if len(finding_names) == 1:
        finding = finding_names[0]
        block += (
            "// Carry the exact input record position with a true finding.\n"
            f"out {HELPER_OUTPUT}: Option<Struct<sequence: Int, finding: Bool>> =\n"
            f"  match(Tuple({CURSOR_OUTPUT}, {finding})) {{\n"
            "    (Some(sequence), true) -> Some({sequence, finding: true}),\n"
            "    _ -> None,\n"
            "  }\n"
        )
    return block + "\n"


def output_names(spec: pathlib.Path) -> list[str]:
    names = re.findall(r"^\s*out\s+([A-Za-z_][A-Za-z0-9_]*)\s*:", spec.read_text(), re.MULTILINE)
    return list(dict.fromkeys(names))


def stage_spec(out_dir, finding_names=()):
    """Stage the refactored strengthened roots (built-in rpio::*), freezing every source byte."""
    out = pathlib.Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    roots = pathlib.Path(os.environ['TC_ROOTS']) if os.environ.get('TC_ROOTS') else _case_study_root() / 'trustworthiness_specs/screw-detection'
    originals = {}
    for pattern in ('dsrv.toml', '*.dsrv'):
        for path in sorted(roots.glob(pattern)):
            if path.name == 'strengthened-attribution.dsrv':
                continue
            data = path.read_bytes()
            (out / path.name).write_bytes(data)
            originals[path.name] = _sha256(data)
    spec = out / ROOT_SPEC
    text = spec.read_text()
    names = output_names(spec)
    missing = [f for f in finding_names if f not in names]
    if missing:
        raise ValueError(f'not current paper outputs: {missing}')
    block = (
        '\n// Trial receipt instrumentation; paper properties remain unchanged.\n'
        'aux harness_has_record: Bool = std::option::is_some(tick.sequence)\n'
        'aux harness_records: Int = default(harness_records[1], 0) + (if harness_has_record then 1 else 0)\n'
        f'out {CURSOR_OUTPUT}: Option<Int> = if harness_has_record then Some(harness_records) else None\n'
    )
    if len(finding_names) == 1:
        block += (
            f'out {HELPER_OUTPUT}: Option<Struct<sequence: Int, finding: Bool>> =\n'
            f'  match(({CURSOR_OUTPUT}, {finding_names[0]})) {{ (Some(sequence), true) -> Some({{sequence, finding: true}}), _ -> None }}\n'
        )
    spec.write_text(text + block)
    (out / 'staging.json').write_text(json.dumps({'variant_family':'rpio-builtin',
        'source_files_sha256':originals, 'finding_names':list(finding_names),
        'staged_files_sha256':{p.name:_sha256(p.read_bytes()) for p in sorted(out.glob('*.dsrv'))},
        'journal_clock':JOURNAL_CLOCK, 'clock_domain':'matched synthetic capture/replay',
        'staged_root_sha256':_sha256(spec.read_bytes())}, indent=2)+'\n')
    return spec


def checker_flags(semantics: str = DEFAULT_SEMANTICS) -> list[str]:
    return ["--runtime", "dataflow", "--semantics", semantics,
            "--execution-policy", "synchronous"]


def file_input_config(files: Sequence[str]) -> dict:
    """Offline replay of v2 workload files (P3.3 and witness verification)."""
    return {"sources": {"journal": {
        "kind": "rpio-observation-clock-file", "variable": INPUT_VARIABLE,
        "journal_clock": JOURNAL_CLOCK, "files": [str(f) for f in files], "clock_values": [],
        "capture_checks": [{"records": sum(bool(line.strip()) for line in pathlib.Path(f).read_bytes().splitlines()),
                            "sha256": _sha256(pathlib.Path(f).read_bytes()), "journal_clock": JOURNAL_CLOCK} for f in files],
    }}}
