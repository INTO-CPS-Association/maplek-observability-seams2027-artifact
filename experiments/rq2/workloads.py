"""Fresh latency inputs on the classic journal with current business callbacks.

Retains the matched study's 65-cycle degradation workload and six witness
meanings. Every committed value occurs once in Knowledge; faults edit that
immutable definition and keep references unchanged. The native source and all
current property outputs must pass verify.py before timing delivery.
"""
from __future__ import annotations

import argparse
import contextlib
import copy
import hashlib
import io
import json
import os
import pathlib
import subprocess
import sys
import types
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

ARTIFACT_ROOT = pathlib.Path(__file__).resolve().parents[2]
CASE_STUDY = ARTIFACT_ROOT / 'case-study'
RPIO = pathlib.Path(os.environ.get('RPIO_SOURCE', ARTIFACT_ROOT / 'framework' / 'rpio')).resolve()
TICKS = 65
TRIGGER_CYCLE = 30
UNCERTAINTY_CYCLE = MODEL_CYCLE = DEADLINE_CYCLE = 50
DEADLINE_DELAY = 5.125
RECOVERY_EDITED_SAMPLES = 4
RECOVERY_VALUE = 0.8
FINDINGS = {"uncertainty":"bad_uncertainty", "model":"wrong_model",
            "acceptance":"bad_validation_evidence", "effect":"bad_effect",
            "deadline":"response_late", "recovery":"unresolved_degradation"}
V3_FINDINGS = FINDINGS
CASES = tuple(FINDINGS)


def pilot_entropy(model,cycle):
    return 0.9 if model == 1 and cycle >= TRIGGER_CYCLE else (0.2 if model == 1 else 0.1)


def healthy_entropy(model,cycle):
    return 0.2


def record_v2(entropy, ticks):
    # Retain the latest application callback path, using the current reference journal.
    import importlib.util
    import tempfile
    module_path = ARTIFACT_ROOT / 'experiments/common/actual_workload.py'
    spec = importlib.util.spec_from_file_location('actual_callback_workload', module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    with tempfile.TemporaryDirectory(prefix='v2-basis-capture-') as directory:
        directory = pathlib.Path(directory)
        trial = module.record(directory, 'trial', ticks, entropy, 'latency-v2-basis')
        text = (directory / trial.journal_file).read_text()
        return text, {'core_swaps':list(module.sys.modules['managed_system.core'].CORE.swaps),
                      'cycles':ticks, 'trial':trial.__dict__,
                      'capture_path':'current managing_system callbacks + generic RPIO reference journal'}


def _encode(record: Mapping[str, Any]) -> bytes:
    # The v2 producer's own canonical form (journal_file.render).
    return json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def _time(record: Mapping[str, Any]) -> float:
    return float(record["payload"]["arrival"]["journal_time"])


def _phase(record: Mapping[str, Any]) -> Optional[Mapping[str, Any]]:
    return record["payload"] if record.get("$tag") == "Phase" else None


def _step(record: Mapping[str, Any]) -> Tuple[str, Mapping[str, Any]]:
    phase = _phase(record)
    if phase is None:
        return "", {}
    return phase["step"]["$tag"], phase["step"].get("payload", {}) or {}


def _versions(records: Sequence[Mapping[str, Any]], tag: str) -> List[Tuple[int, Mapping[str, Any]]]:
    """(index, payload) of every Knowledge version of ``tag``."""
    found = []
    for index, record in enumerate(records):
        if record.get("$tag") == "Knowledge":
            value = record["payload"]["version"]["value"]
            if value["$tag"] == tag:
                found.append((index, value["payload"]))
    return found


def _gws(record: Mapping[str, Any]) -> int:
    return int(record["payload"]["version"]["ref"]["global_write_sequence"])


def _frame(cycle: int) -> str:
    return f"frames/cycle-{cycle:04d}.jpg"


def _writer(record: Mapping[str, Any]) -> Optional[str]:
    written_by = record["payload"]["version"]["written_by"]
    if written_by["$tag"] == "Activation":
        return written_by["payload"]["activation_id"]
    return None


def _monitor_activation(records, cycle: int) -> str:
    """The Monitor activation that wrote the cycle's FrameRef."""
    for index, payload in _versions(records, "FrameRef"):
        path = payload.get("frame_path")
        if isinstance(path, dict) and path.get("payload") == _frame(cycle):
            return _writer(records[index])
    raise ValueError(f"no FrameRef for cycle {cycle}")


def _detection_for_cycle(records, cycle: int) -> Tuple[int, Mapping[str, Any]]:
    for index, payload in _versions(records, "Detections"):
        if payload.get("frame_path") == _frame(cycle):
            return index, payload
    raise ValueError(f"no Detections version for {_frame(cycle)}")


def _write_citing(records, gws: int) -> int:
    """Index of the Phase Write that names version ``gws``."""
    for index, record in enumerate(records):
        step, _ = _step(record)
        knowledge = _phase(record)["knowledge"] if step == "Write" else None
        if knowledge and knowledge["$tag"] == "One" and knowledge["payload"]["global_write_sequence"] == gws:
            return index
    raise ValueError(f"no Write names version {gws}")


def _event(records, name: str, *, after: int = 0, activation: Optional[str] = None) -> int:
    for index in range(after, len(records)):
        step, payload = _step(records[index])
        if step == "Event" and payload.get("name") == name and (
                activation is None or _phase(records[index])["activation"]["activation_id"] == activation):
            return index
    raise ValueError(f"no {name} event after {after}")


def _end(records, role: str, outcome: str, after: int) -> int:
    for index, record in enumerate(records):
        if index < after:
            continue
        phase = _phase(record)
        if (phase and phase["activation"]["role"] == role and phase["step"]["$tag"] == "End"
                and phase["step"]["payload"]["outcome"]["$tag"] == outcome):
            return index
    raise ValueError(f"no {role} End {outcome} after {after}")


def _start(records, index: int) -> int:
    """Index of the Start record of the activation that wrote record ``index``."""
    activation = _phase(records[index])["activation"]
    key = (activation["run_id"], activation["activation_id"])
    for i in range(index, -1, -1):
        phase = _phase(records[i])
        if (phase and phase["step"]["$tag"] == "Start"
                and (phase["activation"]["run_id"], phase["activation"]["activation_id"]) == key):
            return i
    raise ValueError(f"record {index} has no Start")


# ---------------------------------------------------------------------------
# Edits
# ---------------------------------------------------------------------------

def _edit_versions(records, operations: Mapping[int, Callable[[Dict[str, Any]], None]]):
    """Apply payload edits to the Knowledge records at the given indices."""
    out = copy.deepcopy(list(records))
    for index, operation in operations.items():
        operation(out[index]["payload"]["version"]["value"]["payload"])
    return out


def _some(value):
    return {"$tag": "Some", "payload": value}


def _edit_entropy_series(records, changes: Mapping[str, float]):
    """Change Detections samples by frame path; rebuild every history and mean.

    v2 Knowledge carries no cycle_id outside EntropyHistory, so samples are
    keyed by frame path (EntropyHistory.frame_paths lines up with values), and
    a RunningAvgEntropy version belongs to the EntropyHistory version written
    by the same Analysis activation.
    """
    operations: Dict[int, Callable] = {}
    for index, payload in _versions(records, "Detections"):
        if payload.get("frame_path") in changes:
            value = changes[payload["frame_path"]]
            operations[index] = lambda p, value=value: p.__setitem__("screw_entropy", _some(value))
    if len(operations) != len(changes):
        raise ValueError(f"matched {len(operations)} Detections for {len(changes)} samples")
    average_for_writer: Dict[str, float] = {}
    for index, payload in _versions(records, "EntropyHistory"):
        paths, values = payload.get("frame_paths", []), payload.get("values", [])
        if len(paths) != len(values):
            raise ValueError(f"history at {index} has misaligned frame_paths and values")
        adjusted = [changes.get(path, value) for path, value in zip(paths, values)]
        if adjusted:
            average_for_writer[_writer(records[index])] = sum(adjusted) / len(adjusted)
        if adjusted != values:
            operations[index] = lambda p, adjusted=adjusted: p.__setitem__("values", adjusted)
    for index, payload in _versions(records, "RunningAvgEntropy"):
        current = payload.get("value")
        writer = _writer(records[index])
        if isinstance(current, dict) and current.get("$tag") == "Some" and writer in average_for_writer:
            average = average_for_writer[writer]
            if current["payload"] != average:
                operations[index] = lambda p, average=average: p.__setitem__("value", _some(average))
    return _edit_versions(records, operations)


def _edit_late_response(records, cycle: int, delay: float = DEADLINE_DELAY):
    monitor = _monitor_activation(records, cycle)
    target = _event(records, "observation_recorded", activation=monitor)
    start = _start(records, target)
    new_target = _time(records[start]) + delay
    delta = new_target - _time(records[target])
    if delta <= 5.0:
        raise ValueError(f"response shift is only {delta:.6f}s")
    out = copy.deepcopy(list(records))
    for record in out[target:]:
        record["payload"]["arrival"]["journal_time"] = _time(record) + delta
    times = [_time(r) for r in out]
    if any(a > b for a, b in zip(times, times[1:])):
        raise ValueError("late-response edit broke nondecreasing journal admission time")
    return out, delta, target, start


def _recovery_target(records):
    """The ten fresh adaptive samples of the deployed model after the swap."""
    executed = _event(records, "plan_executed")
    command = [p for i, p in _versions(records, "ActionCommand") if i < executed][-1]
    model = command["effect_model_id"]
    model = model.get("payload") if isinstance(model, dict) else model
    qualifying: List[Tuple[int, str]] = []
    latest_detection = None
    for index, record in enumerate(records):
        if record.get("$tag") == "Knowledge" and record["payload"]["version"]["value"]["$tag"] == "Detections":
            latest_detection = record["payload"]["version"]["value"]["payload"]
        if index <= executed:
            continue
        step, payload = _step(record)
        if step == "Event" and payload.get("name") == "cycle_completed":
            entropy = latest_detection.get("screw_entropy")
            entropy = entropy.get("payload") if isinstance(entropy, dict) else entropy
            if (latest_detection.get("adaptive_cycle") and latest_detection.get("model_id") == model
                    and isinstance(entropy, (int, float)) and 0.0 <= entropy <= 1.0):
                qualifying.append((index, latest_detection["frame_path"]))
                if len(qualifying) == 10:
                    break
    if len(qualifying) != 10:
        raise ValueError(f"expected ten fresh deployed-model samples; found {len(qualifying)}")
    return executed, qualifying[-1][0], [path for _, path in qualifying]


def _first_difference(base, other) -> Optional[int]:
    for index, (a, b) in enumerate(zip(base, other)):
        if a != b:
            return index + 1
    return None


# ---------------------------------------------------------------------------
# Generation
# ---------------------------------------------------------------------------

def _write(path: pathlib.Path, records) -> str:
    data = b"".join(_encode(r) + b"\n" for r in records)
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


def _records_per_cycle(records) -> Dict[str, Any]:
    starts = [i for i, r in enumerate(records)
              if _step(r)[0] == "Start" and _phase(r)["activation"]["role"] == "Monitor"]
    healthy = [b - a for a, b in zip(starts, starts[1:])][12:28]  # cycles 13..29
    return {"healthy_steady": sum(healthy) / len(healthy),
            "nominal_overall": len(records) / len(starts),
            "cycles": len(starts),
            "basis": "Monitor-Start to Monitor-Start over healthy cycles 13-29"}


def _git(path: pathlib.Path) -> Optional[str]:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=path,
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def source_hashes():
    import importlib
    for name in ('rpclpy', 'rpclpy.rpio_observation'):
        package = importlib.import_module(name)
        loaded = pathlib.Path(package.__file__).resolve().parent
        if not loaded.is_relative_to(RPIO):
            raise RuntimeError(f'{name} imported from {loaded}, not selected RPIO checkout; set PYTHONPATH')
    files=[pathlib.Path(__file__).resolve(), ARTIFACT_ROOT/'experiments/common/actual_workload.py', CASE_STUDY/'simulation.py']
    for directory in (CASE_STUDY/'managing_system', CASE_STUDY/'managed_system', RPIO/'rpclpy'):
        files.extend(p for p in directory.rglob('*') if p.suffix in ('.py','.json','.yaml'))
    return {str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(set(files))}


def generate(out: pathlib.Path, long_cycles: Optional[int] = None) -> Dict[str, Any]:
    out = pathlib.Path(out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    captured_sources = source_hashes()
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        journal, facts = record_v2(pilot_entropy, TICKS)
    base = [json.loads(line) for line in journal.splitlines()]
    if any(r.get("schema_version") != 2 for r in base):
        raise ValueError("producer emitted a non-v2 record")
    if facts["core_swaps"] != [2]:
        raise ValueError(f"expected exactly one swap to model 2, got {facts['core_swaps']}")
    nominal_sha = _write(out / "nominal.jsonl", base)

    # uncertainty: cycle-50 Detections.screw_entropy = 1.125, history/mean rebuilt.
    det_index, det = _detection_for_cycle(base, UNCERTAINTY_CYCLE)
    uncertainty = _edit_entropy_series(base, {det["frame_path"]: 1.125})
    uncertainty_target = _write_citing(base, _gws(base[det_index]))

    # model: cycle-50 Detections and same-cycle history report model 1 after the swap to 2.
    det_index, det = _detection_for_cycle(base, MODEL_CYCLE)
    ops = {det_index: lambda p: p.__setitem__("model_id", 1)}
    for index, payload in _versions(base, "EntropyHistory"):
        if _writer(base[index]) == _writer(base[det_index]):
            ops[index] = lambda p: p.__setitem__("model_id", _some(1))
    if len(ops) != 2:
        raise ValueError("cycle-50 Detections has no same-activation EntropyHistory")
    model = _edit_versions(base, ops)
    model_target = _event(base, "detection_completed", after=det_index)

    # acceptance: the accepted LegitResult says evidence_complete=false.
    legit_index = next(i for i, p in _versions(base, "LegitResult") if p.get("is_legit"))
    acceptance = _edit_versions(base, {legit_index: lambda p: p.__setitem__("evidence_complete", False)})
    acceptance_target = _event(base, "plan_validated", after=legit_index)

    # effect: the applied ActionCommand records effect_acknowledged=false.
    command_index = next(i for i, _ in _versions(base, "ActionCommand"))
    effect = _edit_versions(base, {command_index: lambda p: p.__setitem__("effect_acknowledged", False)})
    effect_target = _event(base, "plan_executed", after=command_index)

    # deadline: cycle-50 observation_recorded 5.125 s after its Monitor Start.
    deadline, deadline_delta, deadline_target, deadline_start = _edit_late_response(
        base, DEADLINE_CYCLE)

    # recovery: the last four of the ten fresh post-swap samples are 0.8.
    recovery_exec, recovery_target, recovery_cycles = _recovery_target(base)
    selected = recovery_cycles[-RECOVERY_EDITED_SAMPLES:]
    recovery = _edit_entropy_series(base, {cid: RECOVERY_VALUE for cid in selected})

    faults = {"uncertainty": uncertainty, "model": model, "acceptance": acceptance,
              "effect": effect, "deadline": deadline, "recovery": recovery}
    targets = {"uncertainty": uncertainty_target, "model": model_target,
               "acceptance": acceptance_target, "effect": effect_target,
               "deadline": deadline_target, "recovery": recovery_target}
    descriptions = {
        "uncertainty": f"Cycle {UNCERTAINTY_CYCLE} Detections.screw_entropy is 1.125; its EntropyHistory and RunningAvgEntropy versions are rebuilt. Decisive record: the Analysis Write naming that Detections version.",
        "model": f"Cycle {MODEL_CYCLE} Detections.model_id is 1 after deployment of model 2, as is the same-cycle EntropyHistory.model_id. Decisive record: that cycle's detection_completed Event.",
        "acceptance": "The accepted LegitResult says evidence_complete=false. Decisive record: the plan_validated Event naming it.",
        "effect": "The applied ActionCommand records effect_acknowledged=false. Decisive record: the plan_executed Event naming it.",
        "deadline": f"Cycle {DEADLINE_CYCLE} observation_recorded is {DEADLINE_DELAY} s after its Monitor Start; that record and the whole suffix are shifted by the same interval.",
        "recovery": f"The last {RECOVERY_EDITED_SAMPLES} of the ten fresh post-deployment samples are {RECOVERY_VALUE} (window mean 0.38 > 0.35); every history and mean is rebuilt. Decisive record: the tenth sample's cycle_completed Event.",
    }
    cases = []
    records = {"nominal": len(base), "faults": {}}
    hashes = {"nominal.jsonl": nominal_sha}
    for name in CASES:
        fault_file = f"{name}-fault.jsonl"
        hashes[fault_file] = _write(out / fault_file, faults[name])
        records["faults"][name] = len(faults[name])
        target = targets[name] + 1  # 1-based admission position (the file's line number)
        cases.append({
            "name": name, "finding": FINDINGS[name], "v3_finding": V3_FINDINGS[name],
            "first_mutation_seq": _first_difference(base, faults[name]),
            "fault": {"file": fault_file, "target_seq": target},
            "control": {"file": "nominal.jsonl", "target_seq": target},
        })
    case_study_rev = _git(CASE_STUDY)
    manifest = {
        "schema_version": 2, "version": 2,
        "nominal": {"file": "nominal.jsonl"},
        "records_per_cycle": _records_per_cycle(base),
        "records": records,
        "journal_clock": "classic-journal",
        "seq": "1-based canonical file processing position; no global source-sequence identity is carried by v2 records",
        "clock_domain": "matched synthetic replay; original producer physical clock retained in producer.facts.trial.journal_clock",
        "cases": cases,
        "producer": {
            "case_study": str(CASE_STUDY), "case_study_revision": case_study_rev,
            "path": "latest managing_system callbacks + generic RPIO classic reference journal over LocalBus",
            "generator": "workloads.py", "facts": facts, "rpio_revision": _git(RPIO), "source_files_sha256": captured_sources,
        },
    }
    if long_cycles:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            long_journal, long_facts = record_v2(healthy_entropy, long_cycles)
        long_data = long_journal.encode()
        (out / "long-healthy.jsonl").write_bytes(long_data)
        count = long_journal.count("\n")
        manifest["steady"] = {
            "file": "long-healthy.jsonl", "records": count, "cycles": long_cycles,
            "sha256": hashlib.sha256(long_data).hexdigest(), "gitignored": True,
            "records_per_cycle": count / long_cycles,
            "scenario": "model 1 at 0.2 every cycle; no anomaly or adaptation",
            "command": f"python evaluation/experiments/latency-v2-basis-20261012/workloads.py RUN/fixtures --long-cycles {long_cycles}",
            "facts": long_facts,
        }
    if source_hashes() != captured_sources:
        raise RuntimeError("capture source changed; discard this attempt and use a fresh directory")
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    provenance = {
        "source": {"file": "nominal.jsonl", "sha256": nominal_sha, "records": len(base),
                   "case_study_revision": case_study_rev},
        "files_sha256": hashes,
        "cases": {name: {"target_seq": targets[name] + 1, "target_index": targets[name],
                         "first_mutation_seq": _first_difference(base, faults[name]),
                         "description": descriptions[name]} for name in CASES},
        "recovery": {"execute_seq": recovery_exec + 1, "qualifying_frames": recovery_cycles,
                     "modified_frames": selected},
        "deadline": {"delay_seconds": DEADLINE_DELAY, "suffix_shift_seconds": deadline_delta,
                     "request_seq": deadline_start + 1},
        "fixture_integrity": {
            "all_faults_same_record_count": all(len(f) == len(base) for f in faults.values()),
            "all_faults_schema_v2": all(all(r.get("schema_version") == 2 for r in f) for f in faults.values()),
            "journal_time_nondecreasing": all(
                all(_time(a) <= _time(b) for a, b in zip(f, f[1:])) for f in [base, *faults.values()]),
        },
    }
    (out / "fixture-provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")
    return manifest


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("out", type=pathlib.Path)
    parser.add_argument("--long-cycles", type=int, default=None,
                        help="also record the long healthy capture with this many sensor ticks")
    args = parser.parse_args(argv)
    manifest = generate(args.out, args.long_cycles)
    print(json.dumps({"records": manifest["records"], "records_per_cycle": manifest["records_per_cycle"],
                      "steady": manifest.get("steady", {}).get("records"),
                      "targets": {c["name"]: c["fault"]["target_seq"] for c in manifest["cases"]}},
                     indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
