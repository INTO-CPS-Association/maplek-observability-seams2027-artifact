#!/usr/bin/env python3
"""Compare retained experiment evidence with the recorded artifact results."""

import hashlib
import json
import re
import sys
from collections import Counter
from pathlib import Path

p = Path(sys.argv[1])
checks = []


def check(name, actual, expected):
    checks.append(actual == expected)
    print(
        f"{'PASS' if checks[-1] else 'FAIL':4}  {name:36} {actual!s:24} expected {expected}"
    )


def read(path):
    try:
        return path.read_text()
    except OSError:
        return ""


def data(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


for name in ("analyse", "pytest", "rq1", "rq2", "rq3"):
    check(name + " command exit", read(p / (name + ".exit")).strip(), "0")
check(
    "frozen paper metrics",
    "All 52 recomputed paper metrics agree" in read(p / "analyse.log"),
    True,
)
test = read(p / "pytest.log")
check(
    "case-study pytest",
    bool(re.search(r"\b(?:28 passed, 1 skipped|29 passed)\b", test)),
    True,
)
cov = data(p / "rq1/coverage-check.json")
for key, expected in [
    ("captures_checked", 54),
    ("captures_total_dirs", 54),
    ("mutants_count", 77),
    ("replays_checked", 129),
    ("replays_all_complete", True),
    ("tally_matches", True),
    ("frozen_hashes_ok", True),
    ("checker_sha_ok", True),
    ("capture_mismatches", []),
    ("replay_journal_mismatches", []),
]:
    check("RQ1 " + key, cov.get(key), expected)
r = data(p / "rq1/report/results.json")
classes = r.get("classes", [])
check(
    "RQ1 primary detected / classes",
    (sum(c.get("primary_outcome") == "detected" for c in classes), len(classes)),
    (64, 70),
)
variants = [
    x for c in classes for x in c.get("cases", []) if x.get("role") == "variant"
]
check(
    "RQ1 variants detected / total",
    (
        sum(
            (x.get("outcomes") or {}).get("strengthened", {}).get("outcome")
            == "detected"
            for x in variants
        ),
        len(variants),
    ),
    (34, 49),
)
controls = r.get("controls_and_discriminators", [])
check(
    "RQ1 controls / total",
    (
        sum(
            (x.get("outcomes") or {}).get("strengthened", {}).get("outcome")
            == "control"
            for x in controls
        ),
        len(controls),
    ),
    (13, 13),
)


# Inspect the paired replay for every credited primary and variant.
def quiet_control(case):
    outcome = case["outcomes"]["strengthened"]
    reference = case["reference"]
    key = hashlib.sha256(
        f"{reference['journal_sha256']}\n{reference['clock']}".encode()
    ).hexdigest()[:24]
    replay = data(p / "rq1/replays" / key / "replay.json")["results"]
    name = outcome["credit"]["name"]
    root = replay["strengthened"]
    if root["status"] != "complete" or name not in root["expected_outputs"]:
        return False
    rows = set(root["findings"].get(name, []))
    if case["attribution"]:
        attribution = replay["strengthened-attribution"]
        if attribution["status"] != "complete":
            return False
        for prop in case["attribution"]:
            if prop not in attribution["expected_outputs"]:
                return False
            rows.update(attribution["findings"].get(prop, []))
    if case["mechanism"] == "journal-edit":
        certificate = data(p / "rq1/mutants" / case["case"] / "certificate.json")
        # Inserted records have no baseline counterpart.
        row = outcome["credit"]["row"]
        mapping = certificate["index_map"]
        return len(mapping) == reference["records"] and all(
            new != row or old not in rows for old, new in enumerate(mapping)
        )
    window = outcome["control_window"]
    if (
        not window["covered"]
        or not 0 <= window["start"] <= window["end"] < reference["records"]
    ):
        return False
    return not any(window["start"] <= row <= window["end"] for row in rows)


try:
    records = [
        json.loads(line) for line in (p / "rq1/results.jsonl").read_text().splitlines()
    ]
    detected = [
        c for c in records if c["outcomes"]["strengthened"]["outcome"] == "detected"
    ]
    quiet = sum(quiet_control(c) for c in detected)
    check("RQ1 quiet aligned controls / credits", (quiet, len(detected)), (98, 98))
except (OSError, KeyError, ValueError, TypeError) as error:
    check("RQ1 aligned control evidence", str(error), "complete")
log = read(p / "rq1.log")
check(
    "RQ1 agreeing detected credits",
    bool(
        re.search(
            r"scorer detected 64; recomputed detected 64; agreeing detected credits 64\b",
            log,
        )
    ),
    True,
)
check("RQ1 agreeing primary outcomes", "outcomes recomputed: 70/70 agree" in log, True)
# Derive denominators from this run's schedule and verify its quick matrix.
schedule = data(p / "rq2/schedule.json")
planned = schedule.get("planned_trials", [])
indices = schedule.get("execution_trial_indices", [])
by_index = {x.get("trial_index"): x for x in planned}
check("RQ2 unique scheduled indices", len(by_index), len(planned))
check(
    "RQ2 selected complete schedule", indices, [x.get("trial_index") for x in planned]
)
selected = [by_index[i] for i in indices if i in by_index]
roles = Counter(x.get("role") for x in selected)
cells = Counter((x.get("case"), x.get("rate_hz"), x.get("role")) for x in selected)
names = {x.get("case") for x in selected}
expected_rates = {256, 512, 1024}
expected_cells = {
    (n, rate, role)
    for n in names
    for rate in expected_rates
    for role in ("warmup", "control", "measurement")
}
check("RQ2 quick witness count", len(names), 6)
check(
    "RQ2 quick schedule matrix",
    cells == Counter({cell: 1 for cell in expected_cells}),
    True,
)
check("RQ2 quick schedule nonempty", bool(selected), True)
c = data(p / "rq2/completion.json")
for k, v in [
    ("selected_schedule_trials", len(selected)),
    ("executed_trials", len(selected)),
    ("schedule_complete", True),
    ("remaining_selected_trials", 0),
    ("expected_measurements_selected", roles["measurement"]),
    ("measurements_executed", roles["measurement"]),
    ("valid_measurements", roles["measurement"]),
    ("controls_executed", roles["control"]),
    ("controls_quiet", roles["control"]),
    ("warmups_executed", roles["warmup"]),
    ("warmups_quiet", roles["warmup"]),
    ("trace_incomplete", 0),
    ("trial_errors", 0),
    ("invalid_measurements", 0),
    ("fatal_error", None),
]:
    check("RQ2 " + k, c.get(k, "<missing>"), v)
protocol = data(p / "rq2/protocol.json")
version = str(
    protocol.get("observed_affinities", {}).get("redis", {}).get("redis_version", "")
)
check("RQ2 Redis major version", version.split(".")[0], "7")
trials = []
try:
    trials = [
        json.loads(line)
        for line in (p / "rq2/trials.jsonl").read_text().splitlines()
        if line.strip()
    ]
except (OSError, ValueError):
    pass
check(
    "RQ2 complete trials",
    (sum(x.get("status") == "complete" for x in trials), len(trials)),
    (len(selected), len(selected)),
)
fields = ("trial_index", "case", "rate_hz", "role", "replicate")
check(
    "RQ2 trials match schedule",
    Counter(tuple(x.get(k) for k in fields) for x in trials)
    == Counter(tuple(x.get(k) for k in fields) for x in selected),
    True,
)
summary = data(p / "rq2/summary.json")
witnesses = summary.get("by_witness", {})
expected_witnesses = Counter(
    x.get("case") for x in selected if x.get("role") == "measurement"
)
check(
    "RQ2 valid findings per witness",
    {k: (v.get("valid"), v.get("expected")) for k, v in witnesses.items()},
    {k: (v, v) for k, v in expected_witnesses.items()},
)
rates = summary.get("by_rate_hz", {})
expected_by_rate = Counter(
    str(x.get("rate_hz")) for x in selected if x.get("role") == "measurement"
)
check(
    "RQ2 valid findings per rate",
    {k: (v.get("valid"), v.get("expected")) for k, v in rates.items()},
    {k: (v, v) for k, v in expected_by_rate.items()},
)
print("\nRQ2 measured latency (milliseconds; descriptive, not a pass/fail threshold):")
for rate, value in sorted(rates.items(), key=lambda item: int(item[0])):
    print(
        f"  {rate} records/s: median {value.get('median_ms')}, p95 {value.get('p95_nearest_rank_ms')}, max {value.get('max_ms')}"
    )
s = data(p / "rq3/summary.json")
for k, v in [
    ("cases", 25),
    ("paired_replays", 187),
    ("dispositions", {"detected": 13, "quiet-control": 4, "source-rejection": 8}),
]:
    check("RQ3 " + k, s.get(k), v)
# Each retained view exists only after its complete row-by-row reference comparison succeeds.
rows = []
try:
    rows = [
        json.loads(line)
        for line in (p / "rq3/results.jsonl").read_text().splitlines()
        if line.strip()
    ]
except (OSError, ValueError):
    pass
views = {v for row in rows for v in row.get("views", {})}
check("RQ3 distinct views", len(views), 11)
check(
    "RQ3 retained agreeing views", sum(len(row.get("views", {})) for row in rows), 187
)
print(f"\nEvidence retained in {p}")
sys.exit(0 if all(checks) else 1)
