#!/usr/bin/env python3
"""Mechanical coverage verification of the full-catalogue run (stdlib only).

Checks replays, report tallies, frozen hashes, protocol checker identity,
captures and mutants, then writes a JSON summary.
"""
import hashlib
import json
import os
import re
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
R = os.path.join(_HERE, "run")
OUT = os.path.join(_HERE, "coverage-check.json")
# Usage: verify_coverage.py [RUN] [OUT]
if len(sys.argv) > 1:
    R = sys.argv[1]
if len(sys.argv) > 2:
    OUT = sys.argv[2]
EXPECTED_CHECKER_SHA = "8b3ba8509aa694fc23be58ecec9424d1635d76def032e945c1b20b35f7efd1e8"
EXPECTED_TALLY = {"detected": 64, "missed": 6, "invalid": 0,
                  "source-runtime-failure": 0, "inconclusive": 0, "excluded": 0}
EXPECTED_ROOT_ROWS = {  # paper-evaluated strengthened root
    "strengthened": {"detected": 64, "missed": 3, "invalid": 0,
                     "source-runtime-failure": 0, "inconclusive": 0,
                     "excluded": 0, "not-applicable-root": 3},
}
OUTCOME_KEYS = ["detected", "missed", "invalid", "source-runtime-failure",
                "inconclusive", "excluded", "not-applicable-root"]


def load(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def count_lines(path):
    n = 0
    last = b""
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            n += chunk.count(b"\n")
            last = chunk[-1:]
    if last and last != b"\n":
        n += 1
    return n


def md_section(text, header):
    m = re.search(r"^## " + re.escape(header) + r"\s*$(.*?)(?=^## |\Z)",
                  text, re.S | re.M)
    return m.group(1) if m else ""


def parse_md_numbers(section):
    """First data row of a table whose first cell is a number."""
    for line in section.splitlines():
        if re.match(r"^\|\s*\d+\s*\|", line):
            return [int(c.strip()) for c in line.strip().strip("|").split("|")]
    return None


def main():
    summary = {}
    protocol = load(os.path.join(R, "protocol.json"))
    attribution_root = protocol["attribution_root"]
    scored_roots = ["strengthened"]
    roots = scored_roots + [attribution_root]

    # ---- 1. replays -------------------------------------------------------
    replays_dir = os.path.join(R, "replays")
    replay_ids = sorted(d for d in os.listdir(replays_dir)
                        if os.path.isdir(os.path.join(replays_dir, d)))
    replays_incomplete = []
    outputs_short = []
    replay_journal_mismatches = []
    journal_line_cache = {}
    for rid in replay_ids:
        rdir = os.path.join(replays_dir, rid)
        rpath = os.path.join(rdir, "replay.json")
        if not os.path.isfile(rpath):
            replays_incomplete.append({"replay": rid, "problem": "no replay.json"})
            continue
        rep = load(rpath)
        results = rep.get("results", {})
        inp_path = os.path.join(rdir, "input.json")
        journal_path = rep.get("journal")
        if os.path.isfile(inp_path):
            files = load(inp_path).get("sources", {}).get("journal", {}).get("files", [])
            if files:
                journal_path = files[0]
        n_journal = None
        if journal_path and os.path.isfile(journal_path):
            if journal_path not in journal_line_cache:
                journal_line_cache[journal_path] = (count_lines(journal_path),
                                                    sha256_file(journal_path))
            n_journal, j_sha = journal_line_cache[journal_path]
        else:
            replay_journal_mismatches.append(
                {"replay": rid, "problem": f"journal missing: {journal_path}"})
        expected = n_journal if n_journal is not None else rep.get("records")
        if rep.get("records") != expected:
            replay_journal_mismatches.append(
                {"replay": rid, "problem": f"replay.records={rep.get('records')} "
                                           f"journal_lines={n_journal}"})
        for root in roots:
            if root not in results:
                replays_incomplete.append({"replay": rid, "root": root,
                                           "problem": "root missing from replay.json"})
                continue
            r = results[root]
            if r.get("status") != "complete":
                replays_incomplete.append({"replay": rid, "root": root,
                                           "status": r.get("status")})
            rows = r.get("output_rows") or {}
            for out in r.get("expected_outputs", []):
                if out not in rows:
                    outputs_short.append({"replay": rid, "root": root, "output": out,
                                          "rows": None, "expected": expected,
                                          "problem": "output missing"})
            for out, n in rows.items():
                if expected is None or n != expected:
                    outputs_short.append({"replay": rid, "root": root, "output": out,
                                          "rows": n, "expected": expected})
            for cc in r.get("capture_checks", []):
                if n_journal is not None and (cc.get("records") != n_journal
                                              or cc.get("sha256") != j_sha):
                    replay_journal_mismatches.append(
                        {"replay": rid, "root": root,
                         "problem": "capture_check records/sha differ from journal"})
    summary["replays_checked"] = len(replay_ids)
    summary["replays_incomplete"] = replays_incomplete
    summary["outputs_short"] = outputs_short
    summary["replay_journal_mismatches"] = replay_journal_mismatches

    # ---- 2. tally --------------------------------------------------------
    results_json = load(os.path.join(R, "report", "results.json"))
    md = open(os.path.join(R, "report", "results.md"), encoding="utf-8").read()
    tally_mismatches = []

    def bucket(o):
        return "missed" if o in ("missed", "not-applicable-root") else o

    class_tally = {k: 0 for k in EXPECTED_TALLY}
    root_tally = {r: {k: 0 for k in OUTCOME_KEYS} for r in scored_roots}
    classes = results_json["classes"]
    for c in classes:
        prim = [x for x in c["cases"] if x["case"] == c["primary"]]
        if len(prim) != 1:
            tally_mismatches.append(f"{c['fault_class']}: primary case not unique")
            continue
        so = prim[0]["outcomes"]["strengthened"]["outcome"]
        if so != c["roots"].get("strengthened"):
            tally_mismatches.append(f"{c['fault_class']}: primary strengthened "
                                    f"{so} != roots.strengthened {c['roots'].get('strengthened')}")
        b = bucket(so)
        if b in class_tally:
            class_tally[b] += 1
        else:
            tally_mismatches.append(f"{c['fault_class']}: unknown outcome {so}")
        for root in root_tally:
            o = c["roots"].get(root)
            if o in root_tally[root]:
                root_tally[root][o] += 1
            else:
                tally_mismatches.append(f"{c['fault_class']}: unknown {root} outcome {o}")
    if len(classes) != 70:
        tally_mismatches.append(f"class count {len(classes)} != 70")

    # compare with results.md class-outcome table
    md_class = parse_md_numbers(md_section(md, "Class outcomes (primary case on strengthened)"))
    if md_class is None:
        tally_mismatches.append("could not parse results.md class outcomes table")
    else:
        names = ["detected", "missed", "invalid", "source-runtime-failure",
                 "inconclusive", "excluded"]
        for name, val in zip(names, md_class):
            if val != class_tally[name]:
                tally_mismatches.append(f"class {name}: recomputed {class_tally[name]} "
                                        f"vs results.md {val}")
            if val != EXPECTED_TALLY[name]:
                tally_mismatches.append(f"class {name}: expected {EXPECTED_TALLY[name]} "
                                        f"vs results.md {val}")
    for name in EXPECTED_TALLY:
        if class_tally[name] != EXPECTED_TALLY[name]:
            tally_mismatches.append(f"recomputed {name}={class_tally[name]}, "
                                    f"spec expects {EXPECTED_TALLY[name]}")

    # per-root totals: results.md vs recomputed vs results.json totals
    md_roots = md_section(md, "Per-root totals (raw primary outcome; `not-applicable-root` = not expressible, reported separately, a non-detection)")
    parsed_rows = {}
    for line in md_roots.splitlines():
        m = re.match(r"^\|\s*([\w-]+)\s*\|(.*)$", line)
        if m and m.group(1) in EXPECTED_ROOT_ROWS:
            parsed_rows[m.group(1)] = [int(x.strip()) for x in m.group(2).strip().strip("|").split("|")]
    for root in scored_roots:
        if root not in parsed_rows:
            tally_mismatches.append(f"per-root row {root} missing in results.md")
            continue
        row = dict(zip(["detected", "missed", "invalid", "source-runtime-failure",
                        "inconclusive", "excluded", "not-applicable-root"],
                       parsed_rows[root]))
        for k in OUTCOME_KEYS:
            if row[k] != root_tally[root][k]:
                tally_mismatches.append(f"per-root {root} {k}: recomputed "
                                        f"{root_tally[root][k]} vs results.md {row[k]}")
        for k, v in EXPECTED_ROOT_ROWS[root].items():
            if row.get(k) != v:
                tally_mismatches.append(f"per-root {root} {k}: spec {v} vs results.md {row.get(k)}")
        jt = results_json.get("totals", {}).get(root, {})
        for k in OUTCOME_KEYS:
            if jt.get(k, 0) != root_tally[root][k]:
                tally_mismatches.append(f"results.json totals {root} {k}={jt.get(k)} "
                                        f"!= recomputed {root_tally[root][k]}")
    gt = results_json.get("class_totals_strengthened", {})
    for k in EXPECTED_TALLY:
        if gt.get(k) != class_tally[k]:
            tally_mismatches.append(f"results.json class_totals_strengthened {k}={gt.get(k)} "
                                    f"!= recomputed {class_tally[k]}")
    summary["tally_recomputed"] = class_tally
    summary["tally_matches"] = not tally_mismatches
    summary["tally_mismatches"] = tally_mismatches

    # ---- 3. frozen hashes and checker ------------------------------------
    frozen_dir = os.path.join(R, "frozen")
    hashes = load(os.path.join(frozen_dir, "hashes.json"))
    frozen_mismatches = []
    for rel, expected in hashes["files"].items():
        p = os.path.join(frozen_dir, rel)
        if not os.path.isfile(p):
            frozen_mismatches.append({"file": rel, "problem": "missing"})
            continue
        got = sha256_file(p)
        if got != expected:
            frozen_mismatches.append({"file": rel, "expected": expected, "got": got})
    summary["frozen_files_checked"] = len(hashes["files"])
    summary["frozen_hashes_ok"] = not frozen_mismatches
    summary["frozen_mismatches"] = frozen_mismatches

    checker_path = os.path.join(frozen_dir, "checker", "trustworthiness_checker")
    checker_file_sha = sha256_file(checker_path) if os.path.isfile(checker_path) else None
    protocol_checker_sha = protocol.get("checker", {}).get("sha256")
    summary["checker_protocol_sha256"] = protocol_checker_sha
    summary["checker_frozen_file_sha256"] = checker_file_sha
    summary["checker_sha_ok"] = (bool(protocol_checker_sha) and protocol_checker_sha == checker_file_sha)

    # ---- 4. captures and mutants -----------------------------------------
    cap_root = os.path.join(R, "captures")
    capture_dirs = sorted(d for d in os.listdir(cap_root)
                          if os.path.isdir(os.path.join(cap_root, d)))
    capture_mismatches = []
    checked = 0
    for cd in capture_dirs:
        cdir = os.path.join(cap_root, cd)
        trial_p = os.path.join(cdir, "trial.json")
        journal_p = os.path.join(cdir, "journal.jsonl")
        if not os.path.isfile(trial_p):
            capture_mismatches.append({"capture": cd, "problem": "no trial.json"})
            continue
        if not os.path.isfile(journal_p):
            capture_mismatches.append({"capture": cd, "problem": "no journal.jsonl"})
            continue
        checked += 1
        trial = load(trial_p)
        j_sha = sha256_file(journal_p)
        j_n = count_lines(journal_p)
        if trial.get("sha256") != j_sha:
            capture_mismatches.append({"capture": cd, "problem": "trial sha256 != journal sha256",
                                       "trial": trial.get("sha256"), "journal": j_sha})
        if trial.get("record_count") != j_n:
            capture_mismatches.append({"capture": cd, "problem": "trial record_count != journal lines",
                                       "trial": trial.get("record_count"), "journal_lines": j_n})
        cc_p = os.path.join(cdir, "capture-check.json")
        if os.path.isfile(cc_p):
            cc = load(cc_p)
            if not cc.get("ok") or cc.get("sha256") != j_sha or cc.get("records") != j_n:
                capture_mismatches.append({"capture": cd, "problem": "capture-check.json disagrees",
                                           "capture_check": cc})
    summary["captures_checked"] = checked
    summary["captures_total_dirs"] = len(capture_dirs)
    summary["capture_mismatches"] = capture_mismatches

    mutants_dir = os.path.join(R, "mutants")
    mutant_dirs = sorted(d for d in os.listdir(mutants_dir)
                         if os.path.isdir(os.path.join(mutants_dir, d)))
    summary["mutants_count"] = len(mutant_dirs)

    summary["attribution_root"] = attribution_root
    summary["replays_all_complete"] = not replays_incomplete and not outputs_short
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)
        fh.write("\n")
    print(json.dumps(summary, indent=2))
    verified = all(summary[key] is True for key in (
        "tally_matches", "frozen_hashes_ok", "checker_sha_ok", "replays_all_complete"
    ))
    return int(not verified or bool(capture_mismatches or summary["replay_journal_mismatches"]))


if __name__ == "__main__":
    sys.exit(main())
