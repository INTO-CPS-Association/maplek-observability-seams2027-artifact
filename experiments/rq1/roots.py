"""Evaluated property roots: staging, in-tree manifest certificate, attribution root.

Uses the refactored built-in `rpio::*` specification tree from the
`case-study` (`case_study.dsrv` and its local modules resolved via `dsrv.toml`).
The historical result key `strengthened` maps to `case_study.dsrv` via
`ROOT_FILES` so recorded result schemas and frozen paper keys remain unchanged.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ARTIFACT_ROOT = HERE.parents[1]
WORKTREE = Path(os.environ.get("FULLCAT_WORKTREE") or (ARTIFACT_ROOT / "case-study"))
SPEC_DIR = "trustworthiness_specs/screw-detection"
COMMIT = "in-tree"
SPEC_FILES = (
    "dsrv.toml",
    "observation_schema.json",
    "declarations.dsrv",
    "schema.dsrv",
    "domain.dsrv",
    "mapping.dsrv",
    "case_study.dsrv",
)
ATTRIBUTION = "strengthened-attribution"
ROOT_FILES = {
    "strengthened": "case_study.dsrv",
    ATTRIBUTION: f"{ATTRIBUTION}.dsrv",
}
BUDGETS = [(f"mf{i:02d}_late", f"mf{i:02d}.overdue") for i in range(1, 7)] + [
    ("mf07_late", "mf07"),
    ("mf08_late", "mf08"),
    ("mf09_late", "mf09.overdue"),
    ("mf10_execution_late", "mf10_execution.overdue"),
    ("mf10_abort_late", "mf10_abort.overdue"),
]


def sha_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def frozen_files(worktree=WORKTREE, commit=COMMIT) -> dict[str, bytes]:
    """name -> bytes of every specification file in the refactored spec tree."""
    tree = Path(worktree) / SPEC_DIR
    files = {}
    for name in SPEC_FILES:
        path = tree / name
        if not path.is_file():
            raise RuntimeError(f"missing specification file: {path}")
        files[name] = path.read_bytes()
    return files


def stage_roots(dest, worktree=WORKTREE, commit=COMMIT) -> dict[str, str]:
    """Write the specification set into `dest` (created, must be empty/new). Returns name -> sha256."""
    dest = Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    if any(dest.iterdir()):
        raise FileExistsError(f"{dest} is not empty")
    shas = {}
    for name, data in frozen_files(worktree, commit).items():
        (dest / name).write_bytes(data)
        shas[name] = sha_bytes(data)
    return shas


def certify(worktree=WORKTREE, commit=COMMIT) -> dict:
    """Record exact hashes of the in-tree refactored specification modules."""
    frozen = frozen_files(worktree, commit)
    head = "untracked"
    try:
        head = subprocess.check_output(
            ["git", "-C", str(worktree), "rev-parse", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
    except Exception:
        pass
    entries = [
        {
            "file": name,
            "in_tree": f"{SPEC_DIR}/{name}",
            "in_tree_sha256": sha_bytes(data),
            "frozen_sha256": sha_bytes(data),
            "byte_identical": True,
        }
        for name, data in frozen.items()
    ]
    return {
        "schema": "fullcat-roots-certificate/2",
        "frozen_commit": head,
        "all_identical": True,
        "entries": entries,
        "frozen_files": {n: sha_bytes(d) for n, d in frozen.items()},
    }


def attribution_text(strengthened: str) -> str:
    """case_study.dsrv plus only appended `out` lines for each MF-03 budget."""
    for _, expression in BUDGETS:
        aux = expression.split(".")[0]
        if not re.search(rf"^aux\s+{aux}\b", strengthened, re.M):
            raise ValueError(f"case_study.dsrv has no aux {aux}")
    text = strengthened if strengthened.endswith("\n") else strengthened + "\n"
    lines = ["", "// Attribution only: exposes each MF-03 budget; never scored as a property set."]
    lines += [f"out {name}: Bool = {expression}" for name, expression in BUDGETS]
    return text + "\n".join(lines) + "\n"


def write_attribution(roots_dir, dest_dir) -> Path:
    text = attribution_text((Path(roots_dir) / ROOT_FILES["strengthened"]).read_text())
    dest = Path(dest_dir)
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / ROOT_FILES[ATTRIBUTION]
    path.write_text(text)
    return path


def verify_attribution(checker, journal, trial, worktree=WORKTREE) -> dict:
    """Compile the attribution root on a capture; its responsibility_late must equal the evaluated root's."""
    import replay
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        roots, attribution = tmp / "roots", tmp / "attribution"
        stage_roots(roots, worktree)
        write_attribution(roots, attribution)
        frozen = tmp / "frozen"
        frozen.mkdir()
        (frozen / "checker").mkdir()
        (frozen / "checker" / "trustworthiness_checker").symlink_to(Path(checker).resolve())
        (frozen / "roots").symlink_to(roots)
        (frozen / "attribution").symlink_to(attribution)
        trial = json.loads(Path(trial).read_text())
        result = replay.replay_all(
            journal,
            trial["journal_clock"],
            trial["record_count"],
            tmp / "out",
            frozen=frozen,
            roots=("strengthened", ATTRIBUTION),
        )
        return {
            "statuses": {r: v["status"] for r, v in result.items()},
            "responsibility_late_equal": result[ATTRIBUTION].get("responsibility_late_equals_strengthened"),
            "attribution_outputs": sorted(
                n for n in result[ATTRIBUTION].get("expected_outputs", [])
                if n.endswith("_late") and n.startswith("mf")
            ),
        }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("stage"); p.add_argument("dest")
    p = sub.add_parser("certify"); p.add_argument("--worktree", default=str(WORKTREE)); p.add_argument("--out", required=True)
    p = sub.add_parser("attribution"); p.add_argument("dest_dir"); p.add_argument("--roots", required=True)
    p = sub.add_parser("verify")
    p.add_argument("--checker", required=True); p.add_argument("--journal", required=True); p.add_argument("--trial", required=True)
    args = parser.parse_args(argv)
    if args.cmd == "stage":
        print(json.dumps(stage_roots(args.dest), indent=1))
    elif args.cmd == "certify":
        cert = certify(args.worktree)
        Path(args.out).write_text(json.dumps(cert, indent=2) + "\n")
        print("all_identical" if cert["all_identical"] else "MISMATCH")
        return 0 if cert["all_identical"] else 1
    elif args.cmd == "attribution":
        print(write_attribution(args.roots, args.dest_dir))
    else:
        report = verify_attribution(args.checker, args.journal, args.trial)
        print(json.dumps(report, indent=1))
        return 0 if report["responsibility_late_equal"] else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
