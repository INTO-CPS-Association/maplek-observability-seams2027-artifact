"""Frozen-checker replay of one journal over the four evaluated roots and the attribution root.

Statuses: complete, source-integrity-rejected, source-incomplete,
runtime-or-compile-error, timeout, incomplete-output. ``complete`` means exit 0,
every declared ``out`` present at every row 0..N-1, no duplicates. Only complete
replays may earn credit.
"""
from __future__ import annotations
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
import roots as roots_mod

EVALUATED = ('strengthened',)
ATTRIBUTION = 'strengthened-attribution'
ALL_ROOTS = EVALUATED + (ATTRIBUTION,)
FLAGS = ['--runtime', 'dataflow', '--semantics', 'gradual-typed-untimed',
         '--execution-policy', 'synchronous', '--output-stdout']
ROW = re.compile(r'^([A-Za-z_][A-Za-z0-9_]*)\[(\d+)\] = (.*)$')
OUT = re.compile(r'^\s*out\s+([A-Za-z_][A-Za-z0-9_]*)\s*:', re.M)
# Outputs that are never credited to any class (integrity, informational, aggregates).
NEVER_CREDIT = frozenset({
    'journal_invalid', 'journal_incomplete', 'startup_incomplete', 'pending_checks', 'callback_ended',
    'active_activations', 'pending_publications', 'recovery_pending', 'assessing', 'violation', 'warning',
    'ever_violation', 'ever_warning', 'safety_violation', 'conformance_violation'})
REJECTION = 'RPIO observation file `'


def sha(path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def parse(stdout: str):
    rows, duplicates = {}, []
    for line in stdout.splitlines():
        match = ROW.match(line)
        if match:
            name, row, value = match.groups()
            values = rows.setdefault(name, {})
            if int(row) in values:
                duplicates.append([name, int(row)])
            values[int(row)] = value
    return rows, duplicates


def stage(frozen, directory, journal_clock) -> Path:
    """Stage the refactored built-in rpio::* roots + attribution root + dsrv.toml."""
    frozen, staged = Path(frozen), Path(directory) / 'roots'
    shutil.copytree(frozen / 'roots', staged, symlinks=False)
    attribution = frozen / 'attribution' / f'{ATTRIBUTION}.dsrv'
    if attribution.exists():
        shutil.copy2(attribution, staged / attribution.name)
    return staged


def run_root(binary, staged, root, config, directory, expected_records, timeout):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    spec = staged / roots_mod.ROOT_FILES.get(root, f'{root}.dsrv')
    names = set(OUT.findall(spec.read_text()))
    command = [str(binary), str(spec), '--input-config', str(config), *FLAGS]
    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=timeout,
                              env={**os.environ, 'RUST_LOG': 'error'})
    except subprocess.TimeoutExpired as error:
        (directory / 'stderr.txt').write_text(repr(error))
        return {'status': 'timeout', 'error': repr(error), 'findings': {},
                'expected_outputs': sorted(names), 'command': command}
    (directory / 'stdout.txt.gz').write_bytes(gzip.compress(done.stdout.encode(), mtime=0))
    (directory / 'stderr.txt').write_text(done.stderr)
    rows, duplicates = parse(done.stdout)
    complete = (done.returncode == 0 and not duplicates and set(rows) == names and
                all(set(values) == set(range(expected_records)) for values in rows.values()))
    incomplete = any(v == 'true' for v in rows.get('journal_incomplete', {}).values())
    rejection = done.returncode != 0 and REJECTION in done.stderr
    status = ('source-integrity-rejected' if rejection else
              'source-incomplete' if incomplete else
              'runtime-or-compile-error' if done.returncode != 0 else
              'complete' if complete else 'incomplete-output')
    findings = {name: sorted(i for i, v in values.items() if v == 'true')
                for name, values in rows.items() if any(v == 'true' for v in values.values())}
    result = {'status': status, 'exit_code': done.returncode, 'command': command,
              'expected_outputs': sorted(names), 'duplicates': duplicates,
              'output_rows': {name: len(values) for name, values in rows.items()},
              'findings': findings, 'stderr_tail': done.stderr[-3000:]}
    (directory / 'findings.json').write_text(json.dumps(findings, sort_keys=True) + '\n')
    return result


def replay_all(journal, clock_label, records, out_dir, *, frozen, timeout=600, roots=ALL_ROOTS) -> dict:
    """Replay ``journal`` (``records`` lines) over ``roots``; ``out_dir`` must be fresh.

    Returns root -> result. The attribution root additionally carries
    ``responsibility_late_equals_strengthened``; a mismatch downgrades it to
    ``incomplete-output``.
    """
    frozen, journal, out_dir = Path(frozen), Path(journal).resolve(), Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=False)
    digest = sha(journal)
    checks = [{'records': records, 'sha256': digest, 'journal_clock': clock_label}]
    staged = stage(frozen, out_dir, clock_label)
    config = out_dir / 'input.json'
    config.write_text(json.dumps({'sources': {'journal': {
        'kind': 'rpio-observation-clock-file', 'variable': 'journal_input',
        'journal_clock': clock_label, 'files': [str(journal)], 'clock_values': [],
        'capture_checks': checks}}}, indent=2) + '\n')
    binary = frozen / 'checker' / 'trustworthiness_checker'
    results = {}
    for root in roots:
        if root == ATTRIBUTION and not (staged / f'{root}.dsrv').exists():
            continue
        result = run_root(binary, staged, root, config, out_dir / root, records, timeout)
        result['capture_checks'] = checks
        results[root] = result
    if ATTRIBUTION in results and 'strengthened' in results:
        a, s = results[ATTRIBUTION], results['strengthened']
        equal = (a['status'] == s['status'] == 'complete' and
                 a['findings'].get('responsibility_late', []) == s['findings'].get('responsibility_late', []))
        a['responsibility_late_equals_strengthened'] = equal
        if a['status'] == 'complete' and s['status'] == 'complete' and not equal:
            a['status'] = 'incomplete-output'
            a['error'] = 'attribution root responsibility_late differs from strengthened'
    (out_dir / 'replay.json').write_text(json.dumps(
        {'journal': str(journal), 'sha256': digest, 'records': records, 'journal_clock': clock_label,
         'results': results}, indent=1, sort_keys=True) + '\n')
    return results
