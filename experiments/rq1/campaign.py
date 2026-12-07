#!/usr/bin/env python3
"""Full-catalogue fault-evaluation campaign: capture -> generate -> freeze -> validate -> score -> summarize.

Usage:
  campaign.py --run RUN init
  campaign.py --run RUN capture   [--cases a,b] [--workers N]
  campaign.py --run RUN generate  [--cases a,b]
  campaign.py --run RUN freeze
  campaign.py --run RUN validate  [--cases a,b]
  campaign.py --run RUN score     [--cases a,b] [--workers N] [--rescore]
  campaign.py --run RUN summarize
  campaign.py --run RUN all       [--workers N]     (capture generate freeze score summarize)

A phase on a missing RUN creates it; a non-empty directory without status.json
is refused. Phases are resumable: finished captures, mutants, replays and
results are skipped. After ``freeze`` every phase verifies the frozen hashes and
the live sources and aborts on any change. ``score`` is non-interactive and safe
to wrap (``neo-work run -- campaign.py --run RUN score --workers 8``).

Assumed spec shapes (see DESIGN.md): cases.json is a list (or {"cases": [...]})
of {id, fault_class|null, role, mechanism: journal-edit|scenario, baseline,
recipe, scenario, paired_control, horizon_s}; plan.json maps fault_class ->
{stratum, meaning, disposition, primary, variants, expected: {root: [names]},
attribution, paired_control, ...}. A certificate's ``index_map`` is journal_ops'
old(baseline) index -> new(mutant) index (None = removed); it is inverted here
to mutant -> baseline origin (None = inserted record, never baseline-aligned).
"""
from __future__ import annotations
import argparse
import concurrent.futures as futures
import datetime
import hashlib
import importlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ARTIFACT_ROOT = HERE.parents[1]
WORKTREE = Path(os.environ.get("FULLCAT_WORKTREE") or (ARTIFACT_ROOT / "case-study"))
sys.path.insert(0, str(HERE))
import replay  # noqa: E402
import roots as roots_mod  # noqa: E402

PYTHON = sys.executable
RPIO_SOURCE = os.environ.get("RPIO_SOURCE") or str(ARTIFACT_ROOT / "framework/rpio")
CHECKER = os.environ.get("TC_CHECKER") or str(
    ARTIFACT_ROOT / "framework/trustworthiness-checker/target/bench-fast/trustworthiness_checker"
)
if not Path(CHECKER).exists():
    _debug = ARTIFACT_ROOT / "framework/trustworthiness-checker/target/debug/trustworthiness_checker"
    if _debug.exists():
        CHECKER = str(_debug)
CHECKER_SHA = os.environ.get("TC_CHECKER_SHA") or ""
CLOCK_LABEL = 'fullcat.scheduled'
DEFAULT_HORIZON_S = 120.0
EVALUATED = replay.EVALUATED
ATTRIBUTION = replay.ATTRIBUTION
BUCKETS = ('detected', 'missed', 'invalid', 'source-runtime-failure', 'inconclusive', 'excluded')
PHASES = ('capture', 'generate', 'freeze', 'validate', 'score', 'summarize')
CHILD_TIMEOUT = 1800


class Abort(RuntimeError):
    pass


# ----------------------------------------------------------------- utilities
def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def sha_file(path) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(1 << 20), b''):
            h.update(chunk)
    return h.hexdigest()


def write_json(path, value):
    path = Path(path)
    tmp = path.with_name(path.name + '.tmp')
    tmp.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')
    tmp.replace(path)


def read_json(path):
    return json.loads(Path(path).read_text())


def append_jsonl(path, value):
    with open(path, 'a') as f:
        f.write(json.dumps(value, sort_keys=True) + '\n')
        f.flush()
        os.fsync(f.fileno())


def read_jsonl(path):
    path = Path(path)
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def child_env(worktree=WORKTREE):
    env = dict(os.environ)
    env.update({'PYTHONDONTWRITEBYTECODE': '1', 'RPIO_SOURCE': RPIO_SOURCE,
                'PYTHONPATH': os.pathsep.join([RPIO_SOURCE, str(worktree)])})
    return env


def python():
    return PYTHON if Path(PYTHON).exists() else sys.executable


def journal_times(path):
    """journal_time per record (forward-filled); payload.arrival.journal_time in both record kinds."""
    times, last = [], 0.0
    for line in Path(path).read_text().splitlines():
        try:
            t = json.loads(line)['payload']['arrival']['journal_time']
            last = float(t)
        except (KeyError, TypeError, ValueError, json.JSONDecodeError):
            pass
        times.append(last)
    return times


# ------------------------------------------------------------ spec loading
def load_plan(workspace):
    raw = read_json(Path(workspace) / 'plan.json')
    if isinstance(raw, dict) and isinstance(raw.get('classes'), (dict, list)):
        raw = raw['classes']
    if isinstance(raw, list):
        raw = {entry['fault_class']: entry for entry in raw}
    return raw


def load_cases(workspace):
    raw = read_json(Path(workspace) / 'cases.json')
    if isinstance(raw, dict) and 'cases' in raw:
        raw = raw['cases']
    if isinstance(raw, dict):
        raw = [{'id': k, **v} for k, v in raw.items()]
    ids = [c['id'] for c in raw]
    if len(ids) != len(set(ids)):
        raise Abort('cases.json has duplicate case ids')
    return raw


def case_scenarios(case, plan):
    """Scenario ids whose captures this case needs."""
    entry = plan.get(case.get('fault_class')) or {}
    if case.get('mechanism') == 'journal-edit':
        return [case['baseline']]
    ids = [case.get('scenario', case['id'])]
    control = case.get('paired_control', entry.get('paired_control'))
    if control:
        ids.append(control)
    return ids


def select_cases(cases, only):
    if not only:
        return cases
    wanted = set(only)
    missing = wanted - {c['id'] for c in cases}
    if missing:
        raise Abort(f'unknown cases: {sorted(missing)}')
    return [c for c in cases if c['id'] in wanted]


# ----------------------------------------------------------- RUN directory
class Run:
    def __init__(self, path, workspace=HERE, worktree=WORKTREE):
        self.path = Path(path).resolve()
        self.workspace = Path(workspace).resolve()
        self.worktree = Path(worktree)

    captures = property(lambda s: s.path / 'captures')
    mutants = property(lambda s: s.path / 'mutants')
    frozen = property(lambda s: s.path / 'frozen')
    replays = property(lambda s: s.path / 'replays')
    results = property(lambda s: s.path / 'results.jsonl')

    def init(self):
        if self.path.exists() and any(self.path.iterdir()) and not (self.path / 'status.json').exists():
            raise Abort(f'{self.path} is non-empty and is not a campaign RUN; refusing to reuse it')
        self.path.mkdir(parents=True, exist_ok=True)
        if not (self.path / 'status.json').exists():
            write_json(self.path / 'status.json', {'schema': 'fullcat-run-status/1', 'created': now(), 'phases': {}})
        for d in (self.captures, self.mutants, self.replays):
            d.mkdir(exist_ok=True)

    def status(self):
        return read_json(self.path / 'status.json')

    def mark(self, phase, state, **detail):
        status = self.status()
        entry = status['phases'].setdefault(phase, {})
        entry.update({'state': state, **detail})
        entry['started' if state == 'running' else 'finished'] = now()
        status['updated'] = now()
        write_json(self.path / 'status.json', status)

    def frozen_done(self):
        return (self.frozen / 'hashes.json').exists()


# ------------------------------------------------------------ identities
def runner_files(workspace):
    return sorted(p for p in Path(workspace).glob('*.py') if not p.name.startswith('test_'))


def tree_files(base, rel):
    for p in sorted((Path(base) / rel).rglob('*')):
        if p.is_file() and '__pycache__' not in p.parts and p.suffix != '.pyc':
            yield p


def source_entries(workspace, worktree, rpio=RPIO_SOURCE):
    """frozen-relative-path -> live source path for everything that is copied verbatim."""
    entries = {'checker/trustworthiness_checker': Path(CHECKER)}
    for p in runner_files(workspace):
        entries[f'runner/{p.name}'] = p
    for name in ('plan.json', 'cases.json'):
        entries[name] = Path(workspace) / name
    catalogue = Path(workspace) / 'historical' / 'full-evaluation-catalog.json'
    if catalogue.exists():
        entries['historical/full-evaluation-catalog.json'] = catalogue
    for name in ('managing_system', 'managed_system'):
        for p in tree_files(worktree, name):
            entries[f'application/{p.relative_to(worktree)}'] = p
    entries['application/simulation.py'] = Path(worktree) / 'simulation.py'
    for name in ('rpclpy',):
        for p in tree_files(rpio, name):
            entries[f'rpio/{p.relative_to(rpio)}'] = p
    return entries


def live_manifest(run: Run):
    """Hash of every frozen-relative file, computed from live sources (roots from git)."""
    missing = [k for k, p in source_entries(run.workspace, run.worktree).items() if not p.exists()]
    if missing:
        raise Abort(f'missing sources: {missing[:5]}')
    manifest = {k: sha_file(p) for k, p in source_entries(run.workspace, run.worktree).items()}
    files = roots_mod.frozen_files(run.worktree)
    for name, data in files.items():
        manifest[f'roots/{name}'] = roots_mod.sha_bytes(data)
    attribution = roots_mod.attribution_text(files[roots_mod.ROOT_FILES['strengthened']].decode())
    manifest[f'attribution/{ATTRIBUTION}.dsrv'] = roots_mod.sha_bytes(attribution.encode())
    if CHECKER_SHA and manifest['checker/trustworthiness_checker'] != CHECKER_SHA:
        raise Abort(f"checker SHA mismatch: {manifest['checker/trustworthiness_checker']} != {CHECKER_SHA}")
    return manifest


def check_identity(run: Run, record=False):
    """Live sources must equal the identity recorded at first use (and the frozen copy once frozen)."""
    manifest = live_manifest(run)
    path = run.path / 'identity.json'
    if not path.exists():
        if not record:
            raise Abort('no identity recorded yet; run capture first')
        write_json(path, {'created': now(), 'files': manifest})
        return manifest
    recorded = read_json(path)['files']
    if recorded != manifest:
        changed = sorted(k for k in set(recorded) | set(manifest) if recorded.get(k) != manifest.get(k))
        raise Abort(f'live sources changed since the run identity was recorded: {changed[:10]}')
    if run.frozen_done():
        verify_frozen(run, manifest)
    return manifest


def verify_frozen(run: Run, manifest=None):
    hashes = read_json(run.frozen / 'hashes.json')
    protocol = read_json(run.path / 'protocol.json')
    if protocol['hashes_sha256'] != sha_file(run.frozen / 'hashes.json'):
        raise Abort('protocol.json does not match frozen/hashes.json')
    actual = {str(p.relative_to(run.frozen)): sha_file(p) for p in run.frozen.rglob('*')
              if p.is_file() and p.name != 'hashes.json'}
    if actual != hashes['files']:
        changed = sorted(k for k in set(actual) | set(hashes['files']) if actual.get(k) != hashes['files'].get(k))
        raise Abort(f'frozen tree changed: {changed[:10]}')
    manifest = manifest if manifest is not None else live_manifest(run)
    live = {k: v for k, v in hashes['files'].items() if k != 'roots-certificate.json'}
    if live != manifest:
        changed = sorted(k for k in set(live) | set(manifest) if live.get(k) != manifest.get(k))
        raise Abort(f'live sources differ from frozen copy: {changed[:10]}')


def git_state(path, exclude=None):
    try:
        head = subprocess.run(['git', '-C', str(path), 'rev-parse', 'HEAD'], capture_output=True, text=True, check=True).stdout.strip()
        porcelain = subprocess.run(['git', '-C', str(path), 'status', '--porcelain'], capture_output=True, text=True, check=True).stdout.splitlines()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return {'head': None, 'dirty': None, 'dirty_paths': []}
    paths = [line[3:] for line in porcelain]
    if exclude is not None:
        paths = [p for p in paths if not p.startswith(exclude)]
    return {'head': head, 'dirty': bool(paths), 'dirty_paths': paths[:50]}


# Omission/withholding classes (fault_class suffix -U or -W) may have their effect at the
# suppressed point, before the judged window; every other scenario class must open its
# window at or before the effect and contain the effect.
WINDOW_EFFECT_WHITELIST_SUFFIXES = ('-U', '-W')


def window_effect_problem(spec, subject, times, lo, hi):
    """Reason string if the fault window does not contain the oracle effect (None if fine)."""
    if spec.get('role') not in ('primary', 'variant'):
        return None
    fc = spec.get('fault_class') or ''
    if fc.endswith(WINDOW_EFFECT_WHITELIST_SUFFIXES):
        return None
    effect = subject.get('effect_index')
    if effect is None:
        return None
    if not (lo <= effect <= hi):
        return (f'window-after-effect: fault window [{lo},{hi}] does not contain the oracle effect_index {effect}'
                if lo > effect else f'window-before-effect: fault window [{lo},{hi}] ends before the oracle effect_index {effect}')
    declared = subject.get('interval')
    if declared and not (declared[0] <= effect <= declared[1]):
        return f"effect-outside-oracle-interval: effect_index {effect} not inside the oracle's judged_interval {list(declared)}"
    return None


def static_window_effect_check(run, plan, cases):
    """Violations over the captures present in RUN (used at freeze and by summarize)."""
    bad = []
    for case in cases:
        if case.get('mechanism') != 'scenario' or case.get('role') not in ('primary', 'variant') or not case.get('fault_class'):
            continue
        entry = plan.get(case['fault_class']) or {}
        if entry.get('disposition') == 'excluded':
            continue
        scenario = case.get('scenario', case['id'])
        if not capture_ok(run, scenario):
            continue
        spec = load_case_inputs(run, case, plan)
        spec['role'] = case.get('role')
        if spec.get('invalid') or not spec.get('subject'):
            continue
        times = journal_times(spec['subject']['journal'])
        lo, hi, _, _, error = fault_interval(spec, spec['subject'], times)
        if error:
            continue
        problem = window_effect_problem(spec, spec['subject'], times, lo, hi)
        if problem:
            bad.append(f"{case['id']}: {problem}")
    return bad


DUPLICATE_CLASSES = ('MF-01-C', 'MF-06-C', 'MF-07-C', 'MF-10-C', 'MF-09-U')
OPEN_DEADLINE_OUTPUTS = ('response_late', 'responsibility_late')


def check_plan(plan, cases=None):
    """Plan/case consistency. Returns a list of violation strings (empty = fine)."""
    import re
    bad = []
    for fc, entry in plan.items():
        exp = entry.get('expected') or {}
        if isinstance(exp, list):
            exp = {'strengthened': exp}
        for root, names in exp.items():
            bad += [f'{fc}:{root}:{n}' for n in names if n in replay.NEVER_CREDIT]
        for n in entry.get('attribution') or []:
            if n in replay.NEVER_CREDIT:
                bad.append(f'{fc}:attribution:{n}')
        if entry.get('disposition') == 'excluded':
            text = ' '.join(str(entry.get(k) or '') for k in ('exclusion_justification', 'exclusion_check'))
            if not re.search(r'EX-\d+', text):
                bad.append(f'{fc}:excluded-without-catalogue-EX-id')
        else:
            reasons = entry.get('not_expressible_reason') or {}
            for root in EVALUATED:
                if not exp.get(root) and not reasons.get(root):
                    bad.append(f'{fc}:{root}:empty-expected-without-not_expressible_reason')
        if fc in DUPLICATE_CLASSES:
            for root, names in exp.items():
                bad += [f'{fc}:{root}:{n}:open-deadline-on-duplicate-class' for n in names if n in OPEN_DEADLINE_OUTPUTS]
    for case in cases or []:
        entry = plan.get(case.get('fault_class')) or {}
        if (case.get('mechanism') == 'scenario' and case.get('role') in ('primary', 'variant')
                and entry.get('disposition') != 'excluded'):
            need = ['fault_anchor', 'window'] + (['control_anchor'] if case.get('paired_control', entry.get('paired_control')) else [])
            bad += [f"{case['id']}:missing-{k}" for k in need if not case.get(k)]
    return bad


# -------------------------------------------------------------- capture
def verify_capture(directory, clock_label=CLOCK_LABEL):
    d = Path(directory)
    trial = read_json(d / 'trial.json')
    journal = d / trial.get('journal_file', 'journal.jsonl')
    data = journal.read_bytes()
    if not data or not data.endswith(b'\n'):
        raise ValueError('journal does not end with LF')
    if b'\r' in data:
        raise ValueError('journal contains CR')
    lines = data.split(b'\n')[:-1]
    for line in lines:
        json.loads(line)
    if len(lines) != trial['record_count']:
        raise ValueError(f"record count {len(lines)} != trial {trial['record_count']}")
    if hashlib.sha256(data).hexdigest() != trial['sha256']:
        raise ValueError('journal sha256 differs from trial.json')
    if trial['journal_clock'] != clock_label:
        raise ValueError(f"clock {trial['journal_clock']!r} != {clock_label!r}")
    for name in ('calls.json', 'oracle.json'):
        if not (d / name).exists():
            raise ValueError(f'{name} missing')
    oracle = read_json(d / 'oracle.json')
    if oracle.get('journal_records') not in (None, len(lines)):
        raise ValueError('oracle journal_records differs from journal')
    return {'ok': True, 'records': len(lines), 'sha256': trial['sha256'], 'journal_clock': trial['journal_clock'],
            'journal': str(journal.name)}


def capture_one(run: Run, scenario, clock_label):
    target = run.captures / scenario
    if (target / 'capture-check.json').exists() and read_json(target / 'capture-check.json').get('ok'):
        return scenario, 'skipped'
    if target.exists():
        shutil.move(str(target), str(run.captures / f'{scenario}.failed.{int(time.time())}'))
    command = [python(), str(runner_dir(run) / 'scenarios.py'), '--scenario', scenario, '--out', str(target)]
    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=CHILD_TIMEOUT,
                              cwd=run.worktree, env=child_env(run.worktree))
        error = None if done.returncode == 0 else f'exit {done.returncode}'
        stderr = done.stderr
    except subprocess.TimeoutExpired as exc:
        error, stderr = 'timeout', repr(exc)
    target.mkdir(parents=True, exist_ok=True)
    (target / 'capture.stderr').write_text(stderr)
    try:
        if error:
            raise ValueError(error)
        check = verify_capture(target, clock_label)
    except (ValueError, KeyError, OSError, json.JSONDecodeError) as exc:
        check = {'ok': False, 'error': f'{type(exc).__name__}: {exc}', 'stderr_tail': stderr[-2000:]}
    write_json(target / 'capture-check.json', check)
    return scenario, 'ok' if check['ok'] else 'failed'


def phase_capture(run: Run, only, workers, clock_label=None, mark=True):
    clock_label = clock_label or CLOCK_LABEL
    check_identity(run, record=True)
    plan, cases = load_plan(run.workspace), select_cases(load_cases(run.workspace), only)
    scenarios = sorted({s for c in cases for s in case_scenarios(c, plan)})
    mark and run.mark('capture', 'running', scenarios=len(scenarios))
    outcome = {}
    with futures.ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for scenario, state in pool.map(lambda s: capture_one(run, s, clock_label), scenarios):
            outcome[scenario] = state
    counts = {s: sum(1 for v in outcome.values() if v == s) for s in ('ok', 'skipped', 'failed')}
    mark and run.mark('capture', 'done' if not counts['failed'] else 'done-with-failures', **counts)
    return counts


# ------------------------------------------------------------- generate
def capture_ok(run: Run, scenario):
    path = run.captures / scenario / 'capture-check.json'
    return path.exists() and read_json(path).get('ok')


def generate_one(run: Run, case, journal_ops):
    target = run.mutants / case['id']
    if (target / 'certificate.json').exists() or (target / 'invalid.json').exists():
        return 'skipped'
    target.mkdir(parents=True, exist_ok=True)
    base = run.captures / case['baseline']
    if not capture_ok(run, case['baseline']):
        write_json(target / 'invalid.json', {'kind': 'baseline-capture-failed', 'reason': case['baseline']})
        return 'invalid'
    trial = read_json(base / 'trial.json')
    records = journal_ops.load(base / trial.get('journal_file', 'journal.jsonl'))
    try:
        new, certificate = journal_ops.apply(records, case['recipe'])
    except Exception as exc:  # Inapplicable / NotActivated / defects, never silently dropped
        kind = {'Inapplicable': 'inapplicable', 'NotActivated': 'not-activated'}.get(type(exc).__name__, 'generator-error')
        write_json(target / 'invalid.json', {'kind': kind, 'reason': str(exc), 'exception': type(exc).__name__})
        return 'invalid'
    journal_ops.dump(new, target / 'journal.jsonl')
    data = (target / 'journal.jsonl').read_bytes()
    if not data.endswith(b'\n') or len(data.splitlines()) != len(new):
        raise Abort(f"mutant {case['id']} was not dumped as {len(new)} LF-terminated records")
    certificate = dict(certificate)
    certificate.setdefault('case', case['id'])
    write_json(target / 'mutant.json', {
        'case': case['id'], 'baseline': case['baseline'], 'baseline_sha256': trial['sha256'],
        'records': len(new), 'sha256': hashlib.sha256(data).hexdigest(), 'journal_clock': trial['journal_clock']})
    write_json(target / 'certificate.json', certificate)
    return 'generated'


def runner_dir(run: 'Run'):
    """Frozen runner copy once frozen, otherwise the live workspace."""
    return run.frozen / 'runner' if run.frozen_done() else run.workspace


def load_module_from(path, tag):
    """Import a module by file path under a unique name (never the cached sibling module)."""
    import importlib.util
    path = Path(path)
    for extra in (RPIO_SOURCE, str(WORKTREE), str(path.parent)):
        if extra not in sys.path:
            sys.path.append(extra)
    name = f'fullcat_{tag}_' + hashlib.sha256(str(path.resolve()).encode()).hexdigest()[:10]
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def load_journal_ops(run: 'Run'):
    return load_module_from(runner_dir(run) / 'journal_ops.py', 'journal_ops')


def phase_generate(run: Run, only, mark=True):
    check_identity(run, record=True)
    journal_ops = load_journal_ops(run)
    cases = [c for c in select_cases(load_cases(run.workspace), only) if c.get('mechanism') == 'journal-edit']
    mark and run.mark('generate', 'running', cases=len(cases))
    counts = {}
    for case in cases:
        state = generate_one(run, case, journal_ops)
        counts[state] = counts.get(state, 0) + 1
    mark and run.mark('generate', 'done', **counts)
    return counts


# --------------------------------------------------------------- freeze
def phase_freeze(run: Run):
    manifest = check_identity(run)
    if run.frozen_done():
        verify_frozen(run, manifest)
        return 'already-frozen'
    bad = check_plan(load_plan(run.workspace), load_cases(run.workspace))
    if bad:
        raise Abort(f'plan lists uncreditable outputs: {bad[:10]}')
    bad = static_window_effect_check(run, load_plan(run.workspace), load_cases(run.workspace))
    if bad:
        raise Abort(f'fault window does not contain the oracle effect: {bad[:10]}')
    run.mark('freeze', 'running')
    cert = roots_mod.certify(run.worktree)
    if not cert['all_identical']:
        raise Abort('in-tree property modules are not byte-identical to the frozen flat set')
    tmp = run.path / 'frozen.partial'
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir()
    for rel, src in source_entries(run.workspace, run.worktree).items():
        dest = tmp / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dest)
    roots_mod.stage_roots(tmp / 'roots', run.worktree)
    roots_mod.write_attribution(tmp / 'roots', tmp / 'attribution')
    write_json(tmp / 'roots-certificate.json', cert)
    files = {str(p.relative_to(tmp)): sha_file(p) for p in sorted(tmp.rglob('*')) if p.is_file()}
    live = {k: v for k, v in files.items() if k != 'roots-certificate.json'}
    if live != manifest:
        raise Abort('frozen copy differs from the identity recorded at capture')
    write_json(tmp / 'hashes.json', {'schema': 'fullcat-frozen-hashes/1', 'files': files})
    tmp.rename(run.frozen)
    rpio_state = git_state(RPIO_SOURCE)
    rel_workspace = str(run.workspace.resolve().relative_to(run.worktree.resolve())) if \
        run.workspace.resolve().is_relative_to(run.worktree.resolve()) else None
    protocol = {
        'schema': 'fullcat-protocol/1', 'created': now(), 'hashes_sha256': sha_file(run.frozen / 'hashes.json'),
        'checker': {'path': CHECKER, 'sha256': files['checker/trustworthiness_checker']},
        'python': python(), 'rpio_source': RPIO_SOURCE,
        'env': {'RPIO_SOURCE': RPIO_SOURCE, 'PYTHONPATH': child_env(run.worktree)['PYTHONPATH'], 'PYTHONDONTWRITEBYTECODE': '1'},
        'git': {'worktree': {'path': str(run.worktree), **git_state(run.worktree, exclude=rel_workspace)},
                'rpio': {'path': RPIO_SOURCE, **rpio_state}},
        'evaluated_roots': list(EVALUATED), 'attribution_root': ATTRIBUTION,
        'roots_commit': roots_mod.COMMIT, 'roots_in_tree_identical': True,
        'clock_label': CLOCK_LABEL, 'default_horizon_s': DEFAULT_HORIZON_S,
        'plan_sha256': files['plan.json'], 'cases_sha256': files['cases.json'],
        'file_count': len(files)}
    write_json(run.path / 'protocol.json', protocol)
    verify_frozen(run, manifest)
    run.mark('freeze', 'done', files=len(files))
    return 'frozen'


# --------------------------------------------------------------- replays
def replay_key(sha, clock):
    return hashlib.sha256(f'{sha}\n{clock}'.encode()).hexdigest()[:24]


def get_replay(run: Run, journal, clock, records, timeout=600):
    """Replay (cached by journal content + clock) with the frozen checker and roots."""
    sha = sha_file(journal)
    final = run.replays / replay_key(sha, clock)
    if (final / 'replay.json').exists():
        return read_json(final / 'replay.json')['results']
    tmp = run.replays / (final.name + f'.tmp{os.getpid()}')
    if tmp.exists():
        shutil.rmtree(tmp)
    try:
        results = replay.replay_all(journal, clock, records, tmp, frozen=run.frozen, timeout=timeout)
    except Exception as exc:  # defect in staging etc. is a runtime failure, never credit
        results = {r: {'status': 'runtime-or-compile-error', 'error': f'{type(exc).__name__}: {exc}',
                       'findings': {}} for r in replay.ALL_ROOTS}
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.mkdir()
        write_json(tmp / 'replay.json', {'journal': str(journal), 'sha256': sha, 'records': records,
                                         'journal_clock': clock, 'results': results})
    if final.exists():
        shutil.rmtree(tmp)
    else:
        tmp.rename(final)
    return results


# ---------------------------------------------------------- case inputs
def index_lookup(index_map, r):
    if isinstance(index_map, list):
        return index_map[r] if r < len(index_map) else None
    if isinstance(index_map, dict):
        return index_map.get(str(r), index_map.get(r))
    return None


def invert_index_map(old_to_new, n_new):
    origin = [None] * n_new
    for old, new in enumerate(old_to_new):
        if new is not None:
            origin[new] = old
    return origin


def load_case_inputs(run: Run, case, plan):
    """Assemble the pure scoring spec for one case (None journal paths for unavailable inputs)."""
    entry = plan.get(case.get('fault_class')) or {}
    spec = {'case': case['id'], 'mechanism': case.get('mechanism'), 'fault_class': case.get('fault_class'),
            'disposition': entry.get('disposition', 'must-detect'), 'invalid': None,
            'expected': entry.get('expected') or {}, 'attribution': entry.get('attribution') or [],
            'horizon_s': case['horizon_s'] if case.get('horizon_s') is not None else entry.get('horizon_s'),
            'control_anchor': case.get('control_anchor'), 'window': case.get('window'),
            'fault_anchor': case.get('fault_anchor'), 'role': case.get('role'),
            'not_expressible_reason': entry.get('not_expressible_reason') or {},
            'inconclusive_if_baseline_raises': list(entry.get('inconclusive_if_baseline_raises') or []),
            'subject': None, 'reference': None, 'jobs': [], 'trace': {}}
    if isinstance(spec['expected'], list):
        spec['expected'] = {'strengthened': spec['expected']}
    if isinstance(spec['attribution'], str):
        spec['attribution'] = [spec['attribution']]
    if spec['disposition'] == 'excluded':
        return spec
    mechanism = case.get('mechanism')
    spec['trace']['predicate'] = case.get('predicate')
    if case.get('predicate_established') is False:
        why = case.get('predicate_not_established_reason')
        spec['invalid'] = 'predicate-not-established' + (f': {why}' if why else '')
        return spec
    # A journal duplicate of a hidden (call-log-only) action cannot establish the class predicate.
    if (mechanism == 'journal-edit' and entry.get('mechanism') == 'scenario'
            and 'cannot establish' in (entry.get('judgement') or '')):
        spec['invalid'] = 'predicate-not-established: journal duplicate of a hidden action (call-log predicate only)'
        return spec
    if mechanism == 'journal-edit':
        mdir = run.mutants / case['id']
        if (mdir / 'invalid.json').exists():
            data = read_json(mdir / 'invalid.json')
            spec['invalid'] = f"{data['kind']}: {data['reason']}"
            return spec
        if not (mdir / 'certificate.json').exists():
            raise Abort(f"case {case['id']}: not generated yet (run generate)")
        certificate, mutant = read_json(mdir / 'certificate.json'), read_json(mdir / 'mutant.json')
        if certificate.get('effect_index') is None or certificate.get('index_map') is None:
            spec['invalid'] = 'certificate lacks effect_index or index_map'
            return spec
        base = run.captures / case['baseline']
        spec['reference_missing'] = not capture_ok(run, case['baseline'])
        clock = mutant['journal_clock']
        spec['subject'] = {'journal': mdir / 'journal.jsonl', 'clock': clock, 'records': mutant['records'],
                           'effect_index': certificate['effect_index'], 'interval': None,
                           'established': None,
                           'index_map': invert_index_map(certificate['index_map'], mutant['records'])}
        if not spec['reference_missing']:
            trial = read_json(base / 'trial.json')
            boracle = read_json(base / 'oracle.json') if (base / 'oracle.json').exists() else {}
            spec['reference'] = {'journal': base / trial.get('journal_file', 'journal.jsonl'), 'clock': trial['journal_clock'],
                                 'records': trial['record_count'], 'interval': None,
                                 'control': case['baseline'],
                                 'established': (boracle.get('predicate') or {}).get('established')}
        spec['trace'] = {'certificate_sha256': sha_file(mdir / 'certificate.json'),
                         'operator': certificate.get('operator'), 'baseline': case['baseline']}
    else:
        scenario = case.get('scenario', case['id'])
        spec['subject_missing'] = not capture_ok(run, scenario)
        if not spec['subject_missing']:
            d = run.captures / scenario
            trial, oracle = read_json(d / 'trial.json'), read_json(d / 'oracle.json')
            established = (oracle.get('predicate') or {}).get('established')
            interval = oracle.get('judged_interval')
            spec['subject'] = {'journal': d / trial.get('journal_file', 'journal.jsonl'), 'clock': trial['journal_clock'],
                               'records': trial['record_count'], 'effect_index': oracle.get('effect_index'),
                               'interval': interval, 'established': established,
                               'anchors': ((oracle.get('predicate') or {}).get('facts') or {}).get('anchors') or {}}
            if established is False:
                spec['invalid'] = 'predicate not established: ' + str((oracle.get('predicate') or {}).get('reason'))
            spec['trace'] = {'oracle_sha256': sha_file(d / 'oracle.json'), 'scenario': scenario}
        control = case.get('paired_control', entry.get('paired_control'))
        if control:
            spec['reference_missing'] = not capture_ok(run, control)
            if not spec['reference_missing']:
                d = run.captures / control
                trial, oracle = read_json(d / 'trial.json'), read_json(d / 'oracle.json')
                spec['reference'] = {'journal': d / trial.get('journal_file', 'journal.jsonl'), 'clock': trial['journal_clock'],
                                     'records': trial['record_count'], 'interval': oracle.get('judged_interval'),
                                     'control': control,
                                     'anchors': ((oracle.get('predicate') or {}).get('facts') or {}).get('anchors') or {},
                                     'established': (oracle.get('predicate') or {}).get('established')}
    return spec


def attach_replays(run: Run, spec, timeout=600):
    """Fill in replays/times for a spec from the (cached) replay store."""
    for side in ('subject', 'reference'):
        s = spec.get(side)
        if s:
            s['replays'] = get_replay(run, s['journal'], s['clock'], s['records'], timeout)
            s['times'] = journal_times(s['journal'])
            s['sha256'] = sha_file(s['journal'])
    return spec


# --------------------------------------------------------------- scoring
def _complete(replays, root):
    r = (replays or {}).get(root)
    return r is not None and r.get('status') == 'complete'


def findings(replays, root, name):
    return set(((replays or {}).get(root) or {}).get('findings', {}).get(name, []))


NOT_APPLICABLE = 'not-applicable-root'


def score_root(spec, root):
    """Outcome of one case on one root. Pure function of the spec (synthetic-testable).

    Besides the six buckets a root may be ``not-applicable-root`` (no expected
    output, or attribution required but unavailable on that root); that is
    reported separately and is not a miss.
    """
    if spec.get('disposition') == 'excluded':
        return {'outcome': 'excluded', 'reason': 'declared excluded before scoring'}
    if spec.get('invalid'):
        return {'outcome': 'invalid', 'reason': spec['invalid']}
    attribution = list(spec.get('attribution') or [])
    declared = list((spec.get('expected') or {}).get(root, []))
    names = [n for n in declared if n not in replay.NEVER_CREDIT]
    if not names:
        why = 'only uncreditable outputs declared' if declared else 'no expected output declared for this root'
        reason = (spec.get('not_expressible_reason') or {}).get(root)
        out = {'outcome': NOT_APPLICABLE, 'reason': f'not expressible: {reason}' if reason else why}
        if reason:
            out['not_expressible_reason'] = reason
        return out
    if attribution and root != 'strengthened':
        return {'outcome': NOT_APPLICABLE, 'reason': 'attribution output exists only on the strengthened root'}
    subject, reference = spec.get('subject'), spec.get('reference')
    if subject is None or spec.get('subject_missing'):
        return {'outcome': 'source-runtime-failure', 'reason': 'subject capture unavailable'}
    if spec.get('reference_missing'):
        return {'outcome': 'source-runtime-failure', 'reason': 'paired baseline/control unavailable'}
    needs_attr = bool(attribution) and root == 'strengthened'
    needed = [(subject, root, 'subject')] + ([(reference, root, 'reference')] if reference else [])
    if needs_attr:
        needed += [(subject, ATTRIBUTION, 'subject')] + ([(reference, ATTRIBUTION, 'reference')] if reference else [])
    bad = [f'{side}:{r}={((s["replays"] or {}).get(r) or {}).get("status", "missing")}'
           for s, r, side in needed if not _complete(s['replays'], r)]
    if bad:
        return {'outcome': 'source-runtime-failure', 'reason': 'non-complete replay: ' + ', '.join(bad)}
    if reference and reference.get('established', True) is not True and reference.get('control') != 'scheduled-baseline':
        return {'outcome': 'inconclusive', 'reason': 'control-invalid: the paired control predicate is not established'}
    times = subject['times']
    n = len(times)
    attr_rows = set().union(*[findings(subject['replays'], ATTRIBUTION, a) for a in attribution]) if needs_attr else None
    if spec['mechanism'] == 'journal-edit':
        return _score_journal_edit(spec, root, names, subject, reference, times, n, attribution, needs_attr, attr_rows)
    return _score_scenario(spec, root, names, subject, reference, times, n, attribution, needs_attr, attr_rows)


def _summ(rows, name, r, times, extra=None):
    out = {'name': name, 'row': r, 'time': times[r] if r < len(times) else None}
    out.update(extra or {})
    return out


def _integrity_rows(spec, root, subject, reference, credit_row, origin=None, window=None):
    """journal_invalid rows at/before the credited row that the baseline/control does not share."""
    rows = sorted(r for r in findings(subject['replays'], root, 'journal_invalid') if r <= credit_row)
    ref_rows = findings(reference['replays'], root, 'journal_invalid') if reference else set()
    if origin is not None:
        rows = [r for r in rows if not (origin_of(origin, r) is not None and origin_of(origin, r) in ref_rows)]
    elif window is not None:
        if any(window[0] <= r <= window[1] for r in ref_rows):
            rows = []
    return rows


def _cofiring(subject, attribution, row):
    found = (subject['replays'].get(ATTRIBUTION) or {}).get('findings', {})
    return sorted(n for n, rows in found.items()
                  if n.startswith('mf') and n.endswith('_late') and n not in attribution and row in rows)


def origin_of(origin, r):
    return origin[r] if isinstance(origin, list) and r < len(origin) else None


def _score_journal_edit(spec, root, names, subject, reference, times, n, attribution, needs_attr, attr_rows):
    effect = subject['effect_index']
    horizon = spec.get('horizon_s') or DEFAULT_HORIZON_S
    if effect is None or not (0 <= effect < n):
        return {'outcome': 'invalid', 'reason': f'effect_index {effect} outside journal'}
    t_eff = times[effect]
    index_map = subject['index_map']
    last = max([r for r in range(effect, n) if times[r] - t_eff <= horizon] or [effect])
    window = {'effect_index': effect, 'end_row': last, 'horizon_s': horizon,
              'coverage_s': times[-1] - t_eff, 'covered': times[-1] - t_eff >= horizon}
    raised = {}
    for name in spec.get('inconclusive_if_baseline_raises') or []:
        base_rows = findings(reference['replays'], root, name)
        hit = sorted({b for r in range(effect, last + 1) for b in [index_lookup(index_map, r)]
                      if b is not None and b in base_rows})
        if hit:
            raised[name] = hit[:50]
    base_attr = None
    if needs_attr:
        base_attr = set().union(*[findings(reference['replays'], ATTRIBUTION, a) for a in attribution])
    credit, seen, aligned_skipped = None, {}, {}
    for name in names:
        base = findings(reference['replays'], root, name)
        rows = sorted(r for r in findings(subject['replays'], root, name) if r >= effect)
        seen[name] = rows[:50]
        for r in rows:
            if times[r] - t_eff > horizon:
                break
            b = index_lookup(index_map, r)
            if b is not None and b in base:
                aligned_skipped.setdefault(name, []).append(r)
                continue
            if needs_attr and not (r in attr_rows and not (b is not None and b in base_attr)):
                continue
            if credit is None or r < credit['row']:
                credit = _summ(rows, name, r, times, {'latency_s': times[r] - t_eff})
            break
    base = {'effect_index': effect, 'effect_time': t_eff, 'horizon_s': horizon, 'rows': seen,
            'baseline_window': window,
            'baseline_aligned_skipped': {k: v[:20] for k, v in aligned_skipped.items()}}
    if raised:
        return {'outcome': 'inconclusive', 'reason': 'baseline-raises: aligned baseline window has ' + ', '.join(raised),
                'baseline_rows': raised, **base}
    if credit:
        integrity = _integrity_rows(spec, root, subject, reference, credit['row'], origin=index_map)
        return {'outcome': 'detected', 'reason': 'expected output newly true after the effect', 'credit': credit,
                'integrity_also_raised': bool(integrity), 'integrity_rows': integrity[:20],
                'journal_invalid_first_row': integrity[0] if integrity else None,
                'attribution_cofiring': _cofiring(subject, attribution, credit['row']) if needs_attr else [], **base}
    if not window['covered']:
        return {'outcome': 'inconclusive',
                'reason': f"horizon not covered: {window['coverage_s']:.1f} s after the effect < {horizon:.0f} s", **base}
    return {'outcome': 'missed', 'reason': 'no unaligned expected finding within the horizon', **base}


def special_anchor(name, n):
    return {'journal_start': 0, 'journal_end': n - 1}.get(name)


def fault_interval(spec, subject, times):
    """(lo, hi, D, info, error) from the case window + fault anchor; oracle interval as fallback."""
    n = len(times)
    window, anchor = spec.get('window'), spec.get('fault_anchor')
    declared = subject.get('interval')
    if not (window and anchor):
        lo, hi = declared if declared else [subject.get('effect_index') or 0, n - 1]
        return lo, hi, (times[hi] - times[lo]) if 0 <= lo <= hi < n else 0.0, {'source': 'oracle'}, None
    anchors = subject.get('anchors') or {}
    lo = special_anchor(anchor, n)
    lo = anchors.get(anchor) if lo is None else lo
    if lo is None and declared:
        lo = declared[0]
    kind = window.get('kind')
    hi, info = None, {'source': 'case-window', 'kind': kind, 'fault_anchor': anchor}
    if lo is None:
        return None, None, None, info, 'fault-anchor-missing: ' + str(anchor)
    if kind == 'record':
        hi, duration = lo, 0.0
    elif kind == 'duration':
        duration = float(window['seconds'])
        hi = max(r for r in range(lo, n) if times[r] <= times[lo] + duration)
        info['covered_until_time'] = times[-1]
        info['covered'] = times[-1] >= times[lo] + duration
    elif kind == 'to-anchor':
        end = special_anchor(window.get('end_anchor'), n)
        end = anchors.get(window.get('end_anchor')) if end is None else end
        if end is None and declared:
            end = declared[1]
        if end is None:
            return None, None, None, info, 'fault-window-end-anchor-missing: ' + str(window.get('end_anchor'))
        hi = end
        duration = times[hi] - times[lo] if hi < n else 0.0
    else:
        return None, None, None, info, f'unknown window kind {kind!r}'
    if declared and list(declared) != [lo, hi]:
        info['oracle_interval'] = list(declared)
        info['interval_mismatch'] = True
    return lo, hi, duration, info, None


def control_window(spec, lo, hi, times, reference, duration=None):
    """Window of the control capture that corresponds to the fault window.

    Returns (window, error, info). It starts at the control anchor record and
    lasts D in journal time (D: declared seconds for duration windows,
    time(hi)-time(lo) for to-anchor windows, 0 for record windows). Fault row
    indices are never reused. ``error`` is (outcome, reason) when no window exists.
    """
    D = (times[hi] - times[lo]) if duration is None else duration
    rt, rn = reference['times'], reference['records']
    anchor = spec.get('control_anchor')
    info = {'anchor': anchor, 'duration_s': D, 'control_records': rn}
    if not anchor:
        return None, ('invalid', 'control-anchor-missing: case names no control_anchor'), info
    if anchor == 'judged_interval_start':
        interval = reference.get('interval')
        start = interval[0] if interval else None
    else:
        start = special_anchor(anchor, rn)
        start = (reference.get('anchors') or {}).get(anchor) if start is None else start
    if start is None or not (0 <= start < rn):
        return None, ('invalid', f'control-anchor-missing: {anchor!r} not exposed by the control oracle'), {**info, 'covered': False}
    t0 = rt[start]
    info.update({'start': start, 'start_time': t0, 'coverage_s': rt[-1] - t0})
    if rt[-1] < t0 + D:
        return None, ('inconclusive', f'control-horizon: control ends {rt[-1] - t0:.1f} s after its anchor, need {D:.1f} s'), {**info, 'covered': False}
    end = max(r for r in range(start, rn) if rt[r] <= t0 + D)
    return [start, end], None, {**info, 'end': end, 'end_time': rt[end], 'covered': True}


def _score_scenario(spec, root, names, subject, reference, times, n, attribution, needs_attr, attr_rows):
    effect = subject.get('effect_index')
    lo, hi, D, finfo, error = fault_interval(spec, subject, times)
    base = {'effect_index': effect, 'effect_time': times[effect] if effect is not None and effect < n else None,
            'judged_interval': [lo, hi], 'fault_window': finfo}
    if error:
        return {'outcome': 'invalid', 'reason': error, **base}
    if hi > n - 1 or lo > hi:
        return {'outcome': 'inconclusive', 'reason': f'judged interval [{lo},{hi}] not inside the capture of {n} records', **base}
    problem = window_effect_problem(spec, subject, times, lo, hi)
    if problem:
        return {'outcome': 'invalid', 'reason': problem, **base}
    base['fault_interval_s'] = times[hi] - times[lo]
    in_interval = lambda rows: sorted(r for r in rows if lo <= r <= hi)
    window = None
    if reference:
        window, error, info = control_window(spec, lo, hi, times, reference, D)
        base['control_window'] = info
        if window is None:
            return {'outcome': error[0], 'reason': error[1], **base}
        ref_in = lambda rows: [r for r in rows if window[0] <= r <= window[1]]
        raised = {name: ref_in(findings(reference['replays'], root, name))[:50]
                  for name in spec.get('inconclusive_if_baseline_raises') or []
                  if ref_in(findings(reference['replays'], root, name))}
        if raised:
            return {'outcome': 'inconclusive', 'reason': 'baseline-raises: control window has ' + ', '.join(raised),
                    'baseline_rows': raised, **base}
    credit, confounded, seen = None, [], {}
    for name in names:
        rows = [r for r in in_interval(findings(subject['replays'], root, name))
                if not needs_attr or r in attr_rows]
        seen[name] = rows[:50]
        if not rows:
            continue
        if reference:
            loud = ref_in(findings(reference['replays'], root, name))
            if needs_attr:
                loud = loud or ref_in(set().union(*[findings(reference['replays'], ATTRIBUTION, a) for a in attribution]))
            if loud:
                confounded.append({'name': name, 'control_rows': loud[:20]})
                continue
        if credit is None or rows[0] < credit['row']:
            credit = _summ(rows, name, rows[0], times, {'latency_s': times[rows[0]] - times[lo]})
    base['rows'] = seen
    if credit:
        integrity = _integrity_rows(spec, root, subject, reference, credit['row'], window=window)
        return {'outcome': 'detected', 'reason': 'expected output true in the judged interval, control quiet', 'credit': credit,
                'integrity_also_raised': bool(integrity), 'integrity_rows': integrity[:20],
                'journal_invalid_first_row': integrity[0] if integrity else None,
                'attribution_cofiring': _cofiring(subject, attribution, credit['row']) if needs_attr else [], **base}
    if confounded:
        return {'outcome': 'inconclusive', 'reason': 'control-confounded: paired control is not quiet for the output',
                'confounded': confounded, **base}
    horizon = spec.get('horizon_s')
    if finfo.get('kind') == 'duration' and not finfo.get('covered', True):
        return {'outcome': 'inconclusive', 'reason': f'horizon not covered: capture ends before the {D:.1f} s window completes', **base}
    # An absence claim needs the journal observed for the horizon after the window
    # start. A duration window is observed when the capture extends past its end
    # (checked above); the window's own last record may fall a record short of D.
    if horizon and finfo.get('kind') not in ('record', 'to-anchor'):
        span = D if finfo.get('kind') == 'duration' else times[-1] - times[lo]
        if span + 1e-9 < horizon:
            return {'outcome': 'inconclusive',
                    'reason': f"fault interval observes {span:.1f} s < horizon {horizon:.0f} s", **base}
    return {'outcome': 'missed', 'reason': 'no expected finding within the judged interval', **base}


def score_case(spec):
    return {root: score_root(spec, root) for root in EVALUATED}


def case_record(run_id, case, spec, outcomes):
    def side(s):
        return None if not s else {'journal_sha256': s.get('sha256'), 'records': s['records'], 'clock': s['clock'],
                                   'replay_statuses': {r: v.get('status') for r, v in (s.get('replays') or {}).items()}}
    return {'schema': 'fullcat-case-result/1', 'case': case['id'], 'fault_class': case.get('fault_class'),
            'role': case.get('role'), 'mechanism': case.get('mechanism'), 'time': now(),
            'disposition': spec.get('disposition'), 'outcomes': outcomes,
            'renamed_from': case.get('renamed_from'), 'fault_anchor': case.get('fault_anchor'),
            'control_anchor': case.get('control_anchor'), 'window': case.get('window'),
            'subject': side(spec.get('subject')), 'reference': side(spec.get('reference')),
            'expected': spec.get('expected'), 'attribution': spec.get('attribution'), 'trace': spec.get('trace')}


def control_record(case, spec):
    """Fault-free cases (baselines/controls): record replay status and finding counts only."""
    s = spec.get('subject') or {}
    outcomes = {r: {'outcome': 'control', 'status': (s.get('replays') or {}).get(r, {}).get('status'),
                    'finding_counts': {k: len(v) for k, v in ((s.get('replays') or {}).get(r) or {}).get('findings', {}).items()}}
                for r in EVALUATED}
    return {'schema': 'fullcat-case-result/1', 'case': case['id'], 'fault_class': None, 'role': 'control',
            'mechanism': case.get('mechanism'), 'time': now(), 'outcomes': outcomes,
            'subject': {'journal_sha256': s.get('sha256'), 'records': s.get('records')} if s else None}


def prepare_jobs(run: Run, specs):
    jobs = {}
    for spec in specs:
        for side in ('subject', 'reference'):
            s = spec.get(side)
            if s:
                jobs[replay_key(sha_file(s['journal']), s['clock'])] = s
    return jobs


def score_cases(run: Run, cases, plan, workers, rescore=False, sink='results'):
    done = {r['case'] for r in read_jsonl(run.results)} if sink == 'results' and not rescore else set()
    todo = [c for c in cases if c['id'] not in done]
    specs = [(c, load_case_inputs(run, c, plan)) for c in todo]
    jobs = prepare_jobs(run, [s for _, s in specs])
    pending = [s for k, s in jobs.items() if not (run.replays / k / 'replay.json').exists()]
    with futures.ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        list(pool.map(lambda s: get_replay(run, s['journal'], s['clock'], s['records']), pending))
    records = []
    for case, spec in specs:
        attach_replays(run, spec)
        if not case.get('fault_class'):
            records.append(control_record(case, spec))
        else:
            records.append(case_record(run.path.name, case, spec, score_case(spec)))
    return records, len(pending), len(done)


def phase_score(run: Run, only, workers, rescore):
    verify_frozen(run)
    plan, cases = load_plan(run.workspace), select_cases(load_cases(run.workspace), only)
    run.mark('score', 'running', workers=workers)
    records, replayed, skipped = score_cases(run, cases, plan, workers, rescore)
    for record in records:
        append_jsonl(run.results, record)
    counts = {}
    for r in records:
        for root, o in r['outcomes'].items():
            if root == 'strengthened':
                counts[o['outcome']] = counts.get(o['outcome'], 0) + 1
    run.mark('score', 'done', scored=len(records), skipped=skipped, replayed=replayed, strengthened_counts=counts)
    return counts


def phase_validate(run: Run, only, workers):
    verify_frozen(run)
    plan, all_cases = load_plan(run.workspace), load_cases(run.workspace)
    if not only:
        seen, only = set(), []
        for fc, entry in plan.items():
            stratum = entry.get('stratum')
            if stratum not in seen and entry.get('primary') and entry.get('disposition') != 'excluded':
                seen.add(stratum)
                only.append(entry['primary'])
    cases = select_cases(all_cases, only)
    run.mark('validate', 'running', cases=len(cases))
    phase_capture(run, [c['id'] for c in cases], workers, mark=False)
    phase_generate(run, [c['id'] for c in cases], mark=False)
    records, _, _ = score_cases(run, cases, plan, workers, rescore=True, sink='validation')
    bad = [r['case'] for r in records if any(o['outcome'] in ('source-runtime-failure', 'invalid')
                                             for o in r['outcomes'].values())]
    report = {'schema': 'fullcat-validation/1', 'created': now(), 'cases': [c['id'] for c in cases],
              'controls': sorted({s for c in cases for s in case_scenarios(c, plan) if c.get('mechanism') != 'journal-edit' and s != c.get('scenario', c['id'])}),
              'complete_end_to_end': not bad, 'problem_cases': bad, 'results': records}
    write_json(run.path / 'validation.json', report)
    run.mark('validate', 'done' if not bad else 'done-with-problems', problems=len(bad))
    return report


def phase_summarize(run: Run):
    verify_frozen(run)
    run.mark('summarize', 'running')
    summarize = importlib.import_module('summarize')
    ok = summarize.summarize(run.path, run.workspace)
    run.mark('summarize', 'done' if ok else 'done-gates-failed')
    return ok


# ------------------------------------------------------------------- CLI
def main(argv=None):
    global CLOCK_LABEL
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--run', required=True, type=Path)
    parser.add_argument('--workspace', type=Path, default=HERE, help='dir with plan.json, cases.json, scenarios.py, journal_ops.py')
    parser.add_argument('--worktree', type=Path, default=WORKTREE)
    parser.add_argument('--clock-label', default=CLOCK_LABEL, help='expected journal clock label of captures (testing only)')
    sub = parser.add_subparsers(dest='phase', required=True)
    for name in ('init', 'freeze', 'summarize'):
        sub.add_parser(name)
    for name in ('capture', 'generate', 'validate', 'score', 'all'):
        p = sub.add_parser(name)
        p.add_argument('--cases', default='', help='comma-separated case ids')
        p.add_argument('--workers', type=int, default=4)
        p.add_argument('--rescore', action='store_true')
    args = parser.parse_args(argv)
    CLOCK_LABEL = args.clock_label
    run = Run(args.run, args.workspace, args.worktree)
    only = [c for c in getattr(args, 'cases', '').split(',') if c]
    workers = getattr(args, 'workers', 4)
    try:
        run.init()
        if args.phase == 'init':
            print(run.path)
        elif args.phase == 'capture':
            print(phase_capture(run, only, workers))
        elif args.phase == 'generate':
            print(phase_generate(run, only))
        elif args.phase == 'freeze':
            print(phase_freeze(run))
        elif args.phase == 'validate':
            print(json.dumps({k: v for k, v in phase_validate(run, only, workers).items() if k != 'results'}, indent=1))
        elif args.phase == 'score':
            print(phase_score(run, only, workers, args.rescore))
        elif args.phase == 'summarize':
            return 0 if phase_summarize(run) else 3
        elif args.phase == 'all':
            phase_capture(run, only, workers)
            phase_generate(run, only)
            phase_freeze(run)
            phase_score(run, only, workers, args.rescore)
            return 0 if phase_summarize(run) else 3
    except Abort as exc:
        print(f'ABORT: {exc}', file=sys.stderr)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main())
