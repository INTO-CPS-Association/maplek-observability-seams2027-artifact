"""Bounded functional preflight; never a replacement for the full population.

Capture the 8 x 3 controls with run_full.py first. This freezes its own checker
and roots, checks every native control plus its full consistency view, all eleven
views for one control per transport and representative native/API operators.
"""
from __future__ import annotations
import argparse
import copy
import json
import os
from pathlib import Path
import shutil
import sys

HERE = Path(__file__).resolve().parent
STUDY = HERE/'application'
sys.path.insert(0, str(STUDY))
from run_full import load, records, sha, source_state, write
from full_workloads import NAMES, run
from execution_population import Injection, sites
from population import cases, verify_certificate
from native_projection import SourcePremiseError
from projection import VIEWS, project
from replay import native, crosscheck
from witnesses import classify
from api_population import cases as api_cases, value_pool


def main(args):
    args.out.mkdir(parents=True, exist_ok=False)
    subject = args.out / 'subject'
    subject.mkdir()
    shutil.copy2(args.checker, subject / 'trustworthiness_checker')
    shutil.copytree(args.roots, subject / 'roots', ignore=shutil.ignore_patterns('__pycache__'))
    shutil.copy2(args.consistency, subject / 'consistency.dsrv')
    binary, roots, spec = (subject / p for p in ('trustworthiness_checker', 'roots', 'consistency.dsrv'))
    captured = load(args.captures / 'captures.json')
    expected = {f'{name}@{transport}' for name in NAMES for transport in ('local', 'redis-store', 'redis')}
    if {item['name'] for item in captured} != expected:
        raise AssertionError('preflight needs all eight behaviours under all three transports')
    frozen_source = source_state(args)
    if frozen_source != load(args.captures / 'capture-protocol.json')['sources']:
        raise AssertionError('capture sources changed; regenerate controls in a fresh directory')
    frozen = {'basis': 'native-v2-current-functional-preflight', 'scope': 'bounded, not paper population',
              'sources': frozen_source, 'checker_sha256': sha(binary),
              'capture_index_sha256': sha(args.captures / 'captures.json'),
              'subject_files_sha256': {str(p.relative_to(subject)): sha(p) for p in subject.rglob('*') if p.is_file()}}
    write(args.out / 'protocol.json', frozen)
    results = []

    def check(name, raw, truth='valid-control', certificate=None, views=('F',), *, journal_clock):
        directory = args.out / 'cases' / name
        directory.mkdir(parents=True)
        targeted_truth=truth
        truth,certificate,certificates=classify(raw,truth,certificate or {'predicate':'unchanged actual capture'})
        item = {'name': name, 'truth': truth, 'targeted_truth':targeted_truth,
                'certificate': certificate, 'certificates':certificates}
        try:
            item['native'] = native(raw, binary, roots, directory, 'capture', journal_clock)
            try:
                list(project(raw, 'F'))
            except SourcePremiseError as error:
                if truth != 'source-rejection' or not item['native']['source_rejected']:
                    raise AssertionError(f'unexpected projection/source outcome: {error}') from error
                item.update(disposition='source-rejection', error=str(error))
            else:
                if truth == 'source-rejection' or not item['native']['complete']:
                    raise AssertionError('native input completeness contradicts the case premise')
                item['views'] = {view: crosscheck(project(raw, view), binary, spec, directory, f'view-{i}')
                                 for i, view in enumerate(views)}
                expected_property = (certificate or {}).get('expected_property')
                full = item['views']['F']['properties']
                if truth == 'fault' and expected_property in full:
                    finding = bool(full[expected_property]['violation_rows'])
                else:
                    finding = any(p['violation_rows'] for p in full.values())
                if finding != (truth == 'fault'):
                    raise AssertionError('full-view finding contradicts independent case certificate')
                if truth == 'valid-control' and item['native']['coordinator_invalid']:
                    raise AssertionError('unchanged/matched control violates native coordinator contract')
                item['disposition'] = 'detected' if truth == 'fault' else 'quiet-control'
        except Exception as error:
            item.update(disposition='failed', error=repr(error))
        results.append(item)
        write(args.out / 'results.json', results)
        print(name, item['disposition'], flush=True)
        return item

    controls = {}
    for capture in captured:
        path = args.captures / capture['journal']
        raw = records(path)
        # Stored trial SHA names the exact uncompressed producer capture bytes.
        import gzip, hashlib
        data = gzip.decompress(path.read_bytes()) if path.suffix == '.gz' else path.read_bytes()
        if hashlib.sha256(data).hexdigest() != capture['journal_sha256']:
            raise AssertionError('control capture changed')
        controls[capture['name']] = (capture, raw)
        check(capture['name'], raw, views=tuple(VIEWS) if capture['behaviour'] == 'clean' else ('F',), journal_clock=capture['trial']['journal_clock'])

    clean = controls['clean@local'][1]
    selected = {}
    for case in cases(clean, 'clean@local', limit=1):
        selected.setdefault(case['family'], case)
    required = {'stale-first', 'stale-prev', 'unknown-reference', 'unacquired-citation',
                'reused-publication', 'unknown-cause', 'handoff', 'counter-key-collision', 'conflicting-writer', 'conflicting-definition'}
    if not required <= selected.keys():
        raise AssertionError(f'missing native representative families: {required-selected.keys()}')
    for family, case in selected.items():
        if not verify_certificate(case, clean):
            raise AssertionError('raw field certificate failed before monitor scoring')
        check(case['name'], case['records'], case['truth'], case['certificate'], tuple(VIEWS), journal_clock='python:time.time_ns')
    first = next(i for i, r in enumerate(clean) if r['$tag'] == 'Knowledge')
    repeat = copy.deepcopy(clean)
    repeat.insert(first + 1, copy.deepcopy(clean[first]))
    check('identical-immutable-repeat', repeat, views=tuple(VIEWS), journal_clock='python:time.time_ns')

    policy = load(HERE / 'campaign-policy.json')
    # Two local transports are required for nested actual callbacks. Each family,
    # role and truth category receives one deterministic address per transport.
    api_seen = set()
    for label in ('clean@local', 'recovery@local', 'clean@redis-store', 'recovery@redis-store'):
        capture, raw = controls[label]
        for site in sites(raw, policy):
            group = (capture['transport'], site['family'], site['role'], site['truth'])
            if group in api_seen:
                continue
            # Ordinary extra accesses need one forbidden and one allowed example;
            # role-specific nested RMW and handoff semantics need each actual role.
            if site['family'] in ('extra-read', 'extra-write'):
                group = (capture['transport'], site['family'], site['truth'])
                if group in api_seen:
                    continue
            api_seen.add(group)
            name = label + '-api-' + '-'.join(str(x) for x in group[1:])
            injection = Injection(site)
            directory = args.out / 'execution' / name
            try:
                edited, effects, trial = run(capture['behaviour'], capture['transport'], directory,
                    redis={'host':'127.0.0.1', 'port':args.port, 'db':0}, injection=injection)
                certificate = injection.certificate(edited, policy)
            except Exception as error:
                results.append({'name': name, 'site': site, 'disposition': 'generation-failed', 'error': repr(error)})
                write(args.out / 'results.json', results)
                print(name, 'generation-failed', flush=True)
                continue
            result = check(name, edited, site['truth'], certificate, tuple(VIEWS), journal_clock=trial['journal_clock'])
            result.update(site=site, effects=effects, trial=trial)
            write(args.out / 'results.json', results)
    api_groups=set()
    pool=value_pool(raw for _,raw in controls.values())
    for candidate in api_cases(pool,seeds=(0,)):
        group=(candidate['family'],candidate['truth'],candidate['certificate'].get('role'))
        if group in api_groups:
            continue
        api_groups.add(group)
        check(candidate['name'],candidate['records'],candidate['truth'],candidate['certificate'],
              tuple(VIEWS),journal_clock=candidate['journal_clock'])
    if source_state(args) != frozen_source:
        raise AssertionError('source changed during preflight')
    failures = [row['name'] for row in results if row['disposition'] in ('failed', 'generation-failed')]
    summary = {'status': 'PASS' if not failures else 'FAIL', 'cases': len(results),
               'paired_views': sum(len(row.get('views', {})) for row in results),
               'failures': failures, 'protocol_sha256': sha(args.out / 'protocol.json')}
    write(args.out / 'summary.json', summary)
    print(json.dumps(summary), flush=True)
    return bool(failures)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--captures', type=Path, required=True)
    parser.add_argument('--checker', type=Path, required=True)
    parser.add_argument('--roots', type=Path, default=STUDY / 'trustworthiness_specs/screw-detection')
    parser.add_argument('--rpio', type=Path, default=Path(os.environ.get('RPIO_SOURCE', HERE.parents[1]/'framework'/'rpio')))
    parser.add_argument('--consistency', type=Path, default=HERE / 'consistency.dsrv')
    parser.add_argument('--port', type=int, default=16381)
    args = parser.parse_args()
    for field in ('out', 'captures', 'checker', 'roots', 'rpio', 'consistency'):
        setattr(args, field, getattr(args, field).resolve())
    raise SystemExit(main(args))
