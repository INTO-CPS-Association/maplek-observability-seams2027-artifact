#!/usr/bin/env python3
"""Per-class report for a finished campaign RUN.

Writes RUN/report/{results.json, results.md, classes.csv, class-roots.csv} and
returns True iff every gate passes. Usage: summarize.py RUN [--workspace DIR]
"""
from __future__ import annotations
import csv
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
BUCKETS = ('detected', 'missed', 'invalid', 'source-runtime-failure', 'inconclusive', 'excluded')
ROOTS = ('strengthened',)
NA = 'not-applicable-root'
ALL = BUCKETS + (NA,)
EXPECTED_CLASSES = 70


def sha(text) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def load_results(run):
    """Last record per case wins (results.jsonl is append-only)."""
    out = {}
    path = Path(run) / 'results.jsonl'
    if path.exists():
        for line in path.read_text().splitlines():
            if line.strip():
                record = json.loads(line)
                out[record['case']] = record
    return out


def load_plan(path):
    raw = json.loads(Path(path).read_text())
    if isinstance(raw, dict) and isinstance(raw.get('classes'), (dict, list)):
        raw = raw['classes']
    if isinstance(raw, list):
        raw = {e['fault_class']: e for e in raw}
    return raw


def load_cases(path):
    raw = json.loads(Path(path).read_text())
    if isinstance(raw, dict) and 'cases' in raw:
        raw = raw['cases']
    if isinstance(raw, dict):
        raw = [{'id': k, **v} for k, v in raw.items()]
    return raw


def credit_text(outcome):
    c = (outcome or {}).get('credit')
    if not c:
        return ''
    time = f" @{c['time']:.2f}s" if c.get('time') is not None else ''
    return f"{c['name']}[{c['row']}]{time}"


def build(run, workspace=None):
    run = Path(run)
    frozen = run / 'frozen'
    plan = load_plan(frozen / 'plan.json')
    cases = load_cases(frozen / 'cases.json')
    catalogue = json.loads((frozen / 'historical' / 'full-evaluation-catalog.json').read_text()) \
        if (frozen / 'historical' / 'full-evaluation-catalog.json').exists() else None
    results = load_results(run)
    by_class = {}
    for case in cases:
        if case.get('fault_class'):
            by_class.setdefault(case['fault_class'], []).append(case)
    classes, problems = [], []
    for fc, entry in sorted(plan.items()):
        disposition = entry.get('disposition', 'must-detect')
        primary = entry.get('primary')
        case_rows = []
        for case in by_class.get(fc, []):
            r = results.get(case['id'])
            case_rows.append({'case': case['id'], 'role': case.get('role'), 'renamed_from': case.get('renamed_from'),
                              'scenario': case.get('scenario'), 'mechanism': case.get('mechanism'),
                              'scored': r is not None,
                              'outcomes': (r or {}).get('outcomes'), 'subject': (r or {}).get('subject'),
                              'reference': (r or {}).get('reference'), 'trace': (r or {}).get('trace'),
                              'windows': {root: {k: o[k] for k in ('control_window', 'baseline_window', 'judged_interval',
                                                                    'fault_interval_s', 'integrity_also_raised', 'integrity_rows') if k in o}
                                          for root, o in ((r or {}).get('outcomes') or {}).items()}})
        primary_row = next((c for c in case_rows if c['case'] == primary), None)
        if disposition == 'excluded':
            roots = {root: 'excluded' for root in ROOTS}
        elif primary_row and primary_row['outcomes']:
            roots = {root: primary_row['outcomes'][root]['outcome'] for root in ROOTS}
        else:
            roots = {root: None for root in ROOTS}
            problems.append(f'{fc}: primary case {primary!r} has no result and class is not excluded')
        not_expressible = None
        if (disposition != 'excluded' and primary_row and primary_row['outcomes']
                and primary_row['outcomes']['strengthened']['outcome'] == NA):
            not_expressible = primary_row['outcomes']['strengthened'].get('not_expressible_reason') or \
                (entry.get('not_expressible_reason') or {}).get('strengthened') or 'no root output expresses this class'
            roots = {**roots, 'class': 'missed'}
        counts = {b: 0 for b in ALL}
        for c in case_rows:
            if c['outcomes']:
                counts[c['outcomes']['strengthened']['outcome']] += 1
        flagged = [c['case'] for c in case_rows if c['outcomes'] and any(
            o.get('integrity_also_raised') for o in c['outcomes'].values())]
        primary_flag = bool(primary_row and primary_row['outcomes'] and
                            primary_row['outcomes']['strengthened'].get('integrity_also_raised'))
        classes.append({
            'integrity_also_raised': primary_flag, 'integrity_also_raised_cases': flagged,
            'fault_class': fc, 'stratum': entry.get('stratum'), 'disposition': disposition,
            'meaning_sha256': sha(entry.get('meaning', '')), 'primary': primary,
            'primary_outcome': 'missed' if not_expressible else roots['strengthened'],
            'class_attribution': 'not-expressible' if not_expressible else None,
            'not_expressible_reason': not_expressible,
            'renamed_from': sorted({c['renamed_from'] for c in case_rows if c.get('renamed_from')}),
            'roots': {k: v for k, v in roots.items() if k != 'class'},
            'primary_credit': credit_text(primary_row['outcomes']['strengthened']) if primary_row and primary_row['outcomes'] else '',
            'strengthened_case_counts': counts, 'cases': case_rows})
    controls = [{'case': c['id'], 'role': c.get('role'), 'outcomes': (results.get(c['id']) or {}).get('outcomes')}
                for c in cases if not c.get('fault_class')]
    build.controls = controls
    return plan, cases, catalogue, results, classes, problems


def gates(run, plan, cases, catalogue, results, classes, problems, workspace=None):
    g = {}
    g['exactly_70_classes'] = len(plan) == EXPECTED_CLASSES
    g['every_class_has_primary_or_exclusion'] = all(
        c['disposition'] == 'excluded' or (c['primary'] and c['primary_outcome'] is not None) for c in classes)
    all_outcomes = [(case['case'], root, o) for c in classes for case in c['cases'] if case['outcomes']
                    for root, o in case['outcomes'].items()]
    g['every_scored_outcome_bucketed'] = all(
        o['outcome'] in ALL or o['outcome'] == 'control' for _, _, o in all_outcomes)
    g['every_case_scored'] = all(case['scored'] for c in classes if c['disposition'] != 'excluded' for case in c['cases'])
    g['replays_complete_or_failures_bucketed'] = all(
        o['outcome'] == 'source-runtime-failure' or 'non-complete' not in o.get('reason', '')
        for _, _, o in all_outcomes)
    g['every_must_detect_primary_executed_or_bucketed'] = all(
        c['disposition'] == 'excluded' or any(
            x['case'] == c['primary'] and x['outcomes'] and x['outcomes']['strengthened']['outcome'] in ALL
            for x in c['cases']) for c in classes)
    for c in classes:
        x = next((x for x in c['cases'] if x['case'] == c['primary'] and x['outcomes']), None)
        if x and x['outcomes']['strengthened']['outcome'] == 'invalid':
            problems.append(f"{c['fault_class']}: primary case is invalid ({x['outcomes']['strengthened'].get('reason')})")
    try:
        sys.path.insert(0, str(HERE))
        import campaign
        wb = campaign.static_window_effect_check(campaign.Run(run), plan, cases)
        g['fault_windows_contain_oracle_effect'] = not wb
        problems += [f'window/effect: {b}' for b in wb]
    except Exception as exc:  # noqa: BLE001
        g['fault_windows_contain_oracle_effect'] = False
        problems.append(f'window/effect check failed: {type(exc).__name__}: {exc}')
    try:
        bad = campaign.check_plan(plan, cases)
        g['plan_and_cases_consistent'] = not bad
        problems += [f'plan check: {b}' for b in bad]
    except ImportError:
        g['plan_and_cases_consistent'] = False
    if catalogue:
        meanings = {f['id']: sha(f.get('meaning', '')) for f in catalogue['fault_classes']}
        g['catalogue_meaning_hashes_match'] = (set(meanings) == {c['fault_class'] for c in classes} and
                                                all(meanings[c['fault_class']] == c['meaning_sha256'] for c in classes))
    else:
        g['catalogue_meaning_hashes_match'] = False
    try:
        sys.path.insert(0, str(HERE))
        import campaign
        campaign.verify_frozen(campaign.Run(run, workspace or HERE))
        g['frozen_identities_unchanged'] = True
    except Exception as exc:  # noqa: BLE001 - any failure is a failed gate
        g['frozen_identities_unchanged'] = False
        problems.append(f'frozen identity check: {type(exc).__name__}: {exc}')
    return g


def stratum_counts(classes):
    out = {}
    for c in classes:
        s = out.setdefault(c['stratum'], {root: {b: 0 for b in ALL} for root in ROOTS})
        for root in ROOTS:
            value = c['primary_outcome'] if root == 'strengthened' else c['roots'][root]
            if value in ALL:
                s[root][value] += 1
        if c['class_attribution']:
            s['strengthened']['not-expressible (within missed)'] = s['strengthened'].get('not-expressible (within missed)', 0) + 1
    return out


def write_reports(run, classes, gate, problems, protocol):
    report = Path(run) / 'report'
    report.mkdir(exist_ok=True)
    strata = stratum_counts(classes)
    totals = {root: {b: sum(1 for c in classes if c['roots'][root] == b) for b in ALL} for root in ROOTS}
    class_totals = {b: sum(1 for c in classes if c['primary_outcome'] == b) for b in BUCKETS}
    n_ne = sum(1 for c in classes if c['class_attribution'])
    (report / 'results.json').write_text(json.dumps({
        'schema': 'fullcat-results/1', 'protocol': protocol, 'gates': gate, 'gate_problems': problems,
        'class_outcome_rule': 'primary case on the strengthened root', 'totals': totals,
        'integrity_also_raised_classes': sum(1 for c in classes if c['integrity_also_raised']),
        'class_totals_strengthened': class_totals, 'not_expressible_classes': [c['fault_class'] for c in classes if c['class_attribution']],
        'strata': strata, 'controls_and_discriminators': getattr(build, 'controls', []), 'classes': classes}, indent=1, sort_keys=True) + '\n')
    lines = ['# Full-catalogue evaluation: per-class results', '',
             'Class outcome = primary case on `strengthened`; other roots shown side by side.', '',
             '## Gates', '']
    lines += [f"- {'PASS' if v else 'FAIL'}: {k}" for k, v in gate.items()]
    lines += [f'- problem: {p}' for p in problems]
    lines += ['', f"Classes whose primary credit also had journal_invalid at or before the credited row: {sum(1 for c in classes if c['integrity_also_raised'])}"]
    lines += ['', '## Class outcomes (primary case on strengthened)', '',
              '| ' + ' | '.join(BUCKETS) + ' |', '|' + '---|' * len(BUCKETS),
              '| ' + ' | '.join(str(class_totals[b]) for b in BUCKETS) + ' |', '',
              f'{n_ne} of the `missed` classes are *not expressible*: no evaluated root output can express them, which is a '
              'non-detection and is counted as `missed`, not dropped.', '']
    lines += ['## Per-root totals (raw primary outcome; `not-applicable-root` = not expressible, reported separately, a non-detection)', '',
              '| root | ' + ' | '.join(ALL) + ' |', '|---|' + '---|' * len(ALL)]
    lines += [f'| {r} | ' + ' | '.join(str(totals[r][b]) for b in ALL) + ' |' for r in ROOTS]
    lines += ['', '## Strata (strengthened)', '', '| stratum | ' + ' | '.join(BUCKETS) + ' | not-expressible (within missed) |', '|---|' + '---|' * (len(BUCKETS) + 1)]
    lines += [f'| {s} | ' + ' | '.join(str(v['strengthened'][b]) for b in BUCKETS) + f" | {v['strengthened'].get('not-expressible (within missed)', 0)}" + ' |' for s, v in sorted(strata.items(), key=lambda x: str(x[0]))]
    lines += ['', '## Classes', '', '| class | stratum | primary | strengthened | credited finding | integrity also | cases d/m/i/f/c/x/na |',
              '|---|---|---|---|---|---|---|']
    for c in classes:
        n = c['strengthened_case_counts']
        head = 'missed (not expressible)' if c['class_attribution'] else c['primary_outcome']
        lines.append(f"| {c['fault_class']} | {c['stratum']} | {c['primary']} | {head} | "
                     f"{c['primary_credit']} | "
                     f"{'yes' if c['integrity_also_raised'] else ''} | " + '/'.join(str(n[b]) for b in ALL) + ' |')
    ne = [c for c in classes if c['class_attribution']]
    if ne:
        lines += ['', '## Not-expressible classes (counted as missed)', '']
        lines += [f"- {c['fault_class']}: {c['not_expressible_reason']}" for c in ne]
    disc = [d for d in getattr(build, 'controls', []) if d.get('role') == 'discriminator']
    if disc:
        lines += ['', '## Discriminators: all alarms (no class credit)', '', '| case | root | alarms (output: true rows) |', '|---|---|---|']
        for d in disc:
            for root in ROOTS:
                o = (d['outcomes'] or {}).get(root) or {}
                lines.append(f"| {d['case']} | {root} | {', '.join(f'{k}: {v}' for k, v in sorted((o.get('finding_counts') or {}).items())) or 'none'} |")
    ids = {c['case'] for cl in classes for c in cl['cases']}
    if {'sc08-execution-failure', 'mf11u-effect-not-applied'} <= ids:
        lines += ['', 'Disclosure: `sc08-execution-failure` (CF-01-EXECFAIL) and `mf11u-effect-not-applied` (MF-11-U) are the same '
                  'capture shape (a no-op swap); each is credited to its own class only.']
    (report / 'results.md').write_text('\n'.join(lines) + '\n')
    with open(report / 'classes.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['fault_class', 'stratum', 'primary_outcome', *ALL, 'integrity_also_raised_cases'])
        for c in classes:
            w.writerow([c['fault_class'], c['stratum'], c['primary_outcome'], *[c['strengthened_case_counts'][b] for b in ALL], len(c['integrity_also_raised_cases'])])
    with open(report / 'class-roots.csv', 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['fault_class', 'stratum', 'root', 'primary_outcome', 'cases', *ALL])
        for c in classes:
            for root in ROOTS:
                counts = {b: 0 for b in ALL}
                for case in c['cases']:
                    if case['outcomes']:
                        counts[case['outcomes'][root]['outcome']] += 1
                w.writerow([c['fault_class'], c['stratum'], root, c['roots'][root], sum(counts.values()), *[counts[b] for b in ALL]])


def summarize(run, workspace=None) -> bool:
    run = Path(run)
    plan, cases, catalogue, results, classes, problems = build(run, workspace)
    gate = gates(run, plan, cases, catalogue, results, classes, problems, workspace)
    protocol = json.loads((run / 'protocol.json').read_text()) if (run / 'protocol.json').exists() else None
    write_reports(run, classes, gate, problems, protocol)
    ok = all(gate.values())
    print(('PASS' if ok else 'FAIL') + ' ' + json.dumps(gate))
    return ok


if __name__ == '__main__':
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument('run', type=Path)
    p.add_argument('--workspace', type=Path, default=HERE)
    a = p.parse_args()
    sys.exit(0 if summarize(a.run, a.workspace) else 3)
