"""Independent imperative reference for the projected P1–P10 experiment.

0=evaluated, 1=not observable, 2=invalid premise. Violations are per-record;
no structural or missing-premise error is silently converted into a pass.
"""
from __future__ import annotations

from projection import REQUIREMENTS

WRITES = {
    'Monitor': {'FrameRef'},
    'Analysis': {'Detections', 'EntropyHistory', 'RunningAvgEntropy', 'InPlanning', 'ReplanningCounter'},
    'Plan': {'CandidateModel', 'InPlanning'},
    'Legitimate': {'LegitResult', 'ReplanningCounter', 'InPlanning'},
    'Execute': {'ActiveModel', 'ActionCommand', 'EntropyHistory', 'RunningAvgEntropy', 'InPlanning'},
}
READS = {
    'Analysis': {'FrameRef', 'ActiveModel', 'EntropyHistory', 'InPlanning'},
    'Plan': {'ActiveModel', 'ReplanningCounter', 'InPlanning'},
    'Legitimate': {'CandidateModel', 'RunningAvgEntropy', 'ReplanningCounter', 'EntropyHistory', 'InPlanning'},
    'Execute': {'LegitResult', 'CandidateModel', 'ActionCommand', 'FrameRef', 'Detections'},
}
STARTUP = {'ActiveModel', 'EntropyHistory', 'RunningAvgEntropy', 'InPlanning', 'ReplanningCounter'}
HANDOFF = {'Analysis': {'FrameRef'}, 'Plan': {'ReplanningCounter'},
           'Legitimate': {'CandidateModel'}, 'Execute': {'CandidateModel', 'LegitResult'}}
RMW = {('Analysis', 'EntropyHistory'), ('Legitimate', 'ReplanningCounter')}
CONSUMERS = {'observation_recorded': 'Analysis', 'anomaly_detected': 'Plan',
             'plan_rejected': 'Plan', 'plan_generated': 'Legitimate', 'plan_validated': 'Execute'}


def equal_tuple(a, b, writers=True):
    return all(a[k] == b[k] for k in ('key', 'ref', 'value')) and (not writers or a['writer'] == b['writer'])


def evaluate(facts):
    commits, latest, active, reads, last, bases, publications, used = {}, {}, {}, {}, {}, {}, {}, set()
    epoch = None
    for f in facts:
        if epoch is not None and epoch != f['epoch']:
            raise ValueError('one complete epoch required per replay')
        epoch = f['epoch']
        cap = f['caps']
        rows = {p: {'status': int(not all(cap[c] for c in needs)), 'violation': False}
                for p, needs in REQUIREMENTS.items()}
        def violate(p, value=True, partial=False):
            if partial and value and rows[p]['status'] == 1:
                rows[p]['status'] = 0  # retained premises suffice for this counterexample
            if rows[p]['status'] == 0:
                rows[p]['violation'] = bool(value)
        def invalid(p):
            if rows[p]['status'] == 0:
                rows[p]['status'] = 2
        a, k = f['activation'], f['key']
        reading, writing = f['kind'] == 'Read', f['kind'] in ('Write', 'Knowledge')
        ref = f['ref'] if f['present'] else ''
        previous = latest.get(k)
        refs = ([f] if reading and f['present'] else []) + f['slots']
        if reading:
            violate('p1', ref != (previous['ref'] if previous else ''))
            cohort = reads.setdefault(a, []) + [dict(f)]
            if rows['p2']['status'] == 0:
                intervals = []
                for r in cohort:
                    if not r['present']:
                        end = min((c['seq'] for c in commits.values() if c['key'] == r['key']), default=f['seq'] + 1)
                        intervals.append((0, end))
                    elif r['ref'] in commits:
                        c = commits[r['ref']]
                        end = min((x['seq'] for x in commits.values()
                                   if x['key'] == r['key'] and x['seq'] > c['seq']), default=f['seq'] + 1)
                        intervals.append((c['seq'], end))
                    else:
                        invalid('p2')
                if rows['p2']['status'] == 0:
                    violate('p2', max(x[0] for x in intervals) >= min(x[1] for x in intervals))
            reader = (f['reader'], k)
            prior = last.get(reader)
            if f['present'] and ref not in commits:
                invalid('p3')
            elif prior and prior['present'] and prior['ref'] not in commits:
                invalid('p3')
            elif prior:
                violate('p3', (not f['present'] and prior['present']) or
                        (f['present'] and prior['present'] and commits[ref]['seq'] < commits[prior['ref']]['seq']))
            violate('p6', k not in READS.get(f['role'], set()) or f['producer'] != f['role'])
            reads[a] = cohort
            last[reader] = dict(f)
            bases[a, k] = dict(f)
        if writing:
            if f['kind'] == 'Knowledge':
                if cap['writers']:
                    violate('p5', f['node'] != 'Monitor' or k not in STARTUP)
                else:
                    invalid('p5')
            else:
                violate('p5', k not in WRITES.get(f['role'], set()) or f['producer'] != f['role'])
                if (f['role'], k) in RMW:
                    base = bases.get((a, k))
                    if base is None:
                        invalid('p7')
                    else:
                        violate('p7', (base['ref'] if base['present'] else '') != (previous['ref'] if previous else ''))
                reads.pop(a, None)  # own write separates read-only cohorts
                bases[a, k] = dict(f)
        if f['role'] in HANDOFF and f['kind'] in ('Start', 'Read', 'End'):
            witness = publications.get(f['cause'])
            if not witness or CONSUMERS.get(witness['topic']) != f['role']:
                invalid('p4')
            else:
                required = HANDOFF[f['role']]
                premise_ok = all(any(s['key'] == key for s in witness['slots']) for key in required)
                if not premise_ok:
                    invalid('p4')
                selected = ([f] if reading and k in required else []) + (
                    [s for s in f['slots'] if s['key'] in required] if f['kind'] == 'End' else [])
                violate('p4', any(not r.get('present', True) or not any(
                    s['key'] == r['key'] and s['ref'] == r['ref'] for s in witness['slots']) for r in selected),
                    partial=cap['identity'] and cap['causality'] and premise_ok)
        if f['kind'] == 'Start':
            if f['cause']:
                witness = publications.get(f['cause'])
                if not witness:
                    invalid('p8')
                else:
                    boundary = CONSUMERS.get(witness['topic'], '')
                    if boundary:
                        violate('p8', (f['cause'], boundary) in used)
                        used.add((f['cause'], boundary))
            entry = active.get(a)
            cause_bad = bool(cap['causality'] and f['cause'] and (f['cause'] not in publications or
                publications[f['cause']]['topic'] != f['topic'] or rows['p8']['violation']))
            violate('p9', entry is not None or cause_bad, partial=True)
            active[a] = {'metadata': (f['role'], f['producer'], f['reader'], f['cause']),
                         'acquired': [], 'ordinal': 0}
        elif a and f['kind'] != 'Hidden':
            entry = active.get(a)
            if entry is None:
                violate('p9', partial=True)
            else:
                bad = entry['metadata'] != (f['role'], f['producer'], f['reader'], f['cause'])
                if reading or f['kind'] == 'Write':
                    if f['present']:
                        same = [r for r in entry['acquired'] if r['ref'] == f['ref']]
                        bad |= bool(cap['identity'] and same and not equal_tuple(same[0], f, cap['writers']))
                        if not same:
                            entry['acquired'].append(dict(f))
                for s in f['slots']:
                    bad |= cap['reads'] and cap['writes'] and cap['identity'] and not any(
                        equal_tuple(r, s, cap['writers']) for r in entry['acquired'])
                if f['kind'] == 'Event':
                    bad |= cap['causality'] and f['ordinal'] != entry['ordinal'] + 1
                    entry['ordinal'] = f['ordinal']
                if f['kind'] == 'End':
                    bad |= bool(f['outcome_role'] and f['outcome_role'] != f['role'])
                violate('p9', bad, partial=True)
        if f['kind'] == 'Event':
            publications[f['emission']] = dict(f)
        if writing:
            commits[f['ref']] = dict(f)
            latest[k] = dict(f)
        if f['kind'] == 'End':
            active.pop(a, None)
            reads.pop(a, None)
            bases = {key: value for key, value in bases.items() if key[0] != a}
        yield rows
