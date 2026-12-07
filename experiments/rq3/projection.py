"""Research-only projection of source-validated classic reference observations.

No reconstructed witness/state is accepted here. Canonical strings preserve exact
reference/value equality, without pretending reduced evidence is native schema 4.
Callers must replay the original capture through the native source first.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

HERE = Path(__file__).resolve().parent
ARTIFACT_ROOT = HERE.parents[1]
STUDY = Path(os.environ.get('SD_WORKTREE') or (ARTIFACT_ROOT / 'case-study'))
SCHEMA = json.loads((STUDY / 'managing_system/observation_schema.json').read_text())
VIEWS = {
    'F': (), '-W': ('writers',), '-C': ('causality',), '-I': ('identity',),
    '-W-I-C': ('writers', 'identity', 'causality'), '-R': ('reads',),
    '-steps': ('reads', 'writes'),
    '-W-I-C-R': ('writers', 'identity', 'causality', 'reads'),
    '-W-steps': ('writers', 'reads', 'writes'),
    '-W-I-C-steps': ('writers', 'identity', 'causality', 'reads', 'writes'),
    '-W-I': ('writers', 'identity'),
}
REQUIREMENTS = {
    'p1': ('reads', 'writes', 'identity'), 'p2': ('reads', 'writes', 'identity'),
    'p3': ('reads', 'writes', 'identity'), 'p4': ('reads', 'identity', 'causality'),
    'p5': ('writes',), 'p6': ('reads',), 'p7': ('reads', 'writes', 'identity'),
    'p8': ('causality',), 'p9': ('reads', 'writes', 'identity', 'writers', 'causality'),
}


def canonical(value):
    def normalize(v):
        if isinstance(v, float) and v == 0:
            return 0.0
        if isinstance(v, dict):
            return {k: normalize(x) for k, x in v.items()}
        if isinstance(v, list):
            return [normalize(x) for x in v]
        return v
    return json.dumps(normalize(value), sort_keys=True, separators=(',', ':'), allow_nan=False)


def typed_value(key, value):
    # Mirrors the declared schema boundary: extra business fields are not facts.
    out = {}
    for field, ty in SCHEMA['knowledge'][key].items():
        v = value.get(field)
        if v is None and not ty.startswith('Option<'):
            raise ValueError(f'missing nonoptional field {key}.{field}')
        if v is not None:
            if ty in ('Float', 'Option<Float>'):
                v = float(v)
                if v == 0:
                    v = 0.0
            elif ty == 'List<Float>':
                v = [float(x) if x != 0 else 0.0 for x in v]
        out[field] = v
    return canonical(out)


def resolved(value, name=''):
    ref = {k: value['ref'][k] for k in ('store_epoch', 'global_write_sequence', 'key')}
    writer = value['written_by']
    keys = ('run_id', 'activation_id') if writer['$tag'] == 'Activation' else (('run_id', 'name') if writer['$tag'] == 'Node' and 'run_id' in writer['payload'] else ('name',))
    writer = {'$tag': writer['$tag'], 'payload': {k: writer['payload'][k] for k in keys}}
    return {'key': ref['key'], 'ref': canonical(ref),
            'rank': value.get('_rank', ref['global_write_sequence']),
            'value': typed_value(ref['key'], value['value']),
            'writer': canonical(writer), 'name': name}


def outcome_slots(value):
    """Only inline Resolved objects, not business IDs or computed witnesses."""
    if isinstance(value, dict):
        if {'ref', 'value', 'written_by'} <= value.keys():
            yield resolved(value)
        else:
            for name, child in value.items():
                for slot in outcome_slots(child):
                    yield {**slot, 'name': name if not slot['name'] else slot['name']}


def full_fact(record):
    if record.get('_hidden'):
        return {'epoch': record['position']['epoch'], 'seq': record['position']['seq'],
                'kind':'Hidden', 'activation':'', 'producer':'', 'role':'', 'reader':'',
                'key':'', 'present':False, 'ref':'', 'rank':0, 'value':'', 'writer':'',
                'node':'', 'cause':'', 'emission':'', 'topic':'', 'ordinal':0,
                'outcome_role':'', 'slots':[]}
    if record['schema_version'] != 4:
        raise ValueError('expected internal normalized representation')
    pos = record['position']
    fact = {'epoch': pos['epoch'], 'seq': pos['seq'], 'kind': 'Knowledge',
            'activation': '', 'producer': '', 'role': '', 'reader': '',
            'key': '', 'present': False, 'ref': '', 'rank': 0, 'value': '',
            'writer': '', 'node': '', 'cause': '', 'emission': '', 'topic': '',
            'ordinal': 0, 'outcome_role': '', 'slots': []}
    payload = record['payload']
    if record['$tag'] == 'Knowledge':
        version = payload['version']
        fact.update(resolved(version))
        fact.pop('name')
        fact['present'] = True
        if version['written_by']['$tag'] == 'Node':
            fact['node'] = version['written_by']['payload']['name']
        return fact
    activation = payload['activation']
    aid = {'epoch': activation['epoch'], 'start_seq': activation['start_seq']}
    step = payload['step']
    p = step.get('payload', {})
    fact.update(kind=step['$tag'], activation=canonical(aid),
                producer=activation['producer'], role=activation['role'],
                reader=canonical([activation['epoch'], activation['loop'], activation['producer']]),
                cause=canonical({'activation': {k: activation['caused_by']['activation'][k] for k in ('epoch', 'start_seq')},
                                 'sequence_no': activation['caused_by']['sequence_no']}) if activation['caused_by'] else '',
                topic=p.get('topic', ''))
    if fact['kind'] in ('Read', 'Write'):
        fact['key'] = p['key']
        if p['value'] is not None:
            fact.update(resolved(p['value']))
            fact.pop('name')
            fact['present'] = True
    elif fact['kind'] == 'Event':
        fact['ordinal'] = p['sequence_no']
        fact['emission'] = canonical({'activation': aid, 'sequence_no': p['sequence_no']})
        fact['slots'] = [resolved(v, name) for name, v in sorted(payload['evidence'].items())]
    elif fact['kind'] == 'End':
        outcome = p['outcome']
        fact['outcome_role'] = {'Monitored': 'Monitor', 'Analysed': 'Analysis',
                                'Planned': 'Plan', 'Legitimised': 'Legitimate',
                                'Executed': 'Execute', 'Aborted': ''}[outcome['$tag']]
        fact['slots'] = list(outcome_slots(outcome))
    return fact


def project_normalized(records, view='F'):
    removed = VIEWS[view]
    caps = {k: k not in removed for k in ('reads', 'writes', 'identity', 'writers', 'causality')}
    for record in records:
        f = full_fact(record)
        if (f['kind'] == 'Read' and not caps['reads']) or (
                f['kind'] in ('Write', 'Knowledge') and not caps['writes']):
            # Retain only a scheduling tick: no hidden write boundary or reader leaks.
            f = full_fact({'schema_version': 4, 'position': record['position'], '$tag': 'Knowledge',
                           'payload': {'version': {'ref': {'key': 'ActiveModel', 'store_epoch': '',
                           'global_write_sequence': 0}, 'value': {'model_id': 0},
                           'written_by': {'$tag': 'Node', 'payload': {'name': ''}}}}})
            f.update(kind='Hidden', key='', present=False, ref='', value='', writer='')
        for tuple_ in [f, *f['slots']]:
            if not caps['identity']:
                tuple_.update(ref='', rank=0)
            if not caps['writers']:
                tuple_['writer'] = ''
        if not caps['causality']:
            f.update(cause='', emission='', ordinal=0)
        # Callback attribution on actual commits is an independent ownership channel.
        # Node attribution must disappear with writer provenance, however.
        if not caps['writers']:
            f['node'] = ''
        yield {**f, 'caps': caps}


def write_input(facts, path):
    Path(path).write_text(''.join(f'{i}: fact = {canonical(f)}\n' for i, f in enumerate(facts)))


def project(records, view='F'):
    from native_projection import normalized_records
    yield from project_normalized(normalized_records(records), view)
