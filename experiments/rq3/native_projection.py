"""Exact-reference join for research facts, never a substitute capture format.

The production capture remains classic schema 2. Immutable Knowledge values and
writers must exist before any use; unresolved or conflicting definitions fail
before scoring. Activation UUIDs remain strings. Processing positions are local
replay counters and never replace the independent Knowledge write counter.
"""
from __future__ import annotations
import copy

SLOTS = {'FrameRef':'frame', 'Detections':'result', 'ActiveModel':'active',
         'EntropyHistory':'history', 'RunningAvgEntropy':'average',
         'InPlanning':'planning', 'ReplanningCounter':'counter',
         'CandidateModel':'plan', 'LegitResult':'result', 'ActionCommand':'command'}
TOPICS = {'SensorDataReceived':'sensor_data_received',
          'ObservationRecorded':'observation_recorded', 'DetectionCompleted':'detection_completed',
          'CycleCompleted':'cycle_completed', 'AnomalyDetected':'anomaly_detected',
          'PlanGenerated':'plan_generated', 'PlanValidated':'plan_validated',
          'PlanRejected':'plan_rejected', 'PlanExecuted':'plan_executed',
          'AdaptationAborted':'adaptation_aborted', 'Unrecognized':'unrecognized'}


class SourcePremiseError(ValueError):
    """No complete, unambiguous external reference premise exists."""


def ref_key(ref):
    return tuple(ref[k] for k in ('store_epoch','global_write_sequence','key'))


def plain(value):
    if isinstance(value, dict):
        if value.get('$tag') == 'None':
            return None
        if value.get('$tag') == 'Some':
            return plain(value['payload'])
        return {k:plain(v) for k,v in value.items()}
    if isinstance(value, list):
        return [plain(v) for v in value]
    return value


def writer(value):
    return copy.deepcopy(value)


def normalized_records(records):
    ledger, commit_positions, definition_positions = {}, {}, {}
    epoch = None
    counter_keys = {}
    publications = set()
    for index, record in enumerate(records, 1):
        if record['schema_version'] != 2:
            raise SourcePremiseError('native classic schema 2 capture required')
        payload = record['payload']
        duplicate = False
        if record['$tag'] == 'Knowledge':
            version = payload['version']
            key = ref_key(version['ref'])
            counter = key[:2]
            if counter in counter_keys and counter_keys[counter] != key[2]:
                raise SourcePremiseError(f'one global write counter names two different keys: {counter}')
            counter_keys[counter] = key[2]
            if key in ledger and ledger[key] != version:
                raise SourcePremiseError(f'conflicting definition of immutable reference {key}')
            duplicate = key in ledger
            if not duplicate:
                ledger[key] = copy.deepcopy(version)
                definition_positions[key] = index
                if version["written_by"]["$tag"] != "Activation":
                    commit_positions[key] = index
            epoch = epoch or version['ref']['store_epoch']
        elif record['$tag'] in ('Phase', 'Incomplete'):
            epoch = epoch or payload['activation']['run_id']
        else:
            raise SourcePremiseError(f'unsupported record tag {record["$tag"]}')
        position = {'epoch':epoch, 'seq':index}
        def resolve(ref):
            if ref_key(ref) not in ledger:
                raise SourcePremiseError(f'unresolved reference {ref_key(ref)} at record {index}')
            value = ledger[ref_key(ref)]
            return {'ref':copy.deepcopy(ref), 'value':plain(value['value']['payload']),
                    'written_by':writer(value['written_by']),
                    '_rank':commit_positions.get(ref_key(ref), definition_positions[ref_key(ref)])}
        base = {'schema_version':4, 'position':position, '$tag':record['$tag'],
                'payload': {'arrival':{**payload['arrival'], 'journal_clock':'classic-journal'}}}
        if record['$tag'] == 'Knowledge':
            if duplicate or version['written_by']['$tag'] == 'Activation':
                # An idempotent re-admission is not a new commit. Callback
                # commits are represented by the corresponding Phase.Write.
                yield {**base, '_hidden':True}
            else:
                base['payload']['version'] = resolve(version['ref'])
                yield base
            continue
        if record['$tag'] == 'Incomplete':
            raise SourcePremiseError('incomplete activation in capture')
        activation = payload['activation']
        cause = activation['caused_by']
        cause = cause['payload'] if cause['$tag'] == 'Some' else None
        base['payload']['activation'] = {
            'epoch':activation['run_id'], 'start_seq':activation['activation_id'],
            'producer':activation.get('producer', activation['role']),
            'role':activation['role'], 'loop':activation['loop'],
            'caused_by': None if cause is None else {'activation':{
                'epoch':activation['run_id'], 'start_seq':cause['activation_id']},
                'sequence_no':cause['ordinal']}}
        knowledge = payload['knowledge']
        refs = [] if knowledge['$tag'] == 'Nothing' else (
            [knowledge['payload']] if knowledge['$tag'] == 'One' else knowledge['payload'])
        if payload['step']['$tag'] == 'Write' and len(refs) == 1:
            commit_positions[ref_key(refs[0])] = index
        resolved = [resolve(ref) for ref in refs]
        step = payload['step']
        kind = step['$tag']
        extra = step.get('payload', {})
        base['payload']['evidence'] = {}
        converted = {'$tag':kind}
        if kind in ('Read','Write'):
            if len(refs) > 1 or (kind == 'Write' and len(refs) != 1):
                raise SourcePremiseError(f'{kind} needs one exact reference (or absent Read)')
            key = extra.get('key') or (refs[0]['key'] if refs else '')
            if not key:
                raise SourcePremiseError('absent Read has no recorded key')
            converted['payload'] = {'key':key, 'value':resolved[0] if resolved else None}
        elif kind == 'Start':
            if cause is not None and (activation['run_id'], cause['activation_id'], cause['ordinal']) not in publications:
                raise SourcePremiseError(f'callback has no prior admitted publication: {cause}')
            trigger = extra['trigger']
            content = trigger.get('payload', {})
            message = plain(content if trigger['$tag'] == 'SensorDataReceived' else content.get('message', {}))
            converted['payload'] = {'kind':'event', 'topic':TOPICS[trigger['$tag']], 'message':message}
        elif kind == 'Event':
            emission = extra['emission']
            publications.add((activation['run_id'], emission['activation_id'], emission['ordinal']))
            converted['payload'] = {'kind':'event', 'topic':extra['name'],
                'sequence_no':extra['emission']['ordinal'], 'message':plain(extra['payload'].get('message', {}))}
            for value in resolved:
                name = SLOTS[value['ref']['key']]
                if name in base['payload']['evidence']:
                    raise SourcePremiseError(f'publication has ambiguous slot {name}')
                base['payload']['evidence'][name] = value
        elif kind == 'End':
            def outcome(value):
                if isinstance(value, dict):
                    if {'store_epoch','global_write_sequence','key'} <= value.keys():
                        return resolve(value)
                    return {k:outcome(v) for k,v in value.items()}
                if isinstance(value,list):
                    return [outcome(v) for v in value]
                return value
            converted['payload'] = {'outcome':outcome(extra['outcome'])}
        else:
            converted['payload'] = copy.deepcopy(extra)
        base['payload']['step'] = converted
        yield base
