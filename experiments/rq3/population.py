"""Deterministic native-v2 trace defects with independent field certificates.

Schema-4 inline-copy defects have no native representation here. They are listed
as inapplicable rather than translated into fabricated Knowledge definitions.
External-reference source rejections stay separate from scored consistency faults.
"""
from __future__ import annotations
import copy
import hashlib
import json
from pathlib import Path

HANDOFF = json.loads((Path(__file__).parent / "campaign-policy.json").read_text())["handoff"]

from native_projection import ref_key

INAPPLICABLE = ('altered-inline-read-value', 'altered-inline-read-writer',
                'conflicting-inline-publication-copy', 'global-journal-position-gap',
                'global-journal-commit-position-equality')


def refs(record):
    k = record['payload']['knowledge']
    return [] if k['$tag']=='Nothing' else [k['payload']] if k['$tag']=='One' else k['payload']


def set_refs(record, values):
    record['payload']['knowledge'] = {'$tag':'Nothing'} if not values else (
        {'$tag':'One','payload':values[0]} if len(values)==1 else {'$tag':'Several','payload':values})


def phase(record, kind=None):
    return record['$tag']=='Phase' and (kind is None or record['payload']['step']['$tag']==kind)


def substitute(value, old, new):
    if isinstance(value, dict):
        if {'store_epoch','global_write_sequence','key'} <= value.keys():
            return copy.deepcopy(new) if ref_key(value)==ref_key(old) else copy.deepcopy(value)
        return {k:substitute(v,old,new) for k,v in value.items()}
    if isinstance(value,list):
        return [substitute(v,old,new) for v in value]
    return value


def rank(seed, *parts):
    return hashlib.sha256(':'.join(map(str,(seed,*parts))).encode()).hexdigest()


def cases(records, scenario, limit=4, seed=0):
    """Enumerate before scoring; retain every generated label and source defect."""
    groups, definitions, acquired, starts = {}, {}, {}, []
    for index,record in enumerate(records):
        if record['$tag']=='Knowledge':
            ref=record['payload']['version']['ref']
            definitions[ref_key(ref)] = (index,ref)
            continue
        if not phase(record):
            continue
        p=record['payload'];a=p['activation'];kind=p['step']['$tag']
        aid=a['activation_id'];current=refs(record)
        if kind in ('Read','Write'):
            if kind=='Read' and current:
                old=current[0]
                previous=[r for at,r in definitions.values() if at<index and r['key']==old['key'] and ref_key(r)!=ref_key(old)]
                if previous:
                    for family,new in (('stale-first',previous[0]),('stale-prev',previous[-1])):
                        groups.setdefault((family,a['role'],old['key']),[]).append((index,old,new))
                    if old['key'] in HANDOFF.get(a['role'], {}).get('keys', []):
                        groups.setdefault(('handoff',a['role'],old['key']),[]).append((index,old,previous[-1]))
                groups.setdefault(('unknown-reference',a['role'],old['key']),[]).append((index,old,{**old,'global_write_sequence':10**9+index}))
            acquired.setdefault(aid,set()).update(ref_key(ref) for ref in current)
        elif kind=='Event':
            for old in current:
                others=[r for at,r in definitions.values() if at<index and r['key']==old['key']
                        and ref_key(r) not in acquired.get(aid,set())]
                if others:
                    groups.setdefault(('unacquired-citation',a['role'],old['key']),[]).append((index,old,others[0]))
        elif kind=='Start':
            cause=a['caused_by']
            if cause['$tag']=='Some':
                unknown=copy.deepcopy(cause)
                unknown['payload']['activation_id']='unknown-publication-'+str(index)
                groups.setdefault(('unknown-cause',a['role'],''),[]).append((index,cause,unknown))
                previous=[(i,r) for i,r in starts if r['payload']['activation']['role']==a['role']
                    and r['payload']['step']['payload']['trigger']['$tag']==p['step']['payload']['trigger']['$tag']]
                if previous:
                    earlier=previous[0][1]['payload']['activation']['caused_by']
                    if earlier!=cause and earlier['$tag']=='Some':
                        groups.setdefault(('reused-publication',a['role'],''),[]).append((index,cause,earlier))
            starts.append((index,record))
    for group in sorted(groups):
        selected=sorted(groups[group],key=lambda site:rank(seed,scenario,*group,site[0]))[:limit]
        for site_number,(index,old,new) in enumerate(selected):
            edited=copy.deepcopy(records);record=edited[index]
            family,role,key=group; aid=record['payload']['activation']['activation_id']
            if family in ('reused-publication','unknown-cause'):
                for r in edited:
                    if phase(r) and r['payload']['activation']['activation_id']==aid:
                        r['payload']['activation']['caused_by']=copy.deepcopy(new)
                certificate={'predicate':('same consumer boundary reuses a published cause' if family=='reused-publication'
                    else 'callback cause has no prior admitted publication'),'at':index+1,
                    'original':old,'replacement':new,'expected_property':'p8' if family=='reused-publication' else 'source'}
            elif family=='unacquired-citation':
                set_refs(record,[copy.deepcopy(new) if ref_key(r)==ref_key(old) else r for r in refs(record)])
                certificate={'predicate':'publication cites a version its callback never acquired','at':index+1,
                    'original':old,'replacement':new,'expected_property':'p9'}
            else:
                for offset,r in enumerate(edited[index:],index):
                    if phase(r) and r['payload']['activation']['activation_id']==aid:
                        edited[offset]=substitute(r,old,new)
                certificate={'predicate':'selected exact reference changes at the actual acquisition','at':index+1,
                    'original':old,'replacement':new,'expected_property':'source' if family=='unknown-reference' else 'p4' if family=='handoff' else 'p1'}
            assert edited!=records
            yield {'name':f'{scenario}-{family}-{role}-{key}-{site_number:03}',
                'origin':'capture-defect','family':family,
                'truth':'source-rejection' if family in ('unknown-reference','unknown-cause') else 'fault',
                'paired_control':scenario,'certificate':certificate,'records':edited}
    # One global commit counter cannot denote two different keys in a store epoch.
    definitions=[(i,r) for i,r in enumerate(records) if r['$tag']=='Knowledge']
    if definitions:
        index,original=definitions[0]
        other=next((r for _,r in definitions if r['payload']['version']['ref']['key']!=original['payload']['version']['ref']['key']),None)
        if other is not None:
            collision=copy.deepcopy(other)
            collision['payload']['version']['ref']['global_write_sequence']=original['payload']['version']['ref']['global_write_sequence']
            collision['payload']['version']['ref']['store_epoch']=original['payload']['version']['ref']['store_epoch']
            collision['payload']['arrival']=copy.deepcopy(original['payload']['arrival'])
            edited=copy.deepcopy(records);edited.insert(index+1,collision)
            yield {'name':f'{scenario}-counter-key-collision','origin':'capture-defect',
                'family':'counter-key-collision','truth':'source-rejection','paired_control':scenario,
                'certificate':{'predicate':'one store epoch/global write counter denotes two different keys',
                    'at':index+2,'first_ref':original['payload']['version']['ref'],
                    'second_ref':collision['payload']['version']['ref'],'expected_property':'source'},'records':edited}
    for index,record in definitions[:limit]:
        duplicate=copy.deepcopy(record)
        writer=duplicate['payload']['version']['written_by']
        if writer['$tag']=='Node':
            writer['payload']['name']='different-writer'
        elif writer['$tag']=='Activation':
            writer['payload']['activation_id']='different-writer'
        else:
            writer['payload']['name']='different-writer'
        edited=copy.deepcopy(records);edited.insert(index+1,duplicate)
        yield {'name':f'{scenario}-conflicting-writer-{index:05}', 'origin':'capture-defect',
            'family':'conflicting-writer','truth':'source-rejection','paired_control':scenario,
            'certificate':{'predicate':'one immutable exact reference has two different writers',
                'at':index+2,'ref':record['payload']['version']['ref'],
                'original_writer':record['payload']['version']['written_by'],
                'replacement_writer':writer,'expected_property':'source'},'records':edited}
    # The externally admitted immutable definition is also a native integrity boundary.
    choices=[(i,r) for i,r in enumerate(records) if r['$tag']=='Knowledge']
    for index,record in choices[:limit]:
        edited=copy.deepcopy(records)
        duplicate=copy.deepcopy(record);value=duplicate['payload']['version']['value']['payload']
        field=next((k for k,v in value.items() if isinstance(v,(int,float,bool)) and not isinstance(v,dict)),None)
        if field is None:
            continue
        before=value[field];value[field]=not before if isinstance(before,bool) else before+1007
        edited.insert(index+1,duplicate)
        yield {'name':f'{scenario}-conflicting-definition-{index:05}', 'origin':'capture-defect',
            'family':'conflicting-definition','truth':'source-rejection','paired_control':scenario,
            'certificate':{'predicate':'one immutable exact reference has two different definitions',
                'at':index+2,'ref':record['payload']['version']['ref'],'field':field,'before':before,'after':value[field],
                'expected_property':'source'},'records':edited}


def verify_certificate(case, baseline):
    """Validate raw field witnesses without running the monitor/reference scorer."""
    c=case['certificate'];r=case['records'][c['at']-1]
    if case['family']=='counter-key-collision':
        a,b=c['first_ref'],c['second_ref']
        actual=r['payload']['version']['ref']
        return actual==b and a['store_epoch']==b['store_epoch'] and a['global_write_sequence']==b['global_write_sequence'] and a['key']!=b['key']
    if case['family'] in ('conflicting-definition','conflicting-writer'):
        found=[x['payload']['version'] for x in case['records'] if x['$tag']=='Knowledge'
               and ref_key(x['payload']['version']['ref'])==ref_key(c['ref'])]
        return len(found)==2 and found[0]!=found[1]
    if case['family']=='unknown-cause':
        cause=r['payload']['activation']['caused_by']
        return cause==c['replacement'] and not any(phase(x,'Event') and
            x['payload']['step']['payload']['emission']==cause['payload']
            for x in case['records'][:c['at']-1])
    if case['family']=='reused-publication':
        cause=r['payload']['activation']['caused_by']
        earlier=[x for x in case['records'][:c['at']-1] if phase(x,'Start')
                 and x['payload']['activation']['role']==r['payload']['activation']['role']
                 and x['payload']['activation']['caused_by']==cause]
        return bool(earlier) and cause==c['replacement']
    target=c['replacement'];known=[x['payload']['version']['ref'] for x in case['records'][:c['at']-1]
                                 if x['$tag']=='Knowledge']
    if case['family']=='unknown-reference':
        return ref_key(target) not in map(ref_key,known) and target in refs(r)
    if case['family']=='unacquired-citation':
        aid=r['payload']['activation']['activation_id']
        held=[ref for x in case['records'][:c['at']-1] if phase(x) and
              x['payload']['activation']['activation_id']==aid and x['payload']['step']['$tag'] in ('Read','Write')
              for ref in refs(x)]
        return target in refs(r) and ref_key(target) not in map(ref_key,held) and ref_key(target) in map(ref_key,known)
    if case['family']=='handoff':
        cause=r['payload']['activation']['caused_by']
        if cause['$tag']!='Some':
            return False
        publication=next((x for x in case['records'][:c['at']-1] if phase(x,'Event') and
            x['payload']['step']['payload']['emission']==cause['payload']),None)
        cited=[] if publication is None else [ref for ref in refs(publication) if ref['key']==target['key']]
        return len(cited)==1 and target in refs(r) and ref_key(target)!=ref_key(cited[0]) and ref_key(target) in map(ref_key,known)
    latest=next((ref for ref in reversed(known) if ref['key']==target['key']),None)
    return latest is not None and target in refs(r) and ref_key(target)!=ref_key(latest)
