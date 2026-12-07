"""Faults and matched controls performed through the actual callback API."""
from __future__ import annotations
import contextlib
import json

from rpclpy.rpio_observation.observation import NodeObservation
from managing_system import messages as m
from population import phase

CLASSES = {key:getattr(m,key) for key in ('FrameRef','ActiveModel','EntropyHistory',
    'RunningAvgEntropy','InPlanning','ReplanningCounter','Detections',
    'CandidateModel','LegitResult','ActionCommand')}


def sites(records, policy):
    counts={}
    for at,record in enumerate(records,1):
        if not phase(record):
            continue
        p=record['payload'];kind=p['step']['$tag']
        if kind not in ('Read','Write'):
            continue
        role,key=p['activation']['role'],p['step']['payload']['key']
        address=(role,kind,key)
        counts[address]=counts.get(address,0)+1
        base={'role':role,'kind':kind,'key':key,'ordinal':counts[address],'nominal_at':at}
        if counts[address]==1:
            for mode in ('extra-read','extra-write'):
                for target in CLASSES:
                    allowed=target in policy['reads' if mode=='extra-read' else 'writes'].get(role,[])
                    yield {**base,'family':mode,'target':target,
                           'truth':'valid-control' if allowed else 'fault'}
        if kind=='Read' and (role,key) in (('Analysis','EntropyHistory'),('Legitimate','ReplanningCounter')):
            yield {**base,'family':'rmw-interleaving','target':key,'truth':'fault'}
        if kind=='Read' and (role,key)==('Analysis','FrameRef'):
            yield {**base,'family':'handoff-interleaving','target':key,'truth':'fault'}



class Injection:
    def __init__(self,site):
        self.site=site
        self.fired=False
        self.seen=0
        self.ledger=[]

    @contextlib.contextmanager
    def installed(self,driver):
        original_read,original_write=NodeObservation.read,NodeObservation.write
        site=self.site
        def fire(node):
            self.fired=True
            family=site['family'];cls=CLASSES[site['target']]
            before=len(node.backend.records()[1]);aid=node._current('injection proof').start_seq
            if family=='extra-read':
                original_read(node,cls)
            elif family=='extra-write':
                obj=cls();current=node.backend.current(cls.name)
                if current:
                    obj.__dict__.update(json.loads(current)['value'])
                if (node.role,cls.name) in (('Analysis','EntropyHistory'),('Legitimate','ReplanningCounter')):
                    original_read(node,cls)
                original_write(node,obj)
            elif family in ('rmw-interleaving','handoff-interleaving'):
                if driver.trial.config['Monitor_Config']['Event_Manager_Config']['protocol']!='local':
                    raise ValueError('nested interleavings require LocalBus; use local or Redis-store')
                if node.role=='Legitimate':
                    cause=node._current('nested delivery').caused_by
                    payload={'observation_epoch':node.epoch,'activation_id':cause['activation_id'],
                             'sequence_no':cause['ordinal'],'_observation_emission':cause}
                    driver.sensor.publish_event('plan_generated',payload)
                else:
                    driver.sensor.emit('pc_screen',{'x':0.0})
                self.ledger.append({'at':None,'activation':aid,'role':node.role,'key':cls.name,
                                   'kind':'Write' if family=='rmw-interleaving' else 'Read',
                                   'before_admissions':before,'intervening_admissions':len(node.backend.records()[1])-before})
                return
            after=node.backend.records()[1]
            added=[json.loads(line) for line in after[before:]]
            kind='Read' if family=='extra-read' else 'Write'
            actual=[(before+i+1,r) for i,r in enumerate(added)
                    if phase(r,kind) and r['payload']['activation']['activation_id']==aid
                    and r['payload']['step']['payload']['key']==site['target']]
            if len(actual)!=1:
                raise AssertionError('injected access must identify one actual admission')
            self.ledger.append({'at':actual[0][0],'activation':aid,'role':node.role,'key':cls.name,'kind':kind})
        def hit(node,kind,key):
            if not self.fired and node.role==site['role'] and kind==site['kind'] and key==site['key']:
                self.seen+=1
                return self.seen==site['ordinal']
            return False
        def read(node,cls):
            matched=hit(node,'Read',cls.name)
            if matched and site['family']=='handoff-interleaving':
                fire(node)
            value=original_read(node,cls)
            if matched and site['family']!='handoff-interleaving':
                fire(node)
            return value
        def write(node,obj):
            matched=hit(node,'Write',obj.name)
            result=original_write(node,obj)
            if matched:
                fire(node)
            return result
        NodeObservation.read,NodeObservation.write=read,write
        try:
            yield self
        finally:
            NodeObservation.read,NodeObservation.write=original_read,original_write

    def certificate(self,records,policy):
        if not self.fired or len(self.ledger)!=1:
            raise AssertionError('operator site was not reached exactly once')
        proof=self.ledger[0]
        if self.site['family'] in ('rmw-interleaving','handoff-interleaving'):
            from population import refs
            from native_projection import ref_key
            candidates=[(at,r) for at,r in enumerate(records,1) if phase(r,proof['kind'])
                        and r['payload']['activation']['activation_id']==proof['activation']
                        and r['payload']['step']['payload']['key']==proof['key']]
            # Address the original targeted acquisition, then its following update.
            if self.site['family']=='rmw-interleaving':
                selected=[(at,r) for at,r in enumerate(records,1) if phase(r,'Read')
                    and r['payload']['activation']['activation_id']==proof['activation']
                    and r['payload']['step']['payload']['key']==proof['key']]
                if not selected or not candidates:
                    raise AssertionError('interleaving lost the original update/base')
                at,r=next((at,r) for at,r in candidates if at>selected[0][0])
                bases=[x for x in records[:at-1] if phase(x) and
                    x['payload']['activation']['activation_id']==proof['activation'] and
                    x['payload']['step']['$tag'] in ('Read','Write') and
                    x['payload']['step']['payload']['key']==proof['key']]
                commits=[x for x in records[:at-1] if phase(x,'Write') and
                    x['payload']['step']['payload']['key']==proof['key']]
                if not bases or not commits or not refs(bases[-1]) or not refs(commits[-1]):
                    raise AssertionError('interleaving lacks raw update premises')
                base,latest=refs(bases[-1])[0],refs(commits[-1])[0]
                if ref_key(base)==ref_key(latest):
                    raise AssertionError('nested execution did not stale the actual update base')
                return {**proof,'at':at,'predicate':'actual nested callback commits after the update base was acquired',
                        'base':base,'latest_before_update':latest,'expected_property':'p7','expected_violation':True}
            at,r=next((at,r) for at,r in candidates if at>proof['before_admissions'])
            cause=r['payload']['activation']['caused_by']['payload']
            publication=next(x for x in records[:at-1] if phase(x,'Event') and
                x['payload']['step']['payload']['emission']==cause)
            cited=[ref for ref in refs(publication) if ref['key']==proof['key']]
            if len(cited)!=1 or not refs(r) or ref_key(cited[0])==ref_key(refs(r)[0]):
                raise AssertionError('nested execution did not change the actually acquired handoff version')
            return {**proof,'at':at,'predicate':'actual nested callback advances the store before the consumer acquisition',
                    'published':cited[0],'selected':refs(r)[0],'expected_property':'p4','expected_violation':True}
        r=records[proof['at']-1]
        if not phase(r,proof['kind']) or r['payload']['step']['payload']['key']!=proof['key']:
            raise AssertionError('raw capture does not contain the actual injected access')
        if r['payload']['activation']['activation_id']!=proof['activation']:
            raise AssertionError('injected callback identity does not match')
        forbidden=proof['key'] not in policy['reads' if proof['kind']=='Read' else 'writes'].get(proof['role'],[])
        if forbidden != (self.site['truth']=='fault'):
            raise AssertionError('fixed access policy does not agree with the source certificate')
        return {**proof,'predicate':'actual callback access is outside declared policy' if forbidden else 'matched declared access control',
                'expected_property':'p6' if proof['kind']=='Read' else 'p5','expected_violation':forbidden}
