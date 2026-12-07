"""Retained standalone intact-API boundary programs on native v2 admission.

These complement injections into actual application callbacks. Every record is
admitted by current NodeObservation/MemoryJournal with the application codec.
Whole-run membership comes from independent raw-prefix witnesses, not outputs.
"""
from __future__ import annotations
import copy
import hashlib
import json
import random

from rpclpy.rpio_observation.journal import MemoryJournal
from rpclpy.rpio_observation.observation import NodeObservation
from rpclpy.rpio_observation.outcomes import Aborted, Monitored
from managing_system import messages as m
from managing_system.observation_codec import CODEC
from native_projection import plain
from execution_population import CLASSES
from witnesses import POLICY

TOPICS={'Analysis':'observation_recorded','Plan':'anomaly_detected',
        'Legitimate':'plan_generated','Execute':'plan_validated'}


class Harness:
    def __init__(self,name):
        self.backend=MemoryJournal();self.backend.create('api-'+name)
        self.nodes={role:NodeObservation(role,{'namespace':name,'role':role,'producer':role,
            'loop':['screw_detection'],'codec':CODEC},self.backend)
            for role in ('Monitor','Analysis','Plan','Legitimate','Execute')}
        for cls in (m.ActiveModel,m.EntropyHistory,m.RunningAvgEntropy,m.InPlanning,m.ReplanningCounter):
            self.nodes['Monitor'].write(cls())
        for node in self.nodes.values():node.start()
        self.frames=0

    def call(self,role,topic,function,stamps=None):
        return self.nodes[role].wrap('event',topic,function)(json.dumps(stamps or {}))

    def frame(self):
        self.frames+=1;node=self.nodes['Monitor'];stamps={}
        def run(_):
            value=m.FrameRef();value.frame_path=f'boundary-{self.frames}.png'
            node.write(value)
            stamps.update(node.publish('event','observation_recorded',{}, {'frame':value}))
            return Monitored(value)
        self.call('Monitor','sensor_data_received',run)
        return stamps

    def records(self):
        if any(n.failed for n in self.nodes.values()):raise AssertionError('intact API observation failed')
        return [json.loads(line) for line in self.backend.records()[1]]


def publication(h,consumer):
    if consumer=='Analysis':return h.frame()
    parent={'Plan':'Analysis','Legitimate':'Plan','Execute':'Legitimate'}[consumer]
    stamps=publication(h,parent);sent={}
    def run(_):
        node=h.nodes[parent]
        if parent=='Analysis':
            node.read(m.FrameRef);value=m.ReplanningCounter();node.write(value);evidence={'counter':value}
        elif parent=='Plan':
            node.read(m.ReplanningCounter);value=m.CandidateModel();value.model_id=2;node.write(value);evidence={'plan':value}
        else:
            candidate=node.read(m.CandidateModel);value=m.LegitResult();value.is_legit=True;value.candidate_model_id=2
            node.write(value);evidence={'plan':candidate,'result':value}
        sent.update(node.publish('event',TOPICS[consumer],{},evidence))
        return Aborted('boundary publisher')
    h.call(parent,TOPICS[parent],run,stamps)
    return sent


def call(h,role,fn):
    stamps={} if role=='Monitor' else publication(h,role)
    return h.call(role,'sensor_data_received' if role=='Monitor' else TOPICS[role],
                  lambda _:fn(h.nodes[role]) or Aborted('boundary program'),stamps)


def value_pool(captures):
    pool={}
    for records in captures:
        for r in records:
            if r['$tag']=='Knowledge':
                v=r['payload']['version'];pool.setdefault(v['ref']['key'],[]).append(plain(v['value']['payload']))
    return pool


def draw(pool,key,seed,site):
    rank=hashlib.sha256(f'{seed}:{site}:{key}'.encode()).hexdigest()
    return copy.deepcopy(random.Random(int(rank,16)).choice(pool[key]))


def case(h,name,family,truth,certificate,control=None):
    return {'name':name,'family':family,'origin':'api-execution','truth':truth,
            'certificate':certificate,'paired_control':control,'records':h.records(),
            'journal_clock':h.backend.clock}


def cases(pool,seeds=(0,1)):
    for seed in seeds:
        for role in ('Monitor','Analysis','Plan','Legitimate','Execute'):
            control=f'api-control-{role}-s{seed}';h=Harness(control)
            call(h,role,lambda node:None)
            if role=='Monitor':h.frame()
            yield case(h,control,'api-policy-control','valid-control',{'predicate':'intact role boundary without extra access'})
            for mode in ('read','write'):
                for key,cls in CLASSES.items():
                    name=f'api-policy-{mode}-{role}-{key}-s{seed}';h=Harness(name);focus=[]
                    def access(node):
                        if mode=='read':node.read(cls)
                        else:
                            if [role,key] in POLICY['rmw']:node.read(cls)
                            value=cls()
                            if key in pool:value.__dict__.update(draw(pool,key,seed,name))
                            node.write(value)
                        focus.append(len(h.records()))
                    call(h,role,access)
                    forbidden=key not in POLICY['reads' if mode=='read' else 'writes'].get(role,[])
                    yield case(h,name,'api-policy-'+mode,'fault' if forbidden else 'valid-control',
                        {'predicate':'actual intact API access outside policy' if forbidden else 'matched policy-permitted API access',
                         'at':focus[0],'role':role,'key':key,'kind':mode,
                         'expected_property':'p6' if mode=='read' else 'p5','expected_violation':forbidden},control)
        for role,key in POLICY['rmw']:
            cls=CLASSES[key]
            for length in (1,2,4):
                for family in ('rmw-conflict','read-cohort'):
                    for fault in (False,True):
                        name=f'api-{family}-{role}-{key}-n{length}-s{seed}-'+('fault' if fault else 'control')
                        h=Harness(name);focus=[]
                        def competitor(node):
                            current=node.read(cls);current.__dict__.update(draw(pool,key,seed,name));node.write(current)
                        def outer(node):
                            base=node.read(cls);focus.append(len(h.records()))
                            if fault or family=='read-cohort':
                                for _ in range(length):call(h,role,competitor)
                            if family=='read-cohort':
                                if not fault:node.write(m.InPlanning())
                                node.read(cls)
                            else:node.write(base)
                            focus.append(len(h.records()))
                        call(h,role,outer)
                        if family=='rmw-conflict' and not fault:
                            for _ in range(length):call(h,role,competitor)
                        yield case(h,name,family,'fault' if fault else 'valid-control',
                            {'predicate':'nested intact API updates between read/update' if family=='rmw-conflict' else 'nested intact API updates across read-only cohort',
                             'at':focus[-1],'reads':focus,'role':role,'key':key,
                             'expected_property':'p7' if family=='rmw-conflict' else 'p2','expected_violation':fault},
                            name.removesuffix('fault')+'control' if fault else None)
