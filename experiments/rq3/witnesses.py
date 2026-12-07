"""Raw native-field witnesses before projection or monitor evaluation.

Policy-permitted operations can still break handoff/update/snapshot conditions.
Discovery labels whole-run membership, then each certificate is rechecked from
its raw prefix. Native immutable/source premises are checked separately.
"""
from __future__ import annotations
import json
from pathlib import Path
from population import phase, refs
from native_projection import ref_key

POLICY=json.loads((Path(__file__).parent/'campaign-policy.json').read_text())


def aid(record):
    a=record['payload']['activation']
    return a['run_id'],a['activation_id']


def cause(record):
    a=record['payload']['activation'];c=a['caused_by']
    return None if c['$tag']=='None' else (a['run_id'],c['payload']['activation_id'],c['payload']['ordinal'])


def commits(records):
    """First startup admission and actual Phase.Write commit positions."""
    seen=set()
    for at,r in enumerate(records,1):
        if r['$tag']=='Knowledge':
            v=r['payload']['version'];k=ref_key(v['ref'])
            if v['written_by']['$tag']=='Node' and k not in seen:
                seen.add(k);yield at,v['ref']
        elif phase(r,'Write'):
            selected=refs(r)
            if len(selected)==1:
                k=ref_key(selected[0])
                if k not in seen:
                    seen.add(k);yield at,selected[0]


def selected(record):
    values=refs(record)
    return values[0] if values else None


def identity(ref):
    return ref_key(ref) if ref is not None else None


def reader(record):
    a=record['payload']['activation']
    loop=a['loop']
    return a['run_id'],tuple(loop) if isinstance(loop,list) else loop,a.get('producer',a['role'])


def publication(prefix, consumer):
    c=cause(consumer)
    return next((r for r in reversed(prefix) if phase(r,'Event') and
        (r['payload']['activation']['run_id'],r['payload']['step']['payload']['emission']['activation_id'],
         r['payload']['step']['payload']['emission']['ordinal'])==c),None)


def verify(records, certificate):
    """Evaluate one local field predicate from the retained raw prefix."""
    at=certificate['at'];r=records[at-1];prefix=records[:at-1]
    kind=certificate['predicate'];key=certificate.get('key');role=r['payload'].get('activation',{}).get('role')
    committed=list(commits(prefix));positions={identity(ref):pos for pos,ref in committed}
    newest=next((ref for _,ref in reversed(committed) if ref['key']==key),None)
    if kind=='freshness':
        return phase(r,'Read') and identity(selected(r))!=identity(newest)
    if kind=='read-policy':
        return phase(r,'Read') and (key not in POLICY['reads'].get(role,[]) or r['payload']['activation'].get('producer',role)!=role)
    if kind=='write-policy':
        if r['$tag']=='Knowledge':
            v=r['payload']['version']
            return v['written_by']['$tag']=='Node' and (v['written_by']['payload']['name']!='Monitor' or key not in POLICY['startup_monitor'])
        return phase(r,'Write') and (key not in POLICY['writes'].get(role,[]) or r['payload']['activation'].get('producer',role)!=role)
    if kind=='snapshot':
        acquisitions=[records[p-1] for p in certificate['reads']]
        intervals=[]
        for acquisition in acquisitions:
            ref=selected(acquisition);k=acquisition['payload']['step']['payload']['key']
            if ref is None:
                end=min((p for p,v in committed if v['key']==k),default=at+1)
                intervals.append((0,end))
            elif identity(ref) in positions:
                start=positions[identity(ref)]
                end=min((p for p,v in committed if v['key']==k and p>start),default=at+1)
                intervals.append((start,end))
            else:
                return False
        return bool(intervals) and max(p[0] for p in intervals)>=min(p[1] for p in intervals)
    if kind=='regression':
        old=next((x for x in reversed(prefix) if phase(x,'Read') and reader(x)==reader(r)
                  and x['payload']['step']['payload']['key']==key),None)
        if old is None or selected(old) is None or identity(selected(old)) not in positions:
            return False
        current=selected(r)
        return current is None or (identity(current) in positions and positions[identity(current)]<positions[identity(selected(old))])
    if kind=='rmw':
        base=next((x for x in reversed(prefix) if phase(x) and aid(x)==aid(r) and
                   x['payload']['step']['$tag'] in ('Read','Write') and x['payload']['step']['payload']['key']==key),None)
        return base is not None and identity(selected(base))!=identity(newest)
    if kind=='handoff':
        pub=publication(prefix,r)
        cited=[] if pub is None else [ref for ref in refs(pub) if ref['key']==key]
        return bool(cited) and all(identity(ref)!=identity(selected(r)) for ref in cited)
    if kind=='reuse':
        pub=publication(prefix,r)
        return pub is not None and any(phase(x,'Start') and cause(x)==cause(r) and
            x['payload']['activation']['role']==role for x in prefix)
    if kind=='local':
        target=certificate['ref']
        held=[ref for x in prefix if phase(x) and aid(x)==aid(r) and
              x['payload']['step']['$tag'] in ('Read','Write') for ref in refs(x)]
        return target in refs(r) and identity(target) not in map(identity,held)
    if kind=='origin':
        target=certificate['ref']
        return identity(target) not in positions
    raise ValueError('unknown raw predicate '+kind)


def discover(records):
    """Find witnesses in one pass, then recheck each from its raw prefix."""
    cohorts={};latest={};origins={};ends={};first={};last={};bases={};pubs={};used=set();held={};out={}
    def retain(prop,predicate,at,**fields):
        if prop not in out:
            out[prop]={'property':prop,'predicate':predicate,'at':at,'expected_violation':True,**fields}
    def commit(at,ref):
        key=ref['key'];rid=identity(ref)
        if rid in origins:return
        if key in latest:ends[identity(latest[key])]=at
        origins[rid]=at;latest[key]=ref;first.setdefault(key,at)
    for at,r in enumerate(records,1):
        if r['$tag']=='Knowledge':
            v=r['payload']['version'];ref=v['ref']
            if v['written_by']['$tag']=='Node':
                if v['written_by']['payload']['name']!='Monitor' or ref['key'] not in POLICY['startup_monitor']:
                    retain('p5','write-policy',at,key=ref['key'])
                commit(at,ref)
            continue
        if not phase(r):continue
        a=aid(r);role=r['payload']['activation']['role'];producer=r['payload']['activation'].get('producer',role)
        step=r['payload']['step'];kind=step['$tag'];key=step.get('payload',{}).get('key');ref=selected(r)
        if kind=='Read':
            if identity(ref)!=identity(latest.get(key)):retain('p1','freshness',at,key=key)
            cohort=cohorts.setdefault(a,[]);cohort.append((at,key,ref))
            intervals=[]
            for _,k,v in cohort:
                if v is None:intervals.append((0,first.get(k,at+1)))
                elif identity(v) in origins:intervals.append((origins[identity(v)],ends.get(identity(v),at+1)))
                else:break
            if len(intervals)==len(cohort) and max(x[0] for x in intervals)>=min(x[1] for x in intervals):
                retain('p2','snapshot',at,reads=[x[0] for x in cohort])
            partition=(*reader(r),key);old=last.get(partition)
            if old is not None and identity(old) in origins and (ref is None or identity(ref) in origins):
                if ref is None or origins[identity(ref)]<origins[identity(old)]:retain('p3','regression',at,key=key)
            last[partition]=ref;bases[a,key]=ref
            if key not in POLICY['reads'].get(role,[]) or producer!=role:retain('p6','read-policy',at,key=key)
            pub=pubs.get(cause(r));cited=[] if pub is None else [v for v in refs(pub) if v['key']==key]
            if key in POLICY['handoff'].get(role,{}).get('keys',[]) and cited and all(identity(v)!=identity(ref) for v in cited):
                retain('p4','handoff',at,key=key)
        if kind=='Write':
            if key not in POLICY['writes'].get(role,[]) or producer!=role:retain('p5','write-policy',at,key=key)
            if [role,key] in POLICY['rmw'] and (a,key) in bases and identity(bases[a,key])!=identity(latest.get(key)):
                retain('p7','rmw',at,key=key)
            cohorts[a]=[];bases[a,key]=ref
        if kind=='Start' and cause(r) in pubs:
            boundary=(cause(r),role)
            if boundary in used:
                retain('p8','reuse',at);retain('p9','reuse',at)
            used.add(boundary)
        if kind=='Event':
            for v in refs(r):
                if identity(v) not in held.get(a,set()):retain('p9','local',at,ref=v)
        if kind in ('Read','Event'):
            for v in refs(r):
                if identity(v) not in origins:retain('p10','origin',at,ref=v)
        if kind in ('Read','Write'):
            held.setdefault(a,set()).update(identity(v) for v in refs(r))
        if kind=='Event':
            e=step['payload']['emission'];pubs[(a[0],e['activation_id'],e['ordinal'])]=r
        if kind=='Write' and ref is not None:commit(at,ref)
        if kind=='End':
            cohorts.pop(a,None);held.pop(a,None)
            bases={k:v for k,v in bases.items() if k[0]!=a}
    found=list(out.values())
    for certificate in found:
        if not verify(records,certificate):
            raise AssertionError('independent raw-prefix verification rejected discovered witness: '+str(certificate))
    return found


def classify(records, truth, certificate):
    if truth=='source-rejection':return truth,certificate,[]
    found=discover(records)
    if found:
        # Preserve the targeted proof and attach whole-run witnesses separately.
        first=found[0]
        if truth=='fault':
            revised={**certificate,'whole_run_fault':True,'classification':'independent raw prefix witnesses'}
        else:
            revised={'predicate':'independently verified whole-run witness after a policy-permitted access',
                     'at':first['at'],'expected_property':first['property'],'expected_violation':True,
                     'targeted_certificate':certificate,'whole_run_fault':True,
                     'classification':'independent raw prefix witnesses'}
        return 'fault',revised,found
    if truth=='fault':
        raise AssertionError('targeted fault has no independently verified raw whole-run witness')
    return 'valid-control',certificate,[]
