#!/usr/bin/env python3
"""Independent re-derivation of primary-case detections of a frozen full-catalogue run.

Stdlib only; read-only on RUN. Run as ``python3 -I verify_detections.py [RUN]``.

It deliberately does not import campaign.py/replay.py and does not read the
scorer's ``findings.json`` or result fields to decide credit. Inputs used:

* frozen/plan.json, frozen/cases.json (expected outputs, attribution, windows);
* journals (captures/<id>/journal.jsonl, mutants/<id>/journal.jsonl) for row
  times, record counts and SHA-256;
* mutants/<id>/certificate.json (effect_index, index_map) and mutant.json;
* captures/<id>/oracle.json (predicate.established, anchors, judged_interval);
* replays/*/replay.json only to locate the replay whose ``sha256`` and
  ``journal_clock`` match the journal; truth values are parsed from each
  root's raw ``stdout.txt.gz`` (``name[row] = value``).

results.jsonl is read only at the end, to compare the scorer's outcome and
credited (name, row) with the recomputation.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import re
import sys
from pathlib import Path

RUN = Path(sys.argv[1]) if len(sys.argv) > 1 else (Path(__file__).resolve().parent / "run")
ROOTS = ('strengthened',)
ATTR = 'strengthened-attribution'
HORIZON = 120.0
# DESIGN/plan crediting_rules: integrity and informational outputs are never credited;
# the aggregate alarms are broad and never class-specific evidence.
NEVER = {'journal_invalid', 'journal_incomplete', 'startup_incomplete', 'callback_ended',
         'active_activations', 'recovery_pending'}
BROAD = {'violation', 'warning', 'ever_violation', 'ever_warning', 'safety_violation',
         'conformance_violation'}
LINE = re.compile(r'^([A-Za-z_][A-Za-z0-9_]*)\[(\d+)\] = (.*)$')


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load_json(path):
    return json.loads(Path(path).read_text())


class Journal:
    def __init__(self, path):
        self.path = Path(path)
        self.lines = self.path.read_text().splitlines()
        self.n = len(self.lines)
        self.sha = sha(path)
        self.times, self.missing_time = [], 0
        last = None
        for line in self.lines:
            t = json.loads(line).get('payload', {}).get('arrival', {}).get('journal_time')
            if t is None:
                self.missing_time += 1
                t = last
            last = float(t)
            self.times.append(last)

    def last_row_within(self, start, seconds):
        t0 = self.times[start]
        return max(r for r in range(start, self.n) if self.times[r] <= t0 + seconds + 1e-12)


_REPLAY_INDEX = None


def replay_dir(journal: Journal, clock):
    global _REPLAY_INDEX
    if _REPLAY_INDEX is None:
        _REPLAY_INDEX = {}
        for p in sorted((RUN / 'replays').glob('*/replay.json')):
            d = load_json(p)
            _REPLAY_INDEX.setdefault((d.get('sha256'), d.get('journal_clock')), []).append((p.parent, d))
    hits = _REPLAY_INDEX.get((journal.sha, clock), [])
    if len(hits) != 1:
        raise RuntimeError(f'{journal.path}: {len(hits)} replays for sha {journal.sha[:12]} clock {clock}')
    return hits[0]


_TRUTH = {}


def truth(rdir: Path, root, n):
    """root -> {output: set(rows true)} parsed from raw stdout; checks completeness."""
    key = (rdir, root)
    if key in _TRUTH:
        return _TRUTH[key]
    rows, problems = {}, []
    with gzip.open(rdir / root / 'stdout.txt.gz', 'rt') as fh:
        for line in fh:
            m = LINE.match(line.rstrip('\n'))
            if not m:
                if line.strip():
                    problems.append(f'unparsed line {line[:60]!r}')
                continue
            name, r, v = m.group(1), int(m.group(2)), m.group(3).strip()
            rows.setdefault(name, {})
            if r in rows[name]:
                problems.append(f'duplicate {name}[{r}]')
            rows[name][r] = v
    for name, vals in rows.items():
        if set(vals) != set(range(n)):
            problems.append(f'{name}: rows {len(vals)} != {n}')
    out = {name: {r for r, v in vals.items() if v == 'true'} for name, vals in rows.items()}
    # cross-check against the pipeline's findings.json (consistency only, never used for credit)
    fj = rdir / root / 'findings.json'
    if fj.exists():
        f = {k: set(v) for k, v in load_json(fj).items()}
        mine = {k: v for k, v in out.items() if v}
        if f != mine:
            problems.append('findings.json differs from stdout truth')
    _TRUTH[key] = (out, problems)
    return _TRUTH[key]


def side(journal: Journal, clock):
    rdir, meta = replay_dir(journal, clock)
    probs = []
    if meta.get('records') != journal.n:
        probs.append(f"replay records {meta.get('records')} != journal {journal.n}")
    t = {}
    for root in ROOTS + (ATTR,):
        st = (meta['results'].get(root) or {}).get('status')
        if st != 'complete':
            probs.append(f'{root} status {st}')
        rows, p = truth(rdir, root, journal.n)
        t[root] = rows
        probs += [f'{root}: {x}' for x in p]
    if t['strengthened'].get('responsibility_late', set()) != t[ATTR].get('responsibility_late', set()):
        probs.append('attribution root responsibility_late differs from strengthened')
    return {'journal': journal, 'replay': rdir.name, 'truth': t, 'problems': probs}


def _first_name(x):
    if isinstance(x, dict):
        if isinstance(x.get('name'), str):
            return x['name']
        for v in x.values():
            n = _first_name(v)
            if n:
                return n
    elif isinstance(x, list):
        for v in x:
            n = _first_name(v)
            if n:
                return n
    return None


def skeleton(line):
    """Identity of a record that survives renumbering: kind, key or activation/role/step/name."""
    d = json.loads(line)
    tag, p = d.get('$tag'), d.get('payload', {})
    if tag == 'Knowledge':
        return (tag, ((p.get('version') or {}).get('ref') or {}).get('key'))
    act, step = p.get('activation') or {}, p.get('step') or {}
    return (tag, act.get('activation_id'), act.get('role'), step.get('$tag'), _first_name(step))


# ----------------------------------------------------------------- journal edit
def check_journal_edit(case, cls, roots):
    mdir = RUN / 'mutants' / case['id']
    notes, blockers = [], []
    if (mdir / 'invalid.json').exists():
        return {r: {'outcome': 'invalid', 'why': 'invalid.json'} for r in roots}, ['mutant invalid'], []
    cert, mut = load_json(mdir / 'certificate.json'), load_json(mdir / 'mutant.json')
    M = Journal(mdir / 'journal.jsonl')
    bname = case['baseline']
    B = Journal(RUN / 'captures' / bname / 'journal.jsonl')
    if mut['sha256'] != M.sha or mut['records'] != M.n:
        blockers.append('mutant.json sha/records do not match mutant journal')
    if mut.get('baseline_sha256') != B.sha:
        blockers.append('mutant.json baseline_sha256 does not match baseline capture')
    boracle = load_json(RUN / 'captures' / bname / 'oracle.json')
    if not (boracle.get('predicate') or {}).get('established'):
        blockers.append(f'baseline {bname} predicate not established')
    e, imap = cert['effect_index'], cert['index_map']
    if len(imap) != B.n:
        blockers.append(f'index_map length {len(imap)} != baseline records {B.n}')
    origin = [None] * M.n
    for b, m in enumerate(imap):
        if m is not None:
            if origin[m] is not None:
                blockers.append(f'index_map not injective at mutant {m}')
            origin[m] = b
    # independent certificate sanity: identical prefix before the effect, skeletons align
    pre_bad = [i for i in range(min(e, B.n)) if imap[i] != i or M.lines[i] != B.lines[i]]
    if pre_bad:
        blockers.append(f'prefix before effect_index differs at {pre_bad[:5]}')
    if e < B.n and origin[e] == e and M.lines[e] == B.lines[e]:
        blockers.append('record at effect_index is unchanged')
    skel_bad = sum(1 for m, b in enumerate(origin) if b is not None and skeleton(M.lines[m]) != skeleton(B.lines[b]))
    if skel_bad:
        notes.append(f'{skel_bad} aligned records with different skeleton (tag/key/role/step/name)')
    S, Bs = side(M, mut['journal_clock']), side(B, load_json(RUN / 'captures' / bname / 'trial.json')['journal_clock'])
    blockers += [f'mutant replay: {p}' for p in S['problems']] + [f'baseline replay: {p}' for p in Bs['problems']]
    horizon = case.get('horizon_s') or cls.get('horizon_s') or HORIZON
    te = M.times[e]
    last = M.last_row_within(e, horizon)
    covered = M.times[-1] - te >= horizon
    attribution = cls.get('attribution') or []
    out = {}
    for root in roots:
        names = [n for n in cls['expected'].get(root, [])]
        bad_names = [n for n in names if n in NEVER or n.startswith('pending_') or n in BROAD
                     or (n == 'responsibility_late' and not cls['fault_class'].startswith('MF-03'))]
        if bad_names:
            blockers.append(f'{root}: plan lists uncreditable/broad outputs {bad_names}')
        names = [n for n in names if n not in NEVER and not n.startswith('pending_')]
        if not names:
            out[root] = {'outcome': 'not-applicable-root'}
            continue
        if attribution and root != 'strengthened':
            out[root] = {'outcome': 'not-applicable-root'}
            continue
        st, bt = S['truth'][root], Bs['truth'][root]
        raised = {}
        for n in cls.get('inconclusive_if_baseline_raises') or []:
            hit = [origin[r] for r in range(e, last + 1) if origin[r] is not None and origin[r] in bt.get(n, set())]
            if hit:
                raised[n] = hit[:5]
        cands = []
        for n in names:
            for r in sorted(x for x in st.get(n, set()) if x >= e):
                if M.times[r] - te > horizon:
                    break
                b = origin[r]
                if b is not None and b in bt.get(n, set()):
                    continue
                if attribution:
                    ok = [a for a in attribution if r in S['truth'][ATTR].get(a, set())
                          and not (b is not None and b in Bs['truth'][ATTR].get(a, set()))]
                    if not ok:
                        continue
                cands.append((r, n))
                break
        res = {'effect': e, 'effect_time': te, 'baseline_row_of_effect': origin[e]}
        if raised:
            res.update(outcome='inconclusive', why=f'baseline-raises {raised}')
        elif cands:
            r, n = min(cands)
            b = origin[r]
            res.update(outcome='detected', name=n, row=r, names_at_row=sorted(x for y, x in cands if y == r), time=M.times[r], latency=M.times[r] - te,
                       aligned_baseline_row=b,
                       baseline_value_at_aligned=(b in bt.get(n, set())) if b is not None else None,
                       baseline_rows_of_output=len(bt.get(n, set())),
                       attribution=[a for a in attribution if r in S['truth'][ATTR].get(a, set())],
                       cofiring=sorted(k for k, v in S['truth'][ATTR].items() if k.startswith('mf') and k.endswith('_late')
                                       and k not in attribution and r in v) if attribution else [],
                       integrity=bool([x for x in st.get('journal_invalid', set()) if x <= r and
                                       not (origin[x] is not None and origin[x] in bt.get('journal_invalid', set()))]))
        elif not covered:
            res.update(outcome='inconclusive', why='horizon not covered')
        else:
            res.update(outcome='missed')
        out[root] = res
    return out, blockers, notes


# --------------------------------------------------------------------- scenario
def anchor_row(anchors, name, n):
    if name == 'journal_start':
        return 0
    if name == 'journal_end':
        return n - 1
    return anchors.get(name)


def check_scenario(case, cls, roots):
    notes, blockers = [], []
    sid = case.get('scenario', case['id'])
    d = RUN / 'captures' / sid
    oracle, trial = load_json(d / 'oracle.json'), load_json(d / 'trial.json')
    F = Journal(d / trial.get('journal_file', 'journal.jsonl'))
    if trial['record_count'] != F.n or trial['sha256'] != F.sha:
        blockers.append('fault trial.json sha/records mismatch')
    pred = oracle.get('predicate') or {}
    if pred.get('established') is not True:
        blockers.append(f'fault predicate not established: {pred.get("reason")}')
    anchors = (pred.get('facts') or {}).get('anchors') or {}
    ctl = case.get('paired_control') or cls.get('paired_control')
    cd = RUN / 'captures' / ctl
    coracle, ctrial = load_json(cd / 'oracle.json'), load_json(cd / 'trial.json')
    C = Journal(cd / ctrial.get('journal_file', 'journal.jsonl'))
    cpred = coracle.get('predicate') or {}
    if cpred.get('established') is not True:
        blockers.append(f'control {ctl} predicate not established: {cpred.get("reason")}')
    canchors = (cpred.get('facts') or {}).get('anchors') or {}
    # fault window from the case's own declaration, compared with the oracle's judged_interval
    win, fa = case.get('window'), case.get('fault_anchor')
    ji = oracle.get('judged_interval')
    if win and fa:
        lo = anchor_row(anchors, fa, F.n)
        if lo is None:
            blockers.append(f'fault anchor {fa} missing from oracle anchors')
            return {r: {'outcome': 'invalid'} for r in roots}, blockers, notes
        kind = win['kind']
        if kind == 'duration':
            D = float(win['seconds'])
            hi = F.last_row_within(lo, D)
        elif kind == 'to-anchor':
            hi = anchor_row(anchors, win['end_anchor'], F.n)
            D = F.times[hi] - F.times[lo]
        else:
            hi, D = lo, 0.0
    else:
        lo, hi = ji
        D = F.times[hi] - F.times[lo]
        kind = 'oracle'
    if ji and list(ji) != [lo, hi]:
        blockers.append(f'fault window [{lo},{hi}] != oracle judged_interval {ji}')
    ca = case.get('control_anchor')
    c0 = anchor_row(canchors, ca, C.n) if ca else None
    if c0 is None:
        blockers.append(f'control anchor {ca} missing')
        return {r: {'outcome': 'invalid'} for r in roots}, blockers, notes
    ccov = C.times[-1] - C.times[c0] >= D - 1e-12
    c1 = C.last_row_within(c0, D)
    S = side(F, trial['journal_clock'])
    Cs = side(C, ctrial['journal_clock'])
    blockers += [f'fault replay: {p}' for p in S['problems']] + [f'control replay: {p}' for p in Cs['problems']]
    eff = oracle.get('effect_index')
    attribution = cls.get('attribution') or []
    out = {}
    for root in roots:
        names = list(cls['expected'].get(root, []))
        bad_names = [n for n in names if n in NEVER or n.startswith('pending_') or n in BROAD
                     or (n == 'responsibility_late' and not cls['fault_class'].startswith('MF-03'))]
        if bad_names:
            blockers.append(f'{root}: plan lists uncreditable/broad outputs {bad_names}')
        names = [n for n in names if n not in NEVER and not n.startswith('pending_')]
        if not names or (attribution and root != 'strengthened'):
            out[root] = {'outcome': 'not-applicable-root'}
            continue
        st, ct = S['truth'][root], Cs['truth'][root]
        res = {'effect': eff, 'window': [lo, hi], 'window_kind': kind, 'D': D,
               'control': ctl, 'control_window': [c0, c1], 'control_covered': ccov}
        if not ccov:
            res.update(outcome='inconclusive', why='control-horizon')
            out[root] = res
            continue
        raised = {n: sorted(r for r in ct.get(n, set()) if c0 <= r <= c1)[:5]
                  for n in cls.get('inconclusive_if_baseline_raises') or []
                  if any(c0 <= r <= c1 for r in ct.get(n, set()))}
        cands, confounded = [], {}
        for n in names:
            rows = sorted(r for r in st.get(n, set()) if lo <= r <= hi)
            if attribution:
                rows = [r for r in rows if any(r in S['truth'][ATTR].get(a, set()) for a in attribution)]
            if not rows:
                continue
            loud = sorted(r for r in ct.get(n, set()) if c0 <= r <= c1)
            if loud:
                confounded[n] = loud[:5]
                continue
            cands.append((rows[0], n))
        if raised:
            res.update(outcome='inconclusive', why=f'baseline-raises {raised}')
        elif cands:
            r, n = min(cands)
            res.update(outcome='detected', name=n, row=r, names_at_row=sorted(x for y, x in cands if y == r), time=F.times[r], latency=F.times[r] - F.times[lo],
                       before_effect=(eff is not None and r < eff),
                       control_rows_anywhere=len(ct.get(n, set())),
                       fault_rows_before_window=len([x for x in st.get(n, set()) if x < lo]),
                       confounded_other=confounded,
                       integrity=bool([x for x in st.get('journal_invalid', set()) if x <= r]) and
                       not any(c0 <= x <= c1 for x in ct.get('journal_invalid', set())))
        elif confounded:
            res.update(outcome='inconclusive', why=f'control-confounded {confounded}')
        else:
            res.update(outcome='missed')
        out[root] = res
    return out, blockers, notes


# ------------------------------------------------------------------------- main
def main():
    plan = {c['fault_class']: c for c in load_json(RUN / 'frozen' / 'plan.json')['classes']}
    cases = {c['id']: c for c in load_json(RUN / 'frozen' / 'cases.json')['cases']}
    results = {}
    for line in (RUN / 'results.jsonl').read_text().splitlines():
        r = json.loads(line)
        results[r['case']] = r
    rows, disagreements, extra, pairs = [], [], {}, [0, 0]
    for fc in sorted(plan):
        cls = plan[fc]
        case = cases[cls['primary']]
        if case['mechanism'] != cls['mechanism'] and case['mechanism'] == 'journal-edit':
            disagreements.append((fc, '*', f'primary is a journal edit of a {cls["mechanism"]} class'))
        fn = check_journal_edit if case['mechanism'] == 'journal-edit' else check_scenario
        mine, blockers, notes = fn(case, cls, ROOTS)
        scorer = results[case['id']]['outcomes']
        extra[fc] = (case, mine, blockers, notes)
        for root in ROOTS:
            s = scorer[root]
            m = mine[root]
            so, mo = s['outcome'], m['outcome']
            sc = (s.get('credit') or {})
            scred = f"{sc.get('name')}[{sc.get('row')}]" if sc else ''
            mcred = f"{m.get('name')}[{m.get('row')}]" if mo == 'detected' else ''
            agree = so == mo and (so != 'detected' or (sc.get('row') == m.get('row')
                                                      and sc.get('name') in m.get('names_at_row', [])))
            if agree and so == 'detected' and sc.get('name') != m.get('name'):
                mcred = f"{sc.get('name')}[{m.get('row')}]"  # same row, tie among valid outputs
                m['tie'] = m['names_at_row']
            pairs[0] += 1
            pairs[1] += bool(agree)
            status = 'agree' if agree and not blockers else ('BLOCKER' if blockers else 'DISAGREE')
            if so == 'detected' or mo == 'detected':
                rows.append((fc, root, case['id'], case['mechanism'], so, scred, mo, mcred, status, m))
            if not agree:
                disagreements.append((fc, root, f'scorer {so} {scred} vs recomputed {mo} {mcred} {m.get("why", "")}'))
            if so == 'detected' and mo == 'detected' and bool(s.get('integrity_also_raised')) != bool(m.get('integrity')):
                disagreements.append((fc, root, f"integrity_also_raised scorer {s.get('integrity_also_raised')} vs recomputed {m.get('integrity')}"))
            if blockers and (so == 'detected'):
                disagreements.append((fc, root, 'blockers: ' + '; '.join(sorted(set(blockers)))))
    # ---- report
    for root in ROOTS:
        sel = [r for r in rows if r[1] == root]
        sd = sum(1 for r in sel if r[4] == 'detected')
        ag = sum(1 for r in sel if r[4] == 'detected' and r[8] == 'agree')
        print(f'\n== {root}: scorer detected {sd}; recomputed detected '
              f'{sum(1 for r in sel if r[6] == "detected")}; agreeing detected credits {ag}')
        print(f'{"class":18} {"case":34} {"mech":5} {"scorer":28} {"recomputed":28} {"t_eff":>9} {"lat_s":>7} '
              'status / flags')
        for fc, _, cid, mech, so, scred, mo, mcred, status, m in sel:
            flags = []
            if mo == 'detected':
                if mech == 'journal-edit':
                    flags.append(f"alignedB={m['aligned_baseline_row']}:{m['baseline_value_at_aligned']}")
                    flags.append(f"Brows={m['baseline_rows_of_output']}")
                    if m.get('attribution'):
                        flags.append('attr=' + ','.join(m['attribution']))
                    if m.get('cofiring'):
                        flags.append('cofiring=' + ','.join(m['cofiring']))
                else:
                    flags.append(f"win={m['window']}/{m['window_kind']} ctl={m['control']}{m['control_window']}")
                    flags.append(f"ctl_rows_anywhere={m['control_rows_anywhere']}")
                    if m['before_effect']:
                        flags.append('CREDIT-BEFORE-EFFECT')
                    if m['fault_rows_before_window']:
                        flags.append(f"fault_rows_before_window={m['fault_rows_before_window']}")
                    if m['confounded_other']:
                        flags.append(f"confounded_other={list(m['confounded_other'])}")
                if m.get('integrity'):
                    flags.append('integrity_also')
                if m.get('tie'):
                    flags.append('tie=' + ','.join(m['tie']))
            t = f"{m.get('effect_time', 0) or 0:9.2f}" if mech == 'journal-edit' else f"{'':9}"
            lat = f"{m['latency']:7.2f}" if mo == 'detected' else f"{'':7}"
            print(f'{fc:18} {cid:34} {mech[:5]:5} {so[:9] + " " + scred:28} {mo[:9] + " " + mcred:28} {t} {lat} '
                  f'{status} {" ".join(flags)}')
    print(f'\n== primary (class, root) outcomes recomputed: {pairs[1]}/{pairs[0]} agree with the scorer '
          '(all buckets, credited row and output)')
    print('\n== certificate/replay notes')
    for fc, (case, mine, blockers, notes) in sorted(extra.items()):
        for x in notes:
            print(f'{fc}: note: {x}')
        for x in sorted(set(blockers)):
            print(f'{fc}: blocker: {x}')
    print('\n== disagreements')
    for d in disagreements:
        print(' | '.join(d))
    if not disagreements:
        print('none')
    return 1 if disagreements else 0


if __name__ == '__main__':
    sys.exit(main())
