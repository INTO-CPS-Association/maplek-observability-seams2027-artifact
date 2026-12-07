"""Unit tests for scoring logic (synthetic replay results) and a stand-in end-to-end flow.

Run: PYTHONDONTWRITEBYTECODE=1 python -m unittest test_campaign   (from this directory)
"""
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import campaign  # noqa: E402

SMOKE = Path('/tmp/fullcat-smoke')


def replays(findings=None, status='complete', attribution=None, roots=('sahar', 'strengthened', 'pv-a', 'pv-b')):
    out = {r: {'status': status, 'findings': dict((findings or {}).get(r, {}))} for r in roots}
    if attribution is not None:
        out[campaign.ATTRIBUTION] = {'status': status, 'findings': attribution}
    return out


def times(n, step=1.0):
    return [1000.0 + i * step for i in range(n)]


def edit_spec(subject, reference, *, effect=10, index_map=None, n=300, expected=None, attribution=None, **kw):
    spec = {'case': 'c', 'mechanism': 'journal-edit', 'disposition': 'must-detect', 'invalid': None,
            'expected': expected or {'strengthened': ['bad_gate'], 'sahar': ['bad_candidate']},
            'attribution': attribution or [], 'horizon_s': 120,
            'subject': {'replays': subject, 'times': times(n), 'effect_index': effect,
                        'index_map': list(range(n)) if index_map is None else index_map,
                        'interval': None, 'records': n},
            'reference': {'replays': reference, 'times': times(n), 'records': n, 'interval': None}}
    spec.update(kw)
    return spec


def scenario_spec(subject, control, *, interval=(20, 60), n=100, expected=None, attribution=None, **kw):
    spec = {'case': 's', 'mechanism': 'scenario', 'disposition': 'must-detect', 'invalid': None,
            'expected': expected or {'strengthened': ['bad_gate']}, 'attribution': attribution or [],
            'horizon_s': None,
            'subject': {'replays': subject, 'times': times(n), 'effect_index': 15, 'interval': list(interval),
                        'established': True, 'records': n},
            'control_anchor': 'first',
            'reference': None if control is None else {'replays': control, 'times': times(n), 'records': n,
                                                       'interval': None, 'anchors': {'first': 15}, 'established': True}}
    spec.update(kw)
    return spec


def S(spec, root='strengthened'):
    return campaign.score_root(spec, root)


class JournalEdit(unittest.TestCase):
    def test_detected_after_effect(self):
        spec = edit_spec(replays({'strengthened': {'bad_gate': [40]}}), replays())
        out = S(spec)
        self.assertEqual(out['outcome'], 'detected')
        self.assertEqual(out['credit']['row'], 40)
        self.assertAlmostEqual(out['credit']['latency_s'], 30.0)

    def test_finding_before_effect_does_not_count(self):
        spec = edit_spec(replays({'strengthened': {'bad_gate': [5]}}), replays())
        self.assertEqual(S(spec)['outcome'], 'missed')

    def test_baseline_aligned_finding_not_credited(self):
        # baseline has the finding at row 40; mutant row 40 maps to baseline 40.
        spec = edit_spec(replays({'strengthened': {'bad_gate': [40]}}), replays({'strengthened': {'bad_gate': [40]}}))
        self.assertEqual(S(spec)['outcome'], 'missed')

    def test_alignment_through_index_map_shift(self):
        # one record inserted at 12: mutant row 41 is baseline row 40.
        n = 300
        imap = list(range(12)) + [None] + list(range(12, n - 1))
        aligned = edit_spec(replays({'strengthened': {'bad_gate': [41]}}), replays({'strengthened': {'bad_gate': [40]}}), index_map=imap)
        self.assertEqual(S(aligned)['outcome'], 'missed')
        unaligned = edit_spec(replays({'strengthened': {'bad_gate': [41]}}), replays({'strengthened': {'bad_gate': [41]}}), index_map=imap)
        self.assertEqual(S(unaligned)['outcome'], 'detected')  # baseline 41 maps from mutant 42, not 41
        inserted = edit_spec(replays({'strengthened': {'bad_gate': [12]}}), replays({'strengthened': {'bad_gate': [12]}}), index_map=imap)
        self.assertEqual(S(inserted)['outcome'], 'detected')  # the inserted record has no baseline origin

    def test_outside_horizon_not_credited_but_covered_is_missed(self):
        spec = edit_spec(replays({'strengthened': {'bad_gate': [200]}}), replays())
        self.assertEqual(S(spec)['outcome'], 'missed')  # 190 s after effect > 120 s

    def test_absence_without_horizon_is_inconclusive(self):
        spec = edit_spec(replays(), replays(), n=100)  # 89 s after the effect
        out = S(spec)
        self.assertEqual(out['outcome'], 'inconclusive')
        self.assertIn('horizon', out['reason'])

    def test_detection_inside_short_trace_still_detected(self):
        spec = edit_spec(replays({'strengthened': {'bad_gate': [30]}}), replays(), n=100)
        self.assertEqual(S(spec)['outcome'], 'detected')

    def test_attribution_required(self):
        found = {'strengthened': {'responsibility_late': [40]}}
        base = dict(expected={'strengthened': ['responsibility_late']}, attribution=['mf03_late'])
        no_attr = edit_spec(replays(found, attribution={}), replays(attribution={}), **base)
        self.assertEqual(S(no_attr)['outcome'], 'missed')
        wrong_row = edit_spec(replays(found, attribution={'mf03_late': [41]}), replays(attribution={}), **base)
        self.assertEqual(S(wrong_row)['outcome'], 'missed')
        with_attr = edit_spec(replays(found, attribution={'mf03_late': [40]}), replays(attribution={}), **base)
        self.assertEqual(S(with_attr)['outcome'], 'detected')
        # a broad output on another root never earns MF-03 credit
        self.assertEqual(S(with_attr, 'sahar')['outcome'], 'not-applicable-root')  # sahar lists nothing for MF-03
        both = dict(expected={'strengthened': ['responsibility_late'], 'sahar': ['response_late']},
                    attribution=['mf03_late'])
        spec = edit_spec(replays({'sahar': {'response_late': [40]}, 'strengthened': {'responsibility_late': [40]}},
                                 attribution={'mf03_late': [40]}), replays(attribution={}), **both)
        self.assertEqual(S(spec, 'sahar')['outcome'], 'not-applicable-root')  # attribution only on strengthened

    def test_attribution_replay_failure(self):
        found = {'strengthened': {'responsibility_late': [40]}}
        subject = replays(found, attribution={'mf03_late': [40]})
        subject[campaign.ATTRIBUTION]['status'] = 'runtime-or-compile-error'
        spec = edit_spec(subject, replays(attribution={}), expected={'strengthened': ['responsibility_late']},
                         attribution=['mf03_late'])
        self.assertEqual(S(spec)['outcome'], 'source-runtime-failure')


class Additions(unittest.TestCase):
    def test_any_listed_attribution_output_credits(self):
        base = dict(expected={'strengthened': ['responsibility_late']},
                    attribution=['mf10_execution_late', 'mf10_abort_late'])
        found = {'strengthened': {'responsibility_late': [40]}}
        for attr in ({'mf10_abort_late': [40]}, {'mf10_execution_late': [40]}):
            spec = edit_spec(replays(found, attribution=attr), replays(attribution={}), **base)
            self.assertEqual(S(spec)['outcome'], 'detected', attr)
        spec = edit_spec(replays(found, attribution={'mf10_abort_late': [41]}), replays(attribution={}), **base)
        self.assertEqual(S(spec)['outcome'], 'missed')

    def test_baseline_raises_makes_inconclusive_with_rows(self):
        subject = replays({'strengthened': {'bad_proposal': [40]}})
        reference = replays({'strengthened': {'repeated_proposal': [50]}})  # inside the aligned window
        spec = edit_spec(subject, reference, expected={'strengthened': ['bad_proposal']},
                         inconclusive_if_baseline_raises=['repeated_proposal', 'bad_proposal'])
        out = S(spec)
        self.assertEqual(out['outcome'], 'inconclusive')
        self.assertEqual(out['baseline_rows'], {'repeated_proposal': [50]})
        # other roots are judged on their own baseline findings only
        spec['expected']['sahar'] = ['bad_candidate']
        self.assertNotEqual(S(spec, 'sahar')['outcome'], 'inconclusive')
        # control of a scenario case
        sc = scenario_spec(replays({'strengthened': {'bad_gate': [30]}}), replays({'strengthened': {'bad_validation_evidence': [40]}}),
                           inconclusive_if_baseline_raises=['bad_validation_evidence'])
        self.assertEqual(S(sc)['outcome'], 'inconclusive')

    def test_baseline_raise_outside_window_is_ignored(self):
        subject = replays({'strengthened': {'bad_proposal': [40]}})
        spec = edit_spec(subject, replays({'strengthened': {'repeated_proposal': [200]}}),  # 190 s after the effect
                         expected={'strengthened': ['bad_proposal']}, inconclusive_if_baseline_raises=['repeated_proposal'])
        self.assertEqual(S(spec)['outcome'], 'detected')
        miss = edit_spec(replays(), replays({'strengthened': {'repeated_proposal': [200]}}),
                         expected={'strengthened': ['bad_proposal']}, inconclusive_if_baseline_raises=['repeated_proposal'])
        self.assertEqual(S(miss)['outcome'], 'missed')
        early = edit_spec(replays(), replays({'strengthened': {'repeated_proposal': [3]}}),
                          expected={'strengthened': ['bad_proposal']}, inconclusive_if_baseline_raises=['repeated_proposal'])
        self.assertEqual(S(early)['outcome'], 'missed')  # before the effect

    def test_without_the_list_a_distant_baseline_finding_is_irrelevant(self):
        spec = edit_spec(replays({'strengthened': {'bad_gate': [40]}}), replays({'strengthened': {'bad_gate': [200]}}))
        self.assertEqual(S(spec)['outcome'], 'detected')

    def test_uncreditable_outputs_never_credited(self):
        for name in sorted(campaign.replay.NEVER_CREDIT):
            spec = edit_spec(replays({'strengthened': {name: [40]}}), replays(), expected={'strengthened': [name]})
            self.assertEqual(S(spec)['outcome'], 'not-applicable-root', name)
        spec = edit_spec(replays({'strengthened': {'journal_invalid': [40]}}), replays(),
                         expected={'strengthened': ['journal_invalid', 'bad_gate']})
        self.assertEqual(S(spec)['outcome'], 'missed')

    def test_check_plan_flags_uncreditable_lists(self):
        plan = {'A': {'expected': {'strengthened': ['bad_gate', 'violation']}, 'attribution': ['mf01_late']},
                'B': {'expected': {'sahar': ['ever_warning', 'journal_invalid']}},
                'C': {'expected': {'strengthened': ['bad_gate']}}}
        bad = [b for b in campaign.check_plan(plan) if 'uncreditable' in b or b.count(':') == 2 and 'empty' not in b]
        self.assertEqual(sorted(bad), ['A:strengthened:violation', 'B:sahar:ever_warning', 'B:sahar:journal_invalid'])

    def test_predicate_not_established_cases(self):
        plan = {'MF-04-C': {'mechanism': 'scenario', 'judgement': 'S-interval ... a journal duplicate (variant) is secondary and cannot establish it.',
                            'expected': {'strengthened': ['bad_association']}},
                'MF-01-C': {'mechanism': 'journal-edit', 'judgement': 'J120', 'expected': {'strengthened': ['x']}}}
        dup = {'id': 'dup', 'fault_class': 'MF-04-C', 'mechanism': 'journal-edit', 'baseline': 'b', 'recipe': {}}
        spec = campaign.load_case_inputs(None, dup, plan)
        self.assertEqual(S(spec)['outcome'], 'invalid')
        self.assertIn('predicate-not-established', S(spec)['reason'])
        explicit = {'id': 'e', 'fault_class': 'MF-01-C', 'mechanism': 'journal-edit', 'baseline': 'b',
                    'recipe': {}, 'predicate_established': False}
        spec = campaign.load_case_inputs(None, explicit, plan)
        self.assertEqual(S(spec), {'outcome': 'invalid', 'reason': 'predicate-not-established'})

    def test_horizon_and_plan_fields_are_read(self):
        plan = {'K': {'mechanism': 'scenario', 'expected': {'strengthened': ['bad_gate']}, 'horizon_s': 120.0,
                      'inconclusive_if_baseline_raises': ['bad_gate'], 'attribution': ['mf01_late'],
                      'disposition': 'must-detect'}}
        case = {'id': 'k', 'fault_class': 'K', 'mechanism': 'scenario', 'horizon_s': 60.0, 'predicate': 'text',
                'paired_control': None}
        spec = campaign.load_case_inputs(type('R', (), {'captures': Path('/nonexistent'), 'mutants': Path('/nonexistent')})(), case, plan)
        self.assertEqual(spec['horizon_s'], 60.0)
        self.assertEqual(spec['inconclusive_if_baseline_raises'], ['bad_gate'])
        self.assertEqual(spec['attribution'], ['mf01_late'])
        self.assertEqual(spec['trace']['predicate'], 'text')


class Scenario(unittest.TestCase):
    def test_detected_in_interval_with_quiet_control(self):
        spec = scenario_spec(replays({'strengthened': {'bad_gate': [30]}}), replays())
        self.assertEqual(S(spec)['outcome'], 'detected')

    def test_finding_outside_interval_is_missed(self):
        spec = scenario_spec(replays({'strengthened': {'bad_gate': [70]}}), replays())
        self.assertEqual(S(spec)['outcome'], 'missed')

    def test_control_confounded(self):
        spec = scenario_spec(replays({'strengthened': {'bad_gate': [30]}}), replays({'strengthened': {'bad_gate': [33]}}))
        out = S(spec)
        self.assertEqual(out['outcome'], 'inconclusive')
        self.assertIn('control-confounded', out['reason'])

    def test_noisy_control_does_not_rescue_a_miss(self):
        spec = scenario_spec(replays(), replays({'strengthened': {'bad_gate': [33]}}))
        self.assertEqual(S(spec)['outcome'], 'missed')

    def test_control_finding_on_other_output_ignored(self):
        spec = scenario_spec(replays({'strengthened': {'bad_gate': [30]}}), replays({'strengthened': {'violation': [33]}}))
        self.assertEqual(S(spec)['outcome'], 'detected')

    def test_predicate_not_established_is_invalid(self):
        spec = scenario_spec(replays({'strengthened': {'bad_gate': [30]}}), replays(), invalid='predicate not established')
        self.assertEqual(S(spec)['outcome'], 'invalid')

    def test_interval_beyond_capture_inconclusive(self):
        spec = scenario_spec(replays(), replays(), interval=(20, 500))
        self.assertEqual(S(spec)['outcome'], 'inconclusive')

    def test_scenario_attribution_and_control(self):
        base = dict(expected={'strengthened': ['responsibility_late']}, attribution=['mf06_late'])
        ok = scenario_spec(replays({'strengthened': {'responsibility_late': [30]}}, attribution={'mf06_late': [30]}),
                           replays(attribution={}), **base)
        self.assertEqual(S(ok)['outcome'], 'detected')
        loud = scenario_spec(replays({'strengthened': {'responsibility_late': [30]}}, attribution={'mf06_late': [30]}),
                             replays({'strengthened': {'responsibility_late': [31]}}, attribution={}), **base)
        self.assertEqual(S(loud)['outcome'], 'inconclusive')


def ctrl(n, anchors=None, interval=None, established=True, findings_=None):
    return {'replays': replays(findings_ or {}), 'times': times(n), 'records': n, 'interval': interval,
            'anchors': anchors if anchors is not None else {}, 'established': established}


class Rulings(unittest.TestCase):
    def fault(self, **kw):
        return {'strengthened': {'bad_gate': [30]}}

    def test_control_window_never_uses_fault_rows(self):
        n = 200
        spec = scenario_spec(replays(self.fault()), None, n=n)
        spec['control_anchor'] = 'a'
        spec['reference'] = ctrl(n, {'a': 100}, findings_={'strengthened': {'bad_gate': [30]}})  # same row as the fault
        out = S(spec)
        self.assertEqual(out['outcome'], 'detected')
        self.assertEqual(out['control_window']['start'], 100)
        self.assertEqual(out['control_window']['end'], 140)  # 40 s fault interval
        spec['reference'] = ctrl(n, {'a': 100}, findings_={'strengthened': {'bad_gate': [110]}})
        self.assertEqual(S(spec)['outcome'], 'inconclusive')
        spec['reference'] = ctrl(n, {'a': 100}, findings_={'strengthened': {'bad_gate': [141]}})
        self.assertEqual(S(spec)['outcome'], 'detected')

    def test_control_interval_uncovered(self):
        spec = scenario_spec(replays(self.fault()), None, n=200)
        spec['control_anchor'] = 'a'
        spec['reference'] = ctrl(120, {'a': 100})  # 19 s after the anchor, need 40
        out = S(spec)
        self.assertEqual(out['outcome'], 'inconclusive')
        self.assertIn('control-horizon', out['reason'])
        spec['reference'] = ctrl(200, {})  # anchor name absent
        out = S(spec)
        self.assertEqual(out['outcome'], 'invalid')
        self.assertIn('control-anchor-missing', out['reason'])

    def test_judged_interval_start_and_fallback(self):
        spec = scenario_spec(replays(self.fault()), None, n=200)
        spec['control_anchor'] = 'judged_interval_start'
        spec['reference'] = ctrl(200, interval=[100, 105])
        self.assertEqual(S(spec)['control_window']['start'], 100)
        self.assertEqual(S(spec)['outcome'], 'detected')
        spec['control_anchor'] = None  # no fallback to the control's judged_interval any more
        spec['reference'] = ctrl(200, interval=[100, 150])
        out = S(spec)
        self.assertEqual(out['outcome'], 'invalid')
        self.assertIn('control-anchor-missing', out['reason'])

    def test_windowed_baseline_rule_for_scenarios(self):
        n = 200
        spec = scenario_spec(replays(), None, n=n, inconclusive_if_baseline_raises=['bad_validation_evidence'])
        spec['control_anchor'] = 'a'
        spec['reference'] = ctrl(n, {'a': 100}, findings_={'strengthened': {'bad_validation_evidence': [120]}})
        self.assertEqual(S(spec)['outcome'], 'inconclusive')
        spec['reference'] = ctrl(n, {'a': 100}, findings_={'strengthened': {'bad_validation_evidence': [190]}})
        self.assertEqual(S(spec)['outcome'], 'missed')

    def test_control_predicate_not_established(self):
        spec = scenario_spec(replays(self.fault()), replays())
        spec['reference']['established'] = False
        out = S(spec)
        self.assertEqual(out['outcome'], 'inconclusive')
        self.assertIn('control-invalid', out['reason'])
        e = edit_spec(replays({'strengthened': {'bad_gate': [40]}}), replays())
        e['reference']['established'] = False
        self.assertIn('control-invalid', S(e)['reason'])

    def test_integrity_also_raised(self):
        found = {'strengthened': {'bad_gate': [40], 'journal_invalid': [35]}}
        out = S(edit_spec(replays(found), replays()))
        self.assertEqual(out['outcome'], 'detected')
        self.assertTrue(out['integrity_also_raised'])
        self.assertEqual(out['integrity_rows'], [35])
        shared = S(edit_spec(replays(found), replays({'strengthened': {'journal_invalid': [35]}})))
        self.assertFalse(shared['integrity_also_raised'])
        after = {'strengthened': {'bad_gate': [40], 'journal_invalid': [60]}}
        self.assertFalse(S(edit_spec(replays(after), replays()))['integrity_also_raised'])
        # scenario: control has journal_invalid inside its window -> not attributed
        sc = scenario_spec(replays({'strengthened': {'bad_gate': [30], 'journal_invalid': [25]}}), replays())
        self.assertTrue(S(sc)['integrity_also_raised'])
        sc['reference']['replays'] = replays({'strengthened': {'journal_invalid': [20]}})
        self.assertFalse(S(sc)['integrity_also_raised'])

    def test_fault_interval_horizon_measured_by_time(self):
        n = 100
        open_ended = scenario_spec(replays(), replays(), n=n, interval=(20, n - 1), horizon_s=120.0)
        self.assertEqual(S(open_ended)['outcome'], 'inconclusive')  # 79 s
        short_horizon = scenario_spec(replays(), replays(), n=n, interval=(20, n - 1), horizon_s=60.0)
        self.assertEqual(S(short_horizon)['outcome'], 'missed')
        no_horizon = scenario_spec(replays(), replays(), n=n, interval=(20, 30))
        self.assertEqual(S(no_horizon)['outcome'], 'missed')


class Revised(unittest.TestCase):
    def sc(self, window, fault_anchor='fa', n=300, subject_anchors=None, **kw):
        spec = scenario_spec(replays({'strengthened': {'bad_gate': [60]}}), None, n=n)
        spec['subject']['interval'] = None
        spec['subject']['anchors'] = subject_anchors or {'fa': 40, 'end': 70}
        spec.update(window=window, fault_anchor=fault_anchor, control_anchor='ca', **kw)
        spec['reference'] = ctrl(n, {'ca': 100})
        return spec

    def test_duration_window(self):
        spec = self.sc({'kind': 'duration', 'seconds': 22.1})
        out = S(spec)
        self.assertEqual(out['judged_interval'], [40, 62])  # last row with time <= t(fa)+22.1
        self.assertEqual(out['control_window']['end'], 122)
        self.assertEqual(out['outcome'], 'detected')
        self.assertAlmostEqual(out['credit']['latency_s'], 20.0)

    def test_to_anchor_and_record_windows(self):
        out = S(self.sc({'kind': 'to-anchor', 'end_anchor': 'end'}))
        self.assertEqual(out['judged_interval'], [40, 70])
        self.assertEqual(out['control_window']['duration_s'], 30.0)
        self.assertEqual(out['control_window']['end'], 130)
        rec = S(self.sc({'kind': 'record'}))
        self.assertEqual(rec['judged_interval'], [40, 40])
        self.assertEqual(rec['control_window']['duration_s'], 0.0)
        self.assertEqual(rec['outcome'], 'missed')  # bad_gate at 60 is outside the single record
        end = S(self.sc({'kind': 'to-anchor', 'end_anchor': 'journal_end'}, n=120))
        self.assertEqual(end['judged_interval'], [40, 119])

    def test_missing_control_anchor_or_key_is_invalid(self):
        spec = self.sc({'kind': 'duration', 'seconds': 22.1})
        spec['control_anchor'] = None
        self.assertEqual(S(spec)['outcome'], 'invalid')
        spec['control_anchor'] = 'nope'
        out = S(spec)
        self.assertEqual((out['outcome'], out['reason'][:22]), ('invalid', 'control-anchor-missing'))

    def test_control_horizon_and_fault_horizon(self):
        spec = self.sc({'kind': 'duration', 'seconds': 120.0})
        spec['reference'] = ctrl(200, {'ca': 100})  # 99 s after anchor < 120
        self.assertIn('control-horizon', S(spec)['reason'])
        short = self.sc({'kind': 'duration', 'seconds': 120.0}, n=100, subject_anchors={'fa': 40})
        short['subject']['replays'] = replays()  # miss
        short['reference'] = ctrl(300, {'ca': 100})
        out = S(short)
        self.assertEqual(out['outcome'], 'inconclusive')
        self.assertIn('horizon not covered', out['reason'])
        short['subject']['replays'] = replays({'strengthened': {'bad_gate': [60]}})
        self.assertEqual(S(short)['outcome'], 'detected')  # a detection inside a partial window stands

    def test_control_invalid_when_predicate_missing(self):
        spec = self.sc({'kind': 'duration', 'seconds': 22.1})
        spec['reference']['established'] = None
        self.assertIn('control-invalid', S(spec)['reason'])
        e = edit_spec(replays({'strengthened': {'bad_gate': [40]}}), replays())
        e['reference'].update(established=None, control='scheduled-baseline')
        self.assertEqual(S(e)['outcome'], 'detected')  # the scheduled baseline needs no oracle predicate
        e['reference']['control'] = 'other'
        self.assertIn('control-invalid', S(e)['reason'])

    def test_attribution_cofiring_and_journal_invalid_first_row(self):
        found = {'strengthened': {'responsibility_late': [40], 'journal_invalid': [38]}}
        spec = edit_spec(replays(found, attribution={'mf02_late': [40], 'mf03_late': [40], 'mf05_late': [90]}),
                         replays(attribution={}), expected={'strengthened': ['responsibility_late']},
                         attribution=['mf02_late'])
        out = S(spec)
        self.assertEqual(out['outcome'], 'detected')
        self.assertEqual(out['attribution_cofiring'], ['mf03_late'])
        self.assertEqual(out['journal_invalid_first_row'], 38)

    def test_not_expressible_reason_is_copied(self):
        spec = edit_spec(replays(), replays(), not_expressible_reason={'pv-a': 'PV cannot read values'})
        out = S(spec, 'pv-a')
        self.assertEqual(out['outcome'], 'not-applicable-root')
        self.assertEqual(out['not_expressible_reason'], 'PV cannot read values')

    def test_predicate_not_established_reason_text(self):
        plan = {'K': {'mechanism': 'journal-edit', 'expected': {'strengthened': ['x']}}}
        case = {'id': 'k', 'fault_class': 'K', 'mechanism': 'journal-edit', 'baseline': 'b', 'recipe': {},
                'predicate_established': False, 'predicate_not_established_reason': 'duplicate witness'}
        self.assertEqual(S(campaign.load_case_inputs(None, case, plan))['reason'], 'predicate-not-established: duplicate witness')

    def test_check_plan_new_rules(self):
        ok = {'disposition': 'must-detect', 'expected': {'strengthened': ['bad_gate'], 'sahar': [], 'pv-a': [], 'pv-b': []},
              'not_expressible_reason': {'sahar': 'r', 'pv-a': 'r', 'pv-b': 'r'}}
        self.assertEqual(campaign.check_plan({'MF-02-X': ok}), [])
        missing = {**ok, 'expected': {'strengthened': []}, 'not_expressible_reason': {}}
        self.assertEqual(len(campaign.check_plan({'MF-02-X': missing})), 1)
        self.assertTrue(campaign.check_plan({'Z': {'disposition': 'excluded', 'expected': {}, 'exclusion_justification': 'no'}}))
        self.assertFalse(campaign.check_plan({'Z': {'disposition': 'excluded', 'expected': {}, 'exclusion_justification': 'EX-01 recorder'}}))
        dup = {**ok, 'expected': {**ok['expected'], 'strengthened': ['response_late']}}
        self.assertTrue(any('open-deadline' in b for b in campaign.check_plan({'MF-07-C': dup})))
        cases = [{'id': 'a', 'fault_class': 'MF-02-X', 'mechanism': 'scenario', 'role': 'primary', 'paired_control': 'c',
                  'fault_anchor': 'x'}]
        self.assertEqual(sorted(campaign.check_plan({'MF-02-X': ok}, cases)), ['a:missing-control_anchor', 'a:missing-window'])


class SummarizeRules(unittest.TestCase):
    def test_not_expressible_class_is_a_visible_miss(self):
        import summarize
        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            (run / 'frozen' / 'historical').mkdir(parents=True)
            plan = [{'fault_class': 'MC-04-X', 'stratum': 's', 'meaning': 'm', 'disposition': 'must-detect', 'primary': 'p',
                     'not_expressible_reason': {'strengthened': 'no output'}}]
            (run / 'frozen' / 'plan.json').write_text(json.dumps({'classes': plan}))
            (run / 'frozen' / 'cases.json').write_text(json.dumps({'cases': [
                {'id': 'p', 'fault_class': 'MC-04-X', 'role': 'primary', 'mechanism': 'scenario', 'renamed_from': 'old'},
                {'id': 'd', 'fault_class': None, 'role': 'discriminator', 'mechanism': 'scenario'}]}))
            na = {r: {'outcome': 'not-applicable-root', 'not_expressible_reason': 'no output'} for r in summarize.ROOTS}
            disc = {r: {'outcome': 'control', 'finding_counts': {'stability_warning': 2}} for r in summarize.ROOTS}
            (run / 'results.jsonl').write_text(json.dumps({'case': 'p', 'outcomes': na}) + '\n' +
                                               json.dumps({'case': 'd', 'outcomes': disc}) + '\n')
            plan_, cases_, cat, results, classes, problems = summarize.build(run)
            c = classes[0]
            self.assertEqual(c['primary_outcome'], 'missed')
            self.assertEqual(c['class_attribution'], 'not-expressible')
            self.assertEqual(c['roots']['strengthened'], 'not-applicable-root')
            self.assertEqual(c['renamed_from'], ['old'])
            gate = summarize.gates(run, plan_, cases_, cat, results, classes, problems)
            self.assertTrue(gate['every_must_detect_primary_executed_or_bucketed'])
            self.assertNotIn('primary_applicable_on_strengthened', gate)
            summarize.write_reports(run, classes, gate, problems, None)
            md = (run / 'report' / 'results.md').read_text()
            self.assertIn('missed (not expressible)', md)
            self.assertIn('non-detection', md)
            self.assertIn('Discriminators: all alarms', md)
            data = json.loads((run / 'report' / 'results.json').read_text())
            self.assertEqual(data['class_totals_strengthened']['missed'], 1)
            self.assertEqual(data['not_expressible_classes'], ['MC-04-X'])


class WindowEffectGate(unittest.TestCase):
    def sc(self, fault_class, anchors, effect, window=None, interval=None, role='primary'):
        spec = scenario_spec(replays({'strengthened': {'bad_gate': [300]}}), replays(), n=400, interval=(0, 399))
        spec['subject'].update(effect_index=effect, anchors=anchors, interval=interval)
        spec.update(fault_class=fault_class, role=role, window=window or {'kind': 'duration', 'seconds': 120.0},
                    fault_anchor='fa', control_anchor='first')
        return spec

    def test_window_after_effect_is_invalid_not_missed(self):
        spec = self.sc('MF-09-U'.replace('-U', '-X'), {'fa': 301}, effect=277)
        out = S(spec)
        self.assertEqual(out['outcome'], 'invalid')
        self.assertIn('window-after-effect', out['reason'])

    def test_window_containing_the_effect_is_scored(self):
        spec = self.sc('MF-09-X', {'fa': 264}, effect=277)
        self.assertEqual(S(spec)['outcome'], 'detected')

    def test_effect_beyond_window_end_is_flagged(self):
        spec = self.sc('MF-09-X', {'fa': 10}, effect=200, window={'kind': 'record'})
        self.assertIn('window-before-effect', S(spec)['reason'])

    def test_omission_classes_are_whitelisted(self):
        for fc in ('MF-05-U', 'MF-09-W'):
            spec = self.sc(fc, {'fa': 301}, effect=277)
            self.assertNotEqual(S(spec)['outcome'], 'invalid', fc)

    def test_variants_are_gated_but_controls_and_unroled_cases_are_not(self):
        self.assertEqual(S(self.sc('MF-09-X', {'fa': 301}, effect=277, role='variant'))['outcome'], 'invalid')
        self.assertNotEqual(S(self.sc('MF-09-X', {'fa': 301}, effect=277, role='control'))['outcome'], 'invalid')

    def test_oracle_effect_must_lie_in_its_own_interval(self):
        spec = self.sc('MF-09-X', {'fa': 264}, effect=277, interval=[282, 399])
        out = S(spec)
        self.assertEqual(out['outcome'], 'invalid')
        self.assertIn('effect-outside-oracle-interval', out['reason'])

    def test_static_check_over_captures(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = campaign.Run(Path(tmp) / 'run')
            run.init()
            d = run.captures / 'cap'
            d.mkdir()
            records = ''.join(json.dumps({'payload': {'arrival': {'journal_time': 1000.0 + i}}}) + '\n' for i in range(400))
            (d / 'journal.jsonl').write_text(records)
            (d / 'trial.json').write_text(json.dumps({'record_count': 400, 'journal_clock': 'x', 'journal_file': 'journal.jsonl'}))
            (d / 'oracle.json').write_text(json.dumps({'effect_index': 277, 'judged_interval': None,
                'predicate': {'established': True, 'facts': {'anchors': {'late': 301, 'early': 264}}}}))
            (d / 'capture-check.json').write_text('{"ok": true}')
            plan = {'MF-09-X': {'disposition': 'must-detect', 'mechanism': 'scenario', 'expected': {'strengthened': ['bad_gate']}}}
            case = {'id': 'cap', 'fault_class': 'MF-09-X', 'role': 'primary', 'mechanism': 'scenario',
                    'fault_anchor': 'late', 'control_anchor': 'late', 'window': {'kind': 'duration', 'seconds': 120.0}}
            bad = campaign.static_window_effect_check(run, plan, [case])
            self.assertEqual(len(bad), 1)
            self.assertIn('window-after-effect', bad[0])
            self.assertEqual(campaign.static_window_effect_check(run, plan, [{**case, 'fault_anchor': 'early'}]), [])
            plan_u = {'MF-09-W': plan['MF-09-X']}
            self.assertEqual(campaign.static_window_effect_check(run, plan_u, [{**case, 'fault_class': 'MF-09-W'}]), [])


class Buckets(unittest.TestCase):
    def test_excluded(self):
        spec = scenario_spec(replays(), None, disposition='excluded')
        for root in campaign.EVALUATED:
            self.assertEqual(S(spec, root)['outcome'], 'excluded')

    def test_runtime_failure_in_subject_baseline_or_control(self):
        for bad in ('runtime-or-compile-error', 'timeout', 'source-incomplete', 'incomplete-output', 'source-integrity-rejected'):
            spec = edit_spec(replays({'strengthened': {'bad_gate': [40]}}, status=bad), replays())
            self.assertEqual(S(spec)['outcome'], 'source-runtime-failure', bad)
            spec = edit_spec(replays({'strengthened': {'bad_gate': [40]}}), replays(status=bad))
            self.assertEqual(S(spec)['outcome'], 'source-runtime-failure', bad)
            spec = scenario_spec(replays({'strengthened': {'bad_gate': [30]}}), replays(status=bad))
            self.assertEqual(S(spec)['outcome'], 'source-runtime-failure', bad)

    def test_runtime_failure_is_per_root(self):
        subject = replays({'strengthened': {'bad_gate': [40]}, 'sahar': {'bad_candidate': [40]}})
        subject['sahar']['status'] = 'timeout'
        spec = edit_spec(subject, replays())
        self.assertEqual(S(spec)['outcome'], 'detected')
        self.assertEqual(S(spec, 'sahar')['outcome'], 'source-runtime-failure')

    def test_invalid_recipe(self):
        spec = edit_spec(replays(), replays(), invalid='inapplicable: no such record')
        self.assertEqual(S(spec)['outcome'], 'invalid')

    def test_no_expected_output_for_root(self):
        spec = edit_spec(replays({'pv-a': {'protocol_violated': [40]}}), replays())
        self.assertEqual(S(spec, 'pv-a')['outcome'], 'not-applicable-root')

    def test_score_case_covers_all_roots(self):
        spec = edit_spec(replays({'strengthened': {'bad_gate': [40]}}), replays())
        self.assertEqual(set(campaign.score_case(spec)), set(campaign.EVALUATED))


class Plumbing(unittest.TestCase):
    def test_modules_loaded_by_path_are_isolated(self):
        with tempfile.TemporaryDirectory() as tmp:
            a, b = Path(tmp) / 'a', Path(tmp) / 'b'
            a.mkdir(); b.mkdir()
            (a / 'journal_ops.py').write_text('NAME = "a"\n')
            (b / 'journal_ops.py').write_text('NAME = "b"\n')
            self.assertEqual(campaign.load_module_from(a / 'journal_ops.py', 'journal_ops').NAME, 'a')
            self.assertEqual(campaign.load_module_from(b / 'journal_ops.py', 'journal_ops').NAME, 'b')

    def test_refuses_non_empty_foreign_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / 'something').write_text('x')
            with self.assertRaises(campaign.Abort):
                campaign.Run(tmp).init()

    def test_invert_index_map(self):
        # baseline 0,1,2,3 -> mutant 0,2,3,None; mutant 1 is inserted
        self.assertEqual(campaign.invert_index_map([0, 2, 3, None], 4), [0, None, 1, 2])

    def test_index_lookup(self):
        self.assertEqual(campaign.index_lookup([0, None, 1], 1), None)
        self.assertEqual(campaign.index_lookup({'2': 1}, 2), 1)

    def test_verify_capture_rejects_bad_clock_and_crlf(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            data = b'{"a":1}\n{"b":2}\n'
            (d / 'journal.jsonl').write_bytes(data)
            import hashlib
            trial = {'record_count': 2, 'sha256': hashlib.sha256(data).hexdigest(), 'journal_clock': 'x', 'epoch': 'e'}
            (d / 'trial.json').write_text(json.dumps(trial))
            (d / 'calls.json').write_text('[]')
            (d / 'oracle.json').write_text('{}')
            with self.assertRaises(ValueError):
                campaign.verify_capture(d, 'fullcat.scheduled')
            self.assertTrue(campaign.verify_capture(d, 'x')['ok'])
            (d / 'journal.jsonl').write_bytes(data.replace(b'\n', b'\r\n'))
            with self.assertRaises(ValueError):
                campaign.verify_capture(d, 'x')


STAND_IN_SCENARIOS = '''
import argparse, json, shutil, sys, hashlib
from pathlib import Path
p = argparse.ArgumentParser(); p.add_argument('--list', action='store_true'); p.add_argument('--scenario'); p.add_argument('--out')
a = p.parse_args()
if a.list:
    print(json.dumps(['base'])); sys.exit(0)
out = Path(a.out); out.mkdir(parents=True)
data = Path('/tmp/fullcat-smoke/clean.jsonl').read_bytes()
(out / 'journal.jsonl').write_bytes(data)
n = len(data.splitlines())
(out / 'trial.json').write_text(json.dumps({'record_count': n, 'sha256': hashlib.sha256(data).hexdigest(),
    'journal_clock': 'python:time.time_ns', 'epoch': 'e', 'journal_file': 'journal.jsonl'}))
(out / 'calls.json').write_text('[]')
(out / 'oracle.json').write_text(json.dumps({'scenario': a.scenario, 'fault_class': None, 'journal_records': n,
    'predicate': {'established': True, 'reason': '', 'facts': {}}, 'effect_index': None, 'judged_interval': None}))
'''

STAND_IN_OPS = '''
import json
class Inapplicable(Exception): pass
class NotActivated(Exception): pass
def load(path):
    return [json.loads(l) for l in open(path)]
def dump(records, path):
    open(path, 'w').write(''.join(json.dumps(r, separators=(',', ':')) + '\\n' for r in records))
def apply(records, recipe):
    if recipe['operator'] == 'bad':
        raise Inapplicable('no such target')
    if recipe['operator'] == 'noop':
        raise NotActivated('unchanged')
    k = recipe['params']['at']
    new = [json.loads(json.dumps(r)) for r in records]
    for r in new[k:]:
        r['payload']['arrival']['journal_time'] += 0.5
    return new, {'operator': 'delay-journal-suffix', 'effect_index': k, 'index_map': list(range(len(new)))}
'''


@unittest.skipUnless(SMOKE.exists() and Path(campaign.CHECKER).exists(), 'smoke capture or frozen checker unavailable')
class EndToEnd(unittest.TestCase):
    def test_stand_in_flow(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            ws = tmp / 'ws'
            shutil.copytree(HERE, ws, ignore=shutil.ignore_patterns('__pycache__', 'audit-inputs', 'test_*', 'fixtures', '_scratch', 'historical'))
            (ws / 'scenarios.py').write_text(STAND_IN_SCENARIOS)
            (ws / 'journal_ops.py').write_text(STAND_IN_OPS)
            plan = {'X-01': {'stratum': 's', 'meaning': 'm', 'disposition': 'must-detect', 'primary': 'x-delay',
                             'expected': {'strengthened': ['responsibility_late'], 'sahar': ['response_late']},
                             'not_expressible_reason': {'pv-a': 'n/a', 'pv-b': 'n/a'}}}
            cases = [{'id': 'x-delay', 'fault_class': 'X-01', 'mechanism': 'journal-edit', 'baseline': 'base',
                      'recipe': {'operator': 'delay', 'params': {'at': 100}}},
                     {'id': 'x-bad', 'fault_class': 'X-01', 'mechanism': 'journal-edit', 'baseline': 'base',
                      'recipe': {'operator': 'bad'}},
                     {'id': 'x-noop', 'fault_class': 'X-01', 'mechanism': 'journal-edit', 'baseline': 'base',
                      'recipe': {'operator': 'noop'}}]
            (ws / 'plan.json').write_text(json.dumps(plan))
            (ws / 'cases.json').write_text(json.dumps(cases))
            run = campaign.Run(tmp / 'run', ws)
            run.init()
            self.assertEqual(campaign.phase_capture(run, [], 2, clock_label='python:time.time_ns')['ok'], 1)
            self.assertEqual(campaign.phase_generate(run, []), {'generated': 1, 'invalid': 2})
            self.assertEqual(campaign.phase_freeze(run), 'frozen')
            self.assertEqual(campaign.phase_freeze(run), 'already-frozen')
            campaign.phase_score(run, [], 2, False)
            results = {r['case']: r for r in campaign.read_jsonl(run.results)}
            self.assertEqual(results['x-bad']['outcomes']['strengthened']['outcome'], 'invalid')
            self.assertEqual(results['x-noop']['outcomes']['strengthened']['outcome'], 'invalid')
            self.assertEqual(results['x-delay']['outcomes']['strengthened']['outcome'], 'inconclusive')  # short trace: no horizon
            for root in campaign.EVALUATED:
                self.assertIn(root, results['x-delay']['subject']['replay_statuses'] or {root: 1})
            self.assertEqual(set(results['x-delay']['subject']['replay_statuses']) >= set(campaign.EVALUATED), True)
            self.assertTrue(all(s == 'complete' for s in results['x-delay']['subject']['replay_statuses'].values()))
            # resumable: a second score appends nothing
            before = len(campaign.read_jsonl(run.results))
            campaign.phase_score(run, [], 2, False)
            self.assertEqual(len(campaign.read_jsonl(run.results)), before)
            # frozen-hash enforcement
            (run.frozen / 'plan.json').write_text('{}')
            with self.assertRaises(campaign.Abort):
                campaign.phase_score(run, [], 2, True)


if __name__ == '__main__':
    unittest.main()
