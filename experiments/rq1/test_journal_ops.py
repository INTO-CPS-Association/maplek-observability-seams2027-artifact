"""Tests for journal_ops over short real captures in fixtures/.

Run (from the worktree):
  RPIO_SOURCE=<rpio 0fb0c4a> PYTHONPATH="$RPIO_SOURCE:$PWD" PYTHONDONTWRITEBYTECODE=1 \
  python -m unittest evaluation/experiments/maplek/full-catalogue-v2-20261021/test_journal_ops.py

Fixtures: 20-tick captures through evaluation/common/actual_workload.record
(model 1 entropy 0.8 after cycle 12, model 2 at 0.125; clean validations 0.1,
retry validations (0.95, 0.1), abort (0.95,), nodistinct = adaptive models
(1,)); regenerate with `regenerate_fixtures(out_dir)` below.

Frozen-checker tests need the checker binary and `git show 81d30dd`; they are
skipped when either is unavailable.
"""
import copy
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import journal_ops as jo  # noqa: E402

FIX = HERE / "fixtures"
ARTIFACT_ROOT = HERE.parents[1]
WORKTREE = Path(os.environ.get("FULLCAT_WORKTREE") or (ARTIFACT_ROOT / "case-study"))
CHECKER = Path(os.environ.get("TC_CHECKER") or (ARTIFACT_ROOT / "framework/trustworthiness-checker/target/bench-fast/trustworthiness_checker"))
SHARD_CHECKER = HERE / "checker.py"


def regenerate_fixtures(out_dir):  # pragma: no cover - documentation of provenance
    """Re-capture the four fixtures (needs RPIO_SOURCE/PYTHONPATH as above)."""
    from evaluation.common import actual_workload as aw
    modes = {"clean": ((0.1,), (1, 2)), "retry": ((0.95, 0.1), (1, 2)),
             "abort": ((0.95,), (1, 2)), "nodistinct": ((0.1,), (1,))}
    original = aw.ScriptedCore.__init__
    for name, (validations, adaptive) in modes.items():
        aw.ScriptedCore.__init__ = lambda self, entropy, v=(0.1,), a=(1, 2), _v=validations, _a=adaptive: original(self, entropy, _v, _a)
        directory = Path(out_dir) / name
        directory.mkdir(parents=True)
        aw.record(directory, name, 20, lambda m, c: (0.8 if c > 12 else 0.1) if m == 1 else 0.125, "jo")
    aw.ScriptedCore.__init__ = original


def fx(name):
    return jo.load(FIX / f"{name}.jsonl.gz")


def paired_counter(records):
    """First ReplanningCounter definition with an immediate Write witness."""
    for i in jo.resolve_all(records, {"key": "ReplanningCounter"}):
        if jo._is_write_witness(records[i + 1], jo.kref(records[i])):
            return i
    raise AssertionError("no paired counter")


def sel(**kw):
    return kw


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.clean, cls.retry, cls.abort, cls.nodistinct = (fx(n) for n in ("clean", "retry", "abort", "nodistinct"))

    def assertMapConsistent(self, old, new, cert):
        m = cert["index_map"]
        self.assertEqual(len(m), len(old))
        kept = [x for x in m if x is not None]
        self.assertEqual(kept, sorted(kept))
        for o, n in enumerate(m):
            if n is not None:
                self.assertIn(n, range(len(new)))
        self.assertEqual(len(kept) + len(cert["inserted"]), len(new))
        e = cert["effect_index"]
        self.assertIsNotNone(e)
        # everything strictly before the effect index is untouched
        for n in range(e):
            self.assertNotIn(n, cert["changed"])
        pre = [i for i, x in enumerate(m) if x is not None and x < e]
        for o in pre:
            self.assertEqual(old[o], new[m[o]])


class RoundTrip(Base):
    def test_canonical_source(self):
        self.assertEqual(jo.CANONICAL_SOURCE, "rpclpy.rpio_observation.core")

    def test_byte_identity(self):
        for name in ("clean", "retry", "abort", "nodistinct"):
            raw = __import__("gzip").decompress((FIX / f"{name}.jsonl.gz").read_bytes())
            self.assertEqual(jo.dumps(fx(name)).encode(), raw, name)
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "x.jsonl"
            jo.dump(self.clean, path)
            self.assertEqual(jo.load(path), self.clean)
            self.assertTrue(path.read_bytes().endswith(b"\n"))
            trial = json.loads((FIX / "clean.trial.json").read_text())
            import hashlib
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), trial["sha256"])
            self.assertEqual(len(self.clean), trial["record_count"])

    def test_fixture_is_valid(self):
        for name in ("clean", "retry", "abort", "nodistinct"):
            jo.validate(fx(name))


class Selectors(Base):
    def test_resolve(self):
        r = self.clean
        i = jo.resolve(r, sel(record="knowledge", key="Detections", occurrence=3))
        self.assertEqual(jo.kref(r[i])["key"], "Detections")
        self.assertEqual(sum(1 for j in jo.resolve_all(r, sel(record="knowledge", key="Detections")) if j <= i), 3)
        i = jo.resolve(r, sel(record="phase", role="Monitor", step="Event", name="observation_recorded"))
        self.assertTrue(i is not None)
        j = jo.resolve(r, sel(record="phase", role="Plan", step="Start"))
        self.assertEqual(r[j]["payload"]["step"]["payload"]["trigger"]["$tag"], "AnomalyDetected")
        j2 = jo.resolve(r, sel(name="anomaly_detected"))
        self.assertLess(j2, j)
        self.assertEqual(jo.resolve(r, 5), 5)
        with self.assertRaises(jo.Inapplicable):
            jo.resolve(r, sel(name="plan_rejected"))
        with self.assertRaises(jo.Inapplicable):
            jo.resolve(r, sel(record="knowledge", key="Detections", occurrence=10 ** 6))

    def test_where_and_trigger(self):
        i = jo.resolve(self.clean, sel(key="ReplanningCounter", where={"count": 0}, occurrence=2))
        self.assertEqual(self.clean[i]["payload"]["version"]["value"]["payload"]["count"], 0)
        j = jo.resolve(self.retry, sel(role="Plan", step="Start", trigger="PlanRejected"))
        self.assertEqual(self.retry[j]["payload"]["step"]["payload"]["trigger"]["$tag"], "PlanRejected")

    def test_episode(self):
        ep = jo.episode_of(self.abort)
        self.assertEqual(max(ep), 5)
        first = jo.resolve(self.abort, sel(name="anomaly_detected", episode=1))
        second = jo.resolve(self.abort, sel(name="anomaly_detected", episode=2))
        self.assertLess(first, second)
        i = jo.resolve(self.abort, sel(role="Plan", step="Start", episode=3, occurrence=1))
        self.assertEqual(ep[i], 3)
        self.assertEqual(jo.resolve(self.abort, sel(step="Start", episode=0)), 0 + jo.resolve_all(self.abort, sel(step="Start", episode=0))[0])


class Duplicate(Base):
    def test_event_fresh_emission(self):
        r = self.clean
        i = jo.resolve(r, sel(name="observation_recorded", occurrence=2))
        new, cert = jo.apply(r, {"operator": "duplicate-record", "target": i})
        self.assertEqual(len(new), len(r) + 1)
        self.assertEqual(cert["inserted"], [i + 1])
        em = lambda x: x["payload"]["step"]["payload"]["emission"]
        self.assertEqual(em(new[i + 1])["ordinal"], em(r[i])["ordinal"] + 1)
        self.assertEqual(new[i + 1]["payload"]["step"]["payload"]["name"], "observation_recorded")
        self.assertEqual(cert["effect_index"], i + 1)
        self.assertMapConsistent(r, new, cert)
        jo.validate(new)

    def test_shifts_later_ordinals_and_causes(self):
        # Analysis detection_completed (ordinal 1) is followed by cycle_completed (2).
        r = self.clean
        i = jo.resolve(r, sel(role="Analysis", name="detection_completed", occurrence=1))
        owner = r[i]["payload"]["activation"]["activation_id"]
        new, cert = jo.apply(r, {"operator": "duplicate-record", "target": i})
        later = [x for x in new if jo.is_phase(x, "Event") and x["payload"]["step"]["payload"]["emission"]["activation_id"] == owner]
        self.assertEqual(sorted(x["payload"]["step"]["payload"]["emission"]["ordinal"] for x in later), [1, 2, 3])
        self.assertGreaterEqual(cert["shifted_fields"], 1)
        # a consumer cause citing a later ordinal of the same owner moves too
        r2 = self.clean
        j = jo.resolve(r2, sel(role="Plan", name="plan_generated"))  # owner emits ordinal 1 only; shifting is a no-op
        new2, c2 = jo.apply(r2, {"operator": "duplicate-record", "target": j})
        self.assertEqual(c2["shifted_fields"], 0)

    def test_cause_ordinal_shift_synthetic(self):
        r = copy.deepcopy(self.clean)
        i = jo.resolve(r, sel(role="Analysis", name="detection_completed", occurrence=1))
        owner = r[i]["payload"]["activation"]["activation_id"]
        run = r[i]["payload"]["activation"]["run_id"]
        k = jo.resolve(r, sel(role="Execute", step="Start"))
        r[k]["payload"]["activation"]["caused_by"] = {"$tag": "Some", "payload": {"activation_id": owner, "ordinal": 2}}
        new, _ = jo.apply(r, {"operator": "duplicate-record", "target": i})
        k2 = jo.resolve(new, sel(role="Execute", step="Start"))
        self.assertEqual(new[k2]["payload"]["activation"]["caused_by"]["payload"]["ordinal"], 3)

    def test_knowledge_rejected(self):
        with self.assertRaises(jo.Inapplicable):
            jo.apply(self.clean, {"operator": "duplicate-record", "target": sel(record="knowledge", key="Detections")})

    def test_non_event_phase_is_plain_clone(self):
        r = self.clean
        i = jo.resolve(r, sel(role="Monitor", step="Write", key="FrameRef"))
        new, cert = jo.apply(r, {"operator": "duplicate-record", "target": i})
        self.assertEqual(new[i], new[i + 1])
        self.assertEqual(cert["effect_index"], i + 1)
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "duplicate-record", "target": i, "params": {"fresh_emission": True}})


class Delay(Base):
    def test_suffix(self):
        r = self.clean
        i = jo.resolve(r, sel(name="observation_recorded"))
        new, cert = jo.apply(r, {"operator": "delay-journal-suffix", "target": i, "params": {"seconds": 5.0}})
        self.assertEqual(cert["effect_index"], i)
        for j in range(len(r)):
            d = jo.time_of(new[j]) - jo.time_of(r[j])
            self.assertAlmostEqual(d, 5.0 if j >= i else 0.0, places=6)
        self.assertEqual(new[:i], r[:i])
        self.assertMapConsistent(r, new, cert)
        self.assertEqual(cert["index_map"], list(range(len(r))))

    def test_errors(self):
        for s, exc in ((-1.0, jo.Inapplicable), (0.0, jo.NotActivated), ("x", jo.Inapplicable)):
            with self.assertRaises(exc):
                jo.apply(self.clean, {"operator": "delay-journal-suffix", "target": 3, "params": {"seconds": s}})


class SetField(Base):
    def one(self, key, occurrence, field, value, **kw):
        recipe = {"operator": "set-knowledge-field", "target": sel(record="knowledge", key=key, occurrence=occurrence),
                  "params": {"field": field, "value": value, **kw}}
        return jo.apply(self.clean, recipe)

    def test_option_f64_keeps_some(self):
        new, cert = self.one("Detections", 3, "screw_entropy", 1.25)
        i = cert["resolved"]["target"]
        self.assertEqual(new[i]["payload"]["version"]["value"]["payload"]["screw_entropy"], {"$tag": "Some", "payload": 1.25})
        self.assertEqual(cert["after"]["screw_entropy"]["payload"], 1.25)
        self.assertEqual(cert["before"]["screw_entropy"]["$tag"], "Some")
        self.assertEqual(cert["effect_index"], i)
        # only that one record changed: citations stay coherent
        self.assertEqual(cert["changed"], [i])

    def test_option_to_none_and_int_for_float(self):
        new, cert = self.one("Detections", 1, "screw_entropy", None)
        self.assertEqual(new[cert["resolved"]["target"]]["payload"]["version"]["value"]["payload"]["screw_entropy"], {"$tag": "None"})
        new, cert = self.one("Detections", 1, "screw_entropy", 1)
        self.assertEqual(cert["after"]["screw_entropy"]["payload"], 1.0)
        self.assertIsInstance(cert["after"]["screw_entropy"]["payload"], float)

    def test_i64_bool_str_list(self):
        new, cert = self.one("ActiveModel", 1, "model_id", 2)
        self.assertEqual(new[cert["resolved"]["target"]]["payload"]["version"]["value"]["payload"]["model_id"], 2)
        with self.assertRaises(jo.Inapplicable):
            self.one("ActiveModel", 1, "model_id", 2.5)
        with self.assertRaises(jo.Inapplicable):
            self.one("ActiveModel", 1, "model_id", True)
        k = jo.resolve(self.clean, sel(key="EntropyHistory", occurrence=5))
        value = self.clean[k]["payload"]["version"]["value"]["payload"]
        self.assertTrue(value["values"])
        new, cert = self.one("EntropyHistory", 5, "values", [0.5, 0.25])
        self.assertEqual(new[k]["payload"]["version"]["value"]["payload"]["values"], [0.5, 0.25])
        with self.assertRaises(jo.Inapplicable):
            self.one("EntropyHistory", 5, "values", ["a"])
        new, cert = self.one("EntropyHistory", 5, "frame_paths", ["a", "b"])
        with self.assertRaises(jo.Inapplicable):
            self.one("EntropyHistory", 5, "frame_paths", [1])
        new, _ = self.one("Detections", 2, "frame_path", "frames/x.jpg")

    def test_bool_field(self):
        r = self.clean
        i = jo.resolve(r, sel(key="InPlanning", occurrence=2))
        field = next(k for k, v in r[i]["payload"]["version"]["value"]["payload"].items() if isinstance(v, bool))
        new, cert = self.one("InPlanning", 2, field, not r[i]["payload"]["version"]["value"]["payload"][field])
        self.assertIsInstance(cert["after"][field], bool)
        with self.assertRaises(jo.Inapplicable):
            self.one("InPlanning", 2, field, 1)

    def test_none_option_needs_inference(self):
        # model_id of an empty history is {"$tag":"None"}; a hint or the value type picks the type
        new, cert = self.one("EntropyHistory", 1, "model_id", 2)
        self.assertEqual(cert["after"]["model_id"], {"$tag": "Some", "payload": 2})

    def test_unknown_field_and_noop(self):
        with self.assertRaises(jo.Inapplicable):
            self.one("Detections", 1, "no_such", 1)
        i = jo.resolve(self.clean, sel(key="ActiveModel", occurrence=1))
        same = self.clean[i]["payload"]["version"]["value"]["payload"]["model_id"]
        with self.assertRaises(jo.NotActivated):
            self.one("ActiveModel", 1, "model_id", same)
        with self.assertRaises(jo.Inapplicable):
            jo.apply(self.clean, {"operator": "set-knowledge-field", "target": sel(role="Plan", step="Start"),
                                  "params": {"field": "x", "value": 1}})


class PhaseRef(Base):
    def test_stale_reference(self):
        r = self.clean
        # Analysis Read EntropyHistory cites the latest; point it at an earlier version.
        t = jo.resolve(r, sel(role="Analysis", step="Read", key="EntropyHistory", occurrence=5))
        src = jo.resolve(r, sel(key="EntropyHistory", occurrence=2))
        new, cert = jo.apply(r, {"operator": "set-phase-knowledge-reference", "target": t, "params": {"source": src}})
        self.assertEqual(jo.phase_refs(new[t])[0], jo.kref(r[src]))
        self.assertNotEqual(jo.phase_refs(r[t])[0], jo.kref(r[src]))
        self.assertEqual(cert["effect_index"], t)
        self.assertEqual(cert["changed"], [t])

    def test_rejections(self):
        r = self.clean
        t = jo.resolve(r, sel(role="Analysis", step="Read", key="EntropyHistory", occurrence=2))
        future = jo.resolve(r, sel(key="EntropyHistory", occurrence=9))
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "set-phase-knowledge-reference", "target": t, "params": {"source": future}})
        other = jo.resolve(r, sel(key="FrameRef", occurrence=1))
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "set-phase-knowledge-reference", "target": t, "params": {"source": other}})
        current = jo.resolve(r, sel(key="EntropyHistory", occurrence=1))
        same = jo.phase_refs(r[t])[0]
        cur_def = next(j for j in jo.resolve_all(r, sel(key="EntropyHistory")) if jo.kref(r[j]) == same)
        with self.assertRaises(jo.NotActivated):
            jo.apply(r, {"operator": "set-phase-knowledge-reference", "target": t, "params": {"source": cur_def}})
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "set-phase-knowledge-reference", "target": sel(key="Detections"), "params": {"source": 0}})

    def test_event_and_end_refs(self):
        r = self.clean
        t = jo.resolve(r, sel(role="Analysis", name="detection_completed", occurrence=4))
        src = jo.resolve(r, sel(key="FrameRef", occurrence=1))
        new, cert = jo.apply(r, {"operator": "set-phase-knowledge-reference", "target": t, "params": {"source": src}})
        self.assertIn(jo.kref(r[src]), jo.phase_refs(new[t]))


class Rebind(Base):
    def test_rebind_plan_start(self):
        r = self.retry
        t = jo.resolve(r, sel(role="Plan", step="Start", trigger="PlanRejected"))
        src = jo.resolve(r, sel(name="plan_rejected"))
        self.assertLess(src, t)
        # Same trigger tag: rebind PlanRejected Start to the same event is a no-op
        with self.assertRaises(jo.NotActivated):
            jo.apply(r, {"operator": "rebind-activation-cause", "target": t, "params": {"source": src}})
        # Non-matching trigger is inapplicable
        t1 = jo.resolve(r, sel(role="Plan", step="Start", trigger="AnomalyDetected"))
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "rebind-activation-cause", "target": t1, "params": {"source": sel(name="plan_generated")}})

    def test_rebind_to_earlier_emission(self):
        r = self.clean
        t = jo.resolve(r, sel(role="Analysis", step="Start", occurrence=5))
        src = jo.resolve(r, sel(name="observation_recorded", occurrence=2))
        new, cert = jo.apply(r, {"operator": "rebind-activation-cause", "target": t, "params": {"source": src}})
        aid = r[t]["payload"]["activation"]["activation_id"]
        cause = r[src]["payload"]["step"]["payload"]["emission"]
        for x in new:
            if jo.is_phase(x) and x["payload"]["activation"]["activation_id"] == aid:
                self.assertEqual(x["payload"]["activation"]["caused_by"], {"$tag": "Some", "payload": cause})
        changed_acts = {new[j]["payload"]["activation"]["activation_id"] for j in cert["changed"]}
        self.assertEqual(changed_acts, {aid})
        self.assertGreater(len(cert["changed"]), 3)  # every Phase record of the activation
        self.assertEqual(cert["effect_index"], t)

    def test_future_and_foreign_run(self):
        r = self.clean
        t = jo.resolve(r, sel(role="Analysis", step="Start", occurrence=2))
        future = jo.resolve(r, sel(name="observation_recorded", occurrence=6))
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "rebind-activation-cause", "target": t, "params": {"source": future}})
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "rebind-activation-cause", "target": sel(role="Analysis", step="Read", occurrence=1),
                         "params": {"source": 0}})


class AbortReason(Base):
    def test_swap(self):
        r = self.abort
        i = jo.resolve(r, sel(name="adaptation_aborted"))
        self.assertEqual(r[i]["payload"]["step"]["payload"]["payload"]["detail"]["payload"]["reason"], "replan_budget_exhausted")
        new, cert = jo.apply(r, {"operator": "set-abort-reason", "target": i})
        body = new[i]["payload"]["step"]["payload"]["payload"]
        self.assertEqual(body["detail"]["payload"]["reason"], "no_distinct_candidate")
        self.assertEqual(body["message"]["reason"], {"$tag": "Some", "payload": "no_distinct_candidate"})
        self.assertEqual(cert["changed"], [i])
        # explicit, alias and no-op
        new2, _ = jo.apply(new, {"operator": "set-abort-reason", "target": i, "params": {"reason": "ReplanBudgetExhausted"}})
        self.assertEqual(new2, r)
        with self.assertRaises(jo.NotActivated):
            jo.apply(r, {"operator": "set-abort-reason", "target": i, "params": {"reason": "replan_budget_exhausted"}})
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "set-abort-reason", "target": i, "params": {"reason": "other"}})
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "set-abort-reason", "target": sel(name="plan_rejected")})

    def test_no_distinct_to_budget(self):
        r = self.nodistinct
        i = jo.resolve(r, sel(name="adaptation_aborted", episode=2))
        new, _ = jo.apply(r, {"operator": "set-abort-reason", "target": i})
        self.assertEqual(new[i]["payload"]["step"]["payload"]["payload"]["detail"]["payload"]["reason"], "replan_budget_exhausted")


class OmitKnowledge(Base):
    def test_omit_reset_update(self):
        r = self.clean
        # the deployment reset of EntropyHistory is the last EntropyHistory definition
        i = jo.resolve_all(r, sel(key="EntropyHistory"))[-1]
        ref = jo.kref(r[i])
        pred = jo.kref(r[jo.resolve_all(r, sel(key="EntropyHistory"))[-2]])
        new, cert = jo.apply(r, {"operator": "omit-knowledge-update", "target": i})
        self.assertEqual(len(new), len(r) - 2)
        self.assertEqual(cert["index_map"][i], None)
        self.assertEqual(cert["index_map"][i + 1], None)
        self.assertEqual(cert["removed"], [i, i + 1])
        self.assertFalse(any(ref == x for rec in new if jo.is_phase(rec) for x in jo.phase_refs(rec)))
        self.assertTrue(all(jo.ref_id(jo.kref(x)) != jo.ref_id(ref) for x in new if jo.is_knowledge(x)))
        self.assertEqual(cert["effect_index"], i)
        jo.validate(new)
        self.assertEqual(cert["after"]["redirected_to"], pred)

    def test_redirects_later_citations(self):
        r = self.clean
        i = jo.resolve(r, sel(key="EntropyHistory", occurrence=3))
        ref, pred = jo.kref(r[i]), jo.kref(r[jo.resolve(r, sel(key="EntropyHistory", occurrence=2))])
        cites = [j for j, x in enumerate(r) if jo.is_phase(x) and ref in jo.phase_refs(x) and j > i + 1]
        self.assertTrue(cites)
        new, cert = jo.apply(r, {"operator": "omit-knowledge-update", "target": i})
        for j in cites:
            self.assertIn(pred, jo.phase_refs(new[cert["index_map"][j]]))

    def test_no_predecessor_or_no_witness(self):
        with self.assertRaises(jo.Inapplicable):
            jo.apply(self.clean, {"operator": "omit-knowledge-update", "target": sel(key="ActiveModel", occurrence=1)})
        with self.assertRaises(jo.Inapplicable):
            jo.apply(self.clean, {"operator": "omit-knowledge-update", "target": sel(role="Plan", step="Start")})

    def test_renumber_option_keeps_sequence_dense(self):
        r = self.clean
        i = jo.resolve(r, sel(key="EntropyHistory", occurrence=3))
        new, _ = jo.apply(r, {"operator": "omit-knowledge-update", "target": i, "params": {"renumber": True}})
        seqs = [jo.kref(x)["global_write_sequence"] for x in new if jo.is_knowledge(x)]
        self.assertEqual(seqs, list(range(1, len(seqs) + 1)))
        jo.validate(new)


class InsertCounter(Base):
    def test_insert(self):
        r = self.retry
        i = paired_counter(r)
        epoch = jo.kref(r[i])["store_epoch"]
        seq = jo.kref(r[i])["global_write_sequence"]
        new, cert = jo.apply(r, {"operator": "insert-counter-update", "target": i, "params": {"value": 2}})
        self.assertEqual(len(new), len(r) + 2)
        self.assertEqual(cert["inserted"], [i + 2, i + 3])
        add, wit = new[i + 2], new[i + 3]
        self.assertEqual(jo.kref(add)["global_write_sequence"], seq + 1)
        self.assertEqual(add["payload"]["version"]["value"]["payload"]["count"], 2)
        self.assertEqual(jo.phase_refs(wit), [jo.kref(add)])
        self.assertEqual(cert["after"]["count"], 2)
        # later write sequences moved up by one, densely and coherently
        seqs = [jo.kref(x)["global_write_sequence"] for x in new if jo.is_knowledge(x)]
        self.assertEqual(seqs, list(range(1, len(seqs) + 1)))
        # every later citation of the old counter now cites the new version
        old_ref = jo.kref(r[i])
        for rec in new[i + 4:]:
            if jo.is_phase(rec):
                self.assertNotIn(old_ref, jo.phase_refs(rec))
        self.assertEqual(cert["effect_index"], i + 2)
        self.assertMapConsistent(r, new, cert)
        jo.validate(new)

    def test_errors(self):
        for kw, params in (({"target": sel(key="Detections", occurrence=1)}, {"value": 1}),
                           ({"target": sel(key="ReplanningCounter", occurrence=1)}, {"value": -1}),
                           ({"target": sel(key="ReplanningCounter", occurrence=1)}, {"value": 1.5})):
            with self.assertRaises(jo.Inapplicable):
                jo.apply(self.retry, {"operator": "insert-counter-update", "params": params, **kw})


class OmitRecordAndSteps(Base):
    def test_omit_phase_record(self):
        r = self.clean
        i = jo.resolve(r, sel(role="Analysis", step="ServiceStarted", occurrence=3))
        new, cert = jo.apply(r, {"operator": "omit-record", "target": i})
        self.assertEqual(len(new), len(r) - 1)
        self.assertEqual(cert["index_map"][i], None)
        self.assertEqual(cert["index_map"][i + 1], i)
        self.assertEqual(cert["effect_index"], i)
        self.assertMapConsistent(r, new, cert)

    def test_omit_cited_knowledge_is_inapplicable(self):
        with self.assertRaises(jo.Inapplicable):
            jo.apply(self.clean, {"operator": "omit-record", "target": sel(key="Detections", occurrence=2)})

    def test_omit_last_record(self):
        r = self.clean
        new, cert = jo.apply(r, {"operator": "omit-record", "target": len(r) - 1})
        self.assertEqual(cert["effect_index"], len(new))

    def test_steps_compose(self):
        r = self.clean
        i = jo.resolve(r, sel(role="Analysis", name="detection_completed", occurrence=2))
        new, cert = jo.apply(r, {"steps": [
            {"operator": "duplicate-record", "target": i},
            {"operator": "delay-journal-suffix", "target": i + 2, "params": {"seconds": 1.0}}]})
        self.assertEqual(len(new), len(r) + 1)
        self.assertEqual(cert["effect_index"], i + 1)
        self.assertEqual(cert["index_map"][i], i)
        self.assertEqual(cert["index_map"][i + 1], i + 2)

    def test_unknown_operator_and_input_unmodified(self):
        r = copy.deepcopy(self.clean)
        with self.assertRaises(jo.Inapplicable):
            jo.apply(r, {"operator": "no-such", "target": 0})
        jo.apply(r, {"operator": "delay-journal-suffix", "target": 3, "params": {"seconds": 2}})
        self.assertEqual(r, self.clean)


# ---------------------------------------------------------- frozen checker

def _have_checker():
    return CHECKER.exists() and SHARD_CHECKER.exists()


@unittest.skipUnless(_have_checker(), "frozen checker not available")
class FrozenChecker(unittest.TestCase):
    """Edits meant to be wire-valid must be accepted by the native source."""

    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("shard_checker", SHARD_CHECKER)
        cls.checker = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.checker)
        cls.tmp = tempfile.TemporaryDirectory()
        cls.roots = Path(cls.tmp.name) / "roots"
        cls.roots.mkdir()
        listing = subprocess.run(["git", "-C", str(WORKTREE), "ls-tree", "--name-only", "81d30dd",
                                  "trustworthiness_specs/screw-detection/"], capture_output=True, text=True)
        if listing.returncode != 0:
            raise unittest.SkipTest("commit 81d30dd unavailable")
        for name in listing.stdout.split():
            data = subprocess.run(["git", "-C", str(WORKTREE), "show", f"81d30dd:{name}"], capture_output=True).stdout
            (cls.roots / Path(name).name).write_bytes(data)
        cls.clock = json.loads((FIX / "clean.trial.json").read_text())["journal_clock"]
        cls.count = 0

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def replay(self, records, root="strengthened"):
        type(self).count += 1
        d = Path(self.tmp.name) / f"run{self.count}"
        d.mkdir()
        journal = d / "journal.jsonl"
        jo.dump(records, journal)
        return self.checker.replay(CHECKER, self.roots, root, journal, d / "out", self.clock, len(records), timeout=120)

    def accepted(self, records, root="strengthened"):
        res = self.replay(records, root)
        self.assertEqual(res["status"], "complete", res.get("stderr_tail"))
        return res

    def test_unchanged_roundtrip_complete(self):
        base = self.accepted(fx("clean"))
        self.assertEqual(base["findings"].get("journal_invalid", []), [])

    def mutant(self, name, recipe):
        new, cert = jo.apply(fx(name), recipe)
        return new, cert, self.accepted(new)

    def test_all_operators_accepted_by_native_source(self):
        cases = {
            "dup-event": ("clean", {"operator": "duplicate-record", "target": sel(name="observation_recorded", occurrence=2)}),
            "dup-write": ("clean", {"operator": "duplicate-record", "target": sel(role="Monitor", step="Write", occurrence=2)}),
            "delay": ("clean", {"operator": "delay-journal-suffix", "target": sel(name="observation_recorded", occurrence=3), "params": {"seconds": 5.0}}),
            "set-f64": ("clean", {"operator": "set-knowledge-field", "target": sel(key="Detections", occurrence=4), "params": {"field": "screw_entropy", "value": 1.25}}),
            "set-i64": ("clean", {"operator": "set-knowledge-field", "target": sel(key="ActiveModel", occurrence=2), "params": {"field": "model_id", "value": 1}}),
            "set-ref": ("clean", {"operator": "set-phase-knowledge-reference", "target": sel(role="Analysis", step="Read", key="EntropyHistory", occurrence=6),
                                  "params": {"source": sel(key="EntropyHistory", occurrence=2)}}),
            "rebind": ("clean", {"operator": "rebind-activation-cause", "target": sel(role="Analysis", step="Start", occurrence=5),
                                 "params": {"source": sel(name="observation_recorded", occurrence=2)}}),
            "abort-reason": ("abort", {"operator": "set-abort-reason", "target": sel(name="adaptation_aborted")}),
            "omit-knowledge": ("clean", {"operator": "omit-knowledge-update", "target": sel(key="InPlanning", occurrence=3)}),
            "omit-knowledge-dense": ("clean", {"operator": "omit-knowledge-update", "target": sel(key="EntropyHistory", occurrence=4), "params": {"renumber": True}}),
            "insert-counter": ("retry", {"operator": "insert-counter-update", "target": paired_counter(fx("retry")), "params": {"value": 2}}),
            "omit-record": ("clean", {"operator": "omit-record", "target": sel(role="Analysis", step="ServiceStarted", occurrence=3)}),
        }
        results = {}
        for name, (fixture, recipe) in cases.items():
            with self.subTest(name):
                new, cert, res = self.mutant(fixture, recipe)
                results[name] = res["status"]
        self.assertTrue(all(v == "complete" for v in results.values()), results)

    def test_domain_edit_is_detected_not_rejected(self):
        base = self.accepted(fx("clean"))
        new, cert, res = self.mutant("clean", {"operator": "set-knowledge-field",
                                               "target": sel(key="Detections", occurrence=4),
                                               "params": {"field": "screw_entropy", "value": 1.25}})
        added = set(res["findings"].get("bad_uncertainty", [])) - set(base["findings"].get("bad_uncertainty", []))
        self.assertTrue(added)
        self.assertGreaterEqual(min(added), cert["effect_index"])


if __name__ == "__main__":
    unittest.main()
