"""Tests for the controlled application scenario harness.

Run (from the worktree, with the RPIO environment of DESIGN.md):

    RPIO_SOURCE=... PYTHONPATH="$RPIO_SOURCE:$PWD" PYTHONDONTWRITEBYTECODE=1 \
        python -m unittest evaluation.experiments.maplek.full-catalogue-v2-20261021.test_scenarios
    # or, from this directory:  python -m unittest test_scenarios

Every scenario is captured once (a few seconds each) and its oracle predicate is
checked; paired controls are compared structurally with their fault scenario.
"""
import json
import pathlib
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import scenarios as S  # noqa: E402

HISTORICAL = [
    "sc01-healthy", "sc05-starvation", "sc06-domain-high", "sc06-domain-low", "sc08-recovery",
    "sc08-partial", "sc08-ineffective", "sc08-regress", "sc08-execution-failure", "sc08-unfinished",
    "sc08-unfinished-judging", "sc09-no-plan", "sc09-retry-exhausted", "mf04u-provider-unavailable",
    "mf04c-repeated-inference", "mf04c-single-inference-control", "mf06u-anomaly-omitted",
    "mf09w-authorization-omitted", "mf10u-retry-omitted", "mf11u-effect-not-applied",
    "mf11c-repeated-effect", "mf11c-single-effect-control"]
NEW = ["cf02-three-swaps-within-3w", "cf02-slow-cycles", "cf02-outside-both-windows",
       "cf02-fast-outside-cycle-window", "budget-episode-control", "mf09w-gate-control", "mf09w-gate-misapplied",
       "mf01c-repeated-capture", "mf04c-unsolicited-inference", "mf11v-wrong-model-applied",
       "cf01-execfail-swap-raises", "mf13c-repeated-rolling-append", "mf01u-observation-omitted",
       "mf05u-completion-omitted", "mf07u-proposal-omitted", "mf12u-terminal-omitted", "mf12u-abort-omitted",
       "mf04u-false-absence", "mf06v-threshold-withheld", "mf06v-window-attribute", "mf09u-gate-threshold-raised",
       "mf10u-premature-budget-abort", "mf10v-retry-beyond-budget",
       "scheduled-baseline", "mf06v-wrong-admission-threshold", "mf06v-control",
       "mf07s-same-evidence-reproposal", "mf07s-interleaved-control"]


class ClockTests(unittest.TestCase):
    def test_schedule_and_tick(self):
        c = S.ScheduledClock(period=2.0)
        first = c()
        self.assertEqual(first, 1000.0)
        self.assertEqual(c(), 1000.0 + 2 ** -8)
        c.begin_request(0)
        self.assertEqual(c(), 1002.0)
        c.begin_request(3)
        self.assertEqual(c(), 1008.0)
        self.assertEqual(c.label, "fullcat.scheduled")

    def test_never_decreases_when_a_request_overruns(self):
        c = S.ScheduledClock(period=0.001)
        c.begin_request(0)
        before = [c() for _ in range(10)]
        c.begin_request(1)                      # scheduled time already passed
        after = c()
        self.assertGreaterEqual(after, before[-1])

    def test_period_override_and_stall(self):
        c = S.ScheduledClock(period=40.0)
        c.begin_request(2)
        self.assertEqual(c(), 1002.0 + 80.0)
        c.stall(5.0, "declared")
        self.assertAlmostEqual(c(), 1002.0 + 80.0 + 2 ** -8 + 5.0)
        self.assertEqual(c.stalls[0]["seconds"], 5.0)

    def test_immediate_request_does_not_wait_for_schedule(self):
        c = S.ScheduledClock(period=2.0)
        c.begin_request(0)
        c()
        t = c.t
        c.begin_request(5, immediate=True)
        self.assertEqual(c.t, t)


class RegistryTests(unittest.TestCase):
    def test_all_historical_and_new_scenarios_registered(self):
        for sid in HISTORICAL + NEW:
            self.assertIn(sid, S.SCENARIOS)
        self.assertEqual(len(HISTORICAL), 22)

    def test_paired_controls_exist_and_cross_reference(self):
        for sid, spec in S.SCENARIOS.items():
            if spec.paired_control:
                self.assertIn(spec.paired_control, S.SCENARIOS, sid)
            if spec.fault_class:
                self.assertTrue(spec.paired_control, f"{sid} has a fault class but no paired control")

    def test_cli_list(self):
        out = subprocess.run([sys.executable, str(HERE / "scenarios.py"), "--list"], capture_output=True,
                             text=True, check=True).stdout
        self.assertEqual(json.loads(out), list(S.SCENARIOS))


class Captures(unittest.TestCase):
    """One capture per scenario, shared by all tests of this class."""
    cache: dict = {}
    root: pathlib.Path

    @classmethod
    def setUpClass(cls):
        scratch = HERE / "_scratch"
        scratch.mkdir(exist_ok=True)
        cls.root = pathlib.Path(tempfile.mkdtemp(prefix="test-", dir=scratch))

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.root, ignore_errors=True)

    @classmethod
    def get(cls, sid):
        if sid not in cls.cache:
            out = cls.root / sid
            oracle = S.capture(sid, out)
            records = [json.loads(line) for line in (out / "journal.jsonl").read_text().splitlines()]
            cls.cache[sid] = {
                "dir": out, "oracle": oracle, "jv": S.JV(records), "records": records,
                "trial": json.loads((out / "trial.json").read_text()),
                "calls": json.loads((out / "calls.json").read_text())}
        return cls.cache[sid]


class ScenarioTests(Captures):
    def test_every_scenario_oracle_established_and_files_consistent(self):
        import hashlib
        for sid in S.SCENARIOS:
            with self.subTest(sid):
                c = self.get(sid)
                o = c["oracle"]
                self.assertEqual(o["schema"], "fullcat-scenario-oracle/1")
                self.assertTrue(o["predicate"]["established"], o["predicate"]["reason"])
                self.assertEqual(o["scenario"], sid)
                self.assertEqual(o["journal_records"], len(c["records"]))
                t = c["trial"]
                self.assertEqual(t["journal_clock"], "fullcat.scheduled")
                self.assertEqual(t["record_count"], len(c["records"]))
                self.assertEqual(t["sha256"], hashlib.sha256((c["dir"] / "journal.jsonl").read_bytes()).hexdigest())
                self.assertTrue(t["epoch"])
                self.assertTrue(c["jv"].monotone())
                self.assertGreaterEqual(c["jv"].time[0], 1000.0)
                if o["judged_interval"]:
                    a, b = o["judged_interval"]
                    self.assertTrue(0 <= a <= b < o["journal_records"])
                if o["effect_index"] is not None:
                    self.assertTrue(0 <= o["effect_index"] < o["journal_records"])
                fault = S.SCENARIOS[sid].fault_class
                if fault:
                    self.assertIsNotNone(o["judged_interval"], sid)
                self.assertEqual(sorted(c["calls"]), sorted(
                    ["scenario", "calls", "injections", "deliveries", "requests", "clock", "effective_swaps",
                     "final_model", "swallowed_exceptions", "callback_failures"]))

    def test_budget_effect_is_the_decision_record_inside_the_interval(self):
        for sid, event in (("mf09u-gate-threshold-raised", "plan_validated"),
                           ("mf10u-premature-budget-abort", "adaptation_aborted"),
                           ("mf10v-retry-beyond-budget", "plan_rejected")):
            with self.subTest(sid):
                c = self.get(sid)
                o, jv = c["oracle"], c["jv"]
                a, b = o["judged_interval"]
                self.assertTrue(a <= o["effect_index"] <= b)
                row = [r for r in c["records"][o["effect_index"]:o["effect_index"] + 1]][0]
                self.assertIn(event, json.dumps(row))      # a decision Event, never a later End record
                self.assertNotEqual(row["payload"].get("step", {}).get("$tag") if isinstance(row.get("payload"), dict) else None, "End")

    def test_request_starts_follow_the_schedule(self):
        c = self.get("cf02-slow-cycles")
        for r in c["calls"]["requests"][:5]:
            self.assertEqual(r["scheduled"], 1002.0 + r["k"] * 40.0)
            self.assertGreaterEqual(r["started"], r["scheduled"])
        starts = [p["t"] for p in c["jv"].starts("Monitor")]
        self.assertGreaterEqual(starts[1] - starts[0], 40.0)

    def test_record_ticks_inside_a_request(self):
        c = self.get("sc01-healthy")
        times = sorted(set(c["jv"].time))
        diffs = [round(b - a, 9) for a, b in zip(times, times[1:]) if b - a < 1.0]
        self.assertTrue(all(d == 2 ** -8 for d in diffs))

    # -- seams -------------------------------------------------------------
    def test_suppressed_publication_is_not_journalled_and_no_consumer_ran(self):
        for sid, topic, consumer in (("mf06u-anomaly-omitted", "anomaly_detected", "Plan"),
                                     ("mf09w-authorization-omitted", "plan_validated", "Execute"),
                                     ("mf10u-retry-omitted", "plan_rejected", None)):
            with self.subTest(sid):
                c = self.get(sid)
                jv = c["jv"]
                self.assertEqual(jv.events(topic), [])
                inj = [i for i in c["calls"]["injections"] if i["seam"] == "suppress-publication"]
                self.assertEqual(len(inj), 1)
                if consumer:
                    self.assertEqual(jv.starts(consumer), [])
                else:
                    self.assertEqual(len(jv.starts("Plan")), 1)      # no retry ran

    def test_delivery_held_forever_is_journalled_but_not_consumed(self):
        c = self.get("sc08-unfinished")
        jv = c["jv"]
        self.assertEqual(len(jv.events("anomaly_detected")), 1)
        self.assertEqual(jv.starts("Plan"), [])

    def test_interleaved_retry_runs_cycles_before_delivery(self):
        c = self.get("scheduled-baseline")
        jv = c["jv"]
        rej = jv.events("plan_rejected")[0]
        plan_starts = [p for p in jv.starts("Plan") if p["i"] > rej["i"]]
        monitors = [p for p in jv.starts("Monitor") if rej["i"] < p["i"] < plan_starts[0]["i"]]
        self.assertGreaterEqual(len(monitors), 1)
        self.assertEqual(plan_starts[0]["caused_by"]["activation_id"], rej["act"])
        self.assertTrue(c["calls"]["deliveries"])

    def test_synchronous_retry_has_no_intervening_cycle(self):
        c = self.get("mf07s-same-evidence-reproposal")
        jv = c["jv"]
        rej = jv.events("plan_rejected")[0]
        nxt = [p for p in jv.starts() if p["i"] > rej["i"]][0]
        self.assertEqual(nxt["role"], "Plan")

    def test_wrong_threshold_override_is_recorded_and_evidence_is_truthful(self):
        c = self.get("mf06v-wrong-admission-threshold")
        ov = [i for i in c["calls"]["injections"] if i["seam"] == "node-attribute-override"]
        self.assertEqual(ov[0]["role"], "Analysis")
        self.assertEqual(ov[0]["before"], 0.35)
        self.assertEqual(ov[0]["after"], 0.1)
        f = c["oracle"]["predicate"]["facts"]
        self.assertLessEqual(f["truthful_average"], 0.35)

    def test_provider_failure_aborts_only_analysis(self):
        c = self.get("mf04u-provider-unavailable")
        jv = c["jv"]
        a = jv.starts("Analysis")[0]
        self.assertTrue(jv.outcome(a["act"]).startswith("Aborted"))
        m = jv.starts("Monitor")[0]
        self.assertTrue(jv.outcome(m["act"]).startswith("Monitored"))
        self.assertEqual(c["trial"]["callback_failures"], [["Analysis", "observation failed"]])

    def test_legitimate_death_leaves_no_end_and_node_stops_consuming(self):
        c = self.get("sc08-unfinished-judging")
        jv = c["jv"]
        leg = jv.starts("Legitimate")
        self.assertEqual(len(leg), 1)
        self.assertIsNone(jv.end(leg[0]["act"]))
        sv6 = [s for s in jv.by_act[leg[0]["act"]] if s["step"] == "ServiceStarted"]
        self.assertEqual([s["service"] for s in sv6], ["SV-06"])

    def test_call_log_distinguishes_analysis_and_validation_detects(self):
        c = self.get("sc09-retry-exhausted")
        calls = c["calls"]["calls"]
        kinds = {x.get("kind") for x in calls if x["call"] == "detect"}
        self.assertEqual(kinds, {"analysis", "validation"})
        roles = {(x["kind"], x["role"]) for x in calls if x["call"] == "detect"}
        self.assertEqual(roles, {("analysis", "Analysis"), ("validation", "Legitimate")})
        acts = {x["activation_id"] for x in calls if x["call"] == "detect" and x["kind"] == "validation"}
        starts = {p["act"] for p in c["jv"].starts("Legitimate")}
        self.assertTrue(acts and acts <= starts)

    def test_detect_twice_and_swap_twice_are_logged_not_journalled(self):
        c = self.get("mf04c-repeated-inference")
        calls = c["calls"]["calls"]
        self.assertTrue(any(x.get("repeat") for x in calls if x["call"] == "detect"))
        c = self.get("mf11c-repeated-effect")
        self.assertEqual(len([x for x in c["calls"]["calls"] if x["call"] == "swap_model"]), 2)
        self.assertEqual(len(c["jv"].kwrites("ActionCommand")), 1)

    def test_swap_noop_leaves_core_unchanged(self):
        c = self.get("sc08-execution-failure")
        self.assertEqual(c["calls"]["effective_swaps"], [])
        self.assertEqual(c["calls"]["final_model"], 1)

    def test_narrowed_adaptive_set_is_recorded(self):
        c = self.get("sc09-no-plan")
        self.assertTrue(any(i["seam"] == "adaptive-model-set" for i in c["calls"]["injections"]))

    def test_entropy_schedule_with_none(self):
        c = self.get("sc05-starvation")
        res = [x["result"] for x in c["calls"]["calls"] if x["call"] == "detect"]
        self.assertEqual(res[:20], [None] * 10 + [0.125] * 10)
        self.assertEqual(set(res[20:]), {0.125})

    # -- paired controls --------------------------------------------------------
    def _topics(self, sid):
        return [e["topic"] for e in self.get(sid)["jv"].events()]

    def test_controls_have_the_fault_structure_without_the_fault(self):
        self.assertEqual(self._topics("mf04c-repeated-inference"), self._topics("mf04c-single-inference-control"))
        self.assertEqual(self._topics("mf11c-repeated-effect"), self._topics("mf11c-single-effect-control"))
        self.assertEqual(self._topics("mf11u-effect-not-applied"), self._topics("mf11c-single-effect-control"))
        rec = self._topics("sc08-recovery")
        self.assertEqual(self._topics("mf11c-single-effect-control")[:len(rec)], rec)
        # the controls carry no injection
        for sid in ("mf04c-single-inference-control", "mf11c-single-effect-control", "mf06v-control", "sc01-healthy"):
            self.assertEqual([i for i in self.get(sid)["calls"]["injections"] if i["seam"] != "adaptive-model-set"],
                             [], sid)
        # omission scenarios equal sc08-recovery up to the omitted publication
        rec = self._topics("sc08-recovery")
        self.assertEqual(self._topics("mf06u-anomaly-omitted")[:rec.index("anomaly_detected")],
                         rec[:rec.index("anomaly_detected")])
        # MF-07-S pair: same proposals/rejection, only the evidence version differs
        a, b = self.get("mf07s-same-evidence-reproposal"), self.get("mf07s-interleaved-control")
        self.assertEqual(self._topics("mf07s-same-evidence-reproposal")[:6], self._topics("mf07s-interleaved-control")[:6])
        self.assertTrue(a["oracle"]["predicate"]["facts"]["entropy_history_versions"][0]
                        == a["oracle"]["predicate"]["facts"]["entropy_history_versions"][1])
        self.assertTrue(b["oracle"]["predicate"]["facts"]["entropy_history_versions"][0]
                        != b["oracle"]["predicate"]["facts"]["entropy_history_versions"][1])
        # MF-06-V pair: identical evidence, only the admission decision differs
        f = self.get("mf06v-wrong-admission-threshold")["jv"].kwrites("Detections")
        g = self.get("mf06v-control")["jv"].kwrites("Detections")
        self.assertEqual([w["value"]["screw_entropy"] for w in f[:W_]], [w["value"]["screw_entropy"] for w in g[:W_]])
        self.assertNotIn("anomaly_detected", self._topics("mf06v-control"))
        # CF-02: primary and slow-cycles share the cycle count; the controls are outside the windows
        x = self.get("cf02-three-swaps-within-3w")["oracle"]["predicate"]["facts"]
        y = self.get("cf02-slow-cycles")["oracle"]["predicate"]["facts"]
        z = self.get("cf02-outside-both-windows")["oracle"]["predicate"]["facts"]
        f = self.get("cf02-fast-outside-cycle-window")["oracle"]["predicate"]["facts"]
        self.assertEqual((x["cycles_to_third"], y["cycles_to_third"]), (28, 28))
        self.assertLess(x["span_seconds"], 600.0)
        self.assertGreater(y["span_seconds"], 600.0)
        self.assertGreater(z["cycles_to_third"], 30)
        self.assertGreater(z["span_seconds"], 600.0)
        self.assertGreater(f["cycles_to_third"], 30)
        self.assertLess(f["span_seconds"], 600.0)

    def test_baseline_has_the_four_episode_kinds(self):
        f = self.get("scheduled-baseline")["oracle"]["predicate"]["facts"]
        self.assertEqual(f["executed"], 2)
        self.assertEqual(f["rejections"], 4)
        self.assertEqual(sorted(f["abort_reasons"]), ["no_distinct_candidate", "replan_budget_exhausted"])
        self.assertTrue(f["interleaved_retries"])
        self.assertGreaterEqual(f["tail_seconds"], 150.0)
        self.assertGreaterEqual(f["monitors"], 140)

    # -- new seams -----------------------------------------------------------------
    def test_capture_repeat_is_logged_in_one_activation(self):
        c = self.get("mf01c-repeated-capture")
        caps = [x for x in c["calls"]["calls"] if x["call"] == "capture" and x["ordinal"] == 5]
        self.assertEqual(len(caps), 2)
        self.assertEqual(caps[0]["activation_id"], caps[1]["activation_id"])
        self.assertEqual(len(c["jv"].kwrites("FrameRef", caps[0]["activation_id"])), 1)

    def test_swap_substitute_and_raise(self):
        c = self.get("mf11v-wrong-model-applied")
        sw = [x for x in c["calls"]["calls"] if x["call"] == "swap_model"][0]
        self.assertEqual((sw["requested"], sw["applied_model"]), (2, 3))
        cmd = c["jv"].kwrites("ActionCommand")[-1]["value"]
        self.assertEqual((cmd["model_id"], cmd["effect_model_id"], cmd["effect_acknowledged"]), (2, 3, False))
        c = self.get("cf01-execfail-swap-raises")
        ex = c["jv"].starts("Execute")[0]
        self.assertTrue(c["jv"].outcome(ex["act"]).startswith("Aborted"))
        self.assertEqual(c["jv"].events("plan_executed"), [])
        self.assertEqual(c["trial"]["callback_failures"], [["Execute", "observation failed"]])

    def test_rolling_append_repeat_duplicates_evidence(self):
        c = self.get("mf13c-repeated-rolling-append")
        l3 = c["jv"].kwrites("LegitResult")[2]["value"]
        self.assertFalse(l3["evidence_unique"])

    def test_unsolicited_callback_is_an_uncaused_start(self):
        c = self.get("mf04c-unsolicited-inference")
        unc = [s for s in c["jv"].starts("Analysis") if s["caused_by"] is None]
        self.assertEqual(len(unc), 1)
        self.assertTrue(any(i["seam"] == "unsolicited-callback" for i in c["calls"]["injections"]))

    def test_max_replans_and_threshold_overrides(self):
        for sid, role, attr, after in (("mf10v-retry-beyond-budget", "Legitimate", "max_replans", 4),
                                       ("mf10u-premature-budget-abort", "Legitimate", "max_replans", 0),
                                       ("mf09w-gate-misapplied", "Legitimate", "entropy_threshold", 0.25)):
            inj = [i for i in self.get(sid)["calls"]["injections"] if i["seam"] == "node-attribute-override"]
            self.assertEqual((inj[0]["role"], inj[0]["attribute"], inj[0]["after"]), (role, attr, after))

    def test_extra_knowledge_write_and_accept_control(self):
        c = self.get("mf15c-extra-acknowledged-command")
        cmds = c["jv"].kwrites("ActionCommand")
        self.assertEqual(len(cmds), 2)
        self.assertEqual(cmds[0]["act"], cmds[1]["act"])
        inj = [i for i in c["calls"]["injections"] if i["seam"] == "extra-knowledge-write"]
        self.assertEqual(len(inj), 1)
        a = self.get("budget-episode-accept-control")
        self.assertEqual(len(a["jv"].events("plan_rejected")), 3)
        self.assertEqual(a["jv"].events("adaptation_aborted"), [])
        self.assertEqual(len(a["jv"].events("plan_executed")), 1)

    def test_equal_schedules_between_fault_and_control(self):
        def scheduled(sid):
            return len([r for r in self.get(sid)["calls"]["requests"] if not r["immediate"]])
        pairs = [("mf06v-wrong-admission-threshold", "mf06v-control"), ("sc06-domain-high", "sc01-healthy"),
                 ("sc06-domain-low", "sc01-healthy"), ("mf04u-provider-unavailable", "sc01-healthy"),
                 ("mf04u-false-absence", "sc01-healthy"), ("mf04c-unsolicited-inference", "sc01-healthy"),
                 ("mf10u-retry-omitted", "sc09-retry-exhausted"), ("mf06u-anomaly-omitted", "sc08-recovery"),
                 ("mf09w-authorization-omitted", "sc08-recovery"), ("mf11u-effect-not-applied", "mf11c-single-effect-control"),
                 ("mf11c-repeated-effect", "mf11c-single-effect-control"),
                 ("mf15c-extra-acknowledged-command", "mf11c-single-effect-control"),
                 ("sc08-execution-failure", "sc08-recovery"), ("mf06v-window-attribute", "sc08-recovery"),
                 ("mf07s-same-evidence-reproposal", "mf07s-interleaved-control"),
                 ("mf09w-gate-misapplied", "mf09w-gate-control"), ("mf09u-gate-threshold-raised", "budget-episode-control"),
                 ("mf10u-premature-budget-abort", "budget-episode-control"),
                 ("mf10v-retry-beyond-budget", "budget-episode-control"),
                 ("budget-episode-accept-control", "budget-episode-control")]
        for f, c in pairs:
            with self.subTest(f):
                self.assertEqual(scheduled(f), scheduled(c))

    def test_every_case_window_and_control_window_is_covered(self):
        path = HERE / "cases.json"
        if not path.exists():
            self.skipTest("cases.json not present")
        cases = [x for x in json.loads(path.read_text())["cases"] if x.get("mechanism") == "scenario"]
        by_id = {x["id"]: x for x in cases}

        def cap(x):
            return x.get("scenario") or x["id"]

        for x in cases:
            if x.get("role") not in ("primary", "variant", "discriminator") or not x.get("fault_anchor"):
                continue
            with self.subTest(x["id"]):
                f = self.get(cap(x))
                a = f["oracle"]["predicate"]["facts"]["anchors"]
                jv = f["jv"]
                lo = a[x["fault_anchor"]]
                w = x["window"]
                if w["kind"] == "duration":
                    D = w["seconds"]
                    self.assertGreaterEqual(jv.time[-1], jv.time[lo] + D)
                    hi = f["oracle"]["judged_interval"][1]
                    self.assertLessEqual(jv.time[hi], jv.time[lo] + D)
                    self.assertLess(hi, jv.n - 1 if jv.time[-1] > jv.time[lo] + D + 3 else jv.n)
                elif w["kind"] == "to-anchor":
                    hi = a[w["end_anchor"]]
                    D = jv.time[hi] - jv.time[lo]
                    self.assertEqual(f["oracle"]["judged_interval"], [lo, hi])
                else:
                    D = 0.0
                    self.assertEqual(f["oracle"]["judged_interval"], [lo, lo])
                self.assertTrue(f["oracle"]["predicate"]["established"], f["oracle"]["predicate"]["reason"])
                if not x.get("paired_control"):
                    continue                    # discriminator without a control
                # the control's [control_anchor, +D] window
                c = self.get(x["paired_control"])
                ca = c["oracle"]["predicate"]["facts"]["anchors"]
                self.assertIn(x["control_anchor"], ca, f"{x['id']}: control anchor missing in {x['paired_control']}")
                clo = ca[x["control_anchor"]]
                self.assertGreaterEqual(c["jv"].time[-1], c["jv"].time[clo] + D,
                                        f"{x['id']}: control window not covered")
                self.assertTrue(c["oracle"]["predicate"]["established"], x["paired_control"])
        for x in cases:
            for k in x.get("anchors_required") or []:
                with self.subTest((x["id"], k)):
                    self.assertIn(k, self.get(cap(x))["oracle"]["predicate"]["facts"]["anchors"])

    def test_every_case_scenario_in_cases_json_exists(self):
        path = HERE / "cases.json"
        if not path.exists():
            self.skipTest("cases.json not present")
        cases = json.loads(path.read_text())["cases"]
        need = set()
        for x in cases:
            if x.get("mechanism") == "scenario":
                need.add(x.get("scenario") or x["id"])
            for k in ("baseline", "paired_control"):
                if isinstance(x.get(k), str):
                    need.add(x[k])
        self.assertEqual(sorted(n for n in need if n not in S.SCENARIOS), [])


W_ = S.W


class CliTests(unittest.TestCase):
    def test_cli_writes_the_four_files_and_refuses_an_existing_directory(self):
        scratch = HERE / "_scratch"
        scratch.mkdir(exist_ok=True)
        base = pathlib.Path(tempfile.mkdtemp(prefix="cli-", dir=scratch))
        try:
            out = base / "x"
            done = subprocess.run([sys.executable, str(HERE / "scenarios.py"), "--scenario", "sc01-healthy",
                                   "--out", str(out)], capture_output=True, text=True)
            self.assertEqual(done.returncode, 0, done.stderr[-500:])
            self.assertEqual(sorted(p.name for p in out.iterdir()),
                             ["calls.json", "journal.jsonl", "oracle.json", "trial.json"])
            again = subprocess.run([sys.executable, str(HERE / "scenarios.py"), "--scenario", "sc01-healthy",
                                    "--out", str(out)], capture_output=True, text=True)
            self.assertNotEqual(again.returncode, 0)
        finally:
            shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
