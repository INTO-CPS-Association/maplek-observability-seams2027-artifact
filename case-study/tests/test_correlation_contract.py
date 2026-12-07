"""Business contract of the MAPLE-K callbacks on real, unobserved rpclpy nodes.

The five nodes run without ``Observation_Config`` on a private in-process
LocalBus and Knowledge store; a plain recorder node collects every published
payload. Callbacks are driven one at a time (the nodes are started but do not
register their callbacks), so each assertion names exactly one decision.
No Redis or camera is simulated as 'validated'.

The observed journal of the same callbacks is tested by
``test_observation_trials``.

Run: python tests/test_correlation_contract.py
"""
import copy
import json
import logging
import pathlib
import sys
import types
import unittest
import uuid

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from rpclpy.node import Node  # noqa: E402

from managing_system import correlation as corr  # noqa: E402
from managing_system import messages as m  # noqa: E402
from managing_system.nodes import (  # noqa: E402
    Analysis, Execute, Legitimate, Monitor, Plan, build_nodes)
from managed_system import core as ss  # noqa: E402
from managed_system.core import ScrewDetectionCore  # noqa: E402
from simulation import SensorPublisher, validate_simulation_profile  # noqa: E402

TOPICS = ("sensor_data_received", "observation_recorded", "detection_completed",
          "anomaly_detected", "cycle_completed", "plan_generated", "plan_rejected",
          "plan_validated", "adaptation_aborted", "plan_executed")


class Core:
    def __init__(self):
        self.detector = types.SimpleNamespace(model_id=1)
        self.rtde = types.SimpleNamespace(get_tcp_pose=lambda: {})
        self.paths = []
        self.entropies = {1: 0.9, 2: 0.1}
        self.swaps = []
        self.captures = 0

    def capture(self, task):
        self.captures += 1
        return dict(frame_path=f"frame-{self.captures:04}.jpg",
                    timestamp="now", brightness=100.0)

    def resolve_model_id(self, task, model):
        return model

    def is_adaptive(self, task):
        return True

    def detect(self, path, model):
        return [], self.entropies[model]

    def append_rolling_image(self, path, window):
        self.paths = (self.paths + [path])[-window:]

    def list_rolling_images(self):
        return list(self.paths)

    def adaptive_model_ids(self):
        return (1, 2)

    def swap_model(self, model):
        self.swaps.append(model)
        self.detector.model_id = model

    def log_knowledge(self, *args):
        pass


def unobserved_section(bus, db):
    """A node section with private LocalBus transport and Knowledge store."""
    return {"Logger_Config": {"log_level": "CRITICAL", "logger_type": "terminal",
                              "format": "%(message)s", "terminal": {}},
            "Knowledge_Config": {"knowledge_type": "local", "db": db},
            "Event_Manager_Config": {"protocol": "local", "bus": bus},
            "Message_Manager_Config": {"protocol": "local", "bus": bus}}


class Recorder(Node):
    """A plain unobserved node that records every loop publication in order."""

    def __init__(self, section):
        super().__init__(section)
        self.events = []
        for topic in TOPICS:
            self.register_event_callback(
                topic, lambda message, topic=topic: self.events.append(
                    (topic, json.loads(message))))


class UnobservedLoop(unittest.TestCase):
    """Five unregistered, started nodes plus a recorder on a private bus."""

    def setUp(self):
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)
        self.section = unobserved_section(f"contract-{uuid.uuid4().hex}",
                                          f"contract-{uuid.uuid4().hex}")
        corr.fresh_run()
        ss.set_core(Core())
        self.recorder = self.node(Recorder)
        self.monitor = self.node(Monitor)
        self.analysis = self.node(Analysis)
        self.analysis.entropy_window_size = 1
        self.analysis.entropy_threshold = 0.5
        self.plan, self.legit, self.execute = (self.node(Plan), self.node(Legitimate),
                                               self.node(Execute))

    def node(self, cls):
        node = cls(copy.deepcopy(self.section))
        node.start()
        self.addCleanup(node.shutdown)
        return node

    @property
    def events(self):
        return self.recorder.events

    def event(self, name):
        return next(msg for key, msg in reversed(self.events) if key == name)

    def call(self, node, callback, message):
        """Run one callback and fail if it raised (the unobserved policy only logs)."""
        result = getattr(node, callback)(message)
        self.assertIs(node.callback_failed, False,
                      f"{type(node).__name__}.{callback} raised (logged and swallowed)")
        return result

    def knowledge(self, cls):
        return self.monitor.read_knowledge(cls)

    def begin(self, cycle="cycle-1"):
        context = corr.identity(cycle_id=cycle)
        self.call(self.monitor, "monitor", dict(context, detection_type="pc_screen", tcp_pose={}))
        self.call(self.analysis, "analysis", self.event("observation_recorded"))
        return self.event("anomaly_detected")


class ContractTests(UnobservedLoop):
    def test_nodes_are_unobserved(self):
        for node in (self.monitor, self.analysis, self.plan, self.legit, self.execute):
            self.assertIsNone(node._observation)
            self.assertIs(node.observation_failed, False)
            self.assertIsNone(node.service_started("SV-01"))

    def test_full_causal_chain_and_effect(self):
        # rpclpy's unobserved read of a key nobody wrote raises, so seed the
        # "previous command" Execute looks up (an observed read returns None).
        self.monitor.write_knowledge(m.ActionCommand())
        anomaly = self.begin()
        self.call(self.plan, "planner", anomaly)
        proposal = self.event("plan_generated")
        self.call(self.legit, "legitimizer", proposal)
        accepted = self.event("plan_validated")
        self.call(self.execute, "executer", accepted)
        executed = self.event("plan_executed")
        for payload in (anomaly, proposal, accepted, executed):
            self.assertEqual(payload["run_id"], corr.RUN_ID)
            self.assertEqual(payload["cycle_id"], "cycle-1")
            self.assertEqual(payload["episode_id"], anomaly["episode_id"])
        self.assertTrue(anomaly["episode_id"])
        self.assertTrue(proposal["attempt_id"])
        self.assertEqual(proposal["attempt_id"], executed["attempt_id"])
        command = self.knowledge(m.ActionCommand)
        self.assertTrue(command.effect_acknowledged)
        self.assertEqual(command.effect_model_id, 2)
        self.assertEqual(command.attempt_id, proposal["attempt_id"])
        self.assertEqual(self.knowledge(m.ActiveModel).model_id, 2)
        self.assertIs(self.knowledge(m.InPlanning).in_planning, False)
        self.assertEqual(self.knowledge(m.EntropyHistory).values, [])
        # A duplicate delivery of the acknowledged attempt is not applied again.
        self.call(self.execute, "executer", accepted)
        self.assertEqual(ss.CORE.swaps, [2])
        self.assertEqual([k for k, _ in self.events].count("plan_executed"), 1)

    def test_distinct_candidate_after_model_two(self):
        active = m.ActiveModel()
        active.model_id = 2
        self.monitor.write_knowledge(active)
        ss.CORE.entropies[2] = 0.9
        self.begin()
        self.call(self.plan, "planner", self.event("anomaly_detected"))
        self.assertEqual(self.knowledge(m.CandidateModel).model_id, 1)

    def test_fresh_episode_resets_terminal_counter(self):
        ss.CORE.entropies[2] = 0.95
        self.legit.max_replans = 1
        first = self.begin()
        self.call(self.plan, "planner", first)
        first_attempt = self.event("plan_generated")["attempt_id"]
        self.call(self.legit, "legitimizer", self.event("plan_generated"))
        self.call(self.plan, "planner", self.event("plan_rejected"))
        self.assertNotEqual(first_attempt, self.event("plan_generated")["attempt_id"])
        self.call(self.legit, "legitimizer", self.event("plan_generated"))
        self.assertEqual(self.knowledge(m.ReplanningCounter).count, 2)
        self.assertEqual(self.event("adaptation_aborted")["reason"], "replan_budget_exhausted")
        self.assertIs(self.knowledge(m.InPlanning).in_planning, False)
        second = self.begin("cycle-2")
        self.assertNotEqual(first["episode_id"], second["episode_id"])
        self.assertEqual(self.knowledge(m.ReplanningCounter).count, 0)
        self.assertEqual(self.knowledge(m.ReplanningCounter).episode_id, second["episode_id"])

    def test_relaxed_or_gate_preserved(self):
        self.begin()
        self.call(self.plan, "planner", self.event("anomaly_detected"))
        # Improving but still degraded remains allowed by PRODUCTION policy.
        ss.CORE.entropies[2] = 0.8
        self.call(self.legit, "legitimizer", self.event("plan_generated"))
        self.assertTrue(self.knowledge(m.LegitResult).is_legit)
        current = self.knowledge(m.RunningAvgEntropy)
        current.value = 0.05
        self.monitor.write_knowledge(current)
        ss.CORE.entropies[2] = 0.1
        self.call(self.legit, "legitimizer", self.event("plan_generated"))
        self.assertTrue(self.knowledge(m.LegitResult).is_legit)

    def test_no_distinct_candidate_aborts_without_self_swap(self):
        ss.CORE.adaptive_model_ids = lambda: (1,)
        self.begin()
        self.call(self.plan, "planner", self.event("anomaly_detected"))
        self.assertEqual(self.event("adaptation_aborted")["reason"], "no_distinct_candidate")
        self.assertFalse(self.knowledge(m.InPlanning).in_planning)
        self.assertFalse(any(k == "plan_generated" for k, _ in self.events))

    def test_detection_precedes_commit_and_carries_model_and_task(self):
        self.begin()
        events = [k for k, _ in self.events]
        self.assertLess(events.index("detection_completed"), events.index("cycle_completed"))
        det = self.knowledge(m.Detections)
        self.assertEqual((det.cycle_id, det.model_id, det.detection_type),
                         ("cycle-1", 1, "pc_screen"))
        history = self.knowledge(m.EntropyHistory)
        self.assertEqual(history.cycle_ids, ["cycle-1"])
        self.assertEqual(history.cycle_id, self.knowledge(m.RunningAvgEntropy).cycle_id)

    def test_missing_entropy_is_not_zero(self):
        ss.CORE.entropies[1] = None
        self.call(self.monitor, "monitor",
                  dict(corr.identity(cycle_id="empty"), detection_type="pc_screen"))
        self.call(self.analysis, "analysis", self.event("observation_recorded"))
        self.assertIsNone(self.knowledge(m.Detections).screw_entropy)
        self.assertEqual(self.knowledge(m.EntropyHistory).values, [])
        self.assertIsNone(self.knowledge(m.RunningAvgEntropy).value)
        topics = [k for k, _ in self.events]
        self.assertEqual(topics[-2:], ["detection_completed", "cycle_completed"])
        self.assertEqual(self.event("cycle_completed")["cycle_id"], "empty")
        self.assertNotIn("anomaly_detected", topics)

    def test_run_and_request_identity(self):
        old_run = corr.RUN_ID
        config = {"Adaptation_Config": {}}
        for role in ("Monitor", "Analysis", "Plan", "Legitimate", "Execute"):
            config[f"{role}_Config"] = copy.deepcopy(self.section)
        built = build_nodes(config)
        self.addCleanup(lambda: [node.shutdown() for node in built])
        self.assertNotEqual(old_run, corr.RUN_ID)
        sensor = self.node(lambda section: SensorPublisher(section, verbose=False))
        one = sensor.emit("pc_screen", {})
        two = sensor.emit("pc_screen", {})
        self.assertNotEqual(one, two)
        sensed = [p for k, p in self.events if k == "sensor_data_received"]
        self.assertEqual([p["cycle_id"] for p in sensed], [one, two])
        self.assertEqual({p["run_id"] for p in sensed}, {corr.RUN_ID})

    def test_adapter_manifest_excludes_fixed_models(self):
        core = object.__new__(ScrewDetectionCore)
        core.detector = types.SimpleNamespace(_models={1: object(), 3: object()})
        self.assertEqual(core.adaptive_model_ids(), (1,))

    def test_stale_trigger_identity_is_not_laundered(self):
        self.begin()
        self.call(self.plan, "planner", self.event("anomaly_detected"))
        stale = dict(self.event("plan_generated"), attempt_id="stale-attempt")
        self.call(self.legit, "legitimizer", stale)
        result = self.knowledge(m.LegitResult)
        self.assertEqual(result.attempt_id, "stale-attempt")
        self.assertNotEqual(result.attempt_id, self.knowledge(m.CandidateModel).attempt_id)
        self.assertEqual(self.event("plan_validated")["attempt_id"], "stale-attempt")

    def test_validation_manifest_and_missing_inference(self):
        self.begin()
        self.call(self.plan, "planner", self.event("anomaly_detected"))
        self.call(self.legit, "legitimizer", self.event("plan_generated"))
        result = self.knowledge(m.LegitResult)
        self.assertTrue(result.evidence_complete)
        self.assertTrue(result.evidence_matches_window)
        self.assertEqual(result.evidence_count, 1)
        ss.CORE.entropies[2] = None
        self.call(self.legit, "legitimizer", self.event("plan_generated"))
        result = self.knowledge(m.LegitResult)
        self.assertFalse(result.evidence_complete)
        self.assertFalse(result.is_legit)

    def test_simulation_rejects_profile_drift(self):
        expected = {"entropy_window_size": 10, "entropy_threshold": 0.35,
                    "candidate_model_id": 2, "max_replans": 3}
        self.assertEqual(validate_simulation_profile(
            {"Adaptation_Config": expected}, ss.CORE), expected)
        with self.assertRaises(ValueError):
            validate_simulation_profile({}, ss.CORE)


class CorrelationIdentityTests(unittest.TestCase):
    """The correlation helpers on their own (application data, not provenance)."""

    def test_identity_defaults_and_sources(self):
        run = corr.fresh_run()
        self.assertEqual(corr.identity(), {"run_id": run, "cycle_id": "", "episode_id": "",
                                           "attempt_id": ""})
        text = json.dumps({"cycle_id": "c", "episode_id": "e", "uid": "x"})
        self.assertEqual(corr.identity(text, attempt_id="a"),
                         {"run_id": run, "cycle_id": "c", "episode_id": "e", "attempt_id": "a"})
        frame = m.FrameRef()
        frame.run_id, frame.cycle_id = "old-run", "c2"
        self.assertEqual(corr.identity(frame)["run_id"], "old-run")
        self.assertNotEqual(corr.fresh_run(), run)

    def test_stamp_sets_only_the_identity_fields(self):
        source = {"cycle_id": "c", "episode_id": "e", "attempt_id": "a", "uid": "u"}
        obj = corr.stamp(m.CandidateModel(), source, attempt_id="new")
        self.assertEqual((obj.cycle_id, obj.episode_id, obj.attempt_id), ("c", "e", "new"))
        self.assertFalse(hasattr(obj, "uid"))
        self.assertIsNone(obj.model_id)

    def test_caused_by_keeps_the_trigger_identity(self):
        fallback = m.LegitResult()
        fallback.cycle_id, fallback.attempt_id = "latest", "latest-attempt"
        stale = {"cycle_id": "old", "attempt_id": "stale"}
        self.assertEqual(corr.caused_by(json.dumps(stale), fallback), stale)
        self.assertEqual(corr.caused_by(stale, fallback), stale)
        self.assertIs(corr.caused_by({"uid": "x"}, fallback), fallback)
        self.assertIs(corr.caused_by(None, fallback), fallback)


if __name__ == "__main__":
    unittest.main()
