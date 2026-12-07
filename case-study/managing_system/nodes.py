"""MANAGING SYSTEM - the five MAPLE-K rpclpy nodes.

Monitor / Analysis / Plan / Legitimate / Execute adapt the managed system
(`managed_system/`). Nodes never talk to hardware. They only:
  * read/write knowledge objects (messages.py),
  * publish/subscribe events,
  * call the probe/effector methods on `managed_system.core.CORE`.

Adaptation POLICY (entropy threshold, window size, candidate model, replan
budget) lives in `managing_system/config.yaml` under `Adaptation_Config`;
`build_nodes()` applies it on top of the DEFAULT_ADAPTATION class attributes.

Each callback returns what it decided (an `rpio_observation.outcomes` object
naming the Knowledge objects the decision rests on), names, for every event it
publishes, the Knowledge objects the event is about, and marks the provider
boundaries of services SV-01..SV-10 (budgets MF-03-01..10; SV-10 is the
terminal provider: Execute on success, Plan or Legitimate on abort). Nothing
here depends on observation: when a node's configuration carries
`Observation_Config`, rpclpy journals its callbacks, Knowledge access, service
boundaries and publications (classic reference journal, `observation_schema.json`
describes the values); otherwise those calls do nothing and the outcomes are
ignored.

`Node`, `timeit_callback` and `run_dashboard` are re-exported so downstream
files (`simulation.py`, `real_main.py`) import them from here. rpclpy requires
a reachable redis server (127.0.0.1:6379 - see config.yaml; never use
"localhost", which stalls ~21s per connection on Windows).
"""

import contextlib
import logging
import os
import threading
import time

# The dashboard reads REDIS_HOST at import time, defaulting to "localhost" -
# which Windows resolves to ::1 first and stalls ~21s per connection when
# redis only listens on IPv4. Pin it before the import (config.yaml uses
# 127.0.0.1 for the same reason).
os.environ.setdefault("REDIS_HOST", "127.0.0.1")

from rpclpy.node import Node
from rpclpy.utils import timeit_callback
from rpclpy.DashboardApp import run_dashboard


def start_dashboard(**kwargs):
    """Run the rpclpy dashboard without blocking.

    `run_dashboard` calls Dash's `app.run()`, which serves Flask on the
    calling thread forever - entry points must not call it before their main
    loop. This wrapper puts it on a daemon thread instead.

    It also keeps the terminal reserved for MAPLE-K logs: werkzeug would log
    every 1-2s browser poll, and the dashboard's own logger would propagate
    to the root handler (it still ships to redis for the Logs panel).
    """
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    logging.getLogger("dashboard").propagate = False
    logging.getLogger("dash.dash").setLevel(logging.ERROR)
    # Flask print()s its "* Serving Flask app ..." banner outside the logging
    # system; blanking the banner hook is the only way to keep it off the
    # terminal. (Do NOT fake WERKZEUG_RUN_MAIN instead - werkzeug then expects
    # an inherited reloader socket and crashes.)
    import flask.cli
    flask.cli.show_server_banner = lambda *args, **kwargs: None
    t = threading.Thread(target=run_dashboard, kwargs=kwargs,
                         name="Dashboard", daemon=True)
    t.start()
    return t

from managed_system import core as ss
from managing_system.messages import (
    FrameRef, Detections, EntropyHistory, RunningAvgEntropy, ActiveModel,
    CandidateModel, InPlanning, ReplanningCounter, LegitResult, ActionCommand,
)
from managing_system import correlation as corr
from rpclpy.rpio_observation.outcomes import (
    Aborted, Accepted, Anomaly, Applied, BudgetExhausted, Generated, Monitored, NoPlan,
    Nominal, NotApplied, Rejected)
from managing_system.runtime import MapleNode, safe_callback


# Adaptation policy defaults; overridden per deployment by the
# `Adaptation_Config` section of managing_system/config.yaml (see build_nodes).
DEFAULT_ADAPTATION = {
    "entropy_window_size": 10,
    "entropy_threshold": 0.5,
    "candidate_model_id": 2,
    "max_replans": 3,
}


# ===========================================================================
# MONITOR
# ===========================================================================
class Monitor(MapleNode):
    """MONITOR: capture a frame from the injected camera and announce new data."""

    def __init__(self, config=None, verbose=True, **options):
        super().__init__(config=config, verbose=verbose, **options)
        self._name = "Monitor"
        self.logger.info("Monitor instantiated")
        # Seed shared knowledge with default instances.
        self.write_knowledge(corr.stamp(ActiveModel()))
        self.write_knowledge(corr.stamp(EntropyHistory()))
        self.write_knowledge(corr.stamp(RunningAvgEntropy()))
        self.write_knowledge(corr.stamp(InPlanning()))
        self.write_knowledge(corr.stamp(ReplanningCounter()))

    @timeit_callback
    @safe_callback
    def monitor(self, msg):
        import json
        self.service_started("SV-01")
        data = json.loads(msg) if isinstance(msg, str) else (msg or {})
        context = corr.identity(data, cycle_id=data.get("cycle_id") or corr.uuid.uuid4().hex)
        detection_type = data.get("detection_type", "pc_screen")
        tcp_pose = data.get("tcp_pose") or ss.CORE.rtde.get_tcp_pose()

        ref = ss.CORE.capture(detection_type)
        frame_ref = corr.stamp(FrameRef(), context)
        frame_ref.frame_path = ref["frame_path"]
        frame_ref.timestamp = ref["timestamp"]
        frame_ref.detection_type = detection_type
        frame_ref.tcp_pose = tcp_pose
        frame_ref.brightness = ref["brightness"]
        self.write_knowledge(frame_ref)

        self.logger.info("MONITOR: captured %s (brightness=%.1f)",
                         os.path.basename(ref["frame_path"]), ref["brightness"])
        corr.emit(self, "observation_recorded", frame_ref, evidence={"frame": frame_ref})
        self.service_completed("SV-01")
        return Monitored(frame_ref)

    def register_callbacks(self):
        self.register_event_callback(
            event_key="sensor_data_received",
            callback=self.monitor)


# ===========================================================================
# ANALYZE
# ===========================================================================
class Analysis(MapleNode):
    """ANALYZE: run UQ, update the entropy window, flag anomalies."""

    entropy_window_size = DEFAULT_ADAPTATION["entropy_window_size"]
    entropy_threshold = DEFAULT_ADAPTATION["entropy_threshold"]

    def __init__(self, config=None, verbose=True, **options):
        super().__init__(config=config, verbose=verbose, **options)
        self._name = "Analysis"
        self.logger.info("Analysis instantiated")

    @timeit_callback
    @safe_callback
    def analysis(self, msg):
        self.service_started("SV-03")
        self.service_started("SV-02")
        frame_ref = self.read_knowledge(FrameRef)
        active = self.read_knowledge(ActiveModel)

        # The task (detection_type) picks the base model; MAPLE-K only owns the
        # model choice for the adaptive (closeup) task.
        detection_type = getattr(frame_ref, "detection_type", None)
        model_id = ss.CORE.resolve_model_id(detection_type, active.model_id)
        detections, screw_entropy = ss.CORE.detect(frame_ref.frame_path, model_id)

        # Store a JSON-friendly detection summary.
        det_msg = corr.stamp(Detections(), corr.caused_by(msg, frame_ref))
        det_msg.model_id = model_id
        det_msg.frame_path = frame_ref.frame_path
        det_msg.detection_type = detection_type
        # Record the execution branch, not a guess from the selected model ID.
        det_msg.adaptive_cycle = bool(ss.CORE.is_adaptive(detection_type))
        det_msg.items = [
            {"label": d.label,
             "box": [float(x) for x in d.box] if d.box is not None else None,
             "score": float(d.score) if d.score is not None else None,
             "entropy": float(d.entropy) if d.entropy is not None else None}
            for d in detections
        ]
        det_msg.screw_entropy = float(screw_entropy) if screw_entropy is not None else None
        self.write_knowledge(det_msg)
        self.service_completed("SV-02")

        # Detections are in the knowledge store - anyone blocked on this cycle
        # (e.g. the XMLRPC bridge serving the UR pendant) can proceed now.
        # The entropy/adaptation logic below is MAPLE-K-internal and must not
        # gate the pendant's synchronous call.
        corr.emit(self, "detection_completed", det_msg,
                  evidence={"frame": frame_ref, "result": det_msg, "active": active})
        self.service_completed("SV-03")

        # Non-adaptive tasks (topview / screen / fixture) detect and stop here -
        # no entropy window, no anomaly, no model swap.
        if not det_msg.adaptive_cycle:
            self.logger.info("ANALYZE: detection_type=%s is non-adaptive (model %s); "
                             "skipping entropy/anomaly logic", detection_type, model_id)
            corr.emit(self, "cycle_completed", det_msg, evidence={"result": det_msg})
            return Nominal()

        if screw_entropy is None:
            self.logger.info("ANALYZE: no single screw/noscrew detection; skipping entropy update")
            corr.emit(self, "cycle_completed", det_msg, evidence={"result": det_msg})
            return Nominal()

        hist = self.read_knowledge(EntropyHistory)
        corr.stamp(hist, frame_ref)
        hist.model_id = model_id
        hist.values.append(screw_entropy)
        hist.cycle_ids = getattr(hist, "cycle_ids", []) + [frame_ref.cycle_id]
        hist.frame_paths = getattr(hist, "frame_paths", []) + [frame_ref.frame_path]
        if len(hist.values) > self.entropy_window_size:
            hist.values.pop(0)
            hist.cycle_ids.pop(0)
            hist.frame_paths.pop(0)
        self.write_knowledge(hist)

        avg = sum(hist.values) / len(hist.values)
        run_avg = corr.stamp(RunningAvgEntropy(), frame_ref)
        run_avg.value = avg
        self.write_knowledge(run_avg)

        ss.CORE.append_rolling_image(frame_ref.frame_path, self.entropy_window_size)
        self.logger.info("ANALYZE: screw_entropy=%.3f  running_avg=%.3f (window=%d)",
                         screw_entropy, avg, len(hist.values))

        in_planning = self.read_knowledge(InPlanning)
        anomaly = (avg > self.entropy_threshold and not in_planning.in_planning
                   and len(hist.values) >= self.entropy_window_size)
        if anomaly:
            self.service_started("SV-04")
            corr.stamp(in_planning, frame_ref, episode_id=corr.uuid.uuid4().hex)
            # A terminal rejection may retain R+1. Only a NEW episode resets it.
            counter = corr.stamp(ReplanningCounter(), in_planning)
            self.write_knowledge(counter)
            in_planning.in_planning = True
            self.write_knowledge(in_planning)
            self.logger.warning("ANALYZE: anomaly! avg %.3f > threshold %.3f -> trigger Plan",
                                avg, self.entropy_threshold)
            corr.emit(self, "anomaly_detected", in_planning,
                      evidence={"history": hist, "average": run_avg, "counter": counter})
            self.service_completed("SV-04")
        corr.emit(self, "cycle_completed", det_msg, evidence={"result": det_msg})
        return Anomaly(run_avg) if anomaly else Nominal()

    def register_callbacks(self):
        self.register_event_callback(
            event_key="observation_recorded",
            callback=self.analysis)


# ===========================================================================
# PLAN
# ===========================================================================
class Plan(MapleNode):
    """PLAN: propose a different model / light configuration."""

    entropy_threshold = DEFAULT_ADAPTATION["entropy_threshold"]
    candidate_model_id = DEFAULT_ADAPTATION["candidate_model_id"]

    def __init__(self, config=None, verbose=True, **options):
        super().__init__(config=config, verbose=verbose, **options)
        self._name = "Plan"
        self.logger.info("Plan instantiated")

    @timeit_callback
    @safe_callback
    def planner(self, msg):
        self.service_started("SV-05")
        active = self.read_knowledge(ActiveModel)
        replans = self.read_knowledge(ReplanningCounter)

        planning = self.read_knowledge(InPlanning)
        allowed = ss.CORE.adaptive_model_ids()
        alternatives = [mid for mid in allowed if mid != active.model_id]
        if not alternatives:
            self.service_completed("SV-05", outcome="NotDelivered")
            self.service_started("SV-10")
            planning.in_planning = False
            self.write_knowledge(planning)
            corr.emit(self, "adaptation_aborted", planning, evidence={"counter": replans},
                      reason="no_distinct_candidate")
            self.service_completed("SV-10")
            return NoPlan()
        candidate = corr.stamp(CandidateModel(), corr.caused_by(msg, planning),
                               attempt_id=corr.uuid.uuid4().hex)
        candidate.model_id = (self.candidate_model_id
                              if self.candidate_model_id in alternatives
                              else alternatives[0])
        candidate.reason = (f"running_avg entropy exceeded {self.entropy_threshold}; "
                            f"swap from model {active.model_id} "
                            f"(replan #{replans.count})")
        self.write_knowledge(candidate)

        self.logger.info("PLAN: proposing candidate model %s (%s)",
                         candidate.model_id, candidate.reason)
        corr.emit(self, "plan_generated", candidate,
                  evidence={"plan": candidate, "active": active})
        self.service_completed("SV-05")
        return Generated(candidate)

    def register_callbacks(self):
        for event in ("anomaly_detected", "plan_rejected"):
            self.register_event_callback(
                event_key=event, callback=self.planner)


# ===========================================================================
# LEGITIMATE (the trustworthiness gate)
# ===========================================================================
class Legitimate(MapleNode):
    """LEGITIMATE: re-test the candidate on the last N frames before committing."""

    max_replans = DEFAULT_ADAPTATION["max_replans"]
    entropy_threshold = DEFAULT_ADAPTATION["entropy_threshold"]

    def __init__(self, config=None, verbose=True, **options):
        super().__init__(config=config, verbose=verbose, **options)
        self._name = "Legitimate"
        self.logger.info("Legitimate instantiated")

    @timeit_callback
    @safe_callback
    def legitimizer(self, msg):
        candidate = self.read_knowledge(CandidateModel)
        run_avg = self.read_knowledge(RunningAvgEntropy)
        replans = self.read_knowledge(ReplanningCounter)
        corr.stamp(replans, candidate)

        # Re-run the candidate over the rolling images from disk.
        self.service_started("SV-06")
        entropies = []
        complete = True
        evidence_paths = ss.CORE.list_rolling_images()
        for img_path in evidence_paths:
            _, e = ss.CORE.detect(img_path, candidate.model_id)
            complete = complete and e is not None
            entropies.append(e if e is not None else 1.0)
        candidate_avg = sum(entropies) / len(entropies) if entropies else None
        self.service_completed("SV-06")

        result = corr.stamp(LegitResult(), corr.caused_by(msg, candidate))
        result.evidence_paths = list(evidence_paths)
        result.evidence_count = len(entropies)
        result.evidence_complete = bool(entropies) and complete
        result.evidence_unique = len(set(evidence_paths)) == len(evidence_paths)
        history = self.read_knowledge(EntropyHistory)
        result.evidence_matches_window = (
            [os.path.basename(p) for p in evidence_paths]
            == [os.path.basename(p) for p in getattr(history, "frame_paths", [])])
        result.candidate_model_id = candidate.model_id
        result.candidate_avg_entropy = candidate_avg
        result.current_avg_entropy = run_avg.value

        # Relaxed gate: the candidate does not have to strictly beat the
        # incumbent. It is legit if it improves on the current average OR its
        # own average is below the anomaly threshold - i.e. deploying it would
        # clear the anomaly that started this planning cycle.
        beats_current = (candidate_avg is not None and run_avg.value is not None
                         and candidate_avg < run_avg.value)
        clears_threshold = (candidate_avg is not None
                            and candidate_avg < self.entropy_threshold)
        accept = beats_current or clears_threshold

        cur = f"{run_avg.value:.3f}" if run_avg.value is not None else "n/a"
        verdict = {"plan": candidate, "result": result, "counter": replans}
        if accept:
            self.service_started("SV-07")
            result.is_legit = True
            self.write_knowledge(result)
            replans.count = 0
            self.write_knowledge(replans)
            reason = ("beats current avg" if beats_current
                      else "below anomaly threshold")
            self.logger.info("LEGITIMATE: candidate avg %.3f (current %s, "
                             "threshold %.3f) -> ACCEPT (%s)",
                             candidate_avg, cur, self.entropy_threshold, reason)
            corr.emit(self, "plan_validated", result, evidence=verdict)
            self.service_completed("SV-07")
            return Accepted(candidate, result)
        else:
            result.is_legit = False
            self.write_knowledge(result)
            replans.count += 1
            self.write_knowledge(replans)
            ca = f"{candidate_avg:.3f}" if candidate_avg is not None else "n/a"
            if replans.count <= self.max_replans:
                self.service_started("SV-08")
                self.logger.warning("LEGITIMATE: reject (cand %s >= cur %s and >= "
                                    "threshold %.3f) -> re-plan #%d",
                                    ca, cur, self.entropy_threshold, replans.count)
                corr.emit(self, "plan_rejected", result, evidence=verdict)
                self.service_completed("SV-08")
                return Rejected(candidate, result)
            self.service_started("SV-10")
            in_planning = self.read_knowledge(InPlanning)
            in_planning.in_planning = False
            self.write_knowledge(in_planning)
            self.logger.error("LEGITIMATE: reject and max replans (%d) reached -> abort",
                              self.max_replans)
            corr.emit(self, "adaptation_aborted", result, evidence=verdict,
                      reason="replan_budget_exhausted")
            self.service_completed("SV-10")
            return Aborted(BudgetExhausted())

    def register_callbacks(self):
        self.register_event_callback(
            event_key="plan_generated",
            callback=self.legitimizer)


# ===========================================================================
# EXECUTE (+ Knowledge write-back)
# ===========================================================================
class Execute(MapleNode):
    """EXECUTE: commit the validated model swap and log the cycle."""

    def __init__(self, config=None, verbose=True, **options):
        super().__init__(config=config, verbose=verbose, **options)
        self._name = "Execute"
        self.logger.info("Execute instantiated")

    @timeit_callback
    @safe_callback
    def executer(self, msg):
        result = self.read_knowledge(LegitResult)
        if not result or not result.is_legit:
            return Aborted("invalid authorization")
        candidate = self.read_knowledge(CandidateModel)
        if candidate is None:
            return Aborted("missing candidate")
        previous = self.read_knowledge(ActionCommand)
        if (previous and result.attempt_id
                and previous.attempt_id == result.attempt_id
                and previous.effect_acknowledged):
            return NotApplied(candidate, "duplicate acknowledged attempt")

        # Apply the swap through the managed system's effector.
        self.service_started("SV-09")
        ss.CORE.swap_model(result.candidate_model_id)
        active = corr.stamp(ActiveModel(), result)
        active.model_id = result.candidate_model_id
        self.write_knowledge(active)

        cmd = corr.stamp(ActionCommand(), corr.caused_by(msg, result))
        cmd.command = "swap_model"
        cmd.model_id = result.candidate_model_id
        cmd.timestamp = time.strftime("%Y%m%d_%H%M%S")
        cmd.effect_model_id = ss.CORE.detector.model_id
        cmd.effect_acknowledged = cmd.effect_model_id == cmd.model_id
        self.write_knowledge(cmd)
        self.service_completed("SV-09")

        # Commit deployed state and close the episode (terminal provider).
        self.service_started("SV-10")
        # Reset the entropy window so the new model gets a clean judgment.
        self.write_knowledge(corr.stamp(EntropyHistory(), result))
        self.write_knowledge(corr.stamp(RunningAvgEntropy(), result))

        in_planning = corr.stamp(InPlanning(), result)
        in_planning.in_planning = False
        self.write_knowledge(in_planning)

        # KNOWLEDGE write-back.
        frame_ref = self.read_knowledge(FrameRef)
        dets = self.read_knowledge(Detections)
        ss.CORE.log_knowledge(cmd.timestamp,
                              {"brightness": getattr(frame_ref, "brightness", 0)},
                              dets.items if dets else [])

        self.logger.info("EXECUTE: swapped to model %s and reset entropy window",
                         result.candidate_model_id)
        corr.emit(self, "plan_executed", cmd,
                  evidence={"plan": candidate, "command": cmd, "active": active})
        self.service_completed("SV-10")
        return Applied(candidate, cmd)

    def register_callbacks(self):
        self.register_event_callback(
            event_key="plan_validated",
            callback=self.executer)


# ===========================================================================
# Wiring helper - used by both simulation.py and real_main.py.
# ===========================================================================
def build_nodes(config, **node_options):
    """Instantiate, register and start all five MAPLE-K nodes.

    `config` is the managing-system config (managing_system/config.yaml):
    per-node sections plus the `Adaptation_Config` policy block, which is
    applied over DEFAULT_ADAPTATION onto the nodes that use each value.
    A node is observed when its own section carries `Observation_Config`
    (see managing_system/observation_trial.py, which also creates the run
    before this constructs the Monitor). `node_options` go to every node
    constructor, e.g. the shared `observation_backend` of a local trial.
    Every node is constructed and registered before any starts, so no event
    can reach a loop that is still being assembled.
    """
    config = config if isinstance(config, dict) else {}
    adaptation = {**DEFAULT_ADAPTATION, **(config.get("Adaptation_Config") or {})}
    unknown = set(adaptation) - set(DEFAULT_ADAPTATION)
    if unknown:
        raise ValueError(f"Unknown Adaptation_Config keys: {sorted(unknown)}; "
                         f"valid: {sorted(DEFAULT_ADAPTATION)}")

    corr.fresh_run()
    nodes = []
    try:
        for cls, key in [(Monitor, "Monitor_Config"), (Analysis, "Analysis_Config"),
                         (Plan, "Plan_Config"), (Legitimate, "Legitimate_Config"),
                         (Execute, "Execute_Config")]:
            node = cls(config.get(key), **node_options)
            nodes.append(node)
            for param in DEFAULT_ADAPTATION:
                if hasattr(type(node), param):
                    setattr(node, param, adaptation[param])
            node.register_callbacks()
        for node in nodes:
            node.start()
    except BaseException:
        # A partial build must not leave constructed nodes listening or
        # holding their clients.
        for node in reversed(nodes):
            with contextlib.suppress(Exception):
                node.shutdown()
        raise
    return nodes
