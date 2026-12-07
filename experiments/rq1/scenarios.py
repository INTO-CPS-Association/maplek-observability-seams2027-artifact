"""Controlled application captures for the full-catalogue fault evaluation.

Runs the *current* MAPLE-K callbacks (``managing_system.nodes``) over the local
transport inside one ``ObservedTrial``, with a scripted managed-system core and
a deterministic scheduled journal clock (label ``fullcat.scheduled``).

No application, managing-system, managed-system, ``simulation.py`` or RPIO file
is edited. Faults are injected only by wrapping at runtime inside this module,
and every injection is recorded in ``calls.json``:

* core seams (``Core``): detect raising / twice / validation values / None
  entropies, swap no-op / twice, narrowed adaptive model set, process death at
  the first Legitimate evidence listing (SV-06);
* publication suppression: ``Node._publish_observed`` is wrapped, so a dropped
  publication is never journalled and no consumer runs (the equivalent of the
  historical ``corr.emit`` patch, one layer below it);
* delivery seams: ``CommunicationManager.publish`` is wrapped, so a held event
  *is* journalled by the producer but delivered later (interleaved retry) or
  never (``forever``);
* runtime node attribute overrides after ``build_nodes`` (decision-only faults
  over truthful evidence);
* declared clock stalls;
* ``LocalBus.publish`` failure isolation (a raising consumer unwinds only its own
  callback, as on a networked bus, instead of the publisher's stack).

CLI::

    python scenarios.py --list
    python scenarios.py --scenario ID --out DIR
    python scenarios.py --meta          # id -> metadata (JSON)

Oracles are independent predicate functions over the journal and the call log;
they never consult checker output.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import logging
import os
import pathlib
import statistics
import sys
import threading
import types
from dataclasses import asdict
from typing import Any, Callable, Dict, List, Optional, Sequence

HERE = pathlib.Path(__file__).resolve().parent
ARTIFACT_ROOT = HERE.parents[1]
REPO = pathlib.Path(os.environ.get("FULLCAT_WORKTREE") or (ARTIFACT_ROOT / "case-study"))
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

CLOCK_LABEL = "fullcat.scheduled"
ORACLE_SCHEMA = "fullcat-scenario-oracle/1"
FIRST_REQUEST = 1002.0
SETUP_START = 1000.0
RECORD_TICK = 2.0 ** -8

W = 10            # entropy window
THETA = 0.35      # anomaly threshold
RETRIES = 3       # R
EPS = 0.05
H_UNFINISHED = 22.1


# ======================================================================
# Scheduled journal clock
# ======================================================================
class ScheduledClock:
    """Request k starts at ``first + k*period``; every clock read (one per journal
    admission) advances 2**-8 s; declared stalls add time. Never decreases.

    A knowledge write and its Write phase record are one admission (one read), so
    they share a timestamp, exactly as with the real clock.
    """

    label = CLOCK_LABEL

    def __init__(self, period: float = 2.0, first: float = FIRST_REQUEST,
                 setup: float = SETUP_START, tick: float = RECORD_TICK):
        self.period, self.first, self.tick = float(period), float(first), tick
        self.t = float(setup)
        self.reads = 0
        self.requests: List[Dict[str, float]] = []
        self.stalls: List[Dict[str, Any]] = []
        self._lock = threading.RLock()

    def __call__(self) -> float:
        with self._lock:
            now = self.t
            self.t += self.tick
            self.reads += 1
            return now

    def peek(self) -> float:
        return self.t

    def begin_request(self, k: int, immediate: bool = False) -> float:
        """Start request k at its scheduled time (never earlier than now). ``immediate``: the
        request follows the previous activity at once (a packed intervening cycle)."""
        with self._lock:
            start = self.first + k * self.period
            if not immediate:
                self.t = max(self.t, start)
            self.requests.append({"k": k, "scheduled": start, "started": self.t, "immediate": immediate})
            return self.t

    def stall(self, seconds: float, why: str = "") -> None:
        with self._lock:
            self.t += float(seconds)
            self.stalls.append({"seconds": float(seconds), "why": why, "t_after": self.t})


# ======================================================================
# Core with call log and fault seams
# ======================================================================
class ProviderUnavailable(RuntimeError):
    """Scripted managed-system provider failure (detect)."""


class ProcessDeath(Exception):
    """The node process dies (no End is admitted, the node stops consuming)."""


class Core:
    """Probe/effector API of the managed system with a call log.

    ``entropy`` is ``{model: value|None}`` or ``f(model, cycle) -> value|None``
    (``cycle`` = number of captures so far). Each Legitimate validation consumes the
    next entry of ``validations`` (the last repeats) for every rolling frame.
    """

    def __init__(self, harness: "Harness"):
        self.h = harness
        self.entropy: Any = {1: 0.125, 2: 0.125}
        self.validations: Sequence[Optional[float]] = (0.1,)
        self.validation_index = 0
        self.adaptive: Sequence[int] = (1, 2)
        self.detector = types.SimpleNamespace(model_id=1)
        self.rtde = types.SimpleNamespace(get_tcp_pose=lambda: {"x": 0.0})
        self.cycles = 0
        self.rolling: List[str] = []
        self.swaps: List[int] = []              # effective swaps (changed the detector)
        self.calls: List[Dict[str, Any]] = []
        self.analysis_calls = 0
        self.validation_calls = 0
        self.current_validation: Optional[float] = None
        # seams
        self.detect_raises: set = set()          # 1-based analysis-detect ordinals that raise
        self.detect_twice = False                # analysis detect: real detect called twice
        self.swap_mode = "real"                  # real | noop | twice
        self.die_at_listing: Optional[int] = None  # nth list_rolling_images dies (process death)
        self.listings = 0
        self.capture_repeat: set = set()         # 1-based capture ordinals executed twice
        self.captures = 0
        self.append_repeat: set = set()          # 1-based Analysis append ordinals executed twice
        self.appends = 0
        self.swap_substitute: Optional[int] = None   # swap_mode 'substitute': applied model
        self.declared_truth: Dict[int, float] = {}   # cycle -> truth where the provider is made wrong

    # -- logging ------------------------------------------------------
    def _log(self, call, args, result=None, **extra):
        role, act, trigger = self.h.context()
        entry = {"seq": len(self.calls), "call": call, "role": role, "activation_id": act,
                 "trigger": trigger, "cycle": self.cycles, "t": self.h.clock.peek(),
                 "args": args, "result": result}
        entry.update(extra)
        self.calls.append(entry)
        return entry

    # -- probes ----------------------------------------------------------
    def capture(self, task):
        self.captures += 1
        times = 2 if self.captures in self.capture_repeat else 1
        for i in range(times):
            self.cycles += 1
            result = {"frame_path": f"frames/cycle-{self.cycles:04}.jpg",
                      "timestamp": f"cycle-{self.cycles:04}", "brightness": 120.0}
            self._log("capture", {"task": task}, result, repeat=bool(i), ordinal=self.captures)
        if times > 1:
            self.h.inject("capture-repeat", ordinal=self.captures)
        return result

    def resolve_model_id(self, task, model):
        self._log("resolve_model_id", {"task": task, "model": model}, model)
        return model

    def is_adaptive(self, task):
        self._log("is_adaptive", {"task": task}, True)
        return True

    def adaptive_model_ids(self):
        result = list(self.adaptive)
        self._log("adaptive_model_ids", {}, result)
        return tuple(result)

    def _value(self, model):
        if callable(self.entropy):
            return self.entropy(model, self.cycles)
        return self.entropy[model]

    def _detect_once(self, path, model, kind, **extra):
        if kind == "validation":
            value = self.current_validation
        else:
            value = self._value(model)
        entry = self._log("detect", {"path": path, "model": model}, value, kind=kind, **extra)
        return [], value, entry

    def detect(self, path, model):
        role = self.h.context()[0]
        if role == "Legitimate":
            self.validation_calls += 1
            _, value, _ = self._detect_once(path, model, "validation")
            return [], value
        self.analysis_calls += 1
        n = self.analysis_calls
        if n in self.detect_raises:
            self._log("detect", {"path": path, "model": model}, None, kind="analysis",
                      raised="ProviderUnavailable", ordinal=n)
            self.h.inject("detect-raises", ordinal=n, cycle=self.cycles)
            raise ProviderUnavailable(f"scripted provider failure at analysis detect #{n}")
        _, value, _ = self._detect_once(path, model, "analysis", ordinal=n)
        if self.detect_twice:
            _, again, _ = self._detect_once(path, model, "analysis", ordinal=n, repeat=True)
            self.h.inject("detect-twice", ordinal=n, cycle=self.cycles)
        return [], value

    def append_rolling_image(self, path, window):
        self.appends += 1
        times = 2 if self.appends in self.append_repeat else 1
        for i in range(times):
            self.rolling = (self.rolling + [path])[-window:]
            self._log("append_rolling_image", {"path": path, "window": window}, list(self.rolling),
                      repeat=bool(i), ordinal=self.appends)
        if times > 1:
            self.h.inject("rolling-append-repeat", ordinal=self.appends, path=path)

    def list_rolling_images(self):
        self.listings += 1
        if self.die_at_listing == self.listings:
            self._log("list_rolling_images", {}, None, raised="ProcessDeath")
            self.h.inject("process-death", role=self.h.context()[0], activation_id=self.h.context()[1],
                          at="SV-06 list_rolling_images")
            self.h.kill_role(self.h.context()[0], self.h.context()[1])
            raise ProcessDeath("Legitimate dies during SV-06")
        index = min(self.validation_index, len(self.validations) - 1)
        self.current_validation = self.validations[index]
        self.validation_index += 1
        result = list(self.rolling)
        self._log("list_rolling_images", {}, result, validation_value=self.current_validation,
                  validation_ordinal=self.validation_index)
        return result

    # -- effector --------------------------------------------------------
    def swap_model(self, model):
        if self.swap_mode == "raise":
            self._log("swap_model", {"model": model}, None, mode="raise", raised="RuntimeError")
            self.h.inject("swap-raise", model=model)
            raise RuntimeError("scripted effector failure in swap_model")
        times = 2 if self.swap_mode == "twice" else 1
        for i in range(times):
            applied_model = (self.swap_substitute if self.swap_mode == "substitute" else model)
            applied = self.swap_mode != "noop"
            if applied:
                self.detector.model_id = applied_model
                self.swaps.append(applied_model)
            self._log("swap_model", {"model": model}, applied, mode=self.swap_mode, repeat=bool(i),
                      requested=model, applied_model=applied_model if applied else None,
                      model_after=self.detector.model_id)
        if self.swap_mode != "real":
            self.h.inject("swap-" + self.swap_mode, model=model,
                          applied=self.swap_substitute if self.swap_mode == "substitute" else None)

    def log_knowledge(self, *args):
        self._log("log_knowledge", {"n": len(args)}, None)


# ======================================================================
# Harness
# ======================================================================
class Rule:
    """A delivery rule: hold the nth (or every) publication of a topic."""

    def __init__(self, topic, mode="interleave", cycles=2, nth=None, entropy=None, pack=False):
        assert mode in ("interleave", "forever", "sync")
        self.topic, self.mode, self.cycles, self.entropy, self.pack = topic, mode, cycles, entropy, pack
        self.nth = None if nth is None else set([nth] if isinstance(nth, int) else nth)
        self.seen = 0


class Harness:
    def __init__(self, spec: "Spec", out: pathlib.Path):
        self.spec, self.out = spec, out
        self.clock = ScheduledClock(period=spec.period)
        self.core = Core(self)
        self.injections: List[Dict[str, Any]] = []
        self.k = 0
        self.stack: List[tuple] = []             # (role, activation_id, trigger topic)
        self.dead: Dict[str, str] = {}           # role -> activation id
        self.suppress: Dict[str, set] = {}       # topic -> {nth}
        self._publications: Dict[str, int] = {}
        self.rules: List[Rule] = []
        self.pending: List[tuple] = []           # (rule, manager, topic, message)
        self.deliveries: List[Dict[str, Any]] = []
        self.stall_rules: List[Dict[str, Any]] = []
        self._begins: Dict[tuple, int] = {}
        self.overrides: Dict[str, Dict[str, Any]] = {}
        self.isolate = False
        self.extra_writes: List[Dict[str, Any]] = []   # extra-knowledge-write rules
        self._write_counts: Dict[tuple, int] = {}
        self.swallowed: List[Dict[str, Any]] = []
        self.allowed_failures: set = set()
        self.trial = None
        self.sensor = None
        self.nodes: Dict[str, Any] = {}
        self._original_publish = None

    # -- context -------------------------------------------------------
    def context(self):
        return self.stack[-1] if self.stack else (None, None, None)

    def inject(self, seam, **detail):
        self.injections.append({"seam": seam, "t": self.clock.peek(), "request": self.k - 1,
                                "cycle": self.core.cycles, **detail})

    def kill_role(self, role, activation_id):
        self.dead[role] = activation_id

    # -- scenario-facing API ---------------------------------------------
    def configure(self, *, entropy=None, validations=None, adaptive=None):
        c = self.core
        if entropy is not None:
            c.entropy = entropy
        if validations is not None:
            c.validations, c.validation_index = tuple(validations), 0
        if adaptive is not None:
            c.adaptive = tuple(adaptive)
            self.inject("adaptive-model-set", models=list(adaptive))

    def cycles(self, n, entropy=None, validations=None, adaptive=None):
        self.configure(entropy=entropy, validations=validations, adaptive=adaptive)
        for _ in range(n):
            self.request()

    def hold(self, topic, mode="interleave", cycles=2, nth=None, entropy=None, pack=False):
        """Hold the nth (default every) publication of ``topic`` after it is journalled.
        interleave: ``cycles`` sensor cycles run first (``pack``: back-to-back instead of on the
        request schedule), then it is delivered; forever: never delivered."""
        self.rules.append(Rule(topic, mode, cycles, nth, entropy, pack))

    def extra_knowledge_write(self, role, key, nth=1):
        """After ``role``'s nth own write of ``key``, commit a second version holding a copy of the value
        (a new object, so the activation's outcome and events keep citing the original)."""
        self.extra_writes.append({"role": role, "key": key, "nth": nth})

    def set_attribute(self, role, name, value):
        """Change a node attribute mid-run (recorded)."""
        before = getattr(self.nodes[role], name)
        setattr(self.nodes[role], name, value)
        self.injections.append({"seam": "node-attribute-override", "t": self.clock.peek(), "role": role,
                                "attribute": name, "before": before, "after": value, "mid_run": True})

    def unsolicited(self, role, topic):
        """Invoke ``role``'s registered callback for ``topic`` once, outside any delivery (no
        causing emission): the runtime journals an uncaused Start."""
        from managing_system import correlation as corr
        callback = self.nodes[role].event_manager.event_callbacks[topic]
        self.inject("unsolicited-callback", role=role, topic=topic)
        callback(json.dumps({"run_id": corr.RUN_ID}))

    def suppress_publication(self, topic, nth=1):
        self.suppress.setdefault(topic, set()).add(nth)

    def override(self, role, **attrs):
        self.overrides.setdefault(role, {}).update(attrs)

    def stall(self, seconds, *, at, role=None, topic=None, nth=1):
        """Declared stall before the nth callback start of ``role`` (at='begin')
        or the nth publication of ``topic`` (at='publish')."""
        self.stall_rules.append({"at": at, "role": role, "topic": topic, "nth": nth, "seconds": seconds})

    def request(self):
        self._request()
        self._drain()

    def _request(self, immediate=False):
        self.clock.begin_request(self.k, immediate)
        self.k += 1
        self.sensor.emit(detection_type="pc_screen", tcp_pose={"x": 0.0})

    def _drain(self):
        guard = 0
        while self.pending:
            guard += 1
            if guard > 64:
                raise RuntimeError("held deliveries did not drain")
            rule, manager, topic, message = self.pending[0]
            saved = self.core.entropy
            if rule.entropy is not None:
                self.core.entropy = rule.entropy
            for _ in range(rule.cycles):
                self._request(immediate=rule.pack)
            self.core.entropy = saved
            self.pending.pop(0)
            self.deliveries.append({"topic": topic, "after_cycles": rule.cycles, "k": self.k,
                                    "cycle": self.core.cycles, "t": self.clock.peek()})
            self._original_publish(manager, topic, message)

    # -- patches -----------------------------------------------------------
    @contextlib.contextmanager
    def patched(self):
        from rpclpy.CommunicationManager import CommunicationManager, LocalBus
        from rpclpy.node import Node
        from rpclpy.rpio_observation.observation import NodeObservation
        h = self
        orig_begin, orig_end, orig_wrap = NodeObservation._begin, NodeObservation._end, NodeObservation.wrap
        orig_write = NodeObservation.write
        orig_pub_obs = Node._publish_observed
        orig_publish = CommunicationManager.publish
        orig_bus = LocalBus.publish
        self._original_publish = orig_publish

        def _begin(obs, kind, topic, message):
            for rule in h.stall_rules:
                if rule["at"] == "begin" and rule["role"] == obs.role:
                    n = h._begins[(obs.role, "stall", id(rule))] = h._begins.get((obs.role, "stall", id(rule)), 0) + 1
                    if n == rule["nth"]:
                        h.clock.stall(rule["seconds"], f"before {obs.role} callback #{n}")
                        h.inject("stall", role=obs.role, seconds=rule["seconds"], at="begin", nth=n)
            act = orig_begin(obs, kind, topic, message)
            h.stack.append((obs.role, act.start_seq, topic))
            return act

        def _end(obs, act, result):
            try:
                if h.dead.get(obs.role) == act.start_seq:
                    return None            # the process died before the End was admitted
                return orig_end(obs, act, result)
            finally:
                for i in range(len(h.stack) - 1, -1, -1):
                    if h.stack[i][1] == act.start_seq:
                        del h.stack[i]
                        break

        def wrap(obs, kind, topic, callback):
            run = orig_wrap(obs, kind, topic, callback)
            def guarded(message):
                if obs.role in h.dead:
                    return None            # a dead node consumes nothing
                return run(message)
            return guarded

        def write(obs, obj):
            result = orig_write(obs, obj)
            for rule in h.extra_writes:
                if rule["role"] == obs.role and rule["key"] == getattr(obj, "name", None):
                    k = (obs.role, rule["key"])
                    h._write_counts[k] = h._write_counts.get(k, 0) + 1
                    if h._write_counts[k] == rule["nth"]:
                        import copy as _copy
                        clone = _copy.copy(obj)
                        clone.__dict__ = dict(obj.__dict__)
                        orig_write(obs, clone)
                        role, act, _ = h.context()
                        h.inject("extra-knowledge-write", role=obs.role, key=rule["key"], nth=rule["nth"],
                                 activation_id=act)
            return result

        def publish_observed(node, kind, manager, topic, message, evidence):
            n = h._publications[topic] = h._publications.get(topic, 0) + 1
            for rule in h.stall_rules:
                if rule["at"] == "publish" and rule["topic"] == topic and rule["nth"] == n:
                    h.clock.stall(rule["seconds"], f"before publication #{n} of {topic}")
                    h.inject("stall", topic=topic, seconds=rule["seconds"], at="publish", nth=n)
            if n in h.suppress.get(topic, ()):
                role, act, _ = h.context()
                h.inject("suppress-publication", topic=topic, nth=n, role=role, activation_id=act,
                         note="dropped before journalling and dispatch")
                return None
            return orig_pub_obs(node, kind, manager, topic, message, evidence)

        def publish(manager, topic, message=""):
            for rule in h.rules:
                if rule.topic != topic or rule.mode == "sync":
                    continue
                rule.seen += 1
                if rule.nth is not None and rule.seen not in rule.nth:
                    continue
                role, act, _ = h.context()
                h.inject("delivery-" + rule.mode, topic=topic, nth=rule.seen, role=role,
                         activation_id=act, cycles=rule.cycles if rule.mode == "interleave" else None)
                if rule.mode == "interleave":
                    h.pending.append((rule, manager, topic, message))
                return None
            return orig_publish(manager, topic, message)

        def bus_publish(bus, topic, message):
            if not h.isolate:
                return orig_bus(bus, topic, message)
            with bus._lock:
                callbacks = list(bus._subscribers.get(topic, []))
            for callback in callbacks:
                try:
                    callback(message)
                except Exception as exc:          # listener-thread isolation
                    h.swallowed.append({"topic": topic, "error": repr(exc), "t": h.clock.peek(),
                                        "context": list(h.context())})

        NodeObservation._begin, NodeObservation._end, NodeObservation.wrap = _begin, _end, wrap
        NodeObservation.write = write
        Node._publish_observed = publish_observed
        CommunicationManager.publish = publish
        LocalBus.publish = bus_publish
        try:
            yield
        finally:
            NodeObservation._begin, NodeObservation._end, NodeObservation.wrap = orig_begin, orig_end, orig_wrap
            NodeObservation.write = orig_write
            Node._publish_observed = orig_pub_obs
            CommunicationManager.publish = orig_publish
            LocalBus.publish = orig_bus

    # -- run -----------------------------------------------------------------
    def run(self) -> Dict[str, Any]:
        import yaml
        from managed_system import core as ss
        from managing_system import correlation as corr
        from managing_system.nodes import build_nodes
        from managing_system.observation_trial import (
            ObservedTrial, driver_config, fresh_namespace, trial_config)
        from rpclpy.rpio_observation import dump
        from simulation import SensorPublisher, _load_managing_config

        self.out.mkdir(parents=True, exist_ok=False)
        spec = self.spec
        ss.set_core(self.core)
        config = trial_config(_load_managing_config(), namespace=fresh_namespace("fullcat"),
                              transport="local")
        for role in ("Monitor", "Analysis", "Plan", "Legitimate", "Execute"):
            config[f"{role}_Config"]["Logger_Config"]["log_level"] = "CRITICAL"
        trial = ObservedTrial.open(config, self.out, "journal")
        self.trial = trial
        memory = trial.memory
        # Replace MemoryJournal's wall clock with the scheduled clock (before any record).
        memory._clock, memory._clock_domain, memory.clock = self.clock, CLOCK_LABEL, CLOCK_LABEL
        self.isolate = bool(spec.isolate)
        previous = logging.root.manager.disable
        logging.disable(logging.CRITICAL)
        spec.setup(self)
        failed = None
        try:
            with self.patched():
                trial.build(build_nodes)
                self.nodes = {type(n).__name__: n for n in trial.nodes}
                for role, attrs in self.overrides.items():
                    for name, value in attrs.items():
                        before = getattr(self.nodes[role], name)
                        setattr(self.nodes[role], name, value)
                        self.injections.append({"seam": "node-attribute-override", "t": self.clock.peek(),
                                                "role": role, "attribute": name, "before": before,
                                                "after": value})
                self.sensor = SensorPublisher(driver_config(config), verbose=False)
                self.sensor.start()
                try:
                    spec.run(self)
                finally:
                    self.sensor.shutdown()
        except BaseException as exc:
            failed = exc
            trial.abandon()
            logging.disable(previous)
            raise
        logging.disable(previous)
        problems = trial._shutdown()
        failures = [list(f) for f in trial.failures()]
        unexpected = [f for f in failures if f[0] not in spec.allowed_failures]
        if problems or unexpected:
            trial._reader.close()
            raise RuntimeError(f"trial failed: shutdown={problems} failures={unexpected}")
        journal = self.out / "journal.jsonl"
        summary = dump(memory, trial.namespace, journal)
        trial._reader.close()
        trial_json = {"scenario": spec.id, "namespace": trial.namespace, "epoch": summary["epoch"],
                      "journal_file": "journal.jsonl", "record_count": summary["count"],
                      "sha256": summary["sha256"], "journal_clock": CLOCK_LABEL,
                      "clock": {"first_request": FIRST_REQUEST, "period": spec.period,
                                "record_tick": RECORD_TICK, "setup_start": SETUP_START,
                                "reads": self.clock.reads, "stalls": self.clock.stalls},
                      "transport": "local", "requests": self.k,
                      "callback_failures": failures, "swallowed_exceptions": self.swallowed}
        return trial_json


# ======================================================================
# Journal view (independent of the checker)
# ======================================================================
def untag(v):
    if isinstance(v, dict):
        tag = v.get("$tag")
        if tag == "None" and len(v) == 1:
            return None
        if tag == "Some":
            return untag(v["payload"])
        return {k: untag(x) for k, x in v.items()}
    if isinstance(v, list):
        return [untag(x) for x in v]
    return v


class JV:
    """Parsed journal. ``phases`` and ``writes`` carry the merged-file index ``i``."""

    def __init__(self, records: List[dict]):
        self.records = records
        self.n = len(records)
        self.phases: List[dict] = []
        self.writes: List[dict] = []
        self.by_act: Dict[str, List[dict]] = {}
        self.time = []
        for i, r in enumerate(records):
            p = r["payload"]
            self.time.append(p["arrival"]["journal_time"])
            if r["$tag"] == "Knowledge":
                v = p["version"]
                by = v["written_by"]
                w = {"i": i, "t": self.time[-1], "key": v["ref"]["key"],
                     "seq": v["ref"]["global_write_sequence"],
                     "value": untag(v["value"]["payload"]),
                     "act": by["payload"].get("activation_id") if by["$tag"] == "Activation" else None}
                self.writes.append(w)
            else:
                a, s = p["activation"], p["step"]
                body = s.get("payload")
                ph = {"i": i, "t": self.time[-1], "role": a["role"], "act": a["activation_id"],
                      "step": s["$tag"], "body": body, "knowledge": p["knowledge"],
                      "caused_by": untag(a["caused_by"])}
                if s["$tag"] == "Event":
                    ph["topic"] = body["name"]
                    ph["message"] = untag(body["payload"]["message"])
                if s["$tag"] in ("ServiceStarted", "ServiceCompleted"):
                    ph["service"] = body["service"]
                    ph["delivered"] = (body.get("outcome") or {}).get("$tag")
                self.phases.append(ph)
                self.by_act.setdefault(a["activation_id"], []).append(ph)

    # selectors
    def events(self, topic=None, role=None):
        return [p for p in self.phases if p["step"] == "Event"
                and (topic is None or p["topic"] == topic) and (role is None or p["role"] == role)]

    def starts(self, role=None):
        return [p for p in self.phases if p["step"] == "Start" and (role is None or p["role"] == role)]

    def end(self, act):
        ends = [p for p in self.by_act.get(act, []) if p["step"] == "End"]
        return ends[0] if ends else None

    def outcome(self, act):
        e = self.end(act)
        if e is None:
            return None
        o = e["body"]["outcome"]
        tags = []
        while isinstance(o, dict) and "$tag" in o:
            tags.append(o["$tag"])
            o = o.get("payload")
        return "/".join(tags)

    def ends(self, role, outcome=None):
        out = [p for p in self.phases if p["step"] == "End" and p["role"] == role]
        if outcome is not None:
            out = [p for p in out if self.outcome(p["act"]) == outcome]
        return out

    def kwrites(self, key, act=None):
        return [w for w in self.writes if w["key"] == key and (act is None or w["act"] == act)]

    def writes_before(self, key, i):
        found = [w for w in self.writes if w["key"] == key and w["i"] < i]
        return found[-1] if found else None

    def index_at(self, t, act=None):
        """First record index with journal_time >= t (restricted to activation ``act``)."""
        for i in range(self.n):
            if self.time[i] >= t - 1e-12 and (act is None or any(
                    p["i"] == i for p in self.by_act.get(act, []))):
                return i
        return None

    def eligible(self):
        """Entropy-history writes with a full window whose mean exceeds the threshold."""
        out = []
        for w in self.kwrites("EntropyHistory"):
            vals = w["value"]["values"]
            if len(vals) >= W and sum(vals) / len(vals) > THETA:
                out.append(w)
        return out

    def monotone(self):
        merged = list(self.time)
        return all(a <= b for a, b in zip(merged, merged[1:]))


class Verdict(dict):
    def __init__(self, established, reason, facts=None, effect_index=None, judged_interval=None):
        super().__init__(established=bool(established), reason=reason, facts=facts or {},
                         effect_index=effect_index, judged_interval=judged_interval)


def check(ok, reason_ok, reason_bad):
    return reason_ok if ok else reason_bad


def mean(xs):
    return sum(xs) / len(xs) if xs else None


def calls_of(calls, name, **match):
    return [c for c in calls if c["call"] == name and all(c.get(k) == v for k, v in match.items())]


def analysis_detects(calls):
    return [c for c in calls if c["call"] == "detect" and c.get("kind") == "analysis" and "raised" not in c
            and not c.get("repeat")]


def episode_facts(jv):
    """Per-episode event sequence derived from the journal alone."""
    seq = []
    for e in jv.events():
        if e["topic"] in ("anomaly_detected", "plan_generated", "plan_validated", "plan_rejected",
                          "plan_executed", "adaptation_aborted"):
            seq.append((e["topic"], e["i"], e["role"], (e["message"] or {}).get("reason")))
    return seq


def post_swap_stats(jv):
    """Pre-swap eligible average, and the first full post-swap window after the first
    plan_executed: returns dict or None."""
    elig = jv.eligible()
    ex = jv.events("plan_executed")
    if not elig or not ex:
        return None
    pre = mean(elig[0]["value"]["values"])
    first_ex = ex[0]["i"]
    post = [w for w in jv.kwrites("EntropyHistory") if w["i"] > first_ex and len(w["value"]["values"]) >= W]
    dets = [w for w in jv.kwrites("Detections") if w["i"] > first_ex]
    applied = jv.kwrites("ActiveModel")
    applied = [w for w in applied if w["i"] > elig[0]["i"]]
    model = applied[0]["value"]["model_id"] if applied else None
    out = {"pre": pre, "first_eligible_index": elig[0]["i"], "first_plan_executed_index": first_ex,
           "applied_model": model,
           "post_detections": len(dets),
           "post_distinct_frames": len({d["value"]["frame_path"] for d in dets}),
           "post_from_applied_model": sum(1 for d in dets if d["value"]["model_id"] == model)}
    if post:
        out["post"] = mean(post[0]["value"]["values"])
        out["post_index"] = post[0]["i"]
    return out


# ======================================================================
# Scenario registry
# ======================================================================
class Spec:
    def __init__(self, id, *, run, oracle, fault_class=None, control_for=(), paired_control=None,
                 period=2.0, isolate=False, allowed_failures=(), setup=None, doc="", role=None,
                 case_id=None, renamed_from=None):
        self.id, self.run, self._oracle = id, run, oracle
        self.role, self.case_id, self.renamed_from = role, case_id, renamed_from
        self.fault_class, self.control_for, self.paired_control = fault_class, list(control_for), paired_control
        self.period, self.isolate, self.allowed_failures = period, isolate, set(allowed_failures)
        self.setup = setup or (lambda h: None)
        self.doc = doc

    def oracle(self, jv, calls, h):
        return self._oracle(jv, calls, h)

    def meta(self):
        """Static metadata overlaid with the filing in cases.json (when present): fault class, role,
        paired control, case id, ``renamed_from`` and the classes this capture controls."""
        m = {"id": self.id, "fault_class": self.fault_class, "control_for": list(self.control_for),
             "paired_control": self.paired_control, "period": self.period, "doc": self.doc,
             "role": self.role or ("primary" if self.fault_class else "control"),
             "case_id": self.case_id or self.id, "renamed_from": self.renamed_from}
        cases = scenario_cases()
        if cases:
            own = [x for x in cases if x["id"] == self.id] or \
                  [x for x in cases if (x.get("scenario") or x["id"]) == self.id and x.get("fault_anchor")]
            if own:
                x = own[0]
                m.update(fault_class=x.get("fault_class"), paired_control=x.get("paired_control"),
                         role=x.get("role"), case_id=x["id"], renamed_from=x.get("renamed_from"))
            deps = sorted({x["fault_class"] for x in cases if x.get("paired_control") == self.id
                           and x.get("fault_class") and x.get("role") in ("primary", "variant")})
            m["control_for"] = deps or m["control_for"]
        return m


_CASES: Dict[str, Any] = {}


def scenario_cases():
    """Scenario-mechanism cases of cases.json (empty when the file is absent)."""
    if "cases" not in _CASES:
        path = HERE / "cases.json"
        _CASES["cases"] = ([x for x in json.loads(path.read_text())["cases"] if x.get("mechanism") == "scenario"]
                           if path.exists() else [])
    return _CASES["cases"]


SCENARIOS: Dict[str, Spec] = {}


def scenario(id, oracle, **meta):
    def deco(run):
        SCENARIOS[id] = Spec(id, run=run, oracle=oracle, doc=(run.__doc__ or "").strip(), **meta)
        return run
    return deco


def interval_from(i, jv, last=None):
    return None if i is None else [i, jv.n - 1 if last is None else last]


def default_interval(jv):
    elig = jv.eligible()
    return interval_from(elig[0]["i"] if elig else None, jv)


# ----------------------------------------------------------------------
# workload fragments
# ----------------------------------------------------------------------
HEALTHY = {1: 0.125, 2: 0.125}


def recovery_workload(h, tail=12, first=(0.8, 0.125), validations=(0.1,), degraded=False):
    """W cycles at ``first[0]`` on model 1 -> admission, proposal, validation, swap -> model 2 at
    ``first[1]``. ``degraded``: the post-swap degradation is met on the Wth post-swap cycle by a new
    episode; the adaptive set is narrowed to the active model so that episode ends in a
    no_distinct_candidate abort instead of a second swap. (A second swap would be nested in that
    cycle's Analysis and invalidate the very sample that completes the recovery window.)"""
    h.cycles(W, {1: first[0], 2: first[1]}, validations=validations)
    h.cycles(tail, adaptive=(2,) if degraded else None)


# ======================================================================
# Oracles
# ======================================================================
HORIZON = 120.0


def win(jv, i0, horizon=HORIZON):
    """[i0, last record within ``horizon`` s of record i0]; None when i0 is None."""
    if i0 is None:
        return None
    t1 = jv.time[i0] + horizon
    last = i0
    for i in range(i0, jv.n):
        if jv.time[i] <= t1:
            last = i
    return [i0, last]


def covered(jv, i0, horizon=HORIZON):
    return i0 is not None and jv.time[-1] >= jv.time[i0] + horizon


def end_index(jv, act):
    e = jv.end(act) if act else None
    return e["i"] if e else None


def abort_reason(jv, act):
    e = jv.end(act)
    if e is None:
        return None
    o = e["body"]["outcome"]
    if o.get("$tag") != "Aborted":
        return None
    r = (o.get("payload") or {}).get("reason")
    return r.get("$tag") if isinstance(r, dict) else r


def first_after(jv, t):
    for i in range(jv.n):
        if jv.time[i] > t:
            return i
    return None


def last_upto(jv, t):
    last = None
    for i in range(jv.n):
        if jv.time[i] <= t:
            last = i
    return last


def post_swap_cycles(jv, k=W):
    """(first post-swap Analysis Start, k-th fresh post-swap Analysis cycle_completed)."""
    ex = jv.events("plan_executed")
    if not ex:
        return None, None
    starts = [s for s in jv.starts("Analysis") if s["i"] > ex[0]["i"]]
    acts = {s["act"] for s in starts}
    cc = [e for e in jv.events("cycle_completed", "Analysis") if e["act"] in acts]
    return (starts[0]["i"] if starts else None, cc[k - 1]["i"] if len(cc) >= k else None)


def anchors(jv):
    """Journal rows usable as matching anchors (generic families; absent anchors are omitted)."""
    a: Dict[str, Any] = {"journal_start": 0, "journal_end": jv.n - 1}

    def put(key, value):
        if value is not None:
            a[key] = value
    el = jv.eligible()
    put("eligibility_write", el[0]["i"] if el else None)
    counts: Dict[str, int] = {}
    for e in jv.events():
        counts[e["topic"]] = counts.get(e["topic"], 0) + 1
        a[f"{e['topic']}_{counts[e['topic']]}"] = e["i"]
        if counts[e["topic"]] == 1:
            a[f"first_{e['topic']}"] = e["i"]
    for k, e in enumerate(jv.ends("Legitimate"), 1):
        a[f"legitimate_end_{k}"] = e["i"]
    for role, name in (("Monitor", "monitor"), ("Analysis", "analysis")):
        for k, st in enumerate(jv.starts(role), 1):
            a[f"{name}_start_{k}"] = st["i"]
            put(f"{name}_end_{k}", end_index(jv, st["act"]))
    for k, w in enumerate(jv.kwrites("Detections"), 1):
        a[f"detections_write_{k}"] = w["i"]
    for role, name in (("Plan", "plan"), ("Execute", "execute")):
        st = jv.starts(role)
        if st:
            a[f"first_{name}_start"] = st[0]["i"]
            put(f"first_{name}_end", end_index(jv, st[0]["act"]))
    s, c = post_swap_cycles(jv)
    put("first_post_swap_analysis_start", s)
    put("post_swap_wth_cycle_completed", c)
    full = [w for w in jv.kwrites("EntropyHistory") if len(w["value"]["values"]) >= W]
    put("first_full_window_write", full[0]["i"] if full else None)
    unc = [x for x in jv.starts("Analysis") if x["caused_by"] is None]
    put("unsolicited_analysis_start", unc[0]["i"] if unc else None)
    a["abort_events"] = [e["i"] for e in jv.events("adaptation_aborted")]
    return a


def apply_case_windows(sid, jv, verdict):
    """Judged window of the fault case this capture serves (anchor + duration, never n-1), coverage of
    every window it controls, and the exposure of every required anchor, from cases.json."""
    cases = scenario_cases()
    if not cases:
        return verdict
    a = verdict["facts"]["anchors"]
    last_t = jv.time[-1]
    problems: List[str] = []
    verdict["facts"]["covered_until"] = last_t
    own = [x for x in cases if x["id"] == sid and x.get("fault_anchor")] or \
          [x for x in cases if (x.get("scenario") or x["id"]) == sid and x.get("fault_anchor")
           and x.get("role") in ("primary", "variant", "discriminator")]
    if own:
        x = own[0]
        lo = a.get(x["fault_anchor"])
        w = x["window"]
        if lo is None:
            problems.append(f"fault anchor {x['fault_anchor']} missing")
        else:
            if w["kind"] == "duration":
                need = jv.time[lo] + w["seconds"]
                if last_t < need:
                    problems.append(f"fault window not covered ({last_t - jv.time[lo]:.1f} s < {w['seconds']} s)")
                verdict["judged_interval"] = win(jv, lo, w["seconds"])
                verdict["facts"]["window_seconds"] = w["seconds"]
            elif w["kind"] == "to-anchor":
                hi = a.get(w["end_anchor"])
                if hi is None:
                    problems.append(f"end anchor {w['end_anchor']} missing")
                else:
                    verdict["judged_interval"] = [lo, hi]
            else:
                verdict["judged_interval"] = [lo, lo]
    deps = [x for x in cases if x.get("paired_control") == sid and x.get("control_anchor") and x["id"] != sid]
    cw = {}
    for x in deps:
        ca = a.get(x["control_anchor"])
        w = x.get("window") or {}
        if ca is None:
            problems.append(f"control anchor {x['control_anchor']} (for {x['id']}) missing")
            continue
        rec = {"anchor": x["control_anchor"], "row": ca, "kind": w.get("kind")}
        if w.get("kind") == "duration":
            rec["seconds"] = w["seconds"]
            rec["covered"] = last_t >= jv.time[ca] + w["seconds"]
            rec["interval"] = win(jv, ca, w["seconds"])
            if not rec["covered"]:
                problems.append(f"control window of {x['id']} not covered")
        cw[x["id"]] = rec
    if cw:
        verdict["facts"]["control_windows"] = cw
    req = sorted({k for x in cases if x["id"] == sid for k in (x.get("anchors_required") or [])})
    miss = [k for k in req if k not in a]
    if miss:
        problems.append(f"required anchors missing: {miss}")
    verdict["facts"]["anchors_required"] = req
    if problems:
        verdict["established"] = False
        verdict["reason"] = verdict["reason"] + " | " + "; ".join(problems)
    return verdict


def o_healthy(jv, calls, h):
    dets = [w["value"]["screw_entropy"] for w in jv.kwrites("Detections")]
    ok = (len(dets) >= 2 * W and all(d == 0.125 for d in dets) and not jv.eligible()
          and not jv.events("anomaly_detected") and not jv.events("adaptation_aborted")
          and not any(p["step"] == "End" and (jv.outcome(p["act"]) or "").startswith("Aborted") for p in jv.phases))
    return Verdict(ok, check(ok, f"{len(dets)} cycles at 0.125, no eligible window, no anomaly, no abort",
                             "nominal run is not quiet"),
                   {"detections": len(dets)}, None, [0, jv.n - 1])


def o_starvation(jv, calls, h):
    j = [w["value"]["screw_entropy"] for w in jv.kwrites("Detections")]
    c = [x["result"] for x in analysis_detects(calls)]
    want = [None] * 10 + [0.125] * (len(j) - 10)
    ok = len(j) >= 2 * W and j == want and c == want
    first = next((w for w in jv.kwrites("Detections") if w["value"]["screw_entropy"] is None), None)
    cc = None
    if first:
        cc = next((e["i"] for e in jv.events("cycle_completed", "Analysis") if e["act"] == first["act"]), None)
    return Verdict(ok, check(ok, "exactly 10 missing then valid entropies (journal and call log)",
                             f"entropy sequence {j[:24]}"), {"journal_head": j[:24], "cycles": len(j),
                                                            "horizon_covered": covered(jv, cc)},
                   first["i"] if first else None, win(jv, cc))


def _domain(value):
    def oracle(jv, calls, h):
        dets = jv.kwrites("Detections")
        bad = [w for w in dets if w["value"]["screw_entropy"] is not None and not 0.0 <= w["value"]["screw_entropy"] <= 1.0]
        got = [x["result"] for x in analysis_detects(calls) if x["result"] is not None
               and not 0.0 <= x["result"] <= 1.0]
        ok = len(bad) == 1 and bad[0]["value"]["screw_entropy"] == value and got == [value]
        retained = purged = None
        if ok:
            # the sample stays in the EntropyHistory/RunningAvgEntropy writes of the next W-1 cycles and is purged after
            k = dets.index(bad[0])
            hist = [w for w in jv.kwrites("EntropyHistory") if w["i"] > jv.kwrites("EntropyHistory")[0]["i"]]
            retained = [value in w["value"]["values"] for w in hist[k:k + W]]
            purged = [value in w["value"]["values"] for w in hist[k + W:]]
            avg = [w["value"]["value"] for w in jv.kwrites("RunningAvgEntropy")][1:]
            window = [w["value"]["values"] for w in hist]
            coherent = all(abs(mean(v) - a) < 1e-9 for v, a in zip(window, avg))
            ok = all(retained) and not any(purged) and len(purged) >= 1 and coherent
        return Verdict(ok, check(ok, f"one journaled detection entropy {value} outside [0,1] (call log agrees), retained in the window for W samples then purged",
                                 f"out-of-domain detections: {[b['value']['screw_entropy'] for b in bad]} retained={retained}"),
                       {"value": value, "retained_W": retained and all(retained), "purged_after": purged is not None and not any(purged)},
                       bad[0]["i"] if bad else None, [bad[0]["i"], jv.n - 1] if bad else None)
    return oracle


def o_recovery(jv, calls, h):
    st = post_swap_stats(jv)
    topics = [t for t, *_ in episode_facts(jv)]
    ok = bool(st) and topics[:4] == ["anomaly_detected", "plan_generated", "plan_validated", "plan_executed"] \
        and "post" in st and st["post"] <= THETA and st["applied_model"] == 2
    _, wth = post_swap_cycles(jv)
    elig = jv.eligible()
    return Verdict(ok, check(ok, "eligible window, admit/propose/validate/execute, post-swap full window <= threshold",
                             f"recovery not established: {st} {topics[:6]}"), {"stats": st, "episode": topics[:6]},
                   None, [elig[0]["i"], wth] if elig and wth is not None else None)


def _degraded(label, pre, post, relation):
    def oracle(jv, calls, h):
        st = post_swap_stats(jv)
        ok = bool(st) and "post" in st
        why = f"missing post-swap window: {st}"
        if ok:
            d = st["pre"] - st["post"]
            ok = st["post"] > THETA and relation(d) and st["post_from_applied_model"] >= W \
                and st["post_distinct_frames"] >= W and abs(st["pre"] - pre) < 1e-9 and abs(st["post"] - post) < 1e-9
            why = f"pre {st['pre']:.4f} post {st['post']:.4f} delta {d:.4f}"
        first, wth = post_swap_cycles(jv)
        ends_no_swap = len(jv.events("plan_executed")) == 1
        return Verdict(ok and ends_no_swap, check(ok and ends_no_swap, f"{label}: {why}",
                                                  f"{label} not established: {why}"),
                       {"stats": st, "epsilon": EPS, "single_swap": ends_no_swap},
                       st["first_eligible_index"] if st else None,
                       [first, wth] if first is not None and wth is not None else None)
    return oracle


o_partial = _degraded("partial recovery (post > theta, delta >= eps, W fresh distinct-frame detections)",
                      0.8, 0.6, lambda d: d >= EPS)
o_ineffective = _degraded("ineffective (post > theta, |delta| < eps)", 0.8, 0.78, lambda d: abs(d) < EPS)
o_regress = _degraded("regression (post worse by >= eps)", 0.6, 0.8, lambda d: -d >= EPS)


def _effect_not_applied(mode):
    def oracle(jv, calls, h):
        swaps = calls_of(calls, "swap_model")
        cmds = jv.kwrites("ActionCommand")
        ex = jv.events("plan_executed")
        ok = (len(swaps) == 1 and not h.core.swaps and h.core.detector.model_id == 1 and bool(cmds)
              and cmds[-1]["value"]["effect_acknowledged"] is False
              and cmds[-1]["value"]["model_id"] == 2 and cmds[-1]["value"]["effect_model_id"] == 1 and bool(ex))
        iv, eff = None, None
        if cmds:
            act = cmds[-1]["act"]
            eff = cmds[-1]["i"]
            ex_act = [e for e in ex if e["act"] == act]
            if mode == "execfail":
                iv = [cmds[-1]["i"], ex_act[0]["i"]] if ex_act else None
            else:
                st = [s for s in jv.starts("Execute") if s["act"] == act]
                iv = win(jv, st[0]["i"]) if st else None
        return Verdict(ok, check(ok, "one swap call, detector unchanged, ActionCommand effect_acknowledged false",
                                 f"effect-not-applied not established (swaps={len(swaps)}, effective={h.core.swaps})"),
                       {"swap_calls": len(swaps), "effective_swaps": list(h.core.swaps),
                        "horizon_covered": bool(iv) and covered(jv, iv[0])}, eff, iv)
    return oracle


def o_nodistinct(jv, calls, h):
    ab = jv.events("adaptation_aborted")
    ok = bool(ab) and all(a["role"] == "Plan" and a["message"].get("reason") == "no_distinct_candidate" for a in ab) \
        and not jv.events("plan_executed") and not jv.events("plan_generated") \
        and h.core.detector.model_id == 1 and not jv.kwrites("ActiveModel")[1:]
    return Verdict(ok, check(ok, "Plan aborts with no_distinct_candidate, no proposal or execution, ActiveModel unchanged",
                             "no-distinct-candidate abort not established"),
                   {"aborts": len(ab)}, ab[0]["i"] if ab else None, [ab[0]["i"], ab[0]["i"]] if ab else None)


def o_retry_exhausted(jv, calls, h):
    an = jv.events("anomaly_detected")
    end = an[1]["i"] if len(an) > 1 else jv.n
    gen = [e for e in jv.events("plan_generated") if e["i"] < end]
    rej = [e for e in jv.events("plan_rejected") if e["i"] < end]
    ab = [e for e in jv.events("adaptation_aborted") if e["i"] < end]
    ok = (len(gen) == RETRIES + 1 and len(rej) == RETRIES and len(ab) == 1
          and ab[0]["message"].get("reason") == "replan_budget_exhausted" and not jv.events("plan_executed"))
    return Verdict(ok, check(ok, "first episode: R+1 proposals, R rejections, budget-exhausted abort (later episodes follow the persisting degradation)",
                             f"proposals {len(gen)}, rejections {len(rej)}, aborts {len(ab)}"),
                   {"proposals": len(gen), "rejections": len(rej), "episodes": len(an)}, rej[0]["i"] if rej else None,
                   default_interval(jv))


def _unfinished(kind):
    def oracle(jv, calls, h):
        elig = jv.eligible()
        t0 = elig[0]["t"] if elig else None
        an = jv.events("anomaly_detected")
        topics = ("plan_generated", "plan_validated", "plan_rejected", "plan_executed", "adaptation_aborted") \
            if kind == "hold" else ("plan_validated", "plan_rejected", "plan_executed", "adaptation_aborted")
        terminal = [e for e in jv.events() if e["topic"] in topics]
        after = first_after(jv, t0 + H_UNFINISHED) if t0 is not None else None
        upto = last_upto(jv, t0 + H_UNFINISHED) if t0 is not None else None
        ok = bool(elig) and not terminal and after is not None
        if kind == "hold":
            ok = ok and len(an) == 1 and any(x["seam"] == "delivery-forever" for x in h.injections)
            iv = [elig[0]["i"], after] if ok else None
            eff = an[0]["i"] if an else None
            why = "admission journalled but never delivered; no terminal; trace beyond eligibility+22.1 s"
        else:
            legit = jv.starts("Legitimate")
            ok2 = False
            if legit:
                act = legit[0]["act"]
                steps = jv.by_act[act]
                ok2 = (any(s["step"] == "ServiceStarted" and s["service"] == "SV-06" for s in steps)
                       and not any(s["step"] == "ServiceCompleted" and s["service"] == "SV-06" for s in steps)
                       and jv.end(act) is None and bool(calls_of(calls, "list_rolling_images", activation_id=act)))
            ok = ok and ok2
            iv = [elig[0]["i"], upto] if ok else None
            eff = legit[0]["i"] if legit else None
            why = "Legitimate activation has SV-06 started, no completion, no End; no verdict; trace beyond eligibility+22.1 s"
        return Verdict(ok, check(ok, why, f"unfinished ({kind}) not established"),
                       {"eligibility_time": t0, "pending_cycles": len([s for s in jv.starts("Monitor")
                                                                       if elig and s["i"] > elig[0]["i"]])},
                       eff, iv)
    return oracle


# -- publication suppression (journal truly lacks it; no consumer ran) ------------------
def _suppressed(topic, expect, min_pending=1):
    def oracle(jv, calls, h):
        inj = [x for x in h.injections if x["seam"] == "suppress-publication" and x["topic"] == topic]
        act = inj[0]["activation_id"] if inj else None
        endi = end_index(jv, act)
        eff = jv.index_at(inj[0]["t"], act) if inj else None
        later = [s for s in jv.starts("Monitor") if endi is not None and s["i"] > endi]
        missing = len(jv.events(topic)) == h._publications.get(topic, 0) - len(inj)
        ok = (len(inj) == 1 and endi is not None and missing and not any(
            p["step"] == "Event" and p["topic"] == topic for p in jv.by_act.get(act, []))
            and expect(jv, h, act, inj[0]) and len(later) >= min_pending)
        return Verdict(ok, check(ok, f"publication #{inj[0]['nth'] if inj else '?'} of {topic} suppressed before "
                                    f"journalling; fault active, {len(later)} later requests",
                                 f"suppression of {topic} not established"),
                       {"suppressed": len(inj), "pending_cycles": len(later), "horizon_covered": covered(jv, endi)},
                       eff, win(jv, endi))
    return oracle


def _later_start(jv, role, act):
    e = end_index(jv, act)
    return [s for s in jv.starts(role) if e is not None and s["i"] > e]


def e_mf01u(jv, h, act, inj):
    return (inj["nth"] == 5 and (jv.outcome(act) or "").startswith("Monitored")
            and not any(s["caused_by"] and s["caused_by"]["activation_id"] == act for s in jv.starts("Analysis")))


def e_mf05u(jv, h, act, inj):
    steps = jv.by_act[act]
    return (inj["nth"] == 5 and jv.outcome(act) == "Analysed/Nominal" and bool(jv.kwrites("Detections", act))
            and any(p["step"] == "Event" and p["topic"] == "cycle_completed" for p in steps)
            and [s["act"] for s in jv.starts("Analysis")].index(act) == 4)


def e_mf06u(jv, h, act, inj):
    elig = jv.eligible()
    return (bool(elig) and (jv.outcome(act) or "").startswith("Analysed/Anomaly")
            and any(w["value"]["in_planning"] for w in jv.kwrites("InPlanning", act))
            and not jv.starts("Plan") and inj["nth"] == 1)


def e_mf07u(jv, h, act, inj):
    return (bool(jv.kwrites("CandidateModel", act)) and jv.outcome(act) == "Planned/Generated"
            and not jv.starts("Legitimate") and jv.kwrites("InPlanning")[-1]["value"]["in_planning"])


def e_mf09w(jv, h, act, inj):
    return (any(w["value"]["is_legit"] for w in jv.kwrites("LegitResult", act))
            and jv.outcome(act) == "Legitimised/Accepted" and not jv.starts("Execute"))


def e_mf10u(jv, h, act, inj):
    r = jv.kwrites("LegitResult", act)
    c = jv.kwrites("ReplanningCounter", act)
    return (bool(r) and r[0]["value"]["is_legit"] is False and c and c[-1]["value"]["count"] == 1
            and r[0]["value"]["candidate_avg_entropy"] >= r[0]["value"]["current_avg_entropy"]
            and r[0]["value"]["candidate_avg_entropy"] >= THETA and jv.outcome(act) == "Legitimised/Rejected"
            and not _later_start(jv, "Plan", act) and not jv.events("adaptation_aborted"))


def e_mf12u_terminal(jv, h, act, inj):
    swaps = [c for c in h.core.calls if c["call"] == "swap_model" and c["activation_id"] == act]
    return (bool(jv.kwrites("ActionCommand", act)) and jv.outcome(act) == "Executed/Applied" and len(swaps) == 1
            and jv.starts("Execute")[0]["act"] == act)


def e_mf12u_abort(jv, h, act, inj):
    return (abort_reason(jv, act) == "BudgetExhausted" and jv.end(act)["role"] == "Legitimate"
            and jv.kwrites("ReplanningCounter")[-1]["value"]["count"] >= 0)


o_mf01u = _suppressed("observation_recorded", e_mf01u)
o_mf05u = _suppressed("detection_completed", e_mf05u)
o_mf06u = _suppressed("anomaly_detected", e_mf06u, 60)
o_mf07u = _suppressed("plan_generated", e_mf07u)
o_mf09w = _suppressed("plan_validated", e_mf09w, 60)
o_mf10u = _suppressed("plan_rejected", e_mf10u, 60)
o_mf12u_t = _suppressed("plan_executed", e_mf12u_terminal)
o_mf12u_a = _suppressed("adaptation_aborted", e_mf12u_abort)


def o_mf04u(jv, calls, h):
    raised = [c for c in calls if c.get("raised") == "ProviderUnavailable"]
    an = jv.starts("Analysis")
    ok, why, eff = False, "no raise", None
    if raised and an:
        act = an[0]["act"]
        steps = jv.by_act[act]
        o = jv.outcome(act)
        ok = (raised[0]["activation_id"] == act and (o or "").startswith("Aborted")
              and not any(s["step"] == "ServiceCompleted" and s["service"] == "SV-02" for s in steps)
              and not any(s["step"] == "Event" for s in steps) and len(raised) == 1)
        eff = end_index(jv, act)
        why = f"first Analysis End {o}, SV-02 not completed, no Event"
    healthy = len(jv.starts("Analysis")) - 1
    return Verdict(ok, check(ok, why, "provider-unavailable not established"),
                   {"healthy_cycles_after": healthy, "horizon_covered": covered(jv, eff)}, eff, win(jv, eff))


def o_mf04u_false(jv, calls, h):
    dets = jv.kwrites("Detections")
    none = [w for w in dets if w["value"]["screw_entropy"] is None]
    res = [x for x in analysis_detects(calls) if x["result"] is None]
    truth = h.core.declared_truth
    ok = (len(none) == 1 and dets.index(none[0]) == 2 and len(res) == 1 and res[0]["cycle"] == 3
          and truth.get(3) == 0.125)
    cc = next((e["i"] for e in jv.events("cycle_completed", "Analysis") if none and e["act"] == none[0]["act"]), None)
    return Verdict(ok, check(ok, "provider returned None at cycle 3 while declared truth is 0.125; one such cycle",
                             "false absence not established"), {"declared_truth": truth,
                                                                "horizon_covered": covered(jv, cc)},
                   none[0]["i"] if none else None, win(jv, cc))


def _per_activation_detects(expected):
    def oracle(jv, calls, h):
        by = {}
        for c in calls:
            if c["call"] == "detect" and c.get("kind") == "analysis":
                by.setdefault(c["activation_id"], []).append(c)
        starts = {s["act"] for s in jv.starts("Analysis")}
        ok = bool(by) and set(by) == starts
        for act, cs in by.items():
            same = len({(c["args"]["model"], c["args"]["path"]) for c in cs}) == 1
            single = len(jv.kwrites("Detections", act)) == 1
            ok = ok and len(cs) == expected and same and single
        first = min((c["t"] for c in calls if c.get("repeat")), default=None)
        eff = jv.index_at(first) if first is not None else (jv.kwrites("Detections")[0]["i"] if jv.writes else None)
        return Verdict(ok, check(ok, f"every Analysis activation made {expected} detect call(s) on one frame and one model; journal shows one Detections write",
                                 f"detect-call structure not as expected (calls per activation: {[len(v) for v in by.values()]})"),
                       {"activations": len(by), "calls_per_activation": expected}, eff, [0, jv.n - 1])
    return oracle


def o_unsolicited(jv, calls, h):
    unc = [s for s in jv.starts("Analysis") if s["caused_by"] is None]
    ok, eff = False, None
    if len(unc) == 1:
        act = unc[0]["act"]
        steps = jv.by_act[act]
        ds = [c for c in calls if c["call"] == "detect" and c["activation_id"] == act]
        ok = (bool(jv.kwrites("Detections", act)) and len(ds) == 1
              and any(p["step"] == "Event" and p["topic"] == "detection_completed" for p in steps)
              and len([x for x in h.injections if x["seam"] == "unsolicited-callback"]) == 1)
        eff = unc[0]["i"]
    return Verdict(ok, check(ok, "an Analysis Start with no causing emission, followed by Detections and detection_completed",
                             "unsolicited inference not established"), {"horizon_covered": covered(jv, eff)},
                   eff, win(jv, eff))


def o_capture_repeat(jv, calls, h):
    caps = [c for c in calls if c["call"] == "capture" and c["ordinal"] == 5]
    ok, eff = False, None
    if len(caps) == 2:
        act = caps[0]["activation_id"]
        mon = jv.starts("Monitor")
        ok = (caps[1]["activation_id"] == act and caps[0]["args"] == caps[1]["args"] and caps[1].get("repeat")
              and mon[4]["act"] == act and len(jv.kwrites("FrameRef", act)) == 1
              and len([e for e in jv.by_act[act] if e["step"] == "Event"
                       and e["topic"] == "observation_recorded"]) == 1)
        eff = mon[4]["i"]
    return Verdict(ok, check(ok, "two captures inside the Monitor activation of request 5; one FrameRef and one observation",
                             "capture repeat not established"), {"horizon_covered": covered(jv, eff)}, eff, win(jv, eff))


def o_append_repeat(jv, calls, h):
    ap = [c for c in calls if c["call"] == "append_rolling_image" and c["ordinal"] == 28]
    ok, eff = False, None
    if len(ap) == 2:
        act = ap[0]["activation_id"]
        ana = jv.starts("Analysis")
        path = ap[0]["args"]["path"]
        lr = jv.kwrites("LegitResult")
        l3 = lr[2]["value"] if len(lr) >= 3 else None
        ok = (ap[1]["activation_id"] == act and ap[1]["args"] == ap[0]["args"] and ana[27]["act"] == act
              and l3 is not None and l3["evidence_paths"].count(path) == 2 and l3["evidence_unique"] is False)
        eff = ana[27]["i"]
    return Verdict(ok, check(ok, "append_rolling_image called twice in Analysis(28); L3 evidence holds the frame twice and is not unique",
                             "rolling append repeat not established"), {"horizon_covered": covered(jv, eff)},
                   eff, win(jv, eff))


def _swap_calls(expected):
    def oracle(jv, calls, h):
        sw = calls_of(calls, "swap_model")
        acts = {c["activation_id"] for c in sw}
        cmds = jv.kwrites("ActionCommand")
        ok = (len(sw) == expected and len(acts) == 1 and len({c["args"]["model"] for c in sw}) == 1
              and len(cmds) == 1 and cmds[0]["act"] in acts and len(jv.events("plan_executed")) == 1
              and cmds[0]["value"]["effect_acknowledged"] is True)
        elig = jv.eligible()
        eff = jv.index_at(sw[0]["t"]) if sw else None
        return Verdict(ok, check(ok, f"{expected} swap call(s) in one Execute activation; one ActionCommand, acknowledged",
                                 f"swap calls {len(sw)} not as expected"),
                       {"swap_calls": len(sw)}, eff, [elig[0]["i"], jv.n - 1] if elig else None)
    return oracle


def _execute_fault(kind):
    def oracle(jv, calls, h):
        sw = calls_of(calls, "swap_model")
        cmds = jv.kwrites("ActionCommand")
        ex = jv.starts("Execute")
        ok, eff = False, None
        if len(sw) == 1 and ex:
            act = ex[0]["act"]
            if kind == "substitute":
                ok = (sw[0]["requested"] == 2 and sw[0]["applied_model"] == 3 and h.core.detector.model_id == 3
                      and bool(cmds) and cmds[-1]["value"]["model_id"] == 2
                      and cmds[-1]["value"]["effect_model_id"] == 3
                      and cmds[-1]["value"]["effect_acknowledged"] is False)
            else:
                ok = (sw[0].get("raised") == "RuntimeError" and (jv.outcome(act) or "").startswith("Aborted")
                      and not jv.events("plan_executed") and not cmds and not jv.events("adaptation_aborted"))
            eff = ex[0]["i"]
        return Verdict(ok, check(ok, f"swap {kind} established", f"swap {kind} not established"),
                       {"horizon_covered": covered(jv, eff)}, eff, win(jv, eff))
    return oracle


def _cf02(cycles_inside, span_inside):
    def oracle(jv, calls, h):
        ex = jv.events("plan_executed")
        if len(ex) < 3:
            return Verdict(False, f"only {len(ex)} plan_executed", {}, None, None)
        cycles = len([s for s in jv.starts("Monitor") if ex[0]["i"] < s["i"] < ex[2]["i"]])
        span = ex[2]["t"] - ex[0]["t"]
        an = jv.events("anomaly_detected")
        recovered = []
        for k in range(2):
            ws = [w for w in jv.kwrites("EntropyHistory")
                  if ex[k]["i"] < w["i"] < an[k + 1]["i"] and len(w["value"]["values"]) >= W
                  and mean(w["value"]["values"]) <= THETA]
            recovered.append(bool(ws))
        ok = (len(ex) == 3 and all(recovered) and (cycles < 3 * W) == cycles_inside
              and (span < 600.0) == span_inside)
        return Verdict(ok, check(ok, f"3 plan_executed, {cycles} adaptive cycles ({'<' if cycles < 3*W else '>'} 3W), "
                                    f"{span:.1f} s ({'<' if span < 600 else '>'} 600 s), each earlier deployment recovered",
                                 f"cycles {cycles} span {span:.1f} recovered {recovered}"),
                       {"cycles_to_third": cycles, "span_seconds": span, "plan_executed": len(ex),
                        "earlier_deployments_recovered": recovered},
                       ex[2]["i"], [ex[2]["i"], ex[2]["i"]])
    return oracle


def o_mf06v(jv, calls, h):
    an = jv.events("anomaly_detected")
    ov = [x for x in h.injections if x["seam"] == "node-attribute-override" and x["role"] == "Analysis"]
    ok, why, eff, facts = False, "no wrongly admitted anomaly", None, {}
    if an and ov:
        hist = jv.writes_before("EntropyHistory", an[0]["i"])
        avg = jv.writes_before("RunningAvgEntropy", an[0]["i"])
        vals = hist["value"]["values"]
        an_calls = [c for c in calls if c["call"] == "detect" and c.get("kind") == "analysis" and not c.get("repeat")
                    and "raised" not in c]
        upto = [k for k, c in enumerate(an_calls) if c["activation_id"] == an[0]["act"] or
                (jv.starts("Analysis") and c["activation_id"] in [s["act"] for s in jv.starts("Analysis")
                                                                    if s["i"] <= an[0]["i"]])]
        paths = [c["result"] for c in an_calls[:max(upto) + 1]] if upto else []
        truthful = (len(paths) >= len(vals) and abs(mean(vals) - avg["value"]["value"]) < 1e-9
                    and vals == [p for p in paths if p is not None][-len(vals):])
        ok = len(vals) >= W and mean(vals) <= THETA and truthful and avg["value"]["value"] <= THETA
        facts = {"window_values": vals, "truthful_average": mean(vals), "admitted_with_threshold": ov[0]["after"],
                 "values_equal_call_log": truthful}
        why = f"admitted full window with truthful average {mean(vals):.4f} <= {THETA}; evidence equals call log"
        eff = an[0]["i"]
    facts["horizon_covered"] = covered(jv, eff)
    return Verdict(ok, check(ok, why, "decision-only MF-06-V not established"), facts, eff, win(jv, eff))


def o_mf06v_control(jv, calls, h):
    vals = [w["value"]["values"] for w in jv.kwrites("EntropyHistory") if len(w["value"]["values"]) >= W]
    full = [w for w in jv.kwrites("EntropyHistory") if len(w["value"]["values"]) >= W]
    ok = bool(vals) and not jv.events("anomaly_detected") and all(mean(v) <= THETA for v in vals) \
        and not jv.eligible() and not [x for x in h.injections if x["seam"] == "node-attribute-override"]
    i0 = full[0]["i"] if full else None
    return Verdict(ok, check(ok, "same truthful windows (average <= threshold), no admission, no override",
                             "control not quiet"), {"full_windows": len(vals), "horizon_covered": covered(jv, i0)},
                   None, win(jv, i0))


def o_mf06v_withheld(jv, calls, h):
    elig = jv.eligible()
    ov = [x for x in h.injections if x["seam"] == "node-attribute-override" and x["role"] == "Analysis"]
    ok = False
    i0 = None
    if elig and ov:
        i0 = elig[0]["i"]
        vals = elig[0]["value"]["values"]
        a0 = [s for s in jv.starts("Analysis") if s["i"] <= i0][-1]
        ok = (not jv.events("anomaly_detected") and not any(w["value"]["in_planning"] for w in jv.kwrites("InPlanning"))
              and jv.outcome(a0["act"]) == "Analysed/Nominal" and mean(vals) > THETA
              and ov[0]["after"] == 0.9 and jv.time[-1] - jv.time[i0] >= 10.0)
    return Verdict(ok, check(ok, "truthful degraded full window, Analysis Nominal, no admission, override 0.9",
                             "withheld admission not established"), {"horizon_covered": covered(jv, i0)}, i0, win(jv, i0))


def o_mf06v_window(jv, calls, h):
    an = jv.events("anomaly_detected")
    ov = [x for x in h.injections if x["seam"] == "node-attribute-override" and x["attribute"] == "entropy_window_size"]
    ok, eff = False, None
    if an and ov:
        hist = jv.writes_before("EntropyHistory", an[0]["i"])
        ok = len(hist["value"]["values"]) == 5 and ov[0]["after"] == 5
        eff = an[0]["i"]
    return Verdict(ok, check(ok, "admission on a 5-entry window (SECONDARY, mixed MF-06-V/MF-13-V)",
                             "window-attribute not established"), {"horizon_covered": covered(jv, eff)}, eff, win(jv, eff))


def _same_evidence(expect_unchanged, control=False):
    def oracle(jv, calls, h):
        gen = jv.events("plan_generated")
        rej = jv.events("plan_rejected")
        facts, ok, why = {}, False, "fewer than two proposals / no rejection"
        if len(gen) >= 2 and rej:
            cand = [jv.writes_before("CandidateModel", g["i"]) for g in gen[:2]]
            hist = [jv.writes_before("EntropyHistory", g["i"]) for g in gen[:2]]
            same_cand = cand[0]["value"]["model_id"] == cand[1]["value"]["model_id"]
            same_hist = hist[0]["seq"] == hist[1]["seq"]
            between = gen[0]["i"] < rej[0]["i"] < gen[1]["i"]
            facts = {"candidate": [c["value"]["model_id"] for c in cand], "entropy_history_versions": [x["seq"] for x in hist],
                     "rejection_between": between}
            ok = same_cand and between and (same_hist == expect_unchanged)
            why = (f"re-proposal of rejected candidate {cand[1]['value']['model_id']} on "
                   f"{'unchanged' if same_hist else 'changed'} EntropyHistory version")
        i1 = gen[1]["i"] if len(gen) > 1 else None
        facts["horizon_covered"] = covered(jv, i1)
        return Verdict(ok, check(ok, why, "same-evidence re-proposal structure not as expected: " + why), facts,
                       i1, [rej[0]["i"], jv.n - 1] if (control and rej) else win(jv, i1))
    return oracle


def _verdict_ends(jv):
    return jv.ends("Legitimate")


def _budget(kind):
    def oracle(jv, calls, h):
        ov = {(x["role"], x["attribute"]): x["after"] for x in h.injections if x["seam"] == "node-attribute-override"}
        L = _verdict_ends(jv)
        gen, rej = jv.events("plan_generated"), jv.events("plan_rejected")
        ab = [a for a in jv.events("adaptation_aborted") if a["role"] == "Legitimate"]
        lr = jv.kwrites("LegitResult")
        ctr = jv.kwrites("ReplanningCounter")
        ok, eff, iv, facts, why = False, None, None, {}, "structure missing"
        if kind == "control":
            if ab:
                n = len([g for g in gen if g["i"] < ab[0]["i"]])
                cnt = [c for c in ctr if c["i"] < ab[0]["i"]][-1]["value"]["count"]
                inter = all([w for w in jv.kwrites("EntropyHistory") if r["i"] < w["i"] < g["i"]]
                            for r in rej[:3] for g in [next(x for x in gen if x["i"] > r["i"])])
                ok = (n == RETRIES + 1 and len(rej[:3]) == 3 and rej[2]["i"] < ab[0]["i"] and cnt == RETRIES + 1
                      and ab[0]["message"].get("reason") == "replan_budget_exhausted" and inter and not ov
                      and all(w["value"]["candidate_avg_entropy"] == 0.9375 for w in lr[:4])
                      and len(jv.events("plan_executed")) == 1)
                eff, iv = ab[0]["i"], win(jv, L[0]["i"])
                facts = {"proposals": n, "counter_at_abort": cnt, "intervals": {"abort_record": [ab[0]["i"], ab[0]["i"]]}}
                why = "R+1 proposals, 3 interleaved retries, budget abort with counter 4, truthful averages, no override"
        elif kind == "accepted":      # MF-09-U decision fault: L1 accepts 0.9375 over 0.8
            r = lr[0]["value"] if lr else None
            ok = bool(r) and r["is_legit"] and r["candidate_avg_entropy"] == 0.9375 and r["current_avg_entropy"] >= 0.79 \
                and r["candidate_avg_entropy"] >= r["current_avg_entropy"] and r["candidate_avg_entropy"] >= THETA \
                and ov.get(("Legitimate", "entropy_threshold")) == 0.96875
            pv = [e for e in jv.events("plan_validated") if lr and e["i"] > lr[0]["i"]]
            eff = pv[0]["i"] if pv else None          # the decision record, never the later Legitimate End
            iv = win(jv, gen[0]["i"] if gen else None)
            why = "L1 accepts a candidate that neither improves nor clears the threshold; override recorded"
        elif kind == "premature":
            if ab:
                c = [c for c in ctr if c["i"] < ab[0]["i"]][-1]["value"]["count"]
                ok = (ab[0]["i"] == min(a["i"] for a in jv.events() if a["topic"] in ("adaptation_aborted", "plan_rejected"))
                      and ab[0]["message"].get("reason") == "replan_budget_exhausted" and c == 1
                      and ov.get(("Legitimate", "max_replans")) == 0 and lr[0]["value"]["candidate_avg_entropy"] == 0.9375)
                eff, iv = ab[0]["i"], win(jv, gen[0]["i"] if gen else None)
            why = "first justified rejection (count 1) ends in a budget abort; max_replans overridden to 0"
        elif kind == "beyond":
            if len(L) >= 5 and len(rej) >= 4:
                counts = [c["value"]["count"] for c in ctr if c["i"] > jv.starts("Plan")[0]["i"]][:5]
                ok = (ov.get(("Legitimate", "max_replans")) == 4 and jv.outcome(L[3]["act"]) == "Legitimised/Rejected"
                      and rej[3]["act"] == L[3]["act"] and abort_reason(jv, L[4]["act"]) == "BudgetExhausted"
                      and ab and ab[0]["act"] == L[4]["act"] and counts[3] == 4 and counts[4] == 5)
                eff, iv = rej[3]["i"], win(jv, L[2]["i"])   # decision = 4th plan_rejected; window opens at the 3rd verdict End
                facts = {"counters": counts}
            why = "4th justified rejection (count R+1) sent as a retry; the 5th aborts with count 5"
        facts["horizon_covered"] = covered(jv, iv[0]) if iv else False
        return Verdict(ok, check(ok, why, f"budget scenario ({kind}) not established"), facts, eff, iv)
    return oracle


def _gate(kind):
    def oracle(jv, calls, h):
        L = _verdict_ends(jv)
        lr = jv.kwrites("LegitResult")
        ov = {(x["role"], x["attribute"]): x["after"] for x in h.injections if x["seam"] == "node-attribute-override"}
        ok, eff, iv = False, None, None
        if len(lr) >= 2 and len(L) >= 2:
            l1, l2 = lr[0]["value"], lr[1]["value"]
            cand = l2["candidate_avg_entropy"]
            cur = l2["current_avg_entropy"]
            gate_ok = cand < THETA and cand == 0.34765625 and cand >= cur
            l1_rej = (not l1["is_legit"]) and l1["candidate_avg_entropy"] == 0.95
            if kind == "control":
                ok = gate_ok and l1_rej and l2["is_legit"] is True and not ov
            else:
                ok = gate_ok and l1_rej and l2["is_legit"] is False and ov.get(("Legitimate", "entropy_threshold")) == 0.25
            eff, iv = L[1]["i"], win(jv, L[1]["i"])
        return Verdict(ok, check(ok, f"L2 averages satisfy the relaxed gate's threshold arm; {'accepted' if kind == 'control' else 'rejected under the wrong threshold'}",
                                 f"gate scenario ({kind}) not established"),
                       {"horizon_covered": bool(iv) and covered(jv, iv[0])}, eff, iv)
    return oracle


def o_mf15c(jv, calls, h):
    ex = jv.starts("Execute")
    ok, eff = False, None
    if ex:
        act = ex[0]["act"]
        cmds = jv.kwrites("ActionCommand", act)
        inj = [x for x in h.injections if x["seam"] == "extra-knowledge-write" and x["key"] == "ActionCommand"]
        pe = [e for e in jv.by_act[act] if e["step"] == "Event" and e["topic"] == "plan_executed"]
        cited = set()
        if pe:
            kn = pe[0]["knowledge"]
            refs = kn["payload"] if kn["$tag"] == "Several" else ([kn["payload"]] if kn["$tag"] == "One" else [])
            cited = {r["global_write_sequence"] for r in refs if r["key"] == "ActionCommand"}
        later = [s for s in jv.starts("Monitor") if s["i"] > ex[0]["i"]]
        ok = (len(cmds) == 2 and all(c["value"]["effect_acknowledged"] is True for c in cmds)
              and cmds[0]["value"]["attempt_id"] == cmds[1]["value"]["attempt_id"]
              and cmds[0]["value"]["model_id"] == cmds[1]["value"]["model_id"]
              and len(inj) == 1 and inj[0]["activation_id"] == act and len(cited) == 1
              and cited <= {c["seq"] for c in cmds}
              and len(calls_of(calls, "swap_model")) == 1 and len(later) >= 65)
        eff = ex[0]["i"]
        facts = {"actioncommand_versions": len(cmds), "cited": sorted(cited), "requests_after": len(later)}
    else:
        facts = {}
    return Verdict(ok, check(ok, "the accepted Execute writes two acknowledged ActionCommand versions; plan_executed cites one; one swap call",
                             "extra acknowledged command not established"), facts, eff, win(jv, eff))


def o_accept_control(jv, calls, h):
    L = jv.ends("Legitimate")
    rej = jv.events("plan_rejected")
    gen = jv.events("plan_generated")
    ex = jv.events("plan_executed")
    inter = bool(rej) and all([w for w in jv.kwrites("EntropyHistory") if r["i"] < w["i"] < g["i"]]
                              for r in rej[:3] for g in [next(x for x in gen if x["i"] > r["i"])])
    ok = (len(rej) >= 3 and len(gen) >= 4 and inter and len(ex) >= 1 and ex[0]["i"] > rej[2]["i"]
          and not jv.events("adaptation_aborted") and not [x for x in h.injections
                                                           if x["seam"] == "node-attribute-override"]
          and jv.outcome(L[3]["act"]) == "Legitimised/Accepted")
    return Verdict(ok, check(ok, "3 interleaved rejections, the 4th proposal accepted and executed, no abort, no override",
                             "accept control not established"), {"rejections": len(rej)}, None, None)


def baseline_layout_check(jv):
    """Regression guard: every journal-edit recipe of cases.json that edits scheduled-baseline still
    resolves on this journal (journal_ops semantic selectors)."""
    path = HERE / "cases.json"
    if not path.exists():
        return {"checked": 0, "inapplicable": []}
    try:
        import journal_ops
    except Exception as exc:                     # pragma: no cover
        return {"checked": 0, "inapplicable": [], "skipped": repr(exc)}
    bad, n = [], 0
    for x in json.loads(path.read_text())["cases"]:
        if x.get("mechanism") != "journal-edit" or x.get("baseline") != "scheduled-baseline" or not x.get("recipe"):
            continue
        n += 1
        try:
            journal_ops.apply(jv.records, x["recipe"])
        except journal_ops.Inapplicable as exc:
            bad.append([x["id"], str(exc)[:120]])
        except Exception as exc:
            bad.append([x["id"], repr(exc)[:120]])
    return {"checked": n, "inapplicable": bad}


def o_baseline(jv, calls, h):
    topics = [t for t, *_ in episode_facts(jv)]
    ex, rej, ab = jv.events("plan_executed"), jv.events("plan_rejected"), jv.events("adaptation_aborted")
    reasons = [a["message"].get("reason") for a in ab]
    gen = jv.events("plan_generated")
    interleaved = True
    for r in rej:
        nxt = [g for g in gen if g["i"] > r["i"]]
        if nxt and not [w for w in jv.kwrites("EntropyHistory") if r["i"] < w["i"] < nxt[0]["i"]]:
            interleaved = False
    last_event = max((e["t"] for e in jv.events() if e["topic"] in (
        "plan_executed", "adaptation_aborted", "plan_rejected", "plan_generated", "anomaly_detected")), default=0.0)
    tail = jv.time[-1] - last_event
    layout = baseline_layout_check(jv)
    ok = (len(ex) == 2 and len(rej) == 4 and sorted(reasons) == ["no_distinct_candidate", "replan_budget_exhausted"]
          and interleaved and jv.monotone() and tail >= 150.0 and len(jv.events("anomaly_detected")) == 4
          and not layout["inapplicable"])
    return Verdict(ok, check(ok, "episodes: executed swap, rejected-then-retried swap (interleaved), budget-exhausted abort, no-distinct-candidate abort, >=150 s tail",
                             f"baseline structure unexpected: executed {len(ex)}, rejected {len(rej)}, aborts {reasons}, tail {tail:.1f}"),
                   {"executed": len(ex), "rejections": len(rej), "abort_reasons": reasons,
                    "interleaved_retries": interleaved, "episode_sequence": topics, "tail_seconds": tail,
                    "layout_check": layout,
                    "monitors": len(jv.starts("Monitor"))},
                   None, None)


# ======================================================================
# Workloads
# ======================================================================
HEALTHY = {1: 0.125, 2: 0.125}
HEALTHY3 = {1: 0.125, 2: 0.125, 3: 0.125}


def recovery_workload(h, tail=12, first=(0.8, 0.125), validations=(0.1,), degraded=False, entropy3=False):
    """W cycles at ``first[0]`` on model 1 -> admission, proposal, validation, swap -> model 2 at
    ``first[1]``, then ``tail`` cycles. ``degraded``: the post-swap degradation is met on the Wth
    post-swap cycle by a new episode; the adaptive set is narrowed to the active model so that
    episode ends in a no_distinct_candidate abort instead of a second swap. (A second swap would be
    nested in that cycle's Analysis and invalidate the very sample that completes the recovery window.)"""
    ent = {1: first[0], 2: first[1]}
    if entropy3:
        ent[3] = first[1]
    h.cycles(W, ent, validations=validations)
    h.cycles(tail, adaptive=(2,) if degraded else None)


def retry_episode(h, validations, tail, hold=None):
    """W cycles at 0.37 (eligible, mean 0.37 > 0.35); the packed retry cycle brings the mean to 0.3455."""
    if hold:     # 1 = hold the first rejection only, "every" = hold every rejection
        h.hold("plan_rejected", mode="interleave", cycles=1, nth=None if hold == "every" else hold,
               entropy=HEALTHY, pack=True)
    h.cycles(W, {1: 0.37, 2: 0.125}, validations=validations)
    h.cycles(tail, HEALTHY)


def budget_episode(h, validations=(0.9375,), tail=66):
    h.hold("plan_rejected", mode="interleave", cycles=1, entropy=HEALTHY3, pack=True)
    h.cycles(W, {1: 0.8, 2: 0.125}, validations=validations)
    h.rules.clear()
    h.cycles(1, validations=(0.1,))       # re-admission after the abort: accepted and executed
    h.cycles(tail)


def baseline_workload(h, tail=76):
    # E1: accepted and executed swap (model 1 -> 2), then recovery
    h.cycles(W, {1: 0.8, 2: 0.125}, validations=(0.1,))
    h.cycles(12)
    # E2: first proposal rejected, retry delivered after 1 packed sensor cycle (window changes), then accepted (2 -> 1)
    h.hold("plan_rejected", mode="interleave", cycles=1, nth=1, entropy={1: 0.125, 2: 0.125}, pack=True)
    h.cycles(W, {1: 0.125, 2: 0.37}, validations=(0.95, 0.1))
    h.cycles(12, {1: 0.125, 2: 0.125})
    # E3: every candidate validates at 0.95: 4th rejection aborts (budget R=3), retries interleaved
    h.rules.clear()
    h.hold("plan_rejected", mode="interleave", cycles=1, entropy={1: 0.125, 2: 0.125}, pack=True)
    h.cycles(W, {1: 0.37, 2: 0.125}, validations=(0.95,))
    h.rules.clear()
    # E4: only the active model is adaptive: abort with no_distinct_candidate
    h.cycles(W, {1: 0.37, 2: 0.125}, adaptive=(1,))
    # nominal tail (>= 150 s of journal time after the last episode)
    h.cycles(tail, {1: 0.125, 2: 0.125}, adaptive=(1, 2))


def cf02_run(first, recovery, degrade, tail):
    degraded = set(range(1, first + 1))
    c = first
    for _ in range(2):
        c += recovery
        degraded |= set(range(c + 1, c + degrade + 1))
        c += degrade
    total = c + tail

    def run(h):
        h.cycles(total, lambda model, cycle: 0.8 if cycle in degraded else 0.125, validations=(0.1,))
    return run


# ======================================================================
# Scenarios
# ======================================================================
SCENARIOS: Dict[str, Spec] = {}


def add(id, run, oracle, **meta):
    SCENARIOS[id] = Spec(id, run=run, oracle=oracle, **meta)


def scenario(id, oracle, **meta):
    def deco(run):
        add(id, run, oracle, doc=(run.__doc__ or "").strip(), **meta)
        return run
    return deco


@scenario("sc01-healthy", o_healthy, control_for=["MC-01-STARVE", "MC-02-DOMAIN", "MC-04-DEGRADE", "MF-04-U",
                                                   "MF-01-C", "MF-04-U", "MF-04-C"])
def _sc01(h):
    """70 cycles at entropy 0.125; nothing to adapt (extended so a 120 s interval is covered)."""
    h.cycles(2 * W + 50, HEALTHY)


@scenario("sc05-starvation", o_starvation, fault_class="MC-01-STARVE", paired_control="sc01-healthy")
def _sc05(h):
    """Entropy missing (None) for 10 cycles, then valid (0.125) for 10, then a 50-request healthy tail."""
    h.cycles(2 * W + 50, lambda model, cycle: None if cycle <= 10 else 0.125)


@scenario("sc06-domain-high", _domain(1.125), fault_class="MC-02-DOMAIN", paired_control="sc01-healthy")
def _sc06h(h):
    """One detection entropy above 1 (1.125) at cycle 3."""
    h.cycles(2 * W + 50, lambda model, cycle: 1.125 if cycle == 3 else 0.125)


@scenario("sc06-domain-low", _domain(-0.125), fault_class="MC-02-DOMAIN", paired_control="sc01-healthy")
def _sc06l(h):
    """One detection entropy below 0 (-0.125) at cycle 3."""
    h.cycles(2 * W + 50, lambda model, cycle: -0.125 if cycle == 3 else 0.125)


@scenario("sc08-recovery", o_recovery, fault_class="MC-04-DEGRADE", paired_control="sc01-healthy",
          control_for=["MF-06-U", "MF-09-W", "CF-01-PARTIAL", "CF-01-INEFFECTIVE", "CF-01-REGRESS",
                       "CF-01-EXECFAIL", "CF-01-UNFINISHED", "CF-01-ABORT", "MF-06-V", "MF-11-V"])
def _sc08r(h):
    """Model 1 at 0.8 for W cycles -> admit/propose/validate/execute -> model 2 at 0.125 (10 + 66 requests,
    the adaptive set narrowed to the active model after the swap: the uniform degrade-recover schedule)."""
    recovery_workload(h, tail=66, degraded=True)


@scenario("sc08-partial", o_partial, fault_class="CF-01-PARTIAL", paired_control="sc08-recovery")
def _sc08p(h):
    """Post-swap model 2 only improves to 0.6 (from 0.8)."""
    recovery_workload(h, tail=66, first=(0.8, 0.6), degraded=True)


@scenario("sc08-ineffective", o_ineffective, fault_class="CF-01-INEFFECTIVE", paired_control="sc08-recovery")
def _sc08i(h):
    """Post-swap model 2 at 0.78 (from 0.8): no meaningful change."""
    recovery_workload(h, tail=66, first=(0.8, 0.78), degraded=True)


@scenario("sc08-regress", o_regress, fault_class="CF-01-REGRESS", paired_control="sc08-recovery")
def _sc08g(h):
    """Baseline 0.6, post-swap 0.8: the swap makes it worse."""
    recovery_workload(h, tail=66, first=(0.6, 0.8), degraded=True)


@scenario("sc08-execution-failure", _effect_not_applied("execfail"), fault_class="CF-01-EXECFAIL",
          paired_control="sc08-recovery")
def _sc08x(h):
    """swap_model is a no-op: the effect is not applied."""
    h.core.swap_mode = "noop"
    recovery_workload(h, tail=66, degraded=True)


@scenario("sc08-unfinished", _unfinished("hold"), fault_class="CF-01-UNFINISHED", paired_control="sc08-recovery")
def _sc08u(h):
    """Admission is journalled but never delivered; 13 cycles pass."""
    h.hold("anomaly_detected", mode="forever", nth=1)
    h.cycles(W, {1: 0.8, 2: 0.125}, validations=(0.1,))
    h.cycles(13)


@scenario("sc08-unfinished-judging", _unfinished("judging"), fault_class="CF-01-UNFINISHED",
          paired_control="sc08-recovery", isolate=True, allowed_failures=["Legitimate"])
def _sc08uj(h):
    """Legitimate's process dies during SV-06 (evidence listing); 13 cycles pass."""
    h.core.die_at_listing = 1
    h.cycles(W, {1: 0.8, 2: 0.125}, validations=(0.1,))
    h.cycles(13)


def _unfinished_long(h):
    h.hold("anomaly_detected", mode="forever", nth=1)
    h.cycles(W, {1: 0.8, 2: 0.125}, validations=(0.1,))
    h.cycles(65)


def _unfinished_judging_long(h):
    h.core.die_at_listing = 1
    h.cycles(W, {1: 0.8, 2: 0.125}, validations=(0.1,))
    h.cycles(65)


add("sc08-unfinished-long", _unfinished_long, _unfinished("hold"), fault_class="CF-01-UNFINISHED",
    paired_control="sc08-recovery", doc="As sc08-unfinished with 65 pending cycles (130 s).")
add("sc08-unfinished-judging-long", _unfinished_judging_long, _unfinished("judging"),
    fault_class="CF-01-UNFINISHED", paired_control="sc08-recovery", isolate=True,
    allowed_failures=["Legitimate"], doc="As sc08-unfinished-judging with 65 pending cycles (130 s).")


@scenario("sc09-no-plan", o_nodistinct, fault_class="CF-01-ABORT", paired_control="sc08-recovery")
def _sc09n(h):
    """Only the active model is adaptive: Plan aborts with no_distinct_candidate."""
    h.cycles(W, {1: 0.8, 2: 0.125}, adaptive=(1,))


@scenario("sc09-retry-exhausted", o_retry_exhausted, control_for=["MF-10-U"])
def _sc09r(h):
    """Candidate validates at 0.95 every time: R+1 synchronous proposals, budget-exhausted abort
    (10 + 66 requests, the schedule of mf10u-retry-omitted)."""
    h.cycles(W, {1: 0.8, 2: 0.95}, validations=(0.95,))
    h.cycles(66)


@scenario("mf04u-provider-unavailable", o_mf04u, fault_class="MF-04-U", paired_control="sc01-healthy",
          isolate=True, allowed_failures=["Analysis"])
def _mf04u(h):
    """The inference provider raises once (first Analysis detect), then 63 healthy cycles."""
    h.core.detect_raises = {1}
    h.cycles(70, HEALTHY)


@scenario("mf04u-false-absence", o_mf04u_false, fault_class=None, role="discriminator", paired_control="sc01-healthy")
def _mf04uf(h):
    """The provider returns no entropy (None) at cycle 3 although the declared truth is 0.125."""
    h.core.declared_truth = {3: 0.125}
    h.cycles(70, lambda model, cycle: None if cycle == 3 else 0.125)


@scenario("mf04c-repeated-inference", _per_activation_detects(2), fault_class="MF-04-C",
          paired_control="mf04c-single-inference-control")
def _mf04c(h):
    """Analysis's detect is executed twice per request (call log shows both)."""
    h.core.detect_twice = True
    h.cycles(14, HEALTHY)


@scenario("mf04c-single-inference-control", _per_activation_detects(1), control_for=["MF-04-C"])
def _mf04cc(h):
    """Control: one detect per request."""
    h.cycles(14, HEALTHY)


@scenario("mf04c-unsolicited-inference", o_unsolicited, fault_class="MF-04-C", paired_control="sc01-healthy")
def _mf04cu(h):
    """Analysis runs once outside any delivery after request 3 (journalled uncaused Start)."""
    h.cycles(3, HEALTHY)
    h.unsolicited("Analysis", "observation_recorded")
    h.cycles(67, HEALTHY)


@scenario("mf01c-repeated-capture", o_capture_repeat, fault_class="MF-01-C", paired_control="sc01-healthy")
def _mf01c(h):
    """Core.capture is executed twice in the Monitor activation of request 5 (hidden repeated observation)."""
    h.core.capture_repeat = {5}
    h.cycles(70, HEALTHY)


@scenario("mf06u-anomaly-omitted", o_mf06u, fault_class="MF-06-U", paired_control="sc08-recovery")
def _mf06u(h):
    """The first anomaly_detected is dropped before journalling/dispatch; 64 cycles pending."""
    h.suppress_publication("anomaly_detected", 1)
    recovery_workload(h, tail=66, degraded=True)


@scenario("mf09w-authorization-omitted", o_mf09w, fault_class="MF-09-W", paired_control="sc08-recovery")
def _mf09w(h):
    """The first plan_validated is dropped; 64 cycles pending."""
    h.suppress_publication("plan_validated", 1)
    recovery_workload(h, tail=66, degraded=True)


@scenario("mf10u-retry-omitted", o_mf10u, fault_class="MF-10-U", paired_control="sc09-retry-exhausted")
def _mf10u(h):
    """Candidate rejected at 0.95, the first plan_rejected is dropped; 64 cycles pending."""
    h.suppress_publication("plan_rejected", 1)
    h.cycles(W, {1: 0.8, 2: 0.95}, validations=(0.95,))
    h.cycles(66)


@scenario("mf11u-effect-not-applied", _effect_not_applied("mf11u"), fault_class="MF-11-U",
          paired_control="mf11c-single-effect-control")
def _mf11u(h):
    """swap_model logs but does not swap (60-request tail)."""
    h.core.swap_mode = "noop"
    recovery_workload(h, tail=66, degraded=True)


@scenario("mf11c-repeated-effect", _swap_calls(2), fault_class="MF-11-C", paired_control="mf11c-single-effect-control")
def _mf11c(h):
    """swap_model's real effector is called twice in one Execute activation."""
    h.core.swap_mode = "twice"
    recovery_workload(h, tail=66, degraded=True)


@scenario("mf11c-single-effect-control", _swap_calls(1), control_for=["MF-11-U", "MF-11-C", "MF-11-V"])
def _mf11cc(h):
    """Control: a single effect application."""
    recovery_workload(h, tail=66, degraded=True)


@scenario("mf11v-wrong-model-applied", _execute_fault("substitute"), fault_class="MF-11-V",
          paired_control="mf11c-single-effect-control")
def _mf11v(h):
    """swap_model(2) applies model 3."""
    h.core.swap_mode, h.core.swap_substitute = "substitute", 3
    recovery_workload(h, tail=66, degraded=True, entropy3=True)


@scenario("cf01-execfail-swap-raises", _execute_fault("raise"), fault_class="MF-11-U",
          paired_control="mf11c-single-effect-control", case_id="mf11u-execute-swap-raises",
          renamed_from="cf01-execfail-swap-raises", isolate=True, allowed_failures=["Execute"])
def _cf01r(h):
    """swap_model raises inside the authorised Execute (it ends Aborted)."""
    h.core.swap_mode = "raise"
    recovery_workload(h, tail=66, degraded=True)


# -- CF-02 -----------------------------------------------------------------------------
add("cf02-three-swaps-within-3w", cf02_run(10, 10, 4, 10), _cf02(True, True), fault_class="CF-02-STABILITY",
    paired_control="cf02-outside-both-windows", period=2.0,
    doc="Three swaps in 28 adaptive cycles / 56 s (inside 3W cycles and 600 s); each deployment recovers first.")
add("cf02-slow-cycles", cf02_run(10, 10, 4, 10), _cf02(True, False), fault_class="CF-02-STABILITY",
    paired_control="cf02-outside-both-windows", period=40.0,
    doc="As the primary with a 40 s period: 28 cycles but 1120 s (outside 600 s).")
add("cf02-outside-both-windows", cf02_run(10, 12, 4, 10), _cf02(False, False), control_for=["CF-02-STABILITY"],
    period=20.0, doc="Three swaps 32 cycles / 640 s apart (outside 3W cycles and 600 s): the CF-02 control.")
add("cf02-fast-outside-cycle-window", cf02_run(10, 15, 4, 10), _cf02(False, True), period=2.0,
    doc="Three swaps 38 cycles / 76 s apart: not a CF-02 case (discriminator; any stability alarm is a false alarm).")


# -- baseline and baseline-derived suppression -----------------------------------------------
add("scheduled-baseline", baseline_workload, o_baseline,
    doc="Journal-edit baseline: E1 executed swap + recovery; E2 rejected-then-retried (interleaved); E3 budget "
        "abort (R=3, 4th rejection); E4 no-distinct-candidate abort; 76-request nominal tail.")


def derived(id, pre, oracle, fault_class, doc, **meta):
    def run(h):
        pre(h)
        baseline_workload(h)
    add(id, run, oracle, fault_class=fault_class, paired_control="scheduled-baseline", doc=doc, **meta)


derived("mf01u-observation-omitted", lambda h: h.suppress_publication("observation_recorded", 5), o_mf01u,
        "MF-01-U", "The 5th observation_recorded is dropped before journalling and dispatch.")
derived("mf05u-completion-omitted", lambda h: h.suppress_publication("detection_completed", 5), o_mf05u,
        "MF-05-U", "The 5th detection_completed is dropped before journalling.")
derived("mf07u-proposal-omitted", lambda h: h.suppress_publication("plan_generated", 1), o_mf07u,
        "MF-07-U", "The first plan_generated (E1) is dropped before journalling.")
derived("mf12u-terminal-omitted", lambda h: h.suppress_publication("plan_executed", 1), o_mf12u_t,
        "MF-12-U", "The first plan_executed (E1) is dropped before journalling.")
derived("mf12u-abort-omitted", lambda h: h.suppress_publication("adaptation_aborted", 1), o_mf12u_a,
        "MF-12-U", "The first adaptation_aborted (E3 budget abort) is dropped before journalling.")
derived("mf13c-repeated-rolling-append", lambda h: setattr(h.core, "append_repeat", {28}), o_append_repeat,
        "MF-13-C", "append_rolling_image is executed twice in Analysis(28): the rolling evidence holds the frame twice.")


@scenario("mf15c-extra-acknowledged-command", o_mf15c, fault_class="MF-15-C", paired_control="mf11c-single-effect-control")
def _mf15c(h):
    """A second acknowledged ActionCommand version is committed inside the accepted Execute activation
    (extra-knowledge-write seam; plan_executed keeps citing the original)."""
    h.extra_knowledge_write("Execute", "ActionCommand", 1)
    recovery_workload(h, tail=66, degraded=True)


# -- MF-06-V --------------------------------------------------------------------------------
def _mf06v_run(h):
    h.cycles(W + 2, {1: 0.2, 2: 0.2}, validations=(0.1,))
    h.set_attribute("Analysis", "entropy_threshold", 0.35)     # the faulty threshold applied to one admission
    h.cycles(66)


add("mf06v-wrong-admission-threshold", _mf06v_run, o_mf06v, fault_class="MF-06-V", paired_control="mf06v-control",
    setup=lambda h: h.override("Analysis", entropy_threshold=0.1),
    doc="Analysis's runtime threshold is wrong (0.1): it admits a full window whose truthful average (0.2) is "
        "<= 0.35. The threshold is restored after that admission so the run holds one false episode.")
add("mf06v-control", lambda h: h.cycles(W + 2 + 66, {1: 0.2, 2: 0.2}, validations=(0.1,)), o_mf06v_control,
    control_for=["MF-06-V"], doc="Control: truthful threshold over the same entropies.")
add("mf06v-threshold-withheld",
    lambda h: recovery_workload(h, tail=66, degraded=True), o_mf06v_withheld,
    fault_class="MF-06-U", case_id="mf06u-decision-withheld", renamed_from="mf06v-threshold-withheld",
    paired_control="sc08-recovery",
    setup=lambda h: h.override("Analysis", entropy_threshold=0.9),
    doc="Analysis's threshold is 0.9 over a truthful 0.8 window: the admission is withheld.")
add("mf06v-window-attribute",
    lambda h: recovery_workload(h, tail=66, degraded=True), o_mf06v_window,
    fault_class="MF-06-V", paired_control="sc08-recovery",
    setup=lambda h: h.override("Analysis", entropy_window_size=5),
    doc="SECONDARY: window attribute 5 admits on a 5-entry window (mixed MF-06-V / MF-13-V).")

# -- MF-07-S ----------------------------------------------------------------------------------
add("mf07s-same-evidence-reproposal", lambda h: retry_episode(h, (0.95, 0.1), 66), _same_evidence(True),
    fault_class="MF-07-S", paired_control="mf07s-interleaved-control",
    doc="Synchronous retry: Plan re-proposes the rejected candidate on an unchanged EntropyHistory version.")
add("mf07s-interleaved-control", lambda h: retry_episode(h, (0.95, 0.1), 66, hold=1),
    _same_evidence(False, control=True), control_for=["MF-07-S", "CF-01-ABORT"],
    doc="Control: the retry is delivered after one packed sensor cycle, so the evidence has changed.")

# -- gates and budgets ---------------------------------------------------------------------------
add("mf09w-gate-control", lambda h: retry_episode(h, (0.95, 0.34765625), 66, hold="every"), _gate("control"),
    control_for=["MF-09-W"], doc="Control: L2 accepts by the threshold arm (0.34765625 >= 0.3455, < 0.35).")
add("mf09w-gate-misapplied", lambda h: retry_episode(h, (0.95, 0.34765625), 66, hold="every"), _gate("fault"),
    fault_class="MF-09-W", paired_control="mf09w-gate-control",
    setup=lambda h: h.override("Legitimate", entropy_threshold=0.25),
    doc="Legitimate.entropy_threshold overridden to 0.25: L2 rejects although the relaxed gate is satisfied.")
add("budget-episode-control", lambda h: budget_episode(h), _budget("control"),
    control_for=["MF-09-U", "MF-10-U", "MF-10-V", "CF-01-ABORT"],
    doc="R+1 = 4 proposals with interleaved retries, 4th rejection aborts with counter 4; re-admission accepted.")
add("mf09u-gate-threshold-raised", lambda h: budget_episode(h), _budget("accepted"), fault_class="MF-09-U",
    paired_control="budget-episode-control", setup=lambda h: h.override("Legitimate", entropy_threshold=0.96875),
    doc="Legitimate.entropy_threshold raised to 0.96875: L1 accepts a candidate averaging 0.9375 over 0.8.")
add("mf10u-premature-budget-abort", lambda h: budget_episode(h), _budget("premature"), fault_class="MF-10-V",
    case_id="mf10v-premature-abort", renamed_from="mf10u-premature-budget-abort",
    paired_control="budget-episode-control", setup=lambda h: h.override("Legitimate", max_replans=0),
    doc="max_replans overridden to 0: the first justified rejection ends in a budget abort.")
add("mf10v-retry-beyond-budget", lambda h: budget_episode(h), _budget("beyond"), fault_class="MF-10-C",
    case_id="mf10c-retry-beyond-budget", renamed_from="mf10v-retry-beyond-budget",
    paired_control="budget-episode-control", setup=lambda h: h.override("Legitimate", max_replans=4),
    doc="max_replans overridden to 4: the 4th justified rejection is sent as a retry; the 5th aborts.")


add("budget-episode-accept-control", lambda h: budget_episode(h, validations=(0.9375, 0.9375, 0.9375, 0.1)),
    o_accept_control, doc="Control for CF-01-ABORT: same hold and tail as budget-episode-control, but the 4th proposal "
    "validates (0.1) and is executed.")


# ======================================================================
# Capture / CLI
# ======================================================================
def canonical(obj) -> str:
    return json.dumps(obj, indent=2, sort_keys=True, default=str) + "\n"


def capture(scenario_id: str, out: pathlib.Path) -> Dict[str, Any]:
    spec = SCENARIOS[scenario_id]
    out = pathlib.Path(out)
    h = Harness(spec, out)
    trial = h.run()
    records = [json.loads(line) for line in (out / "journal.jsonl").read_text().splitlines()]
    jv = JV(records)
    calls = h.core.calls
    verdict = spec.oracle(jv, calls, h)
    verdict["facts"]["anchors"] = anchors(jv)
    verdict = apply_case_windows(scenario_id, jv, verdict)
    if not jv.monotone():
        verdict = Verdict(False, "journal times are not non-decreasing", verdict["facts"], None, None)
    (out / "trial.json").write_text(canonical(trial))
    (out / "calls.json").write_text(canonical({
        "scenario": scenario_id, "calls": calls, "injections": h.injections, "deliveries": h.deliveries,
        "requests": h.clock.requests, "clock": {"label": CLOCK_LABEL, "period": spec.period,
                                                 "stalls": h.clock.stalls},
        "effective_swaps": h.core.swaps, "final_model": h.core.detector.model_id,
        "swallowed_exceptions": h.swallowed, "callback_failures": trial["callback_failures"]}))
    meta = spec.meta()
    oracle = {"schema": ORACLE_SCHEMA, "scenario": scenario_id, "fault_class": meta["fault_class"],
              "control_for": meta["control_for"], "paired_control": meta["paired_control"],
              "role": meta["role"], "case_id": meta["case_id"], "renamed_from": meta["renamed_from"],
              "predicate": {"established": verdict["established"], "reason": verdict["reason"],
                            "facts": verdict["facts"]},
              "effect_index": verdict["effect_index"], "judged_interval": verdict["judged_interval"],
              "journal_records": len(records)}
    (out / "oracle.json").write_text(canonical(oracle))
    return oracle


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--meta", action="store_true")
    ap.add_argument("--scenario")
    ap.add_argument("--out")
    args = ap.parse_args(argv)
    if args.list:
        print(json.dumps(list(SCENARIOS)))
        return 0
    if args.meta:
        print(json.dumps({k: v.meta() for k, v in SCENARIOS.items()}, indent=2))
        return 0
    if not (args.scenario and args.out):
        ap.error("--scenario and --out are required")
    if args.scenario not in SCENARIOS:
        ap.error(f"unknown scenario {args.scenario!r}")
    oracle = capture(args.scenario, pathlib.Path(args.out))
    print(json.dumps({"scenario": args.scenario, "established": oracle["predicate"]["established"],
                      "reason": oracle["predicate"]["reason"], "records": oracle["journal_records"],
                      "effect_index": oracle["effect_index"], "judged_interval": oracle["judged_interval"]}))
    return 0      # an unestablished predicate is reported in oracle.json (invalid), not as a failure


if __name__ == "__main__":
    sys.exit(main())
