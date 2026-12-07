"""One observed MAPLE-K trial: create the run, run the nodes, dump the journal.

The order is the whole protocol:

1. :func:`trial_config` gives every producer the same ``Observation_Config``
   with a fresh namespace.
2. :meth:`ObservedTrial.open` creates the run (``create_run``) before any
   node exists, so the Monitor constructor's setup writes are journalled.
3. :meth:`ObservedTrial.build` constructs and starts the nodes.
4. The workload runs. :meth:`ObservedTrial.current` reads the current
   committed Knowledge value to pace it; this is a supervision read, not
   evidence, and is not journalled.
5. :meth:`ObservedTrial.finish` shuts every node down, requires that no node
   has ``observation_failed`` (or a failed callback), dumps the whole journal
   and writes the trial record. A failed trial yields no record.

Memory and Redis trials use the same path.
"""
from __future__ import annotations

import copy
import json
import pathlib
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from rpclpy.rpio_observation import MemoryJournal, create_run, dump
from rpclpy.rpio_observation.journal import RedisJournal

#: The producers of the loop, in MAPLE-K order (= node class names = roles).
ROLES = ("Monitor", "Analysis", "Plan", "Legitimate", "Execute")

#: Supported trial deployments (see :func:`trial_config`).
TRANSPORTS = ("local", "redis-store", "redis")


class TrialFailed(RuntimeError):
    """The trial cannot yield a journal; ``failures`` says why."""

    def __init__(self, message: str, failures: Sequence[Tuple[str, str]] = ()):
        super().__init__(message if not failures else f"{message}: {list(failures)}")
        self.failures = tuple(failures)


def trial_config(config: Mapping[str, Any], *, namespace: str, transport: str = "local",
                 redis: Optional[Mapping[str, Any]] = None) -> Dict[str, Any]:
    """The managing-system configuration of one observed trial.

    ``transport`` is one of :data:`TRANSPORTS`: ``"local"`` (in-process
    LocalBus and Knowledge, shared memory journal), ``"redis-store"``
    (synchronous LocalBus delivery, Redis Knowledge and journal) or
    ``"redis"`` (Redis pub/sub, Knowledge and journal); ``redis`` is
    ``{host, port, db}``.
    """
    template = dict(config.get("Observation_Config") or {})
    if set(template) - {"role", "loop", "producer"}:
        raise ValueError(f"unexpected Observation_Config keys {sorted(template)}")
    from managing_system.observation_codec import CODEC
    observation = {**copy.deepcopy(template), "namespace": namespace, "codec": CODEC}
    out = copy.deepcopy(dict(config))
    out.pop("Observation_Config", None)
    for role in ROLES:
        section = out[f"{role}_Config"]
        section["Observation_Config"] = copy.deepcopy(observation)
        _set_transport(section, namespace, transport, redis)
    return out


def _set_transport(section: Dict[str, Any], namespace: str, transport: str,
                   redis: Optional[Mapping[str, Any]]) -> None:
    if transport not in TRANSPORTS:
        raise ValueError(f"unknown trial transport {transport!r}; use {TRANSPORTS}")
    section.setdefault("Logger_Config", {})["logger_type"] = "terminal"
    if transport == "local":
        section["Knowledge_Config"] = {"knowledge_type": "local", "db": 0}
    else:
        if not redis:
            raise ValueError(f"{transport} transport needs redis={{host, port, db}}")
        host, port = redis["host"], int(redis["port"])
        section["Knowledge_Config"] = {"knowledge_type": "redis", "host": host,
                                       "port": port, "db": int(redis.get("db", 0))}
    for key in ("Event_Manager_Config", "Message_Manager_Config"):
        section[key] = ({"protocol": "redis", "host": host, "port": port}
                        if transport == "redis" else {"protocol": "local", "bus": namespace})


def driver_config(trial: Mapping[str, Any]) -> Dict[str, Any]:
    """Configuration of an unobserved workload driver on the trial's bus.

    The driver shares the transport, not the observed Knowledge store: it gets
    process-local Knowledge of its own.
    """
    section = copy.deepcopy(trial["Monitor_Config"])
    section.pop("Observation_Config")
    section["Knowledge_Config"] = {"knowledge_type": "local", "db": 0}
    for name in ("knowledgeIn", "knowledgeOut", "eventIn", "eventOut"):
        section.pop(name, None)
    return section


@dataclass(frozen=True)
class TrialRecord:
    """What a finished trial persists beside its journal (``*.trial.json``)."""
    namespace: str
    epoch: str
    journal_file: str
    record_count: int
    sha256: str
    scenario: Mapping[str, Any] = field(default_factory=dict)
    journal_clock: str = ""

    @classmethod
    def load(cls, path: pathlib.Path) -> "TrialRecord":
        return cls(**json.loads(pathlib.Path(path).read_text()))


class ObservedTrial:
    """The run and nodes of one trial; see the module docstring."""

    def __init__(self, config: Dict[str, Any], namespace: str, epoch: str,
                 memory: Optional[MemoryJournal], redis: Optional[Mapping[str, Any]],
                 directory: pathlib.Path, name: str):
        self.config = config
        self.namespace = namespace
        self.epoch = epoch
        self.memory = memory
        self.redis = redis
        self.directory = directory
        self.name = name
        self.nodes: List[Any] = []
        self._reader = memory if memory is not None else RedisJournal(redis, namespace)

    @classmethod
    def open(cls, config: Dict[str, Any], directory: pathlib.Path, name: str = "trial"
             ) -> "ObservedTrial":
        """Create the run; its journal is dumped to ``directory/<name>.jsonl``."""
        directory = pathlib.Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        monitor = config["Monitor_Config"]
        namespace = monitor["Observation_Config"]["namespace"]
        knowledge = monitor["Knowledge_Config"]
        if knowledge["knowledge_type"] == "local":
            memory = MemoryJournal()
            epoch = create_run(namespace, backend=memory)
            return cls(config, namespace, epoch, memory, None, directory, name)
        redis = {key: knowledge[key] for key in ("host", "port", "db")}
        if monitor["Event_Manager_Config"]["protocol"] == "redis":
            _require_private_channels(redis, config)
        epoch = create_run(namespace, redis_config=redis)
        return cls(config, namespace, epoch, None, redis, directory, name)

    # -- nodes -------------------------------------------------------------
    def build(self, build_nodes: Callable[..., List[Any]]) -> List[Any]:
        """Construct and start the five nodes; refuse a failed or partial start."""
        try:
            self.nodes = list(build_nodes(self.config, observation_backend=self.memory))
        except BaseException:
            self.abandon()
            raise
        problems = self.failures()
        if sorted(type(node).__name__ for node in self.nodes) != sorted(ROLES) or problems:
            self.abandon()
            raise TrialFailed("nodes did not start cleanly", problems)
        return self.nodes

    def failures(self) -> List[Tuple[str, str]]:
        """Nodes whose observation or a callback failed (listener threads can
        swallow exceptions, so the harness checks the flags)."""
        found = []
        for node in self.nodes:
            name = type(node).__name__
            if node.observation_failed:
                found.append((name, "observation failed"))
            elif getattr(node, "callback_failed", False):
                found.append((name, "callback raised"))
        return found

    # -- supervision reads --------------------------------------------------
    def current(self, cls: type) -> Any:
        """The current committed value of a Knowledge class (pacing only)."""
        text = self._reader.current(cls.name)
        if text is None or text == "null":
            return None
        obj = cls.__new__(cls)
        obj.__dict__.update(json.loads(text)["value"])
        return obj

    def admitted_through(self) -> int:
        """The last admitted journal sequence (a supervision read)."""
        if self.memory is not None:
            return len(self.memory.records()[1])
        return int(self._reader.client.get(f"{self.namespace}:seq") or 0)

    # -- completion ----------------------------------------------------------
    def _shutdown(self) -> List[Tuple[str, str]]:
        problems = []
        for node in self.nodes:
            try:
                node.shutdown()
            except Exception as exc:
                problems.append((type(node).__name__, f"shutdown: {type(exc).__name__}"))
        return problems

    def abandon(self) -> None:
        """Stop everything without a journal."""
        self._shutdown()
        self._reader.close()

    def finish(self, scenario: Optional[Mapping[str, Any]] = None) -> TrialRecord:
        """Shut down, check failures, dump the journal and persist its record."""
        problems = self._shutdown() + self.failures()
        if problems:
            self._reader.close()
            raise TrialFailed("trial failed; no journal was written", problems)
        source = self.memory if self.memory is not None else self.redis
        journal = self.directory / f"{self.name}.jsonl"
        summary = dump(source, self.namespace, journal)
        self._reader.close()
        record = TrialRecord(self.namespace, summary["epoch"], journal.name,
                             summary["count"], summary["sha256"], dict(scenario or {}), self._reader.clock)
        (self.directory / f"{self.name}.trial.json").write_text(
            json.dumps(asdict(record), indent=2, sort_keys=True) + "\n")
        return record


def _require_private_channels(redis: Mapping[str, Any], config: Mapping[str, Any]) -> None:
    """Refuse a Redis pub/sub trial whose channels another deployment uses.

    Redis pub/sub channels are global to the server (not to a database or a
    namespace), so two loops on one server would deliver each other's events.
    """
    import redis as redis_module
    topics = sorted({p["property"]["topic"]
                     for role in ROLES for direction in ("eventIn", "eventOut")
                     for p in (config[f"{role}_Config"][direction].get("properties") or [])})
    client = redis_module.Redis(host=redis["host"], port=redis["port"], db=redis["db"])
    try:
        busy = [(name, count) for name, count in client.pubsub_numsub(*topics) if count]
    finally:
        client.close()
    if busy:
        raise TrialFailed("another deployment subscribes to this Redis server's loop "
                          "channels; Redis-transport trials need a server of their own",
                          [("transport", f"{_text(name)}: {count} subscribers")
                           for name, count in busy])


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def fresh_namespace(prefix: str = "screw-trial") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"
