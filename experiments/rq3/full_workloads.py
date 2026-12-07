"""Fresh classic-reference-journal captures of the eight historical workload behaviours.

Only managed-system inputs and event delivery are scripted. Business callbacks,
store admission, observation and transport are the current implementations.
"""
from __future__ import annotations

import contextlib
import gzip
import hashlib
import signal
from dataclasses import asdict
import json
from pathlib import Path
import threading
import time
import types

from pathlib import Path
import os
STUDY = Path(os.environ.get('SD_WORKTREE') or (Path(__file__).resolve().parents[2] / 'case-study'))
from managing_system import messages as m
from managed_system import core as managed
from managing_system import correlation as corr
from managing_system.nodes import build_nodes
from managing_system.observation_trial import ObservedTrial, driver_config, fresh_namespace, trial_config
from simulation import SensorPublisher, _load_managing_config
from rpclpy.CommunicationManager import CommunicationManager

NAMES = ('clean', 'identity', 'retry', 'retry_interleaved', 'starvation',
         'recovery', 'abort', 'abort_interleaved')


class ScriptedCore:
    """Current probe/effector interface with explicit entropy workloads."""
    def __init__(self):
        self.detector = types.SimpleNamespace(model_id=1)
        self.rtde = types.SimpleNamespace(get_tcp_pose=lambda: {'x': 0.0})
        self.entropies = {1: 0.2, 2: 0.2}
        self.validations = [0.1]
        self.validation_index = 0
        self.validation_value = None
        self.remaining_validation = 0
        self.adaptive = (1, 2)
        self.cycles = 0
        self.paths = []
        self.swaps = []

    def capture(self, task):
        self.cycles += 1
        return {'frame_path': f'frame-{self.cycles:04}.jpg',
                'timestamp': f'cycle-{self.cycles:04}', 'brightness': 120.0}

    def resolve_model_id(self, task, model):
        return model

    def is_adaptive(self, task):
        return True

    def adaptive_model_ids(self):
        return self.adaptive

    def detect(self, path, model):
        if self.remaining_validation:
            self.remaining_validation -= 1
            return [], self.validation_value
        return [], self.entropies[model]

    def append_rolling_image(self, path, window):
        self.paths = (self.paths + [path])[-window:]

    def list_rolling_images(self):
        self.validation_value = self.validations[min(self.validation_index, len(self.validations) - 1)]
        self.validation_index += 1
        self.remaining_validation = len(self.paths)
        return list(self.paths)

    def swap_model(self, model):
        self.swaps.append(model)
        self.detector.model_id = model

    def log_knowledge(self, *args):
        pass


class DeliverySchedule:
    """Hold already admitted retry emissions until an intervening sensor cycle."""
    def __init__(self, interleaved):
        self.interleaved = interleaved
        self.pending = []
        self.deliveries = []
        self.lock = threading.Lock()

    @contextlib.contextmanager
    def installed(self):
        original = CommunicationManager.publish
        def publish(manager, topic, message=''):
            if self.interleaved and topic == 'plan_rejected':
                with self.lock:
                    self.pending.append((manager, topic, message))
                return
            return original(manager, topic, message)
        CommunicationManager.publish = publish
        self.original = original
        try:
            yield self
        finally:
            CommunicationManager.publish = original

    def has_pending(self):
        with self.lock:
            return bool(self.pending)

    def deliver(self):
        with self.lock:
            manager, topic, message = self.pending.pop(0)
        self.deliveries.append({'topic': topic, 'wire': json.loads(message)})
        self.original(manager, topic, message)


class Driver:
    def __init__(self, trial, core, sensor, schedule):
        self.trial, self.core, self.sensor, self.schedule = trial, core, sensor, schedule
        self.extra_cycles = 0

    def wait(self, *, cycle=True, allow_pending=True):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            failures = self.trial.failures()
            if failures:
                raise RuntimeError(f'callback/observation failure: {failures}')
            if corr.LOCK.acquire(blocking=False):
                try:
                    done = self.sensor._completed.is_set() or not cycle
                    planning = self.trial.current(m.InPlanning)
                    if done and (not planning.in_planning or (allow_pending and self.schedule.has_pending())):
                        return
                finally:
                    corr.LOCK.release()
            time.sleep(0.002)
        raise TimeoutError('scripted cycle or adaptation did not terminate')

    def tick(self):
        self.sensor.emit('pc_screen', {'x': 0.0})
        self.wait()
        intervening = 0
        while self.schedule.has_pending():
            # A finite schedule inserts at most four extra sensor cycles per
            # requested cycle, then drains admitted retries without new inputs.
            # Duplicate retry branches otherwise reset the budget indefinitely.
            if intervening < 4:
                self.sensor.emit('pc_screen', {'x': 0.0})
                self.extra_cycles += 1; intervening += 1
                self.wait()
            self.schedule.deliver()
            self.wait(cycle=False)

    def cycles(self, n, entropies=None, validations=None):
        if entropies is not None:
            self.core.entropies = dict(entropies)
        if validations is not None:
            self.core.validations = list(validations)
            self.core.validation_index = 0
        for _ in range(n):
            self.tick()

    def episode(self, validations=(0.1,), active_entropy=0.9):
        self.cycles(10, {1: 0.2, 2: 0.2})
        active = self.core.detector.model_id
        self.cycles(10, {active: active_entropy, 3 - active: 0.2}, validations)


def workload(name, driver):
    if name == 'clean':
        driver.cycles(60)
    elif name == 'identity':
        for _ in range(6):
            driver.episode()
    elif name.startswith('retry'):
        for _ in range(4):
            driver.episode((0.95, 0.1))
    elif name == 'starvation':
        driver.cycles(10)
        driver.cycles(12, {1: None, 2: None})
        driver.cycles(10, {1: 0.2, 2: 0.2})
        driver.cycles(10, {1: 0.9, 2: 0.2}, (0.1,))
        driver.cycles(5, {1: None, 2: None})
        driver.cycles(10, {1: 0.2, 2: 0.2})
    elif name == 'recovery':
        driver.episode((0.5,))
        driver.episode((0.1,), active_entropy=0.5)
        driver.episode((0.1,))
        driver.episode((0.1,))
    elif name.startswith('abort'):
        driver.cycles(10, {1: 0.9, 2: 0.2}, (0.95,))
        driver.cycles(1, validations=(0.1,))
        driver.cycles(10, {1: 0.2, 2: 0.2})
        active = driver.core.detector.model_id
        driver.core.adaptive = (active,)
        driver.cycles(10, {active: 0.9, 3 - active: 0.2})
        driver.cycles(10, {1: 0.2, 2: 0.2})
        driver.core.adaptive = (1, 2)
    else:
        raise ValueError(name)
    driver.cycles(10, {1: 0.2, 2: 0.2})


@contextlib.contextmanager
def workload_deadline(seconds=90):
    def timed_out(signum, frame):
        raise TimeoutError(f'complete workload exceeded {seconds}s run limit')
    previous = signal.signal(signal.SIGALRM, timed_out)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def run(name, transport, directory, redis=None, injection=None):
    """Capture one complete actual application execution and an effect trace."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=False)
    core = ScriptedCore()
    managed.set_core(core)
    config = trial_config(_load_managing_config(), namespace=fresh_namespace('full-ablation'),
                          transport=transport, redis=redis)
    for role in ('Monitor', 'Analysis', 'Plan', 'Legitimate', 'Execute'):
        config[f'{role}_Config']['Logger_Config']['log_level'] = 'CRITICAL'
    trial = ObservedTrial.open(config, directory)
    sensor = None
    schedule = DeliverySchedule(name.endswith('_interleaved'))
    try:
        with schedule.installed():
            trial.build(build_nodes)
            sensor = SensorPublisher(driver_config(config), verbose=False)
            sensor.start()
            driver = Driver(trial, core, sensor, schedule)
            context = injection.installed(driver) if injection else contextlib.nullcontext()
            with workload_deadline(), context, (directory / 'capture.log').open('w') as log, contextlib.redirect_stdout(log), contextlib.redirect_stderr(log):
                started = time.perf_counter()
                workload(name, driver)
                workload_seconds = time.perf_counter() - started
            sensor.shutdown()
            sensor = None
            record = trial.finish({'name': name, 'transport': transport,
                                   'cycles': core.cycles, 'extra_interleaved_cycles': driver.extra_cycles,
                                   'swaps': core.swaps, 'final_model': core.detector.model_id})
    except BaseException as error:
        # Incomplete observations are diagnostic evidence, never an admitted
        # completed case. Preserve them before closing the failed trial.
        try:
            _, partial = trial._reader.records()
            data = (''.join(line + '\n' for line in partial)).encode()
            (directory / 'partial-journal.jsonl.gz').write_bytes(gzip.compress(data, mtime=0))
            (directory / 'failure.json').write_text(json.dumps({'error':repr(error), 'records':len(partial), 'partial_journal_sha256':hashlib.sha256(data).hexdigest(), 'cycles':core.cycles, 'extra_cycles':driver.extra_cycles if 'driver' in locals() else None},indent=2)+'\n')
        except Exception as diagnostic_error:
            (directory / 'diagnostic-error.txt').write_text(repr(diagnostic_error)+'\n')
        if sensor is not None:
            sensor.shutdown()
        trial.abandon()
        raise
    records = [json.loads(line) for line in (directory / record.journal_file).read_text().splitlines()]
    effects = effect_trace(records)
    effects.update(swaps=core.swaps, final_model=core.detector.model_id, cycles=core.cycles, workload_seconds=workload_seconds)
    (directory / 'effects.json').write_text(json.dumps(effects, indent=2) + '\n')
    (directory / 'schedule.json').write_text(json.dumps(schedule.deliveries, indent=2) + '\n')
    return records, effects, asdict(record)


def effect_trace(records):
    """Decision and committed values, independent of transport and identities."""
    from native_projection import normalized_records
    tags, values, model_selections = [], [], []
    def branches(value):
        if isinstance(value, dict):
            if {'ref', 'value', 'written_by'} <= value.keys():
                return []
            return ([value['$tag']] if '$tag' in value else []) + [tag for child in value.values() for tag in branches(child)]
        if isinstance(value, list):
            return [tag for child in value for tag in branches(child)]
        return []
    def tuples(value):
        if isinstance(value, dict):
            if {'ref', 'value', 'written_by'} <= value.keys():
                yield value
            else:
                for child in value.values():
                    yield from tuples(child)
    for record in normalized_records(records):
        if record['$tag'] != 'Phase':
            continue
        step = record['payload']['step']
        if step['$tag'] == 'End':
            role, outcome = record['payload']['activation']['role'], step['payload']['outcome']
            tags.append([role, branches(outcome)])
            for resolved in tuples(outcome):
                key, value = resolved['ref']['key'], resolved['value']
                if key in ('CandidateModel', 'ActionCommand', 'LegitResult'):
                    fields = ('model_id', 'command', 'effect_model_id', 'effect_acknowledged',
                              'candidate_model_id', 'is_legit', 'candidate_avg_entropy', 'current_avg_entropy')
                    values.append([role, key, {field: value[field] for field in fields if field in value}])
        if step['$tag'] == 'Event' and step['payload']['topic'] == 'detection_completed':
            result = record['payload']['evidence']['result']['value']
            model_selections.append({field: result[field] for field in ('model_id', 'screw_entropy', 'adaptive_cycle')})
    return {'decisions': tags, 'applied_and_decided_values': values, 'model_selections': model_selections}
