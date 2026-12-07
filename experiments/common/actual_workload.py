"""Capture current application callbacks with a scripted managed-system core.

ScriptedCore and record are copied unchanged from
`evaluation/experiments/journal-version-comparison-20261010/v4/workloads.py`
at preserved commit `27e0cc5`. Only their module location changed; this helper
makes no wire-format edits.
"""
from __future__ import annotations

import logging
import pathlib
import sys
import types
from typing import Sequence

REPO = pathlib.Path(__file__).resolve().parents[2] / "case-study"
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))


class ScriptedCore:
    """The managed system's probe/effector API with scripted entropies.

    ``entropy`` is a mapping ``model -> entropy`` or a function
    ``(model, cycle) -> entropy``. Each Legitimate validation consumes the next
    ``validations`` entry for every rolling frame (the last repeats). This is
    the scripted core of ``bounded-observation-v3-20261009/scenarios.py``.
    """

    def __init__(self, entropy, validations: Sequence[float] = (0.1,), adaptive=(1, 2)):
        self.entropy = entropy if callable(entropy) else dict(entropy)
        self.validations = list(validations)
        self.adaptive = adaptive
        self.detector = types.SimpleNamespace(model_id=1)
        self.rtde = types.SimpleNamespace(get_tcp_pose=lambda: {"x": 0.0})
        self.cycles = 0
        self.rolling: list = []
        self.validation = 0
        self._validating = 0
        self.swaps: list = []

    def capture(self, task):
        self.cycles += 1
        return {"frame_path": f"frames/cycle-{self.cycles:04}.jpg",
                "timestamp": f"cycle-{self.cycles:04}", "brightness": 120.0}

    def resolve_model_id(self, task, model):
        return model

    def is_adaptive(self, task):
        return True

    def adaptive_model_ids(self):
        return self.adaptive

    def detect(self, path, model):
        if self._validating:
            self._validating -= 1
            return [], self.validations[min(self.validation - 1, len(self.validations) - 1)]
        if callable(self.entropy):
            return [], self.entropy(model, self.cycles)
        return [], self.entropy[model]

    def append_rolling_image(self, path, window):
        self.rolling = (self.rolling + [path])[-window:]

    def list_rolling_images(self):
        self.validation += 1
        self._validating = len(self.rolling)
        return list(self.rolling)

    def swap_model(self, model):
        self.swaps.append(model)
        self.detector.model_id = model

    def log_knowledge(self, *args):
        pass


def record(directory: pathlib.Path, name: str, ticks: int, entropy, namespace_prefix: str):
    """Run one local-transport observed trial; return its TrialRecord."""
    import yaml
    from managed_system import core as ss
    from managing_system.messages import InPlanning
    from managing_system.nodes import build_nodes
    from managing_system.observation_trial import (
        ObservedTrial, driver_config, fresh_namespace, trial_config)
    from simulation import SensorPublisher

    ss.set_core(ScriptedCore(entropy))
    config = trial_config(yaml.safe_load((REPO / "managing_system/config.yaml").read_text()),
                          namespace=fresh_namespace(namespace_prefix), transport="local")
    trial = ObservedTrial.open(config, directory, name)
    driver = None
    previous = logging.root.manager.disable
    logging.disable(logging.INFO)
    try:
        trial.build(build_nodes)
        driver = SensorPublisher(driver_config(config), verbose=False)
        driver.start()
        for _ in range(ticks):
            driver.emit(detection_type="pc_screen", tcp_pose={"x": 0.0})
            driver.wait_idle(timeout=125.0, planning=lambda: trial.current(InPlanning),
                             failed=trial.failures)
    except BaseException:
        trial.abandon()
        raise
    finally:
        if driver is not None:
            driver.shutdown()
        logging.disable(previous)
    return trial.finish({"name": name, "ticks": ticks, "transport": "local"})
