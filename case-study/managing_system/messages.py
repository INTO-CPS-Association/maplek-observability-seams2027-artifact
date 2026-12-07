"""Knowledge / message classes that flow through the MAPLE-K knowledge store.

Contract (from reading `rpclpy/node.py` for real deployment):
  * Each class MUST expose a `name` class attribute. Real rpclpy uses it as
    the redis key for that message type: `knowledge.write(cls.name, pickled)`.
  * Instances are pickled on write, so all fields must be pickle-friendly
    (str/int/float/bool/list/dict/tuple/None). Do NOT put numpy arrays, cv2
    frames or torch tensors here - pass a file path or a plain list instead.
    The camera frame never travels through the knowledge store, only its
    on-disk path (FrameRef.frame_path).
  * Real rpclpy also stamps `uid` and `timestamp` onto each written instance;
    we don't declare them because they are populated at write time.
"""


class Correlation:
    """Identity defaults for old pickles; writers stamp actual causal values."""
    run_id = ""
    cycle_id = ""
    episode_id = ""
    attempt_id = ""


class FrameRef(Correlation):
    """Pointer to the image captured this cycle (written by Monitor)."""
    name = "FrameRef"

    def __init__(self):
        self.frame_path = None
        self.timestamp = None
        self.detection_type = None
        self.tcp_pose = None
        self.brightness = None


class Detections(Correlation):
    """Latest detection summary (written by Analysis). JSON-friendly."""
    name = "Detections"

    def __init__(self):
        self.items = []
        self.screw_entropy = None
        self.adaptive_cycle = False
        self.model_id = -1   # declared Int: always set before a write
        self.detection_type = ""
        self.frame_path = ""


class EntropyHistory(Correlation):
    """Rolling window of recent screw/noscrew entropies."""
    name = "EntropyHistory"

    def __init__(self):
        self.values = []
        self.cycle_ids = []
        self.frame_paths = []
        self.model_id = None


class RunningAvgEntropy(Correlation):
    """Running average over EntropyHistory (drives the anomaly decision)."""
    name = "RunningAvgEntropy"

    def __init__(self):
        self.value = None


class ActiveModel(Correlation):
    """The model currently deployed for detection."""
    name = "ActiveModel"

    def __init__(self):
        self.model_id = 1


class CandidateModel(Correlation):
    """A proposed replacement model produced by Plan, validated by Legitimate."""
    name = "CandidateModel"

    def __init__(self):
        self.model_id = None
        self.reason = None


class InPlanning(Correlation):
    """True while an adaptation (Plan -> Legitimate -> Execute) is in flight."""
    name = "InPlanning"

    def __init__(self):
        self.in_planning = False


class ReplanningCounter(Correlation):
    """How many times Legitimate has rejected a candidate this episode."""
    name = "ReplanningCounter"

    def __init__(self):
        self.count = 0


class LegitResult(Correlation):
    """Outcome of Legitimate's validation (the /plan_validated data payload)."""
    name = "LegitResult"

    def __init__(self):
        self.is_legit = False
        self.candidate_model_id = None
        self.candidate_avg_entropy = None
        self.current_avg_entropy = None
        self.evidence_paths = []
        self.evidence_count = 0
        self.evidence_complete = False
        self.evidence_matches_window = False
        self.evidence_unique = False


class ActionCommand(Correlation):
    """The action Execute applied to the live system (the /plan_executed payload)."""
    name = "ActionCommand"

    def __init__(self):
        self.command = None
        self.model_id = None
        self.timestamp = None
        self.effect_model_id = None
        self.effect_acknowledged = False
