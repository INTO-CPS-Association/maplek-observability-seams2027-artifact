"""Journal mutation operators over the current RPIO schema-2 wire (0fb0c4a).

Semantics are ported from the historical Rust evaluator
(maplek-trace-model/src/lib.rs `mutate_journal`), adapted to a wire in which
each Knowledge value is committed once (a Knowledge record) and Phase records
cite exact refs ``{store_epoch, global_write_sequence, key}``.

API
---
``load(path)`` / ``dump(records, path)``: canonical JSON lines (``.gz`` ok).
``resolve(records, selector) -> int``: semantic selector -> record index.
``apply(records, recipe) -> (new_records, certificate)``.

Selector keys (all optional, ANDed; ``occurrence`` is 1-based, default 1)::

    record      "knowledge" | "phase"
    role        activation role (Phase), e.g. "Analysis"
    step        Phase step tag: Start|Read|Write|Event|ServiceStarted|
                ServiceCompleted|End
    name        Event name (implies step Event)
    key         Knowledge key (Knowledge record) or the cited key of a Phase
                Read/Write record
    trigger     Start trigger tag, e.g. "AnomalyDetected"
    where       {field: value} equality on the Knowledge value payload
                (field may be dotted, e.g. "reason.payload")
    episode     1-based episode, see below; 0 selects records before the
                first anomaly_detected
    index       literal index (bypasses the search; other keys still filter)

Episode: episode e (e>=1) spans journal positions from the Start record of the
activation that emitted the e-th ``anomaly_detected`` Event (journal order) up
to, but excluding, the Start record of the activation that emitted the
(e+1)-th one. Interleaved Monitor/Analysis cycles of later frames therefore
belong to the episode that is open when they start. Episode 0 is the prefix.

Recipe: ``{"operator", "target", "params"}`` or ``{"steps": [recipe, ...]}``
(steps are applied successively; each selector resolves against the records as
edited by the earlier steps). ``version`` defaults to "1".

Certificate keys: operator, version, params, resolved (selector name ->
index in the *input* of that step), effect_index (first changed index in the
output), changed (output indices whose record is new or differs), inserted,
removed (input indices), index_map (old index -> new index, None if removed),
before/after (operator-specific field values), steps (for multi-step recipes).

Errors: ``Inapplicable(reason)`` (selector/type/wire constraint not met, or
the edit would not be a well-formed journal), ``NotActivated`` (canonical bytes
unchanged).
"""
from __future__ import annotations

import copy
import gzip
import json
import math
import os
import re
import sys
from pathlib import Path

VERSION = "1"

try:  # the producer's canonical encoder is the authority
    from rpclpy.rpio_observation.core import canonical_text
    CANONICAL_SOURCE = "rpclpy.rpio_observation.core"
except ImportError:  # pragma: no cover - environment dependent
    _src = os.environ.get("RPIO_SOURCE")
    if _src and _src not in sys.path:
        sys.path.insert(0, _src)
    try:
        from rpclpy.rpio_observation.core import canonical_text
        CANONICAL_SOURCE = "rpclpy.rpio_observation.core"
    except ImportError:
        def canonical_text(value):
            return json.dumps(value, sort_keys=True, separators=(",", ":"),
                              ensure_ascii=False, allow_nan=False)
        CANONICAL_SOURCE = "local-fallback"


class JournalOpError(Exception):
    pass


class Inapplicable(JournalOpError):
    pass


class NotActivated(JournalOpError):
    pass


# ---------------------------------------------------------------- load / dump

def load(path):
    path = Path(path)
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as handle:
        return [json.loads(line) for line in handle.read().split("\n") if line]


def dumps(records):
    return "".join(canonical_text(r) + "\n" for r in records)


def dump(records, path):
    path = Path(path)
    data = dumps(records).encode("utf-8")
    if path.suffix == ".gz":
        data = gzip.compress(data, mtime=0)
    path.write_bytes(data)


# ------------------------------------------------------------------- helpers

def is_phase(r, step=None):
    return r.get("$tag") == "Phase" and (step is None or r["payload"]["step"]["$tag"] == step)


def is_knowledge(r):
    return r.get("$tag") == "Knowledge"


def kref(r):
    return r["payload"]["version"]["ref"]


def ref_id(ref):
    return (ref["store_epoch"], ref["global_write_sequence"], ref["key"])


def is_ref(value):
    return isinstance(value, dict) and {"store_epoch", "global_write_sequence", "key"} <= value.keys()


def time_of(r):
    return r["payload"]["arrival"]["journal_time"]


def phase_refs(r):
    k = r["payload"]["knowledge"]
    return [] if k["$tag"] == "Nothing" else [k["payload"]] if k["$tag"] == "One" else list(k["payload"])


def _walk_refs(value, fn):
    """Apply fn(ref)->replacement|None to every ref dict inside value, in place."""
    if isinstance(value, dict):
        for k, v in list(value.items()):
            if is_ref(v):
                new = fn(v)
                if new is not None:
                    value[k] = copy.deepcopy(new)
            else:
                _walk_refs(v, fn)
    elif isinstance(value, list):
        for i, v in enumerate(value):
            if is_ref(v):
                new = fn(v)
                if new is not None:
                    value[i] = copy.deepcopy(new)
            else:
                _walk_refs(v, fn)


def _rewrite_refs(record, fn):
    _walk_refs({"_": record["payload"]}, fn)


def _is_write_witness(r, ref):
    return (r is not None and is_phase(r, "Write") and r["payload"]["knowledge"]["$tag"] == "One"
            and r["payload"]["knowledge"]["payload"] == ref)


def snake(tag):
    return re.sub(r"(?<!^)(?=[A-Z])", "_", tag).lower()


def get_path(obj, path):
    for part in (path.split(".") if isinstance(path, str) else path):
        obj = obj[part] if isinstance(obj, dict) else obj[int(part)]
    return obj


def set_path(obj, path, value):
    parts = path.split(".") if isinstance(path, str) else list(path)
    parent = get_path(obj, parts[:-1])
    parent[parts[-1] if isinstance(parent, dict) else int(parts[-1])] = value


# ------------------------------------------------------------------ validity

def validate(records):
    """Wire-level well-formedness checked after every edit.

    Every cited ref resolves to a Knowledge definition that appears earlier in
    the journal; each exact ref is defined once; one (epoch, write sequence)
    names one key. Raises Inapplicable on violation.
    """
    defined, seq_key = set(), {}
    for i, r in enumerate(records):
        if is_knowledge(r):
            ref = kref(r)
            ident = ref_id(ref)
            if ident in defined:
                raise Inapplicable(f"invalid composition: record {i} redefines {ident}")
            slot = (ref["store_epoch"], ref["global_write_sequence"])
            if seq_key.setdefault(slot, ref["key"]) != ref["key"]:
                raise Inapplicable(f"invalid composition: write sequence {slot} denotes two keys")
            defined.add(ident)
        elif is_phase(r):
            missing = []
            _rewrite_refs(r, lambda ref: missing.append(ref_id(ref)) if ref_id(ref) not in defined else None)
            if missing:
                raise Inapplicable(f"invalid composition: record {i} cites unknown version {missing[0]}")


# ------------------------------------------------------------------ selectors

def episode_of(records):
    """Episode number per index (0 before the first anomaly_detected)."""
    starts = {}
    for i, r in enumerate(records):
        if is_phase(r, "Start"):
            starts.setdefault(r["payload"]["activation"]["activation_id"], i)
    anomalies = []
    for i, r in enumerate(records):
        if is_phase(r, "Event") and r["payload"]["step"]["payload"]["name"] == "anomaly_detected":
            anomalies.append(starts.get(r["payload"]["activation"]["activation_id"], i))
    out, e = [], 0
    for i in range(len(records)):
        while e < len(anomalies) and i >= anomalies[e]:
            e += 1
        out.append(e)
    return out


def matches(records, i, sel, episodes=None):
    r = records[i]
    rec = sel.get("record")
    if rec is not None and r["$tag"].lower() != rec:
        return False
    if "index" in sel and sel["index"] != i:
        return False
    if "episode" in sel and (episodes or episode_of(records))[i] != sel["episode"]:
        return False
    needs_phase = any(k in sel for k in ("role", "step", "name", "trigger"))
    if needs_phase and not is_phase(r):
        return False
    if is_phase(r):
        p = r["payload"]
        if "role" in sel and p["activation"]["role"] != sel["role"]:
            return False
        step = p["step"]
        if "step" in sel and step["$tag"] != sel["step"]:
            return False
        if "name" in sel and not (step["$tag"] == "Event" and step["payload"]["name"] == sel["name"]):
            return False
        if "trigger" in sel and not (step["$tag"] == "Start" and step["payload"]["trigger"]["$tag"] == sel["trigger"]):
            return False
        if "key" in sel:
            if step["$tag"] not in ("Read", "Write") or step["payload"]["key"] != sel["key"]:
                return False
        if "where" in sel:
            return False
    elif is_knowledge(r):
        if "key" in sel and kref(r)["key"] != sel["key"]:
            return False
        if "where" in sel:
            value = r["payload"]["version"]["value"]["payload"]
            for path, want in sel["where"].items():
                try:
                    if get_path(value, path) != want:
                        return False
                except (KeyError, IndexError, TypeError, ValueError):
                    return False
    return True


def resolve_all(records, selector):
    sel = dict(selector)
    sel.pop("occurrence", None)
    if "name" in sel and "step" not in sel:
        sel["step"] = "Event"
    if ("where" in sel or ("key" in sel and "role" not in sel and "step" not in sel and "record" not in sel)):
        sel.setdefault("record", "knowledge")
    episodes = episode_of(records) if "episode" in sel else None
    return [i for i in range(len(records)) if matches(records, i, sel, episodes)]


def resolve(records, selector):
    if isinstance(selector, int):
        if not 0 <= selector < len(records):
            raise Inapplicable(f"index {selector} outside journal")
        return selector
    found = resolve_all(records, selector)
    n = selector.get("occurrence", 1)
    if n < 1 or n > len(found):
        raise Inapplicable(f"selector {selector} matches {len(found)} record(s); occurrence {n} requested")
    return found[n - 1]


# ------------------------------------------------------------------ operators
# Each operator: fn(records, i, params, ctx) -> (new_records, origin, info)
# where origin[j] is the old index of new record j (None if inserted).

def _op_omit_record(records, i, params, ctx):
    new = records[:i] + records[i + 1:]
    return new, list(range(i)) + list(range(i + 1, len(records))), {"before": {"record": records[i]}, "after": None}


def _op_duplicate_record(records, i, params, ctx):
    target = records[i]
    if is_knowledge(target):
        raise Inapplicable("Knowledge values are committed once; an identical re-admission is a valid control "
                           "and a different one is a source rejection, so a Knowledge duplicate is not a fault edit")
    new = copy.deepcopy(records)
    clone = copy.deepcopy(target)
    info = {}
    fresh = params.get("fresh_emission", target["payload"]["step"]["$tag"] == "Event")
    if fresh:
        if target["payload"]["step"]["$tag"] != "Event":
            raise Inapplicable("fresh emission requires a Phase Event")
        run = target["payload"]["activation"]["run_id"]
        owner = target["payload"]["step"]["payload"]["emission"]["activation_id"]
        ordinal = target["payload"]["step"]["payload"]["emission"]["ordinal"]
        shifted = 0
        for r in new:
            if not is_phase(r) or r["payload"]["activation"]["run_id"] != run:
                continue
            cause = r["payload"]["activation"]["caused_by"]
            if cause["$tag"] == "Some" and cause["payload"]["activation_id"] == owner and cause["payload"]["ordinal"] > ordinal:
                cause["payload"]["ordinal"] += 1
                shifted += 1
            if r["payload"]["step"]["$tag"] == "Event":
                em = r["payload"]["step"]["payload"]["emission"]
                if em["activation_id"] == owner and em["ordinal"] > ordinal:
                    em["ordinal"] += 1
                    shifted += 1
        clone["payload"]["step"]["payload"]["emission"]["ordinal"] = ordinal + 1
        info = {"before": {"emission_ordinal": ordinal}, "after": {"emission_ordinal": ordinal + 1},
                "shifted_fields": shifted}
    else:
        info = {"before": None, "after": {"exact_clone": True}}
    new.insert(i + 1, clone)
    return new, list(range(i + 1)) + [None] + list(range(i + 1, len(records))), info


def _op_delay_journal_suffix(records, i, params, ctx):
    seconds = params.get("seconds")
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) or not math.isfinite(seconds):
        raise Inapplicable("seconds must be a finite number")
    if seconds < 0:
        raise Inapplicable("negative delay")
    new = copy.deepcopy(records)
    before = time_of(new[i])
    for r in new[i:]:
        r["payload"]["arrival"]["journal_time"] += float(seconds)
    return new, list(range(len(records))), {
        "before": {"journal_time": before}, "after": {"journal_time": time_of(new[i])}, "seconds": seconds}


def _tag_type(value):
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "i64"
    if isinstance(value, float):
        return "f64"
    if isinstance(value, str):
        return "str"
    return None


def _coerce(kind, value, what):
    if kind == "bool":
        ok = isinstance(value, bool)
    elif kind == "i64":
        ok = isinstance(value, int) and not isinstance(value, bool) and abs(value) < 2 ** 63
    elif kind == "f64":
        ok = isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
        value = float(value) if ok else value
    elif kind == "str":
        ok = isinstance(value, str)
    else:
        ok = False
    if not ok:
        raise Inapplicable(f"{what}: value {value!r} is not {kind}")
    return value


def _typed_replace(current, value, hint, what):
    """New wire value for a field currently holding ``current``."""
    if isinstance(current, dict) and current.get("$tag") in ("Some", "None") and set(current) <= {"$tag", "payload"}:
        if value is None:
            return {"$tag": "None"}
        if current["$tag"] == "Some":
            inner = _typed_replace(current["payload"], value, hint, what)
        else:
            kind = hint or _tag_type(value)
            if isinstance(value, list):
                kind = None
            inner = _coerce(kind, value, what) if kind else _typed_list(value, hint, what)
        return {"$tag": "Some", "payload": inner}
    if isinstance(current, list):
        return _typed_list(value, hint, what, current)
    if isinstance(current, dict) or current is None:
        raise Inapplicable(f"{what}: unsupported current value type")
    if value is None:
        raise Inapplicable(f"{what}: field is not optional")
    return _coerce(_tag_type(current), value, what)


def _typed_list(value, hint, what, current=None):
    if not isinstance(value, list):
        raise Inapplicable(f"{what}: list value required")
    kinds = {_tag_type(x) for x in (current or [])} - {None}
    if len(kinds) > 1 or any(isinstance(x, (dict, list)) for x in (current or [])):
        raise Inapplicable(f"{what}: unsupported list element type")
    kind = next(iter(kinds)) if kinds else hint
    if kind in (None, "list"):
        kind = _tag_type(value[0]) if value else "str"
        if kind == "i64" and any(isinstance(x, float) for x in value):
            kind = "f64"
    return [_coerce(kind, x, what) for x in value]


def _op_set_knowledge_field(records, i, params, ctx):
    if not is_knowledge(records[i]):
        raise Inapplicable("target must be a Knowledge record")
    field = params.get("field")
    if not field:
        raise Inapplicable("field must be given")
    if "value" not in params:
        raise Inapplicable("missing value")
    new = copy.deepcopy(records)
    payload = new[i]["payload"]["version"]["value"]["payload"]
    try:
        current = get_path(payload, field)
    except (KeyError, IndexError, TypeError, ValueError):
        raise Inapplicable(f"unknown Knowledge field {field!r}")
    replacement = _typed_replace(current, params["value"], params.get("type"), field)
    set_path(payload, field, replacement)
    # The single definition carries the value for every citation.
    return new, list(range(len(records))), {"before": {field: current}, "after": {field: replacement},
                                            "key": kref(new[i])["key"], "ref": kref(new[i])}


def _op_set_phase_knowledge_reference(records, i, params, ctx):
    if not is_phase(records[i]):
        raise Inapplicable("target must be a Phase record")
    src = ctx.pick(params, "source")
    if src >= i:
        raise Inapplicable("source must be a Knowledge definition earlier than the target")
    if not is_knowledge(records[src]):
        raise Inapplicable("source must be a Knowledge record")
    new_ref = kref(records[src])
    changed = []
    new = copy.deepcopy(records)

    def swap(ref):
        if ref["key"] == new_ref["key"] and ref["store_epoch"] == new_ref["store_epoch"] and ref != new_ref:
            changed.append(copy.deepcopy(ref))
            return new_ref
    _rewrite_refs(new[i], swap)
    if not changed:
        seen = []
        _rewrite_refs(copy.deepcopy(records[i]), lambda ref: seen.append(ref["key"]))
        if new_ref["key"] in seen:
            raise NotActivated("target already cites the source version")
        raise Inapplicable("target cites no reference of the source key")
    return new, list(range(len(records))), {"before": {"refs": changed}, "after": {"ref": new_ref}, "source_index": src}


def _op_rebind_activation_cause(records, i, params, ctx):
    target = records[i]
    if not is_phase(target, "Start"):
        raise Inapplicable("target must be an activation Start")
    src = ctx.pick(params, "source")
    if src >= i:
        raise Inapplicable("cause must precede the activation Start")
    event = records[src]
    if not is_phase(event, "Event"):
        raise Inapplicable("source must be a Phase Event")
    tp, ep = target["payload"], event["payload"]
    if ep["activation"]["run_id"] != tp["activation"]["run_id"]:
        raise Inapplicable("cause must belong to the same run")
    trigger = tp["step"]["payload"]["trigger"]["$tag"]
    detail = ep["step"]["payload"]["payload"]["detail"]["$tag"]
    if detail != trigger or snake(trigger) != ep["step"]["payload"]["name"]:
        raise Inapplicable(f"event {ep['step']['payload']['name']} does not match Start trigger {trigger}")
    cause = {"$tag": "Some", "payload": copy.deepcopy(ep["step"]["payload"]["emission"])}
    run, owner = tp["activation"]["run_id"], tp["activation"]["activation_id"]
    new = copy.deepcopy(records)
    for r in new:
        if is_phase(r) and r["payload"]["activation"]["run_id"] == run and r["payload"]["activation"]["activation_id"] == owner:
            r["payload"]["activation"]["caused_by"] = copy.deepcopy(cause)
    return new, list(range(len(records))), {
        "before": {"caused_by": tp["activation"]["caused_by"]}, "after": {"caused_by": cause}, "source_index": src}


ABORT_REASONS = ("no_distinct_candidate", "replan_budget_exhausted")
_ABORT_ALIAS = {"NoDistinctCandidate": "no_distinct_candidate", "ReplanBudgetExhausted": "replan_budget_exhausted"}


def _op_set_abort_reason(records, i, params, ctx):
    t = records[i]
    if not (is_phase(t, "Event") and t["payload"]["step"]["payload"]["name"] == "adaptation_aborted"):
        raise Inapplicable("requires an adaptation_aborted event")
    new = copy.deepcopy(records)
    body = new[i]["payload"]["step"]["payload"]["payload"]
    old = body["detail"]["payload"]["reason"]
    reason = params.get("reason")
    if reason is None:  # swap to the other reason
        if old not in ABORT_REASONS:
            raise Inapplicable(f"unknown current reason {old!r}")
        reason = ABORT_REASONS[1 - ABORT_REASONS.index(old)]
    reason = _ABORT_ALIAS.get(reason, reason)
    if reason not in ABORT_REASONS:
        raise Inapplicable(f"reason must be one of {ABORT_REASONS}")
    body["detail"]["payload"]["reason"] = reason
    message_before = body["message"].get("reason")
    if message_before is not None and message_before.get("$tag") == "Some":
        body["message"]["reason"] = {"$tag": "Some", "payload": reason}
    return new, list(range(len(records))), {"before": {"reason": old, "message_reason": message_before},
                                            "after": {"reason": reason, "message_reason": body["message"].get("reason")}}


def _redirect(records, start, old, new_ref):
    for r in records[start:]:
        if is_phase(r):
            _rewrite_refs(r, lambda ref: new_ref if ref_id(ref) == ref_id(old) else None)


def _op_omit_knowledge_update(records, i, params, ctx):
    if not is_knowledge(records[i]):
        raise Inapplicable("target must be a Knowledge definition")
    ref = kref(records[i])
    pred = next((kref(r) for r in reversed(records[:i]) if is_knowledge(r)
                 and kref(r)["key"] == ref["key"] and kref(r)["store_epoch"] == ref["store_epoch"]), None)
    if pred is None:
        raise Inapplicable("write has no same-key predecessor to redirect citations to")
    if not _is_write_witness(records[i + 1] if i + 1 < len(records) else None, ref):
        raise Inapplicable("write has no immediate exact-version Phase Write witness")
    new = copy.deepcopy(records)
    del new[i:i + 2]
    _redirect(new, i, ref, pred)
    if params.get("renumber"):
        # Close the write-sequence gap so global_write_sequence stays dense.
        seq = ref["global_write_sequence"]

        def down(rf):
            if rf["store_epoch"] == ref["store_epoch"] and rf["global_write_sequence"] > seq:
                return {**rf, "global_write_sequence": rf["global_write_sequence"] - 1}
        for r in new[i:]:
            _rewrite_refs(r, down)
    origin = list(range(i)) + list(range(i + 2, len(records)))
    return new, origin, {"before": {"ref": ref, "value": records[i]["payload"]["version"]["value"]},
                         "after": {"redirected_to": pred}}


def _op_insert_counter_update(records, i, params, ctx):
    count = params.get("value")
    t = records[i]
    if isinstance(count, bool) or not isinstance(count, int) or count < 0:
        raise Inapplicable("value must be a nonnegative integer")
    if not is_knowledge(t) or kref(t)["key"] != "ReplanningCounter":
        raise Inapplicable("target must be a ReplanningCounter definition")
    ref = kref(t)
    if not _is_write_witness(records[i + 1] if i + 1 < len(records) else None, ref):
        raise Inapplicable("requires an exact ReplanningCounter Write pair")
    seq, epoch = ref["global_write_sequence"], ref["store_epoch"]
    new = copy.deepcopy(records)
    added, witness = copy.deepcopy(new[i]), copy.deepcopy(new[i + 1])
    before = added["payload"]["version"]["value"]["payload"]["count"]
    added["payload"]["arrival"]["journal_time"] = time_of(witness)
    added["payload"]["version"]["value"]["payload"]["count"] = count
    new_ref = {**ref, "global_write_sequence": seq + 1}
    added["payload"]["version"]["ref"] = new_ref
    witness["payload"]["knowledge"] = {"$tag": "One", "payload": copy.deepcopy(new_ref)}

    def up(rf):
        if rf["store_epoch"] == epoch and rf["global_write_sequence"] > seq:
            return {**rf, "global_write_sequence": rf["global_write_sequence"] + 1}
    for r in new[i + 2:]:
        _rewrite_refs(r, up)  # also renumbers a Knowledge record's own version.ref
    # Later consumers read the newest counter version.
    _redirect(new, i + 2, ref, new_ref)
    new[i + 2:i + 2] = [added, witness]
    origin = list(range(i + 2)) + [None, None] + list(range(i + 2, len(records)))
    return new, origin, {"before": {"count": before}, "after": {"count": count, "ref": new_ref}}


OPERATORS = {
    "omit-record": _op_omit_record,
    "duplicate-record": _op_duplicate_record,
    "delay-journal-suffix": _op_delay_journal_suffix,
    "set-knowledge-field": _op_set_knowledge_field,
    "set-phase-knowledge-reference": _op_set_phase_knowledge_reference,
    "rebind-activation-cause": _op_rebind_activation_cause,
    "set-abort-reason": _op_set_abort_reason,
    "omit-knowledge-update": _op_omit_knowledge_update,
    "insert-counter-update": _op_insert_counter_update,
}


class _Ctx:
    def __init__(self, records, step):
        self.records, self.step, self.resolved = records, step, {}

    def pick(self, params, name):
        """Resolve selector param ``name`` (dict | int) or ``<name>_index``."""
        spec = params.get(name, params.get(name + "_index"))
        if spec is None:
            raise Inapplicable(f"{name} selector required")
        index = resolve(self.records, spec)
        self.resolved[name] = index
        return index


# ------------------------------------------------------------------ apply

def _forward(position, maps):
    for m in maps:
        if position >= len(m):
            position = max([x for x in m if x is not None], default=-1) + 1
            continue
        nxt = next((m[j] for j in range(position, len(m)) if m[j] is not None), None)
        position = nxt if nxt is not None else max([x for x in m if x is not None], default=-1) + 1
    return position


def _apply_one(records, recipe):
    op = recipe.get("operator")
    if recipe.get("version", VERSION) != VERSION:
        raise Inapplicable("unsupported operator version")
    fn = OPERATORS.get(op)
    if fn is None:
        raise Inapplicable(f"unknown journal operator {op!r}")
    params = recipe.get("params", {})
    ctx = _Ctx(records, op)
    target = recipe.get("target")
    if target is None:
        raise Inapplicable("recipe has no target selector")
    index = resolve(records, target)
    ctx.resolved["target"] = index
    new, origin, info = fn(records, index, params, ctx)
    validate(new)
    index_map = [None] * len(records)
    for j, o in enumerate(origin):
        if o is not None:
            index_map[o] = j
    changed = [j for j, o in enumerate(origin) if o is None or new[j] != records[o]]
    inserted = [j for j, o in enumerate(origin) if o is None]
    removed = [o for o, m in enumerate(index_map) if m is None]
    positions = [_forward(o, [index_map]) for o in removed]
    effect = min(changed + positions) if (changed or positions) else None
    cert = {"operator": op, "version": VERSION, "params": copy.deepcopy(params),
            "resolved": dict(ctx.resolved), "effect_index": effect, "changed": changed,
            "inserted": inserted, "removed": removed, "index_map": index_map, **info}
    return new, cert


def apply(records, recipe):
    """Apply a recipe; return (new_records, certificate). Input is not mutated."""
    steps = recipe["steps"] if "steps" in recipe else [recipe]
    current, certs = records, []
    for step in steps:
        current, cert = _apply_one(current, step)
        certs.append(cert)
    if dumps(current) == dumps(records):
        raise NotActivated("edit left the canonical journal bytes unchanged")
    if len(certs) == 1:
        return current, certs[0]
    maps = [c["index_map"] for c in certs]
    composed = []
    for o in range(len(records)):
        p = o
        for m in maps:
            p = None if p is None else m[p]
        composed.append(p)
    effects = []
    for k, c in enumerate(certs):
        if c["effect_index"] is not None:
            effects.append(_forward(c["effect_index"], maps[k + 1:]))
    cert = {"operator": "steps", "version": VERSION, "steps": certs, "index_map": composed,
            "effect_index": min(effects) if effects else None,
            "resolved": [c["resolved"] for c in certs]}
    return current, cert
