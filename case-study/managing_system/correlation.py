"""Business correlation identities of a fresh, single-process MAPLE-K session.

``run_id``/``cycle_id``/``episode_id``/``attempt_id`` are application data:
they travel in Knowledge objects and event payloads so that a cycle, an
adaptation episode and a plan attempt can be followed through the loop.
They are not observation identities. When the nodes are observed, rpclpy
journals each publication itself (``Node.publish_event``) and adds its own
provenance fields to the message; :func:`emit` only builds the business
payload and names the publication's evidence objects.
"""
import json
import threading
import uuid

FIELDS = ("run_id", "cycle_id", "episode_id", "attempt_id")
RUN_ID = uuid.uuid4().hex
LOCK = threading.RLock()


def fresh_run():
    global RUN_ID
    with LOCK:
        RUN_ID = uuid.uuid4().hex
    return RUN_ID


def identity(source=None, **changes):
    if isinstance(source, str):
        source = json.loads(source)
    source = source or {}
    values = {key: (source.get(key, "") if isinstance(source, dict)
                    else getattr(source, key, "")) for key in FIELDS}
    values["run_id"] = values["run_id"] or RUN_ID
    values.update(changes)
    return values


def stamp(obj, source=None, **changes):
    for key, value in identity(source, **changes).items():
        setattr(obj, key, value)
    return obj


def caused_by(message, fallback):
    """Keep the actual trigger identity; do not launder stale triggers through
    the latest Knowledge identity. Triggers without an identity use fallback.
    """
    data = json.loads(message) if isinstance(message, str) else (message or {})
    return data if data.get("cycle_id") else fallback


def emit(node, event, source=None, evidence=None, **extra):
    """Publish ``event`` with ``source``'s identity plus ``extra`` fields.

    ``evidence`` maps the publication's declared evidence slots to the
    Knowledge objects this callback read or wrote; unobserved nodes ignore it.
    """
    payload = identity(source)
    payload.update(extra)
    node.publish_event(event, payload, evidence=evidence or {})
    return payload
