"""Sender and Pub/Sub receiver processes shared by the latency and steady modes.

Both run in separate ``spawn`` processes pinned to their own CPUs, as in the
Codex pilot. The sender paces one capture into Redis through the adapter's
``admit``; the receiver is independent of the checker and is the only clock
source for output receipt. Checker stdout is never a clock source.
"""
from __future__ import annotations

import array
import collections
import json
import os
import pathlib
import resource
import statistics
import time
from typing import Any

import common

try:
    import redis
except ImportError:  # --help works outside the experiment environment.
    redis = None


def _pace_until(deadline_ns: int) -> None:
    while True:
        remaining = deadline_ns - time.perf_counter_ns()
        if remaining <= 50_000:
            if remaining > 0:
                while time.perf_counter_ns() < deadline_ns:
                    pass
            return
        time.sleep((remaining - 50_000) / 1_000_000_000)


def _lag_summary(lags: list[int]) -> dict[str, Any]:
    return {"mean_send_lag_ns": statistics.fmean(lags) if lags else None,
            "p95_send_lag_ns": common.percentile_nearest_rank(lags, 0.95),
            "max_send_lag_ns": max(lags) if lags else None}


def sender_worker(host: str, port: int, namespace: str, capture: str, adapter_path: str,
                  rate_hz: int, cpu: int | None, target_seq: int | None,
                  warmup_records: int, steady_records: int | None,
                  target_before, last_sent, send_times, warmup_done, go, go_timeout: float,
                  send_pipe) -> None:
    """Pace ``capture`` into Redis at ``rate_hz`` records/s.

    Latency mode: ``warmup_records == 0`` and ``steady_records is None``: one
    paced pass over the whole capture (the pilot's sender). Steady mode: pace
    the first ``warmup_records``, set ``warmup_done``, wait for ``go`` (the
    parent's checker-drained receipt), then pace ``steady_records`` more from
    a fresh schedule. The pacer never reads checker progress after ``go``.
    """
    result: dict[str, Any] = {"ok": False, "records_sent": 0, "target_xadd_id": None,
                              "error": None, "affinity": None}
    count = 0
    first_before = last_after = None
    steady_first_before = steady_last_after = None
    lags: list[int] = []
    steady_lags: list[int] = []
    target_rtt_ns = None
    client = None
    try:
        common.set_affinity(cpu)
        result["affinity"] = common.process_affinity(os.getpid())
        if redis is None:
            raise RuntimeError("redis-py is not installed in the selected Python environment")
        adapter = common.load_module(pathlib.Path(adapter_path), "sender_adapter")
        client = redis.Redis(host=host, port=port, db=0, decode_responses=False,
                             socket_connect_timeout=5, socket_timeout=30)
        client.ping()
        interval_ns = 1_000_000_000.0 / rate_hz
        limit = None if steady_records is None else warmup_records + steady_records
        phase_start_ns = time.perf_counter_ns() + 5_000_000
        phase_first_seq = 1
        in_steady = steady_records is not None and warmup_records == 0
        with pathlib.Path(capture).open("rb") as source:
            for seq, line in enumerate(source, 1):
                if limit is not None and seq > limit:
                    break
                if steady_records is not None and warmup_records and seq == warmup_records + 1:
                    warmup_done.set()
                    if not go.wait(go_timeout):
                        raise RuntimeError("parent did not release the steady window "
                                           "(checker did not drain the warm-up)")
                    phase_start_ns = time.perf_counter_ns() + 5_000_000
                    phase_first_seq = seq
                    in_steady = True
                record_bytes = line.rstrip(b"\n")
                deadline_ns = int(phase_start_ns + (seq - phase_first_seq) * interval_ns)
                _pace_until(deadline_ns)
                before_ns = time.perf_counter_ns()
                if first_before is None:
                    first_before = before_ns
                if in_steady and steady_first_before is None:
                    steady_first_before = before_ns
                lag = before_ns - deadline_ns
                lags.append(lag)
                if in_steady:
                    steady_lags.append(lag)
                if send_times is not None and seq < len(send_times):
                    send_times[seq] = before_ns
                adapter.admit(client, namespace, record_bytes, seq)
                after_ns = time.perf_counter_ns()
                if seq == target_seq:
                    target_before.value = before_ns
                    target_rtt_ns = after_ns - before_ns
                    result["target_xadd_id"] = seq
                count = seq
                last_sent.value = count
                last_after = after_ns
                if in_steady:
                    steady_last_after = after_ns
        if steady_records is not None and warmup_records and count <= warmup_records:
            warmup_done.set()
        result["ok"] = count > 0 and (target_seq is None or target_before.value > 0)
    except BaseException as error:
        result["error"] = f"{type(error).__name__}: {error}"
    finally:
        elapsed_ns = max(1, (last_after or 0) - (first_before or 0))
        result.update({
            "records_sent": count,
            "first_xadd_before_ns": first_before,
            "last_xadd_after_ns": last_after,
            "elapsed_send_ns": elapsed_ns if count else None,
            "actual_achieved_rate_hz": max(0, count - 1) * 1e9 / elapsed_ns if count > 1 else None,
            **_lag_summary(lags),
            "target_send_lag_ns": (lags[target_seq - 1]
                                   if target_seq is not None and len(lags) >= target_seq else None),
            "target_xadd_rtt_ns": target_rtt_ns,
            "ru_maxrss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        })
        if steady_records is not None:
            steady_count = len(steady_lags)
            steady_elapsed = max(1, (steady_last_after or 0) - (steady_first_before or 0))
            result["steady"] = {
                "records": steady_count,
                "first_seq": count - steady_count + 1 if steady_count else None,
                "last_seq": count if steady_count else None,
                "first_xadd_before_ns": steady_first_before,
                "last_xadd_after_ns": steady_last_after,
                "elapsed_ns": steady_elapsed if steady_count else None,
                "achieved_rate_hz": (steady_count - 1) * 1e9 / steady_elapsed if steady_count > 1 else None,
                **_lag_summary(steady_lags),
            }
        if client is not None:
            try:
                client.close()
            except BaseException:
                pass
        try:
            send_pipe.send({"kind": "sender_result", "result": result})
            send_pipe.close()
        except (BrokenPipeError, EOFError, OSError):
            pass


def _decode_json(data: Any) -> Any:
    if isinstance(data, bytes):
        data = data.decode("utf-8")
    return json.loads(data)


def _unwrap_option(value: Any) -> tuple[bool, Any]:
    """Return (is_option, payload); preserve None as a valid Option value."""
    if isinstance(value, dict) and value.get("$tag") == "Some":
        if "payload" not in value:
            raise ValueError("serialized Some value has no payload")
        return True, value["payload"]
    if isinstance(value, dict) and value.get("$tag") == "None":
        return True, None
    return False, value


def observer_worker(host: str, port: int, namespace: str, finding: str | None,
                    outputs: list[str], subscribe: list[str] | None, status: list[str],
                    cpu: int | None, report_period: float, stop_event, pipe,
                    send_times=None, lag_range: tuple[int, int] | None = None) -> None:
    """Independent Pub/Sub receiver.

    With ``subscribe is None`` it pattern-subscribes to every output (the
    pilot's latency receiver); otherwise to the named outputs only. With a
    ``finding`` it pairs the staged receipt helper with the direct true Bool
    exactly as the pilot did. It tracks the published ``harness_sequence``
    cursor (and its contiguity), every true Bool, and status outputs. With
    ``send_times`` (the sender's shared XADD-before stamps) it computes the
    per-record send-to-cursor-receipt lag over ``lag_range``.
    """
    helper = common.HELPER_OUTPUT
    cursor_name = common.CURSOR_OUTPUT
    state: dict[str, Any] = {
        "ok": False, "subscribed": False,
        "output_counts": {name: 0 for name in (subscribe if subscribe is not None else outputs)},
        "true_counts": {}, "status_true": {name: 0 for name in status},
        "helper_count": 0, "helper_publication_count": 0, "finding_true_count": 0,
        "first_true": None, "finding_sequence_mismatches": [],
        "journal_invalid_true": 0, "incomplete_true": 0,
        "last_sequence": 0, "cursor_ticks": 0, "cursor_gap": None,
        "last_cursor_received_ns": None, "decode_errors": [], "affinity": None,
    }
    receipts = array.array("q")
    try:
        common.set_affinity(cpu)
        state["affinity"] = common.process_affinity(os.getpid())
        if redis is None:
            raise RuntimeError("redis-py is not installed in the selected Python environment")
        client = redis.Redis(host=host, port=port, db=0, decode_responses=False,
                             socket_connect_timeout=5, socket_timeout=30)
        pubsub = client.pubsub(ignore_subscribe_messages=False)
        prefix = f"{namespace}:out:"
        if subscribe is None:
            pubsub.psubscribe(f"{prefix}*")
            wanted_acks, ack_kind = 1, "psubscribe"
        else:
            pubsub.subscribe(*[prefix + name for name in subscribe])
            wanted_acks, ack_kind = len(subscribe), "subscribe"
        acks = 0
        ready_deadline = time.monotonic() + 10
        while time.monotonic() < ready_deadline and acks < wanted_acks:
            message = pubsub.get_message(timeout=0.25)
            if message and message.get("type") == ack_kind:
                acks += 1
        if acks < wanted_acks:
            raise RuntimeError("Redis Pub/Sub subscription acknowledgement timed out")
        state["subscribed"] = True
        pipe.send({"kind": "observer_ready", "state": dict(state)})
        pending_receipt_sequences: collections.deque[int] = collections.deque()
        pending_direct_true: collections.deque[dict[str, Any]] = collections.deque()
        last_report = time.monotonic()
        while not stop_event.is_set():
            message = pubsub.get_message(timeout=0.05)
            if message and message.get("type") in ("pmessage", "message"):
                received_ns = time.perf_counter_ns()
                try:
                    channel = message["channel"].decode("utf-8")
                    suffix = channel.split(":out:", 1)[1]
                    wire_value = _decode_json(message["data"])
                    is_option, value = _unwrap_option(wire_value)
                    state["output_counts"][suffix] = state["output_counts"].get(suffix, 0) + 1
                    if value is True and not is_option:
                        state["true_counts"][suffix] = state["true_counts"].get(suffix, 0) + 1
                    if finding is not None and suffix == helper:
                        if not is_option:
                            raise ValueError(f"receipt helper is not a serialized Option: {wire_value!r}")
                        state["helper_publication_count"] += 1
                        if value is None:
                            continue
                        if not isinstance(value, dict):
                            raise ValueError(f"receipt helper payload is not a struct: {value!r}")
                        sequence = value.get("sequence")
                        if isinstance(sequence, bool) or not isinstance(sequence, int):
                            raise ValueError(f"receipt helper has invalid sequence {sequence!r}")
                        if value.get("finding") is not True:
                            raise ValueError("receipt helper did not carry finding:true")
                        state["helper_count"] += 1
                        if pending_direct_true:
                            pending_direct_true.popleft()["sequence"] = sequence
                        else:
                            pending_receipt_sequences.append(sequence)
                    elif finding is not None and suffix == finding:
                        if not isinstance(value, bool) or is_option:
                            raise ValueError(f"finding output is not a direct Bool: {wire_value!r}")
                        if value:
                            state["finding_true_count"] += 1
                            sequence = pending_receipt_sequences.popleft() if pending_receipt_sequences else None
                            event = {"finding": finding, "sequence": sequence,
                                     "received_monotonic_ns": received_ns, "direct_payload": value}
                            if sequence is None:
                                pending_direct_true.append(event)
                            if state["first_true"] is None:
                                state["first_true"] = event
                    elif suffix == cursor_name:
                        state["cursor_ticks"] += 1
                        if is_option and value is None:
                            continue
                        if isinstance(value, int) and not isinstance(value, bool):
                            expected = state["last_sequence"] + 1
                            if value != expected and state["cursor_gap"] is None:
                                state["cursor_gap"] = (f"published cursor {value} followed "
                                                       f"{state['last_sequence']}; expected {expected}")
                            state["last_sequence"] = max(state["last_sequence"], value)
                            state["last_cursor_received_ns"] = received_ns
                            if send_times is not None:
                                while len(receipts) <= value:
                                    receipts.append(0)
                                receipts[value] = received_ns
                    elif suffix in state["status_true"] and value is True:
                        state["status_true"][suffix] += 1
                        if suffix == "journal_invalid":
                            state["journal_invalid_true"] += 1
                        else:
                            state["incomplete_true"] += 1
                except BaseException as error:
                    if len(state["decode_errors"]) < 20:
                        state["decode_errors"].append(f"{type(error).__name__}: {error}")
            now = time.monotonic()
            if now - last_report >= report_period:
                state["ok"] = True
                state["unmatched_helper_sequences"] = len(pending_receipt_sequences)
                state["unmatched_direct_true"] = len(pending_direct_true)
                pipe.send({"kind": "observer_state", "state": dict(state)})
                last_report = now
        state["unmatched_helper_sequences"] = len(pending_receipt_sequences)
        state["unmatched_direct_true"] = len(pending_direct_true)
        if pending_direct_true:
            state["finding_sequence_mismatches"].extend(
                {"reason": "no receipt helper matched the true Bool", **event}
                for event in pending_direct_true)
        if pending_receipt_sequences:
            state["finding_sequence_mismatches"].append({
                "reason": "receipt helper had no matching direct true Bool",
                "sequences": list(pending_receipt_sequences)})
        if send_times is not None and lag_range is not None:
            first, last = lag_range
            lags = [(receipts[seq] - send_times[seq]) / 1e6 for seq in range(first, last + 1)
                    if seq < len(receipts) and receipts[seq] and seq < len(send_times) and send_times[seq]]
            state["record_lag_ms"] = {
                "range": [first, last], "n": len(lags),
                "median": statistics.median(lags) if lags else None,
                "p95_nearest_rank": common.percentile_nearest_rank(lags, 0.95),
                "p99_nearest_rank": common.percentile_nearest_rank(lags, 0.99),
                "max": max(lags) if lags else None,
                "definition": "XADD-before to independent receipt of that record's harness_sequence",
            }
        state["ok"] = True
        pipe.send({"kind": "observer_final", "state": dict(state)})
        pubsub.close()
        client.close()
    except BaseException as error:
        state["fatal_error"] = f"{type(error).__name__}: {error}"
        try:
            pipe.send({"kind": "observer_error", "state": dict(state)})
        except (BrokenPipeError, EOFError, OSError):
            pass
    finally:
        try:
            pipe.close()
        except OSError:
            pass


def drain_observer(pipe, current: dict[str, Any]) -> dict[str, Any]:
    while pipe.poll():
        try:
            event = pipe.recv()
        except EOFError:
            break
        if event.get("kind") in ("observer_ready", "observer_state", "observer_final", "observer_error"):
            current.update(event.get("state", {}))
            current["last_observer_message"] = event.get("kind")
    return current


def process_client_ids(client: Any) -> set[int]:
    return {int(item["id"]) for item in client.client_list() if item.get("id") is not None}
