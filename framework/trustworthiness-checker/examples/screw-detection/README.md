# ScrewDetection observation properties

Runnable specifications for the ScrewDetection MAPLE-K loop, built on the
checker's built-in `rpio::*` library (`rpio::journal`,
`rpio::journal::timing`, `rpio::journal::state`, `rpio::maplek::events` and
`rpio::maplek::observe`). The checker reads schema-version 4 and legacy
schema-version 2 RPIO observation journals natively through
`rpio-observation-clock-file` and `rpio-observation-clock`; no adapter module
is needed.

| File | Content |
|---|---|
| `dsrv.toml` | Module search manifest (`search = ["."]`) for the local modules; `std::*` and `rpio::*` are built into the checker. |
| `observation_schema.json` | The application's observation schema: each Knowledge key's fields, and the fields of the messages callbacks send (`Message`) and receive (`Trigger`), in DSRV type syntax. |
| `declarations.dsrv` | Generated from `observation_schema.json`; do not edit. The Knowledge types and union, `Message`, `Trigger`, and one accessor per key. |
| `schema.dsrv` | Property-facing time domain (`JournalTime`) and observation input alias (`JournalInput`). |
| `screw_detection_maplek.dsrv` | The loop's MAPLE-K binding tables: `Event`, `event_of`, `request_topic`, `is_request`, `classify`, `consumed`, `required_publications`, `required_slots` and `required_outcome_slots`. |
| `evidence.dsrv` | The typed `Tick` the root reads, projected from `rpio::maplek::observe::observe_with_context` with per-activation ScrewDetection context and constant-size startup state. Facts are values, never verdicts. |
| `strengthened.dsrv` | The strengthened properties, including the ten MF-03 responsibility budgets. |

The root's boundaries are:

- the request boundary is the application's external request: a Monitor
  Start on topic `sensor_data_received` that no publication woke.
  `Capture.request` exposes the recorded request message, including its
  `detection_type`; comparing it with the frame is a property's choice;
- a `Detection` is causally matched when its acquired `FrameRef` tuple
  (version, value and writer) is exactly the one the waking observation cited;
- a Start of a role other than Monitor with no waking emission (such as an
  Execute woken by a `plan_validated` no Legitimate published) breaks the
  sensing or adaptation protocol (`protocol.sensing_ok`,
  `protocol.adaptation_ok`, combined in `protocol.followed`). It is a
  deployment protocol fact, not a journal-integrity finding;
- a publication without the evidence slots its role and topic require, or an
  End outcome field naming a version of another key than it requires
  (`protocol.missing_evidence`), makes the journal invalid from then on, as a
  coordinator finding does; a successful End whose activation did not publish
  what its outcome requires is `protocol.missing_publication`;
- every response deadline is one `std::timing::deadline_within` or
  `std::timing::deadline` call, which reads
  the Tick's `clock` (the held "now" and the record's own instant), and
  continuous degradation windows use `std::timing::while_clock`.

## Recovery assessment after an execution

`plan_executed` with an effect model opens a recovery that counts fresh
samples: the first cycle completion of an adaptive Analysis whose detection
was written after that execution's command
(`command_version.global_write_sequence`), by the deployed model, with entropy
in [0, 1]. An outer Analysis that started before the swap and completes after
it does not count. At the tenth or a later fresh sample, once a full, coherent
window written after the execution is available, the assessment closes:
`unresolved_degradation` if that window's average is still above the
threshold, otherwise none. Until then `recovery_pending` stays true.

A second applied execution before the assessment closes replaces it: the
earlier swap then never receives a verdict. An applied execution with no
effect model clears the pending assessment and opens no new one.

## Retained state

Nothing is capped. The coordinator (`rpio::journal::state`) keeps the
callbacks in flight, each publication on a consumed topic
(`observation_recorded`, `anomaly_detected`, `plan_rejected`,
`plan_generated`, `plan_validated`) until the first Start it wakes, and the
latest write of every key; a publication on any other topic, such as
`cycle_completed`, is never kept. A run boundary (`new_run`, an epoch change)
clears stale activations and pending publications while preserving startup
Knowledge writes. Each deadline keeps its open waits. Other state is constant
size. `startup_incomplete` reports a trial whose first workload Start comes
before the four loop-state keys and the active model were written;
`journal_incomplete` reports `Incomplete` journal records.

## Run over a capture

Regenerate `declarations.dsrv` when the schema changes, from the repository
root:

```sh
cargo run --bin generate_rpio_declarations -- \
  examples/screw-detection/observation_schema.json \
  --output examples/screw-detection/declarations.dsrv
```

`strengthened.dsrv` takes `in journal_input: JournalInput` and
resolves its local modules through `dsrv.toml`. A replay configuration names
the capture and the clock that stamped it:

```json
{"sources":{"journal":{
  "kind":"rpio-observation-clock-file", "variable":"journal_input",
  "journal_clock":"redis.server.time", "files":["trial.jsonl"]
}}}
```

A schema-4 record names its own clock, which must be the configured one; a
schema-2 record names none and is read with it. Add `capture_checks`
(`{records, sha256, journal_clock}` per file) to refuse a capture that differs
from the frozen one.

```sh
cargo run --bin trustworthiness_checker -- \
  examples/screw-detection/strengthened.dsrv \
  --input-config trial.json --output-stdout --runtime dataflow
```

The live source is `rpio-observation-clock`, with the producer's
`phase_stream` and `knowledge_stream`, its clock label and an optional clock
period. The root runs on the `dataflow` runtime.
