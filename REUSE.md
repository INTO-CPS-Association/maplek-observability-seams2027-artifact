# Extending and applying the observation and monitoring framework to new use cases

## Part 1: Add a property to the screw-detection monitor

We will first see an example of how to extend our specification with an additional property. After an acknowledged model swap, each fresh adaptive detection from the deployed model must have screw entropy at most **0.25 above the candidate mean entropy measured at validation**.

The main [case-study monitor](case-study/trustworthiness_specs/screw-detection/case_study.dsrv) already checks recovery over a window. To check our additional property, the [example monitor](examples/prediction-drift/prediction_drift.dsrv) reuses the case study's domain projection ([`mapping.dsrv`](case-study/trustworthiness_specs/screw-detection/mapping.dsrv), imported via [`examples/prediction-drift/dsrv.toml`](examples/prediction-drift/dsrv.toml)), which turns raw RPIO journal records into a typed `tick` stream of screw-detection events (such as `tick.execution` and `tick.sample`).

On an acknowledged swap, the monitor saves `tick.execution.command.value.effect_model_id`, the command’s `version.global_write_sequence`, and `tick.execution.accepted.result.candidate_avg_entropy`. The output checks the first fresh adaptive sample for that model:

```rust
out prediction_drift: Bool = match((deployed, tick.sample)) {
  (Some(d), Some(s)) ->
    s.first
    && s.result.adaptive_cycle
    && s.detection_sequence > d.after
    && s.result.model_id == d.model
    && is_some_and(s.result.screw_entropy, \v -> v > d.expected + max_drift),
  _ -> false,
}
```

<details>
<summary>Complete monitor and DSRV syntax walkthrough</summary>

```rust
// 1. Imports and ScrewDetection observation contract
use experimental::high_level_dsrv
use schema::{JournalInput, JournalTime}
use domain::{Tick}
use mapping
use std::option::*

in  journal_input: JournalInput
aux tick: Tick<JournalTime> = mapping::tick(journal_input)

const max_drift: Float = 0.25
type DeployedExpectation = Struct<model: Int, after: Int, expected: Float>

// 2. Capture and latch the latest acknowledged deployment
aux new_deployment: Option<DeployedExpectation> = match(tick.execution) {
  Some(e) if e.command.value.effect_acknowledged ->
    match((e.command.value.effect_model_id, e.accepted)) {
      (Some(model), Some(acc)) ->
        map(acc.result.candidate_avg_entropy, \expected -> {
          model,
          after: e.command.version.global_write_sequence,
          expected,
        }),
      _ -> None,
    },
  _ -> None,
}

aux deployed: Option<DeployedExpectation> =
  if tick.journal.new_run then None
  else match(new_deployment) {
    Some(d) -> Some(d),
    None    -> default(deployed[1], None),
  }

// 3. Emitted monitor outputs
out deployment_recorded: Bool = is_some(new_deployment)

out prediction_drift: Bool = match((deployed, tick.sample)) {
  (Some(d), Some(s)) ->
    s.first
    && s.result.adaptive_cycle
    && s.detection_sequence > d.after
    && s.result.model_id == d.model
    && is_some_and(s.result.screw_entropy, \v -> v > d.expected + max_drift),
  _ -> false,
}
```

**How the DSRV syntax works**

- **Modules and imports (`use`):** `experimental::high_level_dsrv` enables the modular, typed DSRV dialect. Because [`examples/prediction-drift/dsrv.toml`](examples/prediction-drift/dsrv.toml) adds the case-study directory to `search`, importing `schema`, `domain`, and `mapping` reuses the existing ScrewDetection observation contract directly without copying it; `std::option::*` imports `Some`, `None`, `map`, `is_some`, and `is_some_and`.
- **Streams, constants, and types (`in`, `aux`, `out`, `const`, `type`):**
  - `in journal_input` declares the external input stream (one journal record per discrete tick `0, 1, 2, ...`).
  - `aux tick` defines an internal (non-emitted) stream projecting each raw journal record into typed MAPLE-K stage facts (`tick.execution`, `tick.sample`, `tick.journal`).
  - `const max_drift` binds a compile-time constant (`0.25`), and `type DeployedExpectation` declares a structural record (`Struct<...>`) for the latched deployment state.
  - `out deployment_recorded` and `out prediction_drift` declare emitted verdict streams, printed by `trustworthiness_checker` as `name[tick] = true|false`.
- **Pattern matching, tuples, and guards (`match`):**
  - `match(tick.execution)` branches on an `Option`. An arm with a guard (`Some(e) if ... ->`) matches only when the option is `Some` *and* the boolean guard holds; `_ ->` is the wildcard fallback for all other ticks.
  - Tuple matches — such as `match((deployed, tick.sample))` — unpack two `Option` values together so the positive branch runs only when both are `Some` on the same tick.
- **Option combinators and lambdas (`\x -> ...`):**
  - `map` applies the anonymous function `\expected -> ...` only when `candidate_avg_entropy` is `Some`, constructing a `DeployedExpectation` record (using shorthand `{ model, expected }` where field and variable names match) and returning `None` otherwise.
  - `is_some_and` evaluates to `true` iff `screw_entropy` is `Some(v)` and satisfies the lambda predicate (`v > d.expected + max_drift`), and `false` when it is `None`.
- **Temporal state across ticks (`deployed[1]` and `default`):**
  - In DSRV, `deployed[1]` reads the value of stream `deployed` from **one tick earlier** (a unit delay). Because tick `0` has no predecessor, `default(deployed[1], None)` supplies `None` on tick `0`.
  - In `deployed`, checking `tick.journal.new_run` resets the state at run boundaries; otherwise each tick either latches `new_deployment` or carries forward `deployed[1]`.
- **The five conjuncts in `prediction_drift`:** when both a latched deployment `d` and a `tick.sample` `s` are present, the property fires iff:
  1. `s.first` — this is the first `cycle_completed` publication of an `Analysis` activation;
  2. `s.result.adaptive_cycle` — the cycle is an adaptive inference cycle;
  3. `s.detection_sequence > d.after` — the `Detections` Knowledge object was written strictly *after* the swap's `ActionCommand` (`version.global_write_sequence`);
  4. `s.result.model_id == d.model` — the detection was produced by the newly deployed model; and
  5. `is_some_and(...)` on `s.result.screw_entropy` — the live entropy exceeds `Legitimate`'s validation mean by more than `0.25`.

</details>

From the repository root, type-check the example and replay the supplied `experiments/rq2/fixtures/recovery-fault.jsonl` and `nominal.jsonl` journals:

```bash
set -e

# 1. Expand and strictly type-check the new specification
tc-expand --check examples/prediction-drift/prediction_drift.dsrv > /tmp/drift-expanded.dsrv

# 2. Replay the recovery-fault journal (expect deployment_recorded + prediction_drift)
trustworthiness_checker examples/prediction-drift/prediction_drift.dsrv \
  --input-config examples/prediction-drift/recovery-fault.json \
  --runtime dataflow \
  --semantics gradual-typed-untimed \
  --execution-policy synchronous \
  --output-stdout > /tmp/drift-fault.out
grep '= true$' /tmp/drift-fault.out

# 3. Replay the nominal journal (expect deployment_recorded only; no drift)
trustworthiness_checker examples/prediction-drift/prediction_drift.dsrv \
  --input-config examples/prediction-drift/nominal.json \
  --runtime dataflow \
  --semantics gradual-typed-untimed \
  --execution-policy synchronous \
  --output-stdout > /tmp/drift-nominal.out
grep '= true$' /tmp/drift-nominal.out
```

The first fault verdict is:

```text
prediction_drift[1030] = true
```

At tick 847 both traces acknowledge model 2 with a validation mean of 0.10. On line 1020 of the fault journal, cycle 39 writes entropy 0.80. Its `cycle_completed` publication on line 1031 exposes that sample at zero-based tick 1030. The sample exceeds 0.35. Cycles 40–42 fire again at ticks 1055, 1080, and 1105. The nominal post-swap entropy stays at 0.10, so its only true output is `deployment_recorded[847] = true`.

Run `./artifact reuse-demo` to verify these verdicts and regenerate the screw-detection declarations byte-for-byte.

---

## Part 2: Apply the observation contract to your own system

This section is a starting point for deploying RPIO and the observation contract on another self-adaptive system across four stages: modelling the loop in RPIO, applying the observation contract, integrating the Trustworthiness Checker, and writing and monitoring specifications.

### 1. Modelling the MAPLE-K loop in RPIO

**RPIO** (`rpclpy`, the RoboSAPIENS Adaptive Platform; Python 3.10+) is a framework for modelling and running MAPLE-K self-adaptive loops. Each stage of the loop (`Monitor`, `Analysis`, `Plan`, `Legitimate`, and `Execute`) is implemented as a separate node with callback handlers; nodes coordinate over a publish/subscribe event bus and share state through a typed **Knowledge** store (either locally in-process for development and offline replay, or over Redis 7+ for distributed deployments).

To model a new loop in RPIO, define typed Knowledge classes for the state shared between stages, implement each stage's callback using typed reads and writes (`read_knowledge(Cls)` / `write_knowledge(obj)` — raw string-key access is not journalled), and wire the nodes' topics and Knowledge backend in node configuration. For full setup instructions, examples, and porting guides, see:
- [`framework/rpio/README.md`](framework/rpio/README.md) ([upstream repository](https://github.com/INTO-CPS-Association/RoboSAPIENS-Adaptive-Platform#readme)) — modelling and running MAPLE-K loops in `rpclpy`, Redis deployment, dashboard, and porting guides.
- [`case-study/managing_system/nodes.py`](case-study/managing_system/nodes.py) — complete working five-stage MAPLE-K loop from the ScrewDetection case study.

*(If your loop is built on a framework other than RPIO, see [Application to general MAPE(L)-K loops (without RPIO)](#application-to-general-mapel-k-loops-without-rpio) below.)*

### 2. Applying the observation contract

Enabling `rpclpy.rpio_observation` automatically records callback activation IDs, causal `caused_by` emission stamps, atomic Knowledge version commits paired with `Phase` `Read`/`Write` records, service milestone records, JSONL `dump()`, and Redis 7 stream persistence. On your loop's side, you supply:
1. **Run and node configuration:** provide `Observation_Config` (`namespace`, `role`, `loop`, and an optional custom `codec` if payloads use tagged unions or `Option` encoding beyond `JsonCodec`). For local Knowledge, create one `MemoryJournal`, call `create_run(namespace, backend=journal)` before constructing any nodes, and pass `observation_backend=journal` to each node. For distributed Knowledge, configure **Redis 7+** (required for preflighted Lua scripts) in `Knowledge_Config` and create the matching Redis run before node construction.
2. **Stage outcomes and evidence citations:** when publishing, pass `evidence={slot: obj}` with the Knowledge objects each callback actually read or wrote, and return the corresponding Python outcome from `rpclpy.rpio_observation.outcomes` — e.g. `Monitored(observation)`, `Nominal()`, `Anomaly(evidence)`, `Generated(plan)`, `Accepted(plan, result)`, `Rejected(plan, result)`, `Applied(plan, effect)`, or `Aborted(reason)` (plus optional `service_started`/`service_completed` markers).
3. **Fail-closed checks:** check `node.observation_failed` so journal write failures are not silently ignored.

*Documentation:* [`framework/rpio/rpclpy/rpio_observation/README.md`](framework/rpio/rpclpy/rpio_observation/README.md) ([upstream `rpio-observation`](https://github.com/INTO-CPS-Association/rpio-observation#readme)), [`case-study/docs/observation-configuration.md`](case-study/docs/observation-configuration.md), and [`case-study/docs/maple-observation-architecture.md`](case-study/docs/maple-observation-architecture.md).

### 3. Integrating the Trustworthiness Checker

The Trustworthiness Checker provides three CLI tools (`trustworthiness_checker`, `tc-expand`, and `generate_rpio_declarations` — prebuilt in the artifact container; native builds require Rust 1.95+ and C build tools). Each `rpio::maplek` monitor instance watches one sequential loop and one fresh run (partition multiple loops by namespace or loop path). To bind your loop's journal to TC:
1. **Declare the schema and generate typed bindings:** describe your encoded Knowledge, message, and trigger types in `observation_schema.json` and run `generate_rpio_declarations observation_schema.json --output declarations.dsrv`.
2. **Define the domain mapping:** add `dsrv.toml`, a clock domain (`schema.dsrv`), and a domain mapping (`mapping.dsrv`) supplying `consumed`, `is_request`, `classify`, `required_publications`, `required_slots`, and `required_outcome_slots` to `rpio::maplek::observe::observe` (or `observe_with_context`).

*Documentation and second worked domain:* [`framework/trustworthiness-checker/docs/src/features/maplek.md`](framework/trustworthiness-checker/docs/src/features/maplek.md) ([upstream docs](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/features/maplek.html)), the complete TurtleBot 4 LiDAR example ([tutorial](framework/trustworthiness-checker/docs/src/tutorials/turtlebot-maplek.md) · [upstream](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/tutorials/turtlebot-maplek.html) · [`examples/turtlebot-maplek/`](framework/trustworthiness-checker/examples/turtlebot-maplek/)), and [`case-study/trustworthiness_specs/screw-detection/README.md`](case-study/trustworthiness_specs/screw-detection/README.md).

### 4. Writing and monitoring specifications

With `mapping.dsrv` in place, author domain properties as `out` streams over your projected `tick` stream (as in Part 1 above):
1. **Validate statically:** run `tc-expand --check <spec.dsrv>` to expand generic `rpio::maplek` instantiations and strictly type-check the specification.
2. **Run offline or online:** execute `trustworthiness_checker` with `--runtime dataflow` (or `semi-sync`), `--semantics gradual-typed-untimed` (or `typed-untimed`), and `--execution-policy synchronous`, pointing `--input-config` at recorded JSONL (`"kind": "rpio-observation-clock-file"`) or live Redis 7 streams (`"kind": "rpio-observation-clock"`, see [`experiments/rq2/driver/adapters/v2.py`](experiments/rq2/driver/adapters/v2.py) for a live Redis example).

*Documentation:* [`write-dsrv-monitor.md`](framework/trustworthiness-checker/docs/src/tutorials/write-dsrv-monitor.md) ([upstream](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/tutorials/write-dsrv-monitor.html)), [`tc-expand.md`](framework/trustworthiness-checker/docs/src/developer-tools/tc-expand.md) ([upstream](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/developer-tools/tc-expand.html)), [`input-configuration.md`](framework/trustworthiness-checker/docs/src/reference/input-configuration.md#rpio-observation-journals) ([upstream](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/reference/input-configuration.html#rpio-observation-journals)), and [`cli.md`](framework/trustworthiness-checker/docs/src/reference/cli.md) ([upstream](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/reference/cli.html)).

### Application to general MAPE(L)-K loops (without RPIO)

The Trustworthiness Checker depends only on the observation journal wire format, not on Python or `rpclpy`. Any MAPE-K or MAPLE-K implementation can reuse the TC monitoring stack by emitting `Phase` and `Knowledge` records matching the observation journal schema (stage activations with activation IDs, causal `caused_by` handoff links, and immutable Knowledge write sequences) to JSONL files or Redis Streams, and then following Stages 3 and 4 above. Loops with all five MAPLE-K roles can use `rpio::maplek::observe` directly; four-stage MAPE-K loops without a separate `Legitimate` stage can either build directly on the lower-level `rpio::journal` and `rpio::journal::state` library modules or emit a pass-through acceptance step. See [`input-configuration.md`](framework/trustworthiness-checker/docs/src/reference/input-configuration.md#rpio-observation-journals) ([upstream](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/reference/input-configuration.html#rpio-observation-journals)) for the exact journal record format.

### RoboSAPIENS stack documentation (included & upstream)

Each component's documentation is included directly in this artifact for offline access, alongside the live upstream documentation:

**RPIO (RoboSAPIENS Adaptive Platform):**
- [`framework/rpio/README.md`](framework/rpio/README.md) ([upstream repository](https://github.com/INTO-CPS-Association/RoboSAPIENS-Adaptive-Platform#readme)) — building a MAPLE-K loop in `rpclpy`, Redis deployment, dashboard, and `rpio-skills` (`rpclpy-port`, `tc-integrate-observation`).
- [`framework/rpio/rpclpy/rpio_observation/README.md`](framework/rpio/rpclpy/rpio_observation/README.md) ([upstream `rpio-observation`](https://github.com/INTO-CPS-Association/rpio-observation#readme)) — `Observation_Config`, `create_run`/`MemoryJournal`/Redis 7, `outcomes`, `evidence=`, custom codecs, `observation_failed`, and `dump()`.
- [`case-study/docs/observation-configuration.md`](case-study/docs/observation-configuration.md) & [`case-study/docs/maple-observation-architecture.md`](case-study/docs/maple-observation-architecture.md) — full working integration (`nodes.py`, `observation_codec.py`, `observation_trial.py`).

**Trustworthiness Checker:**
- [`framework/trustworthiness-checker/README.md`](framework/trustworthiness-checker/README.md) ([upstream repository](https://github.com/INTO-CPS-Association/robosapiens-trustworthiness-checker) · [upstream documentation book](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/)) — building and running TC and overview of the TC book.
- [`framework/trustworthiness-checker/docs/src/features/maplek.md`](framework/trustworthiness-checker/docs/src/features/maplek.md) ([upstream docs](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/features/maplek.html)) — `rpio::maplek`, `rpio::journal`, and `rpio::journal::timing` reference guide.
- [`framework/trustworthiness-checker/docs/src/tutorials/turtlebot-maplek.md`](framework/trustworthiness-checker/docs/src/tutorials/turtlebot-maplek.md) ([upstream docs](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/tutorials/turtlebot-maplek.html)) & [`framework/trustworthiness-checker/examples/turtlebot-maplek/`](framework/trustworthiness-checker/examples/turtlebot-maplek/) — second worked domain (TurtleBot 4 LiDAR occlusion, complete schema, generated bindings, mapping, properties, and traces).
- [`framework/trustworthiness-checker/docs/src/tutorials/write-dsrv-monitor.md`](framework/trustworthiness-checker/docs/src/tutorials/write-dsrv-monitor.md) ([upstream docs](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/tutorials/write-dsrv-monitor.html)) & [`framework/trustworthiness-checker/docs/src/developer-tools/tc-expand.md`](framework/trustworthiness-checker/docs/src/developer-tools/tc-expand.md) ([upstream docs](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/developer-tools/tc-expand.html)) — DSRV authoring and `tc-expand --check`.
- [`framework/trustworthiness-checker/docs/src/reference/input-configuration.md`](framework/trustworthiness-checker/docs/src/reference/input-configuration.md#rpio-observation-journals) ([upstream docs](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/reference/input-configuration.html#rpio-observation-journals)) & [`framework/trustworthiness-checker/docs/src/reference/cli.md`](framework/trustworthiness-checker/docs/src/reference/cli.md) ([upstream docs](https://into-cps-association.github.io/robosapiens-trustworthiness-checker/reference/cli.html)) — offline/live RPIO observation sources and CLI flags (live Redis 7 example in [`experiments/rq2/driver/adapters/v2.py`](experiments/rq2/driver/adapters/v2.py)).
- [`case-study/trustworthiness_specs/screw-detection/README.md`](case-study/trustworthiness_specs/screw-detection/README.md) — ScrewDetection spec layout (`observation_schema.json` → `declarations.dsrv` → `domain.dsrv` → `mapping.dsrv` → `case_study.dsrv`).
