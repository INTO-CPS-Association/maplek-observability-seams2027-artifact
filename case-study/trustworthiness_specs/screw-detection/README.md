# ScrewDetection Observation Properties

Runnable DSRV specifications for the ScrewDetection MAPLE-K loop built directly
on the Trustworthiness Checker's built-in `rpio::*` standard library
(`rpio::journal`, `rpio::journal::timing`, `rpio::journal::state`,
`rpio::maplek::events`, and `rpio::maplek::observe`). The checker decodes both
schema-version 4 and classic schema-version 2 RPIO observation journals natively
through `rpio-observation-clock-file` and `rpio-observation-clock`.

| File | Content |
|---|---|
| `dsrv.toml` | Module search manifest (`search = ["."]`) for local ScrewDetection modules; `std::*` and `rpio::*` resolve from the checker's built-in library. |
| `observation_schema.json` | The application's observation schema: Knowledge keys and fields, callback `Message` fields, and `Trigger` fields in DSRV type syntax. |
| `declarations.dsrv` | Generated from `observation_schema.json` via `generate_rpio_declarations`; do not edit manually. |
| `schema.dsrv` | Property-facing time domain (`JournalTime`) and observation input alias (`JournalInput`). |
| `domain.dsrv` | The typed domain model, types only: `Event`, `Window`, `LoopState`, `Plan` (`Versioned<CandidateModel>`), `Acceptance`, `Capture`, `Detection`, `Anomaly`, `Proposal`, `Decision`, `Verdict` (Legitimate's validation decision, not the monitor's finding), `Execution` (with `Versioned<ActionCommand>`), `Abort`, `Sample` and the per-tick `Tick`. `Tick.journal` is the library's per-tick facts (`rpio::maplek::observe::Facts`, including `cycle` and `episode` lineage); the other fields are domain facts. |
| `mapping.dsrv` | The mapping from recorded journal evidence to the domain model: the MAPLE-K binding tables (`event_of`, `is_request`, `classify`, `consumed`, `required_publications`, `required_slots`, `required_outcome_slots`), ScrewDetection-only per-activation `Context` (`window`, `completions`, `request`), and `tick`, which composes them with `rpio::maplek::observe::observe_with_context` and projects each tick into a `Tick`. It holds no thresholds or verdicts. |
| `case_study.dsrv` | The requirements: policy constants and predicates, the 21 behavioural checks, 6 stage/episode deadlines, and 11 service-response budget checks evaluated in the SEAMS 2027 paper. Per-budget MF-03 attribution is generated on demand by `experiments/rq1/roots.py` (which maps the historical result key `strengthened` to `case_study.dsrv`). |

## Regenerating declarations

```sh
cargo run --manifest-path /path/to/trustworthiness-checker/Cargo.toml \
  --bin generate_rpio_declarations -- \
  trustworthiness_specs/screw-detection/observation_schema.json \
  --output trustworthiness_specs/screw-detection/declarations.dsrv
```

## Running over a recorded journal

```json
{"sources":{"journal":{
  "kind":"rpio-observation-clock-file", "variable":"journal_input",
  "journal_clock":"python:time.time_ns", "files":["trial.jsonl"], "clock_values":[]
}}}
```

```sh
trustworthiness_checker \
  trustworthiness_specs/screw-detection/case_study.dsrv \
  --input-config trial.json --output-stdout --semantics gradual-typed-untimed \
  --execution-policy synchronous
```

## Reviewer crosswalk: RQ1 fault families

The scope labels below reproduce the paper's fault catalogue. Counts are detected
primary cases / all primary cases in each family, and the names are the distinct
`out` streams actually credited on those detected cases in the RQ1 results. The
plan's historical `expected.strengthened` lists specify eligible outputs; they
are not a record of which output received credit. The candidate
[`case_study.dsrv`](case_study.dsrv) has parity with those checks on the same
captures. The total is **64/70**.

| Family | Paper scope | Detected / total | Observed credited outputs |
|---|---|---:|---|
| MC | Uncertainty availability, validity, and degradation. | 2/3 | `missing_entropy`, `bad_uncertainty` |
| MF-01 | Observation delivery and content. | 2/3 | `protocol_bad`, `lighting_warning` |
| MF-02 | Prerequisites and evidence association. | 3/3 | `bad_association`, `protocol_bad` |
| MF-03 | Missed service deadlines. | 10/10 | `responsibility_late` |
| MF-04 | Inference availability, repetition, and result. | 2/3 | `response_late`, `wrong_model` |
| MF-05 | Request completion. | 2/3 | `protocol_bad`, `bad_association` |
| MF-06 | Episode admission. | 4/4 | `protocol_bad`, `bad_anomaly` |
| MF-07 | Candidate selection and proposal. | 4/4 | `protocol_bad`, `bad_proposal` |
| MF-08 | Candidate validation and evidence. | 4/4 | `bad_validation_evidence`, `bad_uncertainty` |
| MF-09 | Authorisation. | 2/2 | `protocol_bad`, `bad_gate` |
| MF-10 | Retry and abort decisions. | 4/4 | `protocol_bad`, `bad_validation_evidence` |
| MF-11 | Model deployment. | 3/4 | `bad_effect`, `protocol_bad` |
| MF-12 | Termination and outcome reporting. | 4/4 | `protocol_bad`, `bad_effect` |
| MF-13 | Retained cycle evidence and aggregates. | 4/4 | `bad_window`, `bad_validation_evidence` |
| MF-14 | Episode state and retry counters. | 4/4 | `bad_reset`, `retry_budget` |
| MF-15 | Deployed model, commands, and acknowledgements. | 3/4 | `bad_effect` |
| CF | Aborted or unfinished adaptation; failed deployment; partial, ineffective, or regressive recovery; unstable repeated deployment. | 7/7 | `bounded_abort`, `unresolved_degradation`, `bad_effect`, `response_late`, `stability_warning` |

For example, the Listing 1 family member `MF-08-U` has primary case
`mf08u-partial-evidence`; its observed credit is `bad_validation_evidence`,
which calls `complete_evidence` for accepted verdicts. That predicate checks
count, completeness, window matching, and uniqueness. In contrast, the deadline
case `MF-03-08` uses the auxiliary `mf08` rejection reassessment check and the
generated attribution output `mf08_late`, alongside the credited
`responsibility_late`. The auxiliary name refers to the eighth MF-03 budget,
not fault family MF-08. The attribution outputs are generated by `experiments/rq1/roots.py`.

The six remaining primaries are:

- **Missed:** `MF-01-C` (`mf01c-duplicate-observation`), `MF-04-C`
  (`mf04c-repeated-inference`), and `MF-05-C` (`mf05c-duplicate-completion`).
- **Not applicable to the strengthened root:** `MC-04-DEGRADE`
  (`sc08-recovery`), `MF-11-C` (`mf11c-repeated-effect`), and `MF-15-C`
  (`mf15c-extra-acknowledged-command`).

For the separate RQ3 capability-ablation evaluation, see the C1–C9 comments in
[`experiments/rq3/consistency.dsrv`](../../../experiments/rq3/consistency.dsrv):
C1–C9 correspond respectively to `p1_status`/`p1_violation` through
`p9_status`/`p9_violation`. These consistency checks and their status outputs
are distinct from the RQ1 fault-family credit mapping above.
