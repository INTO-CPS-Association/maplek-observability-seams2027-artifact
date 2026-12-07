# Observation journal: configuration, records and tests

This page is the operational reference for the producer described in
[Direct MAPLE-K observation](maple-observation-architecture.md). The producer
is the `rpio_observation` package of the RoboSAPIENS Adaptive Platform (its
README documents the API); this repository supplies the application side.

| File | Role |
|---|---|
| [`managing_system/nodes.py`](../managing_system/nodes.py) | The five nodes. Each callback returns an `rpio_observation.outcomes` object and names the Knowledge objects each published event is about. |
| [`managing_system/observation_schema.json`](../managing_system/observation_schema.json) | The types of the Knowledge values and messages, in DSRV type syntax. The application codec reads it to encode declared types. |
| [`managing_system/observation_codec.py`](../managing_system/observation_codec.py) | Encodes typed Knowledge, triggers and publications on the classic journal; validates named evidence keys. |
| [`managing_system/observation_trial.py`](../managing_system/observation_trial.py) | One observed trial: create the run, build the nodes, run a workload, shut down, check failures, dump. |
| [`simulation.py`](../simulation.py) | `python simulation.py --observe OUT [--redis HOST:PORT]` runs the simulated loop as one trial. |

## Configuration

`Observation_Config` in
[`managing_system/config.yaml`](../managing_system/config.yaml) is the
template of a trial, not a node setting. `trial_config()` copies it into every
node section with a fresh `namespace` and the application codec:

```yaml
Observation_Config:
  namespace: trial-0042          # added per trial
  loop: [screw_detection]        # carried by every activation
  # role, producer: default to the node class name
```

Nodes built from the file directly are not observed. With `knowledge_type:
redis` the journal lives in the same Redis as Knowledge; with `local` the
trial passes one shared `MemoryJournal` as `observation_backend=`. There are no
size limits, retention modes or enable flags: a run is retained in full.

## A trial

```python
trial = ObservedTrial.open(trial_config(config, namespace=fresh_namespace()), out, "name")
trial.build(build_nodes)      # create_run happened in open(), before any node exists
...                           # workload; trial.current(InPlanning) paces it
record = trial.finish()       # shutdown, observation_failed check, dump -> out/name.jsonl
```

`finish()` raises `TrialFailed` (and writes no journal) when any node's
`observation_failed` is set or a callback raised. `name.trial.json` records
the namespace, epoch, backend clock, record count and SHA-256 of the dump.

## Records

Journal records use the classic schema-2 wire format. Every committed object
has one typed `Knowledge` record containing its reference, value and writer.
Phase `Read`, `Write`, `Event` and `End` records cite exact references through
`Nothing`, `One` or `Several`; values are resolved from the Knowledge journal.
The callback API retains named evidence slots, checked by the application codec;
the property facade recovers those names from the declared Knowledge keys.
Declared optional fields use tagged `Some`/`None` values.

Phase and Knowledge streams keep separate Redis cursors. JSONL export merges
admission times, with Knowledge first when an atomic write gives both records
one timestamp. The export line number is a replay position, independent of
Knowledge version identity and callback UUIDs.

## Service boundaries (SV-01..SV-10)

The ten services and their budget leaves MF-03-01..10 are listed below.
The wider elicitation draft is retained on the local
`research/seams-screw-experiments-20261012` branch.
The producer records only where each provider starts and delivers. Budgets,
clock choice, applicability and correctness are DSRV's.

| Service | Provider callback | Started | Completed |
|---|---|---|---|
| SV-01 observation | Monitor | callback entry | after `observation_recorded` |
| SV-02 inference | Analysis | callback entry | after the `Detections` write |
| SV-03 application completion | Analysis | callback entry | after `detection_completed` |
| SV-04 episode admission | Analysis | admission branch taken | after `anomaly_detected` |
| SV-05 proposal | Plan | callback entry | after `plan_generated`; `NotDelivered` when Plan aborts instead |
| SV-06 re-evaluation | Legitimate | before the candidate re-evaluation loop | after the loop |
| SV-07 authorization | Legitimate | accept branch taken | after `plan_validated` |
| SV-08 retry request | Legitimate | reject-within-budget branch taken | after `plan_rejected` |
| SV-09 deployment | Execute | before `swap_model` | after the `ActionCommand` write |
| SV-10 terminal outcome | Execute / Plan / Legitimate | success commit / abort branch taken | after `plan_executed` / `adaptation_aborted` |

Branch-conditional services (SV-04, SV-07, SV-08, SV-10) have no records when
their branch is not taken.

## Tests

```bash
export PYTHONPATH=/path/to/RoboSAPIENS-Adaptive-Platform:$PWD:$PWD/tests
python -m pytest tests                       # memory trial, schema, failure path
SD_TEST_REDIS=127.0.0.1:6379 python -m pytest tests/test_observation_trials.py
```

The Redis trial test needs a Redis server of its own: a Redis-transport trial
refuses a server on which another deployment subscribes to the loop's
channels. Start one with `podman run -d --rm -p 127.0.0.1:16379:6379 redis:7`.
