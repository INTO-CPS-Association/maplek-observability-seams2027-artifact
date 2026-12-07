# Direct MAPLE-K observation: producer design

**RPIO exposes actual activations, publications and exact Knowledge versions to
TC through the classic Phase and Knowledge journals, keeping immutable
Knowledge values once and referring to their exact versions from callback steps.** Configuration, trials and tests are in
[observation configuration](observation-configuration.md); the record format
and the producer API are in the `rpio_observation` README of the Adaptive
Platform; the consumer is TC's `rpio-observation-clock` (live) and
`rpio-observation-clock-file` (replay) sources.

## What is observed

- Every registered event or message callback of an observed node is an
  *activation*: a `Start` record before the callback, an `End` record with the
  outcome after it. The callback returns the outcome
  (`Monitored`, `Nominal`, `Anomaly`, `Generated`, `NoPlan`, `Accepted`,
  `Rejected`, `Applied`, `NotApplied`, `Aborted`) naming the Knowledge objects
  it rests on.
- Knowledge accessed through `read_knowledge(cls)` / `write_knowledge(obj)`
  inside an activation is journalled with the exact version read or committed;
  `global_write_sequence` counts Knowledge commits independently of Phase
  records. Callback identities are stable UUIDs.
- Each published event is journalled before it is sent, with the evidence
  slots the callback passes (the objects it read or wrote). The message
  carries provenance stamps so the receiver's `Start` records its cause.
- Service providers mark `service_started` / `service_completed`
  (SV-01..SV-10).

## What is not

Raw rpclpy `read`/`write` calls, the sensor driver and the robot bridge are not
observed. There are no bounds, retention modes or capacity states: the
journal grows with the run, and any observation fault fails the trial instead
of being summarised.

## Where the checks are

TC decodes records and resolves references from immutable Knowledge history. The
protocol findings (unknown or repeated activations, causes that were not
published, topic mismatch, emission order, evidence not acquired by the
activation, evidence that disagrees with the outcome) are TC's
`state_v2::track`, the retained current coordinator behind the native-v2 facade. The application checks (which evidence slots
each event cites and which publications each outcome requires) are DSRV in
[`trustworthiness_specs/screw-detection/evidence.dsrv`](../trustworthiness_specs/screw-detection/evidence.dsrv), over the
types generated from
[`observation_schema.json`](../managing_system/observation_schema.json).
