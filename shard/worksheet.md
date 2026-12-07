# SHARD analysis tables

## T01: Repository grounding

| Evidence | Small excerpt | Why it matters |
|---|---|---|
| [Analysis.analysis](../case-study/managing_system/nodes.py#L192) | `corr.emit(self, "detection_completed", det_msg)` | Application delivery occurs before internal adaptation processing. |
| [Analysis.analysis](../case-study/managing_system/nodes.py#L204) | `if screw_entropy is None:` | Missing evidence skips the entropy update; absence is not numeric zero. |
| [Analysis.analysis](../case-study/managing_system/nodes.py#L231) | `avg > self.entropy_threshold` and `len(hist.values) >= self.entropy_window_size` | Episode admission needs a full window and no active planning episode. |
| [Plan.planner](../case-study/managing_system/nodes.py#L278) | `alternatives = [mid for mid in allowed if mid != active.model_id]` | Candidate must differ from deployed model; no alternative terminates by abort. |
| [Plan.planner](../case-study/managing_system/nodes.py#L291) | `self.candidate_model_id if self.candidate_model_id in alternatives else alternatives[0]` | Rejection does not rotate through previously untried candidates. |
| [Legitimate.legitimizer](../case-study/managing_system/nodes.py#L366) | `accept = beats_current or clears_threshold` | Acceptance can mean improvement without eliminating degradation. |
| [Legitimate.legitimizer](../case-study/managing_system/nodes.py#L390) | `if replans.count <= self.max_replans:` | With budget R, rejection R+1 aborts rather than requesting another retry. |
| [Execute.executer](../case-study/managing_system/nodes.py#L443) | `ss.CORE.swap_model(result.candidate_model_id)` | Deployment is distinct from validation and from retained Knowledge. |
| [CORE routing](../case-study/managed_system/core.py#L197) | `adaptive is None or detection_type in adaptive` | Legacy simulation adapts all tasks; real/lightbox task routing must not be inferred from it. |
| [CORE.swap_model](../case-study/managed_system/core.py#L234) | `self.detector.model_id = model_id` | Current effector changes the detector model, not illumination. |
| [SensorPublisher.wait_idle](../case-study/simulation.py#L77) | `"""Admit no new work before the cycle and any adaptation episode end.` | Simulation scheduling is not an application-facing service. |
| [correlation.emit](../case-study/managing_system/correlation.py#L60) | `node.publish_event(event, payload, evidence=evidence or {})` | Business correlation and observation evidence are supplied at publication. |
| [Execute.executer](../case-study/managing_system/nodes.py#L452) | `cmd.effect_model_id = ss.CORE.detector.model_id` | A local detector-field read supplies the acknowledgement, which Execute retains in `ActionCommand`; this is not independent physical-effect confirmation. |
| [SimulatedDetector._entropy](../case-study/managed_system/adapters/sim.py#L86) | `return float(np.clip(abs(brightness - optimum) / 150.0, 0.02, 0.95))` | Correct simulation output occupies a narrower range than the normalized metric's interface domain. |

## T02: Bounded scenarios

| ID | Role | Provenance mode | Execution status | Intended architecture outcome |
|---|---|---|---|---|
| SC-01 | CleanBaseline | environment-controlled | CapturableNow | W healthy adaptive cycles; deliver detections, maintain evidence, no unnecessary episode. |
| SC-02 | CleanBaseline | deterministic-refined | CapturableNow | One non-adaptive task cycle with a task-aware adapter; fixed task model, detection delivery, no adaptive history or swap. |
| SC-03 | CleanBaseline | response-controlled | RequiresControlledFixture | Full degraded window; first candidate accepted; acknowledged deployment, clean evidence restart and subsequent healthy window. |
| SC-04 | CleanBaseline | response-controlled | RequiresControlledFixture | One legitimate rejection; the same candidate re-proposed on a **changed evidence window** (a different plan under the retry contract), accepted, then successful adaptation and healthy follow-up. |
| SC-05 | ManagedCondition | response-controlled | RequiresControlledFixture | Evidence starvation for W requests, then W valid observations; detection delivery continues, no fabricated entropy; resume evidence accumulation. |
| SC-06 | ManagedCondition | response-controlled | RequiresControlledFixture | One finite normalized uncertainty sample outside [0,1] among otherwise valid cycles; label producer invalidity and retained propagation as one managed-system failure. No separate containment obligation assumed. |
| SC-07 | Layer1Environment | environment-controlled | CapturableNow | Independent illumination excursion followed by restoration; scenario/environment dimension only, not a primary managed-condition class. Brightness diagnostics do not justify primary coverage. |
| SC-08 | ManagedCondition | response-controlled | RequiresControlledFixture | Valid-domain uncertainty degradation at fixed illumination; SC-08a/b up to two separately classified episodes, including accepted improvement that may remain degraded; SC-08c an oscillating condition with three episodes within 6W cycles, for the stability budget. |
| SC-09 | ClosedLoopFailure | response-controlled | RequiresControlledFixture | Two branches: SC-09a R+1 justified rejections, each retry on a changed evidence window, then cancel; SC-09b no distinct candidate. Bounded abort releases planning but does not achieve adaptation. A capture of the current planner's immediate identical retries contains latent MF-07-S. |
| SC-10 | PropertyConformance | deterministic-refined | RequiresControlledFixture | Isolated causal replay/duplicate at a declared handoff; establish expected architecture handling for later conformance work, without consulting properties. Not a primary derivation source. |

## T03: Stable UML-style activity steps

| Step | Activity / responsibility transfer |
|---|---|
| T01 | External requester submits one admitted task and cycle identity (boundary BSV-01). |
| T02 | Monitor obtains frame/metadata from CORE and publishes observation (SV-01); retain cycle evidence (KSV-01). |
| T03 | Analysis resolves task model and obtains detection/uncertainty (SV-02); retain result (KSV-01). |
| T04 | Analysis releases `detection_completed` to application consumers (SV-03). |
| T05 | Adaptive, present evidence: update bounded window/average and rolling images (KSV-01); if eligible admit episode (SV-04, KSV-02). |
| T06 | Plan selects distinct approved candidate and transfers it to Legitimate (SV-05, KSV-02). |
| T07 | Legitimate obtains candidate re-evaluation on retained frames (SV-06, KSV-01). |
| T08 | Legitimate accepts and authorizes Execute (SV-07, KSV-02), or rejects and requests retry (SV-08, KSV-02). |
| T09 | Execute requests deployment; observes detector model acknowledgement (SV-09). |
| T10 | Execute commits deployed state, resets evidence and closes planning (KSV-03, KSV-01, KSV-02); announces `plan_executed` (SV-10). |
| T11 | Plan or Legitimate terminates unsuccessful episode via `adaptation_aborted` (SV-10, KSV-02). |
| T12 | Subsequent requests repeat T01–T05 to observe the new model and condition lifecycle; do not infer recovery from an acknowledgement alone. |

## T04: Stable UML-style activity steps

| Scenario | Bounded activity sequence and branch |
|---|---|
| SC-01 | W × T01–T05; T05 retains evidence but does not admit an episode. |
| SC-02 | T01–T04; skip T05–T11; fixed routing explicitly checked. |
| SC-03 | W × T01–T05; T06,T07,T08-accept,T09,T10; W × T12. |
| SC-04 | W × T01–T05; T06,T07,T08-reject; ≥1 × T01–T05 (evidence changes); T06 same candidate,T07,T08-accept,T09,T10; W × T12. |
| SC-05 | W × T01–T04 with absent uncertainty; W × T01–T05 valid/healthy; no episode assumed. |
| SC-06 | W+1 × T01–T05; current T05 appends present numeric evidence. Record invalid-sample history/average/anomaly propagation; do not infer a second fault or qualified recovery from this horizon. |
| SC-07 | W normal, W excursion, W restored × T01–T05; if eligible, T06–T10 or T11, separately label each episode (maximum two). |
| SC-08a/b | Up to 4W × T01–T05 including post-action evidence; each of at most two episodes follows T06–T10 or T11. |
| SC-08c | Up to 6W × T01–T05 with an oscillating condition; three episodes each follow T06–T10. |
| SC-09a | W × T01–T05; R × (T06,T07,T08-reject, ≥1 × T01–T05); T06,T07,T11 on final rejection. |
| SC-09b | W × T01–T05; T06 detects empty alternatives, T11; no T07–T10. |
| SC-10 | SC-03 skeleton; one declared occurrence replayed/duplicated; no implicit Cartesian product of perturbations. |

## T05: Observable services

| ID | Provider → consumer | Responsibility / observable contract |
|---|---|---|
| BSV-01 | External requester → Monitor | Admissible serial task request; **assumption boundary**, not a primary service. |
| SV-01 | Monitor/CORE → Analysis | Capture and deliver the requested cycle's frame reference, task and measured metadata. |
| SV-02 | Analysis/CORE → evidence consumers | Route the task to the proper model and provide detection/uncertainty with honest absence semantics. |
| SV-03 | Analysis → application | Deliver completed detection access for that request independently of adaptation termination. |
| SV-04 | Analysis → Plan | Admit an eligible adaptation episode, once, with its triggering evidence. |
| SV-05 | Plan → Legitimate | Supply an approved candidate distinct from the deployed model, with attempt identity. After a rejection, supply a plan that differs from the rejected one in candidate or justifying evidence, or cancel (retry contract). |
| SV-06 | CORE/Legitimate → authorization decision | Re-evaluate candidate over the intended evidence window with provenance and completeness. |
| SV-07 | Legitimate → Execute | Authorize the candidate justified by this attempt's evidence. |
| SV-08 | Legitimate → Plan | Justified rejection requests replanning within budget; Plan then owes a different plan or cancellation. |
| SV-09 | Execute/CORE → managing loop | Apply the authorized model and observe its local effect. Retaining the acknowledgement is KSV-03, not a separate SV-09 report obligation (Q1). |
| SV-10 | Plan/Legitimate/Execute → episode consumers | Truthful terminal outcome: executed or bounded abort, not interchangeable success signals. |
| KSV-01 | Monitor/Analysis/Execute → Analysis/Legitimate | **Cycle evidence:** frame, detection, bounded aligned history, average, rolling frames; retain usable association and reset on deployment. |
| KSV-02 | Analysis/Plan/Legitimate/Execute → episode participants | **Adaptation episode state:** planning, candidate, attempt, validation and retry count; start, retry, terminate and next-episode reset. |
| KSV-03 | Execute → subsequent Analysis/Execute | **Deployed action state:** active model, command, observed effect and its local acknowledgement, and acknowledged attempt; support model selection and duplicate-effect suppression. |

## T06: SHARD worksheet

| Service | Omission (O) | Commission (C) | Early (E) | Late (L) | Value (V) |
|---|---|---|---|---|---|
| SV-01 | MF-01-U missing/partial admitted observation | MF-01-C extra observation | MF-02-OBS TC announce before frame available | MF-03-01 TB overdue; MF-02-OBS TC obsolete cycle | MF-01-V wrong content; MF-02-OBS wrong cycle association |
| SV-02 | MF-04-U absent computation/result | MF-04-C unsolicited/duplicate computation/result | MF-02-INF TC before correct frame/model ready | MF-03-02 TB overdue; MF-02-INF TC obsolete result | MF-04-V wrong task/model/result; MF-02-INF wrong cycle association; honest invalid producer evidence is MC-02 |
| SV-03 | MF-05-U no completion for completed detection | MF-05-C duplicate/unrequested completion | MF-05-T TC before result readable | MF-03-03 TB overdue; MF-05-T TC wrong-cycle completion | MF-05-T another request's completion; same association leaf, not a second value leaf |
| SV-04 | MF-06-U eligible episode not admitted | MF-06-C ineligible/overlapping episode | MF-06-T TC before evidence ready | MF-03-04 TB overdue; MF-06-T TC no-longer-current evidence | MF-06-V incorrect eligibility computation; MF-06-T wrong triggering episode/evidence association |
| SV-05 | MF-07-U missing required proposal | MF-07-C extra proposal outside live attempt | MF-02-PROP TC before admission/retry | MF-03-05 TB overdue; MF-02-PROP TC closed-episode proposal | MF-07-S incumbent/unapproved selection, or re-proposal identical to the rejected plan; MF-07-V selected candidate altered in transfer; MF-02-PROP wrong attempt |
| SV-06 | MF-08-U missing/partial evidence | MF-08-C duplicate/additional evidence | MF-08-T TC score before candidate/window fixed | MF-03-06 TB overdue; MF-08-T TC obsolete window | MF-08-V wrong scoring model/aggregate/completeness; MF-08-T foreign candidate/window association |
| SV-07 | MF-09-W justified authorization withheld | MF-09-U unsound permission | MF-09-U TC before assessment complete | MF-03-07 TB overdue; MF-09-U TC obsolete attempt authorized | MF-09-U unjustified permission/wrong candidate; MF-09-W incorrect denial of justified permission |
| SV-08 | MF-10-U justified retry not requested | MF-10-C spurious/duplicate/beyond-budget retry | MF-10-T TC before rejection established | MF-03-08 TB overdue; MF-10-T TC after termination | MF-10-V incorrect retry disposition; MF-10-T wrong rejection association |
| SV-09 | MF-11-U authorized effect absent | MF-11-C repeated/unauthorized effect | MF-11-T TC before permission | MF-03-09 TB overdue; MF-11-T TC superseded attempt | MF-11-V wrong model applied or observed |
| SV-10 | MF-12-U missing terminal announcement | MF-12-C duplicate/conflicting announcements | MF-12-T TC success before effect/state commit | MF-03-10 TB overdue; MF-12-T TC obsolete episode | MF-12-V false outcome/reason; MF-12-T wrong episode |
| KSV-01 | MF-13-U missing evidence write/reset | MF-13-C duplicate entry/extra frame | MF-13-T TC premature reset | N/A: no independent storage deadline; consuming transfer TB or stale-read TC | MF-13-V wrong aggregate/content; MF-13-T misaligned cycle/model/window |
| KSV-02 | MF-14-U missing lifecycle write/reset | MF-14-C extra attempt/counter update | MF-14-T TC premature reset/closure | N/A: no independent persistence deadline; consuming-service timing owns delay | MF-14-V wrong flag/counter; MF-14-T wrong identity/candidate/result association |
| KSV-03 | MF-15-U missing deployed state/command/acknowledgement | MF-15-C extra acknowledged command state | MF-15-T TC committed action before effect | N/A: no independent persistence deadline; subsequent stale use is TC at consumer | MF-15-V retained model/acknowledgement differs from observed effect; MF-15-T wrong acknowledged attempt |

## T07: Occurrence-specific applicability and exclusions

| ID | Occurrence / guideword scope | N/A rationale |
|---|---|---|
| NA-04 | SC-01.T05.SV-04 O | Healthy evidence activates no episode-admission obligation; Commission remains applicable. |
| NA-05 | SC-02.T05–T11 adaptive services, all | Non-adaptive task must not enter this path; unsolicited activation is considered at SV-04 C, not phantom downstream services. |
| NA-06 | SC-05 absent-evidence T05.KSV-01 O (append only) | No qualifying entropy exists to append; initial frame/detection retention remains applicable. |
| NA-07 | SC-05 absent-evidence T05.SV-04 O | Starvation alone does not satisfy the existing full degraded-window admission rule. |
| NA-08 | SC-09b.T07.SV-06 all | No distinct candidate exists to evaluate. |
| NA-09 | SC-09b.T08.SV-07 and SV-08 all | Planner aborts before a legitimacy decision; no authorization/retry obligation. |
| NA-10 | SC-09a final rejection T08.SV-08 O | Budget exhaustion requires terminal abort, not another retry. Commission beyond budget remains applicable. |
| NA-11 | SC-09a/b.T09.SV-09 O | No authorized action exists; absent execution is correct, unsolicited execution remains a fault. |
| NA-12 | SC-09a/b.T10.KSV-03 O (deployment write only) | Abort must preserve deployed model; no new acknowledged action is owed. |
| NA-13 | All successful T08.SV-08 O; all rejected T08.SV-07 O | Success does not require retry; rejection does not require authorization. |

## T08: ManagedCondition population

| ID / class | Activation and class-specific lifecycle | Variants / consequence tags | Impact; derivation |
|---|---|---|---|
| MC-01 / MC-01-STARVE Evidence starvation | Opens on absent qualifying uncertainty on an admitted adaptive cycle; SC-05 sustains W requests. Closes after W consecutive adaptive cycles with valid qualifying uncertainty, not merely episode termination. Full-window readiness is separately recorded. | no qualifying detection, ambiguous detection; `evidence-gap`; never impute zero | I1/I2; M + SC-05.T03–T05 + SV-02/KSV-01 + Analysis missing branch |
| MC-02 / MC-02-DOMAIN Finite out-of-domain uncertainty | Opens on finite normalized uncertainty outside [0,1]. Closes when no out-of-domain sample remains in the retained window: W consecutive in-domain samples after the last invalid one, or an evidence reset on deployment. The next valid sample alone does not close it. | below 0 / above 1; history, average and anomaly propagation; `evidence-contaminated`, `unnecessary-adaptation`; NaN/infinity excluded | I1/I2; M + SC-06.T03–T05 + SV-02/KSV-01 + metric interface |
| MC-04 / MC-04-DEGRADE Uncertainty degradation | Opens on a full valid-domain degraded window. Closes on a full window of W valid samples whose average is at most θ (the same test as `recovered`), not on a swap or improvement alone. | step/ramp/persistent; recurrence opens a new condition; `unrecovered` after adequate observation | I1/I2/I3; M + SC-08.T05/T12 + SV-04/KSV-01 + relaxed gate |

## T09: ManagingLoopFault population

| Family / responsibility | Leaf IDs and materially distinct activation/meaning | Consequence tags and descriptive leaf impact |
|---|---|---|
| MF-01 Observation transfer | **MF-01-U** required observation unavailable/partial; **MF-01-C** spurious/repeated observation; **MF-01-V** wrong frame content/task/metadata, association otherwise correct | U: evidence-gap (I1); C/V: evidence-contaminated (I1) |
| MF-02 Causal handoff association | **MF-02-OBS** SV-01 observation availability/cycle; **MF-02-INF** SV-02 inference frame/model readiness/result cycle; **MF-02-PROP** SV-05 live episode/attempt proposal. Each retains premature/stale/foreign-identity variants | OBS/INF: evidence-contaminated (I1); PROP: adaptation-blocked (I2) |
| MF-03 Engineering service budgets | **MF-03-01** Monitor observation; **MF-03-02** Analysis/CORE inference; **MF-03-03** Analysis application completion; **MF-03-04** Analysis admission; **MF-03-05** Plan proposal; **MF-03-06** CORE/Legitimate re-evaluation; **MF-03-07** Legitimate authorization; **MF-03-08** Legitimate retry; **MF-03-09** Execute/CORE deployment and effect; **MF-03-10** terminal provider (Execute success / Plan or Legitimate abort) | 01/02/06: evidence-gap (I1); 03: application-blocked (I3); 04/05/07/08/10: adaptation-blocked (I2); 09: adaptation-blocked (I3). Provisional simulation budgets on responsibility-transfer contracts (Q4) |
| MF-04 Detection and routing | **MF-04-U** required result unavailable/false absence; **MF-04-C** unsolicited/repeated computation/result; **MF-04-V** wrong task model/result or altered admitted uncertainty | U: evidence-gap (I1/I3); C: evidence-contaminated (I1); V: misrouted/evidence-contaminated (I1/I3) |
| MF-05 Application completion | **MF-05-U** owed completion unavailable; **MF-05-C** spurious/repeated completion; **MF-05-T** premature/stale/foreign-request completion | U: application-blocked (I3); C/T: evidence-contaminated (I3). Wrong request is association, not a redundant V leaf |
| MF-06 Episode admission | **MF-06-U** eligible episode withheld; **MF-06-C** ineligible/overlapping episode; **MF-06-T** premature/stale/wrong-associated admission; **MF-06-V** incorrect eligibility calculation on correctly associated admitted evidence | U: adaptation-blocked; C: unnecessary-adaptation; T/V: either, according to trace (all I2) |
| MF-07 Candidate selection and transfer | **MF-07-U** required proposal unavailable; **MF-07-C** unsolicited/repeated proposal; **MF-07-S** incumbent/unapproved selection, or a re-proposal identical to the rejected plan (same candidate, unchanged evidence); **MF-07-V** correctly selected candidate changed at transfer, identity otherwise intact | U/S/V: adaptation-blocked; C: unnecessary-adaptation (all I2); wrong-deployment is downstream, not another primary leaf |
| MF-08 Candidate evidence | **MF-08-U** required evidence unavailable/partial; **MF-08-C** duplicate/additional evidence; **MF-08-T** premature/stale/foreign-window evidence; **MF-08-V** incorrect score/model/aggregate/completeness with correct association | U: evidence-gap (I1/I2); C/T/V: evidence-contaminated/authorization-unsound (I1/I2) |
| MF-09 Authorization | **MF-09-W** justified authorization withheld; **MF-09-U** unsound authorization, including spurious, repeated permission outside its obligation, premature, stale or wrong-candidate permission when first observable here | W: adaptation-blocked (I2); U: authorization-unsound (I3). No duplicate direction-specific authorization leaves |
| MF-10 Rejection/retry | **MF-10-U** justified retry unavailable; **MF-10-C** spurious/repeated/beyond-budget retry; **MF-10-T** premature/stale/foreign-rejection retry; **MF-10-V** wrong disposition given current correct rejection evidence | U: adaptation-blocked; C: unnecessary-adaptation; T/V: either (all I2) |
| MF-11 Deployment effect | **MF-11-U** authorized effect not applied; **MF-11-C** spurious/repeated effect; **MF-11-T** premature/superseded-attempt effect; **MF-11-V** wrong model applied or observed | U: adaptation-blocked; C: duplicate-effect/wrong-deployment; T/V: wrong-deployment/state-divergence (all I3). A missing or false retained acknowledgement is MF-15 (Q1) |
| MF-12 Terminal outcome | **MF-12-U** required terminal announcement unavailable; **MF-12-C** repeated/conflicting terminal announcements; **MF-12-T** premature/stale/wrong-episode terminal announcement; **MF-12-V** incorrect success/abort/reason | U: adaptation-blocked (I2); C/T/V: state-divergence (I2/I3). Success/abort and terminal provider remain explicit variants |
| MF-13 Cycle evidence | **MF-13-U** required write/reset unavailable; **MF-13-C** duplicate entry/extra frame; **MF-13-T** premature reset/stale or misaligned retained evidence; **MF-13-V** wrong retained content/aggregate | U: evidence-gap; C/T/V: evidence-contaminated (all I1/I2); invalid-input propagation alone excluded |
| MF-14 Episode state | **MF-14-U** lifecycle write/reset unavailable; **MF-14-C** extra attempt/counter transition; **MF-14-T** premature closure/reset or stale/foreign identity; **MF-14-V** incorrect flag/counter | U: adaptation-blocked; C: unnecessary-adaptation; T/V: either (all I2); stage-caused nontermination is a consequence |
| MF-15 Deployed action state | **MF-15-U** required model/command/acknowledgement state unavailable; **MF-15-C** extra acknowledged command state; **MF-15-T** premature commitment/stale or foreign acknowledged attempt; **MF-15-V** stored model/acknowledgement differs from the observed effect | U: state-divergence (I2/I3); C/T/V: state-divergence/duplicate-effect (I2/I3) |

## T10: ManagingLoopFault population

| Evidence in the journal | Primary leaf |
|---|---|
| Plan's written candidate is wrong given its own `Read ActiveModel` and the approved set | MF-07-S |
| The write is correct, but `plan_generated` cites another version or carries a different candidate | MF-07-V |
| `plan_generated` cites the correct version, but a different version or value is retained when Legitimate reads it (another write in the history, or the read resolves to another version) | MF-14-V/T; the writer's execution locates the source |
| Legitimate reads the correct version but authorizes a different candidate | the consumer's leaf (MF-09-U) |
| The needed record is absent from the journal (for example, a write that bypassed the observed nodes) | neutral: observable boundary leaf, `causal-source=unknown`, alternatives listed, counted once |

## T11: Provisional service budgets

| Leaf | Service | Provisional budget | Start (obligation created) | End (delivered) | Partner validation |
|---|---|---|---|---|---|
| MF-03-01 | SV-01 observation | 0.5 s | Monitor `Start` (the request's publication is not journaled) | `observation_recorded` event | pending |
| MF-03-02 | SV-02 inference | 0.5 s | `observation_recorded` event | `Detections` write | pending |
| MF-03-03 | SV-03 application completion | 0.1 s | `observation_recorded` event | `detection_completed` event | pending |
| MF-03-04 | SV-04 adaptation admission | 0.2 s | `EntropyHistory` write that completes an eligible degraded window | `anomaly_detected` event | pending |
| MF-03-05 | SV-05 proposal | 0.2 s | `anomaly_detected` or `plan_rejected` event | `plan_generated` event, or SV-05 `ServiceCompleted` NotDelivered (NoPlan), of the Plan the start woke | pending |
| MF-03-06 | SV-06 candidate reassessment | 5 s | `plan_generated` event | SV-06 `ServiceCompleted` | pending |
| MF-03-07 | SV-07 authorization | 0.1 s | SV-06 `ServiceCompleted` of an accepted attempt | `plan_validated` event | pending |
| MF-03-08 | SV-08 retry transfer | 0.2 s | SV-06 `ServiceCompleted` of a rejected attempt within budget | `plan_rejected` event | pending |
| MF-03-09 | SV-09 deployment and effect | 0.2 s | `plan_validated` event | `ActionCommand` write (observed effect retained) | pending |
| MF-03-10 | SV-10 terminal announcement | 0.2 s | success: `ActionCommand` write; abort: the failure decision (SV-05 `ServiceCompleted` NotDelivered, or the Legitimate `ReplanningCounter` write of the rejection that exhausts the replan budget) | `plan_executed` or `adaptation_aborted` event | pending |

## T12: ClosedLoopFailure population

| Family / leaf | Activation / termination evidence | Variants / consequence | Impact; derivation |
|---|---|---|---|
| CF-01 Recovery / **CF-01-ABORT** Bounded abort | Eligible episode ends with justified abort, current model preserved and planning released; objective not achieved by this episode. | retry budget exhausted / no distinct candidate; `bounded-abort`, `unrecovered` | I3; O + SC-09a.T08/T11 (Legitimate) / SC-09b.T06/T11 (Plan), SV-10/KSV-02 |
| CF-01 Recovery / **CF-01-PARTIAL** Partial mitigation | Authorized acknowledged deployment improves the objective metric by at least ε but the comparison window remains above θ (outcome rule below). | improvement without qualified recovery; `unrecovered` | I3; O + SC-08.T09/T10/T12, SV-09/KSV-03/KSV-01 |
| CF-01 Recovery / **CF-01-INEFFECTIVE** Ineffective adaptation | Authorized acknowledged deployment changes the objective metric by less than ε and the comparison window remains above θ. | persistent degradation; `unrecovered` | I3; O + SC-08.T09/T10/T12, SV-09/KSV-03/KSV-01 |
| CF-01 Recovery / **CF-01-REGRESS** Regressing adaptation | Authorized acknowledged deployment worsens the objective metric by at least ε over the comparison window. | worsened degradation; `unrecovered`, `regression` | I3; O + SC-08.T09/T10/T12, SV-09/KSV-03/KSV-01 |
| CF-01 Recovery / **CF-01-EXECFAIL** Failed execution | An authorized deployment's observed effect does not match the authorized model (`ActionCommand` records an unacknowledged or different effect at the end of SV-09). Decided at that record. D5.1 assigns Execute "ensuring its correct execution". | effect absent, wrong model observed; `unrecovered`, `wrong-deployment` | I3; O + SC-08 T09/T10, SV-09/KSV-03/SV-10 |
| CF-01 Recovery / **CF-01-UNFINISHED** Residual incomplete mitigation | A required response, starting at eligibility (the `EntropyHistory` write that completes an eligible degraded window), has neither deployed (`plan_executed`) nor terminated (`adaptation_aborted`) by its start + H, and the trace reaches beyond that point (Q6). H is the response horizon below. The verdict is final at H; a later deployment of the same episode is outside the response contract and receives no further CF label. A trace that ends before start + H is assessment-incomplete. | response stalled in admission, proposal, reassessment, authorization or deployment; `unrecovered`, `nontermination` | I3; O + SC-08/SC-09 T05–T11, SV-04–SV-10/KSV-02 |
| CF-02 Instability / **CF-02-STABILITY** Stability-budget violation | A third deployment occurs within a sliding window of 3W adaptive cycles (stability budget below). | rapid repeated adaptation; model reversal (ping-pong, e.g. A→B→A) as a descriptive variant; `instability`, `model-reversal` | I3; O + SC-08 repeated T05–T12, SV-04/SV-09/SV-10/KSV-02/KSV-03 |
