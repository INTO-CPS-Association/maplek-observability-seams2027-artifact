//! `rpio::maplek::observe` and the `rpio::maplek::events` machines it
//! composes, through the checker CLI over small schema-4 journals.
//!
//! Each journal is built here record by record, so every expectation names
//! the record that shows it: which publication opens or closes an episode,
//! which End lacks a publication, where a run begins. The last tests read a
//! schema-4 ScrewDetection capture and a schema-2 transport-pilot capture
//! (`tests/fixtures/journal/native-v2/latency-nominal.jsonl`) through
//! `rpio-observation-clock-file` into the same observation.

use std::path::PathBuf;

use serde_json::{Value as Json, json};
use tc_testutils::journal::app::{Checker, Run, Scratch};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

const CLOCK: &str = "test.journal";

/// A lean observer of a laboratory loop: an External request starts the
/// Monitor, whose observation must cite a `frame`; each stage is woken by the
/// publication before it.
const OBSERVER: &str = r#"use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
use std::list
use std::option::{self, Option}
use rpio::journal::{Role, Outcome, Posted, Received}
use rpio::journal::timing::{Observation}
use rpio::journal::state::{Finding}
use rpio::maplek::events::{Milestone}
use rpio::maplek::observe::{self, Requirement, LoopObservation}
use std::time
newtype JournalTime = Unit

type Knowledge = Union<Frame: Struct<id: Int>, Plan: Struct<model: Int>, Effect: Struct<done: Bool>, Model: Struct<id: Int>>
type Message = Struct<note: Option<Str>>
type Trigger = Struct<detection_type: Option<Str>>

def consumed(topic: Str) -> Bool = topic == "observation_recorded" || topic == "anomaly_detected"
  || topic == "plan_generated" || topic == "plan_rejected" || topic == "plan_validated"
def is_request(r: Received<Trigger>) -> Bool = r.topic == "sensor_data_received"
def classify(p: Posted<Message>) -> Option<Milestone> = match(p.topic) {
  "observation_recorded" -> Some(Milestone::Observation),
  "detection_completed" -> Some(Milestone::Analysis),
  "anomaly_detected" -> Some(Milestone::Anomaly),
  "plan_generated" -> Some(Milestone::Proposal),
  "plan_rejected" -> Some(Milestone::Rejection),
  "plan_validated" -> Some(Milestone::Acceptance),
  "plan_executed" -> Some(Milestone::Execution),
  "adaptation_aborted" -> Some(Milestone::Abort),
  _ -> None,
}
def required_publications(pair: (Role, Outcome<Knowledge>)) -> List<Str> = match(pair) {
  (Monitor, Monitored(_)) -> ["observation_recorded"],
  (Plan, Planned(Generated(_))) -> ["plan_generated"],
  _ -> [],
}
def required_slots(pair: (Role, Str)) -> List<Requirement> = match(pair) {
  (Monitor, "observation_recorded") -> [rpio::maplek::observe::need("frame", "Frame")],
  _ -> [],
}

in journal: Observation<Knowledge, Message, Trigger, JournalTime>
aux o: LoopObservation<Knowledge, Message, Trigger, JournalTime, Unit> =
  rpio::maplek::observe::observe::<consumed, is_request, classify, required_publications,
    required_slots, rpio::maplek::observe::no_outcome_slots>(journal)
out followed: Bool = o.protocol.followed
out sensing_ok: Bool = o.protocol.sensing_ok
out adaptation_ok: Bool = o.protocol.adaptation_ok
out missing_publication: Bool = o.protocol.missing_publication
out missing_evidence: Bool = o.protocol.missing_evidence
out journal_invalid: Bool = o.journal_invalid
out finding: Option<Finding> = o.journal.finding
out new_run: Bool = o.new_run
out opened: Bool = std::option::is_some(o.episode_opened)
out episode_active: Bool = o.episode_active
out closed: Int = match(o.episode_closed) {
  Some(c) -> match(c.outcome) { Executed(_) -> 1, Aborted(_) -> 2, NotApplied(_) -> 3, NoPlan(_) -> 4, Ended(_) -> 5 },
  None -> 0,
}
out retries: Int = match(o.episode_closed) { Some(c) -> c.retries, None -> -1 }
out active: Int = o.journal.report.active_activations
out pending: Int = o.journal.report.pending_publications
out sensing: Int = match(o.sensing.state) { Idle -> 0, AwaitingObservation(_) -> 1, AwaitingAnalysis(_) -> 2 }
out observation_timed: Bool = std::option::is_some(o.sensing.timing.observation)
out observation_1_5s: Bool = std::time::exceeds_seconds(o.sensing.timing.observation, 1.499)
  && !std::time::exceeds_seconds(o.sensing.timing.observation, 1.501)
out journal_incomplete: Bool = o.journal_incomplete
out adaptation: Int = match(o.adaptation.state) {
  Idle -> 0, AwaitingPlan(_) -> 1, AwaitingValidation(_) -> 2, AwaitingExecution(_) -> 3,
}
out model: Int = match(std::list::find(o.journal.latest, \w -> w.value.ref.key == "Model")) {
  Some({ value: { value: Model({ id }), .. }, .. }) -> id,
  _ -> -1,
}
"#;

/// The codes `closed` prints for each normalized `EpisodeOutcome`.
const EXECUTED: &str = "1";
const ABORTED: &str = "2";
const NOT_APPLIED: &str = "3";
const NO_PLAN: &str = "4";

/// An activation as records name it: its run and the position of its Start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Id {
    start_seq: i64,
}

/// An emission: the activation that published it and its number there.
#[derive(Clone, Copy, Debug)]
struct Emitted {
    by: Id,
    sequence_no: i64,
}

/// Builds a schema-4 journal one record at a time, at consecutive positions
/// of the current run, one millisecond apart unless `at` moves the clock.
struct JournalBuilder {
    epoch: String,
    seq: i64,
    /// The journal time of record `origin.1`; later records follow it one
    /// millisecond apart.
    origin: (f64, i64),
    lines: Vec<Json>,
    activations: Vec<(i64, Json)>,
    published: Vec<(i64, i64)>,
}

impl JournalBuilder {
    fn new(epoch: &str) -> Self {
        Self {
            epoch: epoch.into(),
            seq: 0,
            origin: (0.0, 0),
            lines: Vec::new(),
            activations: Vec::new(),
            published: Vec::new(),
        }
    }

    /// Records from here on belong to `epoch`.
    fn run(&mut self, epoch: &str) {
        self.epoch = epoch.into();
    }

    /// The next record arrives at journal time `time`.
    fn at(&mut self, time: f64) {
        self.origin = (time, self.seq + 1);
    }

    fn push(&mut self, tag: &str, payload: Json) -> i64 {
        self.seq += 1;
        let (origin, from) = self.origin;
        let journal_time = origin + (self.seq - from) as f64 / 1000.0;
        self.lines.push(json!({
            "schema_version": 4,
            "position": {"epoch": self.epoch, "seq": self.seq},
            "arrival": {"journal_time": journal_time, "journal_clock": CLOCK},
            "$tag": tag,
            "payload": payload,
        }));
        self.seq
    }

    fn activation(&self, id: Id) -> Json {
        self.activations
            .iter()
            .find(|(seq, _)| *seq == id.start_seq)
            .map(|(_, activation)| activation.clone())
            .expect("an activation that started")
    }

    /// A Knowledge write outside any activation, as at startup.
    fn startup(&mut self, key: &str, value: Json) -> Json {
        let version = json!({
            "ref": {"store_epoch": self.epoch, "global_write_sequence": self.seq + 1, "key": key},
            "value": value,
            "written_by": {"$tag": "Node", "payload": {"name": "Monitor"}},
        });
        self.push("Knowledge", json!({"version": version}));
        version
    }

    fn start(&mut self, role: &str, woken_by: Option<Emitted>, topic: &str) -> Id {
        let seq = self.seq + 1;
        let caused_by = woken_by.map_or(Json::Null, |e| {
            json!({"activation": {"epoch": self.epoch, "start_seq": e.by.start_seq}, "sequence_no": e.sequence_no})
        });
        let activation = json!({
            "epoch": self.epoch, "start_seq": seq, "producer": role, "role": role,
            "loop": ["lab"], "caused_by": caused_by,
        });
        self.activations.push((seq, activation.clone()));
        let message = json!({"detection_type": "screen"});
        self.push(
            "Phase",
            json!({
                "activation": activation,
                "step": {"$tag": "Start", "payload": {"kind": "event", "topic": topic, "message": message}},
                "evidence": {},
            }),
        );
        Id { start_seq: seq }
    }

    /// An activation's Write, which commits its version at its own position.
    fn write(&mut self, by: Id, key: &str, value: Json) -> Json {
        let version = json!({
            "ref": {"store_epoch": self.epoch, "global_write_sequence": self.seq + 1, "key": key},
            "value": value,
            "written_by": {"$tag": "Activation", "payload": {"epoch": self.epoch, "start_seq": by.start_seq}},
        });
        let activation = self.activation(by);
        self.push(
            "Phase",
            json!({
                "activation": activation,
                "step": {"$tag": "Write", "payload": {"key": key, "value": version}},
                "evidence": {},
            }),
        );
        version
    }

    /// An activation's Read of an exact version.
    fn read(&mut self, by: Id, version: &Json) {
        let activation = self.activation(by);
        let key = version["ref"]["key"].clone();
        self.push(
            "Phase",
            json!({
                "activation": activation,
                "step": {"$tag": "Read", "payload": {"key": key, "value": version}},
                "evidence": {},
            }),
        );
    }

    fn publish(&mut self, by: Id, topic: &str, evidence: Json) -> Emitted {
        let sequence_no = 1 + self
            .published
            .iter()
            .filter(|(owner, _)| *owner == by.start_seq)
            .count() as i64;
        self.published.push((by.start_seq, sequence_no));
        let activation = self.activation(by);
        self.push(
            "Phase",
            json!({
                "activation": activation,
                "step": {"$tag": "Event", "payload": {
                    "kind": "event", "topic": topic, "sequence_no": sequence_no,
                    "message": {"note": null},
                }},
                "evidence": evidence,
            }),
        );
        Emitted { by, sequence_no }
    }

    fn end(&mut self, by: Id, outcome: Json) {
        let activation = self.activation(by);
        self.push(
            "Phase",
            json!({
                "activation": activation,
                "step": {"$tag": "End", "payload": {"outcome": outcome}},
                "evidence": {},
            }),
        );
    }

    /// An activation whose records stop short of its End.
    fn incomplete(&mut self, by: Id) {
        let activation = self.activation(by);
        self.push("Incomplete", json!({"activation": activation}));
    }

    /// The position of the last record.
    fn last(&self) -> usize {
        self.seq as usize - 1
    }

    fn bytes(&self) -> Vec<u8> {
        self.lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>()
            .into_bytes()
    }
}

fn tagged(tag: &str, payload: Json) -> Json {
    json!({"$tag": tag, "payload": payload})
}

/// One sensing cycle: a request, its observation citing a frame, and the
/// Monitor's End. Returns the observation's emission.
fn sense(journal: &mut JournalBuilder) -> Emitted {
    let monitor = journal.start("Monitor", None, "sensor_data_received");
    let frame = journal.write(monitor, "Frame", json!({"id": 1}));
    let observed = journal.publish(monitor, "observation_recorded", json!({"frame": frame}));
    journal.end(monitor, tagged("Monitored", json!({"observation": frame})));
    observed
}

/// An Analysis woken by `observed` that finds an anomaly. Returns the
/// anomaly's emission, which opens an episode.
fn anomaly(journal: &mut JournalBuilder, observed: Emitted) -> Emitted {
    let analysis = journal.start("Analysis", Some(observed), "observation_recorded");
    let raised = journal.publish(analysis, "anomaly_detected", json!({}));
    journal.end(
        analysis,
        json!({"$tag": "Analysed", "payload": {"$tag": "Nominal"}}),
    );
    raised
}

/// A Plan woken by `wake` that proposes a plan. Returns the proposal and
/// the plan.
fn propose(journal: &mut JournalBuilder, wake: Emitted, topic: &str) -> (Emitted, Json) {
    let plan = journal.start("Plan", Some(wake), topic);
    let candidate = journal.write(plan, "Plan", json!({"model": 2}));
    let proposed = journal.publish(plan, "plan_generated", json!({"plan": candidate}));
    journal.end(
        plan,
        tagged("Planned", tagged("Generated", json!({"plan": candidate}))),
    );
    (proposed, candidate)
}

/// A Legitimate woken by `proposal` that accepts or rejects `plan`.
fn judge(journal: &mut JournalBuilder, proposal: Emitted, plan: &Json, accept: bool) -> Emitted {
    let legitimate = journal.start("Legitimate", Some(proposal), "plan_generated");
    journal.read(legitimate, plan);
    let result = journal.write(legitimate, "Effect", json!({"done": accept}));
    let topic = if accept {
        "plan_validated"
    } else {
        "plan_rejected"
    };
    let judged = journal.publish(legitimate, topic, json!({"plan": plan}));
    let verdict = if accept { "Accepted" } else { "Rejected" };
    journal.end(
        legitimate,
        tagged(
            "Legitimised",
            tagged(verdict, json!({"plan": plan, "legitimate_result": result})),
        ),
    );
    judged
}

/// Run the observer over `journal` and return its outputs, one row per record.
fn observe(journal: &JournalBuilder) -> Run {
    observe_bytes(&journal.bytes(), OBSERVER, "observe")
}

fn observe_bytes(bytes: &[u8], spec: &str, tag: &str) -> Run {
    let scratch = Scratch::new(tag);
    let spec = scratch.write("observer.dsrv", spec);
    let file = scratch.write("journal.jsonl", bytes);
    observe_file(&scratch, &spec, &file, CLOCK)
}

fn observe_file(
    scratch: &Scratch,
    spec: &std::path::Path,
    file: &std::path::Path,
    clock: &str,
) -> Run {
    let config = json!({"sources": {"journal": {
        "kind": "rpio-observation-clock-file",
        "variable": "journal",
        "journal_clock": clock,
        "files": [file.display().to_string()],
        "provenance": scratch.file("provenance.jsonl").display().to_string(),
    }}});
    let run = Checker {
        binary: env!("CARGO_BIN_EXE_trustworthiness_checker").into(),
        cwd: root(),
    }
    .run(spec, &config, "dataflow", 0);
    assert!(run.success, "{}", run.stderr);
    run
}

/// Rows on which `name` printed `value`.
fn rows_where(run: &Run, name: &str, value: &str) -> Vec<usize> {
    run.trace()[name]
        .iter()
        .filter(|(_, printed)| *printed == value)
        .map(|(row, _)| *row)
        .collect()
}

// An episode opens on the anomaly, survives two rejections, and closes once,
// on the execution, with its retries counted.
#[test]
fn one_episode_owns_its_retries_and_closes_once_on_execution() {
    let mut journal = JournalBuilder::new("E");
    let observed = sense(&mut journal);
    let raised = anomaly(&mut journal, observed);
    let opened_at = journal.last() - 1;
    let (mut proposal, mut plan) = propose(&mut journal, raised, "anomaly_detected");
    for _ in 0..2 {
        let rejected = judge(&mut journal, proposal, &plan, false);
        (proposal, plan) = propose(&mut journal, rejected, "plan_rejected");
    }
    let accepted = judge(&mut journal, proposal, &plan, true);
    let execute = journal.start("Execute", Some(accepted), "plan_validated");
    journal.read(execute, &plan);
    let effect = journal.write(execute, "Effect", json!({"done": true}));
    journal.publish(execute, "plan_executed", json!({"effect": effect}));
    let executed_at = journal.last();
    journal.end(
        execute,
        tagged(
            "Executed",
            tagged("Applied", json!({"plan": plan, "effect": effect})),
        ),
    );

    let run = observe(&journal);
    assert_eq!(run.rows("followed"), journal.lines.len());
    assert!(
        run.true_rows("followed").len() == journal.lines.len(),
        "{:?}",
        run.trace()["followed"]
    );
    assert_eq!(run.true_rows("opened"), [opened_at]);
    assert_eq!(rows_where(&run, "closed", EXECUTED), [executed_at]);
    assert_eq!(run.at("retries", executed_at), "2");
    assert!(run.flag("episode_active", executed_at - 1));
    assert!(!run.flag("episode_active", executed_at));
    assert_eq!(run.at("adaptation", executed_at), "0");
    assert!(
        run.true_rows("journal_invalid").is_empty(),
        "{:?}",
        run.trace()["finding"]
    );
}

// An abort closes the episode only when the activation the awaited stage
// owns publishes it: an Analysis abort, or an abort by a Plan woken by
// another emission, is a protocol finding but leaves the episode open.
#[test]
fn only_the_owning_stage_aborts_an_episode() {
    let mut journal = JournalBuilder::new("E");
    let observed = sense(&mut journal);
    let raised = anomaly(&mut journal, observed);
    // An Analysis is not the stage the episode awaits.
    let analysis = journal.start("Analysis", Some(observed), "observation_recorded");
    journal.publish(analysis, "adaptation_aborted", json!({}));
    let wrong_role = journal.last();
    journal.end(
        analysis,
        json!({"$tag": "Analysed", "payload": {"$tag": "Nominal"}}),
    );
    // A Plan woken by the observation rather than the anomaly.
    let stray = journal.start("Plan", Some(observed), "observation_recorded");
    journal.publish(stray, "adaptation_aborted", json!({}));
    let foreign = journal.last();
    journal.end(
        stray,
        json!({"$tag": "Aborted", "payload": {"reason": {"$tag": "Timeout"}}}),
    );
    let foreign_end = journal.last();
    // The Plan the anomaly woke.
    let owner = journal.start("Plan", Some(raised), "anomaly_detected");
    journal.publish(owner, "adaptation_aborted", json!({}));
    let owned = journal.last();
    journal.end(
        owner,
        json!({"$tag": "Aborted", "payload": {"reason": {"$tag": "BudgetExhausted"}}}),
    );

    let run = observe(&journal);
    for row in [wrong_role, foreign] {
        assert!(!run.flag("adaptation_ok", row), "row {row}");
        assert_eq!(run.at("closed", row), "0", "row {row}");
        assert!(run.flag("episode_active", row), "row {row}");
    }
    assert_eq!(run.at("closed", foreign_end), "0");
    assert!(run.flag("episode_active", foreign_end));
    assert_eq!(rows_where(&run, "closed", ABORTED), [owned]);
    assert_eq!(run.at("retries", owned), "0");
    assert!(run.flag("adaptation_ok", owned));
    assert!(!run.flag("episode_active", owned));
}

// Outcomes that end an episode without a publication are normalized: a
// Plan's NoPlan, and an Execute's NotApplied.
#[test]
fn unpublished_endings_close_as_no_plan_and_not_applied() {
    let mut journal = JournalBuilder::new("E");
    let observed = sense(&mut journal);
    let raised = anomaly(&mut journal, observed);
    let plan = journal.start("Plan", Some(raised), "anomaly_detected");
    journal.end(plan, tagged("Planned", json!({"$tag": "NoPlan"})));
    let no_plan = journal.last();

    let observed = sense(&mut journal);
    let raised = anomaly(&mut journal, observed);
    let (proposal, candidate) = propose(&mut journal, raised, "anomaly_detected");
    let accepted = judge(&mut journal, proposal, &candidate, true);
    let execute = journal.start("Execute", Some(accepted), "plan_validated");
    journal.read(execute, &candidate);
    journal.end(
        execute,
        tagged(
            "Executed",
            tagged(
                "NotApplied",
                json!({"plan": candidate, "reason": {"$tag": "Failed", "payload": "robot offline"}}),
            ),
        ),
    );
    let not_applied = journal.last();

    let run = observe(&journal);
    assert_eq!(run.true_rows("opened").len(), 2);
    assert_eq!(rows_where(&run, "closed", NO_PLAN), [no_plan]);
    assert_eq!(rows_where(&run, "closed", NOT_APPLIED), [not_applied]);
    assert!(
        run.true_rows("episode_active")
            .iter()
            .all(|row| *row < not_applied)
    );
    assert!(run.true_rows("followed").len() == journal.lines.len());
    assert!(
        run.true_rows("journal_invalid").is_empty(),
        "{:?}",
        run.trace()["finding"]
    );
}

// An End without a publication its outcome requires breaks the protocol on
// the End's own record.
#[test]
fn a_missing_publication_breaks_the_protocol() {
    let mut journal = JournalBuilder::new("E");
    let monitor = journal.start("Monitor", None, "sensor_data_received");
    let frame = journal.write(monitor, "Frame", json!({"id": 1}));
    journal.end(monitor, tagged("Monitored", json!({"observation": frame})));
    let ended = journal.last();

    let run = observe(&journal);
    assert_eq!(run.true_rows("missing_publication"), [ended]);
    assert!(!run.flag("followed", ended));
    assert!(run.flag("sensing_ok", ended) && run.flag("adaptation_ok", ended));
    assert!(run.true_rows("missing_evidence").is_empty());
    assert!(run.true_rows("journal_invalid").is_empty());
}

// A publication without the evidence its role and topic require leaves the
// protocol followed but makes the journal invalid from that record on.
#[test]
fn missing_evidence_invalidates_the_journal_but_not_the_protocol() {
    let mut journal = JournalBuilder::new("E");
    let monitor = journal.start("Monitor", None, "sensor_data_received");
    let frame = journal.write(monitor, "Frame", json!({"id": 1}));
    journal.publish(monitor, "observation_recorded", json!({}));
    let published = journal.last();
    journal.end(monitor, tagged("Monitored", json!({"observation": frame})));

    let run = observe(&journal);
    assert_eq!(run.true_rows("missing_evidence"), [published]);
    assert!(run.true_rows("followed").len() == journal.lines.len());
    assert_eq!(
        run.true_rows("journal_invalid"),
        (published..journal.lines.len()).collect::<Vec<_>>()
    );
}

// A new epoch is a new run: open activations, pending publications, sensing
// and adaptation are cleared on its first phase record, while the Knowledge
// it wrote at startup is still the latest.
#[test]
fn a_new_run_resets_the_machines_and_keeps_its_startup_knowledge() {
    let mut journal = JournalBuilder::new("E1");
    journal.startup("Model", json!({"id": 1}));
    let observed = sense(&mut journal);
    let analysis = journal.start("Analysis", Some(observed), "observation_recorded");
    journal.publish(analysis, "anomaly_detected", json!({}));
    let before = journal.last();

    journal.run("E2");
    journal.startup("Model", json!({"id": 2}));
    let startup = journal.last();
    journal.start("Monitor", None, "sensor_data_received");
    let first = journal.last();

    let run = observe(&journal);
    // At the end of the first run an Analysis is open, the anomaly is
    // pending its Plan and the episode is open.
    assert_eq!(run.at("active", before), "1");
    assert_eq!(run.at("pending", before), "1");
    assert_eq!(run.at("adaptation", before), "1");
    assert!(run.flag("episode_active", before));
    assert_eq!(run.at("model", startup), "2");

    assert_eq!(
        run.true_rows("new_run"),
        [1, first],
        "the first phase record of each run"
    );
    assert_eq!(
        run.at("active", first),
        "1",
        "only the new run's Monitor is open"
    );
    assert_eq!(run.at("pending", first), "0");
    assert_eq!(run.at("adaptation", first), "0");
    assert_eq!(run.at("sensing", first), "1");
    assert!(!run.flag("episode_active", first));
    assert_eq!(
        run.at("closed", first),
        "0",
        "a run change closes no episode"
    );
    assert_eq!(
        run.at("model", first),
        "2",
        "startup Knowledge survives the new run"
    );
    assert!(run.flag("followed", first));
}

// A stage left open at the end of one run does not time across the run
// boundary: run 1's Monitor never publishes its observation, so its sensing
// stage is still awaiting one when run 2 opens with another Monitor. Run 2's
// observation stage starts at its own Start, not at run 1's.
#[test]
fn a_stage_left_open_by_one_run_is_not_timed_into_the_next() {
    let mut journal = JournalBuilder::new("run-1");
    journal.at(10.0);
    let stalled = journal.start("Monitor", None, "sensor_data_received");
    let stalled_at = journal.last();
    journal.incomplete(stalled);
    let incomplete_at = journal.last();

    journal.run("run-2");
    journal.at(100.0);
    let monitor = journal.start("Monitor", None, "sensor_data_received");
    let opened_at = journal.last();
    let frame = journal.write(monitor, "Frame", json!({"id": 1}));
    journal.at(101.5);
    journal.publish(monitor, "observation_recorded", json!({"frame": frame}));
    let observed_at = journal.last();
    journal.end(monitor, tagged("Monitored", json!({"observation": frame})));

    let run = observe(&journal);
    assert_eq!(run.at("sensing", stalled_at), "1");
    assert_eq!(
        run.at("sensing", incomplete_at),
        "1",
        "run 1 ends still awaiting its observation"
    );
    assert!(
        run.flag("observation_timed", incomplete_at),
        "run 1's stage is timed"
    );

    assert!(run.flag("new_run", opened_at));
    assert_eq!(run.at("sensing", opened_at), "1");
    assert!(
        !run.flag("observation_timed", opened_at),
        "run 2's stage has only just started, with no span from run 1's t = 10.0"
    );
    assert_eq!(run.at("sensing", observed_at), "2");
    assert!(run.flag("observation_timed", observed_at));
    assert_eq!(
        run.true_rows("observation_1_5s"),
        [observed_at],
        "run 2's observation took 1.5 s from t = 100.0, not 91.5 s from t = 10.0"
    );
}

// `journal_incomplete` marks exactly the tick of an Incomplete record.
#[test]
fn journal_incomplete_marks_only_incomplete_records() {
    let mut journal = JournalBuilder::new("E");
    sense(&mut journal);
    let monitor = journal.start("Monitor", None, "sensor_data_received");
    journal.incomplete(monitor);
    let incomplete_at = journal.last();
    sense(&mut journal);

    let run = observe(&journal);
    assert_eq!(run.rows("journal_incomplete"), journal.lines.len());
    assert_eq!(run.true_rows("journal_incomplete"), [incomplete_at]);
}

/// A ScrewDetection observer over the generated declarations.
const SCREW_OBSERVER: &str = r#"use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
mod declarations
use declarations::*
use std::option::{self, Option}
use rpio::journal::{Role, Outcome, Posted, Received}
use rpio::journal::timing::{Observation}
use rpio::maplek::events::{Milestone}
use rpio::maplek::observe::{self, Requirement, LoopObservation}
newtype JournalTime = Unit

def consumed(topic: Str) -> Bool = topic == "observation_recorded" || topic == "anomaly_detected"
  || topic == "plan_generated" || topic == "plan_rejected" || topic == "plan_validated"
def is_request(r: Received<Trigger>) -> Bool = r.topic == "sensor_data_received"
def classify(p: Posted<Message>) -> Option<Milestone> = match(p.topic) {
  "observation_recorded" -> Some(Milestone::Observation),
  "detection_completed" -> Some(Milestone::Analysis),
  "anomaly_detected" -> Some(Milestone::Anomaly),
  "plan_generated" -> Some(Milestone::Proposal),
  "plan_rejected" -> Some(Milestone::Rejection),
  "plan_validated" -> Some(Milestone::Acceptance),
  "plan_executed" -> Some(Milestone::Execution),
  "adaptation_aborted" -> Some(Milestone::Abort),
  _ -> None,
}
def required_publications(pair: (Role, Outcome<Knowledge>)) -> List<Str> = match(pair) {
  (Monitor, Monitored(_)) -> ["observation_recorded"],
  (Plan, Planned(Generated(_))) -> ["plan_generated"],
  (Legitimate, Legitimised(Accepted(_))) -> ["plan_validated"],
  (Legitimate, Legitimised(Rejected(_))) -> ["plan_rejected"],
  _ -> [],
}
def required_slots(pair: (Role, Str)) -> List<Requirement> = match(pair) {
  (Monitor, "observation_recorded") -> [rpio::maplek::observe::need("frame", "FrameRef")],
  _ -> [],
}

in journal: Observation<Knowledge, Message, Trigger, JournalTime>
aux o: LoopObservation<Knowledge, Message, Trigger, JournalTime, Unit> =
  rpio::maplek::observe::observe::<consumed, is_request, classify, required_publications,
    required_slots, rpio::maplek::observe::no_outcome_slots>(journal)
out followed: Bool = o.protocol.followed
out journal_invalid: Bool = o.journal_invalid
out new_run: Bool = o.new_run
out opened: Bool = std::option::is_some(o.episode_opened)
out closed: Int = match(o.episode_closed) {
  Some(c) -> match(c.outcome) { Executed(_) -> 1, Aborted(_) -> 2, NotApplied(_) -> 3, NoPlan(_) -> 4, Ended(_) -> 5 },
  None -> 0,
}
"#;

/// Observe a capture of the ScrewDetection loop through
/// `rpio-observation-clock-file` bound to `clock`.
fn observe_capture(capture: &std::path::Path, clock: &str) -> (Run, usize) {
    let scratch = Scratch::new("observe-capture");
    std::fs::copy(
        root().join("examples/screw-detection/declarations.dsrv"),
        scratch.file("declarations.dsrv"),
    )
    .unwrap();
    let spec = scratch.write("observer.dsrv", SCREW_OBSERVER);
    let records = std::fs::read_to_string(capture)
        .unwrap()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count();
    (observe_file(&scratch, &spec, capture, clock), records)
}

// A schema-4 capture and a legacy schema-2 capture of the same loop are both
// read as `rpio::journal::Record`s, and observed alike: every record is a
// row, the protocol is followed, and the journal stays valid.
#[test]
fn schema_4_and_legacy_schema_2_captures_are_observed_alike() {
    let current = root().join("tests/fixtures/journal/app/nominal.jsonl");
    let (run, records) = observe_capture(&current, "python:time.time_ns");
    assert_eq!(run.rows("followed"), records);
    assert_eq!(run.true_rows("followed").len(), records);
    assert!(run.true_rows("journal_invalid").is_empty());
    assert!(
        run.true_rows("opened").is_empty(),
        "the nominal trial raises no anomaly"
    );

    // The transport pilot's nominal capture, kept with the schema-2 fixtures.
    let legacy = root().join("tests/fixtures/journal/native-v2/latency-nominal.jsonl");
    let (run, records) = observe_capture(&legacy, "classic-journal");
    assert_eq!(run.rows("followed"), records);
    assert_eq!(
        run.true_rows("followed").len(),
        records,
        "rows not followed: {:?}",
        rows_where(&run, "followed", "false")
    );
    assert!(run.true_rows("journal_invalid").is_empty());
    assert_eq!(run.true_rows("new_run").len(), 1, "one run");
    assert_eq!(run.true_rows("opened").len(), 1);
    assert_eq!(rows_where(&run, "closed", EXECUTED).len(), 1);
}
