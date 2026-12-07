//! The journal coordinator (`rpio::journal::state::track`) over the
//! ScrewDetection captures, through the checker CLI.
//!
//! A small root runs the coordinator with the application's generated
//! declarations and prints its report each tick. Expected values come from
//! the captures themselves through an independent model written here
//! (callback nesting, pending publications and the distinct tuples each
//! callback acquired), from the scenario descriptions, and from
//! single-record mutations whose finding the coordinator names.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use serde_json::{Value as Json, json};
use tc_testutils::journal::app::{Checker, Journal, Run, Scratch, Trial, replay_config, shape};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn trial(name: &str) -> Trial {
    Trial::load(&root().join("tests/fixtures/journal/app"), name)
}

const ROOT: &str = r#"use experimental::{modules, functions, generics, local_streams, tagged_unions, pattern_matching, newtypes}
mod declarations
use declarations::*
use rpio::journal::timing::{Observation}
use rpio::journal::state::{self, JournalState, Started, Stepped, Finding}
use std::option::{self, Option}
newtype JournalTime = Unit

def start(s: Started<Knowledge, Message, Trigger, Int>) -> Int = 0
def step(s: Stepped<Knowledge, Message, Trigger, Int>) -> Int = s.context + 1
def consumed(topic: Str) -> Bool = topic == "observation_recorded" || topic == "anomaly_detected"
  || topic == "plan_rejected" || topic == "plan_generated" || topic == "plan_validated"

in journal: Observation<Knowledge, Message, Trigger, JournalTime>
aux j: JournalState<Knowledge, Message, Trigger, Int> = rpio::journal::state::track::<start, step, consumed>(journal)
out invalid: Bool = rpio::journal::state::invalid(j.report)
out first: Int = match(j.report.diagnostic) { Some(d) -> d.position.seq, None -> -1 }
out active: Int = j.report.active_activations
out pending: Int = j.report.pending_publications
out finding: Option<Finding> = j.finding
out unsolicited: Bool = j.unsolicited
out raw: Bool = std::option::is_some(j.record)
out acquired: Int = match(j.entry) { Some(e) -> List.len(e.acquired), None -> -1 }
"#;

/// Run the coordinator root over `journal` under `trial`'s clock.
fn coordinate(trial: &Trial, journal: &Journal, runtime: &str) -> Run {
    coordinate_with_spec(trial, journal, runtime, ROOT)
}

/// Run the root `source` over `journal` under `trial`'s clock.
fn coordinate_with_spec(trial: &Trial, journal: &Journal, runtime: &str, source: &str) -> Run {
    let scratch = Scratch::new("coordinator");
    std::fs::copy(
        root().join("examples/screw-detection/declarations.dsrv"),
        scratch.file("declarations.dsrv"),
    )
    .unwrap();
    let spec = scratch.write("root.dsrv", source);
    let file = scratch.write("journal.jsonl", journal.bytes());
    let config = replay_config(
        trial,
        journal,
        &file,
        &scratch.file("provenance.jsonl"),
        "journal",
    );
    let run = Checker {
        binary: env!("CARGO_BIN_EXE_trustworthiness_checker").into(),
        cwd: root(),
    }
    .run(&spec, &config, runtime, trial.after())
    .with_positions(journal);
    assert!(run.success, "{} on {runtime}: {}", trial.name, run.stderr);
    run
}

fn finding(run: &Run, seq: u64) -> String {
    run.at("finding", run.row_of(seq)).to_owned()
}

/// The topics a ScrewDetection callback is registered for.
const CONSUMED: [&str; 5] = [
    "observation_recorded",
    "anomaly_detected",
    "plan_rejected",
    "plan_generated",
    "plan_validated",
];

/// What the coordinator must hold after each position, computed from the
/// capture alone: open callbacks (Start to End), pending publications (an
/// Event on a consumed topic until the first Start it wakes), and,
/// on each record of a callback, the distinct tuples that callback read
/// (found) or wrote so far.
#[derive(Debug, Default)]
struct Model {
    active: BTreeMap<u64, usize>,
    pending: BTreeMap<u64, usize>,
    acquired: BTreeMap<u64, usize>,
}

fn model(trial: &Trial, journal: &Journal) -> Model {
    let mut model = Model::default();
    let mut open = BTreeSet::new();
    let mut pending = BTreeSet::new();
    let mut held = BTreeMap::<i64, BTreeSet<String>>::new();
    for seq in trial.after() + 1..=trial.through() {
        let record = journal.record(seq);
        let owner = shape::start_seq(&record);
        match shape::step(&record) {
            Some("Start") => {
                open.insert(owner.unwrap());
                if let Some(cause) = shape::cause(&record) {
                    pending.remove(&cause);
                }
            }
            Some("Event") if CONSUMED.contains(&shape::event_name(&record).unwrap()) => {
                pending.insert(shape::emission(&record).unwrap());
            }
            Some("Read" | "Write") => {
                let tuple = &record["payload"]["step"]["payload"]["value"];
                if !tuple.is_null() {
                    held.entry(owner.unwrap())
                        .or_default()
                        .insert(tuple.to_string());
                }
            }
            _ => {}
        }
        if let Some(owner) = owner {
            model
                .acquired
                .insert(seq, held.get(&owner).map_or(0, BTreeSet::len));
        }
        if shape::step(&record) == Some("End") {
            open.remove(&owner.unwrap());
        }
        model.active.insert(seq, open.len());
        model.pending.insert(seq, pending.len());
    }
    model
}

const CLEAN: [&str; 8] = [
    "nominal",
    "nominal@redis",
    "adapt",
    "retries-then-accept",
    "budget-abort",
    "no-plan",
    "unsolicited-execute",
    "acquisitions-at-limit",
];

/// The nested trials state nothing contradictory about one another: no
/// finding on any tick, and the open callbacks, pending publications and
/// acquired tuples are the model's on every record. Callbacks return to
/// zero, and publications on topics nobody consumes are never kept.
#[test]
fn actual_trials_raise_no_journal_finding_and_match_the_model() {
    for name in CLEAN {
        let trial = trial(name);
        let journal = trial.journal();
        let model = model(&trial, &journal);
        let run = coordinate(&trial, &journal, "dataflow");
        assert!(run.true_rows("invalid").is_empty(), "{name}");
        for seq in trial.after() + 1..=trial.through() {
            let row = run.row_of(seq);
            assert_eq!(run.at("finding", row), "None", "{name} {seq}");
            assert_eq!(
                run.at("active", row),
                model.active[&seq].to_string(),
                "{name} {seq}"
            );
            assert_eq!(
                run.at("pending", row),
                model.pending[&seq].to_string(),
                "{name} {seq}"
            );
            if let Some(acquired) = model.acquired.get(&seq) {
                assert_eq!(
                    run.at("acquired", row),
                    acquired.to_string(),
                    "{name} {seq}"
                );
            }
        }
        assert_eq!(model.active[&trial.through()], 0, "{name}");
        // Clock-only ticks retire nothing.
        assert_eq!(
            run.at("pending", run.provenance.len() - 1),
            model.pending[&trial.through()].to_string(),
            "{name}"
        );
        if ["nominal", "adapt"].contains(&name) {
            let semi = coordinate(&trial, &journal, "semi-sync");
            assert_eq!(semi.trace(), run.trace(), "{name}: the runtimes agree");
        }
    }
}

/// The duplicate delivery in `not-applied` cites an acceptance its first
/// Start already consumed: the second Execute's Start is a finding there,
/// the journal is invalid from it on, and every record stays visible.
#[test]
fn a_consumed_publication_cited_again_is_a_finding() {
    let trial = trial("not-applied");
    let executes = trial.positions(|r| shape::is_start_of(r, "Execute"));
    assert_eq!(executes.len(), 2);
    let (first, second) = (executes[0], executes[1]);
    assert_eq!(
        shape::cause(&trial.record(first)),
        shape::cause(&trial.record(second)),
        "the scenario delivers one acceptance twice"
    );
    let run = coordinate(&trial, &trial.journal(), "dataflow");
    assert_eq!(finding(&run, second), "Some(CauseNotPending)");
    assert_eq!(run.true_positions("invalid").first(), Some(&second));
    assert!(run.flag("invalid", run.provenance.len() - 1));
    assert_eq!(
        run.at("first", run.provenance.len() - 1),
        second.to_string()
    );
    let model = model(&trial, &trial.journal());
    for seq in second..=trial.through() {
        let row = run.row_of(seq);
        assert!(run.flag("raw", row));
        assert_eq!(run.at("active", row), model.active[&seq].to_string());
    }
}

/// A Start woken by a publication arrives on that publication's topic; on
/// another topic it is a finding. A Start of an analysing or adapting role
/// that nothing woke is a fact, not a finding.
#[test]
fn a_consumer_on_another_topic_is_a_finding_and_an_external_start_a_fact() {
    let trial = trial("nominal");
    let analyses = trial.positions(|r| shape::is_start_of(r, "Analysis"));
    let journal = trial.journal().edit(analyses[1], |record| {
        record["payload"]["step"]["payload"]["topic"] = json!("elsewhere");
    });
    let run = coordinate(&trial, &journal, "dataflow");
    assert_eq!(finding(&run, analyses[0]), "None");
    assert_eq!(finding(&run, analyses[1]), "Some(TopicMismatch)");
    assert_eq!(run.true_positions("invalid").first(), Some(&analyses[1]));

    let trial = self::trial("unsolicited-execute");
    let execute = trial.positions(|r| shape::is_start_of(r, "Execute"))[0];
    assert_eq!(shape::cause(&trial.record(execute)), None);
    let run = coordinate(&trial, &trial.journal(), "dataflow");
    assert_eq!(run.true_positions("unsolicited"), [execute]);
    assert!(run.true_rows("invalid").is_empty());
}

/// Evidence an Event or End cites is compared with what its callback
/// acquired, tuple for tuple. Each case is in a different callback of one
/// journal, so each finding appears on its own record.
#[test]
fn cited_evidence_is_compared_exactly_with_acquired_evidence() {
    let trial = trial("nominal");
    let analyses = trial.positions(|r| shape::is_start_of(r, "Analysis"));
    let in_analysis = |k: usize, select: &dyn Fn(&Json) -> bool| {
        trial
            .positions(|r| shape::start_seq(r) == Some(analyses[k] as i64) && select(r))
            .remove(0)
    };
    let detection =
        |k: usize| in_analysis(k, &|r| shape::event_name(r) == Some("detection_completed"));
    let frame_read = |k: usize| {
        in_analysis(k, &|r| {
            shape::step(r) == Some("Read") && r["payload"]["step"]["payload"]["key"] == "FrameRef"
        })
    };
    let brightness = |tuple: &mut Json| tuple["value"]["brightness"] = json!(3.5);
    let monitor_ends = trial.positions(|r| shape::is_end_of(r, "Monitor"));
    let journal = trial
        .journal()
        // Same version, another value.
        .edit(detection(0), |r| {
            brightness(&mut r["payload"]["evidence"]["frame"])
        })
        // A version the callback never acquired.
        .edit(detection(1), |r| {
            r["payload"]["evidence"]["frame"]["ref"]["global_write_sequence"] = json!(5)
        })
        // Same version and value, another writer.
        .edit(detection(2), |r| {
            r["payload"]["evidence"]["frame"]["written_by"] =
                json!({"$tag": "Node", "payload": {"name": "Monitor"}})
        })
        // The Read and the Event agree with each other, not with the Write.
        .edit(frame_read(3), |r| {
            brightness(&mut r["payload"]["step"]["payload"]["value"])
        })
        .edit(detection(3), |r| {
            brightness(&mut r["payload"]["evidence"]["frame"])
        })
        // An End cites a value its callback did not write.
        .edit(monitor_ends[5], |r| {
            brightness(&mut r["payload"]["step"]["payload"]["outcome"]["payload"]["observation"])
        });
    let run = coordinate(&trial, &journal, "dataflow");
    assert_eq!(finding(&run, detection(0)), "Some(ConflictingEvidence)");
    assert_eq!(finding(&run, detection(1)), "Some(NotAcquired)");
    assert_eq!(finding(&run, detection(2)), "Some(ConflictingEvidence)");
    assert_eq!(finding(&run, frame_read(3)), "None");
    assert_eq!(finding(&run, detection(3)), "None");
    assert_eq!(finding(&run, monitor_ends[5]), "Some(ConflictingEvidence)");
    assert_eq!(run.true_positions("invalid").first(), Some(&detection(0)));
}

/// Lifecycle and emission findings are raised on the record that shows
/// them: a record of an activation that never started, a record restating
/// its activation otherwise, an outcome its role cannot end with, and an
/// emission numbered out of order.
#[test]
fn lifecycle_and_emission_findings_are_raised_on_the_record_that_shows_them() {
    let trial = trial("nominal");
    let analyses = trial.positions(|r| shape::is_start_of(r, "Analysis"));
    let of = |k: usize, select: &dyn Fn(&Json) -> bool| {
        trial
            .positions(|r| shape::start_seq(r) == Some(analyses[k] as i64) && select(r))
            .remove(0)
    };
    let read = |k: usize| of(k, &|r| shape::step(r) == Some("Read"));
    let end = |k: usize| of(k, &|r| shape::step(r) == Some("End"));
    let cycle = of(3, &|r| shape::event_name(r) == Some("cycle_completed"));
    let journal = trial
        .journal()
        .edit(read(0), |r| {
            r["payload"]["activation"]["start_seq"] = json!(999)
        })
        .edit(read(1), |r| {
            r["payload"]["activation"]["producer"] = json!("Other")
        })
        .edit(end(2), |r| {
            r["payload"]["step"]["payload"]["outcome"] =
                json!({"$tag": "Planned", "payload": {"$tag": "NoPlan"}})
        })
        .edit(cycle, |r| {
            r["payload"]["step"]["payload"]["sequence_no"] = json!(7)
        });
    let run = coordinate(&trial, &journal, "dataflow");
    assert_eq!(finding(&run, read(0)), "Some(UnknownActivation)");
    assert_eq!(finding(&run, read(1)), "Some(ActivationChanged)");
    assert_eq!(finding(&run, end(2)), "Some(OutcomeNotOfRole)");
    assert_eq!(finding(&run, cycle), "Some(EmissionOutOfOrder)");
    assert_eq!(
        run.at("first", run.provenance.len() - 1),
        read(0).to_string()
    );
}

/// Only a publication on a topic the application says is consumed is kept:
/// an observation stays pending until the Analysis it wakes starts, and a
/// cycle completion is never kept, so a Start that claims to be woken by one
/// names no pending publication.
#[test]
fn only_publications_on_consumed_topics_are_kept_until_their_consumer() {
    let trial = trial("nominal");
    let observation = trial.positions(|r| shape::event_name(r) == Some("observation_recorded"))[0];
    let analysis = trial.positions(|r| shape::is_start_of(r, "Analysis"))[0];
    let cycle = trial.positions(|r| shape::event_name(r) == Some("cycle_completed"))[0];
    let run = coordinate(&trial, &trial.journal(), "dataflow");
    let pending = |seq: u64| run.at("pending", run.row_of(seq)).parse::<i64>().unwrap();
    assert_eq!(pending(observation) - pending(observation - 1), 1, "kept");
    assert_eq!(pending(analysis) - pending(analysis - 1), -1, "consumed");
    assert_eq!(pending(cycle), pending(cycle - 1), "never kept");

    // The second Analysis claims to be woken by the first cycle completion.
    let (owner, ordinal) = shape::emission(&trial.record(cycle)).unwrap();
    let second = trial.positions(|r| shape::is_start_of(r, "Analysis"))[1];
    let journal = trial
        .positions(|r| shape::start_seq(r) == Some(second as i64))
        .into_iter()
        .fold(trial.journal(), |journal, seq| {
            journal.edit(seq, |record| {
                record["payload"]["activation"]["caused_by"] = json!({
                    "activation": {"epoch": trial.epoch(), "start_seq": owner},
                    "sequence_no": ordinal,
                });
            })
        });
    let run = coordinate(&trial, &journal, "dataflow");
    assert_eq!(finding(&run, second), "Some(CauseNotPending)");
}

/// Regression: the semi-sync runtime once never finished a tick of the
/// coordinator, whose diagnostic read its own previous value inside a
/// match's scrutinee. Every tick is evaluated, in time.
#[test]
fn the_coordinator_runs_to_completion_on_semi_sync() {
    let scratch = Scratch::new("semi-sync");
    std::fs::copy(
        root().join("examples/screw-detection/declarations.dsrv"),
        scratch.file("declarations.dsrv"),
    )
    .unwrap();
    let spec = scratch.write("root.dsrv", ROOT);
    let journal = root().join("tests/fixtures/journal/lab/outside-writes.jsonl");
    let config = scratch.write(
        "input.json",
        serde_json::to_vec(&json!({"sources": {"journal": {
            "kind": "rpio-observation-clock-file", "variable": "journal",
            "journal_clock": "fixture.journal",
            "files": [journal.display().to_string()],
        }}}))
        .unwrap(),
    );
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_trustworthiness_checker"))
        .arg(&spec)
        .args(["--input-config", config.to_str().unwrap()])
        .args(["--output-stdout", "--runtime", "semi-sync"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    while child.try_wait().unwrap().is_none() {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            child.kill().unwrap();
            panic!("the coordinator did not finish on semi-sync within 60 s");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        stdout.lines().filter(|l| l.starts_with("invalid[")).count(),
        30
    );
}

/// A schema-2 journal composes with the coordinator through the file source:
/// the decoder upgrades each record, completes every version a record names
/// and reads application values against the declared types before the
/// coordinator receives a record.
#[test]
fn classic_source_admits_then_coordinates_the_resolved_observation() {
    use sha2::{Digest, Sha256};
    let scratch = Scratch::new("source-coordinator");
    let source_root = ROOT
        .replace(
            "mod declarations\nuse declarations::*\n",
            "type Knowledge = Union<Counter: Int>\ntype Message = Struct<...>\ntype Trigger = Struct<...>\n",
        )
        .replace(
            "out acquired: Int",
            r#"out committed_value: Int = if List.len(j.latest) == 0 then -1
  else match(List.head(j.latest).value.value) { Counter(n) -> n }
out committed_position: Int = if List.len(j.latest) == 0 then -1
  else List.head(j.latest).position.seq
out acquired: Int"#,
        );
    let spec = scratch.write("root.dsrv", source_root);
    let a = "58b0d153-7a18-44a1-a220-4cc23e54c422";
    let b = "95b28a94-2373-4a89-b05c-e21fd7b277fd";
    let activation = |token: &str, role: &str, cause: Json| {
        json!({"run_id":"callback-run",
        "activation_id":token,"role":role,"producer":role,"loop":["generic"],"caused_by":cause})
    };
    let owner_a = activation(a, "Monitor", json!({"$tag":"None"}));
    let owner_b = activation(
        b,
        "Analysis",
        json!({"$tag":"Some","payload":{"activation_id":a,"ordinal":1}}),
    );
    let initial_ref =
        json!({"store_epoch":"knowledge-store","global_write_sequence":7000,"key":"Counter"});
    let commit_ref =
        json!({"store_epoch":"knowledge-store","global_write_sequence":7001,"key":"Counter"});
    let nothing = json!({"$tag":"Nothing"});
    let one = |reference: &Json| json!({"$tag":"One","payload":reference});
    let phase = |owner: &Json, step: Json, knowledge: Json| {
        json!({"schema_version":2,"$tag":"Phase","payload":{
        "activation":owner,"step":step,"knowledge":knowledge,"arrival":{"journal_time":10.0}}})
    };
    let mut records = vec![
        json!({"schema_version":2,"$tag":"Knowledge","payload":{"version":{"ref":initial_ref,
            "value":{"$tag":"Counter","payload":8},"written_by":{"$tag":"External","payload":{"name":"sensor"}}},
            "arrival":{"journal_time":10.0}}}),
        phase(
            &owner_a,
            json!({"$tag":"Start","payload":{"trigger":{"$tag":"SensorDataReceived"}}}),
            nothing.clone(),
        ),
        phase(&owner_a, json!({"$tag":"Read"}), one(&initial_ref)),
        json!({"schema_version":2,"$tag":"Knowledge","payload":{"version":{"ref":commit_ref,
            "value":{"$tag":"Counter","payload":9},"written_by":{"$tag":"Activation","payload":{
                "run_id":"callback-run","activation_id":a}}},"arrival":{"journal_time":10.0}}}),
        phase(&owner_a, json!({"$tag":"Write"}), one(&commit_ref)),
        phase(
            &owner_a,
            json!({"$tag":"Event","payload":{"name":"observation_recorded",
            "payload":{"detail":{"$tag":"ObservationRecorded"}},"emission":{"activation_id":a,"ordinal":1}}}),
            one(&commit_ref),
        ),
        phase(
            &owner_a,
            json!({"$tag":"End","payload":{"outcome":{"$tag":"Monitored","payload":{"observation":commit_ref}}}}),
            one(&commit_ref),
        ),
        phase(
            &owner_b,
            json!({"$tag":"Start","payload":{"trigger":{"$tag":"ObservationRecorded"}}}),
            nothing.clone(),
        ),
        phase(
            &owner_b,
            json!({"$tag":"End","payload":{"outcome":{"$tag":"Analysed","payload":{"$tag":"Nominal"}}}}),
            nothing,
        ),
    ];
    // An old identical definition received after a newer commit is still a
    // raw receipt, but cannot regress the version or restart availability.
    records.push(records[0].clone());
    records.insert(1, records[0].clone());
    let run = |records: &[Json], case: &str| {
        let text = records
            .iter()
            .map(|record| format!("{record}\n"))
            .collect::<String>();
        let file = scratch.write(&format!("{case}.jsonl"), text.as_bytes());
        let config = json!({"sources":{"journal":{
            "kind":"rpio-observation-clock-file","variable":"journal","journal_clock":"fixture.classic",
            "files":[file],"capture_checks":[{"records":records.len(),"journal_clock":"fixture.classic",
                "sha256":format!("{:x}",Sha256::digest(text.as_bytes()))}]}}});
        let config = scratch.write(
            &format!("{case}.json"),
            serde_json::to_vec(&config).unwrap(),
        );
        std::process::Command::new(env!("CARGO_BIN_EXE_trustworthiness_checker"))
            .arg(&spec)
            .args([
                "--input-config",
                config.to_str().unwrap(),
                "--output-stdout",
            ])
            .env("RUST_LOG", "error")
            .current_dir(root())
            .output()
            .unwrap()
    };
    let output = run(&records, "valid");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows = outputs(&output.stdout);
    assert_eq!(rows["raw"].len(), records.len());
    assert!(rows["invalid"].values().all(|value| value == "false"));
    assert_eq!(
        rows["committed_position"][&1], "1",
        "idempotent receipt keeps the original commit position"
    );
    assert_eq!(rows["acquired"][&5], "2");
    assert_eq!(rows["pending"][&6], "1");
    assert_eq!(rows["pending"][&8], "0");
    assert_eq!(rows["active"][&9], "0");
    assert_eq!(rows["committed_value"][&9], "9");
    assert_eq!(rows["raw"][&10], "true");
    assert_eq!(rows["committed_value"][&10], "9");
    assert_eq!(rows["committed_position"][&10], "6");
    // Every copy of the initial definition is changed alike, so the journal
    // stays consistent and only the value's type is wrong.
    let mut invalid = records;
    for record in &mut invalid {
        if record["payload"]["version"]["ref"]["global_write_sequence"] == 7000 {
            record["payload"]["version"]["value"]["payload"] = json!("wrong integer type");
        }
    }
    let output = run(&invalid, "invalid");
    assert!(
        !output.status.success(),
        "the source must refuse a well-shaped wire value of the wrong declared type"
    );
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("declared type Int"), "{error}");
}

/// Each tick's output values, by name and row.
fn outputs(stdout: &[u8]) -> BTreeMap<String, BTreeMap<usize, String>> {
    let mut outputs = BTreeMap::<String, BTreeMap<usize, String>>::new();
    for line in String::from_utf8_lossy(stdout).lines() {
        let Some((key, value)) = line.split_once(" = ") else {
            continue;
        };
        let Some((name, row)) = key.split_once('[') else {
            continue;
        };
        let Ok(row) = row.trim_end_matches(']').parse() else {
            continue;
        };
        outputs
            .entry(name.to_owned())
            .or_default()
            .insert(row, value.to_owned());
    }
    outputs
}

/// The built-in publication machines distinguish an actual publication from
/// its callback's successful End: a Monitor that ends without publishing its
/// observation is a missing publication, not an observation.
#[test]
fn shared_publication_helpers_keep_end_outcomes_separate_from_publications() {
    let source = format!(
        "{ROOT}{}",
        r#"
use rpio::journal::{Received, Posted, Outcome, Role}
use rpio::maplek
use rpio::maplek::events::{Milestone}
use rpio::maplek::observe::{self, LoopObservation}

def request(r: Received<Trigger>) -> Bool = r.topic == "sensor_data_received"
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
def required(pair: (Role, Outcome<Knowledge>)) -> List<Str> = match(pair) {
  (Monitor, Monitored(_)) -> ["observation_recorded"], _ -> [],
}
aux o: LoopObservation<Knowledge, Message, Trigger, JournalTime, Unit> =
  rpio::maplek::observe::observe::<consumed, request, classify, required,
    rpio::maplek::observe::no_slots, rpio::maplek::observe::no_outcome_slots>(journal)
aux cycle = rpio::maplek::loop(journal)
out observed: Bool = o.sensing.observed
out analysed: Bool = o.sensing.analysed
out missing: Bool = o.protocol.missing_publication
out callback_ended: Bool = matches(o.record, Some(Phase({ step: End(_), .. })))
out protocol: Bool = cycle.protocol_followed
"#
    );
    let trial = trial("nominal");
    let run = coordinate_with_spec(&trial, &trial.journal(), "dataflow", &source);
    let publications =
        trial.positions(|record| shape::event_name(record) == Some("observation_recorded"));
    assert_eq!(run.true_positions("observed"), publications);
    let analyses =
        trial.positions(|record| shape::event_name(record) == Some("detection_completed"));
    assert_eq!(run.true_positions("analysed"), analyses);
    assert!(run.true_rows("missing").is_empty());
    assert_eq!(
        run.true_positions("callback_ended"),
        trial.positions(|record| shape::step(record) == Some("End"))
    );
    // The outcome-cycle helper deliberately describes one sequential loop.
    // These captures nest Analysis inside Monitor: nominal Analysis closes
    // the cycle before its caller Monitor returns. Preserve the precise
    // out-of-protocol facts rather than pretending this helper owns nesting.
    let outside: Vec<_> = run.outputs["protocol"]
        .iter()
        .filter(|(_, value)| value.as_str() == "false")
        .map(|(row, _)| run.position(*row).unwrap())
        .collect();
    assert_eq!(
        outside,
        trial.positions(|record| shape::is_end_of(record, "Monitor"))
    );
    let missing = publications[0];
    let journal = trial.journal().edit(missing, |record| {
        record["payload"]["step"]["payload"]["topic"] = json!("unselected_completion");
    });
    let ended = trial.positions(|record| shape::is_end_of(record, "Monitor"))[0];
    let run = coordinate_with_spec(&trial, &journal, "dataflow", &source);
    assert_eq!(run.true_positions("missing"), [ended]);
    assert!(run.flag("callback_ended", run.row_of(ended)));
    assert!(
        !run.flag("observed", run.row_of(ended)),
        "a successful End supplies no missing publication"
    );
}
