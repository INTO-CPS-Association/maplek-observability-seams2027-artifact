//! Running specifications over the ScrewDetection captures.
//!
//! A [`Trial`] is one capture from `tests/fixtures/journal/app`: its records
//! and its independently sampled clock. [`Journal`] is an editable copy of its records for SHARD-style
//! mutations (edit one record as JSON, delete or truncate a line). [`Checker`]
//! runs the checker binary on a specification with the
//! `rpio-observation-clock-file` input [`replay_config`] builds from the trial,
//! and [`Run`] reads the result back by output name and by journal position,
//! using the provenance file the source writes.
//!
//! Nothing here interprets checker output: tests state their expectations
//! from the trial's scenario and the specification text.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value as Json, json};

/// One verified capture and its metadata.
#[derive(Clone, Debug)]
pub struct Trial {
    pub name: String,
    pub dir: PathBuf,
    pub meta: Json,
    /// The capture's records, one JSON text per line, without LF.
    pub lines: Vec<String>,
}

impl Trial {
    /// Load `<dir>/<name>.trial.json` and the capture it names.
    pub fn load(dir: &Path, name: &str) -> Self {
        let meta: Json = serde_json::from_slice(
            &std::fs::read(dir.join(format!("{name}.trial.json")))
                .unwrap_or_else(|error| panic!("{name}.trial.json: {error}")),
        )
        .unwrap();
        let capture = dir.join(meta["capture_file"].as_str().unwrap());
        let lines = std::fs::read_to_string(&capture)
            .map(|text| text.lines().map(str::to_owned).collect())
            .unwrap_or_default();
        Self {
            name: name.into(),
            dir: dir.into(),
            meta,
            lines,
        }
    }

    pub fn epoch(&self) -> &str {
        self.meta["observation_epoch"].as_str().unwrap()
    }
    pub fn clock_label(&self) -> &str {
        self.meta["journal_clock"].as_str().unwrap()
    }
    pub fn after(&self) -> u64 {
        self.meta["start_after_seq"].as_u64().unwrap()
    }
    pub fn through(&self) -> u64 {
        self.meta["through_seq"].as_u64().unwrap()
    }
    pub fn clock_file(&self) -> PathBuf {
        self.dir.join(self.meta["clock_file"].as_str().unwrap())
    }
    /// The independently sampled clock, as `(time, through)`.
    pub fn clock_samples(&self) -> Vec<(f64, u64)> {
        std::fs::read_to_string(self.clock_file())
            .unwrap()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| {
                let sample: Json = serde_json::from_str(line).unwrap();
                (
                    sample["time"].as_f64().unwrap(),
                    sample["through"].as_u64().unwrap(),
                )
            })
            .collect()
    }

    /// The record at position `seq`, parsed.
    pub fn record(&self, seq: u64) -> Json {
        serde_json::from_str(&self.lines[(seq - self.after() - 1) as usize]).unwrap()
    }

    /// Positions of the records `select` accepts, in order.
    pub fn positions(&self, select: impl Fn(&Json) -> bool) -> Vec<u64> {
        (self.after() + 1..=self.through())
            .filter(|seq| select(&self.record(*seq)))
            .collect()
    }

    /// An editable archived capture read from bytes, retaining malformed input.
    pub fn journal_from_bytes(&self, bytes: &[u8]) -> Journal {
        let final_lf = bytes.ends_with(b"\n");
        let mut lines: Vec<Vec<u8>> = bytes.split(|b| *b == b'\n').map(|l| l.to_vec()).collect();
        if final_lf {
            lines.pop();
        }
        Journal {
            after: self.after(),
            lines,
            final_lf,
        }
    }

    /// An editable copy of the records.
    pub fn journal(&self) -> Journal {
        Journal {
            after: self.after(),
            lines: self
                .lines
                .iter()
                .map(|line| line.clone().into_bytes())
                .collect(),
            final_lf: true,
        }
    }
}

/// What a record is, read from its JSON: its tag, step tag and names.
pub mod shape {
    use super::Json;

    /// The record's own position in its run.
    pub fn position_seq(record: &Json) -> u64 {
        record["position"]["seq"].as_u64().unwrap()
    }
    pub fn step(record: &Json) -> Option<&str> {
        record["payload"]["step"]["$tag"].as_str()
    }
    pub fn producer(record: &Json) -> Option<&str> {
        record["payload"]["activation"]["producer"].as_str()
    }
    pub fn start_seq(record: &Json) -> Option<i64> {
        record["payload"]["activation"]["start_seq"].as_i64()
    }
    /// The topic an Event publishes on.
    pub fn event_name(record: &Json) -> Option<&str> {
        (step(record) == Some("Event"))
            .then(|| record["payload"]["step"]["payload"]["topic"].as_str())
            .flatten()
    }
    pub fn is_start_of(record: &Json, producer_name: &str) -> bool {
        step(record) == Some("Start") && producer(record) == Some(producer_name)
    }
    pub fn is_end_of(record: &Json, producer_name: &str) -> bool {
        step(record) == Some("End") && producer(record) == Some(producer_name)
    }
    /// `(start_seq, sequence_no)` of the emission that woke a Start.
    pub fn cause(record: &Json) -> Option<(i64, i64)> {
        let cause = &record["payload"]["activation"]["caused_by"];
        (!cause.is_null()).then(|| {
            (
                cause["activation"]["start_seq"].as_i64().unwrap(),
                cause["sequence_no"].as_i64().unwrap(),
            )
        })
    }
    /// Whether `value` is a Knowledge tuple `{ref, value, written_by}`.
    pub fn is_tuple(value: &Json) -> bool {
        value.get("ref").is_some()
            && value.get("value").is_some()
            && value.get("written_by").is_some()
    }
    /// Every Knowledge tuple a record carries, wherever it is: a Knowledge
    /// record's version, a Read's or Write's value, an Event's evidence and
    /// an End outcome's fields.
    pub fn tuples(record: &Json) -> Vec<&Json> {
        fn walk<'a>(value: &'a Json, out: &mut Vec<&'a Json>) {
            if is_tuple(value) {
                out.push(value);
                return;
            }
            match value {
                Json::Object(members) => members.values().for_each(|m| walk(m, out)),
                Json::Array(items) => items.iter().for_each(|i| walk(i, out)),
                _ => {}
            }
        }
        let mut out = Vec::new();
        walk(record, &mut out);
        out
    }
    /// Apply `edit` to every Knowledge tuple a record carries.
    pub fn tuples_mut(record: &mut Json, edit: &mut dyn FnMut(&mut Json)) {
        if is_tuple(record) {
            edit(record);
            return;
        }
        match record {
            Json::Object(members) => members.values_mut().for_each(|m| tuples_mut(m, edit)),
            Json::Array(items) => items.iter_mut().for_each(|i| tuples_mut(i, edit)),
            _ => {}
        }
    }
    /// The tuple a record commits: a Write's value or a Knowledge version.
    pub fn written(record: &Json) -> Option<&Json> {
        match (record["$tag"].as_str(), step(record)) {
            (Some("Knowledge"), _) => Some(&record["payload"]["version"]),
            (_, Some("Write")) => Some(&record["payload"]["step"]["payload"]["value"]),
            _ => None,
        }
    }
    /// The tuple an Event cites under `slot`.
    pub fn cited<'a>(record: &'a Json, slot: &str) -> &'a Json {
        &record["payload"]["evidence"][slot]
    }
    /// `(start_seq, sequence_no)` an Event publishes.
    pub fn emission(record: &Json) -> Option<(i64, i64)> {
        (step(record) == Some("Event")).then(|| {
            (
                start_seq(record).unwrap(),
                record["payload"]["step"]["payload"]["sequence_no"]
                    .as_i64()
                    .unwrap(),
            )
        })
    }
}

/// Editable capture lines for SHARD-style mutations. Positions name the
/// original records, so edits compose.
#[derive(Clone, Debug)]
pub struct Journal {
    after: u64,
    lines: Vec<Vec<u8>>,
    final_lf: bool,
}

impl Journal {
    fn index(&self, seq: u64) -> usize {
        (seq - self.after - 1) as usize
    }
    /// The record at position `seq`, parsed, as edited so far.
    pub fn record(&self, seq: u64) -> Json {
        serde_json::from_slice(&self.lines[self.index(seq)]).unwrap()
    }
    /// Edit the record at `seq` as JSON.
    pub fn edit(mut self, seq: u64, edit: impl FnOnce(&mut Json)) -> Self {
        let index = self.index(seq);
        let mut record: Json = serde_json::from_slice(&self.lines[index]).unwrap();
        edit(&mut record);
        self.lines[index] = serde_json::to_vec(&record).unwrap();
        self
    }
    /// Replace the bytes of the record at `seq`.
    pub fn replace(mut self, seq: u64, bytes: impl Into<Vec<u8>>) -> Self {
        let index = self.index(seq);
        self.lines[index] = bytes.into();
        self
    }
    /// Delete the record at `seq`; later records keep their positions.
    pub fn delete(mut self, seq: u64) -> Self {
        let index = self.index(seq);
        self.lines.remove(index);
        self
    }
    /// Drop the final LF and `cut` bytes of the last record.
    pub fn truncate_last(mut self, cut: usize) -> Self {
        let last = self.lines.last_mut().unwrap();
        let keep = last.len().saturating_sub(cut);
        last.truncate(keep);
        self.final_lf = false;
        self
    }
    pub fn bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (index, line) in self.lines.iter().enumerate() {
            out.extend_from_slice(line);
            if self.final_lf || index + 1 < self.lines.len() {
                out.push(b'\n');
            }
        }
        out
    }
}

impl Journal {
    /// The number of lines, whether or not each holds a record.
    pub fn len(&self) -> usize {
        self.lines.len()
    }

    /// Whether the journal has no lines.
    pub fn is_empty(&self) -> bool {
        self.lines.is_empty()
    }

    /// The position each line's record states, in line order. A line that
    /// is not a record stands where the record after its predecessor would.
    pub fn line_positions(&self) -> Vec<u64> {
        let mut previous = self.after;
        self.lines
            .iter()
            .map(|line| {
                let seq = serde_json::from_slice::<Json>(line)
                    .ok()
                    .and_then(|record| record["position"]["seq"].as_u64())
                    .unwrap_or(previous + 1);
                previous = seq;
                seq
            })
            .collect()
    }

    /// How many lines carry records at positions up to `seq`: the records
    /// a clock sample taken after `seq` was written covers.
    pub fn covered(&self, seq: u64) -> usize {
        self.line_positions()
            .iter()
            .rposition(|position| *position <= seq)
            .map_or(0, |line| line + 1)
    }
}

/// The `rpio-observation-clock-file` input for `journal`, written at
/// `file`, under `trial`'s clock: the trial's clock samples are each
/// scheduled after the records they cover, the file is checked against its
/// own extent and digest, and provenance is written to `provenance`.
pub fn replay_config(
    trial: &Trial,
    journal: &Journal,
    file: &Path,
    provenance: &Path,
    variable: &str,
) -> Json {
    use sha2::{Digest, Sha256};
    let bytes = journal.bytes();
    let records = bytes
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.iter().all(u8::is_ascii_whitespace))
        .count();
    let samples: Vec<Json> = trial
        .clock_samples()
        .into_iter()
        .map(|(time, through)| json!({"time": time, "through": journal.covered(through)}))
        .collect();
    json!({"sources": {"journal": {
        "kind": "rpio-observation-clock-file",
        "variable": variable,
        "journal_clock": trial.clock_label(),
        "files": [file.display().to_string()],
        "capture_checks": [{
            "records": records,
            "sha256": format!("{:x}", Sha256::digest(&bytes)),
            "journal_clock": trial.clock_label(),
        }],
        "clock_samples": samples,
        "provenance": provenance.display().to_string(),
    }}})
}

/// A fresh directory under the system temporary directory, removed on drop.
pub struct Scratch(PathBuf);

impl Scratch {
    pub fn new(tag: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "tc-{tag}-{}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    pub fn path(&self) -> &Path {
        &self.0
    }
    pub fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
    pub fn write(&self, name: &str, bytes: impl AsRef<[u8]>) -> PathBuf {
        let path = self.file(name);
        std::fs::write(&path, bytes).unwrap();
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The checker binary and where it runs.
#[derive(Clone, Debug)]
pub struct Checker {
    pub binary: PathBuf,
    pub cwd: PathBuf,
}

/// What one checker run produced.
#[derive(Clone, Debug)]
pub struct Run {
    pub success: bool,
    pub stderr: String,
    /// Output values by name, by row.
    pub outputs: BTreeMap<String, BTreeMap<usize, String>>,
    /// Each tick's provenance line, by row.
    pub provenance: Vec<Json>,
    /// The journal file's `after`: provenance cursors name 1-based lines.
    pub after: u64,
}

impl Checker {
    /// Run `spec` with `config` on `runtime`, printing outputs to stdout.
    pub fn run(&self, spec: &Path, config: &Json, runtime: &str, after: u64) -> Run {
        let scratch = Scratch::new("run");
        let config_path = scratch.write("input.json", serde_json::to_vec(config).unwrap());
        let provenance = config["sources"]["journal"]["provenance"]
            .as_str()
            .map(PathBuf::from);
        let output = Command::new(&self.binary)
            .arg(spec)
            .args(["--input-config", config_path.to_str().unwrap()])
            .args(["--output-stdout", "--runtime", runtime])
            .env("RUST_LOG", "error")
            .current_dir(&self.cwd)
            .output()
            .expect("the checker runs");
        let mut outputs = BTreeMap::<String, BTreeMap<usize, String>>::new();
        for line in String::from_utf8_lossy(&output.stdout).lines() {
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
        let provenance = provenance
            .and_then(|path| std::fs::read_to_string(path).ok())
            .map(|text| {
                text.lines()
                    .map(|line| serde_json::from_str(line).unwrap())
                    .collect()
            })
            .unwrap_or_default();
        Run {
            success: output.status.success(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
            outputs,
            provenance,
            after,
        }
    }
}

impl Run {
    /// Name each journal row by the position its record states rather than
    /// by its line, so that a line deleted from `journal` does not shift the
    /// positions of the records after it.
    pub fn with_positions(mut self, journal: &Journal) -> Self {
        let positions = journal.line_positions();
        for row in &mut self.provenance {
            let Some(origins) = row["origins"].as_array_mut() else {
                continue;
            };
            for origin in origins.iter_mut().filter(|o| o["member"] == "journal") {
                let line: usize = origin["cursor"]
                    .as_str()
                    .and_then(|cursor| cursor.rsplit_once(':'))
                    .and_then(|(_, line)| line.parse().ok())
                    .expect("a file cursor is path:line");
                origin["archive_position"] = json!(positions[line - 1]);
            }
        }
        self
    }

    /// Rows printed for an output.
    pub fn rows(&self, name: &str) -> usize {
        self.outputs.get(name).map_or(0, BTreeMap::len)
    }

    /// The value of `name` on `row`.
    pub fn at(&self, name: &str, row: usize) -> &str {
        self.outputs
            .get(name)
            .and_then(|rows| rows.get(&row))
            .unwrap_or_else(|| panic!("no {name}[{row}]"))
    }

    /// Whether `name` printed `true` on `row`.
    pub fn flag(&self, name: &str, row: usize) -> bool {
        self.at(name, row) == "true"
    }

    /// Rows on which `name` printed `true`.
    pub fn true_rows(&self, name: &str) -> Vec<usize> {
        self.outputs
            .get(name)
            .map(|rows| {
                rows.iter()
                    .filter(|(_, value)| *value == "true")
                    .map(|(row, _)| *row)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The journal position a row's record came from, if it carried one.
    pub fn position(&self, row: usize) -> Option<u64> {
        let origins = self.provenance.get(row)?["origins"].as_array()?;
        origins
            .iter()
            .find(|o| o["member"] == "journal")
            .and_then(|origin| {
                if let Some(position) = origin.get("archive_position") {
                    return position.as_u64();
                }
                let cursor = origin["cursor"].as_str().unwrap();
                let (_, tail) = cursor.rsplit_once(':').unwrap();
                match tail.split_once('-') {
                    // A Redis entry ID `<seq>-1`.
                    Some((seq, _)) => Some(seq.parse().unwrap()),
                    None => Some(self.after + tail.parse::<u64>().unwrap()),
                }
            })
    }

    /// The row carrying the record at `seq`.
    pub fn row_of(&self, seq: u64) -> usize {
        (0..self.provenance.len())
            .find(|row| self.position(*row) == Some(seq))
            .unwrap_or_else(|| panic!("no row carries position {seq}"))
    }

    /// Positions of the records on rows where `name` printed `true`.
    pub fn true_positions(&self, name: &str) -> Vec<u64> {
        self.true_rows(name)
            .into_iter()
            .filter_map(|row| self.position(row))
            .collect()
    }

    /// Every output, row by row, for comparing whole traces.
    pub fn trace(&self) -> &BTreeMap<String, BTreeMap<usize, String>> {
        &self.outputs
    }
}

/// Small journals in the ScrewDetection vocabulary for the library and
/// runtime tests. The record on line `k` is at position `k`, so the tests'
/// row indices are positions. `tests/fixtures/journal/lab` holds their files;
/// a drift test keeps them equal to these recipes.
pub mod lab {
    use serde_json::{Value as Json, json};

    use crate::journal::{ActivationId, Emission, Resolved, Role, Trace, TraceBuilder, outcome};

    pub const EPOCH: &str = "lab-run";
    pub const CLOCK: &str = "fixture.journal";

    fn builder() -> TraceBuilder {
        TraceBuilder::new(EPOCH).clock_label(CLOCK)
    }

    fn at(t: &mut TraceBuilder, seconds: f64) {
        t.at_us((seconds * 1e6).round() as i64);
    }

    pub fn frame_ref() -> Json {
        json!({"frame_path": "frames/cycle-1.jpg", "timestamp": "2026-10-09T00:00:00Z",
               "detection_type": "screw", "tcp_pose": null, "brightness": 120.0})
    }
    pub fn detections() -> Json {
        json!({"items": [], "screw_entropy": 0.9, "adaptive_cycle": true, "model_id": 1,
               "detection_type": "screw", "frame_path": "frames/cycle-1.jpg"})
    }
    pub fn entropy_history() -> Json {
        json!({"values": [0.9, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9], "model_id": 1})
    }
    pub fn running_average() -> Json {
        json!({"value": 0.9})
    }
    pub fn active_model() -> Json {
        json!({"model_id": 1})
    }
    pub fn candidate_model() -> Json {
        json!({"model_id": 2})
    }
    pub fn in_planning() -> Json {
        json!({"in_planning": false})
    }
    pub fn replanning_counter() -> Json {
        json!({"count": 0})
    }
    pub fn legit_result() -> Json {
        json!({"is_legit": true, "candidate_model_id": 2, "candidate_avg_entropy": 0.1,
               "current_avg_entropy": 0.9, "evidence_count": 10, "evidence_complete": true,
               "evidence_matches_window": true, "evidence_unique": true})
    }
    pub fn action_command() -> Json {
        json!({"command": "swap_model", "model_id": 2, "effect_model_id": 2,
               "effect_acknowledged": true})
    }

    fn start(
        t: &mut TraceBuilder,
        role: Role,
        topic: &str,
        message: Json,
        cause: Option<&Emission>,
    ) -> ActivationId {
        t.start(role.as_str(), role, "event", topic, message, cause)
    }
    fn sensor_request() -> Json {
        json!({"detection_type": "screw"})
    }

    /// One adaptation: a Monitor, Analysis, Plan, Legitimate and Execute
    /// callback in turn, each woken by its predecessor, with Knowledge written
    /// outside any callback between them (which a producer does only before
    /// its loop starts). The anomaly cites an `EntropyHistory` its Analysis
    /// never read, so the coordinator reports it as not acquired: the journal
    /// exercises timing and Knowledge views, not a clean run.
    pub fn outside_writes() -> Trace {
        let mut t = builder();
        at(&mut t, 0.0);
        t.knowledge("Detections", detections(), "Analysis");
        at(&mut t, 0.5);
        t.knowledge("EntropyHistory", entropy_history(), "Analysis");
        at(&mut t, 1.0);
        let monitor = start(
            &mut t,
            Role::Monitor,
            "sensor_data_received",
            sensor_request(),
            None,
        );
        at(&mut t, 1.1);
        t.read(&monitor, "EntropyHistory");
        at(&mut t, 1.2);
        let frame = t.write(&monitor, "FrameRef", frame_ref());
        at(&mut t, 1.25);
        t.knowledge("ActiveModel", active_model(), "Execute");
        at(&mut t, 1.3);
        let observed = t.event(
            &monitor,
            "observation_recorded",
            json!({}),
            &[("frame", &frame)],
        );
        at(&mut t, 1.4);
        t.end(&monitor, outcome::monitored(&frame));

        at(&mut t, 2.0);
        let analysis = start(
            &mut t,
            Role::Analysis,
            "observation_recorded",
            json!({}),
            Some(&observed),
        );
        at(&mut t, 2.1);
        t.read(&analysis, "FrameRef");
        at(&mut t, 2.2);
        let average = t.write(&analysis, "RunningAvgEntropy", running_average());
        at(&mut t, 2.25);
        t.knowledge("InPlanning", in_planning(), "Analysis");
        at(&mut t, 2.3);
        let history: Resolved = t.latest("EntropyHistory").unwrap().clone();
        let anomaly = t.event(
            &analysis,
            "anomaly_detected",
            json!({}),
            &[("average", &average), ("history", &history)],
        );
        at(&mut t, 2.4);
        t.end(&analysis, outcome::anomaly(&average));

        at(&mut t, 3.0);
        let plan = start(
            &mut t,
            Role::Plan,
            "anomaly_detected",
            json!({}),
            Some(&anomaly),
        );
        at(&mut t, 3.1);
        let candidate = t.write(&plan, "CandidateModel", candidate_model());
        at(&mut t, 3.15);
        t.knowledge("ReplanningCounter", replanning_counter(), "Plan");
        at(&mut t, 3.2);
        let proposed = t.event(&plan, "plan_generated", json!({}), &[("plan", &candidate)]);
        at(&mut t, 3.3);
        t.end(&plan, outcome::generated(&candidate));

        at(&mut t, 4.0);
        let legitimate = start(
            &mut t,
            Role::Legitimate,
            "plan_generated",
            json!({}),
            Some(&proposed),
        );
        at(&mut t, 4.1);
        let result = t.write(&legitimate, "LegitResult", legit_result());
        at(&mut t, 4.15);
        t.knowledge("Detections", detections(), "Analysis");
        at(&mut t, 4.2);
        let accepted = t.event(
            &legitimate,
            "plan_validated",
            json!({}),
            &[("plan", &candidate), ("result", &result)],
        );
        at(&mut t, 4.3);
        t.end(&legitimate, outcome::legitimised(true, &candidate, &result));

        at(&mut t, 5.0);
        let execute = start(
            &mut t,
            Role::Execute,
            "plan_validated",
            json!({}),
            Some(&accepted),
        );
        at(&mut t, 5.1);
        t.service_started(&execute, "swap_model", "req-a");
        at(&mut t, 5.2);
        t.service_completed(&execute, "swap_model", "req-a", true);
        at(&mut t, 5.3);
        let effect = t.write(&execute, "ActionCommand", action_command());
        at(&mut t, 5.35);
        t.knowledge("InPlanning", in_planning(), "Execute");
        at(&mut t, 5.4);
        t.end(&execute, outcome::applied(&candidate, &effect));
        t.finish()
    }

    fn execute_start(t: &mut TraceBuilder) -> ActivationId {
        start(t, Role::Execute, "plan_validated", json!({}), None)
    }

    /// `service-rearm`: a swap request abandoned by its callback's failed End,
    /// a second callback's request, the first request's late completion, the
    /// second's completion, and a third callback.
    pub fn service_rearm() -> Trace {
        let mut t = builder();
        at(&mut t, 0.0);
        let first = execute_start(&mut t);
        at(&mut t, 1.0);
        t.service_started(&first, "swap_model", "req-a");
        at(&mut t, 3.0);
        t.end(
            &first,
            outcome::aborted(outcome::failed("owner callback failed")),
        );
        at(&mut t, 12.0);
        let second = execute_start(&mut t);
        at(&mut t, 13.0);
        t.service_started(&second, "swap_model", "req-b");
        at(&mut t, 14.0);
        t.service_completed(&first, "swap_model", "req-a", true);
        at(&mut t, 15.0);
        t.service_completed(&second, "swap_model", "req-b", true);
        at(&mut t, 16.0);
        execute_start(&mut t);
        t.finish()
    }

    /// `service-pending`: one swap request that never completes.
    pub fn service_pending() -> Trace {
        let mut t = builder();
        at(&mut t, 10.0);
        let execute = execute_start(&mut t);
        at(&mut t, 11.0);
        t.service_started(&execute, "swap_model", "req-a");
        t.finish()
    }

    /// `handoff-terminals`: a proposal whose Legitimate starts before the
    /// Plan ends (an overlap), a proposal withdrawn by its own End, and an
    /// unrelated Start.
    pub fn handoff_terminals() -> Trace {
        let mut t = builder();
        at(&mut t, 0.0);
        let first = start(&mut t, Role::Plan, "anomaly_detected", json!({}), None);
        at(&mut t, 2.0);
        let proposed = t.event(&first, "plan_generated", json!({}), &[]);
        at(&mut t, 3.0);
        start(
            &mut t,
            Role::Legitimate,
            "plan_generated",
            json!({}),
            Some(&proposed),
        );
        at(&mut t, 4.0);
        t.end(&first, outcome::no_plan());
        at(&mut t, 5.0);
        let second = start(&mut t, Role::Plan, "anomaly_detected", json!({}), None);
        at(&mut t, 6.0);
        t.event(&second, "plan_generated", json!({}), &[]);
        at(&mut t, 7.0);
        t.end(&second, outcome::no_plan());
        at(&mut t, 8.0);
        start(
            &mut t,
            Role::Monitor,
            "sensor_data_received",
            sensor_request(),
            None,
        );
        t.finish()
    }

    /// Every lab journal by file stem.
    pub fn all() -> Vec<(&'static str, Trace)> {
        vec![
            ("outside-writes", outside_writes()),
            ("service-rearm", service_rearm()),
            ("service-pending", service_pending()),
            ("handoff-terminals", handoff_terminals()),
        ]
    }
}
