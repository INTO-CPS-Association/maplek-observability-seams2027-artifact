//! Reading RPIO journal files whole, for a finite replay.
//!
//! Each nonblank line is one journal record, of schema 2 or 4, in the order
//! the producer wrote it; files are read in order as one journal. A capture
//! of a two-stream journal may hold a phase record before the Knowledge
//! record of a version it names, so every version a file writes is
//! remembered before any record is read. Records are then decoded in order,
//! kept as an `Incomplete` record where the reading asks for that, and seen
//! through the reading's view.
//!
//! A frozen capture is checked whole before anything is decoded: its digest,
//! its extent, its final line terminator and the clock its records name. A
//! version written twice with different contents is refused, so neither a
//! view nor the order of the records can choose between the definitions.

use std::collections::BTreeMap;

use anyhow::Context;
use ecow::EcoString;
use serde_json::Value as Json;
use sha2::{Digest, Sha256};

use crate::core::{InputBatch, Value, VarName};

use super::decoder::JournalDecoder;
use super::journal_view::{JournalReading, Unrecorded};
use super::knowledge_resolver::Version;
use super::model::DecodedRecord;

/// One decoded journal record, and where it was read: the file and line, as
/// `path:line`.
#[derive(Debug)]
pub(crate) struct FileRecord {
    pub record: DecodedRecord,
    pub cursor: EcoString,
}

/// Every record of `files`, each as one update of `variable`.
pub(crate) fn read_files(
    files: &[String],
    variable: VarName,
    decoder: &JournalDecoder,
    reading: &JournalReading,
    checks: &[crate::io::config::RpioCaptureCheck],
) -> anyhow::Result<Vec<InputBatch<Value>>> {
    Ok(read_records(files, decoder, reading, checks)?
        .into_iter()
        .map(|record| InputBatch::update(variable.clone(), record.record.into_value()))
        .collect())
}

/// Validate a frozen capture before any record is decoded or a view removes
/// any. A missing final record or a changed internal record is a source
/// error, rather than a shorter replay that appears to complete successfully.
pub(crate) fn read_records(
    files: &[String],
    decoder: &JournalDecoder,
    reading: &JournalReading,
    checks: &[crate::io::config::RpioCaptureCheck],
) -> anyhow::Result<Vec<FileRecord>> {
    anyhow::ensure!(
        checks.is_empty() || checks.len() == files.len(),
        "RPIO capture_checks must name every configured file in order"
    );
    let mut parsed = Vec::new();
    for (file_index, path) in files.iter().enumerate() {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("RPIO observation file `{path}` could not be read"))?;
        let check = checks.get(file_index);
        if let Some(check) = check {
            let digest = format!("{:x}", Sha256::digest(contents.as_bytes()));
            anyhow::ensure!(
                digest.eq_ignore_ascii_case(&check.sha256),
                "RPIO observation file `{path}` SHA-256 differs from its frozen capture"
            );
            let records = contents
                .lines()
                .filter(|line| !line.trim().is_empty())
                .count();
            anyhow::ensure!(
                records == check.records,
                "RPIO observation file `{path}` capture extent differs: expected {} records, received {records}",
                check.records
            );
            anyhow::ensure!(
                contents.is_empty() || contents.ends_with('\n'),
                "RPIO observation file `{path}` has no final line terminator"
            );
        }
        for (index, line) in contents.lines().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let cursor: EcoString = format!("{path}:{}", index + 1).into();
            let record: Json = serde_json::from_str(line)
                .with_context(|| format!("RPIO observation file `{path}` line {}", index + 1))?;
            if let Some(check) = check
                // Schema 4 writes the arrival beside the payload; schema 2 in it.
                && let Some(clock) = record
                    .pointer("/arrival/journal_clock")
                    .or_else(|| record.pointer("/payload/arrival/journal_clock"))
            {
                anyhow::ensure!(
                    clock.as_str() == Some(check.journal_clock.as_str()),
                    "RPIO observation file `{path}` line {} clock {clock} differs from capture clock `{}`",
                    index + 1,
                    check.journal_clock
                );
            }
            parsed.push((cursor, record));
        }
    }

    let mut decoder = decoder.clone();
    let mut definitions = Definitions::default();
    for (cursor, record) in &parsed {
        refuse_redefinition(&mut definitions, record).with_context(|| at(cursor))?;
        decoder.index(record);
    }
    let mut records = Vec::with_capacity(parsed.len());
    for (cursor, json) in parsed {
        let record = match decoder.decode(&json) {
            Ok(record) => record,
            Err(error)
                if error.is_unrecorded()
                    && reading.unrecorded == Unrecorded::Incomplete
                    && json.get("$tag").and_then(Json::as_str) == Some("Phase") =>
            {
                decoder
                    .decode_incomplete(&json)
                    .with_context(|| at(&cursor))?
            }
            Err(error) => return Err(error).with_context(|| at(&cursor)),
        };
        let Some(value) = reading.project(record.value().clone()) else {
            continue;
        };
        records.push(FileRecord {
            record: record.with_value(value),
            cursor,
        });
    }
    Ok(records)
}

/// `RPIO observation file `<path>` line <n>`, from a `path:line` cursor.
fn at(cursor: &str) -> String {
    let (path, line) = cursor.rsplit_once(':').expect("a cursor is path:line");
    format!("RPIO observation file `{path}` line {line}")
}

/// The versions a journal has defined inline, and the key each committed
/// write sequence of a store epoch belongs to.
#[derive(Default)]
struct Definitions {
    versions: BTreeMap<Version, (Json, Json)>,
    keys: BTreeMap<(EcoString, i64), EcoString>,
}

/// Remember the version a record defines inline, refusing one already
/// defined with other contents: a Knowledge record's version, or the value of
/// a schema-4 Write. A version is immutable, so two definitions that differ
/// are contradictory history rather than an update. The global write
/// sequence is one counter shared by every key of a store epoch, so a
/// sequence already committed for one key cannot commit another.
fn refuse_redefinition(definitions: &mut Definitions, record: &Json) -> anyhow::Result<()> {
    let defined = match record.get("$tag").and_then(Json::as_str) {
        Some("Knowledge") => record.pointer("/payload/version"),
        Some("Phase")
            if record.pointer("/payload/step/$tag").and_then(Json::as_str) == Some("Write") =>
        {
            record.pointer("/payload/step/payload/value")
        }
        _ => None,
    };
    let Some(defined) = defined else {
        return Ok(());
    };
    let (Some(version), Some((value, writer))) = (
        defined.get("ref").and_then(Version::of_json),
        defined.get("value").zip(defined.get("written_by")),
    ) else {
        // A bare version names a write rather than defining one.
        return Ok(());
    };
    let slot = (version.store_epoch.clone(), version.global_write_sequence);
    if let Some(key) = definitions.keys.get(&slot)
        && *key != version.key
    {
        anyhow::bail!(
            "{version} reuses write sequence {} of store epoch `{}`, already committed for `{key}`",
            version.global_write_sequence,
            version.store_epoch
        );
    }
    let contents = (value.clone(), writer.clone());
    match definitions.versions.get(&version) {
        Some(earlier) if *earlier != contents => {
            anyhow::bail!("an immutable write of {version} differs from its earlier definition")
        }
        Some(_) => Ok(()),
        None => {
            definitions.keys.insert(slot, version.key.clone());
            definitions.versions.insert(version, contents);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::JournalCapability;
    use super::super::journal_view::UNATTRIBUTED;
    use super::*;

    fn decoder() -> JournalDecoder {
        JournalDecoder::new(Default::default(), Some("fixture.journal".into()))
    }

    const MONITOR: &str = r#"{"run_id":"r","loop":["l"],"role":"Monitor","activation_id":"a1","caused_by":{"$tag":"None"}}"#;

    fn frame(sequence: i64, brightness: f64, journal_time: f64) -> String {
        format!(
            r#"{{"schema_version":2,"$tag":"Knowledge","payload":{{"version":{{"ref":{{"store_epoch":"E","global_write_sequence":{sequence},"key":"FrameRef"}},"value":{{"$tag":"FrameRef","payload":{{"brightness":{brightness}}}}},"written_by":{{"$tag":"External","payload":{{"name":"test"}}}}}},"arrival":{{"journal_time":{journal_time}}}}}}}"#
        )
    }

    fn start(journal_time: f64) -> String {
        format!(
            r#"{{"schema_version":2,"$tag":"Phase","payload":{{"activation":{MONITOR},"step":{{"$tag":"Start","payload":{{"trigger":{{"$tag":"Unrecognized"}}}}}},"knowledge":{{"$tag":"Nothing"}},"arrival":{{"journal_time":{journal_time}}}}}}}"#
        )
    }

    fn read_of(sequence: i64, journal_time: f64) -> String {
        format!(
            r#"{{"schema_version":2,"$tag":"Phase","payload":{{"activation":{MONITOR},"step":{{"$tag":"Read","payload":{{"key":"FrameRef"}}}},"knowledge":{{"$tag":"One","payload":{{"store_epoch":"E","global_write_sequence":{sequence},"key":"FrameRef"}}}},"arrival":{{"journal_time":{journal_time}}}}}}}"#
        )
    }

    fn write_of(sequence: i64, journal_time: f64) -> String {
        read_of(sequence, journal_time).replace(r#""$tag":"Read""#, r#""$tag":"Write""#)
    }

    /// The Knowledge record of a version the Monitor activation wrote.
    fn written(sequence: i64, journal_time: f64) -> String {
        frame(sequence, 0.5, journal_time).replace(
            r#"{"$tag":"External","payload":{"name":"test"}}"#,
            r#"{"$tag":"Activation","payload":{"run_id":"r","activation_id":"a1"}}"#,
        )
    }

    fn journal(lines: &[String]) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!(
            "tc-rpio-observation-{}-{}.jsonl",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::write(&path, lines.join("\n") + "\n").unwrap();
        path
    }

    fn read_with(lines: &[String], reading: JournalReading) -> anyhow::Result<Vec<FileRecord>> {
        let path = journal(lines);
        let records = read_records(&[path.display().to_string()], &decoder(), &reading, &[]);
        let _ = std::fs::remove_file(&path);
        records
    }

    fn tag_of(record: &FileRecord) -> String {
        let Value::Union(record) = record.record.value() else {
            panic!("an observation record must be a Record union")
        };
        record.tag().to_string()
    }

    fn field<'a>(value: &'a Value, path: &[&str]) -> &'a Value {
        path.iter().fold(value, |value, name| match value {
            Value::Union(union) if *name == "payload" => union.payload().expect("a payload"),
            Value::Map(fields) => &fields[*name],
            other => panic!("no `{name}` in {other}"),
        })
    }

    fn removing(capabilities: &[JournalCapability]) -> JournalReading {
        JournalReading {
            remove: capabilities.iter().copied().collect(),
            ..JournalReading::default()
        }
    }

    #[test]
    fn a_legacy_journal_is_read_as_schema_4_records_in_source_order() {
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/rpio/nominal.jsonl");
        let records = read_records(
            &[path.to_string_lossy().into_owned()],
            &decoder(),
            &JournalReading::default(),
            &[],
        )
        .unwrap();
        let source_lines = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter(|line| !line.trim().is_empty())
            .count();
        assert_eq!(records.len(), source_lines);
        assert_eq!(
            records
                .iter()
                .map(|r| r.record.position().seq.get())
                .collect::<Vec<_>>(),
            (1..=source_lines as u64).collect::<Vec<_>>(),
            "the reader numbers the records it reads"
        );
        let tags: Vec<_> = records.iter().map(tag_of).collect();
        assert_eq!(&tags[..3], &["Knowledge", "Knowledge", "Phase"]);
        assert!(
            records
                .iter()
                .all(|record| record.record.admitted_at().clock.as_str() == "fixture.journal")
        );
    }

    #[test]
    fn an_exact_reference_is_inlined_with_the_version_it_names() {
        // Two versions of one key: the Read names the first, so it must be
        // completed with that version's value rather than the latest.
        let records = read_with(
            &[
                frame(1, 0.25, 1.0),
                frame(2, 0.75, 2.0),
                start(2.5),
                read_of(1, 3.0),
            ],
            JournalReading::default(),
        )
        .unwrap();
        let tags: Vec<_> = records.iter().map(tag_of).collect();
        assert_eq!(tags, ["Knowledge", "Knowledge", "Phase", "Phase"]);
        let read = records[3].record.value();
        let value = field(
            read,
            &["payload", "step", "payload", "value", "payload", "value"],
        );
        assert!(value.to_string().contains("0.25"), "{value}");
        let activation = field(read, &["payload", "activation"]);
        assert_eq!(field(activation, &["start_seq"]), &Value::Int(3));
        assert_eq!(field(activation, &["epoch"]), &Value::Str("r".into()));
    }

    #[test]
    fn a_version_the_file_never_wrote_is_refused_at_its_line() {
        let message = format!(
            "{:#}",
            read_with(
                &[frame(1, 0.25, 1.0), read_of(2, 2.0)],
                JournalReading::default()
            )
            .err()
            .unwrap()
        );
        assert!(
            message.contains("no record read before it wrote"),
            "{message}"
        );
        assert!(message.contains("line 2"), "{message}");
    }

    #[test]
    fn a_record_without_the_schema_version_is_refused_at_its_line() {
        let unversioned = read_of(1, 2.0).replace(r#""schema_version":2,"#, "");
        let message = format!(
            "{:#}",
            read_with(
                &[frame(1, 0.25, 1.0), unversioned],
                JournalReading::default()
            )
            .err()
            .unwrap()
        );
        assert!(message.contains("schema_version"), "{message}");
        assert!(message.contains("line 2"), "{message}");
    }

    #[test]
    fn without_identity_equal_values_are_one_version_and_different_values_are_not() {
        let lines = [
            frame(1, 0.25, 1.0),
            frame(2, 0.25, 2.0),
            frame(3, 0.75, 3.0),
            start(3.5),
            read_of(1, 4.0),
        ];
        let records = read_with(&lines, removing(&[JournalCapability::Identity])).unwrap();
        let sequence =
            |index: usize, path: &[&str]| field(records[index].record.value(), path).clone();
        let written = ["payload", "version", "ref", "global_write_sequence"];
        let (first, second, third) = (
            sequence(0, &written),
            sequence(1, &written),
            sequence(2, &written),
        );
        assert_eq!(first, second, "equal values share a digest");
        assert_ne!(first, third, "different values do not");
        let read = sequence(
            4,
            &[
                "payload",
                "step",
                "payload",
                "value",
                "payload",
                "ref",
                "global_write_sequence",
            ],
        );
        assert_eq!(read, first, "a read names its version by the digest too");
    }

    #[test]
    fn removing_reads_keeps_writes_and_removing_steps_drops_both() {
        let lines = [
            start(1.0),
            write_of(1, 2.0),
            written(1, 2.5),
            read_of(1, 3.0),
        ];
        let tags = |reading| {
            read_with(&lines, reading)
                .unwrap()
                .iter()
                .map(tag_of)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            tags(JournalReading::default()),
            ["Phase", "Phase", "Knowledge", "Phase"]
        );
        assert_eq!(
            tags(removing(&[JournalCapability::Reads])),
            ["Phase", "Phase", "Knowledge"]
        );
        assert_eq!(
            tags(removing(&[JournalCapability::Steps])),
            ["Phase", "Knowledge"]
        );
    }

    // The same view is taken of a schema-4 journal, whose versions are
    // written inline rather than named.
    #[test]
    fn capabilities_are_removed_from_a_schema_4_journal_alike() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/journal/producer/nominal.jsonl");
        let read = |remove: &[JournalCapability]| {
            read_records(
                &[path.to_string_lossy().into_owned()],
                &JournalDecoder::new(Default::default(), Some("python:time.time_ns".into())),
                &removing(remove),
                &[],
            )
            .unwrap()
        };
        assert_eq!(read(&[]).len(), 8);
        let viewed = read(&[
            JournalCapability::Reads,
            JournalCapability::Causality,
            JournalCapability::Writers,
        ]);
        assert_eq!(viewed.len(), 7, "the one Read is removed");
        let text: String = viewed
            .iter()
            .map(|r| r.record.value().to_string())
            .collect();
        assert!(!text.contains(r#"Union("Read""#), "{text}");
        assert!(!text.contains(r#""caused_by": Union("Some""#), "{text}");
        assert!(!text.contains(r#"Union("Activation""#), "{text}");
        assert!(text.contains(UNATTRIBUTED), "{text}");
    }

    #[test]
    fn an_unrecorded_version_is_refused_or_read_as_incomplete() {
        let lines = [frame(1, 0.25, 1.0), start(1.5), read_of(2, 2.0)];
        let incomplete = JournalReading {
            unrecorded: Unrecorded::Incomplete,
            ..JournalReading::default()
        };
        let records = read_with(&lines, incomplete).unwrap();
        assert_eq!(
            records.iter().map(tag_of).collect::<Vec<_>>(),
            ["Knowledge", "Phase", "Incomplete"]
        );
        let kept = records[2].record.value();
        assert_eq!(
            field(kept, &["payload", "activation", "start_seq"]),
            &Value::Int(2)
        );
        assert_eq!(records[2].record.position().seq.get(), 3);
    }

    fn capture_check(bytes: &str, records: usize) -> crate::io::config::RpioCaptureCheck {
        crate::io::config::RpioCaptureCheck {
            records,
            sha256: format!("{:x}", Sha256::digest(bytes.as_bytes())),
            journal_clock: "fixture.journal".into(),
        }
    }

    fn read_checked(
        path: &std::path::Path,
        reading: &JournalReading,
        checks: &[crate::io::config::RpioCaptureCheck],
    ) -> anyhow::Result<Vec<FileRecord>> {
        read_records(&[path.display().to_string()], &decoder(), reading, checks)
    }

    #[test]
    fn frozen_capture_is_checked_before_ablation_removes_records() {
        let path = journal(&[frame(1, 0.25, 1.0), start(1.5), read_of(1, 2.0)]);
        let bytes = std::fs::read_to_string(&path).unwrap();
        let result = read_checked(
            &path,
            &removing(&[JournalCapability::Reads]),
            &[capture_check(&bytes, 3)],
        );
        std::fs::remove_file(path).unwrap();
        assert_eq!(result.unwrap().len(), 2);
    }

    #[test]
    fn a_complete_json_line_prefix_cannot_pass_as_the_frozen_capture() {
        let lines = [frame(1, 0.25, 1.0), start(1.5), read_of(1, 2.0)];
        let path = journal(&lines);
        let frozen = capture_check(&std::fs::read_to_string(&path).unwrap(), 3);
        std::fs::write(&path, format!("{}\n", lines[0])).unwrap();
        let result = read_checked(&path, &JournalReading::default(), &[frozen]);
        std::fs::remove_file(path).unwrap();
        assert!(result.unwrap_err().to_string().contains("SHA-256"));
    }

    #[test]
    fn extent_and_line_termination_are_checked_even_when_hash_matches() {
        let path = journal(&[frame(1, 0.25, 1.0)]);
        let bytes = std::fs::read_to_string(&path).unwrap();
        let count_error = read_checked(
            &path,
            &JournalReading::default(),
            &[capture_check(&bytes, 2)],
        );
        let unterminated = bytes.trim_end_matches('\n');
        std::fs::write(&path, unterminated).unwrap();
        let terminator_error = read_checked(
            &path,
            &JournalReading::default(),
            &[capture_check(unterminated, 1)],
        );
        std::fs::remove_file(path).unwrap();
        assert!(
            count_error
                .unwrap_err()
                .to_string()
                .contains("extent differs")
        );
        assert!(
            terminator_error
                .unwrap_err()
                .to_string()
                .contains("line terminator")
        );
    }

    #[test]
    fn a_record_clock_must_agree_with_its_frozen_capture() {
        let line = frame(1, 0.25, 1.0).replace(
            "\"journal_time\":1",
            "\"journal_clock\":\"other.clock\",\"journal_time\":1",
        );
        let path = journal(&[line]);
        let bytes = std::fs::read_to_string(&path).unwrap();
        let result = read_checked(
            &path,
            &JournalReading::default(),
            &[capture_check(&bytes, 1)],
        );
        std::fs::remove_file(path).unwrap();
        assert!(result.unwrap_err().to_string().contains("other.clock"));
    }

    // A version is immutable: a second, different definition is refused
    // whatever view is taken, so a view that aliases identities or erases
    // writers cannot repair contradictory history.
    #[test]
    fn contradictory_definitions_of_a_version_are_refused_under_every_view() {
        let lines = [frame(1, 0.25, 1.0), frame(1, 0.75, 2.0)];
        for remove in [
            &[][..],
            &[JournalCapability::Identity, JournalCapability::Writers][..],
        ] {
            let error = format!("{:#}", read_with(&lines, removing(remove)).unwrap_err());
            assert!(error.contains("immutable write"), "{error}");
            assert!(error.contains("line 2"), "{error}");
        }
        // The same definition written again is the same version.
        let repeated = [frame(1, 0.25, 1.0), frame(1, 0.25, 2.0)];
        assert_eq!(
            read_with(&repeated, JournalReading::default())
                .unwrap()
                .len(),
            2
        );
    }

    // The global write sequence is shared by every key of a store epoch:
    // a sequence committed for one key cannot commit another, under any
    // view. The same sequence in another store epoch is another write.
    #[test]
    fn a_write_sequence_committed_for_one_key_cannot_commit_another() {
        let other_key = |line: String| {
            line.replace(r#""key":"FrameRef""#, r#""key":"Other""#)
                .replace(r#""$tag":"FrameRef""#, r#""$tag":"Other""#)
        };
        let lines = [frame(1, 0.25, 1.0), other_key(frame(1, 0.25, 2.0))];
        for remove in [
            &[][..],
            &[JournalCapability::Identity, JournalCapability::Writers][..],
        ] {
            let error = format!("{:#}", read_with(&lines, removing(remove)).unwrap_err());
            assert!(
                error.contains("reuses write sequence 1 of store epoch `E`"),
                "{error}"
            );
            assert!(
                error.contains("already committed for `FrameRef`"),
                "{error}"
            );
            assert!(error.contains("line 2"), "{error}");
        }
        let other_epoch = [
            frame(1, 0.25, 1.0),
            other_key(frame(1, 0.25, 2.0)).replace(r#""store_epoch":"E""#, r#""store_epoch":"F""#),
        ];
        assert_eq!(
            read_with(&other_epoch, JournalReading::default())
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn file_errors_name_path_and_line() {
        let error = read_with(&["".into(), "{}".into()], JournalReading::default()).unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("RPIO observation file `"), "{message}");
        assert!(message.contains("line 2"), "{message}");
    }

    // A schema-2 capture of the ScrewDetection producer, as the paper's
    // evaluation recorded it, is one tick per nonblank line.
    #[test]
    fn real_producer_fixture_projects_one_tick_per_nonblank_line() {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/journal/native-v2/clean-local.jsonl");
        let text = std::fs::read_to_string(&path).unwrap();
        let expected = text.lines().filter(|line| !line.trim().is_empty()).count();
        let batches = read_files(
            &[path.display().to_string()],
            crate::core::VarName::new("observation"),
            &decoder(),
            &JournalReading::default(),
            &[],
        )
        .unwrap();
        assert_eq!(batches.len(), expected);
        assert!(batches.iter().all(|batch| batch.tick_count() == 1));
        assert!(batches.iter().all(|batch| batch.update_count() == 1));
    }

    #[test]
    fn without_writers_every_version_is_unattributed() {
        let records = read_with(
            &[frame(1, 0.25, 1.0), start(1.5), read_of(1, 2.0)],
            removing(&[JournalCapability::Writers]),
        )
        .unwrap();
        for (record, path) in [
            (&records[0], &["payload", "version", "written_by"][..]),
            (
                &records[2],
                &[
                    "payload",
                    "step",
                    "payload",
                    "value",
                    "payload",
                    "written_by",
                ][..],
            ),
        ] {
            let Value::Union(writer) = field(record.record.value(), path) else {
                panic!("a writer is a union")
            };
            assert_eq!(writer.tag(), "Node");
            assert_eq!(
                field(
                    record.record.value(),
                    &[path, &["payload", "name"]].concat()
                ),
                &Value::Str(UNATTRIBUTED.into())
            );
        }
    }
}
