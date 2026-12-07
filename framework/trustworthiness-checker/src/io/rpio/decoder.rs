//! Reading a journal's records in order, whichever schema wrote them.
//!
//! [`JournalDecoder`] is the one way a source reads records. A schema-4
//! record is decoded as it is; a schema-2 record is first
//! [upgraded](super::legacy) to the schema-4 record it stands for. Either way
//! the result is the same `rpio::journal::Record<K, E, M>` value, so a
//! specification reads a legacy capture and a current one alike.
//!
//! The decoder remembers what later records may need: the versions written,
//! for records that name a version rather than carrying it, and for schema 2
//! the positions and activation identities the upgrade assigns.

use std::sync::Arc;

use ecow::EcoString;
use serde_json::{Value as Json, json};

use super::knowledge_resolver::KnowledgeResolver;
use super::legacy::{self, Upgrade};
use super::model::DecodedRecord;
use super::wire::{self, Context, Path, RecordError, RecordTypes};

/// Reads one journal's records, in the order the journal holds them.
#[derive(Clone, Debug, Default)]
pub struct JournalDecoder {
    types: Arc<RecordTypes>,
    /// The clock bound to the journal, which stamped a record whose arrival
    /// does not name one.
    journal_clock: Option<EcoString>,
    versions: KnowledgeResolver,
    legacy: Upgrade,
}

impl JournalDecoder {
    pub fn new(types: Arc<RecordTypes>, journal_clock: Option<EcoString>) -> Self {
        Self {
            types,
            journal_clock,
            ..Self::default()
        }
    }

    /// A decoder for a journal of one run, `epoch`. A schema-2 record
    /// names its run through its activation or writer; a Knowledge record
    /// whose writer names none, read before any record that does, is read
    /// as a record of this run.
    pub fn in_run(mut self, epoch: EcoString) -> Self {
        self.legacy = Upgrade::in_run(epoch);
        self
    }

    /// Remember the version a schema-2 Knowledge record writes before the
    /// record is read in order. A schema-2 capture of the two streams may
    /// hold a phase record before the Knowledge record of a version it
    /// names. A schema-4 journal is one ordered stream, so a version is
    /// written before it is named and nothing is remembered ahead of it.
    pub fn index(&mut self, record: &Json) {
        if schema_version(record) == Some(legacy::SCHEMA_VERSION) {
            self.legacy.index(record);
        }
    }

    /// Decode the next record from its JSON text.
    pub fn decode_bytes(&mut self, bytes: &[u8]) -> Result<DecodedRecord, RecordError> {
        let json: Json = serde_json::from_slice(bytes)
            .map_err(|error| RecordError::new("", format!("malformed JSON: {error}")))?;
        self.decode(&json)
    }

    /// Decode the next record.
    pub fn decode(&mut self, record: &Json) -> Result<DecodedRecord, RecordError> {
        match schema_version(record) {
            Some(legacy::SCHEMA_VERSION) => {
                let (upgraded, pending) = self.legacy.upgrade(record)?;
                let decoded = self.decode_schema_4(&upgraded, true)?;
                self.legacy.commit(pending);
                Ok(decoded)
            }
            _ => {
                let decoded = self.decode_schema_4(record, false)?;
                self.versions.remember(record);
                Ok(decoded)
            }
        }
    }

    /// The `Incomplete` record of the activation a phase record names, kept
    /// in the record's place when the record names a version the journal
    /// never wrote.
    pub fn decode_incomplete(&mut self, record: &Json) -> Result<DecodedRecord, RecordError> {
        match schema_version(record) {
            Some(legacy::SCHEMA_VERSION) => {
                let (upgraded, pending) = self.legacy.incomplete(record)?;
                let decoded = self.decode_schema_4(&upgraded, true)?;
                self.legacy.commit(pending);
                Ok(decoded)
            }
            _ => {
                let at = Path::root();
                let field = |name: &str| {
                    record
                        .get(name)
                        .cloned()
                        .ok_or_else(|| at.error(name, "missing"))
                };
                let activation = record
                    .pointer("/payload/activation")
                    .cloned()
                    .ok_or_else(|| at.error("payload.activation", "missing"))?;
                let incomplete = json!({
                    "schema_version": field("schema_version")?,
                    "position": field("position")?,
                    "arrival": field("arrival")?,
                    "$tag": "Incomplete",
                    "payload": {"activation": activation},
                });
                self.decode_schema_4(&incomplete, false)
            }
        }
    }

    fn decode_schema_4(&self, record: &Json, upgraded: bool) -> Result<DecodedRecord, RecordError> {
        let context = Context {
            types: &self.types,
            versions: &self.versions,
            journal_clock: self.journal_clock.as_deref(),
            upgraded,
        };
        let (position, admitted_at, value) = wire::decode(record, &context)?;
        Ok(DecodedRecord::new(position, admitted_at, value))
    }
}

fn schema_version(record: &Json) -> Option<i64> {
    record.get("schema_version").and_then(Json::as_i64)
}

#[cfg(test)]
mod tests {
    use crate::core::Value;

    use super::*;

    const PRODUCER: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/journal/producer/nominal.jsonl"
    );

    fn producer() -> Vec<Json> {
        std::fs::read_to_string(PRODUCER)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn decoder() -> JournalDecoder {
        JournalDecoder::new(Default::default(), Some("bound.clock".into()))
    }

    fn text(record: &DecodedRecord) -> String {
        record.value().to_string()
    }

    /// The value at a path of field names, reading through union payloads.
    fn at<'a>(value: &'a Value, path: &[&str]) -> &'a Value {
        path.iter().fold(value, |value, name| match value {
            Value::Union(union) => match union.payload() {
                Some(Value::Map(fields)) => &fields[*name],
                other => panic!("no `{name}` in {other:?}"),
            },
            Value::Map(fields) => &fields[*name],
            other => panic!("no `{name}` in {other}"),
        })
    }

    #[test]
    fn a_bare_version_is_the_resolved_the_journal_wrote_under_it() {
        let mut lines = producer();
        let written = lines[2]["payload"]["step"]["payload"]["value"].clone();
        // The Event cites, the Read reads and the End names the write by its
        // version alone; the Event's slots are written as a list.
        lines[3]["payload"]["evidence"] = json!([{"name": "reading", "value": written["ref"]}]);
        lines[5]["payload"]["step"]["payload"]["value"] = written["ref"].clone();
        lines[7]["payload"]["step"]["payload"]["outcome"]["payload"]["observation"] =
            written["ref"].clone();
        let mut bare = decoder();
        let mut inline = decoder();
        for (edited, original) in lines.iter().zip(producer()) {
            assert_eq!(
                bare.decode(edited).unwrap(),
                inline.decode(&original).unwrap(),
                "{edited}"
            );
        }

        // A version the journal never wrote is unrecorded, and the record can
        // be kept as an Incomplete record of its activation.
        let mut unwritten = lines[5].clone();
        unwritten["payload"]["step"]["payload"]["value"]["global_write_sequence"] = 99.into();
        let mut decoder = decoder();
        for line in &lines[..5] {
            decoder.decode(line).unwrap();
        }
        let error = decoder.decode(&unwritten).unwrap_err();
        assert!(error.is_unrecorded(), "{error}");
        let kept = decoder.decode_incomplete(&unwritten).unwrap();
        assert_eq!(kept.position().seq.get(), 6);
        let Value::Union(kept) = kept.value() else {
            panic!("a record is a union")
        };
        assert_eq!(kept.tag(), "Incomplete");
    }

    // A schema-4 journal is one ordered stream: indexing it ahead remembers
    // nothing, so a version named before it is written stays unrecorded.
    #[test]
    fn a_schema_4_version_is_named_only_after_it_is_written() {
        let lines = producer();
        let mut early = lines[1].clone();
        early["$tag"] = "Phase".into();
        early["payload"]["step"] = json!({"$tag": "Read", "payload": {
            "key": "Reading", "value": lines[2]["payload"]["step"]["payload"]["value"]["ref"]}});
        let mut decoder = decoder();
        for line in &lines {
            decoder.index(line);
        }
        decoder.decode(&lines[0]).unwrap();
        decoder.decode(&lines[1]).unwrap();
        early["position"]["seq"] = 3.into();
        let error = decoder.decode(&early).unwrap_err();
        assert!(error.is_unrecorded(), "{error}");
    }

    // A source bound to one run reads a schema-2 startup write whose writer
    // names no run as a record of that run.
    #[test]
    fn a_run_less_schema_2_write_joins_the_bound_run() {
        let external = r#"{"schema_version":2,"$tag":"Knowledge","payload":{"version":{"ref":{"store_epoch":"S","global_write_sequence":1,"key":"FrameRef"},"value":{"$tag":"FrameRef","payload":{"id":7}},"written_by":{"$tag":"External","payload":{"name":"pendant"}}},"arrival":{"journal_time":0.5}}}"#;
        let json: Json = serde_json::from_str(external).unwrap();
        assert_eq!(
            decoder().decode(&json).unwrap().position().to_string(),
            "S:1"
        );
        let bound = decoder().in_run("run-1".into()).decode(&json).unwrap();
        assert_eq!(bound.position().to_string(), "run-1:1");
    }

    #[test]
    fn a_producer_states_an_incomplete_activation_and_an_external_write() {
        let lines = producer();
        let mut incomplete = lines[5].clone();
        incomplete["$tag"] = "Incomplete".into();
        incomplete["payload"] = json!({"activation": lines[5]["payload"]["activation"]});
        let mut decoder = decoder();
        for line in &lines[..5] {
            decoder.decode(line).unwrap();
        }
        let record = decoder.decode(&incomplete).unwrap();
        assert_eq!(
            at(record.value(), &["activation", "start_seq"]),
            &Value::Int(5)
        );

        let mut external = lines[0].clone();
        external["payload"]["version"]["written_by"] =
            json!({"$tag": "External", "payload": {"name": "pendant"}});
        let record = super::super::DecodedRecord::decode(
            external.to_string().as_bytes(),
            &Default::default(),
        )
        .unwrap();
        assert!(
            text(&record).contains(r#"Union("External""#),
            "{}",
            text(&record)
        );
    }

    fn legacy(lines: &[&str]) -> Vec<DecodedRecord> {
        let mut decoder = decoder();
        lines
            .iter()
            .map(|line| {
                decoder
                    .decode(&serde_json::from_str(line).unwrap())
                    .unwrap_or_else(|error| panic!("{line}: {error}"))
            })
            .collect()
    }

    fn activation(id: &str, role: &str, caused_by: &str) -> String {
        format!(
            r#"{{"run_id":"run-1","activation_id":"{id}","loop":["lab"],"role":"{role}","caused_by":{caused_by}}}"#
        )
    }

    fn phase(activation: &str, step: &str, knowledge: &str, time: f64) -> String {
        format!(
            r#"{{"schema_version":2,"$tag":"Phase","payload":{{"activation":{activation},"step":{step},"knowledge":{knowledge},"arrival":{{"journal_time":{time}}}}}}}"#
        )
    }

    const NONE: &str = r#"{"$tag":"None"}"#;
    const NOTHING: &str = r#"{"$tag":"Nothing"}"#;
    const FRAME: &str = r#"{"store_epoch":"S","global_write_sequence":1,"key":"FrameRef"}"#;

    #[test]
    fn a_schema_2_journal_is_read_as_schema_4_records() {
        let monitor = activation("m", "Monitor", NONE);
        let woken = r#"{"$tag":"Some","payload":{"activation_id":"m","ordinal":1}}"#;
        let analysis = activation("a", "Analysis", woken);
        let records = legacy(&[
            r#"{"schema_version":2,"$tag":"Knowledge","payload":{"version":{"ref":{"store_epoch":"S","global_write_sequence":1,"key":"FrameRef"},"value":{"$tag":"FrameRef","payload":{"id":7}},"written_by":{"$tag":"Activation","payload":{"run_id":"run-1","activation_id":"m"}}},"arrival":{"journal_time":0.5}}}"#,
            &phase(
                &monitor,
                r#"{"$tag":"Start","payload":{"trigger":{"$tag":"SensorDataReceived","payload":{"detection_type":{"$tag":"Some","payload":"screen"}}}}}"#,
                NOTHING,
                1.0,
            ),
            &phase(
                &monitor,
                r#"{"$tag":"Event","payload":{"name":"observation_recorded","payload":{"detail":{"$tag":"ObservationRecorded"},"message":{"reason":{"$tag":"None"}}},"emission":{"activation_id":"m","ordinal":1}}}"#,
                &format!(r#"{{"$tag":"One","payload":{FRAME}}}"#),
                1.1,
            ),
            &phase(
                &analysis,
                r#"{"$tag":"Start","payload":{"trigger":{"$tag":"ObservationRecorded","payload":{"detail":{"$tag":"ObservationRecorded"},"message":{"cycle_id":{"$tag":"Some","payload":"c"}}}}}}"#,
                NOTHING,
                1.2,
            ),
            &phase(
                &analysis,
                r#"{"$tag":"Event","payload":{"name":"adaptation_aborted","payload":{"detail":{"$tag":"AdaptationAborted","payload":{"reason":"budget"}},"message":{"reason":{"$tag":"None"}}},"emission":{"activation_id":"a","ordinal":1}}}"#,
                NOTHING,
                1.3,
            ),
            &phase(
                &analysis,
                r#"{"$tag":"End","payload":{"outcome":{"$tag":"Aborted","payload":{"reason":{"$tag":"Application","payload":{"store_epoch":"S","global_write_sequence":1,"key":"FrameRef"}}}}}}"#,
                NOTHING,
                1.4,
            ),
            // An activation whose Start was never read.
            &phase(
                &activation("x", "Plan", NONE),
                r#"{"$tag":"End","payload":{"outcome":{"$tag":"Planned","payload":{"$tag":"NoPlan"}}}}"#,
                NOTHING,
                1.5,
            ),
        ]);
        let positions: Vec<_> = records.iter().map(|r| r.position().to_string()).collect();
        // The Knowledge record's writer names the run, which the record joins.
        assert_eq!(
            positions,
            [
                "run-1:1", "run-1:2", "run-1:3", "run-1:4", "run-1:5", "run-1:6", "run-1:7"
            ]
        );
        assert!(
            records
                .iter()
                .all(|r| r.admitted_at().clock.as_str() == "bound.clock")
        );

        // The writer is identified once the Start has been read, by the
        // Start's position: before it, as an activation never started.
        let writer = at(records[0].value(), &["version", "written_by"]);
        assert!(writer.to_string().contains("-1"), "{writer}");
        let start = records[1].value();
        assert_eq!(at(start, &["activation", "start_seq"]), &Value::Int(2));
        assert_eq!(
            at(start, &["step", "topic"]),
            &Value::Str("sensor_data_received".into())
        );
        // The Event cites its version in the slot the key is read by.
        let event = text(&records[2]);
        assert!(event.contains(r#""name": "frame""#), "{event}");
        assert!(event.contains(r#""sequence_no": 1"#), "{event}");
        // The Analysis is woken by the Monitor's first emission, and the
        // trigger is the message the event carried.
        let woken = records[3].value();
        assert_eq!(
            at(woken, &["activation", "caused_by"]).to_string(),
            r#"Union("Some", Map("activation": Map("epoch": "run-1", "start_seq": 2), "sequence_no": 1))"#
        );
        assert_eq!(
            at(woken, &["step", "topic"]),
            &Value::Str("observation_recorded".into())
        );
        // An abort's detail states the reason its message did not.
        let aborted = text(&records[4]);
        assert!(
            aborted.contains(r#""reason": Union("Some", "budget")"#),
            "{aborted}"
        );
        let ended = text(&records[5]);
        assert!(
            ended.contains(r#"Union("Failed", "application")"#),
            "{ended}"
        );
        // A Start never read gives a distinct negative identity.
        assert_eq!(
            at(records[6].value(), &["activation", "start_seq"]),
            &Value::Int(-2)
        );
    }

    #[test]
    fn a_schema_2_record_naming_an_unwritten_version_is_unrecorded() {
        let monitor = activation("m", "Monitor", NONE);
        let mut decoder = decoder();
        let start = phase(
            &monitor,
            r#"{"$tag":"Start","payload":{"trigger":{"$tag":"Unrecognized"}}}"#,
            NOTHING,
            1.0,
        );
        let read = phase(
            &monitor,
            r#"{"$tag":"Read","payload":{"key":"FrameRef"}}"#,
            &format!(r#"{{"$tag":"One","payload":{FRAME}}}"#),
            1.1,
        );
        decoder
            .decode(&serde_json::from_str(&start).unwrap())
            .unwrap();
        let read: Json = serde_json::from_str(&read).unwrap();
        let error = decoder.decode(&read).unwrap_err();
        assert!(error.is_unrecorded(), "{error}");
        // Refusing the record left the reader where it was.
        let kept = decoder.decode_incomplete(&read).unwrap();
        assert_eq!(kept.position().seq.get(), 2);
        assert_eq!(
            at(kept.value(), &["activation", "start_seq"]),
            &Value::Int(1)
        );
    }
}
