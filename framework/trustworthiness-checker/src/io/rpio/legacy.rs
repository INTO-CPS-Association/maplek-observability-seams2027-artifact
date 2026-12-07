//! Reading a schema-2 journal as the schema-4 records `rpio::journal`
//! declares.
//!
//! A schema-2 producer wrote two streams, phase records and Knowledge
//! records, and named the versions a record reads, writes or cites instead of
//! carrying them. It identified an activation by an opaque id within its run,
//! and admission positions did not exist. The upgrade reads each record in
//! the order a reader receives it and writes the schema-4 record it stands
//! for, which the schema-4 decoder then reads like any other:
//!
//! - every record is given the next position, counted from 1 by the reader,
//!   in the run of its activation. A Knowledge record is in its writer's
//!   run; one whose writer names no run (an `External` writer) is in the run
//!   of the record before it, or of the journal a source is bound to;
//! - an activation is identified by the position of its Start. An activation
//!   whose Start was never read is given a distinct negative number, the same
//!   for every record that names it, so the coordinator still sees one
//!   activation and can report that it never started;
//! - a named version is inlined as the `Resolved` its Knowledge record wrote,
//!   with its writer identified the same way; a version no Knowledge record
//!   wrote is an unrecorded error;
//! - a Start's trigger is the message received under the topic its tag
//!   names, and an Event is its message under its event name, numbered by
//!   its emission ordinal; the reason an `AdaptationAborted` detail gives is
//!   copied into a message that does not state one;
//! - the versions an Event names are its evidence, in slots named for what
//!   the ScrewDetection loop cites them as ([`slot_name`]), unless the record
//!   names its slots itself;
//! - a Read is of its first version of the key it reads, and an abort for an
//!   `Application` reason is `Failed("application")`.
//!
//! Upgrading never mutates the reader's state until the record has been
//! read, so a record refused as unrecorded can be read again as
//! [`Incomplete`](Upgrade::incomplete) at the same position.
//!
//! The positions are the reader's count, not the producer's, so a reader of
//! a schema-2 journal cannot tell that a record was lost between two it
//! read: that is a property of the schema, which does not number records.

use std::collections::{BTreeMap, HashMap};

use ecow::EcoString;
use serde_json::{Map, Value as Json, json};

use super::knowledge_resolver::Version;
use super::wire::{Path, RecordError};

/// The schema version this module upgrades.
pub const SCHEMA_VERSION: i64 = 2;

/// An activation, as schema 2 names it: its run and its opaque id.
type ActivationKey = (EcoString, EcoString);

/// What the upgrade remembers from the records read so far.
#[derive(Clone, Debug, Default)]
pub(crate) struct Upgrade {
    /// The last position given.
    seq: i64,
    /// The run of the last record.
    epoch: Option<EcoString>,
    /// Each activation's `start_seq`.
    activations: HashMap<ActivationKey, i64>,
    /// The number of activations named before their Start was read.
    never_started: i64,
    /// The versions written, as their Knowledge records wrote them.
    versions: BTreeMap<Version, Json>,
}

/// What reading one record adds to the upgrade, applied once it is read.
#[derive(Debug, Default)]
pub(crate) struct Pending {
    seq: i64,
    epoch: Option<EcoString>,
    activations: Vec<(ActivationKey, i64)>,
    never_started: i64,
    version: Option<(Version, Json)>,
}

impl Upgrade {
    /// An upgrade of a journal of one run: a Knowledge record whose writer
    /// names no run, read before any record that does, is of `epoch`.
    pub(crate) fn in_run(epoch: EcoString) -> Self {
        Self {
            epoch: Some(epoch),
            ..Self::default()
        }
    }

    /// Remember the version a Knowledge record writes before the record is
    /// read in order, as for a capture of both streams whose phase records
    /// may name a version before its Knowledge record.
    pub(crate) fn index(&mut self, record: &Json) {
        if record.get("$tag").and_then(Json::as_str) == Some("Knowledge")
            && let Some(version) = record.pointer("/payload/version")
            && let Some(reference) = version.get("ref").and_then(Version::of_json)
        {
            self.versions.insert(reference, version.clone());
        }
    }

    /// The schema-4 record a schema-2 record stands for, and what reading
    /// it adds.
    pub(crate) fn upgrade(&self, record: &Json) -> Result<(Json, Pending), RecordError> {
        let mut draft = Draft::new(self);
        let at = Path::root();
        let tag = text(record, "$tag", &at)?;
        let payload = field(record, "payload", &at)?;
        let at = at.join("payload");
        let arrival = field(payload, "arrival", &at)?.clone();
        let (epoch, body) = match tag {
            "Knowledge" => {
                let version = field(payload, "version", &at)?;
                let reference = Version::of_json(field(version, "ref", &at.join("version"))?)
                    .ok_or_else(|| at.join("version").error("ref", "expected a version"))?;
                let writer_run = version
                    .pointer("/written_by/payload/run_id")
                    .and_then(Json::as_str);
                let epoch = writer_run
                    .map(EcoString::from)
                    .or_else(|| self.epoch.clone())
                    .unwrap_or_else(|| reference.store_epoch.clone());
                draft.pending.version = Some((reference, version.clone()));
                let resolved = draft.resolved(version, &at.join("version"))?;
                (epoch, json!({"version": resolved}))
            }
            "Phase" => {
                let activation = field(payload, "activation", &at)?;
                let (run, id) = activation_key(activation, &at.join("activation"))?;
                let step = field(payload, "step", &at)?;
                if step.get("$tag").and_then(Json::as_str) == Some("Start") {
                    draft.started((run.clone(), id), self.seq + 1);
                }
                let activation = draft.activation(activation, &at.join("activation"))?;
                let (step, evidence) = draft.step(payload, step, &at)?;
                (
                    run,
                    json!({"activation": activation, "step": step, "evidence": evidence}),
                )
            }
            "Incomplete" => return self.incomplete(record),
            other => {
                return Err(Path::root().error(
                    "$tag",
                    format!("`{other}`, expected `Phase`, `Knowledge` or `Incomplete`"),
                ));
            }
        };
        Ok(draft.finish(epoch, arrival, tag, body))
    }

    /// The schema-4 `Incomplete` record of the activation a schema-2 phase
    /// record names, at the position the record would have had.
    pub(crate) fn incomplete(&self, record: &Json) -> Result<(Json, Pending), RecordError> {
        let mut draft = Draft::new(self);
        let at = Path::root().join("payload");
        let payload = field(record, "payload", &Path::root())?;
        let arrival = field(payload, "arrival", &at)?.clone();
        let activation = field(payload, "activation", &at)?;
        let (run, _) = activation_key(activation, &at.join("activation"))?;
        let activation = draft.activation(activation, &at.join("activation"))?;
        Ok(draft.finish(
            run,
            arrival,
            "Incomplete",
            json!({"activation": activation}),
        ))
    }

    /// Apply what reading a record added.
    pub(crate) fn commit(&mut self, pending: Pending) {
        self.seq = pending.seq;
        self.epoch = pending.epoch;
        self.never_started = pending.never_started;
        self.activations.extend(pending.activations);
        if let Some((reference, version)) = pending.version {
            self.versions.insert(reference, version);
        }
    }
}

/// One record's upgrade in progress: the upgrade as it was, and what this
/// record adds to it.
struct Draft<'a> {
    upgrade: &'a Upgrade,
    pending: Pending,
}

impl<'a> Draft<'a> {
    fn new(upgrade: &'a Upgrade) -> Self {
        Self {
            upgrade,
            pending: Pending {
                never_started: upgrade.never_started,
                ..Pending::default()
            },
        }
    }

    fn finish(
        mut self,
        epoch: EcoString,
        arrival: Json,
        tag: &str,
        payload: Json,
    ) -> (Json, Pending) {
        let seq = self.upgrade.seq + 1;
        self.pending.seq = seq;
        self.pending.epoch = Some(epoch.clone());
        let record = json!({
            "schema_version": super::wire::SCHEMA_VERSION,
            "position": {"epoch": epoch.as_str(), "seq": seq},
            "arrival": arrival,
            "$tag": tag,
            "payload": payload,
        });
        (record, self.pending)
    }

    fn started(&mut self, key: ActivationKey, seq: i64) {
        self.pending.activations.push((key, seq));
    }

    /// The `start_seq` an activation is identified by.
    fn start_seq(&mut self, key: ActivationKey) -> i64 {
        if let Some((_, seq)) = self
            .pending
            .activations
            .iter()
            .rev()
            .find(|(k, _)| *k == key)
        {
            return *seq;
        }
        if let Some(seq) = self.upgrade.activations.get(&key) {
            return *seq;
        }
        self.pending.never_started += 1;
        let seq = -self.pending.never_started;
        self.pending.activations.push((key, seq));
        seq
    }

    fn activation_id(&mut self, run: &str, id: &str) -> Json {
        let start_seq = self.start_seq((run.into(), id.into()));
        json!({"epoch": run, "start_seq": start_seq})
    }

    /// `{run_id, activation_id, producer?, role, loop, caused_by}` as
    /// `{epoch, start_seq, producer, role, loop, caused_by}`.
    fn activation(&mut self, activation: &Json, at: &Path) -> Result<Json, RecordError> {
        let (run, id) = activation_key(activation, at)?;
        let role = text(activation, "role", at)?;
        let producer = match activation.get("producer") {
            Some(_) => text(activation, "producer", at)?,
            None => role,
        };
        let caused_by = match tagged(field(activation, "caused_by", at)?, &at.join("caused_by"))? {
            ("None", _) => Json::Null,
            ("Some", Some(emission)) => {
                let at = at.join("caused_by.payload");
                let publisher = text(emission, "activation_id", &at)?;
                let ordinal = field(emission, "ordinal", &at)?.clone();
                json!({
                    "activation": self.activation_id(&run, publisher),
                    "sequence_no": ordinal,
                })
            }
            _ => return Err(at.error("caused_by", "expected `Some` emission or `None`")),
        };
        let mut upgraded = Map::new();
        upgraded.insert("epoch".into(), Json::String(run.to_string()));
        upgraded.insert("start_seq".into(), json!(self.start_seq((run.clone(), id))));
        upgraded.insert("producer".into(), Json::String(producer.to_owned()));
        upgraded.insert("role".into(), Json::String(role.to_owned()));
        upgraded.insert("loop".into(), field(activation, "loop", at)?.clone());
        upgraded.insert("caused_by".into(), caused_by);
        Ok(Json::Object(upgraded))
    }

    /// A schema-2 version, `{ref, value: {"$tag": key, payload}, written_by}`,
    /// as a schema-4 `Resolved`.
    fn resolved(&mut self, version: &Json, at: &Path) -> Result<Json, RecordError> {
        let reference = field(version, "ref", at)?;
        let key = text(reference, "key", &at.join("ref"))?;
        let value = field(version, "value", at)?;
        let value = match tagged(value, &at.join("value")) {
            Ok((tag, payload)) if tag == key => payload.cloned().unwrap_or(Json::Null),
            Ok((tag, _)) => {
                return Err(at.error(
                    "value",
                    format!("tagged `{tag}`, but the value is written under key `{key}`"),
                ));
            }
            // A value written without its key's tag is the value itself.
            Err(_) => value.clone(),
        };
        let writer_at = at.join("written_by");
        let writer = field(version, "written_by", at)?;
        let written_by = match tagged(writer, &writer_at)? {
            ("Activation", Some(payload)) => {
                let at = writer_at.join("payload");
                let run = text(payload, "run_id", &at)?;
                let id = text(payload, "activation_id", &at)?;
                json!({"$tag": "Activation", "payload": self.activation_id(run, id)})
            }
            (tag @ ("Node" | "External"), Some(payload)) => {
                let name = text(payload, "name", &writer_at.join("payload"))?;
                json!({"$tag": tag, "payload": {"name": name}})
            }
            _ => {
                return Err(writer_at.here("expected an `Activation`, `Node` or `External` writer"));
            }
        };
        Ok(json!({"ref": reference, "value": value, "written_by": written_by}))
    }

    /// The `Resolved` written under a named version.
    fn inline(&mut self, reference: &Json, at: &Path) -> Result<Json, RecordError> {
        let version = Version::of_json(reference)
            .ok_or_else(|| at.here("expected a version: a store epoch, a sequence and a key"))?;
        let written = match self.upgrade.versions.get(&version) {
            Some(written) => written,
            None => match &self.pending.version {
                Some((own, written)) if *own == version => written,
                _ => {
                    return Err(RecordError::unrecorded(
                        format!("{at}"),
                        &version.to_string(),
                    ));
                }
            },
        };
        let written = written.clone();
        self.resolved(&written, at)
    }

    /// The step a phase record took, and the evidence it cites.
    fn step(
        &mut self,
        payload: &Json,
        step: &Json,
        at: &Path,
    ) -> Result<(Json, Json), RecordError> {
        let refs = references(field(payload, "knowledge", at)?, &at.join("knowledge"))?;
        let step_at = at.join("step");
        let (tag, body) = tagged(step, &step_at)?;
        let empty = Json::Object(Map::new());
        let body = body.unwrap_or(&empty);
        let body_at = step_at.join("payload");
        let mut evidence = Json::Array(Vec::new());
        let upgraded = match tag {
            "Start" => {
                let trigger_at = body_at.join("trigger");
                let (trigger, message) = tagged(field(body, "trigger", &body_at)?, &trigger_at)?;
                let message = match (trigger, message) {
                    ("Unrecognized", _) => empty.clone(),
                    ("SensorDataReceived", message) => message.cloned().unwrap_or(empty.clone()),
                    // A trigger the loop emitted holds the event's detail and
                    // message, as its Event wrote them.
                    (_, Some(event)) if event.get("detail").is_some() => {
                        event.get("message").cloned().unwrap_or(empty.clone())
                    }
                    (_, message) => message.cloned().unwrap_or(empty.clone()),
                };
                json!({"kind": "event", "topic": snake_case(trigger), "message": message})
            }
            "Event" => {
                let name = text(body, "name", &body_at)?;
                let event = field(body, "payload", &body_at)?;
                let event_at = body_at.join("payload");
                let (detail, detail_payload) =
                    tagged(field(event, "detail", &event_at)?, &event_at.join("detail"))?;
                if snake_case(detail) != name {
                    return Err(body_at.error(
                        "name",
                        format!("`{name}`, but the event's detail is tagged `{detail}`"),
                    ));
                }
                let mut message = event.get("message").cloned().unwrap_or(empty.clone());
                if detail == "AdaptationAborted"
                    && let Some(reason) = detail_payload.and_then(|detail| detail.get("reason"))
                    && let Json::Object(fields) = &mut message
                    && !matches!(
                        fields
                            .get("reason")
                            .and_then(|reason| reason.get("$tag"))
                            .and_then(Json::as_str),
                        Some("Some")
                    )
                {
                    fields.insert("reason".into(), json!({"$tag": "Some", "payload": reason}));
                }
                let emission = field(body, "emission", &body_at)?;
                let ordinal = field(emission, "ordinal", &body_at.join("emission"))?.clone();
                evidence = match payload.get("evidence") {
                    Some(named) => self.named_evidence(named, &at.join("evidence"))?,
                    None => Json::Array(
                        refs.iter()
                            .map(|(reference, at)| {
                                let key = text(reference, "key", at)?;
                                Ok(json!({"name": slot_name(key), "value": self.inline(reference, at)?}))
                            })
                            .collect::<Result<_, RecordError>>()?,
                    ),
                };
                json!({"kind": "event", "topic": name, "sequence_no": ordinal, "message": message})
            }
            "Read" | "Write" => {
                let key = body.get("key").and_then(Json::as_str);
                let accessed = refs.iter().find(|(reference, _)| {
                    key.is_none_or(|key| reference.get("key").and_then(Json::as_str) == Some(key))
                });
                let key = match (key, accessed) {
                    (Some(key), _) => key.to_owned(),
                    (None, Some((reference, at))) => text(reference, "key", at)?.to_owned(),
                    (None, None) => {
                        return Err(
                            body_at.error("key", "missing, and the record names no version")
                        );
                    }
                };
                let value = match accessed {
                    Some((reference, at)) => self.inline(reference, at)?,
                    None if tag == "Read" => Json::Null,
                    None => return Err(at.error("knowledge", "a Write names the version it wrote")),
                };
                json!({"key": key, "value": value})
            }
            "ServiceStarted" => json!({
                "service": field(body, "service", &body_at)?,
                "request_id": field(body, "request_id", &body_at)?,
            }),
            "ServiceCompleted" => {
                let (outcome, _) =
                    tagged(field(body, "outcome", &body_at)?, &body_at.join("outcome"))?;
                json!({
                    "service": field(body, "service", &body_at)?,
                    "request_id": field(body, "request_id", &body_at)?,
                    "outcome": outcome,
                })
            }
            "End" => {
                let outcome = field(body, "outcome", &body_at)?;
                json!({"outcome": self.outcome(outcome, &body_at.join("outcome"))?})
            }
            other => {
                return Err(step_at.error(
                    "$tag",
                    format!(
                        "`{other}`, expected one of Start, Read, Write, Event, ServiceStarted, \
                         ServiceCompleted or End"
                    ),
                ));
            }
        };
        Ok((json!({"$tag": tag, "payload": upgraded}), evidence))
    }

    /// Slots a record names itself: `{name: version}` or `[{name, value}]`.
    fn named_evidence(&mut self, named: &Json, at: &Path) -> Result<Json, RecordError> {
        let slots: Vec<(String, &Json, Path)> = match named {
            Json::Object(slots) => slots
                .iter()
                .map(|(name, version)| (name.clone(), version, at.join(name)))
                .collect(),
            Json::Array(slots) => slots
                .iter()
                .enumerate()
                .map(|(index, slot)| {
                    let at = at.join(&index.to_string());
                    Ok((
                        text(slot, "name", &at)?.to_owned(),
                        field(slot, "value", &at)?,
                        at,
                    ))
                })
                .collect::<Result<_, RecordError>>()?,
            _ => return Err(at.here("expected named slots, as an object or a list")),
        };
        slots
            .into_iter()
            .map(|(name, version, at)| {
                Ok(json!({"name": name, "value": self.inline(version, &at)?}))
            })
            .collect::<Result<_, RecordError>>()
            .map(Json::Array)
    }

    /// An End outcome with every version it names inlined, and an
    /// `Application` abort read as `Failed("application")`.
    fn outcome(&mut self, outcome: &Json, at: &Path) -> Result<Json, RecordError> {
        Ok(match outcome {
            Json::Object(fields)
                if fields.get("$tag").and_then(Json::as_str) == Some("Application") =>
            {
                json!({"$tag": "Failed", "payload": "application"})
            }
            Json::Object(fields)
                if Version::of_json(outcome).is_some() && !fields.contains_key("$tag") =>
            {
                self.inline(outcome, at)?
            }
            Json::Object(fields) => Json::Object(
                fields
                    .iter()
                    .map(|(name, value)| Ok((name.clone(), self.outcome(value, &at.join(name))?)))
                    .collect::<Result<_, RecordError>>()?,
            ),
            other => other.clone(),
        })
    }
}

/// The slot an Event cites a version of `key` in, when the record does not
/// name its slots: the name the ScrewDetection loop's specifications read it
/// by, or the key in snake case.
pub fn slot_name(key: &str) -> EcoString {
    match key {
        "FrameRef" => "frame".into(),
        "Detections" | "LegitResult" => "result".into(),
        "ActiveModel" => "active".into(),
        "EntropyHistory" => "history".into(),
        "RunningAvgEntropy" => "average".into(),
        "InPlanning" => "planning".into(),
        "ReplanningCounter" => "counter".into(),
        "CandidateModel" => "plan".into(),
        "ActionCommand" => "command".into(),
        other => snake_case(other),
    }
}

/// `ObservationRecorded` as the name `observation_recorded`.
pub fn snake_case(tag: &str) -> EcoString {
    let mut name = String::with_capacity(tag.len() + 4);
    for (index, character) in tag.chars().enumerate() {
        if character.is_uppercase() {
            if index > 0 {
                name.push('_');
            }
            name.extend(character.to_lowercase());
        } else {
            name.push(character);
        }
    }
    name.into()
}

/// The versions a phase record names: `Nothing`, `One` or `Several`.
fn references<'a>(knowledge: &'a Json, at: &Path) -> Result<Vec<(&'a Json, Path)>, RecordError> {
    Ok(match tagged(knowledge, at)? {
        ("Nothing", _) => Vec::new(),
        ("One", Some(reference)) => vec![(reference, at.join("payload"))],
        ("Several", Some(Json::Array(references))) => references
            .iter()
            .enumerate()
            .map(|(index, reference)| (reference, at.join(&format!("payload.{index}"))))
            .collect(),
        _ => return Err(at.here("expected `Nothing`, `One` or `Several` versions")),
    })
}

fn activation_key(activation: &Json, at: &Path) -> Result<(EcoString, EcoString), RecordError> {
    Ok((
        identity(activation, "run_id", at)?.into(),
        identity(activation, "activation_id", at)?.into(),
    ))
}

/// `{"$tag": T}` or `{"$tag": T, "payload": P}`.
fn tagged<'a>(json: &'a Json, at: &Path) -> Result<(&'a str, Option<&'a Json>), RecordError> {
    match json.get("$tag") {
        Some(Json::String(tag)) => Ok((tag, json.get("payload"))),
        _ => Err(at.here("expected a tagged value")),
    }
}

fn field<'a>(json: &'a Json, name: &str, at: &Path) -> Result<&'a Json, RecordError> {
    json.get(name).ok_or_else(|| at.error(name, "missing"))
}

fn text<'a>(json: &'a Json, name: &str, at: &Path) -> Result<&'a str, RecordError> {
    field(json, name, at)?
        .as_str()
        .ok_or_else(|| at.error(name, "expected a string"))
}

/// A string that names something, which the empty string does not.
fn identity<'a>(json: &'a Json, name: &str, at: &Path) -> Result<&'a str, RecordError> {
    let value = text(json, name, at)?;
    if value.is_empty() {
        return Err(at.error(name, "empty, and an identity names something"));
    }
    Ok(value)
}
