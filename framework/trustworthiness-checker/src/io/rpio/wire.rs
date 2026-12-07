//! Reading one record of an observation journal (schema version 4).
//!
//! The journal's vocabulary is fixed: record kinds, steps, outcomes, abort
//! reasons, activations and writers are decoded here as the values
//! `rpio::journal` declares. Application values — a Knowledge version's
//! `value`, and the `message` of a Start or an Event — are plain JSON, read
//! against the types the specification declares for its input
//! `Observation<K, E, M, D>` ([`RecordTypes`]): JSON `null` is `None` where an
//! `Option` is declared, a present value there is `Some`, objects become
//! structs with undeclared members dropped, a value whose type is not declared
//! is kept as the JSON it is, and
//! the arm of the Knowledge union is the version's own key. A value that does
//! not fit its declared type is a decode error naming the record's position
//! and the field.
//!
//! A `Resolved` is normally written inline. It may instead be written as the
//! bare `Version` it names, which the decoder completes from the versions the
//! journal wrote before it ([`KnowledgeResolver`]); a version the journal
//! has not written by then is an [unrecorded](RecordError::is_unrecorded)
//! error. A union
//! value in an application value may be written as `{"$tag": T, "payload":
//! P}`, which is how a schema-2 producer writes every union, including the
//! arms of an `Option`.
//!
//! The decoder checks only what a record states about itself: its envelope
//! and schema version, that its activation belongs to the epoch it was
//! admitted in, that a Start is its activation's own Start, and that a Write
//! or Knowledge record commits its version at its own position, by its own
//! activation for a Write and by a writer outside any activation for a
//! Knowledge record. A record [upgraded](super::legacy) from schema 2 was
//! given its position by the reader rather than the producer, so its commits
//! are not checked against that position. Whether records agree with each
//! other is the DSRV coordinator's finding (`rpio::journal::state`).

use ecow::{EcoString, EcoVec};
use serde_json::Value as Json;

use crate::core::time::ClockId;
use crate::core::{NewtypeValue, StreamType, UnionPayload, UnionValue, Value, ValueMap};

use super::knowledge_resolver::{KnowledgeResolver, Version};
use super::model::{AdmissionTimestamp, JournalPosition, ObservationSeq};

/// The journal schema this decoder reads; a record of another version is
/// refused rather than read for whatever happens to match.
pub const SCHEMA_VERSION: i64 = 4;

/// The five phases of a MAPLE-K loop, as the journal spells them.
const ROLES: [&str; 5] = ["Monitor", "Analysis", "Plan", "Legitimate", "Execute"];

/// Why a record could not be decoded: where (its position, once read, and the
/// field) and what is wrong there.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{}field `{field}`: {problem}", .position.as_ref().map(|p| format!("record {p}, ")).unwrap_or_default())]
pub struct RecordError {
    pub position: Option<String>,
    pub field: String,
    pub problem: String,
    unrecorded: bool,
}

impl RecordError {
    pub(crate) fn new(field: impl Into<String>, problem: impl Into<String>) -> Self {
        Self {
            position: None,
            field: field.into(),
            problem: problem.into(),
            unrecorded: false,
        }
    }

    /// The record names a Knowledge version no record read before it wrote. The
    /// record is otherwise readable, so a reader may keep it as an
    /// `Incomplete` record of its activation.
    pub fn is_unrecorded(&self) -> bool {
        self.unrecorded
    }

    pub(crate) fn unrecorded(field: impl Into<String>, version: &str) -> Self {
        Self {
            unrecorded: true,
            ..Self::new(
                field,
                format!("names {version}, which no record read before it wrote"),
            )
        }
    }

    pub(crate) fn at(mut self, position: &JournalPosition) -> Self {
        self.position = Some(position.to_string());
        self
    }
}

/// The application types a record's values are read against: the
/// specification's `K` (the Knowledge union), `E` (sent messages) and `M`
/// (received messages). A type the specification does not declare, as
/// before its types are bound, is `None`, and a value there is read as the
/// JSON it is.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecordTypes {
    pub knowledge: Option<StreamType>,
    pub event: Option<StreamType>,
    pub trigger: Option<StreamType>,
}

impl RecordTypes {
    /// The `K`, `E` and `M` of a declared
    /// `Struct<record: Option<TimedValue<Record<K, E, M>, D>>, clock: ...>`.
    /// A part the declaration does not reach is undeclared.
    pub fn of_observation(declared: &StreamType) -> Self {
        Self::of(
            field(declared, "record")
                .and_then(|record| arm(record, "Some"))
                .and_then(|timed| field(timed, "value")),
        )
    }

    /// The `K`, `E` and `M` of a declared `Record<K, E, M>`, as a source
    /// without a clock delivers it. A part the declaration does not reach
    /// is undeclared.
    pub fn of_record(declared: &StreamType) -> Self {
        Self::of(Some(declared))
    }

    fn of(record: Option<&StreamType>) -> Self {
        let step = record
            .and_then(|record| arm(record, "Phase"))
            .and_then(|phase| field(phase, "step"));
        let message = |tag: &str| {
            step.and_then(|step| arm(step, tag))
                .and_then(|step| field(step, "message"))
                .cloned()
        };
        Self {
            knowledge: record
                .and_then(|record| arm(record, "Knowledge"))
                .and_then(|knowledge| field(knowledge, "version"))
                .and_then(|version| field(version, "value"))
                .cloned(),
            event: message("Event"),
            trigger: message("Start"),
        }
    }
}

fn field<'a>(declared: &'a StreamType, name: &str) -> Option<&'a StreamType> {
    match declared {
        StreamType::Struct(fields, _) => fields
            .iter()
            .find(|(field, _)| field == name)
            .map(|(_, ty)| ty),
        _ => None,
    }
}

fn arm<'a>(declared: &'a StreamType, tag: &str) -> Option<&'a StreamType> {
    match declared {
        StreamType::Union(alternatives) => match alternatives.alternative(tag)?.1.payload() {
            UnionPayload::Of(payload) => Some(payload),
            UnionPayload::Nullary => None,
        },
        _ => None,
    }
}

/// What a record is read beside: the application types, the versions the
/// journal wrote before it, and the clock bound to the journal.
pub(crate) struct Context<'a> {
    pub types: &'a RecordTypes,
    pub versions: &'a KnowledgeResolver,
    /// The clock that stamped the journal, for a record whose arrival does
    /// not name one.
    pub journal_clock: Option<&'a str>,
    /// The record was upgraded from schema 2, and its position assigned by
    /// the reader.
    pub upgraded: bool,
}

/// Decode one schema-4 record and its admission metadata.
pub(crate) fn decode(
    json: &Json,
    context: &Context<'_>,
) -> Result<(JournalPosition, AdmissionTimestamp, Value), RecordError> {
    let at = Path::root();
    let schema = member(json, "schema_version", &at)?;
    if schema.as_i64() != Some(SCHEMA_VERSION) {
        return Err(at.error(
            "schema_version",
            format!("{schema}, and only versions 2 and {SCHEMA_VERSION} are read"),
        ));
    }
    let position = position_of(member(json, "position", &at)?, &at.join("position"))?;
    let record = Record {
        position: &position,
        context,
    };
    let decoded = record
        .body(json, &at)
        .map_err(|error| error.at(&position))?;
    Ok((position, decoded.0, decoded.1))
}

/// A field path inside a record, for error messages.
#[derive(Clone)]
pub(crate) struct Path(String);

impl std::fmt::Display for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Path {
    pub(crate) fn root() -> Self {
        Self(String::new())
    }

    pub(crate) fn join(&self, name: &str) -> Self {
        if self.0.is_empty() {
            Self(name.to_owned())
        } else {
            Self(format!("{}.{name}", self.0))
        }
    }

    pub(crate) fn error(&self, name: &str, problem: impl Into<String>) -> RecordError {
        RecordError::new(self.join(name).0, problem)
    }

    pub(crate) fn here(&self, problem: impl Into<String>) -> RecordError {
        RecordError::new(self.0.clone(), problem)
    }
}

/// The decoding of one record, which knows the position it was admitted at
/// and what it is read beside.
struct Record<'a> {
    position: &'a JournalPosition,
    context: &'a Context<'a>,
}

impl Record<'_> {
    fn body(&self, json: &Json, at: &Path) -> Result<(AdmissionTimestamp, Value), RecordError> {
        let (stamp, arrival) = arrival_of(
            member(json, "arrival", at)?,
            self.context.journal_clock,
            &at.join("arrival"),
        )?;
        let tag = string(json, "$tag", at)?;
        let payload = member(json, "payload", at)?;
        let at = at.join("payload");
        let value = match tag {
            "Phase" => {
                let activation = self.activation(member(payload, "activation", &at)?, &at)?;
                let step = self.step(member(payload, "step", &at)?, &activation, &at)?;
                let is_event = matches!(&step, Value::Union(u) if u.tag() == "Event");
                let evidence = self.evidence(member(payload, "evidence", &at)?, is_event, &at)?;
                record_value(
                    "Phase",
                    [
                        ("position", self.position_value()),
                        ("arrival", arrival),
                        ("activation", activation.value),
                        ("step", step),
                        ("evidence", evidence),
                    ],
                )
            }
            "Knowledge" => {
                let at = at.join("version");
                let version = self.resolved(member(payload, "version", &at)?, &at)?;
                self.committed_here(&version, &at)?;
                // A schema-2 journal also records each activation's write as
                // a Knowledge record, beside the Write that commits it.
                if version.writer_activation.is_some() && !self.context.upgraded {
                    return Err(at.error(
                        "written_by",
                        "an activation, but a Knowledge record is a write outside any activation",
                    ));
                }
                record_value(
                    "Knowledge",
                    [
                        ("position", self.position_value()),
                        ("arrival", arrival),
                        ("version", version.value),
                    ],
                )
            }
            // An activation whose records stop short of its End, as the
            // producer or a reader keeping an unreadable record states it.
            "Incomplete" => {
                let activation = self.activation(member(payload, "activation", &at)?, &at)?;
                record_value(
                    "Incomplete",
                    [
                        ("position", self.position_value()),
                        ("arrival", arrival),
                        ("activation", activation.value),
                    ],
                )
            }
            other => {
                return Err(Path::root().error(
                    "$tag",
                    format!("`{other}`, expected `Phase`, `Knowledge` or `Incomplete`"),
                ));
            }
        };
        Ok((stamp, value))
    }

    fn position_value(&self) -> Value {
        Value::Map(ValueMap::from([
            (
                "epoch".into(),
                Value::Str(self.position.epoch.as_str().into()),
            ),
            ("seq".into(), Value::Int(self.position.seq.get() as i64)),
        ]))
    }

    /// An epoch the record states about itself is the epoch it was admitted in.
    fn same_epoch(&self, epoch: &str, at: &Path, name: &str) -> Result<(), RecordError> {
        if epoch != self.position.epoch.as_str() {
            return Err(at.error(
                name,
                format!(
                    "`{epoch}`, but the record was admitted in epoch `{}`",
                    self.position.epoch
                ),
            ));
        }
        Ok(())
    }

    fn activation(&self, json: &Json, at: &Path) -> Result<ActivationOf, RecordError> {
        let at = at.join("activation");
        let epoch = identity(json, "epoch", &at)?;
        self.same_epoch(&epoch, &at, "epoch")?;
        let start_seq = start_seq(json, self.context.upgraded, &at)?;
        let producer = identity(json, "producer", &at)?;
        let role = string(json, "role", &at)?;
        if !ROLES.contains(&role) {
            return Err(at.error(
                "role",
                format!("`{role}`, expected one of {}", ROLES.join(", ")),
            ));
        }
        let Json::Array(segments) = member(json, "loop", &at)? else {
            return Err(at.error("loop", "expected a list of names"));
        };
        let loop_path = segments
            .iter()
            .map(|segment| match segment {
                Json::String(name) => Ok(Value::Str(name.as_str().into())),
                _ => Err(at.error("loop", "expected a list of names")),
            })
            .collect::<Result<EcoVec<_>, _>>()?;
        // The emission that woke an activation is a claim about another
        // record, possibly of another run: the coordinator judges it.
        let caused_by = match member(json, "caused_by", &at)? {
            Json::Null => none(),
            emission => some(emission_of(
                emission,
                self.context.upgraded,
                &at.join("caused_by"),
            )?),
        };
        Ok(ActivationOf {
            value: Value::Map(ValueMap::from([
                ("epoch".into(), Value::Str(epoch.clone())),
                ("start_seq".into(), Value::Int(start_seq)),
                ("producer".into(), Value::Str(producer)),
                ("role".into(), nullary(role)),
                ("loop".into(), Value::List(loop_path)),
                ("caused_by".into(), caused_by),
            ])),
            id: activation_id(epoch, start_seq),
            start_seq,
        })
    }

    /// Named slots, `{name: Resolved}` or `[{name, value: Resolved}]`, as
    /// the list of slots; only an Event cites evidence, so any other step's
    /// is empty.
    fn evidence(&self, json: &Json, is_event: bool, at: &Path) -> Result<Value, RecordError> {
        let at = at.join("evidence");
        let slots: Vec<(&str, &Json, Path)> = match json {
            Json::Object(slots) => slots
                .iter()
                .map(|(name, resolved)| (name.as_str(), resolved, at.join(name)))
                .collect(),
            Json::Array(slots) => slots
                .iter()
                .enumerate()
                .map(|(index, slot)| {
                    let at = at.join(&index.to_string());
                    Ok((string(slot, "name", &at)?, member(slot, "value", &at)?, at))
                })
                .collect::<Result<_, RecordError>>()?,
            _ => return Err(at.here("expected named slots, as an object or a list")),
        };
        if !is_event && !slots.is_empty() {
            return Err(at.here("only an Event cites evidence; this step's is empty"));
        }
        slots
            .into_iter()
            .map(|(name, resolved, at)| {
                if name.is_empty() {
                    return Err(at.here("a slot is named"));
                }
                let value = self.resolved(resolved, &at)?.value;
                Ok(Value::Map(ValueMap::from([
                    ("name".into(), Value::Str(name.into())),
                    ("value".into(), value),
                ])))
            })
            .collect::<Result<EcoVec<_>, _>>()
            .map(Value::List)
    }

    /// `{ref, value, written_by}`: a Knowledge version, its value read as the
    /// arm of `K` its key names, and who wrote it. A bare version is the
    /// `Resolved` the journal wrote under it.
    fn resolved(&self, json: &Json, at: &Path) -> Result<Resolved, RecordError> {
        if is_bare_version(json) {
            let version = version_of(json, at)?;
            let written = self
                .context
                .versions
                .get(&version)
                .ok_or_else(|| RecordError::unrecorded(at.to_string(), &version.to_string()))?;
            return self.resolved(written, at);
        }
        let reference_at = at.join("ref");
        let reference = member(json, "ref", at)?;
        let store_epoch = identity(reference, "store_epoch", &reference_at)?;
        let sequence = sequence(reference, "global_write_sequence", &reference_at)?;
        let key = identity(reference, "key", &reference_at)?;
        let value = knowledge(
            member(json, "value", at)?,
            &key,
            self.context.types.knowledge.as_ref(),
            &at.join("value"),
        )?;
        let (written_by, writer_activation) = writer_of(
            member(json, "written_by", at)?,
            self.context.upgraded,
            &at.join("written_by"),
        )?;
        Ok(Resolved {
            value: Value::Map(ValueMap::from([
                (
                    "ref".into(),
                    Value::Map(ValueMap::from([
                        ("store_epoch".into(), Value::Str(store_epoch.clone())),
                        ("global_write_sequence".into(), Value::Int(sequence)),
                        ("key".into(), Value::Str(key.clone())),
                    ])),
                ),
                ("value".into(), value),
                ("written_by".into(), written_by),
            ])),
            store_epoch,
            sequence,
            key,
            writer_activation,
        })
    }

    /// A commit's version is this record's own position.
    fn committed_here(&self, resolved: &Resolved, at: &Path) -> Result<(), RecordError> {
        if self.context.upgraded {
            return Ok(());
        }
        self.same_epoch(&resolved.store_epoch, &at.join("ref"), "store_epoch")?;
        if resolved.sequence != self.position.seq.get() as i64 {
            return Err(at.join("ref").error(
                "global_write_sequence",
                format!(
                    "{}, but the write was admitted at sequence {}",
                    resolved.sequence, self.position.seq
                ),
            ));
        }
        Ok(())
    }

    fn step(
        &self,
        json: &Json,
        activation: &ActivationOf,
        at: &Path,
    ) -> Result<Value, RecordError> {
        let at = at.join("step");
        let tag = string(json, "$tag", &at)?;
        let payload = member(json, "payload", &at)?;
        let at = at.join("payload");
        let fields: Vec<(&str, Value)> = match tag {
            "Start" => {
                // A Start is the record that gives the activation its identity.
                if activation.start_seq != self.position.seq.get() as i64 {
                    return Err(Path::root().join("payload.activation").error(
                        "start_seq",
                        format!(
                            "{}, but a Start names its own sequence {}",
                            activation.start_seq, self.position.seq
                        ),
                    ));
                }
                vec![
                    ("kind", kind_of(payload, &at)?),
                    ("topic", Value::Str(identity(payload, "topic", &at)?)),
                    (
                        "message",
                        declared(
                            member(payload, "message", &at)?,
                            self.context.types.trigger.as_ref(),
                            &at.join("message"),
                        )?,
                    ),
                ]
            }
            "Read" => {
                let key = identity(payload, "key", &at)?;
                let value = match member(payload, "value", &at)? {
                    Json::Null => none(),
                    resolved => {
                        let resolved = self.resolved(resolved, &at.join("value"))?;
                        same_key(&resolved, &key, &at)?;
                        some(resolved.value)
                    }
                };
                vec![("key", Value::Str(key)), ("value", value)]
            }
            "Write" => {
                let key = identity(payload, "key", &at)?;
                let value_at = at.join("value");
                let resolved = self.resolved(member(payload, "value", &at)?, &value_at)?;
                same_key(&resolved, &key, &at)?;
                // The commit is this record's own, by this activation.
                self.committed_here(&resolved, &value_at)?;
                if resolved.writer_activation.as_ref() != Some(&activation.id) {
                    return Err(value_at.error(
                        "written_by",
                        "another writer, but a Write is committed by its own activation",
                    ));
                }
                vec![("key", Value::Str(key)), ("value", resolved.value)]
            }
            "Event" => vec![
                ("kind", kind_of(payload, &at)?),
                ("topic", Value::Str(identity(payload, "topic", &at)?)),
                (
                    "sequence_no",
                    Value::Int(sequence(payload, "sequence_no", &at)?),
                ),
                (
                    "message",
                    declared(
                        member(payload, "message", &at)?,
                        self.context.types.event.as_ref(),
                        &at.join("message"),
                    )?,
                ),
            ],
            "ServiceStarted" => vec![
                ("service", Value::Str(identity(payload, "service", &at)?)),
                (
                    "request_id",
                    Value::Str(identity(payload, "request_id", &at)?),
                ),
            ],
            "ServiceCompleted" => {
                let outcome = string(payload, "outcome", &at)?;
                if outcome != "Delivered" && outcome != "NotDelivered" {
                    return Err(at.error(
                        "outcome",
                        format!("`{outcome}`, expected `Delivered` or `NotDelivered`"),
                    ));
                }
                vec![
                    ("service", Value::Str(identity(payload, "service", &at)?)),
                    (
                        "request_id",
                        Value::Str(identity(payload, "request_id", &at)?),
                    ),
                    ("outcome", nullary(outcome)),
                ]
            }
            "End" => vec![(
                "outcome",
                self.outcome(member(payload, "outcome", &at)?, &at.join("outcome"))?,
            )],
            other => {
                return Err(at.error(
                    "$tag",
                    format!(
                        "`{other}`, expected one of Start, Read, Write, Event, ServiceStarted, \
                         ServiceCompleted or End"
                    ),
                ));
            }
        };
        Ok(tagged(
            tag,
            Value::Map(
                fields
                    .into_iter()
                    .map(|(name, value)| (EcoString::from(name), value))
                    .collect(),
            ),
        ))
    }

    /// An End's outcome: the journal's fixed vocabulary, with every evidence
    /// field an inline `Resolved`.
    fn outcome(&self, json: &Json, at: &Path) -> Result<Value, RecordError> {
        let (tag, payload) = union_of(json, at)?;
        let fields = |payload: &Json, names: &[&str], at: &Path| -> Result<Value, RecordError> {
            names
                .iter()
                .map(|name| {
                    let value = if *name == "reason" {
                        abort_reason(member(payload, name, at)?, &at.join(name))?
                    } else {
                        self.resolved(member(payload, name, at)?, &at.join(name))?
                            .value
                    };
                    Ok((EcoString::from(*name), value))
                })
                .collect::<Result<ValueMap, _>>()
                .map(Value::Map)
        };
        let inner = |choices: &[(&str, &[&str])]| -> Result<Value, RecordError> {
            let payload = payload.ok_or_else(|| at.error("payload", "missing"))?;
            let at = at.join("payload");
            let (inner, inner_payload) = union_of(payload, &at)?;
            let Some((_, names)) = choices.iter().find(|(name, _)| *name == inner) else {
                let expected: Vec<&str> = choices.iter().map(|(name, _)| *name).collect();
                return Err(at.error(
                    "$tag",
                    format!("`{inner}`, expected one of {}", expected.join(", ")),
                ));
            };
            if names.is_empty() {
                return nullary_only(inner, inner_payload, &at).map(|()| nullary(inner));
            }
            let inner_payload = inner_payload.ok_or_else(|| at.error("payload", "missing"))?;
            Ok(tagged(
                inner,
                fields(inner_payload, names, &at.join("payload"))?,
            ))
        };
        let payload_at = at.join("payload");
        let required = || payload.ok_or_else(|| at.error("payload", "missing"));
        let value = match tag {
            "Monitored" => fields(required()?, &["observation"], &payload_at)?,
            "Aborted" => fields(required()?, &["reason"], &payload_at)?,
            "Analysed" => inner(&[("Nominal", &[]), ("Anomaly", &["evidence"])])?,
            "Planned" => inner(&[("Generated", &["plan"]), ("NoPlan", &[])])?,
            "Legitimised" => inner(&[
                ("Accepted", &["plan", "legitimate_result"]),
                ("Rejected", &["plan", "legitimate_result"]),
            ])?,
            "Executed" => inner(&[
                ("Applied", &["plan", "effect"]),
                ("NotApplied", &["plan", "reason"]),
            ])?,
            other => {
                return Err(at.error(
                    "$tag",
                    format!(
                        "`{other}`, expected one of Monitored, Analysed, Planned, Legitimised, \
                         Executed or Aborted"
                    ),
                ));
            }
        };
        Ok(tagged(tag, value))
    }
}

/// An activation's value and the identity a Write's writer must name.
struct ActivationOf {
    value: Value,
    id: Value,
    start_seq: i64,
}

/// A decoded `Resolved` and the parts of it record-local checks compare.
struct Resolved {
    value: Value,
    store_epoch: EcoString,
    sequence: i64,
    key: EcoString,
    /// The `ActivationId` value of an activation writer.
    writer_activation: Option<Value>,
}

fn same_key(resolved: &Resolved, key: &str, at: &Path) -> Result<(), RecordError> {
    if resolved.key != key {
        return Err(at.join("value.ref").error(
            "key",
            format!("`{}`, but the step accesses key `{key}`", resolved.key),
        ));
    }
    Ok(())
}

/// `BudgetExhausted`, `Timeout` or `Failed: Str`.
fn abort_reason(json: &Json, at: &Path) -> Result<Value, RecordError> {
    let (tag, payload) = union_of(json, at)?;
    match (tag, payload) {
        ("BudgetExhausted" | "Timeout", payload) => {
            nullary_only(tag, payload, at).map(|()| nullary(tag))
        }
        ("Failed", Some(Json::String(text))) => Ok(tagged(tag, Value::Str(text.as_str().into()))),
        ("Failed", _) => Err(at.error("payload", "expected the text of the failure")),
        (other, _) => Err(at.error(
            "$tag",
            format!("`{other}`, expected `BudgetExhausted`, `Timeout` or `Failed`"),
        )),
    }
}

/// A bare `Version`, written where a `Resolved` is declared.
fn is_bare_version(json: &Json) -> bool {
    matches!(json, Json::Object(members)
        if !members.contains_key("ref") && members.contains_key("global_write_sequence"))
}

/// `{store_epoch, global_write_sequence, key}`.
fn version_of(json: &Json, at: &Path) -> Result<Version, RecordError> {
    Ok(Version {
        store_epoch: identity(json, "store_epoch", at)?,
        global_write_sequence: sequence(json, "global_write_sequence", at)?,
        key: identity(json, "key", at)?,
    })
}

/// A Knowledge value: the arm of `K` named by its key.
fn knowledge(
    json: &Json,
    key: &EcoString,
    ty: Option<&StreamType>,
    at: &Path,
) -> Result<Value, RecordError> {
    let Some(ty) = ty else {
        return Ok(tagged(key, plain(json)));
    };
    let payload = match ty {
        StreamType::Union(alternatives) => match alternatives.alternative(key) {
            Some((_, alternative)) => match alternative.payload() {
                UnionPayload::Of(payload) => typed(json, payload, at)?,
                UnionPayload::Nullary => {
                    return Err(
                        at.here(format!("Knowledge key `{key}` is declared without a value"))
                    );
                }
            },
            None => {
                return Err(at.here(format!(
                    "Knowledge key `{key}` is not declared in the specification's Knowledge type"
                )));
            }
        },
        other => {
            return Err(at.here(format!(
                "the specification declares Knowledge as {other}, which is not a union of keys"
            )));
        }
    };
    Ok(tagged(key, payload))
}

/// An application value read against its declared type, or as the JSON it
/// is where the specification declares none.
fn declared(json: &Json, ty: Option<&StreamType>, at: &Path) -> Result<Value, RecordError> {
    match ty {
        Some(ty) => typed(json, ty, at),
        None => Ok(plain(json)),
    }
}

/// An application value read against its declared type.
fn typed(json: &Json, ty: &StreamType, at: &Path) -> Result<Value, RecordError> {
    let mismatch = || {
        let found = match json {
            Json::Null => "null".to_owned(),
            Json::Object(_) => "an object".to_owned(),
            Json::Array(_) => "a list".to_owned(),
            other => other.to_string(),
        };
        Err(at.here(format!("{found} does not have the declared type {ty}")))
    };
    Ok(match (ty, json) {
        (StreamType::Union(alternatives), _) if is_option(alternatives) => match json {
            Json::Null => none(),
            // The Option's own arms written as tagged values, as schema 2
            // writes every Option; any other tag is the inner value's.
            _ if matches!(tagged_json(json), Some(("None" | "Some", _))) => {
                return union_typed(json, alternatives, at);
            }
            _ => {
                let UnionPayload::Of(inner) = alternatives
                    .alternative("Some")
                    .expect("checked by is_option")
                    .1
                    .payload()
                else {
                    unreachable!("checked by is_option")
                };
                some(typed(json, inner, at)?)
            }
        },
        (StreamType::Struct(fields, _), Json::Object(members)) => fields
            .iter()
            .map(|(name, ty)| {
                let at = at.join(name);
                let value = match members.get(name.as_str()) {
                    Some(value) => typed(value, ty, &at)?,
                    None => match ty {
                        StreamType::Union(alternatives) if is_option(alternatives) => none(),
                        _ => return Err(at.here("missing")),
                    },
                };
                Ok((name.clone(), value))
            })
            .collect::<Result<ValueMap, _>>()
            .map(Value::Map)?,
        (StreamType::List(inner), Json::Array(items)) => Value::List(
            items
                .iter()
                .enumerate()
                .map(|(index, item)| typed(item, inner, &at.join(&index.to_string())))
                .collect::<Result<_, _>>()?,
        ),
        (StreamType::Union(alternatives), _) if tagged_json(json).is_some() => {
            return union_typed(json, alternatives, at);
        }
        (StreamType::Newtype(schema), _) => {
            NewtypeValue::new(schema.brand().clone(), typed(json, schema.repr(), at)?).into()
        }
        (StreamType::Int, Json::Number(number)) => match number.as_i64() {
            Some(value) => Value::Int(value),
            None => return mismatch(),
        },
        // A float field may be written without a fraction.
        (StreamType::Float, Json::Number(number)) => match number.as_f64() {
            Some(value) => Value::Float(value),
            None => return mismatch(),
        },
        (StreamType::Str, Json::String(text)) => Value::Str(text.as_str().into()),
        (StreamType::Bool, Json::Bool(value)) => Value::Bool(*value),
        (StreamType::Unit, Json::Null) => Value::Unit,
        _ => return mismatch(),
    })
}

/// `{"$tag": T}` or `{"$tag": T, "payload": P}`: a union value as the wire
/// writes one.
fn tagged_json(json: &Json) -> Option<(&str, Option<&Json>)> {
    let Json::Object(members) = json else {
        return None;
    };
    let Some(Json::String(tag)) = members.get("$tag") else {
        return None;
    };
    members
        .keys()
        .all(|key| key == "$tag" || key == "payload")
        .then(|| (tag.as_str(), members.get("payload")))
}

/// A tagged union value read against its declared arms.
fn union_typed(
    json: &Json,
    alternatives: &crate::core::ClosedUnion<StreamType>,
    at: &Path,
) -> Result<Value, RecordError> {
    let (tag, payload) = tagged_json(json).expect("the caller checked the union is tagged");
    let Some((_, alternative)) = alternatives.alternative(tag) else {
        let declared: Vec<&str> = alternatives
            .alternatives()
            .iter()
            .map(|alternative| alternative.tag().as_str())
            .collect();
        return Err(at.here(format!(
            "`{tag}` is not an arm of the declared union; its arms are {}",
            declared.join(", ")
        )));
    };
    match (alternative.payload(), payload) {
        (UnionPayload::Nullary, None) => Ok(nullary(tag)),
        (UnionPayload::Nullary, Some(_)) => {
            Err(at.error("payload", format!("`{tag}` carries no payload")))
        }
        (UnionPayload::Of(ty), Some(payload)) => {
            Ok(tagged(tag, typed(payload, ty, &at.join(tag))?))
        }
        (UnionPayload::Of(ty), None) => Ok(tagged(tag, typed(&Json::Null, ty, &at.join(tag))?)),
    }
}

fn is_option(alternatives: &crate::core::ClosedUnion<StreamType>) -> bool {
    matches!(
        (alternatives.alternatives(), alternatives.alternative("None"), alternatives.alternative("Some")),
        ([_, _], Some((_, none)), Some((_, some)))
            if matches!(none.payload(), UnionPayload::Nullary)
                && matches!(some.payload(), UnionPayload::Of(_))
    )
}

/// A JSON value as it is: `null` is `Unit`, a tagged object is a union and
/// any other object is a map.
fn plain(json: &Json) -> Value {
    if let Some((tag, payload)) = tagged_json(json) {
        return UnionValue::new(tag, payload.map(plain)).into();
    }
    match json {
        Json::Null => Value::Unit,
        Json::Bool(value) => Value::Bool(*value),
        Json::Number(number) => match number.as_i64() {
            Some(value) => Value::Int(value),
            None => Value::Float(number.as_f64().unwrap_or(f64::NAN)),
        },
        Json::String(text) => Value::Str(text.as_str().into()),
        Json::Array(items) => Value::List(items.iter().map(plain).collect()),
        Json::Object(members) => Value::Map(
            members
                .iter()
                .map(|(name, value)| (name.as_str().into(), plain(value)))
                .collect(),
        ),
    }
}

/// `"event"` or `"message"`, as the `CommunicationKind` union.
fn kind_of(json: &Json, at: &Path) -> Result<Value, RecordError> {
    match string(json, "kind", at)? {
        "event" => Ok(nullary("Event")),
        "message" => Ok(nullary("Message")),
        other => Err(at.error("kind", format!("`{other}`, expected `event` or `message`"))),
    }
}

fn activation_id(epoch: EcoString, start_seq: i64) -> Value {
    Value::Map(ValueMap::from([
        ("epoch".into(), Value::Str(epoch)),
        ("start_seq".into(), Value::Int(start_seq)),
    ]))
}

/// `{activation: {epoch, start_seq}, sequence_no}`.
fn emission_of(json: &Json, upgraded: bool, at: &Path) -> Result<Value, RecordError> {
    let id_at = at.join("activation");
    let id = member(json, "activation", at)?;
    Ok(Value::Map(ValueMap::from([
        (
            "activation".into(),
            activation_id(
                identity(id, "epoch", &id_at)?,
                start_seq(id, upgraded, &id_at)?,
            ),
        ),
        (
            "sequence_no".into(),
            Value::Int(sequence(json, "sequence_no", at)?),
        ),
    ])))
}

/// Who performed a write: an activation, a node outside any activation, or
/// a writer outside the loop. The activation's identity is returned beside
/// the value.
fn writer_of(
    json: &Json,
    upgraded: bool,
    at: &Path,
) -> Result<(Value, Option<Value>), RecordError> {
    let (tag, payload) = union_of(json, at)?;
    let payload = payload.ok_or_else(|| at.error("payload", "missing"))?;
    let at = at.join("payload");
    match tag {
        "Activation" => {
            let id = activation_id(
                identity(payload, "epoch", &at)?,
                start_seq(payload, upgraded, &at)?,
            );
            Ok((tagged(tag, id.clone()), Some(id)))
        }
        "Node" | "External" => Ok((
            tagged(
                tag,
                Value::Map(ValueMap::from([(
                    "name".into(),
                    Value::Str(identity(payload, "name", &at)?),
                )])),
            ),
            None,
        )),
        other => Err(at.here(format!(
            "`{other}`, expected `Activation`, `Node` or `External`"
        ))),
    }
}

fn position_of(json: &Json, at: &Path) -> Result<JournalPosition, RecordError> {
    let epoch = identity(json, "epoch", at)?;
    let seq = sequence(json, "seq", at)?;
    Ok(JournalPosition {
        epoch,
        seq: ObservationSeq::new(seq as u64).expect("a positive i64 is a sequence"),
    })
}

/// The admission time and clock, natively and as the `Arrival` value. A
/// record that does not name its clock was stamped by the journal's.
fn arrival_of(
    json: &Json,
    journal_clock: Option<&str>,
    at: &Path,
) -> Result<(AdmissionTimestamp, Value), RecordError> {
    let time = member(json, "journal_time", at)?
        .as_f64()
        .ok_or_else(|| at.error("journal_time", "expected a number of seconds"))?;
    let clock = match (json.get("journal_clock"), journal_clock) {
        (None, Some(clock)) if !clock.is_empty() => EcoString::from(clock),
        _ => identity(json, "journal_clock", at)?,
    };
    let stamp = AdmissionTimestamp {
        time,
        clock: ClockId::new(clock.clone()),
    };
    let value = Value::Map(ValueMap::from([
        ("journal_time".into(), Value::Float(stamp.time)),
        ("journal_clock".into(), Value::Str(clock)),
    ]));
    Ok((stamp, value))
}

fn record_value<const N: usize>(tag: &str, fields: [(&str, Value); N]) -> Value {
    tagged(
        tag,
        Value::Map(
            fields
                .into_iter()
                .map(|(name, value)| (EcoString::from(name), value))
                .collect(),
        ),
    )
}

/// A tag that carries nothing, which is a value in its own right.
fn nullary(tag: &str) -> Value {
    UnionValue::new(tag, None).into()
}

fn tagged(tag: &str, payload: Value) -> Value {
    UnionValue::new(tag, Some(payload)).into()
}

fn some(value: Value) -> Value {
    tagged("Some", value)
}

fn none() -> Value {
    nullary("None")
}

/// `{"$tag": T}` or `{"$tag": T, "payload": P}`.
fn union_of<'a>(json: &'a Json, at: &Path) -> Result<(&'a str, Option<&'a Json>), RecordError> {
    let Json::Object(members) = json else {
        return Err(at.here("expected a tagged value"));
    };
    let Some(Json::String(tag)) = members.get("$tag") else {
        return Err(at.here("expected a tagged value"));
    };
    if members.keys().any(|key| key != "$tag" && key != "payload") {
        return Err(at.here("a tagged value has only `$tag` and `payload`"));
    }
    Ok((tag, members.get("payload")))
}

fn nullary_only(tag: &str, payload: Option<&Json>, at: &Path) -> Result<(), RecordError> {
    match payload {
        None => Ok(()),
        Some(_) => Err(at.error("payload", format!("`{tag}` carries no payload"))),
    }
}

fn member<'a>(json: &'a Json, name: &str, at: &Path) -> Result<&'a Json, RecordError> {
    match json {
        Json::Object(members) => members.get(name).ok_or_else(|| at.error(name, "missing")),
        _ => Err(at.here("expected an object")),
    }
}

fn string<'a>(json: &'a Json, name: &str, at: &Path) -> Result<&'a str, RecordError> {
    match member(json, name, at)? {
        Json::String(text) => Ok(text),
        other => Err(at.error(name, format!("{other}, expected a string"))),
    }
}

/// A string that names something, which the empty string does not.
fn identity(json: &Json, name: &str, at: &Path) -> Result<EcoString, RecordError> {
    let text = string(json, name, at)?;
    if text.is_empty() {
        return Err(at.error(name, "empty, and an identity names something"));
    }
    Ok(text.into())
}

/// An activation's `start_seq`: the position of its Start. An upgraded
/// schema-2 activation whose Start was never read is identified by a
/// negative number instead.
fn start_seq(json: &Json, upgraded: bool, at: &Path) -> Result<i64, RecordError> {
    match member(json, "start_seq", at)?.as_i64() {
        Some(value) if value >= 1 || (upgraded && value < 0) => Ok(value),
        _ => Err(at.error("start_seq", "expected a whole number from 1")),
    }
}

/// A sequence: a whole number from one that fits a positive `i64`.
fn sequence(json: &Json, name: &str, at: &Path) -> Result<i64, RecordError> {
    match member(json, name, at)?.as_i64() {
        Some(value) if value >= 1 => Ok(value),
        _ => Err(at.error(name, "expected a whole number from 1")),
    }
}

#[cfg(test)]
mod tests {
    use crate::core::{ClosedUnion, UnionAlternative};

    use super::*;

    const PRODUCER: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/journal/producer/nominal.jsonl"
    );

    fn union(arms: Vec<(&str, Option<StreamType>)>) -> StreamType {
        StreamType::Union(
            ClosedUnion::new(arms.into_iter().map(|(tag, payload)| {
                UnionAlternative::new(tag, payload.map_or(UnionPayload::Nullary, UnionPayload::Of))
            }))
            .unwrap(),
        )
    }

    fn option(inner: StreamType) -> StreamType {
        union(vec![("None", None), ("Some", Some(inner))])
    }

    fn open(fields: Vec<(&str, StreamType)>) -> StreamType {
        StreamType::Struct(
            fields
                .into_iter()
                .map(|(name, ty)| (EcoString::from(name), ty))
                .collect(),
            true,
        )
    }

    /// The producer fixture's application types, as a specification would
    /// declare them.
    fn types() -> RecordTypes {
        RecordTypes {
            knowledge: Some(union(vec![
                (
                    "Settings",
                    Some(open(vec![("threshold", StreamType::Float)])),
                ),
                (
                    "Reading",
                    Some(open(vec![
                        ("value", option(StreamType::Float)),
                        (
                            "tcp_pose",
                            option(StreamType::List(Box::new(StreamType::Float))),
                        ),
                    ])),
                ),
            ])),
            event: Some(open(vec![("value", StreamType::Float)])),
            trigger: Some(open(vec![("value", option(StreamType::Float))])),
        }
    }

    fn lines() -> Vec<String> {
        std::fs::read_to_string(PRODUCER)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn decode_with(
        line: &str,
        types: &RecordTypes,
    ) -> Result<(JournalPosition, AdmissionTimestamp, Value), RecordError> {
        let json: Json = serde_json::from_str(line).unwrap();
        let versions = KnowledgeResolver::new();
        decode(
            &json,
            &Context {
                types,
                versions: &versions,
                journal_clock: None,
                upgraded: false,
            },
        )
    }

    fn decode_text(line: &str) -> Result<Value, RecordError> {
        decode_with(line, &types()).map(|(_, _, value)| value)
    }

    fn edited(line: &str, edit: impl FnOnce(&mut Json)) -> String {
        let mut json: Json = serde_json::from_str(line).unwrap();
        edit(&mut json);
        json.to_string()
    }

    // The RPIO producer's reference journal decodes record by record, typed
    // and untyped, at contiguous positions.
    #[test]
    fn the_producers_reference_journal_decodes() {
        for types in [types(), RecordTypes::default()] {
            for (index, line) in lines().iter().enumerate() {
                let (position, stamp, _) = decode_with(line, &types)
                    .unwrap_or_else(|error| panic!("line {}: {error}", index + 1));
                assert_eq!(position.seq.get(), index as u64 + 1);
                assert_eq!(stamp.clock.as_str(), "python:time.time_ns");
            }
        }
    }

    // Application values are read against the declared types: null is
    // None, a present value is Some, undeclared members are dropped and the
    // Knowledge arm is the version's key.
    #[test]
    fn application_values_are_type_directed() {
        let write = decode_text(&lines()[2]).unwrap().to_string();
        assert!(
            write.contains(
                r#"Union("Reading", Map("tcp_pose": Union("None"), "value": Union("Some", 3.0)))"#
            ),
            "{write}"
        );
        let extra = edited(&lines()[0], |json| {
            json["payload"]["version"]["value"]["undeclared"] = 1.into();
            json["payload"]["version"]["value"]["threshold"] = 5.into();
        });
        let text = decode_text(&extra).unwrap().to_string();
        assert!(!text.contains("undeclared"), "{text}");
        let untyped = decode_with(&extra, &RecordTypes::default())
            .unwrap()
            .2
            .to_string();
        assert!(untyped.contains("undeclared"), "{untyped}");

        let wrong = edited(&lines()[2], |json| {
            json["payload"]["step"]["payload"]["value"]["value"]["value"] = "high".into();
        });
        let error = decode_text(&wrong).unwrap_err();
        assert_eq!(error.position.as_deref(), Some("nominal-epoch:3"));
        assert!(error.field.ends_with("value.value.value"), "{error}");
        let unknown = edited(&lines()[0], |json| {
            json["payload"]["version"]["ref"]["key"] = "Unknown".into();
        });
        assert!(
            decode_text(&unknown)
                .unwrap_err()
                .problem
                .contains("Unknown")
        );
    }

    // A union in an application value is written `{"$tag": T, "payload": P}`;
    // an Option of one may be written with or without its own Some.
    #[test]
    fn tagged_unions_are_read_against_their_declared_arms() {
        let mode = union(vec![("Auto", None), ("Manual", Some(StreamType::Int))]);
        let ty = open(vec![("mode", option(mode.clone())), ("set", mode)]);
        let read = |json: Json| typed(&json, &ty, &Path::root()).map(|value| value.to_string());
        let auto = r#"Union("Some", Union("Auto"))"#;
        for written in [
            serde_json::json!({"mode": {"$tag": "Auto"}, "set": {"$tag": "Manual", "payload": 2}}),
            serde_json::json!({"mode": {"$tag": "Some", "payload": {"$tag": "Auto"}}, "set": {"$tag": "Manual", "payload": 2}}),
        ] {
            let text = read(written).unwrap();
            assert!(
                text.contains(auto) && text.contains(r#"Union("Manual", 2)"#),
                "{text}"
            );
        }
        let none =
            read(serde_json::json!({"mode": {"$tag": "None"}, "set": {"$tag": "Auto"}})).unwrap();
        assert!(none.contains(r#""mode": Union("None")"#), "{none}");
        assert!(read(serde_json::json!({"set": {"$tag": "Other"}})).is_err());
        assert!(read(serde_json::json!({"set": {"$tag": "Auto", "payload": 1}})).is_err());
    }

    #[test]
    fn a_commit_names_its_own_position_and_writer() {
        let write = &lines()[2];
        let edits: [fn(&mut Json); 4] = [
            |json| {
                json["payload"]["step"]["payload"]["value"]["ref"]["global_write_sequence"] =
                    2.into()
            },
            |json| {
                json["payload"]["step"]["payload"]["value"]["ref"]["store_epoch"] = "other".into()
            },
            |json| {
                json["payload"]["step"]["payload"]["value"]["written_by"]["payload"]["start_seq"] =
                    5.into()
            },
            |json| {
                json["payload"]["step"]["payload"]["value"]["written_by"] =
                    serde_json::json!({"$tag": "Node", "payload": {"name": "Monitor"}})
            },
        ];
        for edit in edits {
            let line = edited(write, edit);
            assert!(decode_text(&line).is_err(), "{line}");
        }
        let knowledge = &lines()[0];
        let by_activation = edited(knowledge, |json| {
            json["payload"]["version"]["written_by"] = serde_json::json!(
                {"$tag": "Activation", "payload": {"epoch": "nominal-epoch", "start_seq": 1}})
        });
        assert!(decode_text(&by_activation).is_err());
        let elsewhere = edited(knowledge, |json| {
            json["payload"]["version"]["ref"]["global_write_sequence"] = 7.into()
        });
        assert!(decode_text(&elsewhere).is_err());
        // A Read may cite an old version of another run.
        let old = edited(&lines()[5], |json| {
            json["payload"]["step"]["payload"]["value"]["ref"]["store_epoch"] = "earlier".into()
        });
        assert!(decode_text(&old).is_ok());
    }

    #[test]
    fn the_envelope_and_vocabulary_are_checked() {
        let start = &lines()[1];
        let cases: [fn(&mut Json); 7] = [
            |json| json["schema_version"] = 3.into(),
            |json| json["payload"]["activation"]["epoch"] = "other".into(),
            |json| json["payload"]["activation"]["start_seq"] = 1.into(),
            |json| json["payload"]["activation"]["role"] = "Observer".into(),
            |json| json["payload"]["step"]["payload"]["kind"] = "signal".into(),
            |json| json["$tag"] = "Unknown".into(),
            |json| {
                json["payload"]["evidence"] =
                    serde_json::json!({"x": json["payload"]["step"]["payload"]["message"]})
            },
        ];
        for edit in cases {
            let line = edited(start, edit);
            assert!(decode_text(&line).is_err(), "{line}");
        }
        let end = &lines()[6];
        let failed = edited(end, |json| {
            json["payload"]["step"]["payload"]["outcome"] = serde_json::json!(
                {"$tag": "Aborted", "payload": {"reason": {"$tag": "Failed", "payload": "callback_exception"}}})
        });
        let text = decode_text(&failed).unwrap().to_string();
        assert!(
            text.contains(r#"Union("Failed", "callback_exception")"#),
            "{text}"
        );
        let budget = edited(end, |json| {
            json["payload"]["step"]["payload"]["outcome"] = serde_json::json!(
                {"$tag": "Aborted", "payload": {"reason": {"$tag": "BudgetExhausted"}}})
        });
        assert!(decode_text(&budget).is_ok());
        let unknown =
            edited(
                end,
                |json| {
                    json["payload"]["step"]["payload"]["outcome"] =
                        serde_json::json!({"$tag": "Analysed", "payload": {"$tag": "Maybe"}})
                },
            );
        assert!(decode_text(&unknown).is_err());
    }
}
