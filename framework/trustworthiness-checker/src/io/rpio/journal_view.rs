//! Reading a journal with observation capabilities removed, and with unrecorded versions.
//!
//! An ablation asks which of a journal's capabilities a property depends on. A
//! view takes capabilities out of each decoded record, so a specification runs
//! unchanged on what remains: a property whose evidence is gone simply cannot
//! be violated in that view. The view reads the `rpio::journal::Record` values
//! the decoder produces, so it removes the same capabilities from a schema-2
//! journal as from a schema-4 one.
//!
//! | Capability  | Removed                                                         |
//! |-------------|-----------------------------------------------------------------|
//! | `writers`   | every version's writer becomes the [`UNATTRIBUTED`] node        |
//! | `identity`  | a version's sequence number becomes a digest of key and value   |
//! | `causality` | an activation no longer names the emission that woke it         |
//! | `reads`     | Read steps                                                      |
//! | `steps`     | Read and Write steps                                            |
//!
//! Without identity two versions holding equal values are the same version, as
//! they are to a monitor that compares values. Write order is still the order
//! of the records.
//!
//! Separately, a journal can name a version it never wrote, as when a Knowledge
//! record is lost. The default is to refuse the journal. [`Unrecorded::Incomplete`]
//! instead reads each phase record that names such a version as an `Incomplete`
//! record of its activation, so the rest of the journal can still be checked.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::core::{UnionValue, Value, ValueMap};

/// One observation capability a view can remove.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JournalCapability {
    Writers,
    Identity,
    Causality,
    Reads,
    Steps,
}

/// What to do with a phase record that names a version the journal never wrote.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Unrecorded {
    /// The journal is malformed and is not read.
    #[default]
    Refuse,
    /// The record is read as an `Incomplete` record of its activation.
    Incomplete,
}

impl Unrecorded {
    pub fn is_default(&self) -> bool {
        *self == Self::Refuse
    }
}

/// How a file source reads its journal: the capabilities removed, and what an
/// unrecorded version does. The default reads the journal as written.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct JournalReading {
    pub remove: BTreeSet<JournalCapability>,
    pub unrecorded: Unrecorded,
}

/// The writer every version has once writers are removed.
pub const UNATTRIBUTED: &str = "projection:unattributed";

impl JournalReading {
    /// A decoded record as the view holds it, or `None` when the view
    /// removes the record altogether.
    pub(crate) fn project(&self, mut record: Value) -> Option<Value> {
        if self.remove.is_empty() {
            return Some(record);
        }
        let removes = |capability| self.remove.contains(&capability);
        if let Some(step) = step_tag(&record) {
            let reads = removes(JournalCapability::Reads) || removes(JournalCapability::Steps);
            if (reads && step == "Read") || (removes(JournalCapability::Steps) && step == "Write") {
                return None;
            }
        }
        if removes(JournalCapability::Causality)
            && let Some(Value::Map(activation)) = record_field(&mut record, "activation")
        {
            activation.insert("caused_by".into(), UnionValue::new("None", None).into());
        }
        let (writers, identity) = (
            removes(JournalCapability::Writers),
            removes(JournalCapability::Identity),
        );
        if writers || identity {
            for_each_resolved(&mut record, &mut |resolved| {
                if identity {
                    forget_identity(resolved);
                }
                if writers {
                    resolved.insert("written_by".into(), unattributed());
                }
            });
        }
        Some(record)
    }
}

/// The tag of a phase record's step.
fn step_tag(record: &Value) -> Option<&str> {
    let Value::Union(record) = record else {
        return None;
    };
    let Some(Value::Map(fields)) = record.payload() else {
        return None;
    };
    match fields.get("step") {
        Some(Value::Union(step)) if record.tag() == "Phase" => Some(step.tag().as_str()),
        _ => None,
    }
}

fn record_field<'a>(record: &'a mut Value, name: &str) -> Option<&'a mut Value> {
    let Value::Union(record) = record else {
        return None;
    };
    match std::rc::Rc::make_mut(record).payload_mut() {
        Some(Value::Map(fields)) => fields.get_mut(name),
        _ => None,
    }
}

/// Apply `f` to every `Resolved` a record carries: a Knowledge record's
/// version, a Read's or Write's value, cited evidence and the versions an
/// End outcome names. Application messages hold no `Resolved`.
fn for_each_resolved(value: &mut Value, f: &mut impl FnMut(&mut ValueMap)) {
    match value {
        Value::Map(fields) if is_resolved(fields) => f(fields),
        Value::Map(fields) => {
            let names: Vec<_> = fields
                .keys()
                .filter(|name| *name != "message")
                .cloned()
                .collect();
            for name in names {
                if let Some(field) = fields.get_mut(&name) {
                    for_each_resolved(field, f);
                }
            }
        }
        Value::List(items) => {
            for item in items.make_mut() {
                for_each_resolved(item, f);
            }
        }
        Value::Union(union) => {
            if let Some(payload) = std::rc::Rc::make_mut(union).payload_mut() {
                for_each_resolved(payload, f);
            }
        }
        _ => {}
    }
}

fn is_resolved(fields: &ValueMap) -> bool {
    matches!(fields.get("ref"), Some(Value::Map(_)))
        && fields.contains_key("value")
        && fields.contains_key("written_by")
}

/// Replace a version's sequence number by a 48-bit digest of its key and the
/// value written under it: equal values of a key share it, and anything else
/// almost surely does not.
fn forget_identity(resolved: &mut ValueMap) {
    let value = resolved
        .get("value")
        .map(Value::to_string)
        .unwrap_or_default();
    let Some(Value::Map(reference)) = resolved.get_mut("ref") else {
        return;
    };
    let key = match reference.get("key") {
        Some(Value::Str(key)) => key.clone(),
        _ => return,
    };
    let hash = Sha256::digest(format!("{key}\u{0}{value}").as_bytes());
    let digest = hash[..6]
        .iter()
        .fold(0_i64, |digest, byte| (digest << 8) | i64::from(*byte));
    reference.insert("global_write_sequence".into(), Value::Int(digest));
}

fn unattributed() -> Value {
    UnionValue::new(
        "Node",
        Some(Value::Map(ValueMap::from([(
            "name".into(),
            Value::Str(UNATTRIBUTED.into()),
        )]))),
    )
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(sequence: i64, value: i64) -> Value {
        Value::Map(ValueMap::from([
            (
                "ref".into(),
                Value::Map(ValueMap::from([
                    ("store_epoch".into(), Value::Str("E".into())),
                    ("global_write_sequence".into(), Value::Int(sequence)),
                    ("key".into(), Value::Str("K".into())),
                ])),
            ),
            (
                "value".into(),
                UnionValue::new("K", Some(Value::Int(value))).into(),
            ),
            (
                "written_by".into(),
                UnionValue::new(
                    "Node",
                    Some(Value::Map(ValueMap::from([(
                        "name".into(),
                        Value::Str("Monitor".into()),
                    )]))),
                )
                .into(),
            ),
        ]))
    }

    fn phase(step: &str, payload: Value, caused_by: Value) -> Value {
        UnionValue::new(
            "Phase",
            Some(Value::Map(ValueMap::from([
                (
                    "activation".into(),
                    Value::Map(ValueMap::from([("caused_by".into(), caused_by)])),
                ),
                ("step".into(), UnionValue::new(step, Some(payload)).into()),
                ("evidence".into(), Value::List(Default::default())),
            ]))),
        )
        .into()
    }

    fn reading(remove: &[JournalCapability]) -> JournalReading {
        JournalReading {
            remove: remove.iter().copied().collect(),
            unrecorded: Unrecorded::Refuse,
        }
    }

    fn sequence_and_writer(record: &Value) -> (Value, Value) {
        let mut found = None;
        for_each_resolved(&mut record.clone(), &mut |resolved| {
            let Some(Value::Map(reference)) = resolved.get("ref") else {
                unreachable!()
            };
            found = Some((
                reference["global_write_sequence"].clone(),
                resolved["written_by"].clone(),
            ));
        });
        found.expect("a resolved version")
    }

    #[test]
    fn without_causality_an_activation_names_no_waker() {
        let woken = UnionValue::new("Some", Some(Value::Int(1))).into();
        let record = phase("Start", Value::Map(ValueMap::new()), woken);
        let projected = reading(&[JournalCapability::Causality])
            .project(record)
            .unwrap();
        assert!(
            projected
                .to_string()
                .contains(r#""caused_by": Union("None")"#),
            "{projected}"
        );
    }

    #[test]
    fn steps_and_reads_are_removed_by_their_tags() {
        let none = || UnionValue::new("None", None).into();
        let read = phase("Read", Value::Map(ValueMap::new()), none());
        let write = phase("Write", Value::Map(ValueMap::new()), none());
        assert!(
            reading(&[JournalCapability::Reads])
                .project(read.clone())
                .is_none()
        );
        assert!(
            reading(&[JournalCapability::Reads])
                .project(write.clone())
                .is_some()
        );
        assert!(reading(&[JournalCapability::Steps]).project(read).is_none());
        assert!(
            reading(&[JournalCapability::Steps])
                .project(write)
                .is_none()
        );
    }

    #[test]
    fn writers_and_identity_are_removed_from_every_cited_version() {
        let write = |sequence, value| {
            phase(
                "Write",
                Value::Map(ValueMap::from([("value".into(), version(sequence, value))])),
                UnionValue::new("None", None).into(),
            )
        };
        let view = reading(&[JournalCapability::Writers, JournalCapability::Identity]);
        let (first, writer) = sequence_and_writer(&view.project(write(1, 7)).unwrap());
        let (same, _) = sequence_and_writer(&view.project(write(2, 7)).unwrap());
        let (other, _) = sequence_and_writer(&view.project(write(3, 8)).unwrap());
        assert_eq!(first, same, "equal values of a key are one version");
        assert_ne!(first, other);
        assert!(writer.to_string().contains(UNATTRIBUTED), "{writer}");
    }

    #[test]
    fn capabilities_and_policies_are_named_in_lower_case() {
        let remove: BTreeSet<JournalCapability> =
            serde_json::from_str(r#"["writers","identity","causality","reads","steps"]"#).unwrap();
        assert_eq!(remove.len(), 5);
        let policy: Unrecorded = serde_json::from_str(r#""incomplete""#).unwrap();
        assert_eq!(policy, Unrecorded::Incomplete);
    }
}
