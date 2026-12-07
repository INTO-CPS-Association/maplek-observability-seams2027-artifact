//! The Knowledge versions a journal has written, for a record that names a
//! version rather than carrying it.
//!
//! A record may write a bare `Version` where `rpio::journal` declares a
//! `Resolved`. The decoder completes it with exactly the version the journal
//! wrote under that name: never another version of the same key, because a
//! record says what the activation read, not what the store holds afterwards.
//! A version is written before it is named, so a name the resolver does not
//! hold is a version the journal never wrote.

use std::collections::BTreeMap;
use std::fmt;

use ecow::EcoString;
use serde_json::Value as Json;

/// A Knowledge version: its store epoch, its global write sequence and its
/// key together. The same key at another sequence, or the same sequence in
/// another store epoch, is another version.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    pub store_epoch: EcoString,
    pub global_write_sequence: i64,
    pub key: EcoString,
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "write {} of `{}` in store epoch `{}`",
            self.global_write_sequence, self.key, self.store_epoch
        )
    }
}

impl Version {
    /// The version a JSON `{store_epoch, global_write_sequence, key}` names,
    /// if it names one.
    pub(crate) fn of_json(json: &Json) -> Option<Self> {
        let store_epoch = json.get("store_epoch")?.as_str()?;
        let key = json.get("key")?.as_str()?;
        Some(Self {
            store_epoch: store_epoch.into(),
            global_write_sequence: json.get("global_write_sequence")?.as_i64()?,
            key: key.into(),
        })
    }
}

/// The versions a schema-4 journal has committed, each as the inline
/// `Resolved` that committed it.
#[derive(Clone, Debug, Default)]
pub struct KnowledgeResolver {
    versions: BTreeMap<Version, Json>,
}

impl KnowledgeResolver {
    pub fn new() -> Self {
        Self::default()
    }

    /// The `Resolved` written under `version`, if the journal wrote it.
    pub fn get(&self, version: &Version) -> Option<&Json> {
        self.versions.get(version)
    }

    /// Remember the version a schema-4 record commits: a Knowledge record's
    /// version, or the value of a Write. A version the journal writes twice
    /// is the producer's concern, and the later write stands.
    pub(crate) fn remember(&mut self, record: &Json) {
        let committed = match record.get("$tag").and_then(Json::as_str) {
            Some("Knowledge") => record.pointer("/payload/version"),
            Some("Phase")
                if record.pointer("/payload/step/$tag").and_then(Json::as_str) == Some("Write") =>
            {
                record.pointer("/payload/step/payload/value")
            }
            _ => None,
        };
        let Some(resolved) = committed else {
            return;
        };
        if let Some(version) = resolved.get("ref").and_then(Version::of_json) {
            self.versions.insert(version, resolved.clone());
        }
    }
}
