//! Reading an RPIO observation journal.
//!
//! A producer admits every observation to a journal: the records of each
//! callback activation and the writes to Knowledge made outside one. Each
//! record becomes the value `rpio::journal::Record<K, E, M>` declares,
//! whichever schema wrote it.
//!
//! - [`wire`] decodes one schema-4 record, reading its application values
//!   against the specification's declared types; [`legacy`] upgrades a
//!   schema-2 record to the schema-4 record it stands for; and
//!   [`JournalDecoder`] reads a journal's records in order with both,
//!   completing named versions from the [`KnowledgeResolver`].
//! - [`model`] holds a decoded record's admission metadata.
//! - The file sources replay journal files, alone (`rpio-observation-file`)
//!   or with clock samples by an explicit step schedule or a replayed sample
//!   schedule (`rpio-observation-clock-file`); the live sources read a
//!   journal written as two Redis streams, phase records and Knowledge
//!   records (`rpio-observation` and `rpio-observation-clock`).
//!   [`journal_view`] removes observation capabilities from what a replay
//!   reads, for an ablation.
//! - [`declarations`] translates an application's observation schema into
//!   the DSRV types its specifications import.

pub mod declarations;
pub mod decoder;
pub mod journal_view;
pub mod knowledge_resolver;
pub mod legacy;
pub mod model;
pub(crate) mod observation_clock;
pub(crate) mod observation_file;
#[cfg(feature = "redis")]
pub(crate) mod observation_redis;
pub(crate) mod replay_samples;
pub mod wire;

/// The clock label a schema-2 record, which names no clock, is read with
/// when its source binds none.
pub const UNLABELLED_CLOCK: &str = "unlabelled";

pub use declarations::ObservationSchema;
pub use decoder::JournalDecoder;
pub use journal_view::{JournalCapability, JournalReading, Unrecorded};
pub use knowledge_resolver::{KnowledgeResolver, Version};
pub use model::{AdmissionTimestamp, DecodedRecord, JournalPosition, ObservationSeq};
pub use wire::{RecordError, RecordTypes};
