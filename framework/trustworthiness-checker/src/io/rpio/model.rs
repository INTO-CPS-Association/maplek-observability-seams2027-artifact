//! The admission metadata of one journal record, checked once.
//!
//! A record is admitted at a position — the store epoch it belongs to and its
//! observation sequence there — and at a time read from the backend clock it
//! names. [`DecodedRecord`] keeps that metadata natively beside the semantic
//! [`Value`] DSRV reads, so a source can check continuity and its clock binding
//! without looking into the Value.

use ecow::EcoString;

use crate::core::Value;
use crate::core::time::ClockId;

use super::decoder::JournalDecoder;
use super::wire::{RecordError, RecordTypes};

/// A count of observations admitted to one run: zero before the first, and
/// then the sequence of the last one. Sequences start at one and fit a
/// positive `i64`, so a count never exceeds `i64::MAX`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObservationSeq(u64);

impl ObservationSeq {
    /// Nothing admitted yet: the boundary before the first record.
    pub const ZERO: Self = Self(0);
    pub const MAX: u64 = i64::MAX as u64;

    /// A sequence that fits a positive `i64`, or `None`.
    pub fn new(seq: u64) -> Option<Self> {
        (seq <= Self::MAX).then_some(Self(seq))
    }

    pub fn get(self) -> u64 {
        self.0
    }

    /// The sequence after this one; `None` rather than wrap.
    pub fn next(self) -> Option<Self> {
        Self::new(self.0 + 1)
    }
}

impl std::fmt::Display for ObservationSeq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Where a record was admitted: its run (store epoch, never empty) and its
/// sequence in that run.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct JournalPosition {
    pub epoch: EcoString,
    pub seq: ObservationSeq,
}

impl std::fmt::Display for JournalPosition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.epoch, self.seq)
    }
}

/// When a record was admitted: a time, in seconds, read from the named
/// clock. JSON numbers are finite and the decoder refuses an empty clock.
#[derive(Clone, Debug, PartialEq)]
pub struct AdmissionTimestamp {
    pub time: f64,
    pub clock: ClockId,
}

/// One decoded record: its admission metadata and the
/// `rpio::journal::Record` value it stands for.
///
/// Whether its position follows the previous one, and whether its clock is
/// the one a source is bound to, are the source's checks; what the record
/// means beside other records is the DSRV coordinator's.
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedRecord {
    position: JournalPosition,
    admitted_at: AdmissionTimestamp,
    value: Value,
}

impl DecodedRecord {
    pub(crate) fn new(
        position: JournalPosition,
        admitted_at: AdmissionTimestamp,
        value: Value,
    ) -> Self {
        Self {
            position,
            admitted_at,
            value,
        }
    }

    /// Decode one record on its own, as the first record a
    /// [`JournalDecoder`] bound to no clock reads. A schema-2 record names
    /// no clock, so it is read by a decoder bound to one.
    pub fn decode(bytes: &[u8], types: &RecordTypes) -> Result<Self, RecordError> {
        JournalDecoder::new(std::sync::Arc::new(types.clone()), None).decode_bytes(bytes)
    }

    pub fn position(&self) -> &JournalPosition {
        &self.position
    }

    pub fn admitted_at(&self) -> &AdmissionTimestamp {
        &self.admitted_at
    }

    pub fn value(&self) -> &Value {
        &self.value
    }

    pub fn into_value(self) -> Value {
        self.value
    }

    /// The same admission, holding `value` instead, as a view of the record.
    pub(crate) fn with_value(self, value: Value) -> Self {
        Self { value, ..self }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sequence_stops_before_it_leaves_a_positive_i64() {
        let last = ObservationSeq::new(ObservationSeq::MAX).unwrap();
        assert_eq!(last.next(), None);
        assert_eq!(ObservationSeq::new(ObservationSeq::MAX + 1), None);
        assert_eq!(ObservationSeq::ZERO.next().unwrap().get(), 1);
    }
}
