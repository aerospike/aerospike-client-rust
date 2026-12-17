// Copyright 2015-2026 Aerospike, Inc.
//
// Portions may be licensed to Aerospike, Inc. under one or more contributor
// license agreements.
//
// Licensed under the Apache License version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

#[cfg(feature = "serialization")]
use serde::Serialize;

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::IndexMap;

use crate::Key;
use crate::Value;

/// The Aerospike epoch: Friday 1 January 2010, 00:00:00 UTC.
///
/// The wire carries the void time of a record as a `u32` count of seconds
/// since this instant, not since the Unix epoch. That lets a `u32` hold an
/// expiration after the year 2106. [`Record::time_to_live`] converts from
/// it. It is public so that a caller who computes void times uses the same
/// origin as the server.
#[must_use]
pub fn citrusleaf_epoch() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(CITRUSLEAF_EPOCH_UNIX_SECS)
}

/// [`citrusleaf_epoch`] as whole seconds since the Unix epoch
/// (2010-01-01T00:00:00Z).
pub const CITRUSLEAF_EPOCH_UNIX_SECS: u64 = 1_262_304_000;

/// A database record.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serialization", derive(Serialize))]
pub struct Record {
    /// Record key. A single-record read leaves it `None`. A record from a
    /// query or a scan carries its key.
    pub key: Option<Key>,

    /// Map of named record bins, in the order the server returned them.
    ///
    /// For an operate, the answer of every op is here, the `Value::Nil` of
    /// a write included. A bin with more than one answer holds a
    /// `Value::MultiResult` of its answers in op order. The answer of an op
    /// that names no bin (`touch`, `get_header`) is in
    /// [`results`](Self::results) only, and never makes a bin with no name.
    pub bins: IndexMap<String, Value>,

    /// The op results by position, in request order. `None` for a command
    /// that is not an operate. An op with no result holds `Value::Nil`, so
    /// the indices match the op list.
    pub results: Option<Vec<Value>>,

    /// Record modification count.
    pub generation: u32,

    /// When the record expires, in seconds since Jan 01 2010, 00:00:00 UTC.
    expiration: u32,
}

impl Record {
    /// Constructs a record.
    ///
    /// The client builds records when it parses a reply. Code that forwards
    /// records, such as a proxy, a cache or a test double, builds them too.
    /// Every field except `expiration` is public, so this is the only way
    /// to set `expiration`.
    ///
    /// `expiration` uses the encoding of the server: the time at which the
    /// record expires, in **seconds since the Citrusleaf epoch** (2010-01-01
    /// UTC, [`citrusleaf_epoch`]). `0` means that the record never expires.
    /// It is not a TTL and not a Unix timestamp. [`Record::time_to_live`]
    /// converts it to the time that remains.
    ///
    /// ```
    /// use aerospike::{IndexMap, Record};
    ///
    /// // A record that never expires.
    /// let record = Record::new(None, IndexMap::new(), None, 1, 0);
    /// assert_eq!(record.time_to_live(), None);
    /// ```
    #[must_use]
    pub const fn new(
        key: Option<Key>,
        bins: IndexMap<String, Value>,
        results: Option<Vec<Value>>,
        generation: u32,
        expiration: u32,
    ) -> Self {
        Record {
            key,
            bins,
            results,
            generation,
            expiration,
        }
    }

    /// The expiration as the server stores it: the time at which the record
    /// expires, in seconds since the Citrusleaf epoch
    /// ([`citrusleaf_epoch`]). `0` when the record never expires.
    /// [`time_to_live`](Self::time_to_live) gives the time that remains.
    #[must_use]
    pub const fn expiration(&self) -> u32 {
        self.expiration
    }

    /// The operation result at position `i`. `None` when the record has no
    /// `results` and when `i` is out of range. The caller cannot tell the
    /// two cases apart.
    #[must_use]
    pub fn operation_result(&self, i: usize) -> Option<&Value> {
        self.results.as_ref()?.get(i)
    }

    /// Returns the time-to-live (TTL) that remains for the record, or `None`
    /// if the record never expires. A record whose expiration has passed by
    /// the local clock gives one second, not zero.
    pub fn time_to_live(&self) -> Option<Duration> {
        match self.expiration {
            0 => None,
            secs_since_epoch => Some(Duration::from_secs(ttl_secs(
                secs_since_epoch,
                unix_now_secs(),
            ))),
        }
    }
}

/// Current time as whole seconds since the Unix epoch.
fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Remaining seconds until a void time given in seconds since the Citrusleaf
/// epoch, evaluated at `now_unix_secs` (whole seconds since the Unix epoch).
///
/// A record may not have expired on the server yet look expired here because
/// of delay or clock skew; report `1` rather than `0`, whose old meaning is
/// "never expires" (Java `Record.getTimeToLive`, Go `types.TTL`).
fn ttl_secs(secs_since_citrusleaf_epoch: u32, now_unix_secs: u64) -> u64 {
    let void_time = CITRUSLEAF_EPOCH_UNIX_SECS + u64::from(secs_since_citrusleaf_epoch);
    if void_time > now_unix_secs {
        void_time - now_unix_secs
    } else {
        1
    }
}

impl fmt::Display for Record {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "key: {:?}", self.key)?;
        write!(f, ", bins: {{")?;
        for (i, (k, v)) in self.bins.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{k}: {v}")?;
        }
        write!(f, "}}, generation: {}", self.generation)?;
        write!(f, ", ttl: ")?;
        match self.time_to_live() {
            None => "none".fmt(f),
            Some(duration) => duration.as_secs().fmt(f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{citrusleaf_epoch, Record};
    use crate::IndexMap;
    use std::time::{Duration, SystemTime};

    #[test]
    fn ttl_expiration_future() {
        let expiration = SystemTime::now() + Duration::new(1000, 0);
        let secs_since_epoch = expiration
            .duration_since(citrusleaf_epoch())
            .unwrap()
            .as_secs();
        let record = Record::new(None, IndexMap::new(), None, 0, secs_since_epoch as u32);
        let ttl = record.time_to_live();
        assert!(ttl.is_some());
        // Whole seconds, and exact unless the wall clock ticked over between
        // the two `now()` reads.
        let ttl = ttl.unwrap();
        assert_eq!(ttl.subsec_nanos(), 0);
        assert!(1000 - ttl.as_secs() <= 1);
    }

    /// The arithmetic the other clients do: void time minus the *floored*
    /// current second. A sub-second "now" would make every one of these one
    /// second short.
    #[test]
    fn ttl_floors_now_to_whole_seconds() {
        use super::{ttl_secs, CITRUSLEAF_EPOCH_UNIX_SECS};
        // A record written at Unix second `w` with a 500 s TTL has void time
        // w + 500. Read back within the same second -> 500; one second later
        // -> 499; never 498 because of a fractional "now".
        let w: u64 = 1_800_000_000;
        let void = (w + 500 - CITRUSLEAF_EPOCH_UNIX_SECS) as u32;
        assert_eq!(ttl_secs(void, w), 500);
        assert_eq!(ttl_secs(void, w + 1), 499);
        assert_eq!(ttl_secs(void, w + 499), 1);
        // At and past the void time: 1, never 0 (0 used to mean "never
        // expires").
        assert_eq!(ttl_secs(void, w + 500), 1);
        assert_eq!(ttl_secs(void, w + 10_000), 1);
        // Void times beyond 2106 stay representable through the 2010 epoch.
        assert_eq!(
            ttl_secs(u32::MAX, w),
            CITRUSLEAF_EPOCH_UNIX_SECS + u64::from(u32::MAX) - w
        );
    }

    #[test]
    fn ttl_expiration_past() {
        let record = Record::new(None, IndexMap::new(), None, 0, 0x0d00_d21c);
        assert_eq!(record.time_to_live(), Some(Duration::new(1u64, 0)));
    }

    #[test]
    fn ttl_never_expires() {
        let record = Record::new(None, IndexMap::new(), None, 0, 0);
        assert_eq!(record.time_to_live(), None);
    }

    #[test]
    fn operation_result_returns_positional_value() {
        use crate::Value;
        let results = vec![
            Value::Int(5),
            Value::String("ell".to_string()),
            Value::Nil,
            Value::Int(2),
        ];
        let record = Record::new(None, IndexMap::new(), Some(results), 0, 0);
        assert_eq!(record.operation_result(0), Some(&Value::Int(5)));
        assert_eq!(
            record.operation_result(1),
            Some(&Value::String("ell".to_string()))
        );
        assert_eq!(record.operation_result(2), Some(&Value::Nil));
        assert_eq!(record.operation_result(3), Some(&Value::Int(2)));
        assert_eq!(record.operation_result(4), None);
    }

    #[test]
    fn operation_result_returns_none_when_not_populated() {
        let record = Record::new(None, IndexMap::new(), None, 0, 0);
        assert_eq!(record.operation_result(0), None);
    }
}
