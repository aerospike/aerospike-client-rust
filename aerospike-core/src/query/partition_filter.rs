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

use crate::cluster::node;
use crate::query::PartitionSlot;
#[cfg(feature = "serialization")]
use crate::query::PartitionStatus;
use crate::Key;

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;

#[cfg(feature = "serialization")]
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Selects the partitions that a scan or query reads. The filter is also the cursor of the query.
///
/// A scan or query that uses the filter of an earlier one continues where that one stopped. In
/// each partition, it returns only the records after the last record read, in digest order.
#[derive(Debug)]
pub struct PartitionFilter {
    /// The first partition.
    pub begin: usize,
    /// The number of partitions to read, from the first partition on.
    pub count: usize,
    /// The digest of the key after which the scan or query starts.
    pub digest: Option<[u8; 20]>,

    /// One slot per partition in `[begin, begin + count)`, indexed by offset
    /// from `begin`, shared by `Arc` with the tracker and the per-node
    /// groupings, which refer to slots by index.
    ///
    /// A slot is empty until its partition first needs state, so a query
    /// over all partitions pays for the partitions it gets records from,
    /// not for 4,096 status entries up front: the range costs 4,096
    /// pointers to set up and to free. The status behind a filled slot is
    /// under a `parking_lot::Mutex`: every critical section is a few field
    /// assignments with no `.await` inside.
    ///
    /// Hidden: reachable for language bindings that rebuild cursors; not API.
    #[doc(hidden)]
    pub partitions: Option<Arc<Vec<PartitionSlot>>>,

    /// Is partition completely scanned/queried.
    pub(crate) done: AtomicBool,

    /// Should the partition be retried.
    pub(crate) retry: AtomicBool,
}

impl PartitionFilter {
    pub(crate) const fn new(begin: usize, count: usize) -> Self {
        PartitionFilter {
            begin,
            count,
            digest: None,

            partitions: None,
            done: AtomicBool::new(false),
            retry: AtomicBool::new(false),
        }
    }

    /// Creates a partition filter that reads all the partitions.
    pub const fn all() -> Self {
        Self::new(0, node::PARTITIONS)
    }

    /// Creates a partition filter for one partition. The partition id is
    /// 0 to 4095.
    pub const fn by_id(partition_id: usize) -> Self {
        Self::new(partition_id, 1)
    }

    /// Creates a partition filter for a range of partitions. `begin` is a
    /// partition id, 0 to 4095. `count` is the number of partitions, 1 to
    /// 4096. A range past partition 4095 fails the query with an
    /// invalid-argument error when the query starts.
    pub const fn by_range(begin: usize, count: usize) -> Self {
        Self::new(begin, count)
    }

    /// Creates a filter for the records after the digest of `key`, in the partition of that
    /// digest. It reads no other partition. The order is digest order, which is not the order of
    /// the user keys.
    ///
    /// Use this filter only for a scan, or a query with no secondary-index filter. It does not
    /// work for a secondary-index query, because a digest alone does not give a cursor there.
    pub const fn by_key(key: &Key) -> Self {
        PartitionFilter {
            begin: key.partition_id(),
            count: 1,
            digest: Some(key.digest),

            partitions: None,
            done: AtomicBool::new(false),
            retry: AtomicBool::new(false),
        }
    }

    /// Returns `true` when the query has read all the data that the filter
    /// selects.
    ///
    /// A query that ends with an error leaves it `false`, so a resume reads
    /// the rest. Page with `while !filter.done()`: the client refuses a query
    /// from a cursor that is done, with
    /// [`ErrorKind::InvalidNode`](crate::ErrorKind::InvalidNode) ("No nodes
    /// were assigned: the cursor is done, every partition was read to its
    /// end"), before it asks a node.
    pub fn done(&self) -> bool {
        self.done.load(Ordering::Relaxed)
    }

    pub(crate) fn set_partitions(&mut self, partitions: Arc<Vec<PartitionSlot>>) {
        self.partitions = Some(partitions);
    }

    pub(crate) fn reset_partition_status(&self) {
        if let Some(ref partitions) = self.partitions {
            // Reset replica sequence, last node used, and the position an
            // earlier run's rounds resumed from: this run starts from the
            // consumed cursor. An empty slot has none of these.
            for part in partitions.iter().filter_map(PartitionSlot::get) {
                let mut part = part.lock();
                part.reset_sequence();
                part.reset_node();
                part.clear_pushed();
            }
        }
    }
}

impl Default for PartitionFilter {
    fn default() -> Self {
        Self::all()
    }
}

/// A clone is a separate cursor. It copies the progress of each partition,
/// so two queries that resume from a filter and its clone share no state.
impl Clone for PartitionFilter {
    fn clone(&self) -> Self {
        // A clone is a cursor leaving its run: the position a run's next
        // round resumes from is not part of it, so a query on the clone
        // starts from the consumed cursor and re-fetches the queued tail.
        let partitions = self.partitions.as_ref().map(|parts| {
            Arc::new(
                parts
                    .iter()
                    .map(|part| {
                        let slot = PartitionSlot::new();
                        if let Some(entry) = part.get() {
                            let mut status = entry.lock().clone();
                            status.clear_pushed();
                            slot.fill(status);
                        }
                        slot
                    })
                    .collect(),
            )
        });
        Self {
            begin: self.begin,
            count: self.count,
            digest: self.digest,
            partitions,
            done: AtomicBool::new(self.done.load(Ordering::Relaxed)),
            retry: AtomicBool::new(self.retry.load(Ordering::Relaxed)),
        }
    }
}

/// Serde form of a [`PartitionFilter`]: the range and each partition's resume
/// point — id, retry flag, bval and last digest, the fields the Go client
/// persists too — without the transient node and sequence state.
#[cfg(feature = "serialization")]
#[derive(Serialize, Deserialize)]
struct FilterRepr {
    begin: usize,
    count: usize,
    digest: Option<[u8; 20]>,
    done: bool,
    /// One entry per partition of the range, in order; empty for a filter no
    /// query has run yet.
    partitions: Vec<PartitionRepr>,
}

#[cfg(feature = "serialization")]
#[derive(Serialize, Deserialize)]
struct PartitionRepr {
    id: u16,
    retry: bool,
    bval: Option<u64>,
    digest: Option<[u8; 20]>,
}

/// A filter serializes as its resume state, so a paged query can give its
/// cursor to another process and continue there. Deserialize the filter and
/// pass it to the same query (namespace, set and statement). The records
/// then continue after the last digest read in each partition. Serialize
/// the filter when the stream has ended, where
/// [`RecordStream::partition_filter`](crate::query::RecordStream::partition_filter)
/// returns it.
#[cfg(feature = "serialization")]
impl Serialize for PartitionFilter {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        // An empty slot is written as the fresh status it reads as, so the
        // form has one entry per partition whatever the slots hold.
        let partitions = self.partitions.as_ref().map_or_else(Vec::new, |parts| {
            parts
                .iter()
                .enumerate()
                .map(|(i, part)| match part.get() {
                    Some(entry) => {
                        let part = entry.lock();
                        PartitionRepr {
                            id: part.id,
                            retry: part.retry,
                            bval: part.bval,
                            digest: part.digest,
                        }
                    }
                    None => PartitionRepr {
                        id: (self.begin + i) as u16,
                        retry: true,
                        bval: None,
                        digest: None,
                    },
                })
                .collect()
        });
        FilterRepr {
            begin: self.begin,
            count: self.count,
            digest: self.digest,
            done: self.done(),
            partitions,
        }
        .serialize(serializer)
    }
}

/// Rebuilds a filter from its serialized resume state. The range must be
/// within `0..4096`. The entries, when present, must cover exactly that
/// range, in order. Any other input is a deserialization error, never a
/// filter that skips or repeats partitions.
#[cfg(feature = "serialization")]
impl<'de> Deserialize<'de> for PartitionFilter {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        use serde::de::Error;

        let FilterRepr {
            begin,
            count,
            digest,
            done,
            partitions,
        } = FilterRepr::deserialize(deserializer)?;

        if !crate::query::round_rules::range_fits(begin, count, node::PARTITIONS) {
            return Err(D::Error::custom(format!(
                "invalid partition range ({begin},{count})"
            )));
        }
        if !partitions.is_empty() && partitions.len() != count {
            return Err(D::Error::custom(format!(
                "{} partition entries for a range of {count}",
                partitions.len()
            )));
        }
        if let Some((i, entry)) = partitions
            .iter()
            .enumerate()
            .find(|(i, entry)| usize::from(entry.id) != begin + i)
        {
            return Err(D::Error::custom(format!(
                "entry {i} is partition {}, expected {}",
                entry.id,
                begin + i
            )));
        }

        let retry = partitions.is_empty() || partitions.iter().any(|entry| entry.retry);
        let partitions = if partitions.is_empty() {
            None
        } else {
            // An entry that reads as a fresh status stays an empty slot.
            Some(Arc::new(
                partitions
                    .into_iter()
                    .map(|entry| {
                        let slot = PartitionSlot::new();
                        if !entry.retry || entry.bval.is_some() || entry.digest.is_some() {
                            let mut status = PartitionStatus::new(usize::from(entry.id));
                            status.retry = entry.retry;
                            status.bval = entry.bval;
                            status.digest = entry.digest;
                            slot.fill(status);
                        }
                        slot
                    })
                    .collect(),
            ))
        };

        Ok(PartitionFilter {
            begin,
            count,
            digest,
            partitions,
            done: AtomicBool::new(done),
            retry: AtomicBool::new(retry),
        })
    }
}

#[cfg(all(test, feature = "serialization"))]
mod tests {
    use std::sync::atomic::Ordering;

    use super::PartitionFilter;
    use crate::query::PartitionTracker;

    fn round_trip(filter: &PartitionFilter) -> PartitionFilter {
        let json = serde_json::to_string(filter).expect("serialize");
        serde_json::from_str(&json).expect("deserialize")
    }

    /// Cursors written by real queries against a live node over partitions
    /// 0..64, captured on 2026-11-16. The `eager` three come from the build
    /// before a partition's status was created on first use (every entry
    /// was a status then); the `lazy` one from the build after. Each was
    /// loaded by the *other* build and written back byte for byte, so the
    /// two builds read each other's cursors. The tests below keep this
    /// build on that contract.
    const CURSORS: [(&str, &str); 4] = [
        (
            "scan cancelled after 50 records, eager build",
            include_str!("fixtures/cursor_scan_3.1_eager.json"),
        ),
        (
            "secondary-index query cancelled after 50 records, eager build",
            include_str!("fixtures/cursor_si_query_3.1_eager.json"),
        ),
        (
            "scan run to the end, eager build",
            include_str!("fixtures/cursor_done_3.1_eager.json"),
        ),
        (
            "scan cancelled after 50 records, lazy build",
            include_str!("fixtures/cursor_scan_3.1_lazy.json"),
        ),
    ];

    /// A cursor from either build loads, and writes back the same bytes: the
    /// form has one entry per partition whatever the slots hold, so a reader
    /// that expects a status per partition gets one.
    #[test]
    fn real_cursors_from_both_builds_load_and_write_back_identically() {
        for (name, text) in CURSORS {
            let filter: PartitionFilter =
                serde_json::from_str(text).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(serde_json::to_string(&filter).unwrap(), text, "{name}");
            assert_eq!((filter.begin, filter.count), (0, 64), "{name}");
            assert!(filter.partitions.as_ref().is_some_and(|p| p.len() == 64), "{name}");
        }
    }

    /// Loading fills a slot only for an entry that carries state, a digest, a
    /// bval or a cleared retry flag, and leaves the rest empty: the entries
    /// a real cursor holds for the partitions nothing was read from cost
    /// nothing once loaded, and read as the fresh status they were written as.
    #[test]
    fn real_cursors_fill_only_the_slots_that_carry_state() {
        for (name, text) in CURSORS {
            let filter: PartitionFilter = serde_json::from_str(text).unwrap();
            let parts = filter.partitions.as_ref().unwrap();
            let json: serde_json::Value = serde_json::from_str(text).unwrap();
            let entries = json["partitions"].as_array().unwrap();
            assert_eq!(entries.len(), parts.len(), "{name}");

            let mut filled = 0;
            for (i, (slot, entry)) in parts.iter().zip(entries).enumerate() {
                let carries_state = !entry["retry"].as_bool().unwrap()
                    || !entry["bval"].is_null()
                    || !entry["digest"].is_null();
                match slot.get() {
                    Some(status) => {
                        assert!(carries_state, "{name}: entry {i} filled a slot with nothing");
                        let status = status.lock();
                        assert_eq!(usize::from(status.id), i, "{name}");
                        assert_eq!(status.digest.is_some(), !entry["digest"].is_null(), "{name}");
                        assert_eq!(status.bval.is_some(), !entry["bval"].is_null(), "{name}");
                        assert_eq!(status.retry, entry["retry"].as_bool().unwrap(), "{name}");
                        filled += 1;
                    }
                    None => assert!(!carries_state, "{name}: entry {i} with state left its slot empty"),
                }
            }
            assert!(filled > 0 && filled < parts.len(), "{name}: {filled} of {} filled", parts.len());
        }
    }

    /// A cursor from the eager build resumes a query the same way after a
    /// trip through this build: the per-partition resume positions the
    /// request builder reads are the digests and bvals the cursor carried.
    #[test]
    fn a_cursor_from_the_eager_build_keeps_its_resume_positions() {
        let (_, text) = CURSORS[1];
        let filter: PartitionFilter = serde_json::from_str(text).unwrap();
        let json: serde_json::Value = serde_json::from_str(text).unwrap();
        let parts = filter.partitions.as_ref().unwrap();
        for (slot, entry) in parts.iter().zip(json["partitions"].as_array().unwrap()) {
            let (digest, bval) = slot
                .get()
                .map_or((None, None), |s| s.lock().resume_position());
            let expected_digest = entry["digest"].as_array().map(|d| {
                let mut out = [0u8; 20];
                for (b, v) in out.iter_mut().zip(d) {
                    *b = v.as_u64().unwrap() as u8;
                }
                out
            });
            assert_eq!(digest, expected_digest);
            assert_eq!(bval, entry["bval"].as_u64());
        }
    }

    #[test]
    fn fresh_filter_round_trips() {
        let filter = PartitionFilter::by_range(10, 5);
        let json = serde_json::to_string(&filter).unwrap();
        assert_eq!(
            json,
            r#"{"begin":10,"count":5,"digest":null,"done":false,"partitions":[]}"#
        );

        let rebuilt = round_trip(&filter);
        assert_eq!(
            (rebuilt.begin, rebuilt.count, rebuilt.digest),
            (10, 5, None)
        );
        assert!(
            rebuilt.partitions.is_none(),
            "no query ran, nothing to resume from"
        );
        assert!(!rebuilt.done());
        assert!(rebuilt.retry.load(Ordering::Relaxed));
    }

    #[test]
    fn resume_state_survives_a_round_trip() {
        let mut filter = PartitionFilter::by_range(0, 4);
        filter.set_partitions(PartitionTracker::init_partitions(0, 4, None));
        {
            let parts = filter.partitions.as_ref().unwrap();
            let mut finished = parts[2].get_or_init(2).lock();
            finished.retry = false;
            finished.digest = Some([7; 20]);
            finished.bval = Some(9);
        }
        filter.done.store(true, Ordering::Relaxed);

        let rebuilt = round_trip(&filter);
        assert!(rebuilt.done());
        assert!(
            rebuilt.retry.load(Ordering::Relaxed),
            "three partitions still want a retry"
        );
        {
            let parts = rebuilt
                .partitions
                .as_ref()
                .expect("entries were carried over");
            assert_eq!(parts.len(), 4);
            assert!(parts[0].get().is_none(), "a fresh entry stays an empty slot");
            let finished = parts[2].get().expect("a cursor fills its slot").lock();
            assert_eq!(
                (finished.id, finished.retry, finished.bval, finished.digest),
                (2, false, Some(9), Some([7; 20]))
            );
            assert!(finished.node.is_none(), "transient state is not persisted");
            drop(finished);
        }
        assert_eq!(
            serde_json::to_string(&rebuilt).unwrap(),
            serde_json::to_string(&filter).unwrap()
        );
    }

    /// The serialized form is a contract with every cursor an application
    /// has already stored: field names, order and encodings. This fixture
    /// is the `v1` schema, fully populated, and it is frozen — it must load
    /// forever, and the current code must keep producing it byte for byte
    /// for the same filter. A change that fails these tests breaks stored
    /// cursors. The only acceptable evolution is adding a field the
    /// deserializer treats as optional, with a `v2` fixture added alongside
    /// this one, never replacing it.
    const FIXTURE_V1: &str = r#"{"begin":3,"count":4,"digest":[171,171,171,171,171,171,171,171,171,171,171,171,171,171,171,171,171,171,171,171],"done":false,"partitions":[{"id":3,"retry":true,"bval":null,"digest":null},{"id":4,"retry":false,"bval":42,"digest":[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20]},{"id":5,"retry":true,"bval":18446744073709551615,"digest":[255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255,255]},{"id":6,"retry":false,"bval":null,"digest":[0,255,0,255,0,255,0,255,0,255,0,255,0,255,0,255,0,255,0,255]}]}"#;

    /// One partition's persisted state: id, retry, bval, digest.
    type Entry = (u16, bool, Option<u64>, Option<[u8; 20]>);

    fn reference_filter() -> PartitionFilter {
        let mut filter = PartitionFilter::by_range(3, 4);
        filter.digest = Some([0xAB; 20]);
        filter.set_partitions(PartitionTracker::init_partitions(3, 4, None));
        {
            let parts = filter.partitions.as_ref().unwrap();
            let set = |i: usize, retry: bool, bval: Option<u64>, digest: Option<[u8; 20]>| {
                let mut part = parts[i].get_or_init(3 + i).lock();
                part.retry = retry;
                part.bval = bval;
                part.digest = digest;
            };
            set(0, true, None, None);
            set(
                1,
                false,
                Some(42),
                Some(core::array::from_fn(|i| i as u8 + 1)),
            );
            set(2, true, Some(u64::MAX), Some([0xFF; 20]));
            set(
                3,
                false,
                None,
                Some(core::array::from_fn(|i| if i % 2 == 0 { 0 } else { 255 })),
            );
        }
        filter
    }

    /// Backward compatibility: a v1 cursor always loads, with every field
    /// landing where it did when it was written.
    #[test]
    fn a_v1_cursor_always_deserializes() {
        let loaded: PartitionFilter =
            serde_json::from_str(FIXTURE_V1).expect("the v1 fixture must load");
        assert_eq!((loaded.begin, loaded.count), (3, 4));
        assert_eq!(loaded.digest, Some([0xAB; 20]));
        assert!(!loaded.done());
        assert!(loaded.retry.load(Ordering::Relaxed));

        let parts = loaded.partitions.as_ref().expect("four entries");
        let snapshot: Vec<Entry> = parts
            .iter()
            .enumerate()
            .map(|(i, slot)| match slot.get() {
                Some(entry) => {
                    let p = entry.lock();
                    (p.id, p.retry, p.bval, p.digest)
                }
                None => (3 + i as u16, true, None, None),
            })
            .collect();
        assert_eq!(
            snapshot,
            vec![
                (3, true, None, None),
                (
                    4,
                    false,
                    Some(42),
                    Some(core::array::from_fn(|i| i as u8 + 1))
                ),
                (5, true, Some(u64::MAX), Some([0xFF; 20])),
                (
                    6,
                    false,
                    None,
                    Some(core::array::from_fn(|i| if i % 2 == 0 { 0 } else { 255 }))
                ),
            ]
        );
    }

    /// Forward compatibility, producer side: today's code still writes the
    /// v1 form byte for byte, so a cursor it stores is readable by any
    /// client that understands v1. Field names, order and encodings are
    /// all pinned here, which also covers non-self-describing formats that
    /// depend on field order and count.
    #[test]
    fn the_current_code_still_writes_the_v1_form() {
        assert_eq!(
            serde_json::to_string(&reference_filter()).unwrap(),
            FIXTURE_V1
        );
        let reloaded: PartitionFilter = serde_json::from_str(FIXTURE_V1).unwrap();
        assert_eq!(
            serde_json::to_string(&reloaded).unwrap(),
            FIXTURE_V1,
            "load then store is the identity"
        );
    }

    /// Forward compatibility, consumer side: a cursor written by a newer
    /// client that added fields, at either level, still loads here, so a
    /// rolling upgrade can run in either direction.
    #[test]
    fn fields_from_a_newer_client_are_ignored() {
        let newer = FIXTURE_V1
            .replacen(
                "\"begin\":3,",
                "\"schema\":2,\"begin\":3,\"owner\":\"job-7\",",
                1,
            )
            .replacen("\"id\":4,", "\"id\":4,\"generation\":9,", 1);
        assert_ne!(newer, FIXTURE_V1);
        let loaded: PartitionFilter =
            serde_json::from_str(&newer).expect("unknown fields are skipped");
        assert_eq!(serde_json::to_string(&loaded).unwrap(), FIXTURE_V1);
    }

    #[test]
    fn a_cursor_that_does_not_cover_its_range_is_rejected() {
        let entry = |id: u16| format!(r#"{{"id":{id},"retry":true,"bval":null,"digest":null}}"#);
        let json = |begin: usize, count: usize, entries: &[u16]| {
            let entries: Vec<String> = entries.iter().map(|&id| entry(id)).collect();
            format!(
                r#"{{"begin":{begin},"count":{count},"digest":null,"done":false,"partitions":[{}]}}"#,
                entries.join(",")
            )
        };
        let parse = |s: String| serde_json::from_str::<PartitionFilter>(&s);

        assert!(parse(json(5, 3, &[5, 6])).is_err(), "two entries for three");
        assert!(parse(json(5, 3, &[5, 7, 6])).is_err(), "out of order");
        assert!(parse(json(5, 3, &[5, 6, 7])).is_ok());
        assert!(
            parse(json(4096, 1, &[])).is_err(),
            "begin past the last partition"
        );
        assert!(parse(json(4000, 97, &[])).is_err(), "range past the end");
        assert!(
            parse(json(1, usize::MAX, &[])).is_err(),
            "a count that wraps the end of the range"
        );
        assert!(parse(json(0, 0, &[])).is_err(), "empty range");
    }
}
