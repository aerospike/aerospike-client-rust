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

use crate::Node;

use parking_lot::Mutex;

use std::sync::{Arc, OnceLock};

/// Where a record stands in its partition: its digest and, for a query on
/// a secondary index, the value it was found by.
pub type Position = ([u8; 20], Option<u64>);

/// One partition's slot in a filter's range: empty until the partition first
/// needs state, which is a record delivered, a cursor committed, or an entry
/// loaded from a saved cursor. An empty slot reads as a fresh status: retry
/// pending, no cursor, epoch zero. A query over all partitions that returns
/// few records therefore never builds, walks or frees the status of the
/// partitions it got nothing from; it zeroes 4,096 pointers instead.
///
/// Hidden: reachable for language bindings that rebuild cursors; not API.
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct PartitionSlot(OnceLock<Box<Mutex<PartitionStatus>>>);

impl PartitionSlot {
    /// An empty slot.
    pub const fn new() -> Self {
        Self(OnceLock::new())
    }

    /// The partition's status, if the partition has any.
    pub fn get(&self) -> Option<&Mutex<PartitionStatus>> {
        self.0.get().map(|boxed| &**boxed)
    }

    /// The partition's status, created fresh for `partition_id` on first use.
    pub fn get_or_init(&self, partition_id: usize) -> &Mutex<PartitionStatus> {
        self.0
            .get_or_init(|| Box::new(Mutex::new(PartitionStatus::new(partition_id))))
    }

    /// Fills an empty slot; a slot already filled keeps what it has.
    pub(crate) fn fill(&self, status: PartitionStatus) {
        let _ = self.0.set(Box::new(Mutex::new(status)));
    }
}

/// Representation of the status of a scan/query  for a specific partition.
#[derive(Debug, Clone)]
pub struct PartitionStatus {
    /// Record's bval.
    pub bval: Option<u64>,
    /// Partition Id.
    pub id: u16,
    /// Should the partition be retried?
    pub retry: bool,
    /// Digest of the key to retry from.
    pub digest: Option<[u8; 20]>,

    /// Partition's corresponding node.
    pub node: Option<Arc<Node>>,

    /// Partition map's corresponding sequence.
    pub sequence: Option<u64>,

    /// Round marker for the delivery watermark below. Bumped when the
    /// partition is assigned for a (re)query round, so entries a consumer
    /// drains from an earlier round can no longer move the cursor.
    pub(crate) epoch: u32,
    /// Records of this partition handed to the record channel this round,
    /// in digest order — the stamp source.
    pub(crate) delivered: u64,
    /// Longest contiguous prefix of `delivered` the consumers have taken
    /// out. Only this prefix's tail digest is a safe resume point.
    pub(crate) consumed: u64,
    /// Consumed-out-of-order stamps waiting for the gap below them to close:
    /// `(seq, digest, bval)`, sorted by `seq`. Empty whenever a single
    /// consumer drains the stream in order.
    pub(crate) pending: Vec<(u64, Position)>,
    /// The last record of this partition stamped for the record channel,
    /// with its bval: where a later round of the *same* run resumes.
    /// Everything up to it is queued or consumed, so resuming after it
    /// loses nothing and re-delivers nothing; resuming from the consumed
    /// cursor instead would fetch the queued tail a second time. Never part
    /// of a cursor handed out or reused: a new run starts from the consumed
    /// cursor.
    pub(crate) pushed: Option<([u8; 20], Option<u64>)>,
    /// Asked for again in the next round of this run: its node's stream
    /// failed, or the node could not serve it. A round after the first
    /// assigns only these. Unlike `retry`, which is the cursor's word on
    /// whether a later run has anything to fetch here and stays set through
    /// a run, this is cleared each time the partition is assigned, and is no
    /// part of a cursor.
    pub(crate) rerun: bool,
}

impl PartitionStatus {
    /// A fresh status for one partition: retry pending, no cursor, and the
    /// delivery accounting zeroed. The cursor fields (`retry`, `bval`,
    /// `digest`, `node`, `sequence`) are public and may be assigned after
    /// construction — a consumer rebuilding a persisted cursor relies on
    /// this, and a (re)query round resets the private accounting before
    /// first use regardless.
    pub const fn new(partition_id: usize) -> Self {
        PartitionStatus {
            bval: None,
            id: partition_id as u16,
            retry: true,
            digest: None,

            node: None,
            sequence: None,

            epoch: 0,
            delivered: 0,
            consumed: 0,
            pending: Vec::new(),
            pushed: None,
            rerun: false,
        }
    }

    /// Opens a new delivery round: entries stamped in earlier rounds become
    /// stale and stop moving the cursor. The pushed position stays: the
    /// round's request is built after this and resumes from it.
    pub(crate) fn begin_delivery_round(&mut self) {
        self.epoch = self.epoch.wrapping_add(1);
        self.delivered = 0;
        self.consumed = 0;
        self.pending.clear();
    }

    /// Where the next round of this run resumes: after the last record
    /// queued, or, when nothing has been queued this run, from the consumed
    /// cursor. `None` means the partition is queried from its start.
    pub(crate) fn resume_position(&self) -> (Option<[u8; 20]>, Option<u64>) {
        match self.pushed {
            Some((digest, bval)) => (Some(digest), bval.or(self.bval)),
            None => (self.digest, self.bval),
        }
    }

    /// Forgets the pushed position, for a cursor that leaves this run, and
    /// with it the run's mark for another round.
    pub(crate) const fn clear_pushed(&mut self) {
        self.pushed = None;
        self.rerun = false;
    }

    /// Marks the partition to be asked for again, of the replica after the
    /// one at `sequence`, which `node` served it as and failed.
    pub(crate) fn retry_on_next_replica(&mut self, sequence: usize, node: &Arc<Node>) {
        self.retry = true;
        self.rerun = true;
        self.sequence = Some(sequence as u64 + 1);
        self.node = Some(Arc::clone(node));
    }

    /// Where the next round routes this partition from: the replica sequence
    /// to start at, and the node the last round failed on, which a
    /// rack-aware choice avoids.
    pub(crate) fn route(&self) -> (usize, Option<Arc<Node>>) {
        (
            self.sequence
                .map_or(0, |seq| usize::try_from(seq).unwrap_or(0)),
            self.node.clone(),
        )
    }

    pub(crate) const fn set_digest(&mut self, digest: Option<[u8; 20]>) {
        self.digest = digest;
    }

    pub(crate) const fn reset_sequence(&mut self) {
        self.sequence = None;
    }

    pub(crate) fn reset_node(&mut self) {
        self.node = None;
    }
}
