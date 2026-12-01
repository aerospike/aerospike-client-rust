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

use crate::query::{PartitionSlot, PartitionStatus};
use crate::Node;

use parking_lot::{Mutex, MutexGuard};

use std::sync::Arc;

/// The partitions of one node's share of a scan/query.
///
/// `parts_full` and `parts_partial` hold *indices* into `parts`, the slot
/// array shared with the owning
/// [`PartitionFilter`](crate::query::PartitionFilter). Holding an
/// `Arc<Mutex<PartitionStatus>>` per entry instead meant one heap allocation
/// per partition — 4096 of them for a full scan — where an index costs two
/// bytes and the array is allocated once.
#[derive(Debug)]
pub struct NodePartitions {
    pub(crate) node: Arc<Node>,
    pub(crate) parts: Arc<Vec<PartitionSlot>>,
    pub(crate) parts_full: Vec<u16>,
    pub(crate) parts_partial: Vec<u16>,
    /// The replica sequence each partition was routed to this node with, in
    /// index order: where the next round starts from when this node fails.
    pub(crate) sequences: Vec<(u16, usize)>,
    pub(crate) record_count: u64,
    pub(crate) record_max: u64,
    pub(crate) disallowed_count: u64,
    pub(crate) parts_unavailable: u64,
    /// The Top-K reply failed after the node got the request; don't send it again.
    pub(crate) top_k_reply_lost: bool,
    /// The id of `parts[0]`: a partition's id is its offset plus this, fixed
    /// at construction, so the request builder reads it without a lock.
    partition_begin: usize,
}

impl NodePartitions {
    pub fn new(
        node: Arc<Node>,
        capacity: usize,
        parts: Arc<Vec<PartitionSlot>>,
        partition_begin: usize,
    ) -> Self {
        NodePartitions {
            node,
            parts,
            parts_full: Vec::with_capacity(capacity),
            parts_partial: Vec::with_capacity(capacity),
            sequences: Vec::new(),
            record_count: 0,
            record_max: 0,
            disallowed_count: 0,
            parts_unavailable: 0,
            top_k_reply_lost: false,
            partition_begin,
        }
    }

    /// Files partition `index` under "full" or "partial" depending on whether a
    /// resume digest was carried over from an earlier scan/query. The caller
    /// has the partition's status locked already and passes the answer, rather
    /// than this taking the lock a second time.
    pub fn add_partition(&mut self, index: u16, has_digest: bool) {
        if has_digest {
            self.parts_partial.push(index);
        } else {
            self.parts_full.push(index);
        }
    }

    /// Records the replica sequence partition `index` reached this node
    /// with. Only a sequence past the first replica is kept: the first is
    /// what a partition with no entry here was routed with, so a query in a
    /// healthy cluster keeps nothing.
    pub(crate) fn set_sequence(&mut self, index: u16, sequence: usize) {
        if sequence != 0 {
            self.sequences.push((index, sequence));
        }
    }

    /// The replica sequence partition `index` reached this node with.
    pub(crate) fn sequence(&self, index: u16) -> usize {
        self.sequences
            .binary_search_by_key(&index, |&(i, _)| i)
            .map_or(0, |at| self.sequences[at].1)
    }

    /// Locks and reads one of this node's partition statuses by index.
    /// The partition's status, created on first use.
    pub(crate) fn status(&self, index: u16) -> MutexGuard<'_, PartitionStatus> {
        self.parts[index as usize]
            .get_or_init(self.partition_begin + index as usize)
            .lock()
    }

    /// The partition's status if it has one; an empty slot reads as fresh.
    pub(crate) fn entry(&self, index: u16) -> Option<&Mutex<PartitionStatus>> {
        self.parts[index as usize].get()
    }

    /// The partition id at `index`, which never changes after
    /// `init_partitions`, so no lock.
    pub(crate) const fn partition_id(&self, index: u16) -> u16 {
        (self.partition_begin + index as usize) as u16
    }
}
