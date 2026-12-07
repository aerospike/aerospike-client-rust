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
use crate::cluster::partition::{NodeRef, Partition};
use crate::cluster::Partitions;
use crate::cluster::Cluster;
use crate::errors::{Error, Result};
use crate::policy::Replica;
use crate::policy::StreamPolicy;
use crate::query::NodePartitions;
use crate::query::PartitionFilter;
use crate::query::round_rules::{self, Cursor, Round, Verdict};
use crate::query::PartitionSlot;
use crate::query::PartitionStatus;
use crate::Node;

use aerospike_rt::time::{Duration, Instant};

use std::cmp::max;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

/// The slice of tracker state a node's record stream touches.
///
/// Everything here is either fixed for the life of the query or an atomic, so
/// the per-record path takes **no** lock: the partition statuses carry their
/// own `parking_lot` locks, and those are the ones that actually protect the
/// data. The coordinator's planning state lives in [`PartitionTracker`],
/// which owns this by `Arc` and hands clones to the recordset.
#[derive(Debug)]
pub struct TrackerShared {
    /// Status of every partition in the query's range, indexed by offset from
    /// `partition_begin`. The same allocation the `PartitionFilter` and each
    /// `NodePartitions` refer to.
    partitions: Arc<Vec<PartitionSlot>>,
    /// The resume cursor, shared rather than handed over at the end: a
    /// consumer that cancels mid-scan asks for it the moment it closes the
    /// recordset, long before the coordinator has wound down. Everything
    /// either side does to it after construction goes through `&self` —
    /// two atomics and the per-partition locks — so sharing costs no lock.
    partition_filter: Arc<PartitionFilter>,
    partition_begin: usize,
    /// Records still allowed. The coordinator lowers it between rounds; the
    /// streams only read it.
    max_records: AtomicU64,
    /// Records handed out this round, across all nodes.
    record_count: AtomicUsize,
    socket_timeout: AtomicU32,
    total_timeout: AtomicU32,
}

impl TrackerShared {
    /// Whether this record fits under `max_records`, counting it if so.
    ///
    /// The budget is global to the query, so the counter is an atomic rather
    /// than per-node state; `np` only records the rejections.
    pub(crate) fn allow_record(&self, np: &mut NodePartitions) -> bool {
        let max_records = self.max_records.load(Ordering::Relaxed);
        if max_records == 0 {
            return true;
        }

        let record_count = self.record_count.fetch_add(1, Ordering::SeqCst) + 1;
        if record_count as u64 <= max_records {
            return true;
        }

        // Record was returned, but would exceed max_records.
        // Discard record and increment disallowed_count.
        np.disallowed_count += 1;
        false
    }

    /// Marks a partition the server could not serve, so the next round asks
    /// the next replica for it.
    pub(crate) fn partition_unavailable(
        &self,
        node_partitions: &mut NodePartitions,
        partition_id: u16,
    ) {
        if let Some(offset) = (partition_id as usize).checked_sub(self.partition_begin) {
            if let Some(slot) = self.partitions.get(offset) {
                let mut ps = slot.get_or_init(partition_id as usize).lock();
                ps.retry_on_next_replica(
                    node_partitions.sequence(offset as u16),
                    &node_partitions.node,
                );
            }
        }
        node_partitions.parts_unavailable += 1;
    }

    /// Advances the resume cursor for a record whose delivery is inherently
    /// in order: callback mode invokes the user inline on the node task, so
    /// delivery and commit are atomic and per-partition order is total — no
    /// stamp, no watermark. The channel path must not use this; it goes
    /// through [`commit_cursor`](Self::commit_cursor).
    pub(crate) fn commit_direct(&self, partition_id: usize, digest: [u8; 20], bval: Option<u64>) {
        let Some(offset) = partition_id.checked_sub(self.partition_begin) else {
            debug_assert!(false, "record partition {partition_id} below tracker range");
            return;
        };
        if let Some(ps) = self.partitions.get(offset) {
            let mut ps = ps.get_or_init(partition_id).lock();
            ps.digest = Some(digest);
            if bval.is_some() {
                ps.bval = bval;
            }
        } else {
            debug_assert!(
                false,
                "record partition {partition_id} beyond tracker range"
            );
        }
    }

    /// Stamps one record of `partition_id` as delivered to the record
    /// channel, returning its `(epoch, seq)`. A node stream delivers each
    /// partition's records in digest order, so the sequence numbers order
    /// them; the consumer edge uses the stamp to advance the resume cursor
    /// only along the contiguously consumed prefix.
    ///
    /// The stamp also records the record as the partition's last queued one,
    /// where a later round of this run resumes. The node stream flushes its
    /// batch on every exit, so every stamped record reaches the channel.
    pub(crate) fn stamp_delivery(
        &self,
        partition_id: usize,
        digest: [u8; 20],
        bval: Option<u64>,
    ) -> Option<(u32, u64)> {
        let offset = partition_id.checked_sub(self.partition_begin)?;
        let ps = self.partitions.get(offset)?.get_or_init(partition_id);
        let mut ps = ps.lock();
        ps.delivered += 1;
        ps.pushed = Some((digest, bval));
        Some((ps.epoch, ps.delivered))
    }

    /// Advances the resume cursor for a record the consumer has actually
    /// taken out of the stream.
    ///
    /// Called from the consumer edge — not the node stream — so the cursor
    /// never runs ahead of what the user has seen. Records that were parsed
    /// and buffered but never consumed stay in front of the cursor, and a
    /// resume re-fetches them: this is what makes an early `close()` lose
    /// nothing. (The C client gets the same guarantee by committing after
    /// the user callback returns.) `bval` accompanies the digest for
    /// secondary-index queries, whose cursor needs both to resume in order.
    ///
    /// Concurrent consumers take a partition's records out of order, and a
    /// cursor must never advance past a record a sibling consumer still
    /// holds unconsumed. The delivery stamp makes this safe: the cursor
    /// moves only along the longest *contiguously* consumed prefix of the
    /// delivery sequence — an out-of-order consume parks in `pending` until
    /// the gap beneath it closes. A stamp from an earlier round is stale
    /// and ignored; an unstamped entry (error and timeout paths) never
    /// moves the cursor.
    pub(crate) fn commit_cursor(
        &self,
        partition_id: usize,
        digest: [u8; 20],
        bval: Option<u64>,
        stamp: Option<(u32, u64)>,
    ) {
        let Some((epoch, seq)) = stamp else {
            return;
        };
        let Some(offset) = partition_id.checked_sub(self.partition_begin) else {
            debug_assert!(false, "record partition {partition_id} below tracker range");
            return;
        };
        let Some(slot) = self.partitions.get(offset) else {
            debug_assert!(
                false,
                "record partition {partition_id} beyond tracker range"
            );
            return;
        };
        // The stamp that made this entry filled the slot.
        let Some(ps) = slot.get() else {
            return;
        };

        let mut ps = ps.lock();
        if epoch != ps.epoch {
            return; // a leftover from an earlier round; its range was re-queried
        }

        let PartitionStatus {
            consumed,
            pending,
            digest: cursor,
            bval: cursor_bval,
            ..
        } = &mut *ps;
        round_rules::consume(consumed, pending, seq, (digest, bval), |(digest, bval)| {
            *cursor = Some(digest);
            if bval.is_some() {
                *cursor_bval = bval;
            }
        });
    }

    /// The cursor as it stands, for a caller resuming a later scan/query.
    ///
    /// A stream closed early can leave records delivered but never consumed;
    /// their partitions are marked for retry here and the returned cursor is
    /// not `done`, so a resume re-queries them from the consumed watermark.
    /// Without this, the `done` flag — computed from what the server
    /// *delivered* — could claim completion while a closing consumer dropped
    /// a buffered tail.
    pub(crate) fn partition_filter(&self) -> PartitionFilter {
        let mut lagging = false;
        for ps in self.partitions.iter().filter_map(PartitionSlot::get) {
            let mut ps = ps.lock();
            if ps.delivered > ps.consumed {
                ps.retry = true;
                lagging = true;
            }
        }
        // Snapshot after the retry marks: the clone is an independent copy of
        // the partition state, so anything written later would not reach it.
        // The clone carries the consumed cursor only, not this run's pushed
        // positions, so a resume re-fetches whatever was queued but not taken.
        let pf = (*self.partition_filter).clone();
        if lagging {
            pf.done.store(false, Ordering::Relaxed);
        }
        pf
    }

    /// Test hook: the live per-partition state, which a cursor from
    /// [`partition_filter`](Self::partition_filter) no longer shares.
    #[cfg(test)]
    pub(crate) fn partitions(&self) -> &[PartitionSlot] {
        &self.partitions
    }

    /// Whether the query's policy set neither a socket nor a total timeout.
    pub(crate) fn has_no_timeouts(&self) -> bool {
        self.socket_timeout.load(Ordering::Relaxed) == 0 && self.total_timeout.load(Ordering::Relaxed) == 0
    }

    /// The timeout written into a stream request's header.
    pub(crate) fn server_timeout(&self) -> u32 {
        if self.total_timeout.load(Ordering::Relaxed) > 0 {
            self.socket_timeout.load(Ordering::Relaxed)
        } else {
            0
        }
    }
}

/// The coordinator's half of the tracker: partition assignment, retry
/// planning and completion.
///
/// Owned outright by the executor future — never shared, never locked. Each
/// round it *moves* the per-node partition sets into their node tasks and
/// takes them back from the join values, so single-writer access to
/// [`NodePartitions`] is a property the compiler checks rather than one the
/// protocol merely promises.
#[derive(Debug)]
pub struct PartitionTracker {
    shared: Arc<TrackerShared>,
    partitions_capacity: usize,
    node_capacity: usize,
    node_filter: Option<Arc<Node>>,
    replica: Replica,
    node_partitions_list: Vec<NodePartitions>,
    sleep_between_retries: Option<Duration>,
    iteration: usize,
    deadline: Option<Instant>,
    /// The node failures that sent the query into another round, oldest
    /// first: what the error says when the rounds run out.
    errors: Vec<Error>,
    /// No partition has a status yet: the slots were created for this run
    /// with no seed digest, and no round has been assigned.
    untouched: bool,
}

impl PartitionTracker {
    pub(crate) fn new(
        policy: impl StreamPolicy,
        mut partition_filter: PartitionFilter,
        nodes: &[Arc<Node>],
    ) -> Result<Self> {
        // A random replica sends each partition to any node, whether it owns
        // the partition or not. A single-record read gets away with that
        // because the server proxies it to the owner; a partition request
        // has no proxy, so most partitions come back unavailable, every
        // round picks another random node, and the query ends in "Max
        // retries exceeded" with nothing to say why. A node-filtered query
        // is worse: it silently skips the partitions whose random node is
        // not the filtered one. The Java and C trackers refuse the replica
        // up front, with this message; so does this one.
        if policy.replica() == Replica::Random {
            return Err(Error::invalid_argument(
                "Invalid replica: Random".to_string(),
            ));
        }

        // Validate here instead of initial PartitionFilter constructor because total number of
        // cluster partitions may change on the server and PartitionFilter will never have access
        // to Cluster instance. Use fixed number of partitions for now.
        if partition_filter.begin >= node::PARTITIONS {
            return Err(Error::invalid_argument(format!(
                "Invalid partition begin {} . Valid range: 0-{}",
                partition_filter.begin,
                node::PARTITIONS - 1
            )));
        }

        if partition_filter.count == 0 {
            return Err(Error::invalid_argument(format!(
                "Invalid partition count {}",
                partition_filter.count
            )));
        }

        if !round_rules::range_fits(
            partition_filter.begin,
            partition_filter.count,
            node::PARTITIONS,
        ) {
            return Err(Error::invalid_argument(format!(
                "Invalid partition range ({},{})",
                partition_filter.begin, partition_filter.count
            )));
        }

        let untouched = partition_filter.partitions.is_none() && partition_filter.digest.is_none();
        if partition_filter.partitions.is_none() {
            let begin = partition_filter.begin;
            let count = partition_filter.count;
            let digest = partition_filter.digest;
            partition_filter.set_partitions(Self::init_partitions(begin, count, digest));
            partition_filter.retry.store(true, Ordering::Relaxed);
        } else {
            // retry all partitions when max_records not specified.
            if policy.max_records().is_none() {
                partition_filter.retry.store(true, Ordering::Relaxed);
            }

            partition_filter.reset_partition_status();
        }

        let partitions = Arc::clone(
            partition_filter
                .partitions
                .as_ref()
                .expect("partitions were just initialised"),
        );

        let partitions_capacity = partition_filter.count;
        let partition_begin = partition_filter.begin;
        let shared = Arc::new(TrackerShared {
            partitions,
            partition_begin,
            partition_filter: Arc::new(partition_filter),
            max_records: AtomicU64::new(policy.max_records().unwrap_or(0)),
            record_count: AtomicUsize::new(0),
            socket_timeout: AtomicU32::new(policy.socket_timeout()),
            total_timeout: AtomicU32::new(policy.total_timeout()),
        });

        // This is required for proxy server since there are no nodes represented there
        let node_capacity = max(1, nodes.len());

        Ok(PartitionTracker {
            shared,
            partitions_capacity,
            node_capacity,
            node_filter: None,
            replica: policy.replica(),
            node_partitions_list: vec![],
            sleep_between_retries: policy.sleep_between_retries(),
            iteration: 1,
            deadline: policy.deadline(),
            errors: Vec::new(),
            untouched,
        })
    }

    /// The handle the recordset and every node stream share.
    pub(crate) fn shared(&self) -> Arc<TrackerShared> {
        Arc::clone(&self.shared)
    }

    /// Hands this round's per-node sets to the caller, which moves each into
    /// its node's task. They come back through
    /// [`restore_node_partitions`](Self::restore_node_partitions).
    pub(crate) fn take_node_partitions(&mut self) -> Vec<NodePartitions> {
        std::mem::take(&mut self.node_partitions_list)
    }

    /// Takes back the sets the node tasks returned, so completion and retry
    /// planning can read what each node actually did.
    pub(crate) fn restore_node_partitions(&mut self, list: Vec<NodePartitions>) {
        self.node_partitions_list = list;
    }

    pub(crate) fn assign_partitions_to_nodes(
        &mut self,
        cluster: &Arc<Cluster>,
        namespace: &str,
    ) -> Result<()> {
        // A cursor that says done has nothing left to read, with a limit of
        // records or without one: the query is refused before a node is
        // asked, with the error the Java client throws for a page that
        // finds no partition to ask. (Without a limit the Java client asks
        // every partition again, each from its end, for an empty result.)
        if self.iteration == 1 && self.shared.partition_filter.done() {
            return Err(Error::invalid_node(
                "No nodes were assigned: the cursor is done, every partition was read to its end",
            ));
        }

        // One snapshot of the partition map for the whole round, and the
        // namespace looked up once, on the first partition that needs a node:
        // a round with nothing to (re)query still answers "No nodes were
        // assigned" rather than a namespace error. Every partition then costs
        // one lock on its own status and a borrowed lookup in the table; the
        // node is cloned only when it gets a `NodePartitions`. Before this, a
        // 4096-partition round took the status lock four times per partition
        // and cloned and dropped the node twice, four atomics on a counter
        // every in-flight query shares, which was most of a small query's CPU.
        let pmap = cluster.partition_map.load();

        // The first round of a query over every partition, sent to masters,
        // divides the same way for every query until the partition map
        // changes: with no status to consult, the assignment depends on the
        // snapshot alone. Such a round takes the division worked out by an
        // earlier query from this same snapshot instead of walking 4,096
        // partitions again, which is most of what a small query costs.
        let plannable = std::mem::take(&mut self.untouched)
            && self.iteration == 1
            && self.node_filter.is_none()
            && self.shared.partition_begin == 0
            && self.shared.partitions.len() == node::PARTITIONS
            && matches!(self.replica, Replica::Master | Replica::Sequence);
        if plannable {
            if let Some(plan) = cluster.full_range_plan(&pmap, namespace) {
                let list = plan
                    .iter()
                    .map(|(node, parts)| {
                        let mut np = NodePartitions::new(
                            Arc::clone(node),
                            0,
                            Arc::clone(&self.shared.partitions),
                            self.shared.partition_begin,
                        );
                        np.parts_full.clone_from(parts);
                        np
                    })
                    .collect();
                return self.install_round(list);
            }
        }

        // A plan holds only assignments to a partition's master.
        let mut all_masters = true;
        let mut table: Option<&Partitions> = None;

        self.assign_partitions(namespace, |partition| {
            let table = if let Some(table) = table {
                table
            } else {
                let found = partition.table(&pmap)?;
                table = Some(found);
                found
            };
            let node = partition.get_node_in(cluster, table)?;
            all_masters &= partition.sequence == 0;
            Ok(node)
        })?;

        if plannable && all_masters {
            let plan = self
                .node_partitions_list
                .iter()
                .map(|np| (Arc::clone(&np.node), np.parts_full.clone()))
                .collect();
            cluster.keep_full_range_plan(&pmap, namespace, plan);
        }
        Ok(())
    }

    /// Plans a round: files each partition that is due under the node
    /// `route` picks for it. `route` is the partition map, taken as a
    /// function so the planning can be tested without a cluster.
    fn assign_partitions<'t>(
        &mut self,
        namespace: &str,
        mut route: impl FnMut(&mut Partition<'_>) -> Result<NodeRef<'t>>,
    ) -> Result<()> {
        let mut list = Vec::<NodePartitions>::with_capacity(self.node_capacity);
        let partitions = Arc::clone(&self.shared.partitions);
        let partition_begin = self.shared.partition_begin;

        // The first round takes every partition the cursor has left to do.
        // A later round takes only the partitions marked for it: those of a
        // node whose stream failed, and those a node could not serve. The
        // rest were answered and are left alone. (Every round used to take
        // every partition, so one failed node, or one partition unavailable
        // during a migration, ran the whole query again on every node.)
        let first = self.iteration == 1;
        let retry =
            self.shared.partition_filter.retry.load(Ordering::Relaxed) && self.iteration == 1;

        let mut partition = Partition::new(namespace, 0);
        partition.replica = self.replica;

        for (offset, slot) in partitions.iter().enumerate() {
            // An empty slot is a fresh partition: retry pending, no cursor,
            // nothing to lock, and never marked for another round. A query
            // over all partitions that returns few records walks 4,096 of
            // these and locks only the filled ones.
            let mut status = slot.get().map(parking_lot::Mutex::lock);
            let due = if first {
                retry || status.as_ref().is_none_or(|status| status.retry)
            } else {
                status.as_ref().is_some_and(|status| status.rerun)
            };
            if !due {
                continue;
            }

            // Start from where the last round left this partition: a
            // partition whose node failed, or could not serve it, carries the
            // next replica's sequence and the node not to go back to. Without
            // these every round asked the first replica again, and a node
            // that had stopped answering was retried until the tender dropped
            // it, however many replicas stood ready. A partition with no
            // status, or one never marked, starts at the first replica.
            partition.partition_id = partition_begin + offset;
            (partition.sequence, partition.prev_node) = status
                .as_ref()
                .map_or((0, None), |status| status.route());
            let node = route(&mut partition)?;
            let sequence = partition.sequence;

            // Use node name to check for single node equality because
            // partition map may be in transitional state between
            // the old and new node with the same name.
            if let Some(node_filter) = self.node_filter.as_ref() {
                if node_filter.name() != node.as_arc().name() {
                    continue;
                }
            }

            // The partition is being (re)queried: open a new delivery
            // round so stale entries stop moving its cursor. The request
            // resumes after the last record queued, when there is one. An
            // empty slot has had no round, so its epoch and cursor are
            // already what a new round would set.
            let has_digest = status.as_mut().is_some_and(|status| {
                status.rerun = false;
                // A partition that gave records in this run goes on
                // numbering them: the request resumes after the last one
                // queued, so the records of the rounds follow each other
                // without a gap, and one that the caller takes after this
                // round began still moves the cursor. (Each round used to
                // start the numbers again and ignore the records of the
                // round before, so the cursor fell behind what the caller
                // had taken, and a query from it gave those records again.)
                if status.pushed.is_none() {
                    status.begin_delivery_round();
                }
                status.resume_position().0.is_some()
            });
            drop(status);

            let index = offset as u16;
            if let Some(np) = Self::find_node(&mut list, node.as_arc()) {
                np.add_partition(index, has_digest);
                np.set_sequence(index, sequence);
            } else {
                // If the partition map is in a transitional state, multiple
                // nodePartitions instances (each with different partitions)
                // may be created for a single node.
                let mut np = NodePartitions::new(
                    Arc::clone(node.as_arc()),
                    self.partitions_capacity,
                    Arc::clone(&partitions),
                    partition_begin,
                );
                np.add_partition(index, has_digest);
                np.set_sequence(index, sequence);
                list.push(np);
            }
        }

        self.install_round(list)
    }

    /// Takes a round's per-node sets and divides the record budget among them.
    fn install_round(&mut self, mut list: Vec<NodePartitions>) -> Result<()> {
        let node_size = list.len();
        if node_size == 0 {
            // As the Java client: an invalid node, with its text.
            return Err(Error::invalid_node("No nodes were assigned"));
        }

        // Set global retry to true because scan/query may terminate early and all partitions
        // will need to be retried if the PartitionFilter instance is reused in a new scan/query.
        // Global retry will be set to false if the scan/query completes normally and max_records
        // is specified.
        self.shared
            .partition_filter
            .retry
            .store(true, Ordering::Relaxed);

        self.shared.record_count.store(0, Ordering::Relaxed);

        // Distribute max_records across nodes. With fewer records than
        // nodes each node is asked for one, and the excess is filtered out
        // as the records come from the servers.
        let max_records = self.shared.max_records.load(Ordering::Relaxed);
        if max_records > 0 {
            for (i, np) in list.iter_mut().enumerate() {
                np.record_max = round_rules::share(max_records, node_size as u64, i as u64);
            }
        }

        self.node_partitions_list = list;
        Ok(())
    }

    /// By identity, not name (which is what `Node`'s `PartialEq` compares):
    /// during a map transition two `Node` objects can carry the same name,
    /// and each must keep its own `NodePartitions`, as the Java client's
    /// `findNode` does. Identity is also a pointer compare where a name is a
    /// string compare, once per partition.
    fn find_node<'a>(
        list: &'a mut [NodePartitions],
        node: &Arc<Node>,
    ) -> Option<&'a mut NodePartitions> {
        list.iter_mut().find(|np| Arc::ptr_eq(&np.node, node))
    }

    /// Records a node stream's failure that another round may get past.
    pub(crate) fn add_error(&mut self, error: Error) {
        self.errors.push(error);
    }

    /// The error of a query that ran out of rounds or of time, built as a
    /// single-record command's is: `top` over the last node failure as its
    /// cause, the earlier failures as sub-errors, and the last failing node
    /// and the number of rounds made.
    fn exhausted(&mut self, top: Error) -> Error {
        let mut errors = std::mem::take(&mut self.errors);
        let last = errors.pop();
        let node = last.as_ref().and_then(|e| e.node().map(str::to_owned));
        let rounds = u32::try_from(self.iteration).unwrap_or(u32::MAX);

        match last {
            Some(last) => last.wrap(top),
            None => top,
        }
        .with_retry_context(rounds, node.as_deref(), errors)
    }

    pub(crate) fn is_complete(
        &mut self,
        policy: impl StreamPolicy,
        timed_out: bool,
        faulted: bool,
    ) -> Result<bool> {
        let mut record_count: u64 = 0;
        let mut parts_unavailable = 0;

        for np in &self.node_partitions_list {
            record_count += np.record_count;
            parts_unavailable += np.parts_unavailable;
        }

        let max_records = self.shared.max_records.load(Ordering::Relaxed);

        // A round where a node stream failed or was cancelled must not
        // declare the scan done: its partitions still hold undelivered
        // records, and the cursor's `done` flag is a promise that a resume
        // has nothing left to fetch.
        let round = Round {
            clean: !timed_out && !faulted && parts_unavailable == 0,
            max_records,
            records: record_count,
            iteration: self.iteration,
            max_retries: policy.max_retries(),
        };
        let left = match round.verdict() {
            Verdict::Over(cursor) => {
                let pf = &self.shared.partition_filter;
                match cursor {
                    Cursor::Done => {
                        pf.retry.store(false, Ordering::Relaxed);
                        pf.done.store(true, Ordering::Relaxed);
                    }
                    // A round after the first runs only the partitions marked for it. When it
                    // succeeds, the nodes of the first round still need to be retried if partition
                    // state is reused in the next scan/query command.
                    // Force retry on all node partitions.
                    Cursor::AskAll => {
                        pf.retry.store(true, Ordering::Relaxed);
                        pf.done.store(false, Ordering::Relaxed);
                    }
                    // Server version >= 6.0 will return all records for each node up to
                    // that node's max. If node's record count reached max, there still
                    // may be records available for that node.
                    Cursor::ByNode => {
                        let mut done = true;

                        for np in &self.node_partitions_list {
                            if np.record_count + np.disallowed_count >= np.record_max {
                                Self::mark_retry(np);
                                done = false;
                            } else {
                                Self::mark_read(np);
                            }
                        }

                        pf.retry.store(false, Ordering::Relaxed);
                        pf.done.store(done, Ordering::Relaxed);
                    }
                }
                return Ok(true);
            }
            Verdict::Filled => return Ok(true),
            // (A limit of 0 was skipped once, which made 0 the one setting
            // with no limit: a query with no total timeout then retried for
            // ever.)
            Verdict::OutOfRounds => {
                return Err(self.exhausted(Error::max_retries_exceeded(format!(
                    "Max retries exceeded: {}",
                    policy.max_retries()
                ))));
            }
            Verdict::Another { max_records } => max_records,
        };

        if let Some(deadline) = self.deadline {
            // Check for total timeout.
            if Instant::now()
                + self
                    .sleep_between_retries
                    .unwrap_or(Duration::from_millis(0))
                > deadline
            {
                return Err(self.exhausted(Error::timeout("Scan/Query timed out")));
            }

            let total_timeout = u64::from(policy.total_timeout());
            if deadline < Instant::now() + Duration::from_millis(total_timeout) {
                let remaining = (deadline - Instant::now()).as_millis() as u32;
                self.shared
                    .total_timeout
                    .store(remaining, Ordering::Relaxed);

                if self.shared.socket_timeout.load(Ordering::Relaxed) > remaining {
                    self.shared
                        .socket_timeout
                        .store(remaining, Ordering::Relaxed);
                }
            }
        }

        // Prepare for next iteration.
        if max_records > 0 {
            self.shared.max_records.store(left, Ordering::Relaxed);
        }

        self.iteration += 1;
        Ok(false)
    }

    /// Sends every partition of a node whose stream failed to the next
    /// replica in the next round (Java's `markRetrySequence`). The node may
    /// have stopped answering while the partition map still names it: asking
    /// it again spends a round on the same dead socket.
    pub(crate) fn mark_retry_sequence(node_partitions: &NodePartitions) {
        for &index in node_partitions
            .parts_full
            .iter()
            .chain(&node_partitions.parts_partial)
        {
            node_partitions
                .status(index)
                .retry_on_next_replica(node_partitions.sequence(index), &node_partitions.node);
        }
    }

    /// Marks every partition of a node whose stream was cut short to be
    /// asked for again, of the same replica, should this run make another
    /// round.
    pub(crate) fn mark_rerun(node_partitions: &NodePartitions) {
        for &index in node_partitions
            .parts_full
            .iter()
            .chain(&node_partitions.parts_partial)
        {
            node_partitions.status(index).rerun = true;
        }
    }

    /// The partitions of a node that returned fewer records than it might
    /// are read to their end: the next page does not ask for them. (The Java
    /// client clears the mark of a partition as it assigns it. Here a
    /// partition that was never marked has no status at all, so the mark is
    /// cleared where it comes to matter, at the end of a page.)
    fn mark_read(node_partitions: &NodePartitions) {
        for &index in node_partitions
            .parts_full
            .iter()
            .chain(&node_partitions.parts_partial)
        {
            node_partitions.status(index).retry = false;
        }
    }

    fn mark_retry(node_partitions: &NodePartitions) {
        // Mark retry for same replica. An empty slot already reads as retry.
        for &index in node_partitions
            .parts_full
            .iter()
            .chain(&node_partitions.parts_partial)
        {
            if let Some(entry) = node_partitions.entry(index) {
                entry.lock().retry = true;
            }
        }
    }

    /// A round could not be given to the nodes. In the first round nothing
    /// was asked, so the cursor is left as the caller gave it: a query from
    /// it fails the same way again, and a cursor that says done still says
    /// so. (Marked for retry, a cursor that was done asked every partition
    /// on the next call and gave an empty page with no error.) In a later
    /// round records were given, and the cursor is marked as for any error.
    pub(crate) fn round_not_assigned(&self) {
        if self.iteration > 1 {
            self.partition_error();
        }
    }

    pub(crate) fn partition_error(&self) {
        // Mark all partitions for retry on fatal errors.
        self.shared
            .partition_filter
            .retry
            .store(true, Ordering::Relaxed);
    }

    /// Builds the partition slot array: one allocation of empty slots for
    /// the whole range, shared by `Arc` and indexed by offset from
    /// `partition_begin`. Only a seed digest fills a slot here, the first.
    pub(crate) fn init_partitions(
        partition_begin: usize,
        partition_count: usize,
        digest: Option<[u8; 20]>,
    ) -> Arc<Vec<PartitionSlot>> {
        let parts_all: Vec<PartitionSlot> =
            (0..partition_count).map(|_| PartitionSlot::new()).collect();

        if digest.is_some() {
            if let Some(first) = parts_all.first() {
                first.get_or_init(partition_begin).lock().set_digest(digest);
            }
        }

        Arc::new(parts_all)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueryPolicy;

    /// The records of a partition are numbered through a run. Past the
    /// 4,294,967,295th the numbers go on, and the cursor with them.
    #[test]
    fn the_records_of_a_partition_are_numbered_past_32_bits() {
        let tracker = PartitionTracker::new(&QueryPolicy::default(), PartitionFilter::all(), &[])
            .expect("tracker");
        let shared = tracker.shared();
        let digest = |n: u8| [n; 20];

        shared.stamp_delivery(7, digest(0), None).expect("in range");
        {
            let mut ps = shared.partitions[7].get().expect("stamped").lock();
            ps.delivered = 0xFFFF_FFFF;
            ps.consumed = 0xFFFF_FFFF;
        }
        let first = shared.stamp_delivery(7, digest(1), None);
        let second = shared.stamp_delivery(7, digest(2), None);
        assert_ne!(first, second);
        shared.commit_cursor(7, digest(1), None, first);
        shared.commit_cursor(7, digest(2), None, second);
        assert_eq!(shared.partitions[7].get().expect("stamped").lock().digest, Some(digest(2)));
    }

    /// A random replica is refused before any partition is assigned, as the
    /// Java and C trackers do; every other replica builds a tracker.
    #[test]
    fn a_random_replica_is_an_invalid_argument_up_front() {
        use crate::policy::QueryPolicy;

        let random = QueryPolicy {
            base_policy: crate::policy::BasePolicy {
                replica: Replica::Random,
                ..Default::default()
            },
            ..Default::default()
        };
        let err = PartitionTracker::new(&random, PartitionFilter::all(), &[]).unwrap_err();
        assert!(matches!(err.kind(), crate::ErrorKind::InvalidArgument));
        assert!(err.to_string().contains("Invalid replica: Random"), "{err}");

        for replica in [
            Replica::Sequence,
            Replica::Master,
            Replica::MasterProles,
            Replica::PreferRack,
        ] {
            let policy = QueryPolicy {
                base_policy: crate::policy::BasePolicy {
                    replica,
                    ..Default::default()
                },
                ..Default::default()
            };
            assert!(
                PartitionTracker::new(&policy, PartitionFilter::all(), &[]).is_ok(),
                "{replica:?}"
            );
        }
    }

    /// A tracker over all partitions with this retry budget and no deadline.
    fn tracker_with(max_retries: usize) -> (PartitionTracker, QueryPolicy) {
        let mut policy = QueryPolicy::default();
        policy.base_policy.max_retries = max_retries;
        policy.base_policy.total_timeout = 0;
        let tracker = PartitionTracker::new(&policy, PartitionFilter::all(), &[]).unwrap();
        (tracker, policy)
    }

    #[test]
    fn running_out_of_rounds_reports_every_node_failure() {
        let (mut tracker, policy) = tracker_with(2);
        let failure = |node: &str| Error::timeout("socket timeout").with_node(node);

        // Three rounds, each ending on a node timeout: the first two leave a
        // round to try, the third does not.
        tracker.add_error(failure("A 10.0.0.1:3000"));
        assert!(matches!(tracker.is_complete(&policy, true, false), Ok(false)));
        tracker.add_error(failure("A 10.0.0.1:3000"));
        assert!(matches!(tracker.is_complete(&policy, true, false), Ok(false)));
        tracker.add_error(failure("B 10.0.0.2:3000"));
        let err = tracker.is_complete(&policy, true, false).unwrap_err();

        assert_eq!(
            err.client_result_code(),
            Some(crate::ClientResultCode::MaxRetriesExceeded),
            "{err}"
        );
        assert_eq!(err.result_code(), -11, "{err}");
        assert_eq!(err.iteration(), Some(3), "three rounds were made: {err}");
        assert_eq!(err.node(), Some("B 10.0.0.2:3000"), "the last node to fail: {err}");
        assert_eq!(err.sub_errors().len(), 2, "the earlier rounds' failures: {err}");

        let cause = err.cause().expect("the last failure is the cause");
        assert!(matches!(cause.kind(), crate::ErrorKind::Timeout), "{cause}");
        assert_eq!(cause.result_code(), 9, "{cause}");
        assert!(err.to_string().contains("Max retries exceeded: 2"), "{err}");
    }

    #[test]
    fn no_retries_is_one_round() {
        let (mut tracker, policy) = tracker_with(0);

        tracker.add_error(Error::timeout("socket timeout").with_node("A 10.0.0.1:3000"));
        let err = tracker
            .is_complete(&policy, true, false)
            .expect_err("max_retries = 0 ends the query after its first round");

        assert_eq!(
            err.client_result_code(),
            Some(crate::ClientResultCode::MaxRetriesExceeded),
            "{err}"
        );
        assert_eq!(err.iteration(), Some(1), "{err}");
        assert!(err.sub_errors().is_empty(), "one round, one failure, the cause: {err}");

        // A round that completes is not a retry: nothing to refuse.
        let (mut tracker, policy) = tracker_with(0);
        assert!(matches!(tracker.is_complete(&policy, false, false), Ok(true)));
    }

    #[test]
    fn running_out_of_time_reports_the_node_failures_too() {
        let mut policy = QueryPolicy::default();
        policy.base_policy.total_timeout = 1;
        let mut tracker = PartitionTracker::new(&policy, PartitionFilter::all(), &[]).unwrap();

        std::thread::sleep(Duration::from_millis(5));
        tracker.add_error(Error::connection("refused").with_node("A 10.0.0.1:3000"));
        let err = tracker.is_complete(&policy, true, false).unwrap_err();

        assert!(matches!(err.kind(), crate::ErrorKind::Timeout), "{err}");
        assert_eq!(err.result_code(), 9, "the clock ran out, not the budget: {err}");
        assert_eq!(err.node(), Some("A 10.0.0.1:3000"), "{err}");
        assert_eq!(err.iteration(), Some(1), "{err}");
        let cause = err.cause().expect("the node failure is the cause");
        assert!(matches!(cause.kind(), crate::ErrorKind::Connection), "{cause}");
    }

    /// A node whose stream failed hands its partitions to the next replica:
    /// each is marked for retry with the sequence after the one it was
    /// routed with, and the node it failed on.
    #[test]
    fn a_failed_nodes_partitions_go_to_the_next_replica() {
        let a = Arc::new(Node::test_node("A"));
        let parts = PartitionTracker::init_partitions(0, 8, None);
        let mut np = NodePartitions::new(Arc::clone(&a), 8, Arc::clone(&parts), 0);

        // Partition 2 came here as the first replica, partition 5 as the
        // second (its first was not active when the round was planned).
        np.add_partition(2, false);
        np.set_sequence(2, 0);
        np.add_partition(5, false);
        np.set_sequence(5, 1);
        assert!(np.sequences == vec![(5, 1)], "only a sequence past the first is kept");

        PartitionTracker::mark_retry_sequence(&np);

        for (index, next) in [(2usize, 1usize), (5, 2)] {
            let status = parts[index].get().expect("a failed partition has a status").lock();
            let (sequence, prev) = status.route();
            assert!(status.retry, "partition {index}");
            assert_eq!(sequence, next, "partition {index}");
            assert!(prev.is_some_and(|prev| Arc::ptr_eq(&prev, &a)), "partition {index}");
        }
        assert!(parts[3].get().is_none(), "a partition of no failed node is untouched");

        // The next round's routing, as the assignment does it: from the
        // status when there is one, else from the first replica.
        let b = Arc::new(Node::test_node("B"));
        let mut nodes = vec![(0u32, Some(Arc::clone(&a))); node::PARTITIONS];
        nodes.extend(vec![(0u32, Some(Arc::clone(&b))); node::PARTITIONS]);
        let table = Partitions {
            nodes,
            replicas: 2,
            sc_mode: false,
        };
        let pick = |partition_id: usize| {
            let mut partition = Partition::new("ns", partition_id);
            partition.replica = Replica::Sequence;
            (partition.sequence, partition.prev_node) = parts[partition_id]
                .get()
                .map_or((0, None), |status| status.lock().route());
            Arc::clone(partition.sequence_node_in(&table).unwrap())
        };

        assert!(Arc::ptr_eq(&pick(2), &b), "the failed node's partition asks the other replica");
        assert!(Arc::ptr_eq(&pick(3), &a), "an unmarked partition still asks the first");
        assert!(Arc::ptr_eq(&pick(5), &a), "past the last replica the sequence wraps");
    }

    /// A round after the first plans only the partitions marked for it. Two
    /// nodes share sixteen partitions; one node's stream fails. The second
    /// round holds that node's eight partitions and nothing else, sent to
    /// the node that answered. (It held all sixteen, on both nodes.)
    #[test]
    fn a_retry_round_plans_only_the_failed_partitions() {
        let mut policy = QueryPolicy::default();
        policy.base_policy.total_timeout = 0;
        let mut tracker =
            PartitionTracker::new(&policy, PartitionFilter::by_range(0, 16), &[]).unwrap();

        // A is the first replica of the even partitions and the second of
        // the odd ones; B the other way round.
        let (a, b) = (Arc::new(Node::test_node("A")), Arc::new(Node::test_node("B")));
        let owner = |replica: usize, id: usize| {
            Some(Arc::clone(if (replica + id) % 2 == 0 { &a } else { &b }))
        };
        let table = Partitions {
            nodes: (0..2)
                .flat_map(|replica| (0..node::PARTITIONS).map(move |id| (replica, id)))
                .map(|(replica, id)| (0u32, owner(replica, id)))
                .collect(),
            replicas: 2,
            sc_mode: false,
        };
        let plan = |tracker: &mut PartitionTracker| {
            tracker
                .assign_partitions("ns", |partition| {
                    partition.sequence_node_in(&table).map(NodeRef::Borrowed)
                })
                .unwrap();
            tracker.take_node_partitions()
        };
        let ids = |np: &NodePartitions| {
            let mut ids: Vec<u16> = np.parts_full.iter().chain(&np.parts_partial).copied().collect();
            ids.sort_unstable();
            ids
        };
        let evens: Vec<u16> = (0..16).filter(|id| id % 2 == 0).collect();
        let odds: Vec<u16> = (0..16).filter(|id| id % 2 == 1).collect();

        // Round one: each node gets the partitions it is the first replica of.
        let list = plan(&mut tracker);
        assert_eq!(list.len(), 2);
        for np in &list {
            let want = if Arc::ptr_eq(&np.node, &a) { &evens } else { &odds };
            assert_eq!(&ids(np), want);
        }

        // B's stream times out; A's completes.
        let failed = list.iter().find(|np| Arc::ptr_eq(&np.node, &b)).unwrap();
        PartitionTracker::mark_retry_sequence(failed);
        tracker.add_error(Error::timeout("socket timeout").with_node("B"));
        tracker.restore_node_partitions(list);
        assert!(matches!(tracker.is_complete(&policy, true, false), Ok(false)));

        // Round two: B's partitions only, asked of A, their other replica.
        let list = plan(&mut tracker);
        assert_eq!(list.len(), 1, "the node that answered is not asked again for what it answered");
        assert!(Arc::ptr_eq(&list[0].node, &a), "the failed node's partitions go to the other replica");
        assert_eq!(ids(&list[0]), odds);

        // That round completes, and the query with it.
        tracker.restore_node_partitions(list);
        assert!(matches!(tracker.is_complete(&policy, false, false), Ok(true)));
    }

    /// A partition the server could not serve moves on the same way.
    #[test]
    fn an_unavailable_partition_goes_to_the_next_replica() {
        let (tracker, _) = tracker_with(5);
        let shared = tracker.shared();
        let a = Arc::new(Node::test_node("A"));
        let mut np = NodePartitions::new(
            Arc::clone(&a),
            node::PARTITIONS,
            Arc::clone(&shared.partitions),
            0,
        );
        np.add_partition(7, false);
        np.set_sequence(7, 0);

        shared.partition_unavailable(&mut np, 7);

        assert_eq!(np.parts_unavailable, 1);
        let status = shared.partitions[7].get().expect("a status to carry the sequence").lock();
        let (sequence, prev) = status.route();
        assert!(status.retry);
        assert_eq!(sequence, 1, "it never advanced: the sequence was an empty option");
        assert!(prev.is_some_and(|prev| Arc::ptr_eq(&prev, &a)));
    }

    #[test]
    fn find_node_matches_by_identity_not_name() {
        let a = Arc::new(Node::test_node("same-name"));
        let b = Arc::new(Node::test_node("same-name"));
        let parts = PartitionTracker::init_partitions(0, 4, None);
        let mut list = vec![NodePartitions::new(Arc::clone(&a), 4, Arc::clone(&parts), 0)];

        assert!(PartitionTracker::find_node(&mut list, &a).is_some());
        assert!(
            PartitionTracker::find_node(&mut list, &b).is_none(),
            "another Node object with the same name is another node during a map transition"
        );
    }

    #[test]
    fn partition_id_is_the_offset_from_the_range_start() {
        let node = Arc::new(Node::test_node("n"));
        let parts = PartitionTracker::init_partitions(100, 8, Some([7; 20]));
        let mut np = NodePartitions::new(node, 8, Arc::clone(&parts), 100);

        let has_digest = |i: usize| parts[i].get().is_some_and(|p| p.lock().digest.is_some());
        np.add_partition(0, has_digest(0));
        np.add_partition(3, has_digest(3));
        assert!(parts[3].get().is_none(), "no seed digest, no status");

        assert_eq!(np.partition_id(0), 100);
        assert_eq!(np.partition_id(3), 103);
        assert_eq!(np.parts_partial, vec![0], "the digest carried over on the first partition");
        assert_eq!(np.parts_full, vec![3]);
    }

    // Not a test: the client-side fixed cost of a full-range query's
    // partition state, with no cluster and no server. Builds the range,
    // walks it as the assignment does for a fresh round, and frees it.
    #[test]
    #[ignore = "timing probe, prints numbers"]
    fn setup_cost_of_a_full_range() {
        use aerospike_rt::time::Instant;
        const ROUNDS: usize = 2000;

        let t0 = Instant::now();
        for _ in 0..ROUNDS {
            let parts = PartitionTracker::init_partitions(0, node::PARTITIONS, None);
            let mut full: Vec<u16> = Vec::with_capacity(node::PARTITIONS);
            for (offset, slot) in parts.iter().enumerate() {
                let wanted = slot.get().is_none_or(|entry| entry.lock().retry);
                if wanted {
                    full.push(offset as u16);
                }
            }
            std::hint::black_box(&full);
            drop(parts);
        }
        let per_query = t0.elapsed().as_secs_f64() * 1e6 / ROUNDS as f64;
        println!("build + walk + free of 4096 partitions: {per_query:.1} us per query");
    }

    /// A cluster of two nodes that hold every partition of `test` between
    /// them, with no connection behind either.
    fn two_node_cluster() -> (Arc<Cluster>, [Arc<Node>; 2]) {
        let cluster = Cluster::new_unconnected(crate::ClientPolicy::default());
        let nodes = [Arc::new(Node::test_node("A")), Arc::new(Node::test_node("B"))];
        (cluster, nodes)
    }

    /// Publishes a partition map in which `master_of` picks each partition's
    /// master and the other node is its replica.
    fn publish(cluster: &Cluster, nodes: &[Arc<Node>; 2], master_of: impl Fn(usize) -> usize) {
        let mut table = vec![(0, None); 2 * node::PARTITIONS];
        for id in 0..node::PARTITIONS {
            let master = master_of(id);
            table[id] = (0, Some(Arc::clone(&nodes[master])));
            table[node::PARTITIONS + id] = (0, Some(Arc::clone(&nodes[1 - master])));
        }
        let partitions = Partitions {
            nodes: table,
            replicas: 2,
            sc_mode: false,
        };
        cluster.partition_map.store(Arc::new(std::collections::HashMap::from([(
            "test".to_string(),
            partitions,
        )])));
    }

    /// Assigns the first round of a query over `filter` and returns each
    /// node's name with the partitions it was given.
    fn first_round(cluster: &Arc<Cluster>, filter: PartitionFilter) -> Vec<(String, Vec<u16>)> {
        let policy = QueryPolicy::default();
        let mut tracker = PartitionTracker::new(&policy, filter, &[]).unwrap();
        tracker.assign_partitions_to_nodes(cluster, "test").unwrap();
        tracker
            .node_partitions_list
            .iter()
            .map(|np| (np.node.name().to_string(), np.parts_full.clone()))
            .collect()
    }

    fn kept_plan(cluster: &Arc<Cluster>) -> bool {
        cluster
            .full_range_plan(&cluster.partition_map.load(), "test")
            .is_some()
    }

    #[test]
    fn a_full_range_round_reuses_the_division_of_its_partition_map() {
        let (cluster, nodes) = two_node_cluster();
        publish(&cluster, &nodes, |id| id % 2);

        assert!(!kept_plan(&cluster));
        let walked = first_round(&cluster, PartitionFilter::all());
        assert!(kept_plan(&cluster));
        let reused = first_round(&cluster, PartitionFilter::all());

        assert_eq!(walked, reused);
        assert_eq!(walked.len(), 2);
        assert_eq!(walked[0].0, "A");
        assert_eq!(walked[0].1.len(), node::PARTITIONS / 2);
        assert!(walked[0].1.iter().all(|id| id % 2 == 0));
        assert!(walked[1].1.iter().all(|id| id % 2 == 1));
    }

    #[test]
    fn a_new_partition_map_is_never_answered_from_the_old_division() {
        let (cluster, nodes) = two_node_cluster();
        publish(&cluster, &nodes, |id| id % 2);
        first_round(&cluster, PartitionFilter::all());
        assert!(kept_plan(&cluster));

        // Every partition changes master.
        publish(&cluster, &nodes, |id| 1 - id % 2);
        assert!(!kept_plan(&cluster));
        let after = first_round(&cluster, PartitionFilter::all());

        let of = |name: &str| &after.iter().find(|(node, _)| node == name).unwrap().1;
        assert!(of("A").iter().all(|id| id % 2 == 1));
        assert!(of("B").iter().all(|id| id % 2 == 0));
        assert_eq!(of("A").len() + of("B").len(), node::PARTITIONS);
    }

    #[test]
    fn a_node_that_went_inactive_is_routed_around_at_once() {
        let (cluster, nodes) = two_node_cluster();
        publish(&cluster, &nodes, |id| id % 2);
        first_round(&cluster, PartitionFilter::all());
        assert!(kept_plan(&cluster));

        // The partition map still names A; the node itself is gone.
        nodes[0].close();
        assert!(!kept_plan(&cluster));
        let after = first_round(&cluster, PartitionFilter::all());

        assert_eq!(after.len(), 1);
        assert_eq!(after[0].0, "B");
        assert_eq!(after[0].1.len(), node::PARTITIONS);
        assert!(
            !kept_plan(&cluster),
            "a division that fell back to replicas is not kept"
        );
    }

    #[test]
    fn a_partial_range_is_walked_and_keeps_no_division() {
        let (cluster, nodes) = two_node_cluster();
        publish(&cluster, &nodes, |id| id % 2);

        let round = first_round(&cluster, PartitionFilter::by_range(0, 16));

        assert_eq!(round.iter().map(|(_, parts)| parts.len()).sum::<usize>(), 16);
        assert!(!kept_plan(&cluster));
    }
}
