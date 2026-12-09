// Copyright 2015-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::IndexMap;
use aerospike_rt::time::Instant;
use indexmap::map::Entry::{Occupied, Vacant};
use std::io::Read;
use std::sync::Arc;

use flate2::read::ZlibDecoder;

use crate::batch::row_rules::{self, Carry, Message, Place};
use crate::batch::BatchOperation;
use crate::batch::BatchRecordIndex;
use crate::cluster::partition::Partition;
use crate::cluster::{Cluster, Node};
use crate::commands::error_rules::{self, Answer};
use crate::commands::retry_rules::{self, Budget, Left, Next, Stop};
use crate::commands::StreamCommand;
use crate::commands::{self, buffer};
use crate::errors::{Error, ErrorKind, Result};
use crate::net::{BufferedConn, Connection};
use crate::policy::{BatchPolicy, Policy, Replica};
use crate::{value, Record, ResultCode, Value};
use aerospike_rt::sleep;
use aerospike_rt::time::Duration;

/// One parsed row of a batch response.
#[allow(clippy::large_enum_variant)] // transient parse result; boxing the row costs an allocation per record
enum RowParse {
    /// The end marker: no more rows in this response.
    End,
    /// A row with its record, or a per-row outcome the server explains in the
    /// record header itself (`KEY_NOT_FOUND`, `FILTERED_OUT`, a UDF failure).
    Record(BatchRecordIndex),
    /// A row the server rejected. It lands on that row's `BatchRecord`.
    /// `last`: it is the last message of the answer and names no row, the
    /// server rejected the batch.
    Error {
        index: u32,
        rc: ResultCode,
        last: bool,
        detail: Option<Box<crate::ServerErrorDetail>>,
    },
}

/// A batch operation paired with the index it had in the caller's input.
type IndexedOp = (BatchOperation, usize);

/// A batch split into contiguous per-node slices: the reordered `(op, index)`
/// pairs, plus one `(node, range)` for every command that has to be sent.
type NodeGroups = (Vec<IndexedOp>, Vec<(Arc<Node>, std::ops::Range<usize>)>);

/// The writes of a transaction that a batch command has sent and that have
/// no outcome the command has handed on yet. A command that runs to its end
/// tells the transaction itself which of them are in doubt, and empties
/// this. A command whose future is dropped before that cannot, so this tells
/// the transaction of all of them: nobody else will, and a write the commit
/// or the abort does not know of is left as it is.
struct OnTheWire {
    txn: Option<Arc<crate::txn::Txn>>,
    keys: Vec<crate::Key>,
}

impl OnTheWire {
    /// The command is over, or has its rows back.
    fn over(&mut self) {
        self.keys.clear();
    }
}

impl Drop for OnTheWire {
    fn drop(&mut self) {
        if let Some(txn) = &self.txn {
            for key in &self.keys {
                txn.on_write_in_doubt(key);
            }
        }
    }
}

pub struct BatchOperateCommand {
    policy: BatchPolicy,
    pub node: Arc<Node>,
    pub batch_ops: Vec<(BatchOperation, usize)>,
    /// Set when the command failed after per-key processing began (retries
    /// exhausted, deadline elapsed, unrecoverable request error). The command
    /// still returns `Ok(self)` so `batch_ops` — carrying every per-key
    /// outcome and in-doubt mark — survives for the executor to stamp and
    /// hand back to the caller's rows.
    pub(crate) terminal_error: Option<Error>,
    /// Request buffers that reached the wire so far. Lives on the command,
    /// not the loop, so the whole-command deadline can mark the rows with the
    /// same in-doubt rule as every other terminal failure.
    commands_sent: u32,
    /// The writes of a transaction this command has sent, for the case that
    /// its future is dropped.
    on_the_wire: OnTheWire,
    /// The tries made so far and what the last one failed with, each try's
    /// failure chained on the one before. On the command for the same
    /// reason: when the whole-command deadline ends the loop from outside,
    /// the error still says how many tries were made and why they failed.
    tries: u32,
    last_err: Option<Error>,
    /// `batch_foreach`'s per-row hook, fired as each row's result lands.
    hook: Option<Arc<crate::batch::BatchHook>>,
}

impl BatchOperateCommand {
    pub const fn new(
        policy: BatchPolicy,
        node: Arc<Node>,
        batch_ops: Vec<(BatchOperation, usize)>,
    ) -> BatchOperateCommand {
        BatchOperateCommand {
            policy,
            node,
            batch_ops,
            terminal_error: None,
            commands_sent: 0,
            on_the_wire: OnTheWire { txn: None, keys: Vec::new() },
            tries: 0,
            last_err: None,
            hook: None,
        }
    }

    pub(crate) fn with_hook(mut self, hook: Option<Arc<crate::batch::BatchHook>>) -> Self {
        self.hook = hook;
        self
    }

    #[allow(clippy::option_if_let_else)]
    pub async fn execute(mut self, cluster: Arc<Cluster>) -> Result<Self> {
        // An aborted or cancelled batch_foreach: don't start work nobody
        // wants; the rows come back untouched for the final sweep.
        if self.hook.as_ref().is_some_and(|h| !h.is_active()) {
            return Ok(self);
        }
        if self.policy.total_timeout() > 0 {
            let total_ms = u64::from(self.policy.total_timeout());
            let res = aerospike_rt::timeout(
                Duration::from_millis(total_ms),
                self.execute_command(cluster.clone()),
            )
            .await;
            // The rows are back with the command: what is in doubt is said
            // below and by the loop, row by row.
            self.on_the_wire.over();
            if let Ok(res) = res {
                res?;
            } else {
                // The whole-command deadline elapsed before the inner loop
                // returned. The in-loop deadline check is mutually
                // exclusive with this path, so there's no double count.
                // The rows are still ours: stamp them exactly as any other
                // terminal failure does, and hand them back. Returning
                // `Err` here used to drop every row of the group.
                cluster.incr_total_timeout_exceeded();
                let is_write = self.is_write();
                let commands_sent = self.commands_sent;
                let node_addr = self.node.to_string();
                let last_err = self.last_err.take();
                // Cut off in the middle of a try, the last request has no
                // answer; between tries, the last try's failure is the answer.
                let last = Answer::Nothing;
                self.set_terminal_error(
                    Error::timeout(format!("Command timed out after {total_ms} ms"))
                        .chain_cause(last_err)
                        .with_retry_context(self.tries, Some(&node_addr), Vec::new()),
                    is_write,
                    commands_sent,
                    last,
                );
            }
        } else {
            let res = self.execute_command(cluster).await;
            self.on_the_wire.over();
            res?;
        }
        Ok(self)
    }

    /// Whether this batch carries any write. Drives the metrics command type
    /// and the in-doubt rule for a terminal failure (only writes can be in
    /// doubt). The op set does not change across retries.
    fn is_write(&self) -> bool {
        self.batch_ops.iter().any(|op| op.0.has_write())
    }

    /// The retry loop. Every terminal failure is recorded through
    /// [`set_terminal_error`](Self::set_terminal_error) and the function
    /// returns `Ok`, so the rows survive for the executor; an `Err` here means
    /// the command could not be prepared at all.
    pub async fn execute_command(&mut self, cluster: Arc<Cluster>) -> Result<()> {
        let node_addr = self.node.to_string();

        // set timeout outside the loop
        let deadline = self.policy.deadline();
        // The tries, the sleeps between them and the waits for a connection,
        // by the rules the single-record loop runs on (`retry_rules`): one
        // try and `max_retries` more, like Java (max_retries == 0 means a
        // single attempt, not unbounded retries), a sleep that grows by
        // `sleep_multiplier` (matching Go) and is not started when it would
        // end after the deadline.
        let mut budget = Budget::new(
            self.policy.max_retries(),
            self.policy.sleep_between_retries(),
            self.policy.sleep_multiplier(),
        );

        let is_write = self.is_write();

        // Metrics: a batch containing any write op is a BatchWrite, otherwise
        // a BatchRead. `trans_start` measures the overall command latency.
        let cmd_type = if is_write {
            crate::metrics::CommandType::BatchWrite
        } else {
            crate::metrics::CommandType::BatchRead
        };
        let trans_start = Instant::now();
        // The per-command sample decision (operational tier on AND
        // sampler-selected). One random draw per sub-batch command, taken here
        // before the first attempt (metrics.md §3.1.1); the decision is made
        // from it the first time a node is tried and reused for the whole
        // command so all of its metrics are recorded together or not at all.
        let sample_draw: u64 = rand::random();
        let mut sampled: Option<bool> = None;

        // Replica sequence offsets, advanced on every scheduled retry (Java
        // BatchCommand.prepareRetry). AP and SC namespaces track separate
        // counters because SC does not advance on client timeout under
        // Linearize.
        let mut sequence_ap: usize = 0;
        let mut sequence_sc: usize = 0;
        // Retries return to the originally selected node unless the replica
        // policy walks a sequence (Java prepareRetry returns true for
        // Master/MasterProles/Random).
        let same_node_retry =
            !matches!(self.policy.base_policy.replica, Replica::Sequence | Replica::PreferRack);

        // Execute command until successful, timed out or maximum iterations have been reached.
        loop {
            // A hook abort or a dropped batch_foreach: no further attempts.
            if self.hook.as_ref().is_some_and(|h| !h.is_active()) {
                return Ok(());
            }

            let stop = match budget.next(true, Left::now(deadline)) {
                Next::Try => None,
                Next::Retry { sleep: interval } => {
                    // With no sleep, other tasks still get the thread.
                    match interval {
                        Some(interval) => sleep(interval).await,
                        None => aerospike_rt::task::yield_now().await,
                    }
                    None
                }
                Next::Stop(stop) => Some(stop),
            };
            // A try starts unless the budget is spent or the deadline has
            // passed, during the sleep or before it.
            let stop = match stop {
                None if budget.begin(Left::now(deadline)) => None,
                None => Some(Stop::Deadline),
                stop => stop,
            };
            if let Some(stop) = stop {
                if sampled.unwrap_or(false) {
                    self.node.metrics().incr_transaction_error();
                }
                let tries = budget.tries();
                let err = if stop == Stop::Retries {
                    cluster.incr_max_retries_exceeded();
                    Error::max_retries_exceeded(format!("Timeout after {tries} tries"))
                } else {
                    cluster.incr_total_timeout_exceeded();
                    Error::timeout(format!("Command timed out after {tries} tries"))
                };
                let last_err = self.last_err.take();
                let last = last_err.as_ref().map_or(Answer::Nothing, Error::answer);
                self.set_terminal_error(
                    err.chain_cause(last_err)
                        .with_retry_context(budget.tries_u32(), Some(&node_addr), Vec::new()),
                    is_write,
                    self.commands_sent,
                    last,
                );
                return Ok(());
            }
            self.tries = budget.tries_u32();

            // A row that has its outcome is not sent again: its write would
            // be applied twice, and the answer the caller was given replaced.
            let any_settled =
                budget.tries() > 1 && self.batch_ops.iter().any(|(op, _)| op.has_outcome());
            let carry = row_rules::carry(budget.tries() == 1, same_node_retry, any_settled);
            // From the first try on, a caller that drops the batch leaves
            // the writes of a transaction in doubt.
            if self.on_the_wire.keys.is_empty() {
                if let Some(txn) = &self.policy.base_policy.txn {
                    self.on_the_wire = OnTheWire {
                        txn: Some(txn.clone()),
                        keys: self
                            .batch_ops
                            .iter()
                            .filter(|(op, _)| op.has_write() && !op.has_outcome())
                            .map(|(op, _)| op.key().clone())
                            .collect(),
                    };
                }
            }
            let retry_err = if carry == Carry::Whole {
                // First attempt, and every retry for non-sequence replicas
                // that has no answered row to leave out: the whole group
                // goes to the originally selected node.
                match Self::request_group(
                    &mut self.batch_ops,
                    &self.policy,
                    deadline,
                    self.node.clone(),
                    cmd_type,
                    sample_draw,
                    &mut sampled,
                    &mut self.commands_sent,
                    self.hook.as_deref(),
                    &cluster,
                )
                .await
                {
                    Ok(res) => res,
                    Err(err) => {
                        let last = err.answer();
                        self.set_terminal_error(err, is_write, self.commands_sent, last);
                        return Ok(());
                    }
                }
            } else {
                // Sequence/PreferRack retry (Java BatchCommand.retryBatch):
                // the advanced replica sequence re-maps every key, and the
                // keys are re-split into per-node batch groups. Java runs
                // the sub-batches in parallel, each retrying recursively;
                // here the groups run sequentially inside the shared retry
                // loop — identical routing and retry budget, simpler
                // control flow.
                // Route every row this round. A row that already carries a
                // result is settled — answered on an earlier attempt, or
                // stranded on an earlier retry — and is not routed again.
                // For non-sequence replicas the rows that are left go to
                // the originally selected node again.
                let mut routed: Vec<Option<Arc<Node>>> = Vec::with_capacity(self.batch_ops.len());
                let mut route_err: Option<Error> = None;
                for (op, _) in &self.batch_ops {
                    if op.has_outcome() {
                        routed.push(None);
                        continue;
                    }
                    if same_node_retry {
                        routed.push(Some(self.node.clone()));
                        continue;
                    }
                    // Borrow the key: `key()` clones two Strings per call.
                    let key = &op.batch_record().key;
                    let mut partition = if op.has_write() {
                        Partition::for_write(key, self.policy.base_policy.replica)
                    } else {
                        Partition::for_read(
                            &cluster,
                            key,
                            self.policy.base_policy.replica,
                            self.policy.base_policy.read_mode_sc,
                        )
                    };
                    partition.sequence = if cluster
                        .is_strong_consistency(&key.namespace)
                        .unwrap_or(false)
                    {
                        sequence_sc
                    } else {
                        sequence_ap
                    };
                    match partition.get_node(&cluster) {
                        Ok(node) => routed.push(Some(node)),
                        Err(err) => {
                            routed.push(None);
                            route_err.get_or_insert(err);
                        }
                    }
                }

                // A key with no reachable replica is a per-key outcome, as it
                // is on the first-attempt split (CLIENT-5172): it is stamped and
                // the rest of the group carries on. Failing the command here
                // instead made the executor discard every other node's
                // completed results — the whole batch lost, one level down,
                // in precisely the disruption that caused the retry. Only a
                // round with nothing left to send fails outright, and only
                // when routing (not settlement) is why.
                let (regrouped, ranges) =
                    Self::regroup_for_retry(std::mem::take(&mut self.batch_ops), routed);
                self.batch_ops = regrouped;
                // With no row left to send and none that could not be
                // routed, every row has its outcome: the command is done.
                if ranges.is_empty() {
                    if let Some(err) = route_err {
                        let last = err.answer();
                        self.set_terminal_error(err, is_write, self.commands_sent, last);
                        return Ok(());
                    }
                }

                // Run every group this round even if one fails (Java's
                // sub-batches are independent); keep the first retriable
                // error to drive the next iteration.
                let mut group_err: Option<Error> = None;
                for (node, range) in ranges {
                    match Self::request_group(
                        &mut self.batch_ops[range],
                        &self.policy,
                        deadline,
                        node,
                        cmd_type,
                        sample_draw,
                        &mut sampled,
                        &mut self.commands_sent,
                        self.hook.as_deref(),
                        &cluster,
                    )
                    .await
                    {
                        Ok(Some(e)) => {
                            group_err.get_or_insert(e);
                        }
                        Ok(None) => (),
                        Err(err) => {
                            let last = err.answer();
                            self.set_terminal_error(err, is_write, self.commands_sent, last);
                            return Ok(());
                        }
                    }
                }
                group_err
            };

            if let Some(e) = retry_err {
                // Pool-empty is a pacing wait while a background task opens a
                // connection: it consumes neither the retry budget nor the
                // retry metrics, and is not chained into the error history
                // (thousands of waits must not build a thousand-deep chain).
                // Bounded by the deadline and the wait cap.
                if e.is_pool_empty() && budget.wait_for_connection() {
                    self.tries = budget.tries_u32();
                    sleep(commands::POOL_EMPTY_WAIT).await;
                    continue;
                }
                // Java BatchCommand.prepareRetry: the AP sequence advances on
                // every scheduled retry; SC advances too unless the policy is
                // Linearize and the failure was NOT a connection-level error
                // (a client timeout under Linearize must re-read the same
                // replica).
                sequence_ap += 1;
                if row_rules::advance_sc(
                    matches!(
                        self.policy.base_policy.read_mode_sc,
                        crate::policy::ReadModeSc::Linearize
                    ),
                    e.client_result_code() == Some(crate::ClientResultCode::ServerNotAvailable),
                ) {
                    sequence_sc += 1;
                }
                // The failures of the last tries, newest first: no more than
                // `MOST_FAILURES`, however many tries the call makes.
                self.last_err = Some(
                    e.set_in_doubt(is_write, self.commands_sent)
                        .chain_cause(self.last_err.take())
                        .keep_causes(retry_rules::MOST_FAILURES - 1),
                );
                if sampled.unwrap_or(false) {
                    self.node.metrics().incr_transaction_retry();
                }
            } else {
                // Every answer ended well. A row the answers left out is
                // not a success: it says that the node gave no answer for
                // it. It writes in doubt when an earlier request carried it
                // too, like a row answered with a result code.
                let node = (budget.tries() == 1 || same_node_retry).then_some(&node_addr);
                let commands_sent = self.commands_sent;
                for (op, _) in &mut self.batch_ops {
                    if op.has_outcome() {
                        continue;
                    }
                    let mut row_error = Error::no_response(node);
                    if error_rules::row_in_doubt(op.has_write(), commands_sent) {
                        row_error.force_in_doubt();
                        if let Some(txn) = &self.policy.base_policy.txn {
                            txn.on_write_in_doubt(op.key());
                        }
                    }
                    op.set_error(row_error);
                }
                // command has completed successfully. Record per-command-type
                // latency and the final per-record result codes, then exit.
                if sampled.unwrap_or(false) {
                    self.node
                        .metrics()
                        .record_command(cmd_type, trans_start.elapsed());
                    for (op, _) in &self.batch_ops {
                        if let Some(rc) = op.batch_record().result_code() {
                            self.node.metrics().record_result_code(
                                &op.key().namespace,
                                cmd_type,
                                rc,
                            );
                        }
                    }
                }
                return Ok(());
            }
        }
    }

    /// Records the failure that ends this command, marking both the per-row
    /// outcomes **and the error itself** in-doubt.
    ///
    /// The error mark is what [`SingleCommand::execute_command`]'s `finalize`
    /// does for single-key commands: a write that reached the wire and never
    /// answered may have been applied, so the error has to say so. Without it
    /// the rows were marked and the error the caller received was not, so
    /// [`Error::in_doubt`](crate::Error::in_doubt) reported `false` for an
    /// in-doubt batch write.
    /// Re-split a batch for a Sequence/PreferRack retry.
    ///
    /// `routed[i]` is where `ops[i]` goes this round, or `None` when it must
    /// not be sent: it already carries a result, or no replica could be
    /// reached for it. Rows to send are grouped per node by pointer, in
    /// first-seen order; rows not sent are placed after the last range, so no
    /// group includes them but they stay in the command for the executor to
    /// return at their input index. An unrouted row with no result yet is the
    /// unreachable-replica case and is stamped `PARTITION_UNAVAILABLE` — never
    /// in doubt, since nothing was sent for it.
    ///
    /// Grouping by pointer visits each row twice. Sorting the routed rows by
    /// node name instead — as this did — compared two ~40-character strings
    /// per comparison and moved a 568-byte tuple per swap, O(N log N) of each,
    /// to reach the same contiguity. Order within a node is preserved, which
    /// is what lets identical consecutive rows still compress into repeats.
    fn regroup_for_retry(ops: Vec<IndexedOp>, routed: Vec<Option<Arc<Node>>>) -> NodeGroups {
        debug_assert_eq!(ops.len(), routed.len());

        // Distinct nodes in first-seen order, each with its share counted, so
        // every bucket is allocated at its exact size.
        let mut counts: Vec<(Arc<Node>, usize)> = Vec::new();
        let mut bucket_of: Vec<Option<usize>> = Vec::with_capacity(ops.len());
        for node in &routed {
            bucket_of.push(node.as_ref().map(|node| {
                if let Some(pos) = counts.iter().position(|(e, _)| Arc::ptr_eq(e, node)) {
                    counts[pos].1 += 1;
                    pos
                } else {
                    counts.push((node.clone(), 1));
                    counts.len() - 1
                }
            }));
        }

        let mut buckets: Vec<(Arc<Node>, Vec<IndexedOp>)> = counts
            .into_iter()
            .map(|(node, count)| (node, Vec::with_capacity(count)))
            .collect();
        let mut held: Vec<IndexedOp> = Vec::new();
        for (mut pair, bucket) in ops.into_iter().zip(bucket_of) {
            if let Some(b) = bucket {
                buckets[b].1.push(pair);
            } else {
                if !pair.0.has_outcome() {
                    pair.0
                        .set_error(Error::server_error_bare(ResultCode::PartitionUnavailable));
                }
                held.push(pair);
            }
        }

        let total = buckets.iter().map(|(_, b)| b.len()).sum::<usize>() + held.len();
        let mut regrouped: Vec<IndexedOp> = Vec::with_capacity(total);
        let mut ranges: Vec<(Arc<Node>, std::ops::Range<usize>)> =
            Vec::with_capacity(buckets.len());
        for (node, bucket) in buckets {
            let start = regrouped.len();
            regrouped.extend(bucket);
            ranges.push((node, start..regrouped.len()));
        }
        regrouped.extend(held);
        (regrouped, ranges)
    }

    /// Ends the command with `err`. `last` is what the server said to the
    /// last try, which decides with the count of requests sent whether a
    /// write row left unanswered may have been applied.
    fn set_terminal_error(
        &mut self,
        err: Error,
        is_write: bool,
        commands_sent: u32,
        last: Answer,
    ) {
        let err = err.set_in_doubt_after(is_write, commands_sent, last);
        self.mark_rows_unanswered(&err);
        self.terminal_error = Some(err);
    }

    /// Every row the server never answered takes a copy of the command's
    /// terminal failure: the in-doubt rule already applied to `err` (a write
    /// row is in doubt once a request reached the wire) travels with the copy,
    /// a read row's copy is cleared, and an attached transaction hears about
    /// each in-doubt write. Rows answered before the failure keep their result.
    fn mark_rows_unanswered(&mut self, err: &Error) {
        let txn = self.policy.base_policy.txn.clone();
        for (op, _) in &mut self.batch_ops {
            op.stamp_unanswered(err, txn.as_ref());
        }
    }

    /// Connection-queue hint for a request group, derived from the group's
    /// first digest exactly as `SingleCommand::hint` does for one key.
    ///
    /// The hint picks which of the node's `conn_pools_per_node` queues a
    /// checkout starts on, and which one a new connection is opened into. A
    /// constant sent every batch sub-request to queue 0 — every checkout
    /// contending on the same lock, and every new connection filling queue 0
    /// before any other queue was touched, which is the opposite of what
    /// sharding the pool is for.
    fn queue_hint(batch_ops: &[(BatchOperation, usize)]) -> u8 {
        batch_ops.first().map_or(0, |(op, _)| op.key().digest[0])
    }

    async fn request_group(
        batch_ops: &mut [(BatchOperation, usize)],
        policy: &BatchPolicy,
        deadline: Option<Instant>,
        node: Arc<Node>,
        cmd_type: crate::metrics::CommandType,
        sample_draw: u64,
        sampled: &mut Option<bool>,
        commands_sent: &mut u32,
        hook: Option<&crate::batch::BatchHook>,
        cluster: &Cluster,
    ) -> Result<Option<Error>> {
        // Per-node circuit breaker: don't even open a socket if the node
        // is currently outside its error-rate window. Mirrors Java's
        // `node.validateErrorCount()` call site at the top of every
        // command attempt.
        // Metrics: one sample decision per command, made from the call-level
        // draw the first time a node is tried and reused across retries and
        // per-op groups (never re-rolled — metrics.md §3.1.1).
        if sampled.is_none() {
            *sampled = Some(node.metrics().should_sample_draw(sample_draw));
        }
        let metrics_on = sampled.unwrap_or(false);

        if let Err(err) = node.validate_error_count() {
            if metrics_on {
                node.metrics().incr_circuit_breaker_hits();
            }
            return Ok(Some(err));
        }

        // Detailed per-namespace metrics are attributed to every distinct
        // namespace in this request group; only worth building when this
        // command is being recorded.
        let namespaces: Vec<String> = if metrics_on {
            // Dedupe on borrowed names, then own only the distinct ones: a
            // batch spans a handful of namespaces, not one per row.
            let mut names: Vec<&str> = batch_ops
                .iter()
                .map(|op| op.0.key().namespace.as_str())
                .collect();
            names.sort_unstable();
            names.dedup();
            names.into_iter().map(str::to_owned).collect()
        } else {
            Vec::new()
        };

        let node_label = node.to_string();
        let aq_start = Instant::now();
        let mut conn = match node.get_connection(Self::queue_hint(batch_ops)) {
            Ok(conn) => conn,
            // Pool-empty is a pacing signal (a background task is opening a
            // connection), not node ill-health — don't trip the breaker.
            Err(err) if err.is_pool_empty() => return Ok(Some(err)),
            Err(err) => {
                debug!("Node {node}: {err}");
                node.incr_error_rate();
                return Ok(Some(err));
            }
        };
        if metrics_on {
            let aq_elapsed = aq_start.elapsed();
            for ns in &namespaces {
                node.metrics()
                    .record_connection_aq(ns, cmd_type, aq_elapsed);
            }
        }

        conn.buffer
            .set_compress(policy.use_compression(), policy.compression_threshold());
        conn.buffer
            .set_batch_operate(policy, batch_ops)
            .map_err(|e| {
                // Same as the single-key path: keep a caller's argument error
                // (and its PARAMETER_ERROR code) instead of replacing it with a
                // generic client error. This previously discarded the cause
                // entirely, so a value the client cannot encode surfaced as a
                // bare "Failed to prepare send buffer" with nothing to explain
                // it.
                if matches!(e.kind(), crate::ErrorKind::InvalidArgument) {
                    e
                } else {
                    e.chain_error("Failed to prepare send buffer")
                }
            })?;

        commands::check_vector_support(
            conn.buffer.contains_vector(),
            cluster.all_nodes_support_vector(),
        )?;

        conn.buffer.write_timeout(policy.server_timeout());

        if policy.use_compression() {
            conn.buffer
                .compress()
                .map_err(|_| Error::client_error("Failed to compress send buffer"))?;
        }

        conn.set_socket_timeout(
            deadline,
            retry_rules::try_timeout(policy.socket_timeout(), Left::now(deadline)),
        );
        conn.set_timeout_delay(true, policy.timeout_delay());

        // Send command.
        let write_result = conn.flush().await;
        // Bytes are accounted for whatever the outcome: the socket layer
        // counted exactly what left the client, including a partial write.
        if metrics_on {
            let sent = conn.bytes_sent() as u64;
            for ns in &namespaces {
                node.metrics().record_bytes_sent(ns, cmd_type, sent);
            }
        }
        if let Err(err) = write_result {
            // IO errors are considered temporary anomalies. Retry.
            // Close socket to flush out possible garbage. Do not put back in pool.
            conn.invalidate();
            debug!("Node {node}: {err}");
            node.incr_error_rate();
            return Ok(Some(err));
        }
        *commands_sent += 1;

        // Parse results.
        let parse_start = Instant::now();
        let parse_outcome = Self::parse_result(
            batch_ops,
            &mut conn,
            policy.base_policy.txn.as_ref(),
            *commands_sent,
            hook,
            &node_label,
        )
        .await;
        if metrics_on {
            // Read side, same rule: exact bytes whatever the outcome.
            let received = conn.bytes_received() as u64;
            for ns in &namespaces {
                node.metrics().record_bytes_received(ns, cmd_type, received);
            }
            if parse_outcome.is_ok() {
                // One sample per successful node sub-batch RPC: latency spans
                // connection acquire → response parsed (metrics.md §4.6).
                let rpc_elapsed = aq_start.elapsed();
                let parse_elapsed = parse_start.elapsed();
                for ns in &namespaces {
                    node.metrics().record_latency(ns, cmd_type, rpc_elapsed);
                    node.metrics().record_parse(ns, cmd_type, parse_elapsed);
                }
            }
        }
        if let Err(err) = parse_outcome {
            if conn.refused_unread() {
                // The server refused the connection in place of reading
                // from it: no row was applied. The try ends as one whose
                // request did not leave.
                *commands_sent -= 1;
                conn.invalidate();
                debug!("Node {node}: {err}");
                node.incr_error_rate();
                return Ok(Some(err));
            }
            // close the connection
            // cancelling/closing the batch/multi commands will return an error, which will
            // close the connection to throw away its data and signal the server about the
            // situation. We will not put back the connection in the buffer.
            if !Self::keep_connection(&err) {
                conn.invalidate();
            }
            // Retriable server errors (TIMEOUT / DEVICE_OVERLOAD / KEY_BUSY /
            // PARTITION_UNAVAILABLE) should drive another retry iteration, not
            // abort the whole batch. Return them as recoverable so the outer
            // loop can loop again.
            if commands::should_retry(&err) {
                if commands::is_network_error(&err) || commands::is_retriable_server_error(&err) {
                    node.incr_error_rate();
                }
                Ok(Some(err))
            } else {
                Err(err)
            }
        } else {
            Ok(None)
        }
    }

    async fn parse_group(
        batch_ops: &mut [(BatchOperation, usize)],
        conn: &mut BufferedConn<'_>,
        size: usize,
        txn: Option<&Arc<crate::txn::Txn>>,
        commands_sent: u32,
        hook: Option<&crate::batch::BatchHook>,
        node_label: &str,
    ) -> Result<bool> {
        while conn.bytes_read() < size {
            conn.read_buffer(commands::buffer::MSG_REMAINING_HEADER_SIZE as usize)
                .await?;
            match Self::parse_record(conn).await? {
                RowParse::End => return Ok(false),
                RowParse::Record(batch_record) => {
                    let batch_op = batch_ops
                        .get_mut(batch_record.batch_index)
                        .ok_or_else(|| Error::bad_response("batch row index out of range"))?;
                    if row_rules::place(batch_op.0.has_outcome()) == Place::Twice {
                        return Err(Error::bad_response("batch row answered twice"));
                    }

                    // Update transaction state with version info
                    if let Some(txn) = txn {
                        let key = batch_op.0.key();
                        if batch_op.0.has_write() {
                            txn.on_write(key, batch_record.version, batch_record.result_code);
                        } else {
                            txn.on_read(key, batch_record.version);
                        }
                    }

                    if batch_record.result_code == ResultCode::Ok {
                        batch_op.0.set_record(batch_record.record);
                    } else {
                        // Not found, filtered out, or a UDF failure: the row
                        // failed, with the server's explanation and the node
                        // that answered on its error, and whatever record came
                        // with it (a UDF's FAILURE bin) kept beside it.
                        // The answer is to this request: a write that an
                        // earlier request of the batch carried too may have
                        // been applied by that one.
                        let mut row_error = Error::server_error(
                            batch_record.result_code,
                            node_label,
                            batch_record.error_detail,
                        );
                        if error_rules::row_in_doubt(batch_op.0.has_write(), commands_sent) {
                            row_error.force_in_doubt();
                            if let Some(txn) = txn {
                                txn.on_write_in_doubt(batch_op.0.key());
                            }
                        }
                        batch_op.0.set_error(row_error);
                        batch_op.0.record_mut().record = batch_record.record;
                    }
                    // Fire as the row lands; `false` (or a cancelled batch)
                    // tears this group down — the connection is mid-stream
                    // and is invalidated, not pooled.
                    if let Some(hook) = hook {
                        if !hook.fire(batch_op.1, batch_op.0.batch_record()).await {
                            return Err(Error::stream_terminated(None));
                        }
                    }
                }
                // Per-key row error. Record it on the individual BatchRecord —
                // do not propagate as a batch-level failure, matching Java's
                // behavior (BatchStatus.setRowError keeps other records).
                RowParse::Error {
                    index,
                    rc,
                    last,
                    detail,
                } => {
                    // The node refused the whole batch: no row is named, and
                    // the rows it had not answered fail with this code
                    // (Java and Go throw here too).
                    if last {
                        return Err(Error::server_error(rc, node_label, detail));
                    }
                    let batch_op = batch_ops
                        .get_mut(index as usize)
                        .ok_or_else(|| Error::bad_response("batch row index out of range"))?;
                    if row_rules::place(batch_op.0.has_outcome()) == Place::Twice {
                        return Err(Error::bad_response("batch row answered twice"));
                    }
                    // In-doubt mirrors Java's `Command.batchInDoubt`: a row
                    // error in this response is definitive for this attempt,
                    // so a write is only in doubt when an earlier attempt was
                    // also sent.
                    let mut row_error = Error::server_error(rc, node_label, detail);
                    if error_rules::row_in_doubt(batch_op.0.has_write(), commands_sent) {
                        row_error.force_in_doubt();
                        if let Some(txn) = txn {
                            txn.on_write_in_doubt(batch_op.0.key());
                        }
                    }
                    batch_op.0.set_error(row_error);
                    if let Some(hook) = hook {
                        if !hook.fire(batch_op.1, batch_op.0.batch_record()).await {
                            return Err(Error::stream_terminated(None));
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    async fn parse_record(conn: &mut BufferedConn<'_>) -> Result<RowParse> {
        // if cmd is the end marker of the response, do not proceed further
        let info3 = conn.buffer().read_u8(Some(3))?;
        let last_record = info3 & commands::buffer::INFO3_LAST == commands::buffer::INFO3_LAST;

        // Read at offset 14 (the batch response reuses the transaction-ttl
        // slot for the row index). The success path re-reads an index from the
        // sequential header below; keep them separate so the row-error path
        // reports exactly the index it always has.
        let row_index = conn.buffer().read_u32(Some(14))?;
        let result_code = ResultCode::from(conn.buffer().read_u8(Some(5))?);

        // A row error still has a body, and that body is where the server puts
        // its explanation (subcode/message, as a field). Parsing it is what
        // lets the detail reach the BatchRecord — returning here, as this used
        // to, discarded it and left those bytes for the next header read.
        let message = row_rules::message(last_record, result_code == ResultCode::Ok);
        // The end marker carries no body, so nothing to parse past the header.
        if message == Message::End {
            return Ok(RowParse::End);
        }
        // A last message with a result code is the node refusing the batch,
        // whatever the code.
        let row_error = match result_code {
            ResultCode::Ok
            | ResultCode::UdfBadResponse // UDF errors will have a body that needs to be parsed
            | ResultCode::KeyNotFoundError
            | ResultCode::FilteredOut
                if message == Message::Row =>
            {
                None
            }
            rc => Some(rc),
        };

        let found_key = matches!(result_code, ResultCode::Ok | ResultCode::UdfBadResponse);

        conn.buffer().skip(6)?;
        let generation = conn.buffer().read_u32(None)?;
        let expiration = conn.buffer().read_u32(None)?;
        let batch_index = conn.buffer().read_u32(None)?;
        let field_count = conn.buffer().read_u16(None)? as usize; // almost certainly 0
        let op_count = conn.buffer().read_u16(None)? as usize;

        let (key, _, version, error_detail) =
            StreamCommand::parse_key_and_version(conn, field_count).await?;

        if let Some(rc) = row_error {
            // Consume this row's op payloads so the next header starts where
            // the stream expects it to.
            for _ in 0..op_count {
                conn.read_buffer(8).await?;
                let op_size = conn.buffer().read_u32(None)? as usize;
                conn.buffer().skip(4)?;
                let remaining = op_size.saturating_sub(4);
                conn.read_buffer(remaining).await?;
                conn.buffer().skip(remaining)?;
            }
            return Ok(RowParse::Error {
                index: row_index,
                rc,
                last: message == Message::Refused,
                detail: error_detail,
            });
        }

        let record = if found_key {
            let mut bins: IndexMap<String, Value> = IndexMap::with_capacity(op_count);
            let mut results: Vec<Value> = Vec::with_capacity(op_count);

            for _ in 0..op_count {
                conn.read_buffer(8).await?;
                let op_size = conn.buffer().read_u32(None)? as usize;
                conn.buffer().skip(1)?;
                let particle_type = conn.buffer().read_u8(None)?;
                conn.buffer().skip(1)?;
                let name_size = conn.buffer().read_u8(None)? as usize;
                conn.read_buffer(name_size).await?;
                let name = conn.buffer().read_str(name_size)?;
                let particle_bytes_size = op_size
                    .checked_sub(4 + name_size)
                    .ok_or_else(|| Error::bad_response("operation shorter than its header"))?;
                conn.read_buffer(particle_bytes_size).await?;
                let value =
                    value::bytes_to_particle(particle_type, conn.buffer(), particle_bytes_size)?;

                results.push(value.clone());

                // A reply op with no bin name answers a header op (`touch`,
                // `get_header`): it is an op result, never a bin.
                if name.is_empty() {
                    continue;
                }

                // list/map operations may return multiple values for the same bin.
                match bins.entry(name) {
                    Vacant(entry) => {
                        entry.insert(value);
                    }
                    Occupied(entry) => match *entry.into_mut() {
                        Value::MultiResult(ref mut list) => list.push(value),
                        ref mut prev => {
                            *prev = Value::MultiResult(vec![prev.clone(), value]);
                        }
                    },
                }
            }

            // Row shape matches the single-key commands the executor falls
            // back to for one-key nodes, so a row's `Record` does not depend
            // on how many keys shared its node:
            // - the key is reported only when the server actually returned
            //   one (batch rows normally carry no key fields — an all-zero
            //   digest is "absent", not a key);
            // - `results` is positional op output, so a row without ops (a
            //   delete, a header-only read) has `None`, not an empty list.
            let key = (key.digest != [0u8; 20]).then_some(key);
            let results = (op_count > 0).then_some(results);
            Some(Record::new(key, bins, results, generation, expiration))
        } else {
            None
        };
        Ok(RowParse::Record(BatchRecordIndex {
            batch_index: batch_index as usize,
            record,
            result_code,
            version,
            error_detail,
        }))
    }

    fn keep_connection(err: &Error) -> bool {
        commands::keep_connection(err)
    }

    async fn parse_result(
        batch_ops: &mut [(BatchOperation, usize)],
        conn: &mut Connection,
        txn: Option<&Arc<crate::txn::Txn>>,
        commands_sent: u32,
        hook: Option<&crate::batch::BatchHook>,
        node_label: &str,
    ) -> Result<()> {
        let mut status = true;

        while status {
            let mut conn = BufferedConn::new(conn);

            conn.set_limit_header(8)?;
            conn.read_buffer(8).await?;

            let proto = conn.buffer().read_u64(Some(0))?;
            let msg_type = ((proto >> 48) & 0xFF) as u8;
            let size = (proto & 0x0000_FFFF_FFFF_FFFF) as usize;

            if msg_type == buffer::AS_MSG_TYPE_COMPRESSED {
                // Compressed batch response
                conn.conn.compressed_stream_body = true;
                conn.bookmark();
                conn.set_limit_body(size)?;

                // Read the 8-byte uncompressed size
                conn.read_buffer(8).await?;
                let uncompressed_size = conn.buffer().read_u64(Some(0))? as usize;
                if uncompressed_size > crate::commands::buffer::MAX_BUFFER_SIZE {
                    return Err(Error::bad_response(format!(
                        "declared uncompressed size {uncompressed_size} exceeds the buffer limit"
                    )));
                }

                // Read all remaining compressed data
                let compressed_len = size
                    .checked_sub(8)
                    .ok_or_else(|| Error::bad_response("compressed reply shorter than its size header"))?;
                conn.read_buffer(compressed_len).await?;
                let compressed_data = conn.buffer().data_buffer[..compressed_len].to_vec();

                // Drain any remaining bytes from the network
                // conn.drain(conn.conn.deadline()).await?;

                // All compressed data read from network; clear the flag.
                conn.conn.compressed_stream_body = false;

                // Read only the 8-byte inner proto header to get the message size.
                let mut decoder = ZlibDecoder::new(std::io::Cursor::new(compressed_data));
                let mut proto_buf = [0u8; 8];
                decoder
                    .read_exact(&mut proto_buf)
                    .map_err(|e| Error::client_error(format!("Batch decompression error: {e}")))?;
                let inner_proto = u64::from_be_bytes(proto_buf);
                let inner_size = (inner_proto & 0x0000_FFFF_FFFF_FFFF) as usize;

                status = false;
                if inner_size > 0 {
                    // Stream-decompress the rest on demand.
                    let body_decompressed_size = uncompressed_size
                        .checked_sub(8)
                        .ok_or_else(|| Error::bad_response("uncompressed size shorter than its header"))?;
                    let mut inner_conn =
                        BufferedConn::new_with_decoder(conn.conn, decoder, body_decompressed_size);

                    match Self::parse_group(
                        batch_ops,
                        &mut inner_conn,
                        inner_size,
                        txn,
                        commands_sent,
                        hook,
                        node_label,
                    )
                    .await
                    {
                        Ok(stat) => status = stat,
                        Err(e) if matches!(e.kind(), ErrorKind::Server { .. }) => {
                            inner_conn.drain(inner_conn.conn.deadline()).await?;
                            return Err(e);
                        }
                        Err(e) => return Err(e),
                    }
                    inner_conn.drain(inner_conn.conn.deadline()).await?;
                }
            } else {
                conn.bookmark();

                status = false;
                if size > 0 {
                    conn.set_limit_body(size)?;
                    match Self::parse_group(
                        batch_ops,
                        &mut conn,
                        size,
                        txn,
                        commands_sent,
                        hook,
                        node_label,
                    )
                    .await
                    {
                        Ok(stat) => status = stat,
                        Err(e) if matches!(e.kind(), ErrorKind::Server { .. }) => {
                            conn.drain(conn.conn.deadline()).await?;
                            return Err(e);
                        }
                        Err(e) => {
                            return Err(e);
                        }
                    }
                }
                conn.drain(conn.conn.deadline()).await?;
            }
        }

        conn.reset_state();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::node_validator::NodeValidator;
    use crate::net::Host;
    use crate::policy::ClientPolicy;
    use crate::{BatchReadPolicy, Bins, Key, Version};

    fn node(name: &str) -> Arc<Node> {
        let policy = ClientPolicy::default();
        let nv = Arc::new(NodeValidator {
            name: name.to_string(),
            aliases: vec![Host::new("127.0.0.1", 3000)],
            address: "127.0.0.1:3000".to_string(),
            client_policy: policy.clone(),
            version: Version::default(),
            cluster_name: None,
            session: None,
            login_host: None,
            detect_load_balancer: false,
            seed: false,
            alternate_missing: false,

            hostname: None,
        });
        let metrics = Arc::new(crate::metrics::NodeMetrics::new(
            crate::metrics::MetricsPolicy::default(),
        ));
        Arc::new(Node::new(
            policy,
            nv,
            metrics,
            Arc::new(crate::cluster::node::OpeningCount::new(0)),
            None,
        ))
    }

    /// Deterministic xorshift so a failing seed reproduces exactly.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    fn indices(v: &[IndexedOp]) -> Vec<usize> {
        v.iter().map(|(_, i)| *i).collect()
    }

    /// One row of a batch reply: the 22 bytes of its header, then its body.
    fn row(result_code: u8, info3: u8, index: u32, counts: (u16, u16), body: &[u8]) -> Vec<u8> {
        let mut row = vec![22, 0, 0, info3, 0, result_code];
        row.extend(3u32.to_be_bytes()); // generation
        row.extend(0u32.to_be_bytes()); // expiration
        row.extend(index.to_be_bytes());
        row.extend(counts.0.to_be_bytes()); // fields
        row.extend(counts.1.to_be_bytes()); // operations
        row.extend_from_slice(body);
        row
    }

    /// Reads `reply` as one row, the way `parse_group` does: the header,
    /// then the row.
    async fn parse_row(reply: &[u8]) -> Result<RowParse> {
        let mut conn = crate::net::Connection::new(
            &Host::new("127.0.0.1", 0),
            &ClientPolicy::default(),
            None,
        )
        .await?;
        let mut reader = BufferedConn::over(&mut conn, reply);
        reader
            .read_buffer(commands::buffer::MSG_REMAINING_HEADER_SIZE as usize)
            .await?;
        BatchOperateCommand::parse_record(&mut reader).await
    }

    /// The rows of a batch reply, each damaged in every small way: a row or
    /// an error.
    #[aerospike_macro::test]
    async fn any_row_is_parsed_or_refused() {
        // A bin "a" = 7, then an answer with no bin name.
        let mut bins = vec![0, 0, 0, 13, 1, 1, 0, 1, b'a'];
        bins.extend(7i64.to_be_bytes());
        bins.extend([0, 0, 0, 4, 1, 0, 0, 0]);
        // The server's explanation of a failure, {1: 7}, as a field.
        let detail = [0, 0, 0, 4, 45, 0x81, 0x01, 0x07];

        let found = row(0, 0, 5, (0, 2), &bins);
        match parse_row(&found).await {
            Ok(RowParse::Record(parsed)) => {
                assert_eq!(parsed.batch_index, 5);
                let record = parsed.record.expect("a row that was found has a record");
                assert_eq!(record.bins.get("a"), Some(&Value::Int(7)));
            }
            _ => panic!("the row that was found is not read"),
        }
        let failed = row(4, 0, 6, (1, 1), &[&detail[..], &bins[..17]].concat());
        match parse_row(&failed).await {
            Ok(RowParse::Error { index, detail, .. }) => {
                assert_eq!(index, 6);
                assert_eq!(detail.map(|detail| detail.sub_code), Some(7));
            }
            _ => panic!("the row that failed is not read"),
        }
        let end = row(0, commands::buffer::INFO3_LAST, 0, (0, 0), &[]);
        assert!(matches!(parse_row(&end).await, Ok(RowParse::End)));

        for sample in [found, failed, end] {
            for damaged in crate::mangle::mangled(&sample) {
                let _ = parse_row(&damaged).await;
            }
        }
    }

    /// Every key shares a node: the retry must be one group covering all rows.
    #[test]
    fn regroup_sends_one_group_when_every_key_shares_a_node() {
        let only = node("A");
        let ops: Vec<_> = (0..5).map(pair).collect();
        let routed = vec![Some(only.clone()); 5];
        let (regrouped, ranges) = BatchOperateCommand::regroup_for_retry(ops, routed);
        assert_eq!(ranges.len(), 1);
        assert!(Arc::ptr_eq(&ranges[0].0, &only));
        assert_eq!(ranges[0].1, 0..5);
        assert_eq!(indices(&regrouped), vec![0, 1, 2, 3, 4]);
    }

    /// Interleaved keys come back contiguous per node, relative order kept.
    /// Grouping is first-seen (B leads because key 0 routed to it); which node
    /// comes first is not a guarantee, contiguity and relative order are.
    #[test]
    fn regroup_makes_each_nodes_keys_contiguous() {
        let (a, b) = (node("A"), node("B"));
        let ops: Vec<_> = (0..4).map(pair).collect();
        let routed = vec![
            Some(b.clone()),
            Some(a.clone()),
            Some(b.clone()),
            Some(a.clone()),
        ];
        let (regrouped, ranges) = BatchOperateCommand::regroup_for_retry(ops, routed);
        assert_eq!(ranges.len(), 2);
        assert!(Arc::ptr_eq(&ranges[0].0, &b));
        assert_eq!(ranges[0].1, 0..2);
        assert!(Arc::ptr_eq(&ranges[1].0, &a));
        assert_eq!(ranges[1].1, 2..4);
        assert_eq!(indices(&regrouped), vec![0, 2, 1, 3]);
    }

    /// A key with no reachable replica is stamped and set aside after the
    /// last range; routable keys are grouped as usual.
    #[test]
    fn regroup_strands_unroutable_keys_and_keeps_the_rest() {
        let (a, b) = (node("A"), node("B"));
        let ops: Vec<_> = (0..5).map(pair).collect();
        // 0 -> A, 1 -> unroutable, 2 -> B, 3 -> A, 4 -> unroutable
        let routed = vec![
            Some(a.clone()),
            None,
            Some(b.clone()),
            Some(a.clone()),
            None,
        ];
        let (regrouped, ranges) = BatchOperateCommand::regroup_for_retry(ops, routed);

        assert_eq!(regrouped.len(), 5, "every row is kept for the executor");
        let covered: usize = ranges.iter().map(|(_, r)| r.len()).sum();
        assert_eq!(covered, 3, "ranges cover exactly the routable rows");
        assert_eq!(
            ranges.last().unwrap().1.end,
            3,
            "ranges stop before the stranded rows"
        );
        for (node, range) in &ranges {
            for i in range.clone() {
                let original = regrouped[i].1;
                let expected = if original == 2 { &b } else { &a };
                assert!(
                    Arc::ptr_eq(node, expected),
                    "row {original} in the wrong group"
                );
                assert!(regrouped[i].0.batch_record().result_code().is_none());
            }
        }
        let mut stranded = indices(&regrouped[3..]);
        stranded.sort_unstable();
        assert_eq!(stranded, vec![1, 4]);
        for (op, _) in &regrouped[3..] {
            let br = op.batch_record();
            assert_eq!(br.result_code(), Some(ResultCode::PartitionUnavailable));
            assert!(!br.in_doubt(), "an unsent row is never in doubt");
        }
    }

    /// A row that already carries a result — answered on an earlier attempt,
    /// or stranded on an earlier retry — is held out of every group and its
    /// result is left exactly as it was.
    #[test]
    fn regroup_holds_settled_rows_without_restamping_them() {
        let a = node("A");
        let mut ops: Vec<_> = (0..3).map(pair).collect();
        ops[1]
            .0
            .set_error(Error::server_error_bare(ResultCode::KeyNotFoundError));
        let routed = vec![Some(a.clone()), None, Some(a)];
        let (regrouped, ranges) = BatchOperateCommand::regroup_for_retry(ops, routed);
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].1, 0..2);
        assert_eq!(indices(&regrouped), vec![0, 2, 1]);
        assert_eq!(
            regrouped[2].0.batch_record().result_code(),
            Some(ResultCode::KeyNotFoundError),
            "a settled row keeps its own result, it is not stamped PartitionUnavailable"
        );
    }

    #[test]
    fn regroup_with_nothing_routable_strands_every_row_and_sends_nothing() {
        let ops: Vec<_> = (0..3).map(pair).collect();
        let (regrouped, ranges) =
            BatchOperateCommand::regroup_for_retry(ops, vec![None, None, None]);
        assert!(ranges.is_empty());
        assert_eq!(regrouped.len(), 3);
        assert!(regrouped.iter().all(
            |(op, _)| op.batch_record().result_code() == Some(ResultCode::PartitionUnavailable)
        ));
    }

    #[test]
    fn regroup_handles_an_empty_batch() {
        let (regrouped, ranges) = BatchOperateCommand::regroup_for_retry(Vec::new(), Vec::new());
        assert!(regrouped.is_empty());
        assert!(ranges.is_empty());
    }

    /// Random sizes (incl. 0 and 1), random node assignments from a random
    /// node count, random unroutable rows. Every property a caller relies on,
    /// checked independently of the implementation: ranges tile the routable
    /// prefix exactly (no gap, overlap or empty range); every row in a range
    /// routed to that range's node; a node's rows keep their input order;
    /// every input index appears exactly once; one range per node used; all
    /// unrouted rows sit after the last range, stamped.
    #[test]
    fn regroup_random_assignments_keep_every_invariant() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for round in 0..250 {
            let seed = rng.next();
            let mut r = Rng(seed | 1);
            let n = r.below(48);
            let k = 1 + r.below(5);
            let nodes: Vec<Arc<Node>> = (0..k).map(|i| node(&format!("N{i}"))).collect();
            // usize::MAX marks "unroutable".
            let assign: Vec<usize> = (0..n)
                .map(|_| {
                    if r.below(6) == 0 {
                        usize::MAX
                    } else {
                        r.below(k)
                    }
                })
                .collect();
            let ops: Vec<_> = (0..n).map(pair).collect();
            let routed: Vec<Option<Arc<Node>>> = assign
                .iter()
                .map(|&a| (a != usize::MAX).then(|| nodes[a].clone()))
                .collect();

            let (regrouped, ranges) = BatchOperateCommand::regroup_for_retry(ops, routed);
            let ctx = format!("round {round} seed {seed:#x} n={n} k={k} assign={assign:?}");
            let routable = assign.iter().filter(|&&a| a != usize::MAX).count();

            assert_eq!(regrouped.len(), n, "lost or duplicated pairs: {ctx}");
            let mut next_start = 0;
            for (_, range) in &ranges {
                assert_eq!(range.start, next_start, "gap or overlap: {ctx}");
                assert!(!range.is_empty(), "empty range: {ctx}");
                next_start = range.end;
            }
            assert_eq!(
                next_start, routable,
                "ranges must cover exactly the routable rows: {ctx}"
            );

            for (node, range) in &ranges {
                let mut prev: Option<usize> = None;
                for i in range.clone() {
                    let original = regrouped[i].1;
                    assert!(
                        Arc::ptr_eq(&nodes[assign[original]], node),
                        "pair {original} sits in another node's range: {ctx}"
                    );
                    if let Some(p) = prev {
                        assert!(p < original, "relative order not preserved: {ctx}");
                    }
                    prev = Some(original);
                    assert!(
                        regrouped[i].0.batch_record().result_code().is_none(),
                        "{ctx}"
                    );
                }
            }
            for (op, original) in &regrouped[routable..] {
                assert_eq!(
                    assign[*original],
                    usize::MAX,
                    "routable row held out: {ctx}"
                );
                assert_eq!(
                    op.batch_record().result_code(),
                    Some(ResultCode::PartitionUnavailable),
                    "{ctx}"
                );
            }

            let mut all = indices(&regrouped);
            all.sort_unstable();
            assert_eq!(
                all,
                (0..n).collect::<Vec<_>>(),
                "index multiset wrong: {ctx}"
            );

            let mut used: Vec<usize> = assign
                .iter()
                .copied()
                .filter(|&a| a != usize::MAX)
                .collect();
            used.sort_unstable();
            used.dedup();
            assert_eq!(ranges.len(), used.len(), "range count != nodes used: {ctx}");
            for (i, (na, _)) in ranges.iter().enumerate() {
                for (nb, _) in &ranges[i + 1..] {
                    assert!(!Arc::ptr_eq(na, nb), "node appears in two ranges: {ctx}");
                }
            }
        }
    }

    /// `index` doubles as the key, so each pair has a distinct digest.
    fn pair(index: usize) -> (BatchOperation, usize) {
        let key = Key::new("test", "test", Value::from(index as i64)).unwrap();
        (
            BatchOperation::read(&BatchReadPolicy::default(), key, Bins::All),
            index,
        )
    }

    #[test]
    fn queue_hint_comes_from_the_first_digest() {
        let ops = [pair(1), pair(2)];
        let expected = ops[0].0.key().digest[0];
        assert_eq!(BatchOperateCommand::queue_hint(&ops), expected);
    }

    /// The hint must vary with the group, or every batch sub-request starts on
    /// the same queue — the defect this replaces. Distinct keys give distinct
    /// digests, so a fixed hint would show up as every group hashing alike.
    #[test]
    fn queue_hint_varies_across_groups() {
        let hints: std::collections::HashSet<u8> = (1..64)
            .map(|k| BatchOperateCommand::queue_hint(&[pair(k)]))
            .collect();
        assert!(
            hints.len() > 1,
            "hint is constant across 63 distinct first keys: {hints:?}"
        );
    }

    #[test]
    fn queue_hint_of_an_empty_group_does_not_panic() {
        assert_eq!(BatchOperateCommand::queue_hint(&[]), 0);
    }
}
