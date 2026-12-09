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

use std::sync::Arc;

use crate::cluster::partition::Partition;
use crate::cluster::{Cluster, Node};
use crate::commands::error_rules::{self, Answer};
use crate::commands::retry_rules::{self, Budget, Left, Next, Stop};
use crate::commands::{self};
use crate::errors::{Error, Result};
use crate::net::Connection;
use crate::policy::Policy;
use crate::{Key, ResultCode};
use aerospike_rt::sleep;
use aerospike_rt::time::Instant;

/// A call of a command, from its first try to its result. When its future
/// is dropped while a write of it may have been applied, the command is told
/// as it is told of an error in doubt: nobody else will be.
struct Call<'c> {
    cmd: &'c mut (dyn commands::Command + Send),
    /// Whether dropping the call now leaves a write in doubt.
    doubt: bool,
}

impl Drop for Call<'_> {
    fn drop(&mut self) {
        if self.doubt {
            self.cmd.on_in_doubt();
        }
    }
}

pub struct SingleCommand<'a> {
    cluster: Arc<Cluster>,
    pub key: &'a Key,
    pub partition: Partition<'a>,
}

impl<'a> SingleCommand<'a> {
    pub const fn new(cluster: Arc<Cluster>, key: &'a Key, partition: Partition<'a>) -> Self {
        SingleCommand {
            cluster,
            key,
            partition,
        }
    }

    pub const fn hint(&self) -> u8 {
        self.key.digest[0]
    }

    /// The cluster this command runs against. Exposed so concrete commands can
    /// surface it through [`Command::cluster`](crate::commands::Command::cluster)
    /// for cluster-wide metrics recording.
    pub fn cluster(&self) -> &Cluster {
        &self.cluster
    }

    pub fn get_node(&mut self) -> Result<Arc<Node>> {
        self.partition.get_node(&self.cluster)
    }

    pub const fn prepare_retry(&mut self, is_client_timeout: bool) {
        self.partition.prepare_retry(is_client_timeout);
    }

    pub async fn empty_socket(conn: &mut Connection) -> Result<()> {
        // There should not be any more bytes.
        // Empty the socket to be safe.
        let receive_size = conn.buffer.body_size()?;

        // Read remaining message bytes.
        if receive_size > 0 {
            conn.buffer.resize_buffer(receive_size)?;
            conn.read_body(receive_size).await?;
        }

        Ok(())
    }

    /// Read the body of a failed single-record reply and return the server's
    /// error detail (field 45), if the policy asked for one. Call after
    /// `read_header`. The whole message is consumed either way, so the socket
    /// is clean for the next command.
    pub async fn read_error_detail(
        conn: &mut Connection,
    ) -> Result<Option<Box<crate::ServerErrorDetail>>> {
        conn.buffer.reset_offset();
        let field_count = conn.buffer.read_u16(Some(26))? as usize;
        let receive_size = conn.buffer.body_size()?;
        if receive_size == 0 {
            return Ok(None);
        }
        conn.buffer.resize_buffer(receive_size)?;
        conn.read_body(receive_size).await?;
        conn.buffer.reset_offset();
        Ok(conn.buffer.parse_response_fields(field_count).error_detail)
    }

    // EXECUTE
    //

    #[allow(clippy::option_if_let_else)]
    pub async fn execute(
        policy: &(dyn Policy + Send + Sync),
        cmd: &'a mut (dyn commands::Command + Send),
    ) -> Result<()> {
        // `total_timeout` is enforced per-IO via `Connection::deadline()` —
        // an outer wrapper here would just duplicate it under the global
        // Tokio time-driver mutex.
        let mut call = Call { cmd, doubt: false };
        let result = Self::execute_command(policy, &mut call).await;
        // The call is over: what it leaves is in its result.
        call.doubt = false;
        if result.as_ref().is_err_and(Error::in_doubt) {
            call.cmd.on_in_doubt();
        }
        result
    }

    async fn execute_command(
        policy: &(dyn Policy + Send + Sync),
        call: &mut Call<'_>,
    ) -> Result<()> {
        let Call { cmd, doubt } = call;
        // Number of times the command was actually sent on the wire (matches
        // Java's `commandSentCounter`). Used to compute `in_doubt` on failure.
        let mut commands_sent: u32 = 0;
        let mut last_err: Option<Error> = None;
        let mut sub_errors: Vec<Error> = Vec::new();
        let mut last_node_addr: Option<String> = None;
        let is_write = cmd.is_write();

        // Metrics: captured once before the retry loop. `cmd_type`/`cmd_namespace`
        // attribute per-command-type and detailed per-namespace metrics;
        // `trans_start` measures total command latency; `last_node` lets the
        // terminal error paths attribute the failure to the node that served it.
        let cmd_type = cmd.command_type();
        let cmd_namespace: Option<String> = cmd.namespace().map(str::to_owned);
        let trans_start = Instant::now();
        let mut last_node: Option<Arc<Node>> = None;
        // Elapsed times go to the recorders as `Duration`; the resolution they
        // are bucketed in is the metrics policy's `latency_unit`, applied inside
        // `NodeMetrics` so no call site has to know it.
        //
        // The sampler is drawn ONCE for the whole call, here, before the retry
        // loop — never re-rolled per attempt (metrics.md §3.1.1). The draw comes
        // from the thread-local generator because no connection exists yet; the
        // decision itself (`metrics_on`) is derived from it against whichever
        // node serves an attempt, so a call whose retries move between nodes
        // gets one consistent answer.
        let sample_draw: u64 = rand::random();
        let mut metrics_on = false;

        // set timeout outside the loop
        let deadline = policy.deadline();
        // The tries, the sleeps between them and the waits for a connection:
        // `retry_rules` decides what each pass of the loop does. The sleep
        // starts at `sleep_between_retries` and grows by `sleep_multiplier`
        // (matching the Go client).
        let mut budget = Budget::new(
            policy.max_retries(),
            policy.sleep_between_retries(),
            policy.sleep_multiplier(),
        );

        // Finalizes an error before returning to the caller: applies `in_doubt`
        // per Java's rule and attaches retry context (iteration count, last
        // node, sub-error history).
        let finalize = |err: Error,
                        iterations: u32,
                        commands_sent: u32,
                        last: Answer,
                        last_node_addr: Option<String>,
                        sub_errors: Vec<Error>|
         -> Error {
            err.set_in_doubt_after(is_write, commands_sent, last)
                .with_retry_context(iterations, last_node_addr.as_deref(), sub_errors)
        };

        // Ends the call with an error that no retry answers (a request that
        // cannot be built, a namespace that is not in the map). An earlier
        // try may have been sent all the same, so the error goes through
        // `finalize` like every other.
        macro_rules! give_up {
            ($err:expr) => {{
                let err: Error = $err;
                let last = err.answer();
                return Err(finalize(
                    err,
                    budget.tries_u32(),
                    commands_sent,
                    last,
                    last_node_addr,
                    sub_errors,
                ));
            }};
        }

        // Execute command until successful, timed out or maximum iterations have been reached.
        //
        // The budget counts the tries *made so far*: a try is counted only
        // once the loop commits to it (below, after the budget and deadline
        // checks). Every error built at the top of the loop therefore
        // reports the true number of tries; a budget check that finds the
        // budget spent is not itself a try. Java stamps its exception the
        // same way, so `iteration` agrees with the reference: one attempt
        // under `max_retries = 0` reports 1, not 2.
        loop {
            // A streaming command gets one attempt here: its executor retries
            // in rounds, and spends the retry budget there. So a failed
            // attempt is neither retried nor counted against `max_retries`
            // (with `max_retries = 0` that check would otherwise report a
            // budget this loop never spent). The attempt's own error goes
            // back under a timeout wrapper, the executor's cue for another
            // round; the executor keeps the cause.
            let retried = budget.tries() == 0 || cmd.can_retry();
            match budget.next(retried, Left::now(deadline)) {
                // The first try, or one that waited for a connection. A try
                // that waited is not a new retry: the retry was prepared
                // before the wait, and preparing it again would find no
                // previous error, take the failure for one that is not a
                // client timeout and move a write to the next replica.
                Next::Try => (),
                Next::Retry { sleep: interval } => {
                    // Advance the partition sequence for the retry. Only treat a
                    // client-side timeout as a timeout for partition sequencing —
                    // a server-reported TIMEOUT should still advance the sequence.
                    let is_client_timeout = last_err
                        .as_ref()
                        .is_some_and(|e| matches!(e.kind(), crate::ErrorKind::Timeout));
                    cmd.prepare_retry(is_client_timeout);

                    // A retry with no sleep still lets other tasks run: a
                    // try that fails with no I/O (a node refused for its
                    // errors, an empty pool) would otherwise keep the thread
                    // until the call ends.
                    match interval {
                        Some(interval) => sleep(interval).await,
                        None => aerospike_rt::task::yield_now().await,
                    }
                }
                Next::Stop(Stop::Deadline) => break,
                Next::Stop(stop) => {
                    if metrics_on {
                        if let Some(n) = &last_node {
                            n.metrics().incr_transaction_error();
                        }
                    }
                    let err = if stop == Stop::Retries {
                        if metrics_on {
                            if let Some(cluster) = cmd.cluster() {
                                cluster.incr_max_retries_exceeded();
                            }
                        }
                        Error::max_retries_exceeded(format!(
                            "Timeout after {} tries",
                            budget.tries()
                        ))
                    } else {
                        Error::timeout("Timeout".to_string())
                    };
                    let last = last_err.as_ref().map_or(Answer::Nothing, Error::answer);
                    let tail = match last_err.take() {
                        Some(e) => e.wrap(err),
                        None => err,
                    };
                    return Err(finalize(
                        tail,
                        budget.tries_u32(),
                        commands_sent,
                        last,
                        last_node_addr,
                        sub_errors,
                    ));
                }
            }

            // Committing to another attempt, unless the deadline has passed:
            // count it, and file the previous attempt's error as a sub-error.
            if !budget.begin(Left::now(deadline)) {
                break;
            }
            if let Some(prev) = last_err.take() {
                // The failures of the last tries, no more than
                // `MOST_FAILURES` of them.
                if sub_errors.len() >= retry_rules::MOST_FAILURES {
                    sub_errors.remove(0);
                }
                // Filed with what was known when it failed: a write that
                // was sent and not answered is in doubt from that try on.
                sub_errors.push(prev.set_in_doubt(is_write, commands_sent));
            }

            // set command node, so when you return a record it has the node
            let node = match cmd.get_node() {
                Ok(node) => node,
                // An unknown namespace (or a partition map that is still
                // empty) is not something a retry can fix within one
                // command's budget: retrying only buries the routing error
                // under MaxRetriesExceeded.
                Err(e)
                    if matches!(
                        e.kind(),
                        crate::ErrorKind::InvalidArgument | crate::ErrorKind::InvalidNamespace
                    ) =>
                {
                    give_up!(e);
                }
                Err(e) => {
                    debug!("Error selecting node from the partition table: {e}");
                    last_err = Some(e);
                    continue;
                } // Node is currently inactive. Retry.
            };
            last_node_addr = Some(node.to_string());
            last_node = Some(node.clone());
            // Whether this call's operational metrics are recorded: the
            // call-level draw evaluated against this node's (cluster-wide)
            // sampler and tier flags. Same draw every attempt.
            metrics_on = node.metrics().should_sample_draw(sample_draw);

            // Per-node circuit breaker: if this node has tripped its
            // error-rate window, refuse the command outright (no socket
            // open, no retry on this node) and let the caller back off.
            // Mirrors Java `SyncCommand.executeCommand` calling
            // `node.validateErrorCount()` before `getConnection`.
            if let Err(err) = node.validate_error_count() {
                if metrics_on {
                    node.metrics().incr_circuit_breaker_hits();
                }
                last_err = Some(err);
                continue;
            }

            let aq_start = Instant::now();
            let mut conn = match node.get_connection(cmd.hint()) {
                Ok(conn) => conn,
                Err(err) if err.is_pool_empty() && budget.wait_for_connection() => {
                    // A background task is opening a connection. This is a
                    // pacing wait, not a failure: it consumes neither the
                    // retry budget (the try is given back, so writes
                    // with `max_retries == 0` still succeed on a cold pool)
                    // nor the node's error-rate breaker. Bounded by the
                    // command deadline (checked at the loop top) and by
                    // `POOL_EMPTY_MAX_WAITS` for deadline-less commands.
                    // (Deliberately not recorded into `last_err`: the loop
                    // top drains `last_err` into `sub_errors` every pass, and
                    // thousands of waits must not produce thousands of
                    // sub-error entries.)
                    sleep(commands::POOL_EMPTY_WAIT).await;
                    continue;
                }
                Err(err) => {
                    debug!("Node {node}: {err}");
                    node.incr_error_rate();
                    last_err = Some(err);
                    continue;
                }
            };
            if metrics_on {
                if let Some(ns) = cmd_namespace.as_deref() {
                    node.metrics()
                        .record_connection_aq(ns, cmd_type, aq_start.elapsed());
                }
            }

            // The try's socket timeout is cut to the time the call has
            // left: the stream of a query keeps the deadline only until the
            // request is written, and each of its reads waits this long.
            conn.set_socket_timeout(
                deadline,
                retry_rules::try_timeout(policy.socket_timeout(), Left::now(deadline)),
            );
            // The deadline stays on the connection for the reads of the
            // answer too: they end at it together, and not each after a
            // wait of its own.
            if cmd.answer_ends_by_the_deadline() {
                conn.hold_deadline();
            }
            conn.set_timeout_delay(cmd.can_recover_connection(), policy.timeout_delay());

            conn.buffer
                .set_compress(policy.use_compression(), policy.compression_threshold());
            if let Err(e) = cmd.prepare_buffer(&mut conn).await {
                // Preserve client-side argument errors.
                if matches!(e.kind(), crate::ErrorKind::InvalidArgument) {
                    give_up!(e);
                }
                give_up!(e.chain_error("Failed to prepare send buffer"));
            }

            // Reject VECTOR payloads before sending.
            if let Err(e) = commands::check_vector_support(
                conn.buffer.contains_vector(),
                cmd.cluster().is_none_or(Cluster::all_nodes_support_vector),
            ) {
                give_up!(e);
            }

            if let Err(e) = cmd.write_timeout(&mut conn).await {
                give_up!(e.chain_error("Failed to set timeout for send buffer"));
            }

            // Compress the buffer after timeout is written but before sending.
            if policy.use_compression() {
                if let Err(e) = conn.buffer.compress() {
                    give_up!(e.chain_error("Failed to compress send buffer"));
                }
            }

            // Send command. From here until the try is answered the request
            // is on the wire: a caller that drops the call now has a write
            // in doubt.
            let before = *doubt;
            *doubt = error_rules::dropped_in_doubt(is_write, commands_sent, true, Answer::Nothing);
            let write_result = cmd.write_buffer(&mut conn).await;
            // Bytes are accounted for whatever the outcome: the socket layer
            // counted exactly what left the client, including a partial write
            // before a timeout or I/O error.
            if metrics_on {
                if let Some(ns) = cmd_namespace.as_deref() {
                    node.metrics()
                        .record_bytes_sent(ns, cmd_type, conn.bytes_sent() as u64);
                }
            }
            if let Err(err) = write_result {
                // The request did not leave in full: no server applies it.
                *doubt = before;
                // IO errors are considered temporary anomalies. Retry.
                // Close socket to flush out possible garbage. Do not put back in pool.
                conn.invalidate();
                debug!("Node {node}: {err}");
                node.incr_error_rate();
                if metrics_on {
                    node.metrics().incr_transaction_retry();
                }
                last_err = Some(err);
                continue;
            }
            commands_sent += 1;

            // Parse results.
            let parse_start = Instant::now();
            let parse_result = cmd.parse_result(&mut conn).await;
            // Same rule on the read side: a server error reply, a parse
            // failure or a partial read before a timeout all count exactly
            // the bytes that arrived.
            if metrics_on {
                if let Some(ns) = cmd_namespace.as_deref() {
                    node.metrics().record_bytes_received(
                        ns,
                        cmd_type,
                        conn.bytes_received() as u64,
                    );
                }
            }
            if let Err(err) = parse_result {
                if conn.refused_unread() {
                    // The server refused the connection in place of reading
                    // from it: the request was not applied, and the try
                    // ends as one whose request did not leave.
                    commands_sent -= 1;
                    *doubt = before;
                    conn.invalidate();
                    debug!("Node {node}: {err}");
                    last_err = Some(err);
                    // Under TLS 1.2 the same refusal ends the handshake, and
                    // the command waits for a connection that opens. It
                    // does the same here: the try is given back, so a write
                    // with `max_retries == 0` can still go out on a
                    // connection the server accepts.
                    if budget.wait_for_connection() {
                        sleep(commands::POOL_EMPTY_WAIT).await;
                        continue;
                    }
                    node.incr_error_rate();
                    if metrics_on {
                        node.metrics().incr_transaction_retry();
                    }
                    continue;
                }
                *doubt =
                    error_rules::dropped_in_doubt(is_write, commands_sent, false, err.answer());
                // close the connection if the error is not safe to pool
                if !commands::keep_connection(&err) {
                    conn.invalidate();
                }

                // Record the server result code (if any) for this attempt.
                if metrics_on {
                    if let (Some(ns), Some(rc)) =
                        (cmd_namespace.as_deref(), err.server_result_code())
                    {
                        node.metrics().record_result_code(ns, cmd_type, rc);
                    }
                }

                // Retry on network errors (client side) and on explicit
                // server-side retriables (TIMEOUT / DEVICE_OVERLOAD / KEY_BUSY
                // / PARTITION_UNAVAILABLE) — matching Java's SyncCommand.
                if commands::should_retry(&err) {
                    // Bump the per-node breaker for the retriable
                    // error subset Java counts: TIMEOUT, DEVICE_OVERLOAD,
                    // KEY_BUSY, plus client-side network failures.
                    if commands::is_network_error(&err) || commands::is_retriable_server_error(&err)
                    {
                        node.incr_error_rate();
                    }
                    if metrics_on {
                        node.metrics().incr_transaction_retry();
                    }
                    last_err = Some(err);
                    continue;
                }

                if metrics_on {
                    node.metrics().incr_transaction_error();
                }
                let last = err.answer();
                return Err(finalize(
                    err,
                    budget.tries_u32(),
                    commands_sent,
                    last,
                    last_node_addr,
                    sub_errors,
                ));
            }

            // Command completed successfully. Record the OK result code, this
            // attempt's RPC latency (connection acquire → response parsed,
            // metrics.md §4.6), the parse cost, and the overall command
            // latency. Bytes were recorded above, outcome-independent.
            if metrics_on {
                if let Some(ns) = cmd_namespace.as_deref() {
                    node.metrics()
                        .record_result_code(ns, cmd_type, ResultCode::Ok);
                    node.metrics()
                        .record_latency(ns, cmd_type, aq_start.elapsed());
                    node.metrics()
                        .record_parse(ns, cmd_type, parse_start.elapsed());
                }
                node.metrics()
                    .record_command(cmd_type, trans_start.elapsed());
            }

            // allow the connection to be put back in the connection pool
            conn.reset_state();

            // command has completed successfully. Exit method.
            return Ok(());
        }

        if metrics_on {
            if let Some(n) = &last_node {
                n.metrics().incr_transaction_error();
            }
            if let Some(cluster) = cmd.cluster() {
                cluster.incr_total_timeout_exceeded();
            }
        }
        let err = Error::timeout(format!("Command timed out after {} tries", budget.tries()));
        let last = last_err.as_ref().map_or(Answer::Nothing, Error::answer);
        let tail = match last_err.take() {
            Some(e) => e.wrap(err),
            None => err,
        };
        Err(finalize(
            tail,
            budget.tries_u32(),
            commands_sent,
            last,
            last_node_addr,
            sub_errors,
        ))
    }
}

/// The ends of a call that no retry answers (a request that cannot be built,
/// a node that cannot be chosen), reached on a try that follows one whose
/// request was sent and not answered. The command is a scripted one on a
/// test node, whose connections have no socket.
#[cfg(all(test, feature = "rt-tokio"))]
mod give_up_tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use super::*;
    use crate::operations::OperationType;
    use crate::policy::WritePolicy;
    use crate::{Bin, ErrorKind, Value};

    /// Where the try fails.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fails {
        /// No node can be chosen.
        Node,
        /// The request cannot be built, for a reason of the client.
        Request,
        /// The request cannot be built, for an argument of the caller.
        Argument,
        /// The request carries a vector, and a node does not take one.
        Vector,
        /// The timeout cannot be written in the request.
        Timeout,
        /// The request cannot be compressed: it is past the largest buffer.
        Compression,
    }

    impl Fails {
        /// What the error of the call says of the place.
        const fn says(self) -> &'static str {
            match self {
                Self::Node => "no node",
                Self::Request => "Failed to prepare send buffer",
                Self::Argument => "no argument",
                Self::Vector => "Vector is not supported",
                Self::Timeout => "Failed to set timeout for send buffer",
                Self::Compression => "Failed to compress send buffer",
            }
        }
    }

    /// A write whose requests are never answered, and whose tries fail at
    /// one place once `after` requests were sent.
    struct Scripted {
        node: Arc<Node>,
        cluster: Arc<Cluster>,
        fails: Fails,
        after: u32,
        /// The requests the server refuses to read: the connections of the
        /// first so many are refused before anything is read from them.
        refused: u32,
        sent: u32,
        doubts: AtomicU32,
    }

    impl Scripted {
        fn fails_at(&self, place: Fails) -> bool {
            self.fails == place && self.sent >= self.after
        }
    }

    #[async_trait::async_trait]
    impl commands::Command for Scripted {
        fn hint(&self) -> u8 {
            0
        }

        async fn write_timeout(&mut self, _conn: &mut Connection) -> Result<()> {
            if self.fails_at(Fails::Timeout) {
                return Err(Error::client_error("no timeout"));
            }
            Ok(())
        }

        async fn prepare_buffer(&mut self, conn: &mut Connection) -> Result<()> {
            if self.fails_at(Fails::Request) {
                return Err(Error::client_error("no request"));
            }
            if self.fails_at(Fails::Argument) {
                return Err(Error::invalid_argument("no argument"));
            }
            if self.fails_at(Fails::Vector) {
                let key = Key::new("test", "set", Value::Int(1))?;
                let bin = Bin::new("v", Value::Vector(crate::Vector::float32(vec![1.0, 2.0])));
                return conn.buffer.set_write(&WritePolicy::default(), OperationType::Write, &key, &[bin]);
            }
            if self.fails_at(Fails::Compression) {
                // More than half of the largest buffer: no room is left to
                // compress it into.
                return conn.buffer.resize_buffer(commands::buffer::MAX_BUFFER_SIZE / 2 + 1024);
            }
            conn.buffer.resize_buffer(64)
        }

        fn get_node(&mut self) -> Result<Arc<Node>> {
            if self.fails_at(Fails::Node) {
                return Err(Error::invalid_argument("no node"));
            }
            Ok(self.node.clone())
        }

        async fn parse_result(&mut self, conn: &mut Connection) -> Result<()> {
            if self.sent <= self.refused {
                conn.test_refuse_unread();
                return Err(Error::connection("refused"));
            }
            Err(Error::timeout("no answer"))
        }

        async fn write_buffer(&mut self, _conn: &mut Connection) -> Result<()> {
            self.sent += 1;
            Ok(())
        }

        fn can_retry(&mut self) -> bool {
            true
        }

        fn can_recover_connection(&mut self) -> bool {
            false
        }

        fn is_write(&self) -> bool {
            true
        }

        fn on_in_doubt(&self) {
            self.doubts.fetch_add(1, Ordering::Relaxed);
        }

        fn cluster(&self) -> Option<&Cluster> {
            Some(&self.cluster)
        }
    }

    /// The call of a scripted write, and what it left: the error, the
    /// requests sent, the times the command was told of a doubt, and the
    /// connections of the node (owned, idle in the pool).
    async fn call(fails: Fails, after: u32) -> (Error, u32, u32, (u64, u64)) {
        let node = Arc::new(Node::test_node("A"));
        let cluster = Cluster::new_unconnected_of(&[node.clone()]);
        let mut cmd = Scripted { node: node.clone(), cluster, fails, after, refused: 0, sent: 0, doubts: AtomicU32::new(0) };
        let mut policy = WritePolicy::default();
        policy.base_policy.max_retries = 5;
        policy.base_policy.sleep_between_retries = 0;
        policy.base_policy.total_timeout = 10_000;
        policy.base_policy.use_compression = true;
        let err = SingleCommand::execute(&policy, &mut cmd).await.expect_err("the try fails");
        // An open that the empty pool started may still be under way.
        let mut gauges = node.pool_gauges();
        for _ in 0..200 {
            if gauges.total == gauges.in_pool {
                break;
            }
            sleep(std::time::Duration::from_millis(10)).await;
            gauges = node.pool_gauges();
        }
        (err, cmd.sent, cmd.doubts.load(Ordering::Relaxed), (gauges.total, gauges.in_pool))
    }

    const PLACES: [Fails; 6] =
        [Fails::Node, Fails::Request, Fails::Argument, Fails::Vector, Fails::Timeout, Fails::Compression];

    /// Every connection the node has is idle in its pool, and the one of the
    /// try that was not made is among them. (How many there are depends on
    /// the opens that the empty pool started; no connection is taken before
    /// a node is chosen.)
    fn idle(fails: Fails, (total, in_pool): (u64, u64)) {
        assert_eq!(total, in_pool, "{fails:?}: a connection is not back in the pool");
        assert!(fails == Fails::Node || in_pool >= 1, "{fails:?}: the connection of the try was closed");
    }

    /// A try that cannot be made ends the call, and the write of the try
    /// before it, sent and not answered, is in doubt: the error says so and
    /// the command is told once. The connection of the try that was not made
    /// carried nothing and goes back to the pool.
    #[aerospike_macro::test]
    async fn a_try_that_cannot_be_made_after_a_request_was_sent_is_in_doubt() {
        for fails in PLACES {
            let (err, sent, doubts, conns) = call(fails, 1).await;
            assert_eq!(sent, 1, "{fails:?}: {err}");
            assert!(err.to_string().contains(fails.says()), "{fails:?} ended the call elsewhere: {err}");
            assert!(!matches!(err.kind(), ErrorKind::Timeout), "{fails:?} did not end the call: {err}");
            assert!(err.in_doubt(), "{fails:?}: a write that was sent is not in doubt: {err}");
            assert_eq!(doubts, 1, "{fails:?}: the times the command was told");
            // The connection of the first try is closed: its answer may
            // still come.
            idle(fails, conns);
        }
    }

    /// The same ends on the first try: nothing was sent, and nothing is in
    /// doubt.
    #[aerospike_macro::test]
    async fn a_try_that_cannot_be_made_before_any_request_is_not_in_doubt() {
        for fails in PLACES {
            let (err, sent, doubts, conns) = call(fails, 0).await;
            assert_eq!(sent, 0, "{fails:?}: {err}");
            assert!(err.to_string().contains(fails.says()), "{fails:?} ended the call elsewhere: {err}");
            assert!(!err.in_doubt(), "{fails:?}: in doubt with nothing sent: {err}");
            assert_eq!(doubts, 0, "{fails:?}: the times the command was told");
            idle(fails, conns);
        }
    }

    /// The call of a write that is not retried, whose first `refused`
    /// requests go out on connections the server refuses before it reads
    /// from them, and whose later requests are never answered. Gives the
    /// error, the requests written, and the times the command was told of a
    /// doubt.
    async fn call_refused(refused: u32, total_timeout: u32) -> (Error, u32, u32) {
        let node = Arc::new(Node::test_node("A"));
        let cluster = Cluster::new_unconnected_of(&[node.clone()]);
        let mut cmd = Scripted {
            node,
            cluster,
            fails: Fails::Node,
            after: u32::MAX,
            refused,
            sent: 0,
            doubts: AtomicU32::new(0),
        };
        let mut policy = WritePolicy::default();
        policy.base_policy.max_retries = 0;
        policy.base_policy.total_timeout = total_timeout;
        let err = SingleCommand::execute(&policy, &mut cmd).await.expect_err("the call fails");
        (err, cmd.sent, cmd.doubts.load(Ordering::Relaxed))
    }

    /// A server that refuses a TLS 1.3 connection reads nothing from it,
    /// and the client learns of it when it reads the answer. A write whose
    /// every request went out on such a connection reached no server: it is
    /// not in doubt, and the error names the refusal.
    #[aerospike_macro::test]
    async fn a_write_on_connections_the_server_refused_is_not_in_doubt() {
        let (err, sent, doubts) = call_refused(u32::MAX, 200).await;
        assert!(sent > 1, "the try was not given back: {sent} requests written: {err}");
        assert!(!err.in_doubt(), "a write no server read is in doubt: {err}");
        assert_eq!(doubts, 0, "the times the command was told");
        assert!(matches!(err.kind(), ErrorKind::Timeout), "{err}");
        let mut chain = err.to_string();
        let mut cause = err.cause();
        while let Some(e) = cause {
            chain.push_str(&e.to_string());
            cause = e.cause();
        }
        assert!(chain.contains("refused"), "the error does not name the refusal: {chain}");
    }

    /// A refused connection spends no try: a write that is not retried
    /// still goes out on the next connection. That request is one the
    /// server may have read, and with no answer the write is in doubt.
    #[aerospike_macro::test]
    async fn a_refused_connection_spends_no_try_and_the_next_request_counts() {
        let (err, sent, doubts) = call_refused(3, 10_000).await;
        assert_eq!(sent, 4, "{err}");
        assert!(err.in_doubt(), "a write that was sent and not answered is not in doubt: {err}");
        assert_eq!(doubts, 1, "the times the command was told");
    }
}
