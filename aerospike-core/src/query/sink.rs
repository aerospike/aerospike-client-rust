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

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use futures::future::BoxFuture;

use crate::errors::{Error, Result};
use crate::query::recordset::RecordQueue;
use crate::query::{PartitionFilter, TrackerShared};
use crate::Record;

/// The user closure of [`Client::query_foreach`](crate::Client::query_foreach).
///
/// Invoked inline from the node streams — concurrently, one invocation per
/// node at a time — hence `Send + Sync`. Async so the user can await inside
/// (a write, a channel send); the node stream awaits the returned future
/// before committing the record's cursor. Type-erased so the stream engine
/// stays non-generic: one small future allocation per record. Resolving to
/// `false` aborts the query, like the C client's callback contract.
pub type QueryCallback = Box<dyn Fn(Result<Record>) -> BoxFuture<'static, bool> + Send + Sync>;

/// Where a query's records go: the channel behind a [`Recordset`], or a
/// user callback invoked inline from the node streams.
///
/// This is the seam that lets both delivery styles share the whole query
/// engine — tracker, rounds, retries, parsing — with the mode decided once,
/// at the `Client` entry point.
#[derive(Clone)]
pub enum QuerySink {
    /// Buffered delivery: records flow through the recordset's channel and
    /// the resume cursor is committed at the consumer edge.
    Channel(Arc<RecordQueue>),
    /// Inline delivery: the callback runs on the node task and the resume
    /// cursor commits the moment its future resolves — delivery and commit
    /// are atomic, so this mode is exactly-once by construction.
    Callback(Arc<CallbackCtx>),
}

impl QuerySink {
    pub(crate) fn tracker(&self) -> &TrackerShared {
        match self {
            QuerySink::Channel(rs) => &rs.tracker,
            QuerySink::Callback(ctx) => &ctx.tracker,
        }
    }

    pub(crate) fn task_id(&self) -> u64 {
        match self {
            QuerySink::Channel(rs) => rs.task_id(),
            QuerySink::Callback(ctx) => ctx.task_id.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn reset_task_id(&self) {
        match self {
            QuerySink::Channel(rs) => rs.reset_task_id(),
            QuerySink::Callback(ctx) => ctx.task_id.store(rand::random::<u64>(), Ordering::Relaxed),
        }
    }

    pub(crate) fn is_active(&self) -> bool {
        match self {
            QuerySink::Channel(rs) => rs.is_active(),
            QuerySink::Callback(ctx) => ctx.active.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn close(&self) {
        match self {
            QuerySink::Channel(rs) => rs.close(),
            QuerySink::Callback(ctx) => ctx.active.store(false, Ordering::Relaxed),
        }
    }

    pub(crate) fn set_instances(&self, count: usize) {
        match self {
            QuerySink::Channel(rs) => rs.set_instances(count),
            QuerySink::Callback(ctx) => ctx.instances.store(count, Ordering::Relaxed),
        }
    }

    pub(crate) fn signal_end(&self) {
        match self {
            QuerySink::Channel(rs) => rs.signal_end(),
            QuerySink::Callback(ctx) => {
                if ctx.instances.fetch_sub(1, Ordering::Relaxed) == 1 {
                    ctx.active.store(false, Ordering::Relaxed);
                }
            }
        }
    }

    /// Delivers a stream error. Channel mode enqueues it; callback mode
    /// invokes the callback inline (a `false` return aborts, as for records).
    /// Stream-termination "errors" are internal signals — a cancelled or
    /// aborted stream reporting its own teardown — and are not delivered.
    /// Neither is any error once the callback has stopped the query: it is
    /// not called again.
    pub(crate) async fn err(&self, e: Error) {
        if matches!(e.kind(), crate::ErrorKind::StreamTerminated) {
            return;
        }
        match self {
            QuerySink::Channel(rs) => rs.err(e).await,
            QuerySink::Callback(ctx) => {
                if !ctx.active.load(Ordering::Relaxed) {
                    return;
                }
                if !ctx.call(Err(e)).await {
                    ctx.active.store(false, Ordering::Relaxed);
                }
            }
        }
    }

    /// Delivers an error that terminates the query. In callback mode it is
    /// also recorded as the terminal status that `QueryHandle::wait` reports;
    /// [`Error`] is not `Clone`, so the handle's copy keeps the message while
    /// the callback receives the original.
    pub(crate) async fn fatal(&self, e: Error) {
        if let QuerySink::Callback(ctx) = self {
            // A query its caller stopped ends without an error: what a node
            // answers after that is not the end of the query.
            if !ctx.active.load(Ordering::Relaxed) {
                return;
            }
            let copy = Error::client_error(e.to_string());
            ctx.terminal.lock().get_or_insert(copy);
        }
        self.err(e).await;
    }

    /// The task that read a node's answer died: a panic, in the callback of
    /// the caller or in the client. In callback mode the error is what
    /// [`QueryHandle::wait`] reports and the callback is not called with
    /// it: it may be the one that panicked. Tokio only: async-std passes
    /// the panic of a task on to the one that waits for it.
    #[cfg(feature = "rt-tokio")]
    pub(crate) async fn task_died(&self, e: Error) {
        match self {
            QuerySink::Channel(_) => self.fatal(e).await,
            QuerySink::Callback(ctx) => {
                ctx.terminal.lock().get_or_insert(e);
                ctx.active.store(false, Ordering::Relaxed);
            }
        }
    }
}

/// Stops the query when the callback panics, where it is called or where it
/// is awaited: the unwinding drops this.
struct StopOnPanic<'a>(&'a AtomicBool);

impl Drop for StopOnPanic<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(false, Ordering::Relaxed);
        }
    }
}

/// The engine state of a callback-mode query: what [`Recordset`] is to the
/// channel mode, minus the channel.
pub struct CallbackCtx {
    pub(crate) callback: QueryCallback,
    pub(crate) tracker: Arc<TrackerShared>,
    active: AtomicBool,
    instances: AtomicUsize,
    task_id: AtomicU64,
    terminal: parking_lot::Mutex<Option<Error>>,
}

impl CallbackCtx {
    /// Calls the callback of the caller. One that panics has stopped its
    /// query at that moment: no task calls it again, with a record of
    /// another node or with an error.
    pub(crate) async fn call(&self, row: Result<crate::Record>) -> bool {
        let _stop = StopOnPanic(&self.active);
        (self.callback)(row).await
    }

    pub(crate) fn new(callback: QueryCallback, tracker: Arc<TrackerShared>) -> Self {
        CallbackCtx {
            callback,
            tracker,
            active: AtomicBool::new(true),
            instances: AtomicUsize::new(0),
            task_id: AtomicU64::new(rand::random::<u64>()),
            terminal: parking_lot::Mutex::new(None),
        }
    }
}

impl std::fmt::Debug for CallbackCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CallbackCtx")
            .field("active", &self.active)
            .field("task_id", &self.task_id)
            .finish_non_exhaustive()
    }
}

/// Handle to a running [`Client::query_foreach`](crate::Client::query_foreach).
///
/// A drop of the handle **detaches** it: the query continues, and the client
/// calls the callback until the query ends. The handle controls the query
/// and does not keep it alive. Use [`cancel`](Self::cancel) to stop the
/// query, and [`wait`](Self::wait) to wait for its end.
#[derive(Debug)]
pub struct QueryHandle {
    pub(crate) ctx: Arc<CallbackCtx>,
    /// Taken by the first `wait`; later waits report the stored terminal
    /// status directly.
    pub(crate) task: Option<aerospike_rt::task::JoinHandle<()>>,
}

impl QueryHandle {
    /// Stops the query. Each node stream stops after its current callback
    /// call returns, and the client discards its connection. A cancel takes
    /// effect within one record.
    pub fn cancel(&self) {
        self.ctx.active.store(false, Ordering::Relaxed);
    }

    /// Whether the query still runs.
    pub fn is_active(&self) -> bool {
        self.ctx.active.load(Ordering::Relaxed)
    }

    /// Waits for the query to end (complete, fail or stop on a cancel) and
    /// returns its final status. The callback already got the stream errors.
    /// The error returned here is the one that ended the query, if any. The
    /// caller can still use the handle after this call, for example for
    /// [`partition_filter`](Self::partition_filter).
    ///
    /// A query that the callback stopped by returning `false` ends with
    /// `Ok`, and the client does not call the callback again. A query whose
    /// callback panicked ends with the error of that panic, and the client
    /// does not call the callback again. A query that a node refused ends
    /// with the error of that node.
    pub async fn wait(&mut self) -> Result<()> {
        if let Some(task) = self.task.take() {
            #[cfg(feature = "rt-tokio")]
            task.await
                .map_err(|e| Error::client_error(format!("query task failed: {e}")))?;
            #[cfg(feature = "rt-async-std")]
            task.await;
        }

        match self.ctx.terminal.lock().take() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Returns the resume cursor when the query is no longer active. The
    /// [`PartitionFilter`] follows the same rules as
    /// [`Recordset::partition_filter`](crate::Recordset::partition_filter).
    /// The client commits the cursor as each callback call returns. A
    /// resume after [`cancel`](Self::cancel) is therefore exactly-once: it
    /// loses no record and gives none twice.
    pub fn partition_filter(&self) -> Option<PartitionFilter> {
        if !self.is_active() {
            return Some(self.ctx.tracker.partition_filter());
        }
        None
    }
}
