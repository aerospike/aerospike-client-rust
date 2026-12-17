// Copyright 2015-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations under
// the License.

//! Multi-record transactions (MRT).

use crate::locks::{lock, read, write};
use crate::txn_rules::{Phase, Refusal};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Poll, Waker};
use std::time::Duration;

use crate::errors::{Error, Result};
use crate::Key;
use crate::ResultCode;

static TXN_RANDOM_STATE: AtomicI64 = AtomicI64::new(0);

fn ensure_initialized() {
    // Use compare_exchange to set initial state from system time once.
    // If already set (non-zero), this is a no-op.
    let _ = TXN_RANDOM_STATE.compare_exchange(
        0,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as i64,
        Ordering::SeqCst,
        Ordering::Relaxed,
    );
}

fn create_txn_id() -> i64 {
    ensure_initialized();
    // xorshift64* doesn't generate zeroes.
    loop {
        let old_state = TXN_RANDOM_STATE.load(Ordering::SeqCst);
        let mut new_state = old_state;
        new_state ^= new_state >> 12;
        new_state ^= new_state << 25;
        new_state ^= new_state >> 27;

        if TXN_RANDOM_STATE
            .compare_exchange(old_state, new_state, Ordering::SeqCst, Ordering::Relaxed)
            .is_ok()
        {
            return new_state;
        }
    }
}

/// Transaction state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    /// The transaction is open and accepts commands.
    Open,
    /// The commit verified the transaction: it checked the record versions.
    Verified,
    /// The transaction is committed.
    Committed,
    /// The transaction is aborted.
    Aborted,
    /// A commit failed with an **in-doubt** outcome. The request that marks
    /// the transaction for roll forward possibly reached the server, so
    /// the server possibly rolls the transaction forward.
    ///
    /// In this state the client refuses [`Client::abort`](crate::Client::abort),
    /// because a rollback could discard writes that the server commits.
    /// The caller can call [`Client::commit`](crate::Client::commit) again,
    /// and that is the only way for the client to settle the transaction.
    /// A commit failure that is not in doubt never gives this state: the
    /// transaction stays [`Verified`](Self::Verified), and the caller can
    /// abort it.
    CommitFailed,
}

/// Message of the error that [`Client::abort`](crate::Client::abort)
/// returns for a transaction in [`TxnState::CommitFailed`].
pub const COMMIT_FAILED_ABORT_MESSAGE: &str =
    "Abort not allowed because a commit already failed on this transaction with an in-doubt outcome";

/// Message of the error that [`Client::commit`](crate::Client::commit) and
/// [`Client::abort`](crate::Client::abort) return while a command of the
/// transaction still runs.
///
/// A command whose future the caller dropped does not run. The node tasks
/// of a dropped `Concurrency::Parallel` batch stop a moment after the drop,
/// and the commit and the abort wait for them. The client refuses the call
/// with this message only when a task has not stopped within the total
/// timeout of the roll policy (one second when that timeout is 0).
pub const COMMANDS_RUNNING_MESSAGE: &str =
    "Commit or abort not allowed while commands of this transaction are still running";

/// Message of the error that [`Client::commit`](crate::Client::commit) and
/// [`Client::abort`](crate::Client::abort) return while another commit or
/// abort of the transaction runs.
pub const END_RUNNING_MESSAGE: &str = "A commit or an abort of this transaction is already running";

fn command_refused(refusal: Refusal) -> Error {
    Error::client_error(match refusal {
        Refusal::Ended => "Issuing commands to this transaction is forbidden because it has been ended by a commit or abort",
        Refusal::Ending => "Issuing commands to this transaction is forbidden because it is being committed or aborted",
        Refusal::Running | Refusal::Stopping => "Issuing commands to this transaction is forbidden because too many of its commands are running",
    })
}

fn end_refused(refusal: Refusal) -> Error {
    match refusal {
        Refusal::Running | Refusal::Stopping => Error::txn_failed(COMMANDS_RUNNING_MESSAGE),
        Refusal::Ending | Refusal::Ended => Error::txn_failed(END_RUNNING_MESSAGE),
    }
}

/// How long a commit or an abort waits for the tasks of a dropped batch to
/// stop when its policy has no total timeout. A task stops at its next
/// wait, so the wait is short unless a hook of the caller blocks.
const STOP_WAIT: Duration = Duration::from_secs(1);

/// A command of a transaction that is running. Dropped when the command is
/// over, however it ended, and when its future is dropped.
#[derive(Debug)]
pub(crate) struct Running(Arc<Txn>);

impl Drop for Running {
    fn drop(&mut self) {
        let mut phase = lock(&self.0.phase);
        *phase = phase.leave_command();
    }
}

/// The tasks of one batch whose nodes are asked at once, each from a task of
/// its own. Each task is a command of the transaction while its batch is
/// awaited. When the caller drops the batch the group is dropped with it:
/// the tasks that have not ended are counted as stopping from then on, in
/// one step with the drop, so a commit or an abort made right after it
/// waits for them and is not refused.
#[cfg(feature = "rt-tokio")]
#[derive(Debug)]
pub(crate) struct Group {
    txn: Arc<Txn>,
    state: Arc<GroupState>,
}

/// Read and changed only with the lock of the transaction's phase held.
#[cfg(feature = "rt-tokio")]
#[derive(Debug, Default)]
struct GroupState {
    /// The tasks of the group that have not ended.
    alive: std::sync::atomic::AtomicU32,
    /// The caller dropped the batch.
    abandoned: AtomicBool,
}

/// One task of a [`Group`], counted in the transaction until it is dropped.
#[cfg(feature = "rt-tokio")]
#[derive(Debug)]
pub(crate) struct Member {
    txn: Arc<Txn>,
    state: Arc<GroupState>,
}

#[cfg(feature = "rt-tokio")]
impl Group {
    pub(crate) fn new(txn: &Arc<Txn>) -> Self {
        Self { txn: txn.clone(), state: Arc::default() }
    }

    /// A task of the batch starts. `None` when the transaction takes no
    /// command, which the batch itself, a command of it, rules out.
    pub(crate) fn enter(&self) -> Option<Member> {
        let mut phase = lock(&self.txn.phase);
        *phase = phase.enter_command().ok()?;
        self.state.alive.fetch_add(1, Ordering::Relaxed);
        drop(phase);
        Some(Member { txn: self.txn.clone(), state: self.state.clone() })
    }
}

#[cfg(feature = "rt-tokio")]
impl Drop for Group {
    fn drop(&mut self) {
        let mut phase = lock(&self.txn.phase);
        self.state.abandoned.store(true, Ordering::Relaxed);
        *phase = phase.abandon(self.state.alive.load(Ordering::Relaxed));
    }
}

#[cfg(feature = "rt-tokio")]
impl Drop for Member {
    fn drop(&mut self) {
        let mut phase = lock(&self.txn.phase);
        self.state.alive.fetch_sub(1, Ordering::Relaxed);
        if self.state.abandoned.load(Ordering::Relaxed) {
            *phase = phase.leave_stopping();
            let stopped = phase.stopping == 0;
            drop(phase);
            if stopped {
                self.txn.wake_ends();
            }
        } else {
            *phase = phase.leave_command();
        }
    }
}

/// The commit or the abort of a transaction that is running.
#[derive(Debug)]
pub(crate) struct Ending(Arc<Txn>);

impl Drop for Ending {
    fn drop(&mut self) {
        let mut phase = lock(&self.0.phase);
        *phase = phase.leave_end();
    }
}

/// Transaction commit status code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitStatus {
    /// Commit succeeded.
    Ok,
    /// Already committed.
    AlreadyCommitted,
    /// The client abandoned the roll forward. The server commits the
    /// transaction later.
    ///
    /// `Client::commit` does not return this variant. It fails with
    /// [`CommitErrorType::RollForwardAbandoned`], so that the error keeps
    /// its cause. The variant stays so that existing matches on this enum
    /// compile.
    RollForwardAbandoned,
    /// The client rolled the transaction forward, but abandoned the close.
    CloseAbandoned,
}

/// Transaction abort status code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AbortStatus {
    /// Abort succeeded.
    Ok,
    /// Already aborted.
    AlreadyAborted,
    /// The client abandoned the roll back. The server aborts the transaction
    /// later.
    RollBackAbandoned,
    /// The client rolled the transaction back, but abandoned the close.
    CloseAbandoned,
    /// The client refused the abort, because a commit of this transaction
    /// already failed with an in-doubt outcome ([`TxnState::CommitFailed`]).
    /// See [`COMMIT_FAILED_ABORT_MESSAGE`].
    /// [`Client::abort`](crate::Client::abort) reports this as an error with
    /// `ClientResultCode::TxnFailed`. The variant exists for parity with the
    /// other Aerospike clients.
    CommitFailed,
}

/// Transaction commit error status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitErrorType {
    /// The verify failed, and the client aborted the transaction.
    VerifyFail,
    /// The verify failed. The client aborted the transaction, but abandoned
    /// the close.
    VerifyFailCloseAbandoned,
    /// The verify failed, and the client abandoned the abort.
    VerifyFailAbortAbandoned,
    /// The client abandoned the mark for roll forward.
    MarkRollForwardAbandoned,
    /// The client abandoned the roll forward. The writes are not visible
    /// yet.
    RollForwardAbandoned,
}

impl std::fmt::Display for CommitErrorType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::VerifyFail => write!(f, "Transaction verify failed. Transaction aborted."),
            Self::VerifyFailCloseAbandoned => write!(
                f,
                "Transaction verify failed. Transaction aborted. Transaction client close abandoned. Server will eventually close the Transaction."
            ),
            Self::VerifyFailAbortAbandoned => write!(
                f,
                "Transaction verify failed. Transaction client abort abandoned. Server will eventually abort the Transaction."
            ),
            Self::MarkRollForwardAbandoned => write!(
                f,
                "Transaction client mark roll forward abandoned. Server will eventually abort the Transaction."
            ),
            Self::RollForwardAbandoned => write!(
                f,
                "Transaction client roll forward abandoned. The writes are not yet visible. Server will eventually commit the Transaction."
            ),
        }
    }
}

/// A read inside a transaction: its key and the record version the server
/// reported for it, if any.
type TxnRead = (Key, Option<u64>);

/// A multi-record transaction.
///
/// Every command in the transaction must use the same namespace.
///
/// The caller can drop the future of a command before its answer (a
/// timeout or a `select!` around the call). The server possibly applied the
/// write of that command. The transaction counts the write as in doubt, and
/// the commit or the abort settles it with the other writes.
///
/// A read that finds no record is also a read of the transaction. So is a
/// write that the server refuses for what the record is (create-only on a
/// record that exists, update-only on one that does not, a generation that
/// does not match). The commit verifies each of them, so it fails when
/// another client created or changed that record.
///
/// Call [`Client::commit`](crate::Client::commit) or
/// [`Client::abort`](crate::Client::abort) after the commands of the
/// transaction are complete. While a command of the transaction runs, or
/// while another commit or abort of it runs, both fail with
/// `ClientResultCode::TxnFailed` and send nothing. A command made while a
/// commit or an abort runs fails too.
///
/// The default transaction timeout of the client is zero. With zero, the
/// server uses its `transaction-duration` configuration as the timeout
/// (default 10 seconds).
pub struct Txn {
    id: i64,
    reads: RwLock<HashMap<[u8; 20], TxnRead>>,
    writes: RwLock<HashMap<[u8; 20], Key>>,
    /// The state, whether a commit or an abort is running, and how many
    /// commands are: one lock, so that the three are read and changed
    /// together. The rules are `txn_rules::Phase`.
    phase: Mutex<Phase>,
    /// The commits and aborts that wait for the tasks of a dropped batch to
    /// stop. A waker is put here with the lock of the phase held.
    end_waiters: Mutex<Vec<Waker>>,
    namespace: RwLock<Option<String>>,
    timeout: u32,
    pub(crate) deadline: AtomicI32,
    write_in_doubt: AtomicBool,
    /// A command that makes the monitor record was sent and not answered.
    monitor_in_doubt: AtomicBool,
    /// The roll of a commit or of an abort was answered for every write, and
    /// the monitor is closed or needs no close. Until then the same call,
    /// made again, goes on with the roll.
    end_finished: AtomicBool,
    in_doubt: AtomicBool,
}

/// The whole seconds of a timeout, as the transaction keeps them: at most
/// what the field of the request holds.
const fn whole_seconds(timeout: Duration) -> u32 {
    let seconds = timeout.as_secs();
    if seconds > u32::MAX as u64 {
        u32::MAX
    } else {
        seconds as u32
    }
}

impl std::fmt::Debug for Txn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Txn")
            .field("id", &self.id)
            .field("state", &self.state())
            .field("namespace", &*read(&self.namespace))
            .field("timeout", &self.timeout)
            .field("deadline", &self.deadline.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

/// Two transactions are the same transaction when they carry the same id.
impl PartialEq for Txn {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for Txn {}

impl Txn {
    /// Creates a transaction with a random transaction id.
    pub fn new() -> Self {
        Self {
            id: create_txn_id(),
            reads: RwLock::new(HashMap::with_capacity(16)),
            writes: RwLock::new(HashMap::with_capacity(16)),
            phase: Mutex::new(Phase::new()),
            end_waiters: Mutex::new(Vec::new()),
            namespace: RwLock::new(None),
            timeout: 0,
            deadline: AtomicI32::new(0),
            write_in_doubt: AtomicBool::new(false),
            monitor_in_doubt: AtomicBool::new(false),
            end_finished: AtomicBool::new(false),
            in_doubt: AtomicBool::new(false),
        }
    }

    /// Creates a transaction with room for this many reads and writes.
    pub fn with_capacity(reads_capacity: usize, writes_capacity: usize) -> Self {
        let reads_capacity = reads_capacity.max(16);
        let writes_capacity = writes_capacity.max(16);

        Self {
            id: create_txn_id(),
            reads: RwLock::new(HashMap::with_capacity(reads_capacity)),
            writes: RwLock::new(HashMap::with_capacity(writes_capacity)),
            phase: Mutex::new(Phase::new()),
            end_waiters: Mutex::new(Vec::new()),
            namespace: RwLock::new(None),
            timeout: 0,
            deadline: AtomicI32::new(0),
            write_in_doubt: AtomicBool::new(false),
            monitor_in_doubt: AtomicBool::new(false),
            end_finished: AtomicBool::new(false),
            in_doubt: AtomicBool::new(false),
        }
    }

    /// Returns the transaction id.
    pub const fn id(&self) -> i64 {
        self.id
    }

    /// Returns the transaction state.
    pub fn state(&self) -> TxnState {
        lock(&self.phase).state
    }

    /// Set the transaction state.
    ///
    /// Hidden: a test hook for language bindings that need to force a
    /// non-open state without a cluster. `commit` and `abort` drive the
    /// transitions in real use.
    #[doc(hidden)]
    pub fn set_state(&self, state: TxnState) {
        lock(&self.phase).state = state;
    }

    /// A command of the transaction starts. It is counted as running until
    /// the guard is dropped, and no commit and no abort starts before that.
    /// Refused when the transaction is not open, or while a commit or an
    /// abort of it is running.
    pub(crate) fn enter_command(self: &Arc<Self>) -> Result<Running> {
        let mut phase = lock(&self.phase);
        *phase = phase.enter_command().map_err(command_refused)?;
        drop(phase);
        Ok(Running(self.clone()))
    }

    /// A commit or an abort starts, and is the one that runs until the guard
    /// is dropped. Refused while a command of the transaction is running, or
    /// another commit or abort is.
    // The client's calls wait for stopping tasks: `wait_to_end`.
    #[cfg(test)]
    pub(crate) fn enter_end(self: &Arc<Self>) -> Result<Ending> {
        let mut phase = lock(&self.phase);
        *phase = phase.enter_end().map_err(end_refused)?;
        drop(phase);
        Ok(Ending(self.clone()))
    }

    /// A commit or an abort starts, and is the one that runs until the guard
    /// is dropped. It first waits for the tasks of a batch that its caller dropped: they
    /// were told to stop, and the caller has nothing to wait for them with.
    /// A command that a caller still runs is not waited for. The wait is at
    /// most `total_timeout` (in milliseconds; a second when 0): after it the
    /// call is refused as it is beside a running command.
    pub(crate) async fn wait_to_end(self: &Arc<Self>, total_timeout: u32) -> Result<Ending> {
        let entered = std::future::poll_fn(|cx| {
            let mut phase = lock(&self.phase);
            match phase.enter_end() {
                Ok(after) => {
                    *phase = after;
                    Poll::Ready(Ok(()))
                }
                // With the lock of the phase held: the task that stops takes
                // it before it wakes, so it finds this waker.
                Err(Refusal::Stopping) => {
                    lock(&self.end_waiters).push(cx.waker().clone());
                    Poll::Pending
                }
                Err(refusal) => Poll::Ready(Err(end_refused(refusal))),
            }
        });
        let limit = match total_timeout {
            0 => STOP_WAIT,
            millis => Duration::from_millis(u64::from(millis)),
        };
        match aerospike_rt::timeout(limit, entered).await {
            Ok(entered) => entered.map(|()| Ending(self.clone())),
            Err(_) => Err(end_refused(Refusal::Stopping)),
        }
    }

    /// The last task that was stopping has stopped.
    #[cfg(feature = "rt-tokio")]
    fn wake_ends(&self) {
        let waiters = std::mem::take(&mut *lock(&self.end_waiters));
        for waiter in waiters {
            waiter.wake();
        }
    }

    /// Process the results of a record read. For internal use only.
    pub(crate) fn on_read(&self, key: &Key, version: Option<u64>) {
        if let Some(ver) = version {
            let mut reads = write(&self.reads);
            reads.insert(key.digest, (key.clone(), Some(ver)));
        }
    }

    /// Returns the record version that the transaction read for `key`.
    pub fn get_read_version(&self, key: &Key) -> Option<u64> {
        let reads = read(&self.reads);
        reads.get(&key.digest).and_then(|(_, v)| *v)
    }

    /// Whether the transaction has a read for `key`.
    pub fn read_exists_for_key(&self, key: &Key) -> bool {
        let reads = read(&self.reads);
        reads.contains_key(&key.digest)
    }

    /// Returns every read key with its version.
    pub fn get_reads(&self) -> Vec<(Key, Option<u64>)> {
        let reads = read(&self.reads);
        reads.values().cloned().collect()
    }

    /// Process the results of a record write. For internal use only.
    pub(crate) fn on_write(&self, key: &Key, version: Option<u64>, result_code: ResultCode) {
        if version.is_some() {
            let mut reads = write(&self.reads);
            reads.insert(key.digest, (key.clone(), version));
        } else if result_code == ResultCode::Ok {
            let mut reads = write(&self.reads);
            reads.remove(&key.digest);
            let mut writes = write(&self.writes);
            writes.insert(key.digest, key.clone());
        }
    }

    /// Add key to write hash when write command is in doubt (usually caused by timeout).
    pub(crate) fn on_write_in_doubt(&self, key: &Key) {
        self.write_in_doubt.store(true, Ordering::Relaxed);
        write(&self.writes).insert(key.digest, key.clone());
        write(&self.reads).remove(&key.digest);
    }

    /// Returns every write key.
    pub fn get_writes(&self) -> Vec<Key> {
        let writes = read(&self.writes);
        writes.values().cloned().collect()
    }

    /// Whether the transaction has a write for `key`.
    pub fn write_exists_for_key(&self, key: &Key) -> bool {
        let writes = read(&self.writes);
        writes.contains_key(&key.digest)
    }

    /// Returns the namespace of the transaction, when a command has set it.
    pub fn namespace(&self) -> Option<String> {
        read(&self.namespace).clone()
    }

    /// Verify current transaction state and namespace for a future command,
    /// and count the command as running until the guard is dropped.
    pub(crate) fn prepare_read(self: &Arc<Self>, ns: &str) -> Result<Running> {
        let running = self.enter_command()?;
        self.set_namespace(ns)?;
        Ok(running)
    }

    /// Checks that the transaction state allows another command.
    pub fn verify_command(&self) -> Result<()> {
        let phase = *lock(&self.phase);
        phase.enter_command().map(|_| ()).map_err(command_refused)
    }

    /// Set transaction namespace only if doesn't already exist.
    /// If namespace already exists, verify new namespace is the same.
    pub(crate) fn set_namespace(&self, ns: &str) -> Result<()> {
        let mut guard = write(&self.namespace);
        match &*guard {
            None => {
                *guard = Some(ns.to_string());
                Ok(())
            }
            Some(existing) if existing == ns => Ok(()),
            Some(existing) => Err(Error::client_error(format!(
                "Namespace must be the same for all commands in the Transaction. orig: {existing} new: {ns}"
            ))),
        }
    }

    /// Returns the transaction timeout.
    pub fn timeout(&self) -> Duration {
        Duration::from_secs(u64::from(self.timeout))
    }

    /// Returns the transaction with its timeout set. Commands share a `Txn`
    /// as `Arc<Txn>`, so set the timeout here, at construction:
    /// `Arc::new(Txn::new().with_timeout(t))`. With zero (the default), the
    /// `transaction-duration` of the server applies. The client sends the
    /// timeout in whole seconds, and sends a timeout of more than `u32::MAX`
    /// seconds as `u32::MAX`.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = whole_seconds(timeout);
        self
    }

    /// Sets the transaction timeout in place.
    ///
    /// Hidden: for language bindings that expose the timeout as a settable
    /// attribute on an already-constructed transaction. Needs unique access,
    /// so it cannot change a transaction that commands already share (reach
    /// it through `Arc::get_mut`). Rust code sets the timeout at construction
    /// with [`with_timeout`](Self::with_timeout).
    #[doc(hidden)]
    pub const fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = whole_seconds(timeout);
    }

    /// Get raw timeout value in seconds (for protocol encoding).
    pub(crate) const fn timeout_secs(&self) -> u32 {
        self.timeout
    }

    /// Whether the outcome of the transaction is in doubt.
    pub fn in_doubt(&self) -> bool {
        self.in_doubt.load(Ordering::Relaxed)
    }

    /// Set transaction in-doubt status.
    #[doc(hidden)] // test support, not a stable API
    pub fn set_in_doubt(&self, in_doubt: bool) {
        self.in_doubt.store(in_doubt, Ordering::Relaxed);
    }

    /// Whether a write of this transaction is in doubt: the client sent it
    /// and got no answer (a timeout, a closed connection or a dropped
    /// future), so the write possibly reached the server. This includes a
    /// write of the roll of a commit or an abort.
    pub fn write_in_doubt(&self) -> bool {
        self.write_in_doubt.load(Ordering::Relaxed)
    }

    /// Return if the MRT monitor record should be closed/deleted: when it
    /// exists, or may exist because the command that makes it was sent and
    /// not answered, and no write is in doubt.
    pub(crate) fn close_monitor(&self) -> bool {
        (self.monitor_exists() || self.monitor_in_doubt.load(Ordering::Relaxed))
            && !self.write_in_doubt.load(Ordering::Relaxed)
    }

    /// Whether the commit or the abort that ended the transaction did all
    /// of its work: every write rolled, the monitor closed.
    pub(crate) fn end_finished(&self) -> bool {
        self.end_finished.load(Ordering::Relaxed)
    }

    pub(crate) fn set_end_finished(&self) {
        self.end_finished.store(true, Ordering::Relaxed);
    }

    /// A command that adds keys to the monitor record was sent and not
    /// answered: the server may have made the record.
    pub(crate) fn on_monitor_in_doubt(&self) {
        self.monitor_in_doubt.store(true, Ordering::Relaxed);
    }

    /// Whether the monitor record of the transaction exists.
    pub fn monitor_exists(&self) -> bool {
        self.deadline.load(Ordering::Relaxed) != 0
    }

    /// Get the deadline value (for protocol encoding).
    pub(crate) fn get_deadline(&self) -> i32 {
        self.deadline.load(Ordering::Relaxed)
    }

    /// Set the deadline value from parsed response.
    pub(crate) fn set_deadline(&self, deadline: i32) {
        self.deadline.store(deadline, Ordering::Relaxed);
    }

    /// Clear transaction. Remove all tracked keys and reset transient flags.
    pub(crate) fn clear(&self) {
        *write(&self.namespace) = None;
        self.deadline.store(0, Ordering::Relaxed);
        self.write_in_doubt.store(false, Ordering::Relaxed);
        self.monitor_in_doubt.store(false, Ordering::Relaxed);
        self.in_doubt.store(false, Ordering::Relaxed);
        write(&self.reads).clear();
        write(&self.writes).clear();
    }
}

impl Default for Txn {
    fn default() -> Self {
        Self::new()
    }
}

/// Generate the transaction monitor key.
pub(crate) fn get_txn_monitor_key(txn: &Txn) -> Option<Key> {
    txn.namespace().map(|ns| {
        Key::new(ns, "<ERO~MRT".to_string(), crate::Value::Int(txn.id()))
            .expect("Failed to create transaction monitor key")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A timeout of more seconds than the field holds is the longest one,
    /// not what is left of it after the cut.
    #[test]
    fn a_timeout_too_long_for_its_field_is_the_longest_one() {
        let too_long = Duration::from_secs(u64::from(u32::MAX) + 6);
        assert_eq!(Txn::new().with_timeout(too_long).timeout_secs(), u32::MAX);
        let mut txn = Txn::new();
        txn.set_timeout(too_long);
        assert_eq!(txn.timeout_secs(), u32::MAX);
        txn.set_timeout(Duration::from_secs(u64::from(u32::MAX)));
        assert_eq!(txn.timeout_secs(), u32::MAX);
        assert_eq!(Txn::new().with_timeout(Duration::from_secs(30)).timeout_secs(), 30);
    }

    #[test]
    fn commit_failed_rejects_further_commands() {
        let txn = Arc::new(Txn::new());
        txn.set_state(TxnState::CommitFailed);
        let err = txn
            .verify_command()
            .expect_err("a CommitFailed transaction must not accept commands");
        assert!(err.to_string().contains("ended by a commit or abort"));
        assert!(txn.prepare_read("test").is_err());
    }

    /// The guards count: a command holds a commit back until it is dropped,
    /// a commit holds commands back, and a command that was refused for its
    /// namespace is not left counted.
    #[test]
    fn the_guards_give_back_what_they_took() {
        let txn = Arc::new(Txn::new());
        let first = txn.prepare_read("test").expect("the transaction is open");
        let second = txn.enter_command().expect("the transaction is open");
        assert!(txn.prepare_read("other").is_err());
        drop(first);
        let err = txn.enter_end().expect_err("a command is running");
        assert!(err.to_string().contains(COMMANDS_RUNNING_MESSAGE), "{err}");
        drop(second);

        let ending = txn.enter_end().expect("nothing is running");
        let err = txn.enter_end().expect_err("an end is running");
        assert!(err.to_string().contains(END_RUNNING_MESSAGE), "{err}");
        let err = txn.verify_command().expect_err("an end is running");
        assert!(err.to_string().contains("being committed or aborted"), "{err}");
        assert!(txn.enter_command().is_err());
        drop(ending);
        drop(txn.enter_command().expect("the end is over"));
        drop(txn.enter_end().expect("the command is over"));
    }

    /// The tasks of a batch are commands while the batch is awaited. Once it
    /// is dropped, an end waits for the ones that have not stopped, and a
    /// task that ended before the drop is not counted twice.
    #[cfg(feature = "rt-tokio")]
    #[tokio::test]
    async fn an_end_waits_for_the_tasks_of_a_dropped_batch() {
        let txn = Arc::new(Txn::new());
        let group = Group::new(&txn);
        let (first, second, third) = (group.enter().unwrap(), group.enter().unwrap(), group.enter().unwrap());
        // Awaited: a command like any other, and an end does not wait.
        let err = txn.wait_to_end(5000).await.expect_err("the batch is awaited");
        assert!(err.to_string().contains(COMMANDS_RUNNING_MESSAGE), "{err}");
        drop(first);

        // Dropped: the two that are left are stopping, with no step between.
        drop(group);
        let phase = *lock(&txn.phase);
        assert_eq!((phase.running, phase.stopping), (0, 2));
        let waiting = tokio::spawn({
            let txn = txn.clone();
            async move { txn.wait_to_end(5000).await.map(drop) }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "the end did not wait");
        drop(second);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished(), "the end did not wait for the last task");
        drop(third);
        waiting.await.unwrap().expect("every task has stopped");
        assert_eq!(*lock(&txn.phase), Phase::new());

        // A task that does not stop is not waited for past the limit.
        let group = Group::new(&txn);
        let stuck = group.enter().unwrap();
        drop(group);
        let err = txn.wait_to_end(50).await.expect_err("the task has not stopped");
        assert!(err.to_string().contains(COMMANDS_RUNNING_MESSAGE), "{err}");
        drop(stuck);
        drop(txn.wait_to_end(50).await.expect("the task has stopped"));
    }

    #[test]
    fn set_timeout_matches_with_timeout() {
        let mut txn = Txn::new();
        assert_eq!(txn.timeout(), Duration::ZERO);
        txn.set_timeout(Duration::from_secs(30));
        assert_eq!(txn.timeout(), Duration::from_secs(30));
        assert_eq!(txn.timeout_secs(), 30);
        assert_eq!(
            Txn::new().with_timeout(Duration::from_secs(30)).timeout_secs(),
            txn.timeout_secs()
        );

        // Sub-second durations truncate to whole seconds on both paths.
        txn.set_timeout(Duration::from_millis(1500));
        assert_eq!(txn.timeout_secs(), 1);
    }

    #[test]
    fn abort_refusal_message_is_verbatim_from_sibling_clients() {
        assert_eq!(
            COMMIT_FAILED_ABORT_MESSAGE,
            "Abort not allowed because a commit already failed on this transaction with an in-doubt outcome"
        );
    }
}
