// Copyright 2015-2026 Aerospike, Inc.
//
// Portions may be licensed to Aerospike, Inc. under one or more contributor
// license agreements.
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

use std::ops::{Deref, DerefMut, Drop};
use std::sync::Arc;

use crate::commands::admin_command::SessionInfo;
use crate::errors::{Error, Result};
use crate::metrics::{CloseReason, NodeMetrics, OpenFailure};
use crate::net::connection::{ConnectPhase, IdleStatus};
use crate::net::sync::{self, AtomicBool, AtomicUsize, Mutex, Ordering};
use crate::net::{Connection, ConnectionState, Host, PasswordHash};
use crate::policy::ClientPolicy;
use aerospike_rt::time::Instant;
use std::collections::VecDeque;

/// Why one `try_make_conn` attempt failed. Only the authentication phase is
/// worth distinguishing: under `for_login_only` it is the one failure a fresh
/// TLS login can fix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptFailure {
    /// The server rejected the session token (expired or revoked).
    Auth,
    /// Anything else: connect, TLS handshake, timeout.
    Other,
}

/// Per-node context for
/// [`ClientPolicy::for_login_only`](crate::ClientPolicy::for_login_only): the
/// data plane runs in cleartext, so the credential exchange has to happen
/// somewhere else. `tls_host` is the node's TLS address, kept for exactly
/// that — logging in again over TLS when the session token expires or is
/// rejected. `session` is the token obtained during node validation, seeded
/// so the first pooled connection does not have to log in at all.
#[derive(Debug, Clone)]
pub struct LoginOnly {
    /// The node's TLS address; only ever used for the credential exchange.
    pub tls_host: Host,
    /// Token from node validation, if validation obtained one.
    pub session: Option<SessionInfo>,
}

/// The most connections a queue sets room aside for when it is built. A
/// queue allowed more grows as they arrive: the limit is a count the caller
/// sets freely, up to "no limit" written as `usize::MAX`.
const PREALLOCATED: usize = 256;

/// The accounting of one queue: the idle items, and the count of slots in
/// use. A slot is in use from the moment it is reserved until it is released,
/// whether its item is idle here, out with a caller, or still being made.
///
/// At every moment `idle items <= reserved <= capacity`, provided each caller
/// keeps the two rules of a slot: an item is parked only by the holder of a
/// reserved slot, and a slot is released once, by its holder, when no item
/// stands for it any more. [`Slot`] keeps the rules for the code that opens
/// connections.
///
/// A queue is closed once, when its node leaves the cluster. From then on it
/// holds no idle item and gives out no slot: an item parked on a slot taken
/// before is given back, for the caller to close.
///
/// Generic so that the proofs can hold a token in place of a connection: see
/// `proofs/client/README.md` at the workspace root.
#[derive(Debug)]
struct Slots<C> {
    idle: Mutex<VecDeque<C>>,
    reserved: AtomicUsize,
    capacity: usize,
    /// Written with `idle` held, so that no item is parked after the items
    /// were taken out at the close.
    closed: AtomicBool,
}

impl<C> Slots<C> {
    fn new(capacity: usize) -> Self {
        Self {
            idle: Mutex::new(VecDeque::with_capacity(capacity.min(PREALLOCATED))),
            reserved: AtomicUsize::new(0),
            capacity,
            closed: AtomicBool::new(false),
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Takes one slot if one is free and the queue is open.
    fn try_reserve(&self) -> bool {
        if self.is_closed() {
            return false;
        }
        let capacity = self.capacity;
        self.reserved
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |reserved| {
                (reserved < capacity).then_some(reserved + 1)
            })
            .is_ok()
    }

    /// Gives one slot up.
    fn release(&self) {
        let _ = self
            .reserved
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |reserved| {
                reserved.checked_sub(1)
            });
    }

    fn reserved(&self) -> usize {
        self.reserved.load(Ordering::Acquire)
    }

    fn len(&self) -> usize {
        sync::lock(&self.idle).len()
    }

    /// Takes the item parked last. Its slot stays reserved, now the caller's.
    fn take_newest(&self) -> Option<C> {
        sync::lock(&self.idle).pop_back()
    }

    /// Parks an item on the slot its caller holds. Gives the item back when
    /// the queue is closed, and when it is full, which the rules of a slot
    /// rule out.
    #[cfg(any(kani, aerospike_loom))]
    fn park(&self, item: C) -> std::result::Result<(), C> {
        self.park_stamped(item, |_| {})
    }

    /// Parks an item as [`park`](Self::park) does, and lets `stamp` mark it
    /// with the time of its return on the way in. The mark is made with the
    /// queue held, so the marks of the idle items follow their order: the
    /// item parked first carries the earliest.
    fn park_stamped(&self, mut item: C, stamp: impl FnOnce(&mut C)) -> std::result::Result<(), C> {
        let mut idle = sync::lock(&self.idle);
        if !self.is_closed() && idle.len() < self.capacity {
            stamp(&mut item);
            idle.push_back(item);
            Ok(())
        } else {
            Err(item)
        }
    }

    /// Closes the queue and takes every idle item, oldest first. Their slots
    /// stay reserved, now the caller's. Nothing is parked from here on.
    fn close(&self) -> Vec<C> {
        let mut idle = sync::lock(&self.idle);
        self.closed.store(true, Ordering::Release);
        idle.drain(..).collect()
    }

    /// Takes the item parked first if `wanted` says so; its slot stays
    /// reserved, now the caller's. A queue in use by another caller at this
    /// moment is not waited for.
    fn try_take_oldest_if(&self, wanted: impl FnOnce(&C) -> bool) -> Oldest<C> {
        let Some(mut idle) = sync::try_lock(&self.idle) else {
            return Oldest::InUse;
        };
        if idle.front().is_some_and(wanted) {
            idle.pop_front().map_or(Oldest::Left, Oldest::Taken)
        } else {
            Oldest::Left
        }
    }
}

/// What [`Slots::try_take_oldest_if`] did.
#[derive(Debug, PartialEq, Eq)]
enum Oldest<C> {
    /// Another caller holds the queue: it was not looked at.
    InUse,
    /// The queue is empty, or its oldest item was not wanted.
    Left,
    Taken(C),
}

/// Queue `index`'s share of `num_conns` connections among `num_queues`
/// queues: an equal share, and one more for the first queues while the
/// division leaves a remainder. The shares add up to `num_conns`.
const fn queue_capacity(num_conns: usize, num_queues: usize, index: usize) -> usize {
    let share = num_conns / num_queues;
    if index < num_conns % num_queues {
        share + 1
    } else {
        share
    }
}

/// The queue looked at after queue `index`, going round.
const fn next_queue(index: usize, num_queues: usize) -> usize {
    if index + 1 >= num_queues {
        0
    } else {
        index + 1
    }
}

/// What tend does with a queue's oldest connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TailAction {
    Leave,
    Retire,
    KeepAlive,
}

/// `may_retire`: closing one more connection keeps the node at or above
/// `min_conns_per_node`.
const fn tail_action(status: IdleStatus, may_retire: bool) -> TailAction {
    match status {
        // Surplus retires when its own clock runs out.
        IdleStatus::Expired if may_retire => TailAction::Retire,
        // Floor-protected and expired (a missed pass) or about to expire:
        // heal it. Never reached while retiring is still allowed, so a
        // probe can never renew a clock the pool is waiting on.
        IdleStatus::Expired | IdleStatus::ExpiringSoon if !may_retire => TailAction::KeepAlive,
        // Fresh, or expiring surplus, which is left to age out.
        _ => TailAction::Leave,
    }
}

/// What one look at a queue's oldest idle connection did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Look {
    /// It was closed, against the count of connections that may be.
    Retired,
    /// It was taken out to be kept alive.
    KeptAlive,
    /// Nothing to do: the queue is empty, its oldest connection is left
    /// alone, or a caller holds the queue.
    Quiet,
}

/// The order of the idle sweep. `look(queue, may_retire)` deals with the
/// oldest idle connection of one queue; `droppable` is how many connections
/// may be closed before the node is down to `min_conns_per_node`.
///
/// The queues are looked at in turn, one connection each, so that the
/// connections to close are spread over them, not taken from the first
/// queues. A full round of quiet looks ends the sweep: every queue was then
/// seen with the count as it stands, since a look that closes a connection
/// starts the round again. `max_looks` only stops a sweep that would not end
/// by itself. Returns the looks taken.
pub fn sweep_queues(
    queues: usize,
    max_looks: usize,
    mut droppable: usize,
    mut look: impl FnMut(usize, bool) -> Look,
) -> usize {
    let mut looks = 0;
    let mut quiet = 0;
    for queue in (0..queues).cycle().take(max_looks) {
        looks += 1;
        match look(queue, droppable > 0) {
            Look::Retired => {
                droppable = droppable.saturating_sub(1);
                quiet = 0;
            }
            Look::KeptAlive => quiet = 0,
            Look::Quiet => {
                quiet += 1;
                if quiet == queues {
                    break;
                }
            }
        }
    }
    looks
}

#[derive(Debug)]
struct SharedQueue {
    /// The idle connections and the count of slots in use.
    slots: Slots<Connection>,
    /// Connections currently handed to a background timeout-recovery task
    /// (they keep their `reserved` slot meanwhile). Read at snapshot time as
    /// the `connections_recovering` gauge.
    recovering: AtomicUsize,
    host: Host,
    policy: ClientPolicy,
    /// The client's one password hash, read at each login: a changed
    /// password is used from the next connection on.
    password_hash: PasswordHash,
    /// Latest session token produced by a successful LOGIN against this
    /// host. Subsequent connections in the same pool authenticate via
    /// AUTHENTICATE with the token instead of paying for a full login.
    /// Cleared on token rejection (server restart / token revocation).
    session: Mutex<Option<SessionInfo>>,
    /// Set when the data plane is cleartext but the login is not
    /// ([`ClientPolicy::for_login_only`](crate::ClientPolicy::for_login_only)).
    /// `None` on every ordinary pool.
    login_only: Option<LoginOnly>,
    /// Per-node metrics sink. Connection-lifecycle counters are recorded here
    /// (no-op when metrics are disabled). `None` in unit tests.
    metrics: Option<Arc<NodeMetrics>>,
    /// The owning cluster's tiered buffer pool; attached to every
    /// connection this queue creates. `None` when pooling is disabled.
    buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
}

#[derive(Debug)]
pub struct Queue(Arc<SharedQueue>);

impl Queue {
    /// Creates a connection pool with a fixed capacity and a password hash
    /// of its own, for a test that has no cluster to take one from.
    #[cfg(test)]
    pub fn with_capacity(
        capacity: usize,
        host: Host,
        policy: ClientPolicy,
        login_only: Option<LoginOnly>,
        metrics: Option<Arc<NodeMetrics>>,
        buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
    ) -> Self {
        let password_hash = PasswordHash::of_tested(&policy);
        Self::with_password_hash(capacity, host, policy, login_only, metrics, buffer_pool, password_hash)
    }

    /// Creates a connection pool with a fixed capacity that logs in with
    /// the given password hash.
    pub(crate) fn with_password_hash(
        capacity: usize,
        host: Host,
        policy: ClientPolicy,
        login_only: Option<LoginOnly>,
        metrics: Option<Arc<NodeMetrics>>,
        buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
        password_hash: PasswordHash,
    ) -> Self {
        let session = Mutex::new(login_only.as_ref().and_then(|l| l.session.clone()));
        let shared = SharedQueue {
            slots: Slots::new(capacity),
            recovering: AtomicUsize::new(0),
            host,
            policy,
            password_hash,
            session,
            login_only,
            metrics,
            buffer_pool,
        };
        Queue(Arc::new(shared))
    }

    /// Per-node metrics sink for this queue, if any.
    fn metrics(&self) -> Option<&Arc<NodeMetrics>> {
        self.0.metrics.as_ref()
    }

    /// Checks if the queue has capacity for another connection.
    /// If so, it will increase the reserved value by one and return true.
    /// Otherwise, return false.
    ///
    /// The caller then owes the queue one `put_back` or one
    /// `reduce_capacity`. Prefer [`reserve`](Self::reserve), which cannot
    /// forget.
    pub fn reserve_capacity(&self) -> bool {
        self.0.slots.try_reserve()
    }

    /// Takes one slot if one is free. The slot is given back when the
    /// [`Slot`] is dropped, unless a connection was put on it first.
    pub fn reserve(&self) -> Option<Slot> {
        self.reserve_capacity().then(|| self.adopt_slot())
    }

    /// A [`Slot`] for a slot that is already reserved and that the caller
    /// holds: that of a connection it took out of the queue.
    fn adopt_slot(&self) -> Slot {
        Slot {
            queue: self.clone(),
            held: true,
        }
    }

    #[cfg(test)]
    fn reserved(&self) -> usize {
        self.0.slots.reserved()
    }

    /// Decreases the reserved value by one, opening up capacity for more connections.
    pub fn reduce_capacity(&self) {
        self.0.slots.release();
    }

    /// Creates a new connection based on the queue's `ClientPolicy`.
    /// It does not check for the capacity of the queue.
    ///
    /// Auth strategy uses the per-pool session-token cache: if the pool
    /// already holds a non-expired session, the new connection
    /// authenticates via AUTHENTICATE with that token; otherwise it does a
    /// full LOGIN and stores the resulting session for the next caller.
    ///
    /// Under
    /// [`for_login_only`](crate::ClientPolicy::for_login_only) this
    /// connection is cleartext and may not carry credentials, so a missing or
    /// expired token is first renewed over a short-lived TLS connection; a
    /// token the server rejects is renewed the same way and the open retried
    /// once.
    pub async fn make_conn(&self) -> Result<Connection> {
        let renewable = self.0.login_only.is_some() && self.0.policy.auth_enabled();
        match self.try_make_conn(self.cached_session()).await {
            Ok(conn) => Ok(conn),
            // The seeded token was expired or revoked. Log in again over TLS
            // and retry once; the credentials still never cross the clear
            // socket.
            Err((AttemptFailure::Auth, _)) if renewable => {
                let renewed = self.renew_login_session().await?;
                self.try_make_conn(Some(renewed)).await.map_err(|(_, e)| e)
            }
            Err((_, err)) => Err(err),
        }
    }

    /// The pool's cached token, if it is still usable.
    fn cached_session(&self) -> Option<SessionInfo> {
        // Snapshot the current session under the lock, then drop the guard
        // before any await so the mutex doesn't get held across .await
        // points (it's a std::sync::Mutex, not async-aware).
        let guard = sync::lock(&self.0.session);
        guard.as_ref().filter(|s| !s.is_expired()).cloned()
    }

    fn store_session(&self, session: SessionInfo) {
        *sync::lock(&self.0.session) = Some(session);
    }

    /// Performs the credential exchange over a short-lived TLS connection to
    /// the node's TLS address and caches the resulting token. The connection
    /// is closed immediately: it exists only to log in.
    async fn renew_login_session(&self) -> Result<SessionInfo> {
        let login = self
            .0
            .login_only
            .as_ref()
            .expect("renew_login_session called without a login-only context");

        let (mut conn, session) = aerospike_rt::timeout(
            self.0.policy.connect_timeout(),
            Connection::open_tls_login(
                &login.tls_host,
                &self.0.policy,
                self.0.password_hash.login().as_ref(),
                None,
            ),
        )
        .await
        .map_err(|_| Error::timeout("Timeout logging in over TLS".to_string()))?
        .map_err(Error::from)?;
        conn.close();
        drop(conn);

        let session = session.ok_or_else(|| {
            Error::client_error(
                "for_login_only: the server issued no session token, so the cleartext \
                 data plane cannot authenticate",
            )
        })?;
        self.store_session(session.clone());
        Ok(session)
    }

    /// Opens one connection, using `session` for authentication. When the data
    /// plane is cleartext and no usable token was supplied, the token is
    /// obtained over TLS first.
    async fn try_make_conn(
        &self,
        mut cached_session: Option<SessionInfo>,
    ) -> std::result::Result<Connection, (AttemptFailure, Error)> {
        if cached_session.is_none() && self.0.login_only.is_some() && self.0.policy.auth_enabled() {
            cached_session = Some(
                self.renew_login_session()
                    .await
                    .map_err(|e| (AttemptFailure::Other, e))?,
            );
        }

        if let Some(metrics) = self.metrics() {
            metrics.incr_connections_attempt();
        }

        // Bounds the whole establishment (TCP connect + TLS + auth).
        let result = aerospike_rt::timeout(
            self.0.policy.connect_timeout(),
            Connection::open(
                &self.0.host,
                &self.0.policy,
                self.0.password_hash.login().as_ref(),
                cached_session.as_ref(),
            ),
        )
        .await;

        match result {
            Ok(Ok((mut conn, fresh_session))) => {
                if let Some(pool) = &self.0.buffer_pool {
                    conn.attach_buffer_pool(pool.clone());
                }
                if let Some(s) = fresh_session {
                    *sync::lock(&self.0.session) = Some(s);
                }
                if let Some(metrics) = self.metrics() {
                    metrics.incr_connections_successful();
                }
                Ok(conn)
            }
            // Inner error: the connect/TLS/auth itself failed. The phase tag
            // decides which failure counter the rollup is broken down into.
            Ok(Err(failure)) => {
                if let Some(metrics) = self.metrics() {
                    metrics.incr_connections_failed(match failure.phase {
                        ConnectPhase::Tcp => OpenFailure::Connect,
                        ConnectPhase::Tls => OpenFailure::TlsHandshake,
                        ConnectPhase::Auth => OpenFailure::Auth,
                    });
                }
                Err((
                    if matches!(failure.phase, ConnectPhase::Auth) {
                        AttemptFailure::Auth
                    } else {
                        AttemptFailure::Other
                    },
                    Error::connection("Could not open network connection".to_string()),
                ))
            }
            // Outer error: the connect future exceeded the policy timeout.
            Err(_) => {
                if let Some(metrics) = self.metrics() {
                    metrics.incr_connections_failed(OpenFailure::Timeout);
                }
                Err((
                    AttemptFailure::Other,
                    Error::connection("Could not open network connection".to_string()),
                ))
            }
        }
    }

    /// Takes a connection out of the queue.
    pub fn get(&self) -> Result<PooledConnection> {
        // LIFO: the most recently returned connection is the freshest and
        // the most likely to be healthy. Retirement of idle connections is
        // tend's job exclusively (it holds the min-conns budget); checkout
        // checks health only.
        while let Some(conn) = self.0.slots.take_newest() {
            // The connection's slot is now this caller's.
            let slot = self.adopt_slot();
            // A server restart leaves the pool full of sockets the peer has
            // already closed. Handing one to a command makes it fail on its
            // first read (`early eof`) and burn a retry, so discard it here
            // and take the next one.
            if conn.is_alive() {
                return Ok(slot.lend(conn));
            }
            if let Some(metrics) = self.metrics() {
                metrics.incr_connections_closed(CloseReason::Error);
            }
        }
        Err(Error::no_more_connections())
    }

    /// Puts the connection back into the queue.
    /// Putting back a connection in the queue does not reserve capacity.
    /// You should reserve capacity before putting back the connection in the queue.
    pub fn put_back(&self, conn: Connection) {
        if conn.state != ConnectionState::Ready {
            drop(conn);
            self.reduce_capacity();
            return;
        }
        // The idle deadline counts from the return, taken with the queue
        // held, so that the queue is in the order of its deadlines and the
        // idle sweep can stop at the first connection that has time left.
        if let Err(conn) = self.0.slots.park_stamped(conn, Connection::refresh) {
            if let Some(metrics) = self.metrics() {
                metrics.incr_connections_closed(if self.0.slots.is_closed() {
                    CloseReason::NodeRemoved
                } else {
                    CloseReason::PoolOverflow
                });
            }
            drop(conn);
            self.reduce_capacity();
        }
    }

    /// Closes the queue: every idle connection is closed and its slot
    /// released, and the queue keeps none from here on. Used when the node
    /// leaves the cluster: each close is counted as `closed_connections`
    /// with the node-removed reason. A connection out on loan is closed as
    /// it comes back, through `PooledConnection::drop`, and so is one that
    /// was being opened. Closing twice does nothing more.
    pub fn close(&self) {
        for mut conn in self.0.slots.close() {
            let slot = self.adopt_slot();
            conn.close();
            if let Some(metrics) = self.metrics() {
                metrics.incr_connections_closed(CloseReason::NodeRemoved);
            }
            drop(slot);
        }
    }

    /// Returns the current number of connection in the queue.
    pub fn num_conns(&self) -> usize {
        self.0.slots.len()
    }

    /// Connections from this queue currently in background timeout recovery.
    pub fn recovering_count(&self) -> usize {
        self.0.recovering.load(Ordering::Relaxed)
    }

    /// Reserved count: total connections owned by this queue, including
    /// ones currently out on loan to callers.
    pub fn reserved_count(&self) -> usize {
        self.0.slots.reserved()
    }

    /// Inspect the oldest pooled connection and, when it needs attention,
    /// take it out with the verdict. `may_retire` = the caller's global
    /// budget still allows closing a connection without breaching
    /// `min_conns_per_node`. `expiry_horizon` = a deadline inside it counts
    /// as expiring. `None` = queue contended by a live caller; skip it
    /// this tend.
    ///
    /// The pool is LIFO (`get` and `put_back` both work the back), so the
    /// front is the connection that has been idle longest, and its deadline
    /// is the earliest in the queue: a connection's idle deadline is set as
    /// it is put back, with the queue held. A front with time left means
    /// every connection behind it has time left too.
    pub(crate) fn inspect_tail(
        &self,
        may_retire: bool,
        expiry_horizon: std::time::Duration,
    ) -> Option<TailVerdict> {
        let mut action = TailAction::Leave;
        let taken = self.0.slots.try_take_oldest_if(|oldest| {
            action = tail_action(oldest.idle_status(Instant::now(), expiry_horizon), may_retire);
            action != TailAction::Leave
        });
        match (taken, action) {
            (Oldest::InUse, _) => None,
            (Oldest::Left, _) => Some(TailVerdict::Settled),
            (Oldest::Taken(conn), TailAction::Retire) => {
                Some(TailVerdict::Retire(conn, self.adopt_slot()))
            }
            (Oldest::Taken(conn), _) => Some(TailVerdict::KeepAlive(conn, self.adopt_slot())),
        }
    }
}

/// One slot of a queue, reserved and not yet settled. Dropping it gives the
/// slot back, so that code which reserves and then fails, panics or is
/// cancelled cannot leave the queue one connection short for good. Putting a
/// connection on the slot ([`park`](Self::park), [`lend`](Self::lend)) hands
/// the slot on with the connection.
#[derive(Debug)]
#[must_use = "dropping a slot gives it back to the queue"]
pub struct Slot {
    queue: Queue,
    held: bool,
}

impl Slot {
    /// Parks an idle connection on the slot.
    pub fn park(mut self, conn: Connection) {
        self.held = false;
        self.queue.put_back(conn);
    }

    /// Hands the slot's connection to a caller; the slot is settled when the
    /// caller drops it.
    pub fn lend(mut self, mut conn: Connection) -> PooledConnection {
        self.held = false;
        // Whether a late answer is waited for is the choice of the command
        // that takes the connection now, not of the last one that had it:
        // an info or an admin command makes none, and its answer is not
        // one the recovery can read to its end.
        conn.set_timeout_delay(false, 0);
        // Nor is its deadline, which a single-record command keeps on the
        // connection to the end of its answer.
        conn.forget_deadline();
        PooledConnection {
            queue: self.queue.clone(),
            conn: Some(conn),
        }
    }

    /// The queue the slot belongs to.
    pub const fn queue(&self) -> &Queue {
        &self.queue
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        if self.held {
            self.queue.reduce_capacity();
        }
    }
}

/// Tend's decision about a queue's oldest connection.
#[derive(Debug)]
pub enum TailVerdict {
    /// The tail needs no attention; everything behind it is fresher.
    Settled,
    /// Expired surplus, taken out of the queue with its slot: close it.
    Retire(Connection, Slot),
    /// Expired or expiring but floor-protected, taken out with its slot:
    /// probe and re-pool.
    KeepAlive(Connection, Slot),
}

impl Clone for Queue {
    fn clone(&self) -> Self {
        Queue(self.0.clone())
    }
}

#[derive(Debug)]
pub struct ConnectionPool {
    num_queues: u8,
    queues: Vec<Queue>,
}

impl ConnectionPool {
    /// A pool with a password hash of its own, for a test that has no
    /// cluster to take one from.
    #[cfg(test)]
    pub fn new(
        host: Host,
        policy: ClientPolicy,
        login_only: Option<LoginOnly>,
        metrics: Option<Arc<NodeMetrics>>,
        buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
    ) -> Self {
        let password_hash = PasswordHash::of_tested(&policy);
        Self::with_password_hash(host, policy, login_only, metrics, buffer_pool, password_hash)
    }

    /// A pool whose queues all log in with the given password hash.
    pub(crate) fn with_password_hash(
        host: Host,
        policy: ClientPolicy,
        login_only: Option<LoginOnly>,
        metrics: Option<Arc<NodeMetrics>>,
        buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
        password_hash: PasswordHash,
    ) -> Self {
        let num_conns = policy.max_conns_per_node;
        // A pool has at least one queue, whatever the policy says.
        let num_queues = policy.conn_pools_per_node.max(1);
        let queues = ConnectionPool::initialize_queues(
            num_conns,
            num_queues,
            host,
            policy,
            login_only,
            metrics,
            buffer_pool,
            &password_hash,
        );
        ConnectionPool { num_queues, queues }
    }

    fn initialize_queues(
        num_conns: usize,
        num_queues: u8,
        host: Host,
        policy: ClientPolicy,
        login_only: Option<LoginOnly>,
        metrics: Option<Arc<NodeMetrics>>,
        buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
        password_hash: &PasswordHash,
    ) -> Vec<Queue> {
        let num_queues = usize::from(num_queues);
        let mut queues = Vec::with_capacity(num_queues);
        for index in 0..num_queues {
            queues.push(Queue::with_password_hash(
                queue_capacity(num_conns, num_queues, index),
                host.clone(),
                policy.clone(),
                login_only.clone(),
                metrics.clone(),
                buffer_pool.clone(),
                password_hash.clone(),
            ));
        }
        queues
    }

    /// The password hash each queue logs in with.
    #[cfg(test)]
    pub(crate) fn password_hashes(&self) -> Vec<Option<String>> {
        self.queues.iter().map(|queue| queue.0.password_hash.get()).collect()
    }

    /// What each connection queue logs in with.
    #[cfg(test)]
    pub(crate) fn logins(&self) -> Vec<Option<crate::net::Login>> {
        self.queues.iter().map(|queue| queue.0.password_hash.login()).collect()
    }

    /// Total number of connections owned across all queues, including those
    /// currently on loan. Used as the open-connections gauge for metrics.
    pub fn reserved_conns(&self) -> usize {
        self.queues.iter().map(Queue::reserved_count).sum()
    }

    /// Idle connections sitting in the queues right now (the
    /// `connections_in_pool` gauge). Not atomic with
    /// [`reserved_conns`](Self::reserved_conns): a checkout between the two
    /// reads can make idle exceed total by one for that snapshot.
    pub fn idle_conns(&self) -> usize {
        self.queues.iter().map(Queue::num_conns).sum()
    }

    /// Connections across all queues currently in background timeout
    /// recovery (the `connections_recovering` gauge).
    pub fn recovering_conns(&self) -> usize {
        self.queues.iter().map(Queue::recovering_count).sum()
    }

    /// Get a connection from one of the internal pools.
    pub fn get(&self, hint: u8) -> Result<PooledConnection> {
        if self.num_queues == 1 {
            self.queues[0].get()
        } else {
            let mut attempts = self.num_queues;
            let mut i = usize::from(hint % self.num_queues);
            loop {
                let connection = self.queues[i].get();
                i = next_queue(i, self.queues.len());
                if matches!(&connection, Err(e) if matches!(e.kind(), crate::ErrorKind::NoMoreConnections))
                {
                    attempts -= 1;
                    if attempts > 0 {
                        continue;
                    }
                }
                return connection;
            }
        }
    }

    /// If there is a pool with capacity to hold more connections, create a connection
    /// for that queue and return it to the user.
    pub async fn make_conn(&self, hint: usize) -> Result<PooledConnection> {
        let num_queues = usize::from(self.num_queues);
        let mut attempts = self.num_queues;
        let mut i = hint % num_queues;
        loop {
            let queue = &self.queues[i];
            i = next_queue(i, num_queues);
            // The slot goes back to the queue if the open fails, and also if
            // this future is dropped while the open is under way.
            if let Some(slot) = queue.reserve() {
                let conn = queue.make_conn().await?;
                return Ok(slot.lend(conn));
            }
            attempts -= 1;
            if attempts == 0 {
                break;
            }
        }

        Err(Error::client_error(
            "Could not make a connection for the connection pool",
        ))
    }

    /// Reserves a connection slot on the first queue (starting from `hint`)
    /// that has capacity. The slot is given back when the returned [`Slot`]
    /// is dropped, unless a connection is put on it. Returns `None` when
    /// every queue is at capacity (pool exhausted — all slots hold live or
    /// in-flight connections).
    pub fn reserve_queue(&self, hint: usize) -> Option<Slot> {
        let num_queues = usize::from(self.num_queues);
        let mut i = hint % num_queues;
        for _ in 0..num_queues {
            if let Some(slot) = self.queues[i].reserve() {
                return Some(slot);
            }
            i = next_queue(i, num_queues);
        }
        None
    }

    /// Closes the pool, when its node leaves the cluster: every idle
    /// connection is closed, and the pool keeps and opens none from here on
    /// (see [`Queue::close`]).
    pub fn close(&self) {
        for queue in &self.queues {
            queue.close();
        }
    }

    /// A session token for connections opened outside the pool (the node's
    /// tend socket).
    ///
    /// `None` on an ordinary pool, where each connection authenticates
    /// itself. Under
    /// [`for_login_only`](crate::ClientPolicy::for_login_only) the caller's
    /// socket will be cleartext and may not carry credentials, so this
    /// returns a valid token, logging in over TLS if the cached one is
    /// missing or expired.
    pub(crate) async fn login_session(&self) -> Result<Option<SessionInfo>> {
        let Some(queue) = self.queues.first() else {
            return Ok(None);
        };
        if queue.0.login_only.is_none() || !queue.0.policy.auth_enabled() {
            return Ok(None);
        }
        match queue.cached_session() {
            Some(session) => Ok(Some(session)),
            None => queue.renew_login_session().await.map(Some),
        }
    }

    /// Internal queues — exposed so the Node layer can implement
    /// reap-and-refresh semantics that are aware of `min_conns_per_node`.
    pub fn queues(&self) -> &[Queue] {
        &self.queues
    }

    /// Returns sum total of connections inside all the internal queues.
    #[cfg(test)]
    pub fn num_conns(&self) -> usize {
        let mut sum = 0;
        for q in &self.queues {
            sum += q.num_conns();
        }
        sum
    }

    /// Total connections owned by the pool across all queues, including
    /// in-flight connections currently checked out by callers.
    pub fn total_reserved(&self) -> usize {
        self.queues.iter().map(Queue::reserved_count).sum()
    }

    /// If a connection was dropped in a state that was not [`ConnectionState::Ready`],
    /// this method will try to recover the connection by parsing the rest of the data
    /// and returning the connection to a valid state.
    ///
    /// `guard` holds the queue's `recovering` gauge for as long as this task
    /// lives, and `slot` the connection's slot: both are given back when the
    /// task finishes, and also when it is dropped before it does or panics.
    async fn recover_connection(slot: Slot, mut conn: Connection, guard: RecoveringGuard) {
        // The whole of the late answer is given `timeout_delay`, as the
        // policy says, not each of its messages: an answer that keeps
        // coming would hold the place of the connection in the pool for as
        // long as it comes. Cut off there, the connection is not ready, and
        // is closed below.
        let delay = std::time::Duration::from_millis(u64::from(conn.timeout_delay()));
        {
            let mut r = crate::net::connection::ConnectionRecovery::new(&mut conn);
            let _ = aerospike_rt::timeout(delay, r.recover()).await;
        }
        drop(guard);
        if conn.state == ConnectionState::Ready {
            slot.park(conn);
            return;
        }

        // Recovery gave up: the socket is closed and its slot released.
        if let Some(metrics) = slot.queue().metrics() {
            metrics.incr_connections_closed(CloseReason::Error);
        }
    }
}

/// Holds one unit of a queue's `recovering` gauge for the lifetime of a
/// background recovery task, so the gauge cannot leak if the task is dropped
/// (e.g. runtime shutdown) before it completes.
#[derive(Debug)]
struct RecoveringGuard(Arc<SharedQueue>);

impl RecoveringGuard {
    fn new(queue: &Queue) -> Self {
        queue.0.recovering.fetch_add(1, Ordering::Relaxed);
        RecoveringGuard(queue.0.clone())
    }
}

impl Drop for RecoveringGuard {
    fn drop(&mut self) {
        self.0.recovering.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Whether a task can be started from here. Tokio starts one only inside a
/// runtime, and panics elsewhere; async-std has one executor for the process.
#[cfg_attr(not(feature = "rt-tokio"), allow(clippy::missing_const_for_fn))]
fn runtime_runs() -> bool {
    #[cfg(feature = "rt-tokio")]
    return aerospike_rt::runtime::Handle::try_current().is_ok();
    #[cfg(feature = "rt-async-std")]
    return true;
}

#[derive(Debug)]
pub struct PooledConnection {
    pub queue: Queue,
    pub conn: Option<Connection>,
}

impl PooledConnection {
    pub fn invalidate(&mut self) {
        if let Some(conn) = self.conn.as_mut() {
            conn.close();
        }
    }
}

impl Drop for PooledConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            // The connection's slot is settled here, once, whichever way the
            // connection goes: dropping the slot gives it back.
            let slot = self.queue.adopt_slot();
            match conn.state {
                ConnectionState::Ready => slot.park(conn),
                ConnectionState::Closed => {
                    if let Some(metrics) = self.queue.metrics() {
                        metrics.incr_connections_closed(CloseReason::Error);
                    }
                }
                // A call can be dropped where no runtime runs (its future
                // kept after the runtime was left, dropped by a plain
                // thread). There is nothing to read the late answer on
                // then: the connection is closed.
                _ if conn.should_attempt_recovery() && runtime_runs() => {
                    // need to spawn a new green thread to avoid blocking the current one
                    let guard = RecoveringGuard::new(&self.queue);
                    aerospike_rt::spawn(ConnectionPool::recover_connection(slot, conn, guard));
                }
                _ => {
                    if let Some(metrics) = self.queue.metrics() {
                        metrics.incr_connections_closed(CloseReason::Error);
                    }
                }
            }
        }
    }
}

impl Deref for PooledConnection {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn.as_ref().unwrap()
    }
}

impl DerefMut for PooledConnection {
    fn deref_mut(&mut self) -> &mut Connection {
        self.conn.as_mut().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use crate::net::{Connection, ConnectionState};

    use super::{
        sweep_queues, tail_action, ClientPolicy, ConnectionPool, Host, IdleStatus, Look, Queue,
        TailAction,
    };
    use std::collections::VecDeque;

    macro_rules! put_back_with_reserve {
        ($queue:ident, $conn:ident) => {{
            if $queue.reserve_capacity() {
                $queue.put_back($conn);
            }
        }};
    }

    macro_rules! get_and_invalidate {
        ($queue:ident) => {{
            match $queue.get() {
                Ok(mut c) => {
                    c.invalidate();
                    Ok(c)
                }
                Err(e) => Err(e),
            }
        }};
    }

    macro_rules! pool_get_and_invalidate {
        ($pool:ident, $hint:tt) => {{
            match $pool.get($hint) {
                Ok(mut c) => {
                    c.invalidate();
                    Ok(c)
                }
                Err(e) => Err(e),
            }
        }};
    }

    macro_rules! get_or_make {
        ($pool:ident, $hint:tt) => {{
            match $pool.get($hint) {
                Ok(c) => Ok(c),
                Err(_) => $pool.make_conn($hint).await,
            }
        }};
    }

    #[aerospike_macro::test]
    async fn queue() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy::default();

        let q = Queue::with_capacity(3, host.clone(), policy.clone(), None, None, None);
        assert_eq!(q.num_conns(), 0);
        assert_eq!(q.reserved(), 0);
        assert!(q.get().is_err());

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.reserved(), 1);
        assert_eq!(q.num_conns(), 1);

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.reserved(), 2);
        assert_eq!(q.num_conns(), 2);

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.reserved(), 3);
        assert_eq!(q.num_conns(), 3);

        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);
        assert_eq!(q.num_conns(), 3);
        assert_eq!(q.reserved(), 3);
        assert!(!(q.reserve_capacity()));

        // drain the queue =====================================

        // remove and drop; the connection goes back into
        // the queue automatically, because it is in ready state.
        assert!(q.get().is_ok());
        assert_eq!(q.reserved(), 3);
        assert_eq!(q.num_conns(), 3);

        assert!(get_and_invalidate!(q).is_ok());
        assert_eq!(q.reserved(), 2);
        assert_eq!(q.num_conns(), 2);

        assert!(get_and_invalidate!(q).is_ok());
        assert_eq!(q.num_conns(), 1);
        assert_eq!(q.reserved(), 1);

        assert!(get_and_invalidate!(q).is_ok());
        assert_eq!(q.num_conns(), 0);
        assert_eq!(q.reserved(), 0);

        assert!(get_and_invalidate!(q).is_err());
        assert_eq!(q.num_conns(), 0);
        assert_eq!(q.reserved(), 0);
    }

    #[aerospike_macro::test]
    async fn single_queue_connection_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy::default();

        let p = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);
        assert_eq!(p.num_conns(), 0);
        assert!(p.get(0).is_err());

        assert!(get_or_make!(p, 0).is_ok());
        assert_eq!(p.num_conns(), 1);

        // connection was returned to the pool after the above.
        // so the number of connections in the pool is still 1.
        assert!(get_or_make!(p, 0).is_ok());
        assert_eq!(p.num_conns(), 1);

        assert!(p.make_conn(0).await.is_ok());
        assert_eq!(p.num_conns(), 2);

        assert!(p.get(0).is_ok());
        assert_eq!(p.num_conns(), 2);

        assert!(pool_get_and_invalidate!(p, 0).is_ok());
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 1);

        assert!(pool_get_and_invalidate!(p, 0).is_ok());
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.queues[0].reserved(), 0);
    }

    #[aerospike_macro::test]
    async fn multi_queue_connection_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            conn_pools_per_node: 2,
            max_conns_per_node: 3,
            ..ClientPolicy::default()
        };

        let p = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);
        assert_eq!(p.num_conns(), 0);
        assert!(p.get(0).is_err());

        assert!(get_or_make!(p, 0).is_ok());
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        // connection was returned to the pool after the above.
        // so the number of connections in the pool is still 1.
        assert!(get_or_make!(p, 1).is_ok());
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        assert!(p.make_conn(1).await.is_ok());
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert!(p.get(0).is_ok());
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert!(pool_get_and_invalidate!(p, 0).is_ok());
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert!(pool_get_and_invalidate!(p, 0).is_ok());
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        assert!(pool_get_and_invalidate!(p, 0).is_err());
        assert_eq!(p.num_conns(), 0);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 0);
        assert_eq!(p.queues[1].num_conns(), 0);

        // test for capacity planning

        assert!(p.make_conn(1).await.is_ok());
        assert_eq!(p.num_conns(), 1);
        assert_eq!(p.queues[0].reserved(), 0);
        assert_eq!(p.queues[0].num_conns(), 0);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert!(p.make_conn(1).await.is_ok());
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 1);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        assert!(p.make_conn(1).await.is_ok());
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        // can't make more, all queues are full
        assert!(p.make_conn(1).await.is_err());
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        // can't make more, all queues are full
        let mut c = p.get(0).unwrap();
        // we are at capacity, no more connections can be created
        assert!(p.make_conn(1).await.is_err());
        // but there is one connection in flight
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 1);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);
        c.reset_state();
        // c should go back to the pool
        drop(c);
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);

        // SAME as above, but with a different hint
        // can't make more, all queues are full
        let mut c = p.get(1).unwrap();
        // we are at capacity, no more connections can be created
        assert!(p.make_conn(1).await.is_err());
        // but there is one connection in flight
        assert_eq!(p.num_conns(), 2);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 0);
        c.reset_state();
        // c should go back to the pool
        drop(c);
        assert_eq!(p.num_conns(), 3);
        assert_eq!(p.queues[0].reserved(), 2);
        assert_eq!(p.queues[0].num_conns(), 2);
        assert_eq!(p.queues[1].reserved(), 1);
        assert_eq!(p.queues[1].num_conns(), 1);
    }

    #[aerospike_macro::test]
    async fn get_hands_out_expired_connection_retirement_is_tends_job() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            idle_timeout: 1,
            ..ClientPolicy::default()
        };

        let q = Queue::with_capacity(3, host.clone(), policy.clone(), None, None, None);
        let c = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c);

        aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(5)).await;

        // The connection is past its idle deadline but healthy. Checkout must
        // hand it out anyway: an expired connection works fine, and retiring
        // it here would bypass the min-conns budget that only tend holds.
        let result = q.get();
        assert!(
            result.is_ok(),
            "checkout must not retire expired-but-healthy connections"
        );
        assert_eq!(q.reserved(), 1, "the connection is loaned out, not closed");
    }

    #[aerospike_macro::test]
    async fn put_back_overflow_reduces_reserved() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy::default();

        let q = Queue::with_capacity(2, host.clone(), policy.clone(), None, None, None);

        let c1 = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c1);
        let c2 = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        put_back_with_reserve!(q, c2);
        assert_eq!(q.reserved(), 2);
        assert_eq!(q.num_conns(), 2);

        let overflow = Connection::new(&host, &policy, None)
            .await
            .expect("creating dummy connection failed");
        assert!(
            !q.reserve_capacity(),
            "queue is at capacity, reserve should fail"
        );

        // Simulate a caller that already holds a reserved slot (e.g. via
        // make_conn which reserves before connecting) but tries to put_back
        // into a full queue. Manually bump reserved to emulate.
        q.0.slots.reserved.fetch_add(1, super::Ordering::AcqRel);
        assert_eq!(q.reserved(), 3);

        q.put_back(overflow);
        assert_eq!(
            q.num_conns(),
            2,
            "queue was full, overflow should have been dropped"
        );
        assert_eq!(
            q.reserved(),
            2,
            "reserved must be decremented when overflow connection is dropped"
        );
    }

    #[aerospike_macro::test]
    async fn total_reserved_includes_in_flight() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy::default();

        let p = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);
        assert_eq!(p.total_reserved(), 0);

        // make_conn returns a PooledConnection; dropping it returns the
        // connection to the pool. We need to hold them to keep them "in-flight".
        let _c1 = p.make_conn(0).await.expect("make_conn failed");
        assert_eq!(p.total_reserved(), 1);

        let _c2 = p.make_conn(0).await.expect("make_conn failed");
        assert_eq!(p.total_reserved(), 2);

        // Both are held as in-flight PooledConnections, so the queue is empty
        // but total_reserved counts them.
        assert_eq!(
            p.num_conns(),
            0,
            "both connections are in-flight, queue should be empty"
        );
        assert_eq!(
            p.total_reserved(),
            2,
            "in-flight connections must count in total_reserved"
        );
    }

    // Pool's Drop contract: retain Ready conns, close non-Ready ones;
    // asserted independently of the auth code path.

    /// Non-Ready conn at drop must be closed and its slot released.
    #[aerospike_macro::test]
    async fn writing_state_at_drop_evicts_from_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            max_conns_per_node: 8,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);

        {
            let mut pconn = p.make_conn(0).await.expect("make_conn failed");
            assert_eq!(p.total_reserved(), 1);
            pconn.set_state(ConnectionState::Writing);
        }

        assert_eq!(p.total_reserved(), 0, "non-Ready drop must free the slot");
        assert_eq!(p.num_conns(), 0, "non-Ready conn must not reach the queue");
    }

    /// Ready conn at drop must be put back into the pool.
    #[aerospike_macro::test]
    async fn ready_state_at_drop_returns_connection_to_pool() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            max_conns_per_node: 8,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);

        {
            let pconn = p.make_conn(0).await.expect("make_conn failed");
            assert_eq!(p.total_reserved(), 1);
            drop(pconn);
        }

        assert_eq!(p.total_reserved(), 1, "Ready drop must keep the slot");
        assert_eq!(p.num_conns(), 1, "Ready conn must be in the queue");
    }

    /// `fill_min_conns` fixpoint: non-Ready path leaves reserved at 0 (churn);
    /// Ready path reaches `min` in one pass so next tend does nothing.
    #[aerospike_macro::test]
    async fn fill_min_conns_fixpoint_bug_vs_fixed() {
        let host = Host::new("some-url", 30000);
        let min = 32usize;
        let policy = ClientPolicy {
            min_conns_per_node: min,
            max_conns_per_node: 128,
            conn_pools_per_node: 4,
            ..ClientPolicy::default()
        };

        // Non-Ready path: nothing accumulates.
        let buggy = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);
        for i in 0..min {
            let mut pconn = buggy.make_conn(i).await.expect("make_conn failed");
            pconn.set_state(ConnectionState::Writing);
        }
        assert_eq!(
            buggy.total_reserved(),
            0,
            "non-Ready loop never grows the pool"
        );
        assert_eq!(buggy.num_conns(), 0);

        // Ready path: pool reaches min in one pass.
        let fixed = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);
        for i in 0..min {
            let pconn = fixed.make_conn(i).await.expect("make_conn failed");
            drop(pconn);
        }
        assert_eq!(fixed.total_reserved(), min, "Ready loop reaches min");
        assert_eq!(fixed.num_conns(), min);
    }

    #[aerospike_macro::test]
    async fn reserve_queue_wraps_and_reports_exhausted() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            conn_pools_per_node: 2,
            max_conns_per_node: 2, // 1 slot per queue
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(host, policy, None, None, None);

        // Starting from hint 1: takes queue 1's only slot.
        let q1 = p.reserve_queue(1).expect("queue 1 has capacity");
        assert_eq!(p.total_reserved(), 1);

        // Queue 1 is now full — the next reserve from the same hint must
        // wrap around to queue 0.
        let q0 = p.reserve_queue(1).expect("must wrap to queue 0");
        assert_eq!(p.total_reserved(), 2);

        // Every slot is reserved: the pool is exhausted.
        assert!(
            p.reserve_queue(0).is_none(),
            "exhausted pool must not hand out reservations"
        );

        // Releasing a slot makes it reservable again.
        drop(q0);
        assert!(p.reserve_queue(0).is_some());
        drop(q1);
    }

    // Tests the Drop/Closed path — Netsocket::TestDummy bypasses TCP so the
    // Err arm of make_conn cannot be triggered here.
    #[aerospike_macro::test]
    async fn make_conn_slot_freed_when_connection_closed_on_drop() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            max_conns_per_node: 3,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(host.clone(), policy.clone(), None, None, None);

        for round in 0..10 {
            let mut c = p.make_conn(0).await.expect("make_conn failed");
            c.invalidate(); // state → Closed
            drop(c); // Drop: Closed arm → reduce_capacity()
            assert_eq!(
                p.total_reserved(),
                0,
                "round {round}: Closed connection must free its slot on drop"
            );
        }
        // Pool must still accept new connections — no slots leaked.
        let _c = p
            .make_conn(0)
            .await
            .expect("pool must have capacity after all connections were closed and dropped");
    }
    /// `conn_pools_per_node` is a count the caller sets freely; none at all
    /// used to divide by zero while the capacity was shared out.
    #[test]
    fn a_pool_asked_for_no_queues_has_one() {
        let policy = ClientPolicy {
            conn_pools_per_node: 0,
            max_conns_per_node: 3,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(Host::new("some-url", 30000), policy, None, None, None);
        assert_eq!(p.queues().len(), 1);
        assert!(p.get(7).is_err(), "an empty pool has no connection, and no panic");
        let slot = p.reserve_queue(7).expect("a slot is free");
        assert_eq!(p.total_reserved(), 1);
        drop(slot);
        assert_eq!(p.total_reserved(), 0, "a slot dropped unused goes back");
    }

    /// A slot is settled once, whichever way it goes: back to the queue when
    /// it is dropped, on with the connection when one is put on it.
    #[aerospike_macro::test]
    async fn a_slot_is_settled_once_whichever_way_it_goes() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            max_conns_per_node: 2,
            ..ClientPolicy::default()
        };
        let q = Queue::with_capacity(2, host.clone(), policy.clone(), None, None, None);
        let conn = || async { Connection::new(&host, &policy, None).await.unwrap() };

        // Parked: the connection is idle and holds the slot.
        q.reserve().expect("free").park(conn().await);
        assert_eq!((q.reserved(), q.num_conns()), (1, 1));

        // Lent: the slot is settled when the caller is done.
        let lent = q.reserve().expect("free").lend(conn().await);
        assert_eq!((q.reserved(), q.num_conns()), (2, 1));
        assert!(q.reserve().is_none(), "the queue is full");
        drop(lent);
        assert_eq!((q.reserved(), q.num_conns()), (2, 2));

        // Taken out and closed: the slot goes back.
        let mut taken = q.get().expect("idle");
        taken.invalidate();
        drop(taken);
        assert_eq!((q.reserved(), q.num_conns()), (1, 1));

        // Parked in a state the queue does not keep: the slot goes back.
        let mut broken = conn().await;
        broken.state = ConnectionState::Closed;
        q.reserve().expect("free").park(broken);
        assert_eq!((q.reserved(), q.num_conns()), (1, 1));

        q.close();
        assert_eq!((q.reserved(), q.num_conns()), (0, 0));
    }

    /// A caller that stops waiting for an open, as a task dropped at
    /// shutdown or a panic on the way does, used to keep the slot for good.
    #[aerospike_macro::test]
    async fn an_open_that_is_abandoned_gives_its_slot_back() {
        use std::future::Future;
        use std::task::{Context, Poll};

        let policy = ClientPolicy {
            max_conns_per_node: 1,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(Host::new("some-url", 30000), policy, None, None, None);

        // The moment between the reservation and the connection, held open.
        let slot = p.reserve_queue(0).expect("free");
        let mut abandoned = Box::pin(async move {
            let _slot = slot;
            std::future::pending::<()>().await;
        });
        let waker = futures::task::noop_waker();
        assert!(matches!(
            abandoned.as_mut().poll(&mut Context::from_waker(&waker)),
            Poll::Pending
        ));
        assert_eq!(p.total_reserved(), 1);
        drop(abandoned);
        assert_eq!(p.total_reserved(), 0);
        let _c = p.make_conn(0).await.expect("the slot is free again");
    }

    /// A connection that timed out in the middle of a reply goes to a
    /// background task that reads the rest of it. A task that never gets to
    /// run (it is dropped with the runtime, or it panics) used to keep the
    /// connection's slot for good.
    #[cfg(feature = "rt-tokio")]
    #[test]
    fn a_recovery_that_never_runs_gives_its_slot_back() {
        let policy = ClientPolicy {
            max_conns_per_node: 1,
            ..ClientPolicy::default()
        };
        let p = ConnectionPool::new(Host::new("some-url", 30000), policy, None, None, None);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // The recovery is spawned and not run: nothing awaits on this
        // runtime after the connection is dropped.
        runtime.block_on(async {
            let mut conn = p.make_conn(0).await.expect("make_conn failed");
            conn.set_timeout_delay(true, 1000);
            conn.set_state(ConnectionState::ReadingHeader(8));
            drop(conn);
        });
        assert_eq!((p.total_reserved(), p.recovering_conns()), (1, 1));

        drop(runtime);
        assert_eq!(p.recovering_conns(), 0);
        assert_eq!(p.total_reserved(), 0, "the slot");
    }

    /// The idle sweep looks only at the connection returned first and takes
    /// everything behind it for fresher. That holds when the idle deadlines
    /// follow the order of return: a connection used first and returned last
    /// used to sit behind a fresher one, and to expire there unseen.
    #[aerospike_macro::test]
    async fn the_connection_returned_first_has_the_earliest_deadline() {
        use super::{IdleStatus, Instant};
        use std::time::Duration;

        const IDLE_MS: u64 = 60_000;
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            idle_timeout: IDLE_MS as u32,
            max_conns_per_node: 2,
            ..ClientPolicy::default()
        };
        let q = Queue::with_capacity(2, host.clone(), policy.clone(), None, None, None);
        let conn = || async { Connection::new(&host, &policy, None).await.unwrap() };

        let start = Instant::now();
        let used_first = q.reserve().expect("free").lend(conn().await);
        aerospike_rt::sleep(Duration::from_millis(40)).await;
        let used_last = q.reserve().expect("free").lend(conn().await);
        drop(used_last);
        aerospike_rt::sleep(Duration::from_millis(5)).await;
        drop(used_first);
        assert_eq!(q.num_conns(), 2);

        // At every moment around the deadlines: once a connection has not
        // expired, none behind it has.
        let idle = super::sync::lock(&q.0.slots.idle);
        for ms in 0..200 {
            let now = start + Duration::from_millis(IDLE_MS + ms);
            let expired: Vec<bool> = idle
                .iter()
                .map(|c| c.idle_status(now, Duration::ZERO) == IdleStatus::Expired)
                .collect();
            assert!(
                expired.windows(2).all(|pair| pair[0] || !pair[1]),
                "{ms} ms after the first deadline, front to back: {expired:?}"
            );
        }
    }

    /// Every state a connection can be in, and a reminder to whoever adds
    /// one: the match does not compile until the new state is listed.
    /// Every way to fill a queue of up to `len` idle connections, oldest
    /// first. The deadlines are in order (see `park_stamped`), so the
    /// expired come first and the fresh last.
    fn every_queue(len: usize) -> Vec<VecDeque<IdleStatus>> {
        let mut all = Vec::new();
        for expired in 0..=len {
            for soon in 0..=len - expired {
                for fresh in 0..=len - expired - soon {
                    let mut queue = VecDeque::new();
                    queue.extend(std::iter::repeat_n(IdleStatus::Expired, expired));
                    queue.extend(std::iter::repeat_n(IdleStatus::ExpiringSoon, soon));
                    queue.extend(std::iter::repeat_n(IdleStatus::Fresh, fresh));
                    all.push(queue);
                }
            }
        }
        all
    }

    /// The idle sweep on every pool of up to three queues of up to three
    /// idle connections, with every number of connections in use and every
    /// floor. The sweep closes no more than the floor allows and none that
    /// has time left, takes the expired that it may, keeps alive only what
    /// the floor needs, and ends by itself with every queue settled.
    #[test]
    fn the_idle_sweep_settles_every_small_pool() {
        const LEN: usize = 3;
        let shapes = every_queue(LEN);
        let mut pools: Vec<Vec<VecDeque<IdleStatus>>> = Vec::new();
        for a in &shapes {
            pools.push(vec![a.clone()]);
            for b in &shapes {
                pools.push(vec![a.clone(), b.clone()]);
                for c in &shapes {
                    pools.push(vec![a.clone(), b.clone(), c.clone()]);
                }
            }
        }
        for pool in pools {
            let idle: usize = pool.iter().map(VecDeque::len).sum();
            let expired = pool
                .iter()
                .flatten()
                .filter(|status| **status == IdleStatus::Expired)
                .count();
            for in_use in 0..=2 {
                for floor in 0..=idle + in_use + 1 {
                    let droppable = (idle + in_use).saturating_sub(floor);
                    let mut queues = pool.clone();
                    let (mut retired, mut kept_alive) = (0, 0);
                    // The limit the node gives the sweep, for a node whose
                    // limit on connections is the idle ones it has.
                    let max_looks = queues.len() * (idle + 1);
                    let looks = sweep_queues(queues.len(), max_looks, droppable, |queue, may| {
                        let Some(oldest) = queues[queue].front().copied() else {
                            return Look::Quiet;
                        };
                        match tail_action(oldest, may) {
                            TailAction::Leave => Look::Quiet,
                            TailAction::Retire => {
                                assert_eq!(oldest, IdleStatus::Expired);
                                queues[queue].pop_front();
                                retired += 1;
                                Look::Retired
                            }
                            TailAction::KeepAlive => {
                                assert_ne!(oldest, IdleStatus::Fresh);
                                queues[queue].pop_front();
                                kept_alive += 1;
                                Look::KeptAlive
                            }
                        }
                    });
                    let case = format!("{pool:?} in use {in_use} floor {floor}");
                    assert_eq!(retired, expired.min(droppable), "closed: {case}");
                    // The sweep ended by a quiet round, not by the limit.
                    let left = droppable - retired;
                    for queue in &queues {
                        let settled = queue
                            .front()
                            .is_none_or(|oldest| tail_action(*oldest, left > 0) == TailAction::Leave);
                        assert!(settled, "{queue:?} is not settled: {case}");
                    }
                    assert!(looks <= max_looks, "{looks} looks: {case}");
                    if left > 0 {
                        // Connections that may still be closed are left to
                        // run out; none is kept alive behind them.
                        assert_eq!(kept_alive, 0, "kept alive: {case}");
                    } else {
                        // At the floor, nothing in a queue is left to expire
                        // before the next pass.
                        assert!(
                            queues.iter().flatten().all(|s| *s == IdleStatus::Fresh),
                            "left to expire at the floor: {case}"
                        );
                    }
                    // The connections to close are spread over the queues:
                    // no queue gives two more than another that had as many
                    // expired.
                    let given: Vec<usize> = pool
                        .iter()
                        .zip(&queues)
                        .map(|(before, after)| before.len() - after.len())
                        .collect();
                    if kept_alive == 0 {
                        for a in &given {
                            for (b, before_b) in given.iter().zip(&pool) {
                                let expired_b = before_b
                                    .iter()
                                    .filter(|s| **s == IdleStatus::Expired)
                                    .count();
                                assert!(
                                    *a <= b + 1 || *b == expired_b,
                                    "uneven {given:?}: {case}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    fn every_state() -> Vec<ConnectionState> {
        let states = vec![
            ConnectionState::Ready,
            ConnectionState::Closed,
            ConnectionState::Writing,
            ConnectionState::ReadingHeader(8),
            ConnectionState::ReadingBody(8),
            ConnectionState::ReadingStreamHeader(8),
            ConnectionState::ReadingStreamBody(8),
        ];
        for state in &states {
            match state {
                ConnectionState::Ready
                | ConnectionState::Closed
                | ConnectionState::Writing
                | ConnectionState::ReadingHeader(_)
                | ConnectionState::ReadingBody(_)
                | ConnectionState::ReadingStreamHeader(_)
                | ConnectionState::ReadingStreamBody(_) => {}
            }
        }
        states
    }

    /// Every idle connection is ready for a command: the queue keeps a
    /// connection in the `Ready` state and no other, whichever way it comes
    /// back, and a connection it does not keep gives its slot back.
    #[aerospike_macro::test]
    async fn only_a_ready_connection_is_kept_idle() {
        let host = Host::new("some-url", 30000);
        let policy = ClientPolicy {
            max_conns_per_node: 1,
            ..ClientPolicy::default()
        };
        for state in every_state() {
            let ready = state == ConnectionState::Ready;
            let kept = (usize::from(ready), usize::from(ready));

            // Parked on a slot.
            let q = Queue::with_capacity(1, host.clone(), policy.clone(), None, None, None);
            let mut conn = Connection::new(&host, &policy, None).await.unwrap();
            conn.state = state.clone();
            q.reserve().expect("free").park(conn);
            assert_eq!((q.reserved(), q.num_conns()), kept, "parked while {state:?}");

            // Returned by the command that had it.
            let q = Queue::with_capacity(1, host.clone(), policy.clone(), None, None, None);
            let mut conn = Connection::new(&host, &policy, None).await.unwrap();
            conn.state = state.clone();
            drop(q.reserve().expect("free").lend(conn));
            assert_eq!((q.reserved(), q.num_conns()), kept, "returned while {state:?}");

            // Whatever is idle is handed out ready.
            if let Ok(conn) = q.get() {
                assert_eq!(conn.state, ConnectionState::Ready);
            }
        }
    }

    /// With fewer connections allowed than there are queues, some queues
    /// have no slot at all. The pool works round them from any hint.
    #[aerospike_macro::test]
    async fn a_pool_with_queues_of_no_slots_works_round_them() {
        let policy = ClientPolicy {
            conn_pools_per_node: 3,
            max_conns_per_node: 1,
            ..ClientPolicy::default()
        };
        for hint in 0..6u8 {
            let p = ConnectionPool::new(Host::new("some-url", 30000), policy.clone(), None, None, None);
            assert!(p.get(hint).is_err(), "hint {hint}: nothing is idle yet");
            let conn = p.make_conn(usize::from(hint)).await.expect("the one slot is found");
            assert_eq!(p.total_reserved(), 1);
            assert!(p.reserve_queue(usize::from(hint)).is_none(), "hint {hint}: the pool is full");
            assert!(p.make_conn(usize::from(hint)).await.is_err());
            drop(conn);
            assert_eq!((p.total_reserved(), p.num_conns()), (1, 1));
            assert!(p.get(hint).is_ok(), "hint {hint}: the idle one is found");
        }
    }

    /// The queues' shares add up to the limit and are within one of each
    /// other, for every number of queues and a range of limits that includes
    /// the largest.
    #[test]
    fn the_capacity_is_shared_out_whole() {
        let limits = (0..=1024).chain(usize::MAX - 1024..=usize::MAX);
        for num_conns in limits {
            for num_queues in 1..=255usize {
                let shares = (0..num_queues).map(|i| super::queue_capacity(num_conns, num_queues, i));
                let (mut total, mut least, mut most) = (0usize, usize::MAX, 0);
                for share in shares {
                    total = total.checked_add(share).expect("the shares fit the limit");
                    least = least.min(share);
                    most = most.max(share);
                }
                assert_eq!(total, num_conns, "{num_conns} among {num_queues}");
                assert!(most - least <= 1, "{num_conns} among {num_queues}");
            }
        }
    }

    /// "No limit" written as the largest count: the queue used to set aside
    /// room for that many connections at once, which no allocator can give.
    #[test]
    fn a_pool_with_no_practical_limit_builds() {
        for pools in [1, 3] {
            let policy = ClientPolicy {
                conn_pools_per_node: pools,
                max_conns_per_node: usize::MAX,
                ..ClientPolicy::default()
            };
            let p = ConnectionPool::new(Host::new("some-url", 30000), policy, None, None, None);
            assert!(p.reserve_queue(0).is_some());
        }
    }
}

/// Every interleaving of a few threads on one queue's accounting: see
/// `proofs/client/README.md` at the workspace root.
#[cfg(all(test, aerospike_loom))]
mod loom_tests {
    use super::{sync, ClientPolicy, Host, Oldest, Ordering, Queue, Slots};
    use loom::sync::Arc;
    use loom::thread;

    /// Three callers want a slot of a queue of two: two get one, whatever the
    /// order.
    #[test]
    fn loom_reservations_never_pass_the_capacity() {
        loom::model(|| {
            let slots = Arc::new(Slots::<usize>::new(2));
            let callers: Vec<_> = (0..3)
                .map(|_| {
                    let slots = slots.clone();
                    thread::spawn(move || usize::from(slots.try_reserve()))
                })
                .collect();
            let reserved: usize = callers.into_iter().map(|c| c.join().unwrap()).sum();
            assert_eq!(reserved, 2);
            assert_eq!(slots.reserved(), 2);
        });
    }

    /// Two callers want the one slot of a queue: one gets it, and the item
    /// it parks on the slot is kept.
    #[test]
    fn loom_an_item_parked_on_a_held_slot_is_kept() {
        loom::model(|| {
            let slots = Arc::new(Slots::<usize>::new(1));
            let callers: Vec<_> = (0..2)
                .map(|id| {
                    let slots = slots.clone();
                    thread::spawn(move || {
                        if slots.try_reserve() {
                            assert!(slots.park(id).is_ok(), "a held slot has room");
                        }
                    })
                })
                .collect();
            for caller in callers {
                caller.join().unwrap();
            }
            assert_eq!((slots.reserved(), slots.len()), (1, 1));
        });
    }

    /// One caller opens and parks, one takes and closes, one closes the
    /// queue, as a node removed under load: no slot is lost and none is
    /// given back twice, and the closed queue ends with no idle item and no
    /// slot in use, whenever the close came.
    #[test]
    fn loom_parking_taking_and_closing_leave_nothing() {
        loom::model(|| {
            let slots = Arc::new(Slots::<usize>::new(2));
            assert!(slots.try_reserve());
            assert!(slots.park(0).is_ok());

            let opener = {
                let slots = slots.clone();
                thread::spawn(move || {
                    if slots.try_reserve() && slots.park(1).is_err() {
                        // Closed since the slot was taken: the item is the
                        // caller's to close, and so is the slot.
                        slots.release();
                    }
                })
            };
            let taker = {
                let slots = slots.clone();
                thread::spawn(move || {
                    if slots.take_newest().is_some() {
                        slots.release();
                    }
                })
            };
            let closer = {
                let slots = slots.clone();
                thread::spawn(move || {
                    for _ in slots.close() {
                        slots.release();
                    }
                })
            };
            opener.join().unwrap();
            taker.join().unwrap();
            closer.join().unwrap();
            assert_eq!((slots.reserved(), slots.len()), (0, 0));
            assert!(!slots.try_reserve(), "a closed queue gives out no slot");
        });
    }

    /// A connection out with a command comes back while its node is
    /// removed: it is kept by neither order of the two.
    #[test]
    fn loom_an_item_returned_during_the_close_is_not_kept() {
        loom::model(|| {
            let slots = Arc::new(Slots::<usize>::new(1));
            assert!(slots.try_reserve()); // out with a caller
            let returning = {
                let slots = slots.clone();
                thread::spawn(move || {
                    if slots.park(7).is_err() {
                        slots.release();
                    }
                })
            };
            let closer = {
                let slots = slots.clone();
                thread::spawn(move || {
                    for _ in slots.close() {
                        slots.release();
                    }
                })
            };
            returning.join().unwrap();
            closer.join().unwrap();
            assert_eq!((slots.reserved(), slots.len()), (0, 0));
        });
    }

    /// A connection out with a caller comes back while tend looks at the
    /// oldest one: tend either sees the queue or skips it, and the count
    /// holds either way.
    #[test]
    fn loom_the_idle_sweep_and_a_return_keep_the_count() {
        loom::model(|| {
            let slots = Arc::new(Slots::<usize>::new(2));
            assert!(slots.try_reserve());
            assert!(slots.park(0).is_ok());
            assert!(slots.try_reserve()); // out with a caller

            let returning = {
                let slots = slots.clone();
                thread::spawn(move || assert!(slots.park(1).is_ok(), "a held slot has room"))
            };
            let sweep = {
                let slots = slots.clone();
                thread::spawn(move || {
                    if let Oldest::Taken(oldest) = slots.try_take_oldest_if(|_| true) {
                        assert_eq!(oldest, 0, "the oldest is the one parked first");
                        slots.release();
                    }
                })
            };
            returning.join().unwrap();
            sweep.join().unwrap();
            assert_eq!(slots.reserved(), slots.len());
        });
    }

    /// Two connections come back at once: the one parked first carries the
    /// earlier mark, whichever thread read the clock first.
    #[test]
    fn loom_the_marks_follow_the_order_of_parking() {
        loom::model(|| {
            let slots = Arc::new(Slots::<u64>::new(2));
            let clock = Arc::new(sync::AtomicU64::new(1));
            assert!(slots.try_reserve() && slots.try_reserve());
            let returning: Vec<_> = (0..2)
                .map(|_| {
                    let (slots, clock) = (slots.clone(), clock.clone());
                    thread::spawn(move || {
                        let stamp = |mark: &mut u64| *mark = clock.fetch_add(1, Ordering::SeqCst);
                        assert!(slots.park_stamped(0, stamp).is_ok(), "a held slot has room");
                    })
                })
                .collect();
            for thread in returning {
                thread.join().unwrap();
            }
            let marks = slots.close();
            assert!(marks[0] < marks[1], "{marks:?}");
        });
    }

    /// Two callers race for the one slot of a real queue and give it up
    /// unused: the slot is free at the end, and was never held twice.
    #[test]
    fn loom_a_slot_dropped_unused_goes_back_once() {
        loom::model(|| {
            let policy = ClientPolicy::default();
            let queue = Queue::with_capacity(1, Host::new("h", 3000), policy, None, None, None);
            let callers: Vec<_> = (0..2)
                .map(|_| {
                    let queue = queue.clone();
                    thread::spawn(move || {
                        if let Some(slot) = queue.reserve() {
                            assert_eq!(queue.reserved_count(), 1);
                            drop(slot);
                        }
                    })
                })
                .collect();
            for caller in callers {
                caller.join().unwrap();
            }
            assert_eq!(queue.reserved_count(), 0);
            assert!(queue.reserve().is_some());
        });
    }
}

/// Proofs by the Kani model checker: see `proofs/client/README.md` at the
/// workspace root. The queue's accounting holds a token in place of a
/// connection, and is checked from every state within its invariant
/// (`idle items <= reserved <= capacity`) rather than along sequences of
/// calls.
#[cfg(kani)]
mod proofs {
    use super::{
        next_queue, queue_capacity, sync, tail_action, IdleStatus, Oldest, Ordering, Slots,
        TailAction,
    };

    const CAPACITY: usize = 2;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Token(u8);

    /// Any queue of two slots within the invariant, with the number of idle
    /// items and of reserved slots it was built with.
    fn any_slots() -> (Slots<Token>, usize, usize) {
        let slots = Slots::new(CAPACITY);
        let len: usize = kani::any();
        let reserved: usize = kani::any();
        kani::assume(len <= reserved && reserved <= CAPACITY);
        {
            let mut idle = sync::lock(&slots.idle);
            if len > 0 {
                idle.push_back(Token(kani::any()));
            }
            if len > 1 {
                idle.push_back(Token(kani::any()));
            }
        }
        slots.reserved.store(reserved, Ordering::Relaxed);
        (slots, len, reserved)
    }

    fn check_invariant(slots: &Slots<Token>) {
        assert!(slots.len() <= slots.reserved());
        assert!(slots.reserved() <= CAPACITY);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn a_slot_is_reserved_exactly_when_one_is_free() {
        let (slots, len, reserved) = any_slots();
        let got = slots.try_reserve();
        assert_eq!(got, reserved < CAPACITY);
        assert_eq!(slots.reserved(), reserved + usize::from(got));
        assert_eq!(slots.len(), len);
        check_invariant(&slots);
    }

    /// The caller holds a slot with no idle item on it (`len < reserved`).
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_slot_released_by_its_holder_keeps_the_invariant() {
        let (slots, len, reserved) = any_slots();
        kani::assume(len < reserved);
        slots.release();
        assert_eq!(slots.reserved(), reserved - 1);
        assert_eq!(slots.len(), len);
        check_invariant(&slots);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn a_release_never_takes_the_count_below_zero() {
        let slots = Slots::<Token>::new(CAPACITY);
        slots.release();
        assert_eq!(slots.reserved(), 0);
    }

    /// The caller holds a slot with no idle item on it: there is room. One
    /// harness for each number of idle items, which the solver needs fixed
    /// to follow a push.
    fn check_park_on_a_held_slot(len: usize) {
        let slots = Slots::new(CAPACITY);
        for _ in 0..len {
            sync::lock(&slots.idle).push_back(Token(kani::any()));
        }
        let reserved: usize = kani::any();
        kani::assume(len < reserved && reserved <= CAPACITY);
        slots.reserved.store(reserved, Ordering::Relaxed);

        let item = Token(kani::any());
        assert!(slots.park(item).is_ok());
        assert_eq!(slots.len(), len + 1);
        assert_eq!(slots.reserved(), reserved);
        check_invariant(&slots);
        assert_eq!(slots.take_newest(), Some(item));
    }

    #[kani::proof]
    fn an_item_parked_on_a_held_slot_of_an_empty_queue_is_kept() {
        check_park_on_a_held_slot(0);
    }

    #[kani::proof]
    fn an_item_parked_on_a_held_slot_beside_another_is_kept() {
        check_park_on_a_held_slot(1);
    }

    /// An item is marked with the time of its return as it is parked. While
    /// the clock does not go back, the marks follow the order of the queue,
    /// and so do the deadlines, which are a mark and one timeout for all:
    /// at any time, when the item parked first has time left, each has. That
    /// is what lets the idle sweep stop at the first one it leaves.
    fn check_the_marks_follow_the_order(len: usize) {
        let slots = Slots::<u64>::new(CAPACITY);
        let mut latest = 0u64;
        for _ in 0..len {
            let mark: u64 = kani::any();
            kani::assume(mark >= latest);
            sync::lock(&slots.idle).push_back(mark);
            latest = mark;
        }
        slots.reserved.store(CAPACITY, Ordering::Relaxed);
        let now: u64 = kani::any();
        kani::assume(now >= latest);

        assert!(slots.park_stamped(0, |mark| *mark = now).is_ok());

        let timeout: u64 = kani::any();
        let at: u64 = kani::any();
        let has_time_left = |mark: u64| at < mark.saturating_add(timeout);
        let idle = sync::lock(&slots.idle);
        let mut earlier = 0u64;
        let mut index = 0;
        while index < idle.len() {
            assert!(idle[index] >= earlier);
            if has_time_left(idle[0]) {
                assert!(has_time_left(idle[index]));
            }
            earlier = idle[index];
            index += 1;
        }
        assert_eq!(idle[len], now, "the item parked last carries the time of its return");
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn the_item_parked_first_expires_first_in_a_queue_of_one() {
        check_the_marks_follow_the_order(0);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn the_item_parked_first_expires_first_in_a_queue_of_two() {
        check_the_marks_follow_the_order(1);
    }

    /// A queue that has no room marks nothing: the item is given back as it
    /// came.
    #[kani::proof]
    fn an_item_given_back_is_not_marked() {
        let slots = Slots::<u64>::new(0);
        let item: u64 = kani::any();
        assert_eq!(slots.park_stamped(item, |mark| *mark = !*mark), Err(item));
    }

    /// A queue of no slots, as some are when fewer connections are allowed
    /// than there are queues: it gives out no slot, keeps nothing, and every
    /// operation on it is safe.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_queue_of_no_slots_holds_nothing() {
        let slots = Slots::<Token>::new(0);
        assert!(!slots.try_reserve());
        let item = Token(kani::any());
        assert_eq!(slots.park(item), Err(item));
        assert_eq!(slots.take_newest(), None);
        assert!(slots.try_take_oldest_if(|_| true) == Oldest::Left);
        slots.release();
        assert_eq!((slots.len(), slots.reserved()), (0, 0));
        assert!(slots.close().is_empty());
    }

    #[kani::proof]
    fn an_item_parked_on_a_full_queue_is_given_back() {
        let (slots, len, _) = any_slots();
        kani::assume(len == CAPACITY);
        let item = Token(kani::any());
        assert_eq!(slots.park(item), Err(item));
        assert_eq!(slots.len(), CAPACITY);
        check_invariant(&slots);
    }

    #[kani::proof]
    fn taking_an_item_leaves_its_slot_reserved() {
        let (slots, len, reserved) = any_slots();
        let taken = slots.take_newest();
        assert_eq!(taken.is_some(), len > 0);
        assert_eq!(slots.len(), len - usize::from(taken.is_some()));
        assert_eq!(slots.reserved(), reserved);
        check_invariant(&slots);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn the_newest_is_taken_first_and_the_oldest_is_the_tail() {
        let slots = Slots::<Token>::new(CAPACITY);
        let (first, second) = (Token(kani::any()), Token(kani::any()));
        assert!(slots.try_reserve() && slots.park(first).is_ok());
        assert!(slots.try_reserve() && slots.park(second).is_ok());
        if kani::any() {
            assert_eq!(slots.take_newest(), Some(second));
            assert_eq!(slots.take_newest(), Some(first));
        } else {
            assert_eq!(slots.try_take_oldest_if(|_| true), Oldest::Taken(first));
            assert_eq!(slots.try_take_oldest_if(|_| true), Oldest::Taken(second));
        }
        assert_eq!(slots.take_newest(), None);
    }

    #[kani::proof]
    fn the_oldest_is_taken_only_when_wanted() {
        let (slots, len, reserved) = any_slots();
        let wanted: bool = kani::any();
        let taken = slots.try_take_oldest_if(|_| wanted);
        assert!(taken != Oldest::InUse, "no other caller holds the queue");
        let took = matches!(taken, Oldest::Taken(_));
        assert_eq!(took, wanted && len > 0);
        assert_eq!(slots.len(), len - usize::from(took));
        assert_eq!(slots.reserved(), reserved);
        check_invariant(&slots);
    }

    #[kani::proof]
    #[kani::unwind(4)]
    fn closing_takes_every_idle_item() {
        let (slots, len, reserved) = any_slots();
        let drained = slots.close();
        assert_eq!(drained.len(), len);
        assert_eq!(slots.len(), 0);
        assert_eq!(slots.reserved(), reserved);
        // Each item's slot is the caller's to release.
        for _ in drained {
            slots.release();
        }
        assert_eq!(slots.reserved(), reserved - len);
        check_invariant(&slots);
    }

    /// A closed queue stays empty and gives out no slot, from any state
    /// within the invariant: an item parked on a slot taken before the close
    /// is given back, a release still counts down, and nothing is there to
    /// take.
    #[kani::proof]
    #[kani::unwind(4)]
    fn a_closed_queue_keeps_nothing_and_gives_out_no_slot() {
        let (slots, len, reserved) = any_slots();
        for _ in slots.close() {
            slots.release();
        }
        let held = reserved - len;
        assert!(!slots.try_reserve());
        let item = Token(kani::any());
        assert_eq!(slots.park(item), Err(item));
        assert_eq!(slots.take_newest(), None);
        assert!(slots.try_take_oldest_if(|_| true) == Oldest::Left);
        assert_eq!((slots.len(), slots.reserved()), (0, held));
        if held > 0 {
            slots.release();
            assert_eq!(slots.reserved(), held - 1);
        }
        // Closing again changes nothing.
        assert!(slots.close().is_empty());
        assert!(!slots.try_reserve());
    }

    /// A queue looked at while another caller holds it is skipped, not waited
    /// for.
    #[kani::proof]
    fn a_queue_in_use_is_skipped() {
        let (slots, len, _) = any_slots();
        let held = sync::lock(&slots.idle);
        assert!(slots.try_take_oldest_if(|_| true) == Oldest::InUse);
        assert_eq!(held.len(), len);
    }

    /// Each queue has an equal share or one more, the first queues take the
    /// remainder, and the shares add up to the limit (`extra` queues hold
    /// `share + 1`, the others `share`): no queue is two apart from another
    /// and nothing is lost in the division. Over limits of 8 bits, where the
    /// solver can follow a division; the test
    /// `the_capacity_is_shared_out_whole` walks the wider range.
    #[kani::proof]
    #[kani::solver(kissat)]
    fn the_capacity_is_shared_out_whole() {
        let num_conns = usize::from(kani::any::<u8>());
        let num_queues = usize::from(kani::any::<u8>());
        let index: usize = kani::any();
        kani::assume(num_queues >= 1 && index < num_queues);

        let share = num_conns / num_queues;
        let extra = num_conns % num_queues;
        assert_eq!(
            queue_capacity(num_conns, num_queues, index),
            share + usize::from(index < extra)
        );
        assert_eq!(extra * (share + 1) + (num_queues - extra) * share, num_conns);
    }

    #[kani::proof]
    #[kani::unwind(5)]
    fn the_shares_of_up_to_four_queues_add_up() {
        let num_conns: usize = kani::any();
        let num_queues: usize = kani::any();
        kani::assume((1..=4).contains(&num_queues));
        let mut total = 0;
        let mut index = 0;
        while index < num_queues {
            total += queue_capacity(num_conns, num_queues, index);
            index += 1;
        }
        assert_eq!(total, num_conns);
    }

    #[kani::proof]
    fn the_next_queue_is_one_on_going_round() {
        let num_queues: usize = kani::any();
        let index: usize = kani::any();
        kani::assume(index < num_queues);
        let next = next_queue(index, num_queues);
        assert!(next < num_queues);
        assert_eq!(next, (index + 1) % num_queues);
    }

    /// From any hint, as many steps as there are queues look at each queue
    /// once and end where they began.
    #[kani::proof]
    #[kani::unwind(5)]
    fn a_round_looks_at_every_queue_once() {
        let num_queues: usize = kani::any();
        let hint: usize = kani::any();
        kani::assume((1..=4).contains(&num_queues));
        let start = hint % num_queues;
        let mut seen = [0u8; 4];
        let mut index = start;
        let mut steps = 0;
        while steps < num_queues {
            seen[index] += 1;
            index = next_queue(index, num_queues);
            steps += 1;
        }
        assert_eq!(index, start);
        let mut queue = 0;
        while queue < num_queues {
            assert_eq!(seen[queue], 1);
            queue += 1;
        }
    }

    fn any_status() -> IdleStatus {
        match kani::any::<u8>() % 3 {
            0 => IdleStatus::Fresh,
            1 => IdleStatus::ExpiringSoon,
            _ => IdleStatus::Expired,
        }
    }

    /// The floor (`min_conns_per_node`) is never closed, a fresh connection
    /// is never touched, and a connection the pool is waiting to retire is
    /// never kept alive.
    #[kani::proof]
    fn the_idle_sweep_keeps_the_floor_and_leaves_the_fresh_alone() {
        let status = any_status();
        let may_retire: bool = kani::any();
        let action = tail_action(status, may_retire);
        assert_eq!(
            action == TailAction::Retire,
            may_retire && status == IdleStatus::Expired
        );
        assert_eq!(
            action == TailAction::KeepAlive,
            !may_retire && status != IdleStatus::Fresh
        );
    }
}
