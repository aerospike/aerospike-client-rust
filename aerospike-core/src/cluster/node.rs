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

use super::tend_rules::{self, PeersGeneration};
use indexmap::IndexMap;
use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::result::Result as StdResult;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use aerospike_rt::Mutex as AsyncMutex;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use hazarc::AtomicArc;

use crate::cluster::node_validator::{no_node_name, normalize_cluster_name, NodeValidator};
use crate::cluster::peers::{Peer, Peers};
use crate::cluster::peers_parser::PeersParser;
use crate::cluster::Cluster;
use crate::discovery::{Endpoint, SourceList};
use crate::cluster::CLIENT_VERSION;
use crate::commands::{retry_rules, Message};
use crate::errors::{Error, Result};
use crate::metrics::{CloseReason, NodeMetrics, PoolGauges};
use crate::net::{
    sweep_queues, Connection, ConnectionPool, Host, Look, PasswordHash, PooledConnection,
    TailVerdict,
};
use crate::policy::{AdminPolicy, ClientPolicy};
use crate::Version;

pub const PARTITIONS: usize = 4096;
pub const PARTITION_GENERATION: &str = "partition-generation";
pub const PEERS_GENERATION: &str = "peers-generation";
pub const REBALANCE_GENERATION: &str = "rebalance-generation";

/// Safety margin added to the keep-alive look-ahead: a floor connection is
/// healed once its idle deadline is within `tend_interval + this`, so a late
/// or skipped tend pass cannot let it expire in the pool.
const KEEPALIVE_MARGIN: Duration = Duration::from_secs(1);

/// What the opens of a node's connections last showed: the failure of an
/// open, kept until the node answers. An open that began before the node
/// last answered says nothing of the node now, so its failure is dropped.
#[derive(Debug, Default)]
struct OpenVerdict {
    /// How often the node has answered, and the failure of an open that
    /// began after the last of those times.
    state: std::sync::Mutex<(u64, Option<Error>)>,
}

impl OpenVerdict {
    fn state(&self) -> std::sync::MutexGuard<'_, (u64, Option<Error>)> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// An open begins: what it gives back to [`failed`](Self::failed).
    fn begin(&self) -> u64 {
        self.state().0
    }

    /// The node answered: an open of a connection or a refresh succeeded.
    fn answered(&self) {
        let mut state = self.state();
        state.0 = state.0.wrapping_add(1);
        state.1 = None;
    }

    /// An open that began at `began` failed.
    fn failed(&self, began: u64, err: Error) {
        let mut state = self.state();
        if state.0 == began {
            state.1 = Some(err);
        }
    }

    fn failure(&self) -> Option<Error> {
        self.state().1.clone()
    }
}

/// A server node of the cluster: its name, address and version, its
/// connection pool and its tend state.
#[derive(Debug)]
pub struct Node {
    client_policy: ClientPolicy,
    name: String,
    host: Host,
    aliases: AtomicArc<Vec<Host>>,
    address: String,

    connection_pool: ConnectionPool,
    /// The client's one password hash, read when the tend connection logs
    /// in. The pool has the same one.
    password_hash: PasswordHash,
    /// Long-lived dedicated socket used by `tend()` and friends:
    /// `refresh`, `refresh_peers`, partition map fetch, rack-ids fetch.
    /// Lazy-opened on first use and reused on subsequent tends so we don't
    /// pay LOGIN + TCP-handshake every cycle. On any error it's torn down
    /// so the next tend will reopen.
    tend_connection: AsyncMutex<Option<Connection>>,
    failures: AtomicUsize,
    /// Consecutive tends in which this node's refresh failed. `failures`
    /// can rise more than once a tend (a peers or partition fetch failing
    /// after the refresh), so it does not count tends.
    failed_tends: AtomicUsize,
    /// The address of this node's hostname the last move attempt tried, so
    /// the next attempt takes the one after it.
    move_address: std::sync::Mutex<Option<String>>,
    /// Move attempts since the node last answered.
    move_tries: AtomicUsize,

    partition_generation: AtomicIsize,
    rebalance_generation: AtomicIsize,
    peers_generation: AtomicIsize,
    peers_count: AtomicUsize,
    partition_changed: AtomicBool,
    rebalance_changed: AtomicBool,
    // Which racks are these things part of
    rack_ids: AtomicArc<HashMap<String, usize>>,
    reference_count: AtomicUsize,
    refresh_count: AtomicUsize,
    responded: AtomicBool,
    active: AtomicBool,
    /// Admitted under `use_services_alternate` without an alternate address
    /// because it had no peers; see `NodeValidator::alternate_missing`.
    admitted_without_alternate: bool,
    /// The one-time error for `admitted_without_alternate` once peers appear
    /// has been logged.
    alternate_warned: AtomicBool,
    version: Version,
    /// Cluster name **as reported by the server** (`cluster-name` info),
    /// refreshed every tend. Distinct from `ClientPolicy::cluster_name`,
    /// which is what the user asked to validate against. `None` when the
    /// server has no cluster name configured.
    server_cluster_name: RwLock<Option<String>>,
    /// Per-`error_rate_window` circuit breaker state. `error_rate_count`
    /// is bumped on every retriable failure (network error, server
    /// `TIMEOUT` / `DEVICE_OVERLOAD` / `KEY_BUSY`, connection-close-on-error)
    /// and reset every `error_rate_window` tend iterations.
    /// `node_max_error_rate` is the per-node ceiling — it adapts each
    /// reset, doubling on a clean window (capped at the cluster setting)
    /// or halving when the previous window tripped.
    error_rate_count: AtomicUsize,
    node_max_error_rate: AtomicUsize,
    /// Why the last background connection open failed, until an open or a
    /// refresh succeeds. While it is set and the node holds no open
    /// connection, a command that finds the pool empty fails with it
    /// instead of waiting for a connection.
    conn_fill_error: Arc<OpenVerdict>,
    /// Background opens under way for this node. Each holds a pool slot
    /// without being a connection yet.
    fills_in_flight: Arc<OpeningCount>,
    /// Cached hostname that resolves to this node's IP. Populated by
    /// `Cluster::peer_exists` on the first successful DNS-aware match, so
    /// subsequent tends can short-circuit the lookup.
    hostname: std::sync::OnceLock<String>,
    /// The addresses this node's peers last advertised for it, before
    /// translation. A change is reported to the address translator as a
    /// cluster view change.
    advertised_hosts: std::sync::Mutex<Option<Vec<Host>>>,
    /// Per-node metrics. Shared with the connection pool so connection
    /// lifecycle events are recorded against the same sink.
    metrics: Arc<NodeMetrics>,
    /// Cluster-wide count of connections currently being opened by background
    /// fill tasks. Shared across every node of the cluster and checked against
    /// `ClientPolicy::opening_connection_threshold` before spawning a fill —
    /// mirrors the Go client's `Cluster.connectionThreshold`.
    opening_connections: Arc<OpeningCount>,
}

/// The cluster-wide count of connections being opened in the background. The
/// atomic is the one the proof tools can stand in for (`net/sync.rs`).
pub type OpeningCount = crate::net::sync::AtomicUsize;

/// One place in the cluster-wide count of connections being opened in the
/// background ([`ClientPolicy::opening_connection_threshold`]). The place is
/// given up when this is dropped, so an open that fails, panics or is dropped
/// with its task cannot hold it for good.
struct OpeningPlace(Option<Arc<OpeningCount>>);

impl OpeningPlace {
    /// `None` when `threshold` opens are under way already. A threshold of
    /// zero is no limit, and nothing is counted.
    fn take(opening: &Arc<OpeningCount>, threshold: usize) -> Option<Self> {
        if threshold == 0 {
            return Some(Self(None));
        }
        opening
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                (count < threshold).then(|| count + 1)
            })
            .ok()
            .map(|_| Self(Some(opening.clone())))
    }
}

impl Drop for OpeningPlace {
    fn drop(&mut self) {
        if let Some(opening) = &self.0 {
            opening.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// One background open in a node's count of them. It leaves the count when
/// this is dropped, so an open that panics or is dropped with its task is
/// not counted for good: the count would then say that the node's
/// connections are opens under way, and a healthy node would fail commands
/// that should wait.
struct FillInFlight(Arc<OpeningCount>);

impl FillInFlight {
    fn begin(count: &Arc<OpeningCount>) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        Self(count.clone())
    }
}

impl Drop for FillInFlight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Await a spawned probe task. A panicked task degrades to a failed probe
/// (`None`) on both runtimes, so the tend task survives.
async fn await_spawned_task<T>(handle: aerospike_rt::task::JoinHandle<Option<T>>) -> Option<T> {
    use futures::FutureExt;
    std::panic::AssertUnwindSafe(async move {
        #[cfg(feature = "rt-tokio")]
        return handle.await.ok().flatten();

        #[cfg(feature = "rt-async-std")]
        return handle.await; // task panic re-raises here → caught below
    })
    .catch_unwind()
    .await
    .ok() // Err(payload) = a panic was caught → None
    .flatten()
}

impl Drop for Node {
    fn drop(&mut self) {
        debug!("Node closed {self}");
        self.close();
        // The tend socket (if any) is held inside `tend_connection` and
        // will be torn down by `Connection`'s own `Drop` impl when this
        // `Node` drops — no manual close needed here.
    }
}

impl Node {
    #![allow(missing_docs)]
    /// A node with a password hash of its own, for a test that has no
    /// cluster to take one from.
    #[cfg(test)]
    pub(crate) fn new(
        client_policy: ClientPolicy,
        nv: Arc<NodeValidator>,
        metrics: Arc<NodeMetrics>,
        opening_connections: Arc<OpeningCount>,
        buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
    ) -> Self {
        let password_hash = PasswordHash::of_tested(&client_policy);
        Self::with_password_hash(client_policy, nv, metrics, opening_connections, buffer_pool, password_hash)
    }

    /// A node that logs in with the cluster's password hash, on its tend
    /// connection and on every connection of its pool.
    pub(crate) fn with_password_hash(
        client_policy: ClientPolicy,
        nv: Arc<NodeValidator>,
        metrics: Arc<NodeMetrics>,
        opening_connections: Arc<OpeningCount>,
        buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,
        password_hash: PasswordHash,
    ) -> Self {
        Node {
            opening_connections,
            client_policy: client_policy.clone(),
            name: nv.name.clone(),
            aliases: AtomicArc::from(nv.aliases.clone()),
            address: nv.address.clone(),

            host: nv.aliases[0].clone(),
            rebalance_generation: AtomicIsize::new(if client_policy.rack_aware() { -1 } else { 0 }),
            // Under `for_login_only` the pool's addresses are the cleartext
            // ones; it keeps the node's TLS address and the token from
            // validation so it can renew the session over TLS without ever
            // logging in on a clear socket.
            connection_pool: ConnectionPool::with_password_hash(
                nv.aliases[0].clone(),
                client_policy.clone(),
                nv.login_host.clone().map(|tls_host| crate::net::LoginOnly {
                    tls_host,
                    session: nv.session.clone(),
                }),
                Some(metrics.clone()),
                buffer_pool,
                password_hash.clone(),
            ),
            password_hash,
            metrics,
            tend_connection: AsyncMutex::new(None),
            failures: AtomicUsize::new(0),
            failed_tends: AtomicUsize::new(0),
            move_address: std::sync::Mutex::new(None),
            move_tries: AtomicUsize::new(0),
            error_rate_count: AtomicUsize::new(0),
            node_max_error_rate: AtomicUsize::new(client_policy.max_error_rate),
            conn_fill_error: Arc::new(OpenVerdict::default()),
            fills_in_flight: Arc::new(OpeningCount::new(0)),
            partition_generation: AtomicIsize::new(-1),
            peers_generation: AtomicIsize::new(-1),
            peers_count: AtomicUsize::new(0),
            // `partition_changed` means "this node's parsed partition
            // generation differs from the server's", which for a brand-new
            // node is true by definition: `partition_generation` starts at
            // -1, and every real generation is >= 0. Starting it `true` lets
            // the tend cycle that *creates* the node also fetch its partition
            // map, instead of leaving the work to the next cycle: the seeding
            // cycle takes its node snapshot before seeding, so phase 1 — the
            // only other place this flag is raised — never sees freshly
            // seeded nodes, and phase 4 would otherwise find nothing to do.
            partition_changed: AtomicBool::new(true),
            rebalance_changed: AtomicBool::new(false),
            refresh_count: AtomicUsize::new(0),
            reference_count: AtomicUsize::new(0),
            responded: AtomicBool::new(false),
            active: AtomicBool::new(true),
            admitted_without_alternate: nv.alternate_missing,
            alternate_warned: AtomicBool::new(false),
            server_cluster_name: RwLock::new(nv.cluster_name.clone()),
            version: nv.version.clone(),
            rack_ids: AtomicArc::from(HashMap::new()),
            hostname: nv
                .hostname
                .clone()
                .map_or_else(std::sync::OnceLock::new, std::sync::OnceLock::from),
            advertised_hosts: std::sync::Mutex::new(None),
        }
    }

    /// What this node's peers last advertised for it, to hand to the node
    /// that takes its place at another address.
    pub(crate) fn advertised(&self) -> Option<Vec<Host>> {
        crate::locks::lock(&self.advertised_hosts).clone()
    }

    /// Consecutive tends in which this node's refresh failed.
    #[doc(hidden)] // test support, not a stable API
    pub fn failed_tends(&self) -> usize {
        self.failed_tends.load(Ordering::Relaxed)
    }

    /// The next address of this node's hostname to try moving to: the one
    /// after the address tried last, skipping the address the node is on.
    /// `None` when the name has no other address. Records the choice and
    /// counts the try.
    pub(crate) fn next_move_address(&self, addresses: &[String]) -> Option<String> {
        let own = &self.host.name;
        let mut tried = crate::locks::lock(&self.move_address);
        let start = tried
            .as_ref()
            .and_then(|last| addresses.iter().position(|a| a == last))
            .map_or(0, |at| at + 1);
        let next = (0..addresses.len())
            .map(|i| &addresses[(start + i) % addresses.len()])
            .find(|a| *a != own)
            .cloned()?;
        *tried = Some(next.clone());
        self.move_tries.fetch_add(1, Ordering::Relaxed);
        Some(next)
    }

    /// Whether this node's hostname still has an address the node has not
    /// tried to move to since it last answered. A failing node no peer names
    /// is kept while it has one.
    pub(crate) async fn has_move_candidate(&self) -> bool {
        let Some(hostname) = self.cached_hostname() else {
            return false;
        };
        if !self.is_active() {
            return false;
        }
        let Ok(addresses) = aerospike_rt::lookup_host(hostname, self.host.port).await else {
            return false;
        };
        let others = addresses
            .iter()
            .filter(|a| a.ip().to_string() != self.host.name)
            .count();
        self.move_tries.load(Ordering::Relaxed) < others
    }

    /// Records what peers advertise for this node. Returns `true` when an
    /// earlier record exists and differs.
    pub(crate) fn update_advertised(&self, hosts: Vec<Host>) -> bool {
        let mut current = crate::locks::lock(&self.advertised_hosts);
        let changed = current.as_ref().is_some_and(|c| *c != hosts);
        *current = Some(hosts);
        changed
    }

    /// The address of the node, as `host:port`.
    pub fn address(&self) -> &str {
        &self.address
    }

    /// The name of the node, as the server reports it.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The server version of the node.
    pub const fn version(&self) -> &Version {
        &self.version
    }

    /// The client policy that the node was built with.
    pub const fn client_policy(&self) -> &ClientPolicy {
        &self.client_policy
    }

    /// The host that the client connects to for this node.
    pub fn host(&self) -> Host {
        self.host.clone()
    }

    /// The hostname that resolves to the IP address of this node, when the
    /// client has cached one.
    pub fn cached_hostname(&self) -> Option<&str> {
        self.hostname.get().map(String::as_str)
    }

    /// Cache the hostname that resolved to this node's IP. No-op on the
    /// second call — first writer wins.
    #[doc(hidden)] // test support, not a stable API
    pub fn cache_hostname(&self, name: String) {
        let _ = self.hostname.set(name);
    }

    /// The number of times the current tend found this node in a peers list.
    pub fn reference_count(&self) -> usize {
        self.reference_count.load(Ordering::Relaxed)
    }

    /// Increments the reference count by 1.
    #[doc(hidden)] // test support, not a stable API
    pub fn increment_reference_count(&self) {
        self.reference_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Resets the reference count to 0. Called at the start of each tend
    /// cycle, before peer refresh.
    #[doc(hidden)] // test support, not a stable API
    pub fn reset_reference_count(&self) {
        self.reference_count.store(0, Ordering::Relaxed);
    }

    /// Resets the per-tend `partition_changed` flag.
    #[doc(hidden)] // test support, not a stable API
    pub fn set_partition_changed(&self, changed: bool) {
        self.partition_changed.store(changed, Ordering::Relaxed);
    }

    /// Resets the per-tend `rebalance_changed` flag.
    #[doc(hidden)] // test support, not a stable API
    pub fn set_rebalance_changed(&self, changed: bool) {
        self.rebalance_changed.store(changed, Ordering::Relaxed);
    }

    /// Whether the partition generation of the node changed in this tend.
    pub fn partition_changed(&self) -> bool {
        self.partition_changed.load(Ordering::Relaxed)
    }

    /// Whether the rebalance generation of the node changed in this tend.
    pub fn rebalance_changed(&self) -> bool {
        self.rebalance_changed.load(Ordering::Relaxed)
    }

    // Refresh the node
    /// Phase 1 of the tend cycle: Refresh node metadata and check generation numbers.
    ///
    /// Sends lightweight info commands to verify node identity and check
    /// peers / partition / rebalance generations. Does NOT fetch the full
    /// peer list — that happens in [`refresh_peers`](Self::refresh_peers)
    /// only when `peers.gen_changed` ends up true.
    pub(crate) async fn refresh(&self, peers: &Peers) -> Result<()> {
        if !self.is_active() {
            return Ok(());
        }

        let result = self.refresh_once(peers).await;
        if result.is_ok() {
            self.failed_tends.store(0, Ordering::Relaxed);
            self.move_tries.store(0, Ordering::Relaxed);
            *crate::locks::lock(&self.move_address) = None;
        } else {
            self.failed_tends.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    async fn refresh_once(&self, peers: &Peers) -> Result<()> {
        let rack_aware = self.client_policy.rack_aware();

        self.responded.store(false, Ordering::Relaxed);

        let mut commands = vec![
            "node",
            "cluster-name",
            PEERS_GENERATION,
            PARTITION_GENERATION,
        ];
        if rack_aware {
            commands.push(REBALANCE_GENERATION);
        }

        let admin_policy = AdminPolicy {
            timeout: self.client_policy.timeout,
        };

        let info_result = self.tend_info(&admin_policy, &commands).await;
        let info_map = match info_result {
            Ok(map) => map,
            Err(e) => {
                // On failure, force re-discovery on the next tend cycle.
                peers.raise_gen_changed();
                self.refresh_failed();
                return Err(e.chain_error("Info command failed"));
            }
        };

        if let Err(e) = self.validate_node(&info_map) {
            peers.raise_gen_changed();
            self.refresh_failed();
            return Err(e.chain_error("Failed to validate node"));
        }

        if let Err(e) = self.verify_peers_generation(&info_map, peers) {
            peers.raise_gen_changed();
            self.refresh_failed();
            return Err(e.chain_error("Failed to verify peers generation"));
        }

        if let Err(e) = self.verify_partition_generation(&info_map) {
            peers.raise_gen_changed();
            self.refresh_failed();
            return Err(e.chain_error("Failed to verify partition generation"));
        }

        if rack_aware {
            if let Err(e) = self.verify_rebalance_generation(&info_map) {
                peers.raise_gen_changed();
                self.refresh_failed();
                return Err(e.chain_error("Failed to verify rebalance generation"));
            }
        }

        peers.increment_refresh_count();

        // Reload peers, partitions and racks if there were failures on the
        // previous tend (mirror Java's behavior).
        if self.failures() > 0 {
            peers.raise_gen_changed();
            self.partition_changed.store(true, Ordering::Relaxed);
            if rack_aware {
                self.rebalance_changed.store(true, Ordering::Relaxed);
            }
        }

        self.reset_failures();
        // The node answers again: the next command waits for a fresh
        // connection instead of failing on an open that failed earlier.
        self.conn_fill_error.answered();
        self.responded.store(true, Ordering::Relaxed);
        self.refresh_count.fetch_add(1, Ordering::Relaxed);

        let _ = self.fill_min_conns().await;
        Ok(())
    }

    /// Phase 2: Fetch and parse the full peer list from the server.
    ///
    /// Only called when `peers.gen_changed` is true (i.e., when any node's
    /// peers generation changed during phase 1).
    ///
    /// Every advertised address goes through the cluster's address
    /// translator; a strict miss is logged and the address dropped. Under
    /// `use_services_alternate` the standard list is read too, so a peer with
    /// no alternate address is named and reported rather than silently
    /// missing.
    pub(crate) async fn refresh_peers(&self, cluster: &Cluster, peers: &Peers) -> Result<()> {
        // Don't refresh peers when node connection has already failed during this tend.
        if self.failures() > 0 || !self.is_active() {
            return Ok(());
        }

        let admin_policy = AdminPolicy {
            timeout: self.client_policy.timeout,
        };

        let peers_cmd = self.client_policy.peers_string();
        let alternate = self.client_policy.use_services_alternate;
        let std_cmd = self.client_policy.standard_peers_string();
        let commands: Vec<&str> = if alternate {
            vec![std_cmd, peers_cmd]
        } else {
            vec![peers_cmd]
        };
        let info_map = self
            .tend_info(&admin_policy, &commands)
            .await
            .map_err(|e| {
                self.refresh_failed();
                e.chain_error("Failed to fetch peers info")
            })?;

        let peer_string = match info_map.get(peers_cmd) {
            None => {
                self.refresh_failed();
                return Err(Error::bad_response("Missing peers list".to_string()));
            }
            Some(s) if s.is_empty() => return Ok(()),
            Some(s) => s,
        };

        let result = PeersParser::new(peer_string)
            .parse()
            .inspect_err(|_e| {
                self.refresh_failed();
            })?;
        let mut parsed = result.peers;

        if alternate {
            // The alternate list omits peers that have no alternate address.
            if let Some(std_string) = info_map.get(std_cmd).filter(|s| !s.is_empty()) {
                if let Ok(std_result) = PeersParser::new(std_string).parse() {
                    // A lone node admitted without an alternate address has
                    // grown peers: they will never name it in their
                    // alternate lists, so a failure now loses it for good.
                    if self.admitted_without_alternate
                        && !std_result.peers.is_empty()
                        && !self.alternate_warned.swap(true, Ordering::AcqRel)
                    {
                        error!(
                            "Node {} has no alternate-access-address and now has peers; with \
                             use_services_alternate it cannot be rediscovered through them \
                             after a failure. Configure alternate-access-address on it",
                            self.name
                        );
                    }
                    for std_peer in std_result.peers {
                        if !parsed.iter().any(|p| p.node_name == std_peer.node_name) {
                            let mut peer = Peer::new(std_peer.node_name, Vec::new());
                            peer.alternate_missing = true;
                            parsed.push(peer);
                        }
                    }
                }
            }
        }

        let source_list = if alternate {
            SourceList::Alternate
        } else {
            SourceList::Standard
        };

        // Tag each peer with the node that parsed it so a later
        // materialization failure invalidates only that node's pending
        // peers-generation, not all of them. Each parsing node replaces
        // the working peer set; we materialize its peers immediately
        // afterward (Java-style per-node validation).
        let mut tagged: Vec<Peer> = Vec::with_capacity(parsed.len());
        for mut peer in parsed {
            peer.from_node_name = Some(self.name.clone());
            if alternate && peer.hosts.is_empty() {
                peer.alternate_missing = true;
            }
            peer.advertised.clone_from(&peer.hosts);

            let mut translated = Vec::with_capacity(peer.hosts.len());
            for host in &peer.hosts {
                let endpoint = Endpoint::new(
                    peer.node_name.clone(),
                    host.tls_name.clone(),
                    host.name.clone(),
                    host.port,
                    source_list,
                );
                match cluster.translate_endpoint(&endpoint) {
                    Ok(to) => {
                        if to.name != host.name || to.port != host.port {
                            peer.translated.push(to.clone());
                        }
                        translated.push(to);
                    }
                    Err(e) => warn!("{e}"),
                }
            }
            peer.hosts = translated;

            if let Ok(node) = cluster.get_node_by_name(&peer.node_name) {
                if node.update_advertised(peer.advertised.clone()) {
                    peers.set_address_changed();
                }
            }
            tagged.push(peer);
        }

        let parsed_count = tagged.len();
        peers.append_peers(tagged);
        peers.increment_refresh_count();

        // Stage the new generation; commit only after every parsed peer has
        // been materialized into the cluster (Java's `peersValidated`).
        peers.set_pending_generation(self.name.clone(), result.generation as isize);

        // `peers_count` is what split-cluster checks consult later in the
        // tend, so it should reflect what *this* node advertised.
        self.peers_count.store(parsed_count, Ordering::Relaxed);

        Ok(())
    }

    /// Commit a previously-staged peers-generation. Called by the cluster
    /// after `materialize_peers` confirms that every peer parsed by this
    /// node was reachable.
    #[doc(hidden)] // test support, not a stable API
    pub fn commit_peers_generation(&self, generation: isize) {
        self.peers_generation.store(generation, Ordering::Relaxed);
    }

    /// Called when a refresh step fails. Resets generation numbers to force
    /// re-discovery on the next tend cycle.
    fn refresh_failed(&self) {
        self.peers_generation.store(-1, Ordering::Relaxed);
        self.partition_generation.store(-1, Ordering::Relaxed);

        if self.client_policy.rack_aware() {
            self.rebalance_generation.store(-1, Ordering::Relaxed);
        }

        self.increase_failures();
    }

    /// Parses `peers_generation` from `info_map` and compares with the
    /// stored value. Sets `peers.gen_changed = true` if they differ.
    ///
    /// When the server's reported generation goes *backward* (`stored > gen`)
    /// the node almost certainly quick-restarted: it forgot us and reset
    /// its peers list. Surface that in the log and reset our retry-error
    /// rate so the recovered node isn't immediately punished for the
    /// pre-restart failure history.
    fn verify_peers_generation(
        &self,
        info_map: &IndexMap<String, String>,
        peers: &Peers,
    ) -> Result<()> {
        let gen_str = info_map
            .get(PEERS_GENERATION)
            .ok_or_else(|| Error::bad_response("Missing peers-generation".to_string()))?;
        let gen = gen_str.parse::<isize>()?;

        let stored = self.peers_generation.load(Ordering::Relaxed);
        match tend_rules::peers_generation(stored, gen) {
            PeersGeneration::Same => {}
            PeersGeneration::Changed => peers.raise_gen_changed(),
            PeersGeneration::Restarted => {
                peers.raise_gen_changed();
                info!("Quick node restart detected: node={self} oldgen={stored} newgen={gen}");
                // Drop accumulated failure count so the freshly-restarted
                // node is treated like a healthy peer until proven
                // otherwise this tend.
                self.reset_failures();
            }
        }
        Ok(())
    }

    fn validate_node(&self, info_map: &IndexMap<String, String>) -> Result<()> {
        self.verify_node_name(info_map)?;
        // Record what the server reports before deciding whether it matches
        // what was configured: discovery must not depend on validation.
        self.record_cluster_name(info_map);
        self.verify_cluster_name(info_map)?;
        Ok(())
    }

    /// Stores the server-reported cluster name from a tend response.
    fn record_cluster_name(&self, info_map: &IndexMap<String, String>) {
        let reported = normalize_cluster_name(info_map.get("cluster-name"));
        let mut current = crate::locks::write(&self.server_cluster_name);
        if *current != reported {
            *current = reported;
        }
    }

    /// The cluster name that the server of this node reported on the last
    /// tend (`cluster-name` info). `None` when the server has no cluster name.
    ///
    /// The tend reads this name whether or not
    /// [`ClientPolicy::cluster_name`] is set. That field sets only the name
    /// to validate against. Use this method to select per-cluster settings
    /// (`system.<name>` blocks) without validation.
    pub fn cluster_name(&self) -> Option<String> {
        crate::locks::read(&self.server_cluster_name).clone()
    }

    fn verify_node_name(&self, info_map: &IndexMap<String, String>) -> Result<()> {
        match info_map.get("node") {
            None => Err(no_node_name(info_map)),
            Some(info_name) if info_name == &self.name => Ok(()),
            Some(info_name) => {
                self.inactivate();
                Err(Error::invalid_node(format!(
                    "Node name has changed: '{}' => '{}'",
                    self.name, info_name
                )))
            }
        }
    }

    #[allow(clippy::option_if_let_else)]
    fn verify_cluster_name(&self, info_map: &IndexMap<String, String>) -> Result<()> {
        match self.client_policy.cluster_name {
            None => Ok(()),
            Some(ref expected) => match info_map.get("cluster-name") {
                None => Err(Error::invalid_node("Missing cluster name".to_string())),
                Some(info_name) if info_name == expected => Ok(()),
                Some(info_name) => {
                    self.inactivate();
                    Err(Error::invalid_node(format!(
                        "Cluster name mismatch: expected={expected},
                                                           got={info_name}"
                    )))
                }
            },
        }
    }

    /// Compares the server's partition-generation with the node's last known value.
    /// Sets `partition_changed` flag if they differ.
    fn verify_partition_generation(&self, info_map: &IndexMap<String, String>) -> Result<()> {
        match info_map.get(PARTITION_GENERATION) {
            None => Err(Error::bad_response(
                "Missing partition generation".to_string(),
            )),
            Some(gen_string) => {
                let gen = gen_string.parse::<isize>()?;
                if self.partition_generation.load(Ordering::Relaxed) != gen {
                    self.partition_changed.store(true, Ordering::Relaxed);
                }
                Ok(())
            }
        }
    }

    /// Compares the server's rebalance-generation with the node's last known
    /// value. Sets `rebalance_changed` flag if they differ. Only called when
    /// the cluster is rack-aware.
    fn verify_rebalance_generation(&self, info_map: &IndexMap<String, String>) -> Result<()> {
        match info_map.get(REBALANCE_GENERATION) {
            None => Err(Error::bad_response(
                "Missing rebalance-generation".to_string(),
            )),
            Some(gen_string) => {
                let gen = gen_string.parse::<isize>()?;
                if self.rebalance_generation.load(Ordering::Relaxed) != gen {
                    self.rebalance_changed.store(true, Ordering::Relaxed);
                }
                Ok(())
            }
        }
    }

    #[doc(hidden)] // test support, not a stable API
    pub fn set_partition_generation(&self, gen: isize) {
        self.partition_generation.store(gen, Ordering::Relaxed);
    }

    pub(crate) fn update_rebalance_generation(&self, info_map: &IndexMap<String, String>) -> Result<()> {
        if let Some(gen_string) = info_map.get(REBALANCE_GENERATION) {
            let gen = gen_string.parse::<isize>()?;
            self.rebalance_generation.store(gen, Ordering::Relaxed);
        }

        Ok(())
    }

    /// Whether this node holds `namespace` on rack `rack_id`. The caller
    /// decides the order of rack preference.
    pub fn has_rack(&self, namespace: &str, rack_id: usize) -> bool {
        self.rack_ids
            .load()
            .get(namespace)
            .is_some_and(|r| *r == rack_id)
    }

    #[doc(hidden)] // test support, not a stable API
    pub fn parse_rack(&self, buf: &str) -> Result<()> {
        let new_table = buf
            .split(';')
            .filter(|entry| !entry.is_empty())
            .map(|entry| {
                let (key, val) = entry
                    .split_once(':')
                    .ok_or_else(|| Error::bad_response("Invalid rack entry"))?;
                let ns = key.trim();
                // Aerospike server enforces 1..=31 for namespace names.
                // Reject anything outside that to avoid populating the rack
                // table with poisoned entries (mirrors Java's RackParser).
                if ns.is_empty() || ns.len() >= 32 {
                    return Err(Error::bad_response(format!(
                        "Invalid racks namespace `{ns}`"
                    )));
                }
                Ok((ns.to_string(), val.parse::<usize>()?))
            })
            .collect::<Result<HashMap<_, _>>>()?;

        self.rack_ids.store(Arc::new(new_table));
        Ok(())
    }

    // Get a connection to the node from the connection pool
    pub(crate) fn get_connection(&self, hint: u8) -> Result<PooledConnection> {
        if !self.is_active() {
            return Err(Error::invalid_node(format!(
                "Cannot get a connection for node. The node `{self}` is inactive"
            )));
        }

        if let Ok(conn) = self.connection_pool.get(hint) {
            return Ok(conn);
        }

        // Pool had no ready connection. Hand the expensive open (TCP connect +
        // TLS + login) to a detached background task and report
        // `ConnectionPoolEmpty` so the caller's retry loop paces itself while
        // the connection is prepared — the handshake never runs inside a
        // command's latency. Mirrors the Go client's `makeConnectionForPool`.
        self.metrics.incr_connections_pool_empty();
        self.spawn_background_conn_fill(hint);
        // The last open failed, none has succeeded since and the node holds
        // no open connection, so no connection is on its way: fail like a
        // direct connect would. The open spawned above still runs, and
        // clears this once it succeeds. While the node does hold
        // connections, one failed open says nothing of the node (the open
        // may have failed here, on the limit of open files), and a
        // connection in use will come back to the pool: wait for it.
        match self.conn_fill_error() {
            Some(err) if !self.holds_connections() => Err(err),
            _ => Err(Error::pool_empty()),
        }
    }

    /// Whether a pool slot of the node is more than a background open under
    /// way: a connection, idle, in use or being recovered. An open leaves
    /// the count before it gives up or fills its slot, so the count is never
    /// more than the slots that opens hold, and a wrong answer is "yes": the
    /// command waits.
    fn holds_connections(&self) -> bool {
        self.connection_pool.total_reserved() > self.fills_in_flight.load(Ordering::Relaxed)
    }

    fn conn_fill_error(&self) -> Option<Error> {
        self.conn_fill_error.failure()
    }

    /// Spawns a detached task that opens one connection and parks it in the
    /// pool. No-op when the cluster-wide
    /// [`ClientPolicy::opening_connection_threshold`] is reached (another
    /// in-flight open will refill the pool) or when every queue is already at
    /// capacity (all slots hold live or in-flight connections — the retrying
    /// caller will pick one up as it is returned).
    fn spawn_background_conn_fill(&self, hint: u8) {
        let Some(place) = OpeningPlace::take(
            &self.opening_connections,
            self.client_policy.opening_connection_threshold,
        ) else {
            return;
        };

        let Some(slot) = self.connection_pool.reserve_queue(usize::from(hint)) else {
            return;
        };

        let fill_error = self.conn_fill_error.clone();
        let began = fill_error.begin();
        let counted = FillInFlight::begin(&self.fills_in_flight);
        aerospike_rt::spawn(async move {
            // Held until the open is over, however it ends.
            let _place = place;
            // The slot was reserved above; it goes back to its queue unless
            // a connection is parked on it. `make_conn` records the
            // attempt/success/failure connection metrics itself.
            let slot = slot;
            // Declared after the slot, so that a task that is dropped
            // leaves the count before it gives the slot back.
            let counted = counted;
            let opened = slot.queue().make_conn().await;
            // The open is over: out of the count before its slot is settled.
            drop(counted);
            match opened {
                Ok(conn) => {
                    slot.park(conn);
                    fill_error.answered();
                }
                Err(err) => {
                    drop(slot);
                    fill_error.failed(began, err);
                }
            }
        });
    }

    /// The metrics of this node.
    pub const fn metrics(&self) -> &Arc<NodeMetrics> {
        &self.metrics
    }

    /// The number of connections that this node owns. A connection that the
    /// client still opens counts too.
    pub fn open_connections(&self) -> u64 {
        self.connection_pool.reserved_conns() as u64
    }

    /// The connection pool gauges of this node at this instant: the
    /// connections it owns (`total`), those idle in the pool (`in_pool`) and
    /// those in background timeout recovery (`recovering`). `total` counts
    /// reserved slots, so it includes a connection that the client still
    /// opens.
    pub fn pool_gauges(&self) -> PoolGauges {
        PoolGauges {
            total: self.connection_pool.reserved_conns() as u64,
            in_pool: self.connection_pool.idle_conns() as u64,
            recovering: self.connection_pool.recovering_conns() as u64,
        }
    }

    /// Puts a connection to the node back in the connection pool. A node
    /// that is not active keeps none: the connection is closed.
    pub(crate) fn put_connection(&self, mut pconn: PooledConnection) {
        if !self.is_active() {
            pconn.invalidate();
        }
        // The drop settles the connection's slot.
        drop(pconn);
    }

    /// The number of refresh steps that failed since the last refresh that
    /// succeeded.
    pub fn failures(&self) -> usize {
        self.failures.load(Ordering::Relaxed)
    }

    fn reset_failures(&self) {
        self.failures.store(0, Ordering::Relaxed);
    }

    // Adds a failure to the failure count
    pub(crate) fn increase_failures(&self) -> usize {
        self.failures.fetch_add(1, Ordering::Relaxed)
    }

    fn inactivate(&self) {
        self.active.store(false, Ordering::Relaxed);
    }

    /// Whether the node is active. The client sets a node inactive when it
    /// removes the node from the cluster, and when the address of the node
    /// answers with another node name or another cluster name.
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    /// The hosts that the client knows this node by.
    pub fn aliases(&self) -> Vec<Host> {
        self.aliases.load().to_vec()
    }

    /// Sets the node inactive and closes its connection pool: the idle
    /// connections are closed now, each counted as closed because the node
    /// left the cluster, and one out with a command is closed as it comes
    /// back. The cluster calls this when it removes the node, before the
    /// node's final metrics drain.
    pub(crate) fn close(&self) {
        self.inactivate();
        self.connection_pool.close();
    }

    /// Sends info commands to this node and returns the reply as a map of
    /// command to value. The map keeps the order of the reply: one entry
    /// for each command, in the order of the request. To ask any node, use
    /// [`Client::info`](crate::Client::info).
    ///
    /// When the pool has no connection ready, the call waits for one for
    /// the timeout of the policy, and for 1 second at least.
    pub async fn info(
        &self,
        policy: &AdminPolicy,
        commands: &[&str],
    ) -> Result<IndexMap<String, String>> {
        // `get_connection` reports `ConnectionPoolEmpty` while a background
        // task opens the connection; this method has no retry loop of its
        // own, so poll briefly until the connection lands or the admin
        // timeout elapses (mirrors the Go client's public `GetConnection`).
        let deadline = aerospike_rt::time::Instant::now()
            + std::time::Duration::from_millis(u64::from(policy.timeout()).max(1000));
        let mut conn = loop {
            match self.get_connection(0) {
                Ok(conn) => break conn,
                Err(err)
                    if err.is_pool_empty() && aerospike_rt::time::Instant::now() < deadline =>
                {
                    aerospike_rt::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(e) => return Err(e),
            }
        };
        let res = Message::info(policy, &mut conn, commands).await;

        if let Err(e) = res {
            conn.invalidate();
            return Err(e);
        }
        self.put_connection(conn);
        res
    }

    /// Closes the tend connection if it is open, so the next call opens a
    /// new one.
    #[doc(hidden)] // test support, not a stable API
    pub async fn close_tend_connection(&self) {
        let mut guard = self.tend_connection.lock().await;
        if let Some(mut c) = guard.take() {
            c.close();
        }
    }

    /// Runs info commands on the tend connection of this node. The first
    /// call opens the connection, and an error closes it so the next call
    /// opens a new one. This is for the tend only: other commands use the
    /// pool through [`info`](Self::info).
    #[doc(hidden)] // test support, not a stable API
    pub async fn tend_info(
        &self,
        policy: &AdminPolicy,
        commands: &[&str],
    ) -> Result<IndexMap<String, String>> {
        let mut guard = self.tend_connection.lock().await;
        let conn = if let Some(conn) = guard.as_mut() {
            conn
        } else {
            // Open lazily. The first call after Node::new pays the
            // TCP-handshake + LOGIN here; subsequent calls reuse the
            // already-authenticated socket.
            // The tend socket is part of the data plane: cleartext under
            // `for_login_only`, so it authenticates with the pool's session
            // token rather than sending credentials (the pool renews the
            // token over TLS when it has to).
            let session = self
                .connection_pool
                .login_session()
                .await
                .map_err(|e| e.chain_error("Failed to obtain a TLS session for tend"))?;
            let conn = Connection::open(
                &self.host,
                &self.client_policy,
                self.password_hash.login().as_ref(),
                session.as_ref(),
            )
            .await
            .map(|(conn, _session)| conn)
            .map_err(crate::Error::from)
            .map_err(|e| e.chain_error("Failed to open tend connection"))?;
            guard.insert(conn)
        };
        match Message::info(policy, conn, commands).await {
            Ok(map) => Ok(map),
            Err(e) => {
                // Drop the socket so the next call reopens — the error
                // could leave the read buffer mid-frame.
                if let Some(mut bad) = guard.take() {
                    bad.close();
                }
                Err(e)
            }
        }
    }

    /// The partition generation that the node last reported. `-1` before
    /// the first refresh and after a refresh that failed.
    pub fn partition_generation(&self) -> isize {
        self.partition_generation.load(Ordering::Relaxed)
    }

    /// The rebalance generation that the node last reported. On a rack-aware
    /// client it is `-1` before the first refresh and after a refresh that
    /// failed.
    pub fn rebalance_generation(&self) -> isize {
        self.rebalance_generation.load(Ordering::Relaxed)
    }

    /// The peers generation that the node last reported and the client
    /// accepted. `-1` before the first refresh and after a refresh that
    /// failed.
    pub fn peers_generation(&self) -> isize {
        self.peers_generation.load(Ordering::Relaxed)
    }

    /// The number of peers that this node advertised when the client last
    /// read its peers. `0` means a single-node cluster or a split cluster.
    pub fn peers_count(&self) -> usize {
        self.peers_count.load(Ordering::Relaxed)
    }

    /// The number of tend refreshes of this node that succeeded. A refresh
    /// that fails does not count.
    pub fn refresh_count(&self) -> usize {
        self.refresh_count.load(Ordering::Relaxed)
    }

    // ---- Per-node circuit breaker ---------------------------------------
    //
    // Mirrors Java's `Node.{incrErrorRate, resetErrorRate, errorRateWithinLimit,
    // validateErrorCount}`. The breaker is a soft fence: it rejects the
    // *next* command at this node, not in-flight ones, and resets every
    // `error_rate_window` tend iterations.

    /// Increment the per-node error counter. No-op when the cluster
    /// breaker is disabled (`max_error_rate == 0`).
    #[doc(hidden)] // test support, not a stable API
    pub fn incr_error_rate(&self) {
        if self.client_policy.max_error_rate > 0 {
            self.error_rate_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// `true` when the breaker is disabled or the count is still under
    /// the cluster-level threshold.
    #[doc(hidden)] // test support, not a stable API
    pub fn error_rate_within_limit(&self) -> bool {
        retry_rules::breaker_admits(
            self.client_policy.max_error_rate,
            self.error_rate_count.load(Ordering::Relaxed),
        )
    }

    /// Returns `Err(MaxErrorRate(addr))` when the breaker has tripped.
    /// Use before sending a command at this node.
    #[doc(hidden)] // test support, not a stable API
    pub fn validate_error_count(&self) -> Result<()> {
        if self.error_rate_within_limit() {
            Ok(())
        } else {
            Err(Error::max_error_rate(self.address.clone()))
        }
    }

    /// Called once per `error_rate_window` tend iterations to roll the
    /// counter forward. Adapts the per-node ceiling: the previous
    /// window's `count` is compared against the *per-node* ceiling (not
    /// the cluster cap). Previous window clean → next ceiling doubles
    /// (capped at cluster max); previous window tripped → next ceiling
    /// halves with a floor of 1.
    #[doc(hidden)] // test support, not a stable API
    pub fn reset_error_rate(&self) {
        let cluster_max = self.client_policy.max_error_rate;
        if cluster_max == 0 {
            return;
        }
        let count = self.error_rate_count.swap(0, Ordering::Relaxed);
        let prev_ceiling = self.node_max_error_rate.load(Ordering::Relaxed);
        let next_ceiling = retry_rules::next_ceiling(cluster_max, prev_ceiling, count);
        self.node_max_error_rate
            .store(next_ceiling, Ordering::Relaxed);
    }

    /// The errors counted against this node in the current
    /// `error_rate_window`.
    pub fn error_rate_count(&self) -> usize {
        self.error_rate_count.load(Ordering::Relaxed)
    }

    /// The error-rate ceiling of this node. Each `error_rate_window` changes
    /// it: a window within the ceiling doubles it, up to `max_error_rate`,
    /// and a window over the ceiling halves it, down to 1. The value
    /// is for diagnostics: the client checks a command against
    /// `max_error_rate`, not against this ceiling.
    pub fn node_max_error_rate(&self) -> usize {
        self.node_max_error_rate.load(Ordering::Relaxed)
    }

    pub(crate) async fn send_user_agent_id(&self) {
        if !self.version().supports_app_id() {
            return;
        }

        let policy = self.client_policy();

        // The client policy may override the
        // assembled payload via `custom_client_id`; otherwise uses
        // the default `"1,rust-<version>,<application-id>"` format.
        let client_id = match &policy.custom_client_id {
            Some(custom) => custom.to_owned(),
            None => format!("rust-{CLIENT_VERSION}"),
        };
        let user_agent_id = format!("1,{},{}", client_id, policy.application_id());
        let user_agent_id = BASE64.encode(&user_agent_id);
        let user_agent_command = format!("user-agent-set:value={user_agent_id}");

        let admin_policy = AdminPolicy {
            timeout: policy.timeout,
        };
        let _ = self.info(&admin_policy, &[&user_agent_command]).await;
    }

    /// Reap idle connections, but for any idle connection that would take
    /// the pool below `min_conns_per_node`, send a cheap info probe to keep
    /// it alive instead of dropping it. A successful probe reads a response
    /// which in turn resets the connection's idle deadline (`Message::info`
    /// calls `conn.refresh()` internally), so the probed connection goes
    /// back into the pool as fresh.
    ///
    /// Queues are swept round-robin, one verdict per queue per turn, so the
    /// retire budget is spent evenly across queues instead of draining them
    /// in order. All keep-alive probes complete before this function returns,
    /// so the pool is settled and the returned count is final.
    ///
    /// Returns the number of connections processed (reaped + refreshed).
    pub(crate) async fn reap_and_refresh_idle_connections(&self) -> usize {
        let policy = &self.client_policy;
        // Global budget shared across queues: how many may be closed without
        // taking the node below `min_conns_per_node`.
        let droppable = self
            .connection_pool
            .total_reserved()
            .saturating_sub(policy.min_conns_per_node);

        // A floor connection whose idle deadline falls inside this horizon
        // would expire before tend can look again — heal it now.
        let expiry_horizon =
            std::time::Duration::from_millis(u64::from(policy.tend_interval)) + KEEPALIVE_MARGIN;

        let probe_policy = AdminPolicy {
            // Tight timeout — this is a keep-alive probe, not a command.
            timeout: policy.timeout.min(2000),
        };

        // Probed connections are put back only after the sweep. Putting one back
        // during it could make it immediately eligible again, especially when
        // idle_timeout <= tend_interval + KEEPALIVE_MARGIN, and the sweep would
        // not end. The limit on looks is the safety bound: a sweep that nothing
        // is returned to ends by itself, well inside it.
        let mut probe_handles = Vec::new();
        let mut total_processed = 0usize;
        let queues = self.connection_pool.queues();
        let max_looks = queues
            .len()
            .saturating_mul(policy.max_conns_per_node.saturating_add(1));
        sweep_queues(queues.len(), max_looks, droppable, |queue, may_retire| {
            match queues[queue].inspect_tail(may_retire, expiry_horizon) {
                Some(TailVerdict::Retire(conn, slot)) => {
                    drop(conn);
                    drop(slot);
                    self.metrics.incr_connections_closed(CloseReason::Idle);
                    total_processed += 1;
                    Look::Retired
                }
                Some(TailVerdict::KeepAlive(conn, slot)) => {
                    // Probe runs concurrently from here; pool mutation waits below.
                    // The slot stays outside the task so that it is freed
                    // even if the task dies, or if this pass does.
                    let pp = probe_policy;
                    let handle = aerospike_rt::spawn(async move {
                        let mut conn = conn;
                        match Message::info(&pp, &mut conn, &["node"]).await {
                            Ok(_) => Some(conn),
                            Err(_) => None,
                        }
                    });
                    probe_handles.push((slot, handle));
                    Look::KeptAlive
                }
                // Settled (front is fresh, so everything behind it is fresher) or
                // contended (leave it for traffic and re-check it on the next lap).
                None | Some(TailVerdict::Settled) => Look::Quiet,
            }
        });

        // Each handle is paired with the queue its connection came from, and
        // the task returns the connection itself on success. The probes have
        // been running since spawn, so awaiting them in order costs only the
        // slowest one. A healed connection re-pools into its own queue, and a
        // failed one frees that queue's reserved slot.
        for (slot, handle) in probe_handles {
            if let Some(conn) = await_spawned_task(handle).await {
                slot.park(conn);
            } else {
                drop(slot);
                self.metrics.incr_connections_closed(CloseReason::Error);
            }
            total_processed += 1;
        }

        total_processed
    }

    /// Fills the connection pool to the minimum required
    /// by the [`ClientPolicy.min_conns_per_node`]
    pub(crate) async fn fill_min_conns(&self) -> Result<usize> {
        if self.is_active() {
            let mut count = 0;

            let client_policy = self.client_policy();
            if client_policy.min_conns_per_node > 0 {
                // Compare against total owned connections (idle + in-flight),
                // not just idle connections sitting in the queue. Using
                // `num_conns()` here would ignore checked-out connections and
                // create unnecessary replacements every tend cycle.
                let to_fill = client_policy
                    .min_conns_per_node
                    .saturating_sub(self.connection_pool.total_reserved());
                for _ in 0..to_fill {
                    self.connection_pool.make_conn(count).await?;
                    count += 1;
                }
            }

            Ok(count)
        } else {
            Err(Error::invalid_node(format!(
                "Cannot fill the connection pool to 'policy.min_conns_per_node'. The node `{self}` is inactive"
            )))
        }
    }
}

impl Hash for Node {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl PartialEq for Node {
    fn eq(&self, other: &Node) -> bool {
        self.name == other.name
    }
}

impl Eq for Node {}

impl fmt::Display for Node {
    fn fmt(&self, f: &mut fmt::Formatter) -> StdResult<(), fmt::Error> {
        format!("{}: {}", self.name, self.host).fmt(f)
    }
}

/// Builds a minimal, connection-less `Node` pinned to `version`, for unit
/// tests elsewhere in the crate that need to exercise version-gated
/// wire-encode paths (e.g. `commands::buffer::tests`) without a live server.
#[cfg(test)]
pub fn test_node_with_version(version: crate::Version) -> Node {
    test_node_named("test-node", version)
}

#[cfg(test)]
fn test_node_named(name: &str, version: crate::Version) -> Node {
    test_node_at(name, &Host::new("127.0.0.1", 3000), version)
}

#[cfg(test)]
pub fn test_validator(
    name: &str,
    host: &Host,
    policy: &ClientPolicy,
    version: crate::Version,
) -> NodeValidator {
    NodeValidator {
        name: name.to_string(),
        aliases: vec![host.clone()],
        address: host.address(),
        client_policy: policy.clone(),
        version,
        cluster_name: None,
        session: None,
        login_host: None,
        detect_load_balancer: false,
        seed: false,
        alternate_missing: false,

        hostname: None,
    }
}

#[cfg(test)]
fn test_node_at(name: &str, host: &Host, version: crate::Version) -> Node {
    let policy = ClientPolicy::default();
    let nv = Arc::new(test_validator(name, host, &policy, version));
    let metrics = Arc::new(crate::metrics::NodeMetrics::new(
        crate::metrics::MetricsPolicy::default(),
    ));
    Node::new(policy, nv, metrics, Arc::new(OpeningCount::new(0)), None)
}

#[cfg(test)]
impl Node {
    /// A node with a name and no connection, for unit tests of code that
    /// compares or files nodes without talking to one.
    pub(crate) fn test_node(name: &str) -> Node {
        test_node_named(name, crate::Version::default())
    }

    /// The password hash the tend connection logs in with, then the one of
    /// each connection queue.
    pub(crate) fn password_hashes(&self) -> Vec<Option<String>> {
        let mut hashes = vec![self.password_hash.get()];
        hashes.extend(self.connection_pool.password_hashes());
        hashes
    }

    /// What the tend connection logs in with, then each connection queue.
    pub(crate) fn logins(&self) -> Vec<Option<crate::net::Login>> {
        let mut logins = vec![self.password_hash.login()];
        logins.extend(self.connection_pool.logins());
        logins
    }

    /// As [`test_node`](Self::test_node), at an address of its own.
    pub(crate) fn test_node_on(name: &str, host: &Host) -> Node {
        test_node_at(name, host, crate::Version::default())
    }
}

#[cfg(test)]
mod node_tests {
    use std::sync::Arc;

    use crate::cluster::node_validator::NodeValidator;
    use crate::net::Host;
    use crate::policy::ClientPolicy;
    use crate::Version;

    use super::Node;

    fn test_node() -> Node {
        Node::test_node("test-node")
    }

    /// A node moves to another address of its hostname. The name may have
    /// one address only, and not the node's: the node was given a new
    /// address and the old one is gone from the name. That one address is
    /// the one to move to, each time it is asked for.
    #[test]
    fn a_node_moves_to_the_one_other_address_of_its_name() {
        let own = Host::new("10.0.0.1", 3000);
        let addresses = |list: &[&str]| list.iter().map(ToString::to_string).collect::<Vec<_>>();

        let node = Node::test_node_on("A1", &own);
        let moved = addresses(&["10.0.0.2"]);
        assert_eq!(node.next_move_address(&moved).as_deref(), Some("10.0.0.2"));
        assert_eq!(node.next_move_address(&moved).as_deref(), Some("10.0.0.2"));

        // The name still has the node's own address, alone or with the
        // other: the node's own is never the one to move to.
        let node = Node::test_node_on("A1", &own);
        assert_eq!(node.next_move_address(&addresses(&["10.0.0.1"])), None);
        assert_eq!(node.next_move_address(&[]), None);
        let both = addresses(&["10.0.0.1", "10.0.0.2"]);
        assert_eq!(node.next_move_address(&both).as_deref(), Some("10.0.0.2"));
        assert_eq!(node.next_move_address(&both).as_deref(), Some("10.0.0.2"));

        // With more, each in its turn.
        let node = Node::test_node_on("A1", &own);
        let three = addresses(&["10.0.0.2", "10.0.0.1", "10.0.0.3"]);
        let tried: Vec<_> = (0..4).map(|_| node.next_move_address(&three).unwrap()).collect();
        assert_eq!(tried, ["10.0.0.2", "10.0.0.3", "10.0.0.2", "10.0.0.3"]);
    }

    /// One idle connection in the pool, using the test [`crate::net::Connection`] (no real socket).
    async fn create_node_with_connection() -> Node {
        let node = test_node();
        let pconn = node
            .connection_pool
            .make_conn(0)
            .await
            .expect("make_conn uses test Connection");
        node.put_connection(pconn);
        assert_eq!(node.connection_pool.num_conns(), 1);
        node
    }

    #[aerospike_macro::test]
    async fn get_connection_returns_invalid_node_when_inactive() {
        let node = create_node_with_connection().await;
        node.close();
        assert!(!node.is_active());

        let err = node.get_connection(0).unwrap_err();
        assert!(
            matches!(err.kind(), crate::ErrorKind::InvalidNode),
            "expected InvalidNode, got {err:?}"
        );
        assert!(err.to_string().contains("inactive"), "unexpected: {err}");
        assert_eq!(
            (node.connection_pool.num_conns(), node.connection_pool.total_reserved()),
            (0, 0),
            "inactive node must not keep, open or hand out pool connections"
        );
    }

    #[aerospike_macro::test]
    async fn put_connection_does_not_return_conn_to_pool_when_inactive() {
        let node = create_node_with_connection().await;
        let pconn = node
            .get_connection(0)
            .expect("active node with one mock conn in pool");
        assert_eq!(node.connection_pool.num_conns(), 0);

        node.close();
        assert!(!node.is_active());

        node.put_connection(pconn);
        assert_eq!(
            node.connection_pool.num_conns(),
            0,
            "inactive node must not return connections to the pool"
        );
    }

    #[aerospike_macro::test]
    async fn node_drop_inactivates_and_closes_pool_when_last_arc_dropped() {
        let arc = Arc::new(create_node_with_connection().await);
        let queue_witness = {
            let pconn = arc
                .get_connection(0)
                .expect("pool should have one connection");
            let q = pconn.queue.clone();
            arc.put_connection(pconn);
            q
        };
        let weak = Arc::downgrade(&arc);
        assert_eq!(Arc::strong_count(&arc), 1);

        assert!(arc.is_active());
        assert_eq!(arc.connection_pool.num_conns(), 1);

        drop(arc);
        assert!(
            weak.upgrade().is_none(),
            "expected Node to be dropped after the last Arc was released"
        );
        assert_eq!(
            queue_witness.num_conns(),
            0,
            "Node::drop should clear pooled connections"
        );
    }

    // On one thread: the opens that the misses start run only where this
    // test waits. On the shared runtime an open could finish between two
    // misses and park its connection, which the next call then takes from
    // the other queue, as it should, where this test expects a miss.
    #[cfg(feature = "rt-tokio")]
    #[tokio::test(flavor = "current_thread")]
    async fn get_connection_miss_uses_hint_to_select_queue() {
        // A pool miss must report `ConnectionPoolEmpty` and hand the open to a
        // background task, honoring the hint for queue selection.
        let policy = ClientPolicy {
            conn_pools_per_node: 4,
            max_conns_per_node: 8, // 2 per queue — room to observe distribution
            ..ClientPolicy::default()
        };
        let nv = Arc::new(NodeValidator {
            name: "test-node".to_string(),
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
        let node = Node::new(
            policy,
            nv,
            metrics,
            Arc::new(super::OpeningCount::new(0)),
            None,
        );

        // Trigger 4 pool misses with distinct hints — each reports pool-empty
        // and spawns a background fill on its own queue.
        for hint in 0..4u8 {
            let err = node.get_connection(hint).unwrap_err();
            assert!(
                err.is_pool_empty(),
                "pool miss must report ConnectionPoolEmpty, got {err:?}"
            );
        }

        // Let the spawned fill tasks run (test connections are dummies, so
        // they complete on the next scheduler passes).
        for _ in 0..20 {
            aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(1)).await;
            if node.connection_pool.total_reserved() == 4 {
                break;
            }
        }

        let queues = node.connection_pool.queues();
        for (i, queue) in queues.iter().enumerate().take(4) {
            assert_eq!(
                queue.reserved_count(),
                1,
                "queue[{i}] must have exactly 1 reserved connection"
            );
        }
    }

    /// After a background open has failed, a pool miss reports that failure
    /// instead of `ConnectionPoolEmpty`, and still spawns an open, whose
    /// success restores the wait.
    #[cfg(feature = "rt-tokio")]
    #[tokio::test(flavor = "current_thread")]
    async fn a_pool_miss_after_a_failed_open_reports_that_failure_until_an_open_succeeds() {
        let node = test_node();
        node.conn_fill_error.failed(
            node.conn_fill_error.begin(),
            crate::errors::Error::connection("Could not open network connection".to_string()),
        );

        let err = node.get_connection(0).unwrap_err();
        assert!(
            matches!(err.kind(), crate::ErrorKind::Connection),
            "expected the open's failure, got {err:?}"
        );

        // Let the spawned open run (dummy connection, completes fast).
        for _ in 0..20 {
            aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(1)).await;
            if node.conn_fill_error().is_none() {
                break;
            }
        }
        assert!(
            node.conn_fill_error().is_none(),
            "a successful open clears the failure"
        );
        let _held = node
            .get_connection(0)
            .expect("the opened connection is in the pool");

        let err = node.get_connection(0).unwrap_err();
        assert!(
            err.is_pool_empty(),
            "expected ConnectionPoolEmpty, got {err:?}"
        );
    }

    /// A failed background open does not fail a pool miss while the node
    /// still holds an open connection: one failed open says nothing of a
    /// node that has connections, and the command waits for one to come
    /// back. Once the node holds none, the miss fails with the open's
    /// failure.
    #[cfg(feature = "rt-tokio")]
    #[tokio::test(flavor = "current_thread")]
    async fn a_pool_miss_after_a_failed_open_waits_while_the_node_holds_a_connection() {
        let refused = || crate::errors::Error::connection("Could not open network connection".to_string());
        let node = test_node();
        assert!(node.get_connection(0).unwrap_err().is_pool_empty());
        let mut held = None;
        for _ in 0..20 {
            aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(1)).await;
            if let Ok(conn) = node.get_connection(0) {
                held = Some(conn);
                break;
            }
        }
        let mut held = held.expect("the opened connection is in the pool");

        node.conn_fill_error.failed(node.conn_fill_error.begin(), refused());
        let err = node.get_connection(0).unwrap_err();
        assert!(err.is_pool_empty(), "expected ConnectionPoolEmpty, got {err:?}");

        // The connection fails in use and is closed, and the opens the
        // misses started are over: the node holds none.
        held.invalidate();
        drop(held);
        for _ in 0..20 {
            aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(1)).await;
            if node.fills_in_flight.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                break;
            }
        }
        while let Ok(mut conn) = node.connection_pool.get(0) {
            conn.invalidate();
        }
        assert_eq!(node.connection_pool.total_reserved(), 0);
        node.conn_fill_error.failed(node.conn_fill_error.begin(), refused());
        let err = node.get_connection(0).unwrap_err();
        assert!(
            matches!(err.kind(), crate::ErrorKind::Connection),
            "expected the open's failure, got {err:?}"
        );
    }

    /// An open that began while the node was down and fails after the node
    /// has answered again is no word on the node: the next command waits
    /// for a connection.
    #[cfg(feature = "rt-tokio")]
    #[tokio::test(flavor = "current_thread")]
    async fn an_open_that_fails_after_the_node_answered_again_fails_no_command() {
        let refused = || crate::errors::Error::connection("Could not open network connection".to_string());
        let node = test_node();
        let verdict = &node.conn_fill_error;

        let slow = verdict.begin();
        verdict.failed(verdict.begin(), refused());
        assert!(node.conn_fill_error().is_some());
        // The tend's refresh succeeds, then the slow open gives up.
        verdict.answered();
        verdict.failed(slow, refused());
        assert!(node.conn_fill_error().is_none(), "a failure of before the node answered");
        assert!(node.get_connection(0).unwrap_err().is_pool_empty());

        // An open of after that time counts, also beside one that succeeds later.
        let (first, second) = (verdict.begin(), verdict.begin());
        verdict.failed(first, refused());
        assert!(node.conn_fill_error().is_some());
        verdict.answered();
        verdict.failed(second, refused());
        assert!(node.conn_fill_error().is_none(), "an open succeeded since this one began");
    }

    /// A pool miss spawns a background fill; a subsequent `get_connection`
    /// (after the fill lands) succeeds from the pool — the retry pattern the
    /// command loops rely on.
    #[cfg(feature = "rt-tokio")]
    #[tokio::test(flavor = "current_thread")]
    async fn get_connection_retry_picks_up_background_fill() {
        let node = test_node();

        let err = node.get_connection(0).unwrap_err();
        assert!(err.is_pool_empty());

        // Let the spawned fill task run (dummy connection, completes fast).
        for _ in 0..20 {
            aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(1)).await;
            if node.connection_pool.num_conns() == 1 {
                break;
            }
        }

        let conn = node
            .get_connection(0)
            .expect("retry must pick up the background-filled connection");
        drop(conn);
    }

    fn node_with_policy(policy: ClientPolicy, opening: Arc<super::OpeningCount>) -> Node {
        let nv = Arc::new(NodeValidator {
            name: "test-node".to_string(),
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
        Node::new(policy, nv, metrics, opening, None)
    }

    /// A node that has left the cluster keeps no connection: one that was
    /// out with a command when the node closed is closed as it comes back,
    /// not parked in a pool no command will take it from.
    #[aerospike_macro::test]
    async fn a_connection_returned_to_a_closed_node_is_closed() {
        let node = test_node();
        let idle = node.connection_pool.make_conn(0).await.expect("open");
        let on_loan = node.connection_pool.make_conn(0).await.expect("open");
        drop(idle);
        assert_eq!(node.connection_pool.num_conns(), 1);
        assert_eq!(node.connection_pool.total_reserved(), 2);

        node.close();
        assert_eq!(node.connection_pool.num_conns(), 0, "the idle one is closed");
        assert_eq!(node.connection_pool.total_reserved(), 1, "the one on loan is still out");

        drop(on_loan);
        assert_eq!(node.connection_pool.num_conns(), 0);
        assert_eq!(node.connection_pool.total_reserved(), 0);
        assert!(node.connection_pool.make_conn(0).await.is_err(), "a closed pool opens nothing");
        assert!(node.connection_pool.reserve_queue(0).is_none());
    }

    /// An open under way in the background when the node closes is not
    /// kept either.
    #[aerospike_macro::test]
    async fn an_open_that_ends_after_the_node_closed_is_not_kept() {
        let node = test_node();
        let err = node.get_connection(0).unwrap_err();
        assert!(err.is_pool_empty());
        assert_eq!(node.connection_pool.total_reserved(), 1, "the open holds a slot");

        node.close();
        for _ in 0..50 {
            aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(1)).await;
            if node.connection_pool.total_reserved() == 0 {
                break;
            }
        }
        assert_eq!(node.connection_pool.num_conns(), 0);
        assert_eq!(node.connection_pool.total_reserved(), 0);
    }

    /// A background open that never gets to finish (its task is dropped with
    /// the runtime, or it panics) used to keep its place in the cluster-wide
    /// count of opens for good: with a threshold of 1, no node of the cluster
    /// would open a connection in the background again. It leaves the node's
    /// own count of opens under way the same way.
    #[cfg(feature = "rt-tokio")]
    #[test]
    fn a_background_open_that_never_finishes_gives_up_its_slot_and_its_place() {
        let opening = Arc::new(super::OpeningCount::new(0));
        let policy = ClientPolicy {
            opening_connection_threshold: 1,
            ..ClientPolicy::default()
        };
        let node = node_with_policy(policy, opening.clone());

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // The open is spawned and not run: nothing awaits on this runtime.
        runtime.block_on(async {
            let _ = node.get_connection(0).unwrap_err();
        });
        assert_eq!(opening.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(node.connection_pool.total_reserved(), 1);
        assert_eq!(node.fills_in_flight.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(!node.holds_connections(), "an open under way is no connection");

        drop(runtime);
        assert_eq!(node.connection_pool.total_reserved(), 0, "the slot");
        assert_eq!(opening.load(std::sync::atomic::Ordering::Relaxed), 0, "the place");
        assert_eq!(node.fills_in_flight.load(std::sync::atomic::Ordering::Relaxed), 0, "the count");
    }

    /// "No limit" written as the largest count: the bound on the sweep used
    /// to overflow.
    #[aerospike_macro::test]
    async fn the_idle_sweep_runs_with_no_practical_limit_on_connections() {
        let policy = ClientPolicy {
            max_conns_per_node: usize::MAX,
            conn_pools_per_node: 2,
            ..ClientPolicy::default()
        };
        let node = node_with_policy(policy, Arc::new(super::OpeningCount::new(0)));
        assert_eq!(node.reap_and_refresh_idle_connections().await, 0);
    }

    /// `opening_connection_threshold` caps concurrent background opens
    /// cluster-wide: with a threshold of 1, a second miss while the first
    /// open is still pending must not spawn another fill.
    #[cfg(feature = "rt-tokio")]
    #[tokio::test(flavor = "current_thread")]
    async fn opening_connection_threshold_caps_background_fills() {
        let policy = ClientPolicy {
            opening_connection_threshold: 1,
            ..ClientPolicy::default()
        };
        let nv = Arc::new(NodeValidator {
            name: "test-node".to_string(),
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
        let node = Node::new(
            policy,
            nv,
            metrics,
            Arc::new(super::OpeningCount::new(0)),
            None,
        );

        // On a current-thread runtime no spawned task runs until we await, so
        // both calls observe the first fill still "in flight".
        let _ = node.get_connection(0).unwrap_err(); // spawns (1 <= threshold)
        let _ = node.get_connection(0).unwrap_err(); // capped (2 > threshold)

        for _ in 0..20 {
            aerospike_rt::sleep(aerospike_rt::time::Duration::from_millis(1)).await;
        }
        assert_eq!(
            node.connection_pool.total_reserved(),
            1,
            "only one background fill may run under threshold 1"
        );
    }

    #[aerospike_macro::test]
    async fn fill_min_conns_does_not_overshoot_when_connections_in_flight() {
        let policy = ClientPolicy {
            min_conns_per_node: 5,
            max_conns_per_node: 10,
            ..ClientPolicy::default()
        };
        let nv = Arc::new(NodeValidator {
            name: "test-node".to_string(),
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
        let node = Node::new(
            policy,
            nv,
            metrics,
            Arc::new(super::OpeningCount::new(0)),
            None,
        );

        let mut in_flight = Vec::new();
        for i in 0..5 {
            let pconn = node
                .connection_pool
                .make_conn(i)
                .await
                .expect("make_conn failed");
            in_flight.push(pconn);
        }
        assert_eq!(node.connection_pool.total_reserved(), 5);
        assert_eq!(
            node.connection_pool.num_conns(),
            0,
            "all connections should be in-flight"
        );

        let created = node.fill_min_conns().await.expect("fill_min_conns failed");
        assert_eq!(
            created, 0,
            "fill_min_conns must not create connections when total_reserved already meets min"
        );
        assert_eq!(node.connection_pool.total_reserved(), 5);

        drop(in_flight);
    }
}

/// LIFO pool-health tests. A loopback fake node stands in for `asd`: dead
/// mode FINs every accepted socket, live mode answers info probes. Each test
/// drives one or more reaper passes directly — the same method tend calls.
#[cfg(all(test, feature = "rt-tokio"))]
mod pool_health_tests {
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use aerospike_rt::net::TcpListener;

    use crate::cluster::node_validator::NodeValidator;
    use crate::net::Host;
    use crate::policy::ClientPolicy;
    use crate::Version;

    use super::Node;

    /// Fake node; the flag toggles dead (FIN on accept) vs live (answers info).
    async fn spawn_fake_node(dead: bool) -> (SocketAddr, Arc<AtomicBool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let dead_flag = Arc::new(AtomicBool::new(dead));
        let flag = dead_flag.clone();
        aerospike_rt::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                if flag.load(Ordering::SeqCst) {
                    let _ = sock.shutdown().await;
                    drop(sock);
                } else {
                    aerospike_rt::spawn(async move {
                        loop {
                            // Info framing: 8-byte header + payload.
                            let mut header = [0u8; 8];
                            if sock.read_exact(&mut header).await.is_err() {
                                return;
                            }
                            let mut len8 = [0u8; 8];
                            len8[2..8].copy_from_slice(&header[2..8]);
                            let len = u64::from_be_bytes(len8) as usize;
                            let mut payload = vec![0u8; len];
                            if sock.read_exact(&mut payload).await.is_err() {
                                return;
                            }
                            let body: &[u8] = b"node\tFAKEPEER\n";
                            let mut resp = Vec::with_capacity(8 + body.len());
                            resp.push(2);
                            resp.push(1);
                            resp.extend_from_slice(&(body.len() as u64).to_be_bytes()[2..8]);
                            resp.extend_from_slice(body);
                            if sock.write_all(&resp).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            }
        });
        (addr, dead_flag)
    }

    fn node_against(addr: SocketAddr, policy: ClientPolicy) -> Node {
        let nv = Arc::new(NodeValidator {
            name: "fake-node".to_string(),
            aliases: vec![Host::new(&addr.ip().to_string(), addr.port())],
            address: addr.to_string(),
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
        Node::new(policy, nv, metrics, Arc::new(super::OpeningCount::new(0)), None)
    }

    /// Park `n` real TCP conns (`make_conn`'s test shim has no socket).
    async fn park_conns(node: &Node, addr: SocketAddr, policy: &ClientPolicy, n: usize) {
        let queue = &node.connection_pool.queues()[0];
        for _ in 0..n {
            let stream = aerospike_rt::net::TcpStream::connect(addr)
                .await
                .expect("connect to fake node");
            let conn = crate::net::Connection::test_from_tcp_stream(stream, policy);
            assert!(queue.reserve_capacity());
            queue.put_back(conn);
        }
        // Let the peer's accept/FIN land.
        aerospike_rt::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(node.connection_pool.num_conns(), n);
    }

    fn test_policy(idle_timeout: u32, min_conns: usize) -> ClientPolicy {
        ClientPolicy {
            idle_timeout,
            min_conns_per_node: min_conns,
            tend_interval: 250,
            // Generous, so a probe cannot time out on a loaded machine.
            timeout: 5_000,
            ..ClientPolicy::default()
        }
    }

    // ─── LIFO ordering ────────────────────────────────────────────────────

    /// Checkout returns the most recently returned connection; a reused
    /// connection stays on top while the rest of the pool ages untouched.
    #[aerospike_macro::test]
    async fn checkout_is_lifo() {
        let (addr, _dead) = spawn_fake_node(false).await;
        let policy = test_policy(0, 0);
        let node = node_against(addr, policy.clone());
        park_conns(&node, addr, &policy, 3).await;

        let queue = &node.connection_pool.queues()[0];
        let first = queue.get().expect("conn");
        drop(first); // returns to the top
        let again = queue.get().expect("conn");
        // With three parked conns and LIFO order, num_conns dropped by one and
        // the same top slot cycles; the two older conns were never touched.
        assert_eq!(node.connection_pool.num_conns(), 2);
        drop(again);
    }

    // ─── retention: surplus retires, floor survives ───────────────────────

    /// The regression gate: surplus retires across repeated tends even while
    /// tend keeps running. Under FIFO+probe designs the maintenance itself
    /// kept renewing the surplus deadlines and the pool never shrank.
    #[aerospike_macro::test]
    async fn surplus_retires_across_repeated_tends() {
        let (addr, _dead) = spawn_fake_node(false).await;
        let policy = test_policy(600, 1); // retire after 600ms, keep 1 warm
        let node = node_against(addr, policy.clone());
        park_conns(&node, addr, &policy, 4).await;

        for _ in 0..4 {
            aerospike_rt::sleep(std::time::Duration::from_millis(300)).await;
            node.reap_and_refresh_idle_connections().await;
        }

        assert_eq!(
            node.connection_pool.total_reserved(),
            1,
            "surplus must retire down to min_conns_per_node across repeated tends"
        );
    }

    /// A connection short of its idle deadline is left alone — no drop, no
    /// probe. Touching it would renew the deadline and keep surplus alive.
    #[aerospike_macro::test]
    async fn unexpired_conns_are_left_alone() {
        let (addr, _dead) = spawn_fake_node(false).await;
        let policy = test_policy(60_000, 0); // one minute: nothing expires here
        let node = node_against(addr, policy.clone());
        park_conns(&node, addr, &policy, 2).await;

        let processed = node.reap_and_refresh_idle_connections().await;
        assert_eq!(
            processed, 0,
            "nothing is expired, so tend must touch nothing"
        );
        assert_eq!(node.connection_pool.num_conns(), 2);
    }

    /// A floor connection past its deadline (e.g. after a missed pass) is
    /// healed — probed and re-pooled — not stranded or dropped.
    #[aerospike_macro::test]
    async fn expired_floor_conn_is_healed() {
        let (addr, _dead) = spawn_fake_node(false).await;
        let policy = test_policy(300, 1); // floor of 1
        let node = node_against(addr, policy.clone());
        park_conns(&node, addr, &policy, 1).await;

        aerospike_rt::sleep(std::time::Duration::from_millis(400)).await; // expired

        let processed = node.reap_and_refresh_idle_connections().await;
        assert_eq!(processed, 1, "the floor conn must be probed");
        assert_eq!(
            node.connection_pool.num_conns(),
            1,
            "a live floor conn survives its probe and returns to the pool"
        );
        // And checkout can use it immediately (no expired-discard at checkout).
        assert!(node.connection_pool.queues()[0].get().is_ok());
    }

    /// A dead floor connection fails its probe and is evicted, freeing the
    /// slot for `fill_min_conns` to replace.
    #[aerospike_macro::test]
    async fn dead_floor_conn_is_evicted_by_probe() {
        let (addr, _dead) = spawn_fake_node(true).await; // peer FINs everything
        let policy = test_policy(300, 1);
        let node = node_against(addr, policy.clone());
        park_conns(&node, addr, &policy, 1).await;

        aerospike_rt::sleep(std::time::Duration::from_millis(400)).await;

        node.reap_and_refresh_idle_connections().await;
        assert_eq!(
            node.connection_pool.total_reserved(),
            0,
            "a dead floor conn must be evicted so the fill can replace it"
        );
    }

    /// `idle_timeout = 0`: no deadline exists, so tend must touch nothing —
    /// no drops, no probes. Dead sockets are the checkout peek's job.
    #[aerospike_macro::test]
    async fn idle_timeout_zero_tend_is_noop() {
        let (addr, _dead) = spawn_fake_node(true).await; // even with DEAD conns
        let policy = test_policy(0, 0);
        let node = node_against(addr, policy.clone());
        park_conns(&node, addr, &policy, 3).await;

        aerospike_rt::sleep(std::time::Duration::from_millis(400)).await;

        let processed = node.reap_and_refresh_idle_connections().await;
        assert_eq!(processed, 0, "no deadline armed: tend has nothing to do");
        assert_eq!(node.connection_pool.num_conns(), 3);
    }

    /// One pass over a fully-expired pool retires exactly the surplus and
    /// keep-alives exactly the floor — the probe batch is bounded by
    /// `min_conns_per_node`, and the loop terminates with the queue drained.
    #[aerospike_macro::test]
    async fn keepalive_batch_is_bounded_by_the_floor() {
        let (addr, _dead) = spawn_fake_node(false).await;
        let policy = test_policy(300, 2); // floor of 2
        let node = node_against(addr, policy.clone());
        park_conns(&node, addr, &policy, 5).await;

        aerospike_rt::sleep(std::time::Duration::from_millis(400)).await; // all expired

        let processed = node.reap_and_refresh_idle_connections().await;

        assert_eq!(
            processed, 5,
            "3 retired + 2 probed: every conn accounted for"
        );
        assert_eq!(
            node.connection_pool.total_reserved(),
            2,
            "exactly the floor survives: surplus retired, keepers healed"
        );
        assert_eq!(
            node.connection_pool.num_conns(),
            2,
            "both floor conns are back in the pool after their probes"
        );
    }

    /// The retire budget is global across queues: the pool settles at the
    /// floor and the budget cannot underflow.
    #[aerospike_macro::test]
    async fn retire_budget_is_shared_across_queues() {
        let (addr, _dead) = spawn_fake_node(false).await;
        let policy = ClientPolicy {
            idle_timeout: 300,
            min_conns_per_node: 1,
            tend_interval: 250,
            conn_pools_per_node: 4,
            timeout: 5_000,
            ..ClientPolicy::default()
        };
        let node = node_against(addr, policy.clone());
        for qi in 0..4 {
            let queue = &node.connection_pool.queues()[qi];
            for _ in 0..2 {
                let stream = aerospike_rt::net::TcpStream::connect(addr)
                    .await
                    .expect("connect");
                let conn = crate::net::Connection::test_from_tcp_stream(stream, &policy);
                assert!(queue.reserve_capacity());
                queue.put_back(conn);
            }
        }
        assert_eq!(node.connection_pool.total_reserved(), 8);
        aerospike_rt::sleep(std::time::Duration::from_millis(600)).await;

        node.reap_and_refresh_idle_connections().await;

        assert_eq!(
            node.connection_pool.total_reserved(),
            1,
            "7 of 8 must retire across the four queues, stopping at the floor"
        );
    }

    /// The retire budget is spent round-robin, one connection per queue per
    /// turn — the old queue-by-queue sweep left (0, 0, 2, 2) here.
    #[aerospike_macro::test]
    async fn retire_budget_spreads_across_queues_fairly() {
        let (addr, _dead) = spawn_fake_node(false).await;
        let policy = ClientPolicy {
            idle_timeout: 300,
            min_conns_per_node: 4,
            tend_interval: 250,
            conn_pools_per_node: 4,
            timeout: 5_000,
            ..ClientPolicy::default()
        };
        let node = node_against(addr, policy.clone());
        for qi in 0..4 {
            let queue = &node.connection_pool.queues()[qi];
            for _ in 0..2 {
                let stream = aerospike_rt::net::TcpStream::connect(addr)
                    .await
                    .expect("connect");
                let conn = crate::net::Connection::test_from_tcp_stream(stream, &policy);
                assert!(queue.reserve_capacity());
                queue.put_back(conn);
            }
        }
        assert_eq!(node.connection_pool.total_reserved(), 8);
        aerospike_rt::sleep(std::time::Duration::from_millis(600)).await;

        // Budget = 8 - 4 = 4: one retirement per queue, then the floor
        // survivors (one per queue) are probed and re-pooled.
        node.reap_and_refresh_idle_connections().await;

        for qi in 0..4 {
            assert_eq!(
                node.connection_pool.queues()[qi].reserved_count(),
                1,
                "queue {qi} must keep exactly one conn: retirement is spread \
                 one-per-queue, not drained queue-by-queue"
            );
        }
    }
}

/// Every interleaving of a few threads on the count of background opens:
/// see `proofs/client/README.md` at the workspace root.
#[cfg(all(test, aerospike_loom))]
mod loom_tests {
    use super::{OpeningCount, OpeningPlace};
    use loom::thread;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    /// Two commands miss the pool at once under a threshold of one: no more
    /// than one open is ever under way, one of them gets the place, and
    /// every place is given back.
    #[test]
    fn loom_background_opens_never_pass_the_threshold() {
        loom::model(|| {
            let opening = Arc::new(OpeningCount::new(0));
            let commands: Vec<_> = (0..2)
                .map(|_| {
                    let opening = opening.clone();
                    thread::spawn(move || {
                        let place = OpeningPlace::take(&opening, 1);
                        assert!(opening.load(Ordering::Relaxed) <= 1);
                        usize::from(place.is_some())
                    })
                })
                .collect();
            let taken: usize = commands.into_iter().map(|c| c.join().unwrap()).sum();
            assert!(taken >= 1, "a place that is free is taken");
            assert_eq!(opening.load(Ordering::Relaxed), 0);
        });
    }
}

/// Proofs by the Kani model checker: see `proofs/client/README.md` at the
/// workspace root.
#[cfg(kani)]
mod proofs {
    use super::{OpeningCount, OpeningPlace};
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    /// A place is taken exactly when fewer opens than the threshold are
    /// under way, the count then goes up by one, and dropping the place
    /// brings it back. A threshold of zero counts nothing and refuses
    /// nobody.
    #[kani::proof]
    #[kani::unwind(3)]
    fn a_place_is_taken_under_the_threshold_and_given_back() {
        let under_way: usize = kani::any();
        let threshold: usize = kani::any();
        let opening = Arc::new(OpeningCount::new(under_way));
        let place = OpeningPlace::take(&opening, threshold);
        if threshold == 0 {
            assert!(place.is_some());
            assert_eq!(opening.load(Ordering::Relaxed), under_way);
        } else {
            assert_eq!(place.is_some(), under_way < threshold);
            let counted = usize::from(place.is_some());
            assert_eq!(opening.load(Ordering::Relaxed), under_way + counted);
        }
        drop(place);
        assert_eq!(opening.load(Ordering::Relaxed), under_way);
    }
}
