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

pub mod node;
pub mod node_validator;
pub mod partition;
pub mod partition_tokenizer;
mod peer_retries;
pub mod peers;
pub mod peers_parser;
pub mod seed_refresher;
mod tend_rules;
pub mod version_parser;

use crate::locks::lock;
use aerospike_rt::time::{Duration, Instant};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::vec::Vec;

pub use self::node::Node;

use self::node_validator::NodeValidator;
use self::partition_tokenizer::PartitionTokenizer;
use self::peer_retries::{Attempt, Found, PeerRetries, Retry};
use self::peers::{Peer, Peers};
use self::seed_refresher::{Refresh, SeedRefresher};

#[cfg(feature = "dynamic-config")]
use crate::config::{ConfigDocument, ConfigProvider, DynConfig, DynamicConfig};
use crate::discovery::{
    AddressTranslator, Endpoint, PassThroughMisses, StaticMapAddressTranslator,
    StaticSeedCandidateProvider, TranslationMissMode,
};
use crate::errors::{Error, ErrorKind, Result};
use crate::metrics::{Labels, MetricsPolicy, NodeMetrics, NodeMetricsSnapshot, PoolGauges};
use crate::net::{Host, PasswordHash};
use crate::policy::{
    BatchPolicy, ClientPolicy, QueryPolicy, ReadPolicy, TxnRollPolicy, TxnVerifyPolicy, WritePolicy,
};
use crate::AdminPolicy;
use aerospike_rt::Mutex;
use futures::channel::mpsc;
use futures::channel::mpsc::{Receiver, Sender, TryRecvError};
use hazarc::AtomicArc;
use std::borrow::Cow;

static CLIENT_VERSION: &str = env!("CARGO_PKG_VERSION");

use self::tend_rules::{Removal, Stabilization, Stabilized, TendView};

/// Per-namespace partition data.
/// Contains replicated node arrays, SC mode flag, and regime tracking.
#[derive(Debug, Default, Clone)]
pub struct Partitions {
    pub(crate) nodes: Vec<(u32, Option<Arc<Node>>)>,
    pub(crate) replicas: usize,
    pub(crate) sc_mode: bool,
}

pub type PartitionTable = HashMap<String, Partitions>;

/// How a query over every partition of a namespace divides among its master
/// nodes: each node with the partition ids it owns, in ascending order.
pub type FullRangePlan = Vec<(Arc<Node>, Vec<u16>)>;

/// The full-range plans worked out from one partition-map snapshot.
///
/// A plan is a pure function of the snapshot it was built from, so it is
/// kept only for as long as that snapshot is the published one: the snapshot
/// is held here, and a plan is served only to a caller holding the same one.
#[derive(Debug)]
struct FullRangePlans {
    snapshot: Arc<PartitionTable>,
    by_namespace: HashMap<String, Arc<FullRangePlan>>,
}

impl Partitions {}

/// Atomically published nodes and vector capability.
#[derive(Debug)]
struct NodeSnapshot {
    nodes: Vec<Arc<Node>>,
    all_nodes_support_vector: bool,
}

// Cluster encapsulates the aerospike cluster nodes and manages
// them.
#[derive(Debug)]
pub struct Cluster {
    // The seed list: the static seeds merged with the discovered ones, plus
    // the nodes found after construction. Replaced whole by a seed refresh.
    seeds: AtomicArc<Vec<Host>>,

    // Seed candidate provider scheduling (initial call, periodic refresh).
    seed_refresher: SeedRefresher,

    // Advertised address translation, fixed at construction.
    address_translator: Arc<dyn AddressTranslator>,

    // What a translation miss does, fixed at construction.
    translation_on_miss: TranslationMissMode,

    // The pass-through misses already warned of, kept only when the policy
    // sets a translator: the default one, over `ip_map`, misses by design.
    translation_misses: Option<PassThroughMisses>,
    // Set by the one call that closes the translator.
    translator_closed: AtomicBool,

    // Cluster view change counter passed to the address translator.
    view_change: AtomicU32,

    // Set once the constructor's stabilization tends are done: the seed
    // refresher and the view-change notifications start after that.
    initialized: AtomicBool,

    // Up while a tend runs, and while the tend task clears the view as it
    // ends: the only times the node list, the aliases and the partition map
    // are written. See `begin_turn`.
    tending: AtomicBool,

    // All aliases for all nodes in cluster.
    aliases: AtomicArc<HashMap<Host, Arc<Node>>>,

    // Active nodes in cluster.
    nodes: AtomicArc<NodeSnapshot>,

    // Which partition contains the key.
    pub(crate) partition_map: AtomicArc<PartitionTable>,

    // Full-range query plans of the current partition-map snapshot.
    full_range_plans: parking_lot::RwLock<Option<FullRangePlans>>,

    // Random node index.
    node_index: AtomicIsize,

    // Round-robin replica index for MasterProles policy.
    pub(crate) replica_index: AtomicIsize,

    pub(crate) client_policy: AtomicArc<ClientPolicy>,
    hashed_pass: PasswordHash,

    /// This cluster's tiered buffer pool, shared by all of its
    /// connections; `None` when `ClientPolicy::use_buffer_pool` is off.
    /// Aged by the tend loop and freed when the cluster drops.
    buffer_pool: Option<Arc<crate::net::buffer_pool::TieredBufferPool>>,

    // Number of completed tend cycles. Drives the per-node circuit-breaker
    // window: every `error_rate_window` tends we walk the node list and
    // call `node.reset_error_rate()`, mirroring Java's
    // `if (tendCount % errorRateWindow == 0) … resetErrorRate()`.
    tend_count: std::sync::atomic::AtomicUsize,

    /// Closed by `close()`; a message wakes the tend thread for an early tend.
    /// The address each seed or peer host last validated on, by
    /// `name:port`: the first one tried the next time the name resolves to
    /// several.
    valid_addresses: std::sync::Mutex<HashMap<String, String>>,
    tend_channel: Mutex<Sender<()>>,
    /// Held by a `close` from its first step to the end of the tend task: a
    /// second `close` waits here, and returns when the client is closed.
    closing: Mutex<()>,
    /// Peers that failed validation, retried in the background.
    peer_retries: PeerRetries,
    /// The tend task. `close()` awaits it so the node and alias cleanup the
    /// task performs as its last act is complete when `close()` returns.
    tend_task: std::sync::Mutex<Option<aerospike_rt::task::JoinHandle<()>>>,
    /// The dynamic-config watcher; `close()` cancels it.
    #[cfg(feature = "dynamic-config")]
    config_watch_task: std::sync::Mutex<Option<aerospike_rt::task::JoinHandle<()>>>,
    closed: AtomicBool,

    // Per-host seed validation errors recorded during the most recent
    // `seed_nodes` call. Used by `Cluster::new` to build a Java-style
    // `clusterInitError` aggregated message when `fail_if_not_connected`
    // is set and no node validates. Only meaningful during init — cleared
    // at the start of each `seed_nodes` invocation.
    last_seed_errors: std::sync::Mutex<Vec<(Host, Error)>>,

    // ---- Metrics ----
    // Whether periodic metrics collection is enabled.
    metrics_enabled: AtomicBool,
    // Active metrics policy (histogram shape + labels).
    metrics_policy: AtomicArc<MetricsPolicy>,
    // Per-host accumulated statistics, aggregated once per tend. Retains
    // entries for removed hosts (reported with zero open connections).
    metrics: std::sync::Mutex<HashMap<String, NodeMetricsSnapshot>>,
    // Commands that exhausted their retry budget / total timeout. Surfaced in
    // the cluster-aggregated metrics.
    max_retries_exceeded_count: AtomicU64,
    total_timeout_exceeded_count: AtomicU64,
    // Peer hosts that failed validation during tend (Tier 0 event counter,
    // `metrics.md` §4.2 `cluster.nodes.invalid`). Counts every failure, so a
    // host that stays unreachable adds one per tend it is tried in —
    // Java's `invalidNodeCount` semantics.
    nodes_invalid_count: AtomicU64,

    // Cluster-wide count of connections currently being opened by background
    // fill tasks; shared into every node and checked against
    // `ClientPolicy::opening_connection_threshold`.
    opening_connections: Arc<node::OpeningCount>,

    // ---- Dynamic configuration ----
    // Present only when a config provider is attached (env var or explicit
    // injection). Holds the live dynamic config; the watcher task refreshes it.
    // Set once during client construction, before the client is handed out.
    #[cfg(feature = "dynamic-config")]
    dyn_config: std::sync::OnceLock<Arc<DynConfig>>,
}

/// Whether `err` says the seed answered and is refused for what it
/// advertises: no alternate address, or no translation for its own address.
/// Java's `isSeedRejected`.
fn seed_rejected(err: &Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::AlternateAddressMissing | ErrorKind::TranslationMiss
    )
}

/// `true` when `node.host().name` parses to a loopback address, or is the
/// `localhost` / `::1` literal. Used by `peer_exists` as a shortcut for
/// loopback-host comparisons.
fn node_address_is_loopback(node: &Node) -> bool {
    let name = node.host().name;
    if let Ok(ip) = name.parse::<std::net::IpAddr>() {
        return ip.is_loopback();
    }
    matches!(name.as_str(), "localhost" | "::1")
}

/// What is already known of a peer's addresses when the peer is settled.
enum Tried {
    /// No address was connected: each one is validated as it is reached.
    Nothing,
    /// The peer's own addresses were validated ahead, in order: the one
    /// that answered, if any. Those before it failed.
    Ahead(Option<Box<Found>>),
}

/// Whether two hosts are one address: the same port, and the same name
/// without regard to case. Names are not resolved, and the TLS name is no
/// part of an address.
fn same_address(a: &Host, b: &Host) -> bool {
    a.port == b.port && a.name.eq_ignore_ascii_case(&b.name)
}

/// The name of another node that has `host` as well: a peer of the same
/// reply other than `peer`, or a live node of another name (Java's
/// `findSharedOwner`).
pub fn shared_owner(
    peer: &Peer,
    host: &Host,
    all_peers: &[Peer],
    known: &[Arc<Node>],
) -> Option<String> {
    let other = all_peers.iter().find(|other| {
        other.node_name != peer.node_name && other.hosts.iter().any(|h| same_address(h, host))
    });
    if let Some(other) = other {
        return Some(other.node_name.clone());
    }
    known
        .iter()
        .find(|node| {
            node.is_active()
                && node.failures() == 0
                && node.name() != peer.node_name
                && same_address(&node.host(), host)
        })
        .map(|node| node.name().to_string())
}

/// The name of a live node, other than the peer, that is already on the
/// socket a peer's address answered at: two names on one socket, as behind
/// a load balancer (Java's `findSocketOwner`).
fn socket_owner(peer_name: &str, address: &str, known: &[Arc<Node>]) -> Option<String> {
    known
        .iter()
        .find(|node| {
            node.name() != peer_name
                && node.is_active()
                && node.failures() == 0
                && node.address() == address
        })
        .map(|node| node.name().to_string())
}

/// `answered` when a peer's address answered under the name of another
/// node the client knows: a node of the cluster, one added in this tend,
/// or a peer of the same reply (Java's `findKnownName`).
fn known_name(
    peer_name: &str,
    answered: &str,
    all_peers: &[Peer],
    known: &[Arc<Node>],
) -> Option<String> {
    if peer_name == answered {
        return None;
    }
    let is_known = known.iter().any(|node| node.name() == answered)
        || all_peers.iter().any(|peer| peer.node_name == answered);
    is_known.then(|| answered.to_string())
}

/// The line logged for an address of `peer` that is skipped because
/// `owner` has it as well, and its level: a warning when the address
/// translator produced the address, information when it is the address
/// the server advertised.
#[must_use]
pub fn skip_line(peer: &Peer, host: &Host, owner: &str, translator: &str) -> (log::Level, String) {
    let translated = peer
        .translated
        .iter()
        .any(|t| t.name == host.name && t.port == host.port);
    let level = if translated {
        log::Level::Warn
    } else {
        log::Level::Info
    };
    let line = format!(
        "Skip address {}:{} of node {} because node {owner} also has it. Address translator \
         {translator}",
        host.name, host.port, peer.node_name
    );
    (level, line)
}

/// The addresses of one peer that another node has as well, gathered while
/// the peer's addresses are walked in order.
#[derive(Debug, Default)]
pub struct SharedAddresses {
    /// Each shared address with the node that also has it.
    shared: Vec<(Host, String)>,
    /// The addresses after the one the peer stopped on.
    not_tried: Vec<Host>,
    stopped: bool,
}

impl SharedAddresses {
    /// Records an address that is skipped: the peer goes on to its next.
    pub fn add(&mut self, host: &Host, owner: String) {
        self.shared.push((host.clone(), owner));
    }

    /// Records the address the peer stops on, another node being on its
    /// socket already, and the addresses that are left untried for it.
    fn stop(&mut self, host: &Host, owner: String, not_tried: &[Host]) {
        self.add(host, owner);
        self.not_tried = not_tried.to_vec();
        self.stopped = true;
    }

    /// The collision to report for `peer`: it stopped on another node's
    /// socket, or every one of its addresses is shared. A peer that still
    /// has an address of its own is no collision.
    #[must_use]
    pub fn collision(&self, peer: &Peer, translator: &str) -> Option<Error> {
        let every = !self.shared.is_empty() && self.shared.len() == peer.hosts.len();
        (self.stopped || every).then(|| {
            Error::translation_collisions(&peer.node_name, &self.shared, &self.not_tried, translator)
        })
    }
}

/// The parts of the cluster view that must stop changing for initial
/// convergence to be considered finished.
///
/// Deliberately excludes each node's partition *generation*: that advances
/// on every rebalance, so including it would make a migrating cluster look
/// permanently unstable and stall
/// [`Cluster::new`](Cluster::new). What has to settle is the node set and
/// the fact that each node has produced a map at all — not the map's
/// contents, which keep moving for as long as the cluster is busy.
#[derive(PartialEq, Eq)]
struct ConvergenceState {
    /// Sorted node names, so the comparison is order-insensitive.
    node_names: Vec<String>,
    /// How many of those nodes have parsed a partition map at least once.
    nodes_with_map: usize,
    /// Namespaces present in the merged partition map.
    namespaces: usize,
}

/// One turn at writing the cluster's view: a tend, or the cleanup of the
/// tend task. Ends when dropped, so a tend that fails, panics or is dropped
/// part-way gives the turn up.
struct TendTurn<'a>(&'a AtomicBool);

impl Drop for TendTurn<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Cluster {
    /// Takes the turn at writing the node list, the aliases and the
    /// partition map. They have one writer at a time and no lock: a write is
    /// a read of the published value, a change to the copy and a store, and
    /// two of them interleaved lose one of the changes. Debug builds, the
    /// test suites among them, stop on a second turn taken while one is
    /// held, and on a write with no turn held (`in_turn`).
    fn begin_turn(&self) -> TendTurn<'_> {
        let held = self.tending.swap(true, Ordering::AcqRel);
        debug_assert!(!held, "two tends run at once");
        TendTurn(&self.tending)
    }

    /// Stops a debug build that writes the view outside a turn.
    fn in_turn(&self, what: &str) {
        debug_assert!(
            self.tending.load(Ordering::Acquire),
            "{what} written outside a tend"
        );
    }

    pub async fn new(policy: ClientPolicy, hosts: &[Host]) -> Result<Arc<Self>> {
        let (tx, rx) = mpsc::channel(100);

        // The seed list: the provider's answer merged with the static seeds.
        // The provider is called once here, before anything is connected,
        // with no deadline (it bounds its own I/O); in thread mode the
        // discovery task makes the call, and it is waited for at most the
        // refresh timeout.
        let provider = policy
            .discovery_provider()
            .unwrap_or_else(|| Arc::new(StaticSeedCandidateProvider::new(hosts.to_vec())));
        let refresher = SeedRefresher::new(provider, &policy, hosts.to_vec());
        let (discovered, discovery_error) = refresher.initial().await;
        let mut seeds = refresher.merge(&discovered, true);
        // No seed is left to try. That is the provider's doing when it
        // failed, and also when it answered with no host: only the static
        // provider, which is the configured seeds themselves, may leave none.
        if seeds.is_empty() && (discovery_error.is_some() || !refresher.is_static()) {
            let reason = discovery_error.map_or_else(
                || "returned no hosts and no seed host is left".to_string(),
                |error| format!("failed and no seed host is left: {error}"),
            );
            let error = Error::seed_discovery_failed(format!(
                "Seed candidate provider {} {reason}. Merge policy: {}, configured seeds: {}",
                refresher.provider_name(),
                policy.discovery_merge_policy.as_str(),
                hosts.len()
            ));
            // No client is returned to close the provider or the translator
            // through.
            refresher.close().await;
            Self::close_unused_translator(&policy);
            return Err(error);
        }
        Self::default_tls_names(&policy, &mut seeds);

        // Hashed before the cluster takes the provider: a failure here
        // still has it to close.
        let hashed_pass = match PasswordHash::of(&policy) {
            Ok(hash) => hash,
            Err(error) => {
                refresher.close().await;
                Self::close_unused_translator(&policy);
                return Err(error);
            }
        };
        let cluster = Self::assemble(policy, seeds, refresher, tx, hashed_pass);
        // A construction that fails from here on has no tend task and
        // returns no client: the cluster is closed here, and its provider
        // and translator with it, as `Client::close` would.
        if let Err(error) = Self::connect(&cluster).await {
            let _ = cluster.close().await;
            return Err(error);
        }

        // The tend does not keep the cluster alive: a client that is dropped
        // without `close` ends it.
        let handle = aerospike_rt::spawn(Cluster::tend_thread(Arc::downgrade(&cluster), rx));
        *lock(&cluster.tend_task) = Some(handle);
        debug!("New cluster initialized and ready to be used...");
        Ok(cluster)
    }

    /// Closes the seed candidate provider and the translator of a policy
    /// that no cluster was made from: a construction that fails before
    /// [`new`](Self::new) is called, on its policy or on its seed hosts,
    /// returns no client to close them through either.
    pub(crate) async fn close_unused(policy: &ClientPolicy) {
        if let Some(provider) = policy.discovery_provider() {
            seed_refresher::close_provider_guarded(&*provider).await;
        }
        Self::close_unused_translator(policy);
    }

    /// Closes the translator of a policy that no cluster was made from.
    fn close_unused_translator(policy: &ClientPolicy) {
        if let Some(translator) = &policy.address_translator {
            Self::close_guarded(&**translator);
        }
    }

    /// Closes the address translator, once. Called when no tend runs any
    /// more and the attempts at peers off the tend have ended, so never
    /// while the translator is in another call.
    fn close_translator(&self) {
        if !self.translator_closed.swap(true, Ordering::SeqCst) {
            Self::close_guarded(&*self.address_translator);
        }
    }

    /// A translator's `close`. Its panic is a warning: the client closes
    /// all the same.
    fn close_guarded(translator: &dyn AddressTranslator) {
        if let Err(panic) = crate::discovery::guarded(|| translator.close()) {
            warn!("Address translator {} close panicked: {panic}", translator.name());
        }
    }

    /// Seeds the cluster and applies the policy's rules to what it found.
    async fn connect(cluster: &Arc<Self>) -> Result<()> {
        // Seed the cluster and tend until the partition table is fully
        // formed and stable, so the returned client can route its very
        // first command.
        Cluster::wait_till_stabilized(cluster.clone()).await?;
        cluster.initialized.store(true, Ordering::Relaxed);

        // apply policy rules
        if cluster.client_policy.load().fail_if_not_connected {
            if !cluster.is_connected() {
                // Mirrors Java's `Peers.clusterInitError`: surface every
                // per-seed error from the most recent seed pass so callers
                // know *why* each host failed, not just that "host(s)
                // failed".
                return Err(cluster.init_error());
            }
            if let Some(err) = cluster.peers_not_reachable() {
                return Err(err);
            }
            if cluster.partition_map.load().is_empty() {
                // Nodes are reachable but none produced a partition map.
                // Returning here would hand back a client that looks healthy
                // (`is_connected` is true) yet fails every command with
                // "partition map empty", so report it as the connection
                // failure it is. A map from some of the nodes is enough to
                // route: a node that joined the cluster moments ago answers
                // before it reports its own map, and it owns nothing until
                // it does; its map comes in on a later tend.
                let state = cluster.convergence_state();
                return Err(Error::connection(format!(
                    "Connected to {} node(s) but the partition table never formed \
                     ({} node(s) reported partition data, {} namespace(s) mapped). \
                     The cluster is reachable but not routable — check that the \
                     nodes have finished starting up and that the configured user \
                     is allowed to read cluster metadata.",
                    state.node_names.len(),
                    state.nodes_with_map,
                    state.namespaces,
                )));
            }
        } else if cluster.partition_map.load().is_empty() {
            warn!(
                "Cluster is not routable after initial stabilization; \
                 `fail_if_not_connected` is disabled, so returning a client \
                 whose commands will fail until the tend thread fills the \
                 partition map in"
            );
        }
        if !cluster.partition_map.load().is_empty() && !cluster.partition_map_ready() {
            let state = cluster.convergence_state();
            warn!(
                "{} of {} node(s) have not reported a partition map yet; the client starts \
                 with the others, and picks the rest up on later tends",
                state.node_names.len() - state.nodes_with_map,
                state.node_names.len(),
            );
        }

        // Expand the seed list with every discovered node's primary host so
        // recovery still has reachable addresses if the originally-configured
        // seeds go offline. Mirrors Java `Cluster.initTendThread`:
        // iterate nodes, add any whose host isn't already in the seed list.
        let discovered: Vec<Host> = cluster.nodes().iter().map(|n| n.host()).collect();
        cluster.merge_seeds(&discovered);
        Ok(())
    }

    /// Gives every seed a TLS name when TLS is on: the cluster name when
    /// one is configured, otherwise the host name (Java's `defaultTlsNames`).
    #[cfg(feature = "tls")]
    fn default_tls_names(policy: &ClientPolicy, seeds: &mut [Host]) {
        if policy.tls_policy.is_some() {
            let cluster_name = policy.cluster_name.as_deref().filter(|n| !n.is_empty());
            for seed in seeds.iter_mut() {
                if seed.tls_name.is_none() {
                    seed.tls_name = Some(cluster_name.map_or_else(|| seed.name.clone(), str::to_string));
                }
            }
        }
    }

    /// Without the `tls` feature there is no TLS name to default.
    #[cfg(not(feature = "tls"))]
    #[allow(clippy::needless_pass_by_ref_mut, clippy::missing_const_for_fn)]
    fn default_tls_names(_policy: &ClientPolicy, _seeds: &mut [Host]) {}

    fn assemble(
        policy: ClientPolicy,
        seeds: Vec<Host>,
        seed_refresher: SeedRefresher,
        tx: Sender<()>,
        hashed_pass: PasswordHash,
    ) -> Arc<Self> {
        let buffer_pool = crate::net::buffer_pool::TieredBufferPool::from_policy(&policy);
        let address_translator: Arc<dyn AddressTranslator> = policy
            .address_translator
            .clone()
            .unwrap_or_else(|| Arc::new(StaticMapAddressTranslator::new(policy.ip_map.clone())));
        Arc::new(Cluster {
            hashed_pass,
            seed_refresher,
            address_translator,
            translation_on_miss: policy.translation_on_miss,
            translation_misses: policy
                .address_translator
                .as_ref()
                .map(|_| PassThroughMisses::default()),
            translator_closed: AtomicBool::new(false),
            view_change: AtomicU32::new(0),
            initialized: AtomicBool::new(false),
            tending: AtomicBool::new(false),
            client_policy: AtomicArc::from(policy),
            buffer_pool,

            seeds: AtomicArc::from(seeds),
            aliases: AtomicArc::from(HashMap::new()),
            // Let disconnected clusters return the normal connection error.
            nodes: AtomicArc::from(NodeSnapshot {
                nodes: vec![],
                all_nodes_support_vector: true,
            }),

            partition_map: AtomicArc::from(HashMap::default()),
            full_range_plans: parking_lot::RwLock::new(None),
            node_index: AtomicIsize::new(0),
            replica_index: AtomicIsize::new(0),
            tend_count: std::sync::atomic::AtomicUsize::new(0),

            valid_addresses: std::sync::Mutex::new(HashMap::new()),
            tend_channel: Mutex::new(tx),
            closing: Mutex::new(()),
            peer_retries: PeerRetries::default(),
            tend_task: std::sync::Mutex::new(None),
            #[cfg(feature = "dynamic-config")]
            config_watch_task: std::sync::Mutex::new(None),
            closed: AtomicBool::new(false),
            last_seed_errors: std::sync::Mutex::new(Vec::new()),

            metrics_enabled: AtomicBool::new(false),
            metrics_policy: AtomicArc::from(MetricsPolicy::default()),
            metrics: std::sync::Mutex::new(HashMap::new()),
            max_retries_exceeded_count: AtomicU64::new(0),
            total_timeout_exceeded_count: AtomicU64::new(0),
            nodes_invalid_count: AtomicU64::new(0),
            opening_connections: Arc::new(node::OpeningCount::new(0)),

            #[cfg(feature = "dynamic-config")]
            dyn_config: std::sync::OnceLock::new(),
        })
    }

    /// A cluster that has never tended: no nodes and an empty partition map.
    /// Routing code that only consults the partition map can be exercised
    /// against it without a server.
    #[cfg(test)]
    pub(crate) fn new_unconnected(policy: ClientPolicy) -> Arc<Self> {
        Self::new_untended(policy, Vec::new()).expect("default test policy assembles")
    }

    /// As [`new_unconnected`](Self::new_unconnected), with these nodes in
    /// its list.
    #[cfg(test)]
    pub(crate) fn new_unconnected_of(nodes: &[Arc<Node>]) -> Arc<Self> {
        let cluster = Self::new_unconnected(ClientPolicy::default());
        let turn = cluster.begin_turn();
        cluster.add_nodes_and_aliases(nodes);
        drop(turn);
        cluster
    }

    /// A cluster with its seeds and no tend task: it has no node until
    /// [`tend`](Self::tend) is called, and tends only when it is called. The
    /// stepped tend tests drive one this way, a tend at a time.
    pub(crate) fn new_untended(policy: ClientPolicy, seeds: Vec<Host>) -> Result<Arc<Self>> {
        let (tx, _rx) = mpsc::channel(1);
        let refresher = SeedRefresher::new(
            Arc::new(StaticSeedCandidateProvider::new(seeds.clone())),
            &policy,
            seeds.clone(),
        );
        let hashed_pass = PasswordHash::of(&policy)?;
        Ok(Self::assemble(policy, seeds, refresher, tx, hashed_pass))
    }

    /// The tend task. It holds the cluster only while a tend runs, so the
    /// cluster goes away with its last user: a client that was dropped
    /// without `close` leaves no task that asks the nodes for good. The
    /// channel is the cluster's, and closes with it.
    async fn tend_thread(weak: Weak<Cluster>, mut rx: Receiver<()>) {
        use futures::{FutureExt, StreamExt};

        let Some(tend_interval) = weak.upgrade().map(|c| c.client_policy.load().tend_interval)
        else {
            return;
        };

        // The cluster to close: the one `close` was called on, or the one
        // whose last user went away while a tend ran.
        let mut closing: Option<Arc<Cluster>> = None;
        loop {
            match rx.try_recv() {
                Err(TryRecvError::Closed) => break,
                Ok(()) | Err(TryRecvError::Empty) => {
                    let Some(cluster) = weak.upgrade() else {
                        break;
                    };
                    // A `close` whose future was dropped before it closed the
                    // channel has still closed the cluster.
                    if cluster.closed.load(Ordering::Relaxed) {
                        closing = Some(cluster);
                        break;
                    }
                    // A panic inside one tend cycle (a malformed partition
                    // map, say) must not end the tend task: that would freeze
                    // the cluster view silently for the life of the client.
                    match std::panic::AssertUnwindSafe(cluster.tend())
                        .catch_unwind()
                        .await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            log_error_chain!(err, "Error tending cluster");
                        }
                        Err(_) => {
                            error!("Cluster tend cycle panicked; the cluster view was not refreshed");
                        }
                    }
                    // The last client may have been dropped while this tend
                    // ran: the cluster then goes away here, with its nodes
                    // and their connections.
                    drop(cluster);
                    // Sleep until the next cycle, but wake immediately when
                    // `close()` closes the channel — otherwise shutdown
                    // cleanup (clearing nodes/aliases below) would lag up to
                    // a full tend interval behind close() — or when a peer
                    // validated in the background is waiting to be added,
                    // or when the cluster is dropped.
                    let sleep =
                        aerospike_rt::sleep(Duration::from_millis(u64::from(tend_interval)));
                    futures::select! {
                        wake = rx.next().fuse() => if wake.is_none() { break },
                        () = sleep.fuse() => {}
                    }
                }
            }
        }

        // A cluster that was dropped between two tends is gone with its
        // nodes and its seed provider; there is nothing left to close.
        let Some(cluster) = closing.or_else(|| weak.upgrade()) else {
            return;
        };

        // The provider is closed here, after the last refresh has returned
        // and never concurrently with one.
        cluster.seed_refresher.close().await;
        // The attempts at peers that run off the tend ask the translator
        // too: they are stopped and waited for before it is closed.
        cluster.peer_retries.stop().await;
        cluster.close_translator();

        // Cleanup is performed here — as the last act of the tend thread —
        // rather than in `close()`, so the "all node additions/deletions are
        // performed in tend thread" invariant (see `tend()`) is preserved.
        // This makes the cleanup race-free without any cross-thread sync.
        let _turn = cluster.begin_turn();
        cluster.partition_map.store(Arc::new(HashMap::default()));
        *cluster.full_range_plans.write() = None;
        cluster.hashed_pass.clear();
        cluster.set_nodes(vec![]);
        cluster.aliases.store(Arc::new(HashMap::new()));
        cluster.seeds.store(Arc::new(vec![]));
    }

    pub(crate) async fn tend(self: &Arc<Self>) -> Result<()> {
        // If close() has been called, bail before any work — otherwise an
        // in-flight cycle would repopulate nodes after close() cleared them.
        if self.closed.load(Ordering::Relaxed) {
            return Ok(());
        }
        let _turn = self.begin_turn();

        // Age this cluster's buffer pool. This plays the role the garbage
        // collector plays for Go's sync.Pool: idle oversized buffers are
        // dropped after two aging intervals (the call self-throttles, so
        // the cadence is independent of the tend frequency).
        if let Some(pool) = &self.buffer_pool {
            pool.age_if_due();
        }

        let seed_only = self.client_policy().seed_only_cluster;
        let metrics_enabled = self.metrics_enabled();

        // Per-tend peer state. `gen_changed` starts false (Java's default)
        // and is raised by any node whose peers generation differs.
        let peers = Peers::new(16, 16);

        let nodes = self.nodes();
        let names_before = Self::sorted_names(&nodes);

        // Mirror Java: clear per-tend node flags before refreshing.
        for node in &nodes {
            node.reset_reference_count();
            node.set_partition_changed(false);
            node.set_rebalance_changed(false);
        }

        // Re-seed when we have no nodes, or — under `seed_only_cluster`
        // — whenever the live node count drops below the seed count.
        // The latter is what gives `seed_only_cluster` its
        // "retain seeds despite connection failures" semantics.
        let seed_count = self.seeds.load().len();
        let need_seed = tend_rules::need_seed(nodes.len(), seed_only, seed_count);

        if need_seed {
            debug!(
                "Seeding cluster (live={} seeds={} seed_only={})",
                nodes.len(),
                seed_count,
                seed_only
            );
            // With no active node, ask the discovery task for a fresh seed
            // list as well. It is not waited for: this tend seeds from the
            // list it has, and a later one uses what the refresh brings.
            if nodes.is_empty() && self.initialized.load(Ordering::Relaxed) {
                self.seed_refresher.request_refresh();
            }
            self.seed_nodes().await;
        }
        // Nodes this tend adds from the peers lists, exempt from the
        // split-cluster guard below.
        let mut added: Vec<Arc<Node>> = Vec::new();
        // A node was tried on another address of its hostname.
        let mut moved = false;
        if nodes.is_empty() {
            // Fall through to the non-refresh suffix (partition update).
        } else {
            // Phase 1: refresh all known nodes concurrently (light info
            // commands only) — mirrors the Go client's `ParDo` so tend
            // latency is bounded by the slowest node, not the sum of all
            // nodes. Safe to share `&peers` across the tasks: the phase-1
            // `Peers` methods (`raise_gen_changed`, `increment_refresh_count`)
            // are atomic, and each task touches only its own node.
            let refresh_tasks = nodes.iter().map(|node| {
                let peers = &peers;
                async move {
                    // Reap idle connections, but keep enough of them alive via a
                    // cheap info probe to stay at or above `min_conns_per_node` —
                    // avoids the full TCP-connect round-trip that `fill_min_conns`
                    // would otherwise pay to replace them.
                    let processed = node.reap_and_refresh_idle_connections().await;
                    if processed > 0 {
                        debug!("Reap/refresh processed {processed} idle connections on {node}");
                    }

                    let refresh_result = node.refresh(peers).await;
                    if metrics_enabled {
                        node.metrics().incr_tend(refresh_result.is_ok());
                    }
                    if let Err(err) = refresh_result {
                        warn!("Node `{node}` refresh failed: {err}");
                    }
                }
            });
            futures::future::join_all(refresh_tasks).await;

            // A node that has failed three tends running is tried on another
            // address of its hostname.
            moved = self.refresh_addresses(&nodes).await;

            if seed_only {
                // A seed that fails is kept. A node that is not active any
                // more is not a seed that fails: its address answers as
                // another node, or as a node of another cluster, and it
                // will never answer as this one again. It leaves the list,
                // so that the list is short of a seed and the next tend
                // validates the seed's address again.
                let gone: Vec<Arc<Node>> = self
                    .nodes()
                    .into_iter()
                    .filter(|node| !node.is_active())
                    .collect();
                if !gone.is_empty() {
                    self.remove_nodes_and_aliases(gone);
                }
            }

            // Phases 2 + 3 + commit are skipped under `seed_only_cluster`:
            // peer discovery is the very thing the option disables. We
            // also skip removal so a transient seed failure doesn't
            // evict the seed.
            if !seed_only {
                // Phase 2: when peers-generation changed on any node, refresh
                // the full peer list and reconcile add/remove decisions. The
                // per-node peer fetches run concurrently (Go's `ParDo`); each
                // parsed peer is tagged with its parsing node's name, so a
                // materialization failure still invalidates only that node's
                // pending generation (Java's `peersValidated`).
                if peers.gen_changed() {
                    peers.reset_refresh_count();

                    let peer_fetches = nodes.iter().map(|node| {
                        let peers = &peers;
                        async move {
                            if let Err(err) = node.refresh_peers(self, peers).await {
                                warn!("Node `{node}` peer refresh failed: {err}");
                            }
                        }
                    });
                    futures::future::join_all(peer_fetches).await;
                    // Validate/connect the accumulated peers and create nodes.
                    self.materialize_peers(&peers).await;

                    // Decide which existing nodes can be dropped.
                    self.find_nodes_to_remove(&peers).await;

                    let nodes_to_remove = peers.get_nodes_to_remove();
                    if !nodes_to_remove.is_empty() {
                        self.remove_nodes_and_aliases(nodes_to_remove);
                    }
                }

                // Phase 3: add any newly-discovered peer nodes, then iterate
                // refresh-peers-of-peers until no further peers turn up. This
                // mirrors Java's `Cluster.refreshPeers` loop and lets multi-hop
                // discovery converge in a single tend cycle (seed → A → B → C).
                loop {
                    let drained = peers.drain_nodes();
                    if drained.is_empty() {
                        break;
                    }
                    let taken = self.add_nodes_and_aliases(&drained);
                    self.name_client_to(&taken).await;
                    added.extend(drained.iter().cloned());

                    let peer_fetches = drained.iter().map(|node| {
                        let peers = &peers;
                        async move {
                            if let Err(err) = node.refresh_peers(self, peers).await {
                                warn!("Node `{node}` peer refresh failed: {err}");
                            }
                        }
                    });
                    futures::future::join_all(peer_fetches).await;
                    self.materialize_peers(&peers).await;
                }

                // A pending peer keeps its parsing node's generation
                // uncommitted, so it is materialized on every tend that reads
                // peers; one this tend skipped is no longer pending.
                if peers.gen_changed() {
                    self.peer_retries.prune();
                }

                // Commit pending peers-generations: each parsing node's
                // generation only advances if every peer it reported was
                // materialized into the cluster. Otherwise we re-parse next
                // tend and retry the unreachable hosts.
                let pending = peers.take_pending_generations();
                for (name, generation) in pending {
                    if let Ok(node) = self.get_node_by_name(&name) {
                        node.commit_peers_generation(generation);
                    }
                }
            }

            // If any seed-host failed during this tend, surface a warning so
            // operators have visibility into init-time connection errors.
            if peers.invalid_count() > 0 {
                debug!(
                    "Tend cycle saw {} invalid peer host(s): {:?}",
                    peers.invalid_count(),
                    peers.invalid_hosts()
                );
            }
        }

        // A node added or removed, or a node advertising new addresses, is a
        // cluster view change the translator may want to know about. The
        // view established by the constructor's tends is the starting view
        // and is not notified. Told once a tend, here, where every way the
        // list changes has run: the seeding above (of an empty list, and of
        // a `seed_only_cluster` short of a seed) as much as the peers lists.
        if self.initialized.load(Ordering::Relaxed)
            && (moved
                || peers.address_changed()
                || Self::sorted_names(&self.nodes()) != names_before)
        {
            self.cluster_view_changed();
        }

        // Phase 4: refresh partition map / rack info for any node whose
        // generation flag flipped during phase 1. The per-node fetches run
        // concurrently (each node uses its own tend connection); the results
        // are merged into ONE shared partition map guarded by a synchronous
        // mutex. The lock is only held for the in-memory merge — never across
        // an await — so contention is negligible. (The Go client does the
        // equivalent with per-goroutine work behind an `iatomic.Guard`;
        // sharing a single synced map avoids its extra clones.)
        let active_nodes = self.nodes();
        let peers_refresh_count = peers.refresh_count();

        // (node, refresh_partitions, refresh_racks) work list.
        let mut refresh_work: Vec<(&Arc<Node>, bool, bool)> = Vec::new();
        for node in &active_nodes {
            let mut partitions = node.partition_changed();
            // Split-cluster guard: skip a node that thinks it's the only
            // one in the cluster (peers_count == 0) when we've already
            // refreshed peers from at least two nodes this tend
            // (`peers.refresh_count > 1`). Lets the rest of the cluster's
            // map win when an isolated node has stale or zero-peer view.
            // Mirrors Java `Node.refreshPartitions`.
            //
            // Except for a node this tend added: another node listed it as
            // a peer, so it is in that node's cluster, and a node that has
            // just joined lists no peers until the server has delivered
            // their service lists (resent every second). Skipping it would
            // hold its partitions unowned for a tend or more after the old
            // owners gave them up.
            if partitions
                && tend_rules::hold_back_partitions(
                    seed_only,
                    node.peers_count(),
                    peers_refresh_count,
                    added.iter().any(|n| Arc::ptr_eq(n, node)),
                )
            {
                debug!(
                    "Skipping partition update for node {node}: reports 0 peers in {}-node cluster (likely split)",
                    active_nodes.len()
                );
                partitions = false;
            }
            let racks = node.rebalance_changed();
            if partitions || racks {
                refresh_work.push((node, partitions, racks));
            }
        }

        // Clone the current map once, only when some node needs a partition
        // refresh. All merges land in this single shared copy.
        let shared_map: Option<std::sync::Mutex<PartitionTable>> = refresh_work
            .iter()
            .any(|(_, partitions, _)| *partitions)
            .then(|| std::sync::Mutex::new((*self.partition_map.load().clone()).clone()));

        let admin_policy = AdminPolicy {
            timeout: self.client_policy.load().timeout,
        };
        let refresh_tasks = refresh_work.iter().map(|(node, partitions, racks)| {
            let shared_map = shared_map.as_ref();
            let admin_policy = &admin_policy;
            async move {
                // Partition fetch + rack fetch stay sequential *within* a node
                // (they share the node's tend connection); nodes run in parallel.
                if *partitions {
                    match PartitionTokenizer::from_node(node, admin_policy).await {
                        Ok(tokens) => {
                            let shared = shared_map
                                .expect("shared map initialized when any node refreshes partitions");
                            match Self::merge_partitions(shared, &tokens, node) {
                                Ok(()) => {
                                    if metrics_enabled {
                                        node.metrics().incr_partition_map_update();
                                    }
                                }
                                Err(err) => {
                                    warn!("Node `{node}` partition update failed: {err}");
                                }
                            }
                        }
                        Err(err) => warn!("Node `{node}` partition update failed: {err}"),
                    }
                }

                if *racks {
                    if let Err(err) = self.update_rack_ids(node).await {
                        warn!("Node `{node}` rack update failed: {err}");
                    }
                }
            }
        });
        futures::future::join_all(refresh_tasks).await;

        if let Some(shared_map) = shared_map {
            let partition_map = shared_map
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.in_turn("the partition map");
            self.partition_map.store(Arc::new(partition_map));
        }

        // Drain per-node metrics into the cluster accumulator once per tend.
        if self.metrics_enabled() {
            self.aggregate_node_metrics(&active_nodes);
        }

        // Bump the tend counter and, if the configured `error_rate_window`
        // boundary lands here, roll every node's per-window error counter
        // forward. Mirrors Java's
        // `if (tendCount % errorRateWindow == 0) … resetErrorRate()`.
        let tend_count = self
            .tend_count
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        let policy = self.client_policy.load();
        let window = policy.error_rate_window;
        if tend_rules::error_window_ends(tend_count, window) {
            for node in &active_nodes {
                node.reset_error_rate();
            }
        }

        // Periodic seed candidate refresh. In tend mode the provider is
        // called here, after the constructor's tends. In thread mode this
        // only takes what the discovery task published, which a tend of the
        // constructor may use too: a first refresh that came in late.
        if self.seed_refresher.is_threaded() || self.initialized.load(Ordering::Relaxed) {
            if let Refresh::Publish(seeds) = self
                .seed_refresher
                .tend(tend_count as u64, policy.tend_interval)
                .await
            {
                self.set_seeds(seeds);
            }
        }

        let aliases: Vec<String> = self
            .aliases
            .load()
            .values()
            .map(std::string::ToString::to_string)
            .collect();

        debug!("Nodes {aliases:?}");

        Ok(())
    }

    /// Merges one node's `replicas` reply into the map the tend is building.
    ///
    /// All of the reply or none of it: the merge is made on a scratch copy,
    /// so a reply that fails to parse part-way leaves in the map none of this
    /// node's entries, and what other nodes merged stays. The node's
    /// partition generation is committed only with its entries.
    ///
    /// Not `async` on purpose. The nodes' replies are fetched concurrently
    /// and merged here one at a time: with no await between the copy and the
    /// store, and the lock held from one to the other, no merge can be lost
    /// to another node's.
    fn merge_partitions(
        shared: &std::sync::Mutex<PartitionTable>,
        tokens: &PartitionTokenizer,
        node: &Arc<Node>,
    ) -> Result<()> {
        let mut shared = lock(shared);
        let mut scratch = shared.clone();
        tokens.update_partition(&mut scratch, node)?;
        *shared = scratch;
        drop(shared);
        Ok(())
    }

    fn sorted_names(nodes: &[Arc<Node>]) -> Vec<String> {
        let mut names: Vec<String> = nodes.iter().map(|n| n.name().to_string()).collect();
        names.sort_unstable();
        names
    }

    fn cluster_view_changed(&self) {
        let count = self.view_change.fetch_add(1, Ordering::Relaxed) + 1;
        let translator = &self.address_translator;
        if let Err(panic) = crate::discovery::guarded(|| translator.on_cluster_view_changed(count)) {
            warn!(
                "Address translator {} panicked on view change {count}: {panic}",
                translator.name()
            );
        }
    }

    /// The name the client logs for the address translator.
    pub fn translator_name(&self) -> String {
        self.address_translator.name()
    }

    /// Translates a server-advertised endpoint into the host to connect to,
    /// applying the miss mode. The advertised TLS name is always kept.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::TranslationMiss`] on a strict miss.
    pub fn translate_endpoint(&self, advertised: &Endpoint) -> Result<Host> {
        crate::discovery::translate_noting(
            &*self.address_translator,
            self.translation_on_miss,
            advertised,
            self.translation_misses.as_ref(),
        )
    }

    /// The current seed list.
    pub fn seeds(&self) -> Vec<Host> {
        self.seeds.load().to_vec()
    }

    /// Replaces the seed list, giving each seed its default TLS name when
    /// TLS is on.
    pub(crate) fn set_seeds(&self, mut seeds: Vec<Host>) {
        Self::default_tls_names(&self.client_policy.load(), &mut seeds);
        self.seeds.store(Arc::new(seeds));
    }

    /// The address `key` (`name:port`) last validated on.
    pub(crate) fn valid_address(&self, key: &str) -> Option<String> {
        lock(&self.valid_addresses).get(key).cloned()
    }

    /// Records the address a host validated on.
    pub(crate) fn remember_valid_address(&self, key: String, address: String) {
        lock(&self.valid_addresses).insert(key, address);
    }

    /// Moves each node that has failed [`tend_rules::MOVE_FAILED_TENDS`] tends running
    /// to another address of the hostname it was reached through, when one
    /// answers as the same node. Returns whether any node moved.
    ///
    /// A hostname with several addresses (a `PrivateLink` endpoint, a
    /// round-robin name) keeps resolving when the address a node is on stops
    /// answering. The node is pinned to that address, so without this it
    /// fails until it is removed, and comes back only by rediscovery. The
    /// move is bounded so that it costs an ordinary cluster nothing: one
    /// address a tend for each node, the connect and the validation together
    /// within half the tend interval (less when the connect timeout is
    /// shorter), and only an address that answers with the node's own name
    /// and collides with no other node. The node at the new address takes
    /// the old one's place in this same tend, so the cluster never holds two
    /// nodes of one name. Mirrors the Java client's `Node.refreshAddress`.
    async fn refresh_addresses(self: &Arc<Self>, nodes: &[Arc<Node>]) -> bool {
        let policy = self.client_policy();
        let limit = policy
            .connect_timeout()
            .min(Duration::from_millis(u64::from(policy.tend_interval) / 2));

        let attempts = nodes
            .iter()
            .filter(|node| tend_rules::should_move(node.is_active(), node.failed_tends()))
            .map(|node| self.move_node(node, limit));
        let moves: Vec<(Arc<Node>, Arc<Node>)> = futures::future::join_all(attempts)
            .await
            .into_iter()
            .flatten()
            .collect();

        let mut moved = false;
        for (old, new) in moves {
            // Checked against the cluster as the earlier moves of this tend
            // left it: two nodes must not move onto one address.
            let taken = self.nodes().iter().any(|other| {
                other.name() != new.name()
                    && other.is_active()
                    && other.failures() == 0
                    && same_address(&other.host(), &new.host())
            });
            if taken {
                new.close();
                continue;
            }
            info!(
                "Move node {} {} from {} to {}",
                old.name(),
                old.cached_hostname().unwrap_or_default(),
                old.host(),
                new.host()
            );
            // The old node goes first, so no reader of the node list finds
            // two nodes of one name.
            self.remove_nodes_and_aliases(vec![old]);
            let taken = self.add_nodes_and_aliases(&[new]);
            self.name_client_to(&taken).await;
            moved = true;
        }
        moved
    }

    /// One move attempt for `node`: the node validated at the next address
    /// of its hostname, or `None` when there is no other address, the
    /// address does not answer in time, it answers as another node, or
    /// another node is already there.
    async fn move_node(&self, node: &Arc<Node>, limit: Duration) -> Option<(Arc<Node>, Arc<Node>)> {
        let hostname = node.cached_hostname()?.to_string();
        let host = node.host();
        // The lookup is the platform resolver's, outside the bound.
        let addresses: Vec<String> = aerospike_rt::lookup_host(&hostname, host.port)
            .await
            .ok()?
            .into_iter()
            .map(|addr| addr.ip().to_string())
            .collect();
        let address = node.next_move_address(&addresses)?;
        let tls_name = host.tls_name.clone().unwrap_or_default();
        let alias = Host::new_tls(&address, &tls_name, host.port);
        let named = Host::new_tls(&hostname, &tls_name, host.port);

        let mut nv = NodeValidator::new(self.client_policy());
        if let Err(err) = nv.validate_address(self, &named, &alias, limit).await {
            debug!("Address {alias} of {hostname} failed: {err}");
            return None;
        }
        if nv.name != node.name() {
            debug!(
                "Address {alias} of {hostname} is node {}, not node {}",
                nv.name,
                node.name()
            );
            return None;
        }
        let colliding = self.nodes().into_iter().find(|other| {
            other.name() != node.name()
                && other.is_active()
                && other.failures() == 0
                && same_address(&other.host(), &alias)
        });
        if let Some(other) = colliding {
            warn!(
                "{}",
                Error::translation_collision(
                    node.name(),
                    other.name(),
                    &alias,
                    &self.translator_name()
                )
            );
            return None;
        }

        let moved = Arc::new(self.create_node(nv));
        if let Some(advertised) = node.advertised() {
            moved.update_advertised(advertised);
        }
        Some((Arc::clone(node), moved))
    }

    /// Walks the discovered peer list and validates each peer host until one
    /// connects, creating a new `Node` for the first successful host. Split
    /// out from the parser so the network-bound validation step can stay
    /// async.
    ///
    /// Tracks per-source-node "every peer materialized" so the caller can
    /// commit each parsing node's `peers-generation`. If any peer parsed by
    /// node X is unreachable, X's pending generation is invalidated and the
    /// next tend will re-parse and retry.
    ///
    /// A peer without an alternate address (under `use_services_alternate`)
    /// and a peer left with no address of its own (`settle_peer`) are
    /// logged and skipped the same way: no node, and the parsing node's
    /// generation stays pending, so the next tend retries.
    ///
    /// Only a peer's first validation is awaited here. A peer that failed is
    /// retried in the background, a fresh attempt each tend, and joins on the
    /// tend after one validates.
    async fn materialize_peers(self: &Arc<Self>, peers: &Peers) {
        let peers_list = peers.peers_list();
        // Reset the working set; we've taken a copy of what was in there.
        peers.clear_peers();

        // Group duplicate mentions of the same peer node — every existing
        // node typically advertises a newly added one — so each distinct
        // peer is validated exactly once (the sequential loop achieved this
        // via the "already added this tend" check). Host lists are unioned
        // across mentions, and every mention's parsing-node name is kept: if
        // the peer turns out unreachable, each of those nodes' pending
        // peers-generations must be invalidated.
        let mut groups: Vec<(Peer, Vec<String>)> = Vec::new();
        let mut index_by_name: HashMap<String, usize> = HashMap::new();
        for peer in peers_list {
            if let Some(&i) = index_by_name.get(&peer.node_name) {
                let (rep, sources) = &mut groups[i];
                if let Some(src) = peer.from_node_name {
                    if !sources.contains(&src) {
                        sources.push(src);
                    }
                }
                for host in peer.hosts {
                    if !rep.hosts.contains(&host) {
                        rep.hosts.push(host);
                    }
                }
                for host in peer.translated {
                    if !rep.translated.contains(&host) {
                        rep.translated.push(host);
                    }
                }
                rep.alternate_missing |= peer.alternate_missing;
            } else {
                index_by_name.insert(peer.node_name.clone(), groups.len());
                let sources = peer.from_node_name.clone().into_iter().collect();
                groups.push((peer, sources));
            }
        }

        let known: Vec<Arc<Node>> = self.nodes().into_iter().chain(peers.new_nodes()).collect();
        let all_peers: Vec<Peer> = groups.iter().map(|(p, _)| p.clone()).collect();

        // Validate/connect the distinct peers concurrently (Go's `ParDo`
        // over `peers.peers()`). Nothing joins here: what each peer found
        // is settled afterwards, one peer at a time and in the order of the
        // reply, as the collision rule needs.
        let (all_peers, known_before) = (&all_peers, &known);
        let interval = Duration::from_millis(u64::from(self.client_policy.load().tend_interval));
        let materialize_tasks = groups.into_iter().map(|(mut peer, sources)| async move {
            if self.peer_exists(peers, &mut peer).await {
                return None;
            }

            // A peer with no alternate address never becomes a node.
            if peer.alternate_missing {
                // A warning: the cluster goes on with its other nodes. When
                // it leaves none, the caller is given the error itself.
                warn!("{}", Error::alternate_address_missing(&peer.node_name, None));
                for source in &sources {
                    peers.invalidate_pending_generation(source);
                }
                return None;
            }

            // An address another peer or a live node has as well is never
            // connected: only the peer's own addresses are.
            let own: Vec<Host> = peer
                .hosts
                .iter()
                .filter(|host| shared_owner(&peer, host, all_peers, known_before).is_none())
                .cloned()
                .collect();
            if own.is_empty() {
                return Some((peer, sources, Tried::Ahead(None)));
            }

            let retry = self
                .peer_retries
                .next(&peer.node_name, interval, |attempt| {
                    self.retry_peer(own.clone(), attempt);
                });
            let found = match retry {
                Retry::First => {
                    let found = self.validate_peer(&own, Some(peers), false).await;
                    if found.is_none() {
                        self.peer_retries.failed(&peer.node_name);
                    }
                    found.map(Box::new)
                }
                // A result for an address the peer no longer advertises is
                // dropped; the peer starts over on the next tend.
                Retry::Found(found) => Some(found).filter(|found| own.contains(&found.0)),
                Retry::Pending => None,
            };
            Some((peer, sources, Tried::Ahead(found)))
        });
        let connected: Vec<(Peer, Vec<String>, Tried)> =
            futures::future::join_all(materialize_tasks)
                .await
                .into_iter()
                .flatten()
                .collect();

        // After connecting: an address that is the socket of a node already
        // here, or that answers as one, is not the peer's. The nodes this
        // pass adds count as it goes.
        let mut known: Vec<Arc<Node>> =
            self.nodes().into_iter().chain(peers.new_nodes()).collect();
        for (peer, sources, ahead) in connected {
            let settled = self
                .settle_peer(&peer, all_peers, &known, ahead, peers, false)
                .await;
            // If the peer joined on none of its hosts, invalidate every
            // parsing node's pending generation so none of them commit at
            // the end of the tend. The peer will be re-parsed next tend.
            let Some((host, nv)) = settled else {
                for source in &sources {
                    peers.invalidate_pending_generation(source);
                }
                continue;
            };

            if peer.node_name != nv.name {
                warn!(
                    "Peer node `{}` is different than actual node `{}` for host `{}`",
                    peer.node_name, nv.name, host
                );
            }

            let node = Arc::new(self.create_node(nv));
            node.update_advertised(peer.advertised.clone());
            peers.add_node(node.name().to_string(), node.clone());
            if let Some(ref replace_node) = peer.replace_node {
                if !peers.contains_node_to_remove(replace_node) {
                    peers.add_node_to_remove(replace_node.clone());
                }
            }
            known.push(node);
        }
    }

    /// Walks the addresses of one peer in order, as Java's
    /// `Node.refreshPeers` does, and returns the one the peer joins on.
    ///
    /// An address another node has as well is skipped and the next one is
    /// tried: before connecting when a peer of the same reply or a live
    /// node has the same host and port, after connecting when the address
    /// answers under the name of a node the client knows. An address that
    /// is the socket of another live node stops the peer: two names on one
    /// socket, and the addresses after it are not tried. The peer is
    /// reported as a collision only when it stopped, or when every one of
    /// its addresses is shared.
    async fn settle_peer(
        &self,
        peer: &Peer,
        all_peers: &[Peer],
        known: &[Arc<Node>],
        ahead: Tried,
        peers: &Peers,
        seeding: bool,
    ) -> Option<Found> {
        let translator = self.translator_name();
        let mut shared = SharedAddresses::default();
        let mut ahead = match ahead {
            Tried::Nothing => None,
            Tried::Ahead(found) => Some(found),
        };
        let mut joined = None;
        for (i, host) in peer.hosts.iter().enumerate() {
            if let Some(owner) = shared_owner(peer, host, all_peers, known) {
                let (level, line) = skip_line(peer, host, &owner, &translator);
                log::log!(level, "{line}");
                shared.add(host, owner);
                continue;
            }

            let nv = match ahead.take() {
                // Validated ahead, and this is the address that answered:
                // the ones after it are validated here.
                Some(Some(found)) if found.0 == *host => found.1,
                // Validated ahead, and this address failed or none answered.
                found @ Some(_) => {
                    ahead = found;
                    continue;
                }
                None => {
                    let one = std::slice::from_ref(host);
                    match self.validate_peer(one, Some(peers), seeding).await {
                        Some((_, nv)) => nv,
                        None => continue,
                    }
                }
            };

            if let Some(owner) = socket_owner(&peer.node_name, &nv.address, known) {
                shared.stop(host, owner, &peer.hosts[i + 1..]);
                break;
            }
            if let Some(owner) = known_name(&peer.node_name, &nv.name, all_peers, known) {
                let (level, line) = skip_line(peer, host, &owner, &translator);
                log::log!(level, "{line}");
                shared.add(host, owner);
                continue;
            }
            joined = Some((host.clone(), nv));
            break;
        }

        if let Some(collision) = shared.collision(peer, &translator) {
            warn!("{collision}");
        }
        joined
    }

    /// Validates `hosts` in order until one answers. In the tend and in the
    /// seed pass, `peers` skips a host another peer already failed on and
    /// records each failure; the seed pass (`seeding`) also keeps the error
    /// for the caller of a construction that fails. Only a validation the
    /// tend waits on is bounded by the tend interval: a background retry
    /// has no `peers`.
    async fn validate_peer(
        &self,
        hosts: &[Host],
        peers: Option<&Peers>,
        seeding: bool,
    ) -> Option<Found> {
        let in_tend = peers.is_some() && !seeding;
        for host in hosts {
            if peers.is_some_and(|peers| peers.has_failed(host)) {
                continue;
            }
            let mut nv = NodeValidator::new(self.client_policy());
            match nv.validate_node(self, host, in_tend).await {
                Ok(()) => return Some((host.clone(), nv)),
                Err(err) => {
                    if seeding {
                        self.record_seed_error(host.clone(), &err);
                    }
                    if let Some(peers) = peers {
                        peers.fail(host.clone());
                    }
                    self.incr_node_invalid();
                    if matches!(err.kind(), ErrorKind::AlternateAddressMissing) {
                        if seeding {
                            warn!("Add node {host} failed: {err}");
                        } else {
                            warn!("Add peer node `{host}` failed: {err}");
                        }
                    } else if seeding {
                        log_error_chain!(err, "Seeding peer host {} failed", host);
                    } else {
                        warn!("Add peer node `{host}` failed: `{err}`");
                    }
                }
            }
        }
        None
    }

    /// Starts one background attempt at `hosts`, waking the tend thread when
    /// it validates so the peer joins without waiting out the tend interval.
    fn retry_peer(self: &Arc<Self>, hosts: Vec<Host>, attempt: Attempt) {
        let cluster = self.clone();
        drop(aerospike_rt::spawn(async move {
            if attempt.run(cluster.validate_peer(&hosts, None, false)).await {
                cluster.wake_tend().await;
            }
        }));
    }

    /// Asks the tend thread for an early tend. A full channel already holds
    /// a wake, and a closed one means the cluster is closing.
    async fn wake_tend(&self) {
        let _ = self.tend_channel.lock().await.try_send(());
    }

    /// Checks if a peer represents an already-known node.
    ///
    /// Following logic:
    /// - If node found by name and healthy (or localhost), increment reference count.
    /// - If node has failures, verify host addresses match before reusing.
    /// - If a peer host is a hostname, resolve it via DNS and compare each
    ///   resolved IP against the existing node's address. Cache the
    ///   hostname on the node on success.
    /// - If host mismatch on a failing node, mark as `replace_node`.
    /// - Also check if already added during this tend cycle.
    async fn peer_exists(&self, peers: &Peers, peer: &mut Peer) -> bool {
        // Check 1: Find by node name in current cluster nodes.
        if let Ok(node) = self.get_node_by_name(&peer.node_name) {
            // Mirrors Java's `findPeerNode`:
            //   `node.failures <= 0 || node.address.isLoopbackAddress()`.
            // A node bound to localhost is not replaced by a peer reachable
            // via a different address over a stale failure or two, so we
            // treat it as "still us" and skip the host-match scan.
            if node.failures() == 0 || node_address_is_loopback(&node) {
                // Node is healthy (or localhost) — no need to update IP.
                node.increment_reference_count();
                return true;
            }

            // Node has failures — check if any peer host points at the
            // same address. Direct name match is cheap and covers the
            // common case; the hostname the node was reached through, or
            // matched to on an earlier tend, is the next; DNS resolution is
            // the fallback. A node on a hostname is moved to another address
            // of the name by `refresh_addresses` only, so a peer that
            // advertises that name is the node itself, wherever the name
            // points now.
            let node_host = node.host();
            for host in &peer.hosts {
                if host.port != node_host.port {
                    continue;
                }

                if host.name == node_host.name
                    || node.cached_hostname().is_some_and(|cached| cached == host.name)
                {
                    node.increment_reference_count();
                    return true;
                }

                if let Ok(addrs) = aerospike_rt::lookup_host(host.name.as_str(), host.port).await {
                    if addrs
                        .iter()
                        .any(|addr| addr.ip().to_string() == node_host.name || addr.ip().is_loopback())
                    {
                        // Cache for next tend so we don't pay the
                        // resolution cost again.
                        node.cache_hostname(host.name.clone());
                        node.increment_reference_count();
                        return true;
                    }
                }
            }

            // Host mismatch on a failing node — this peer should replace it.
            peer.replace_node = Some(node);
        }

        // Check 2: Already added during this tend cycle.
        if let Some(node) = peers.node_by_name(&peer.node_name) {
            node.increment_reference_count();
            peer.replace_node = None;
            return true;
        }

        false
    }

    /// Tends until the cluster has converged on a fully formed, stable
    /// partition table — or until it demonstrably stops converging.
    ///
    /// Convergence is driven by *progress*, never by a wall clock. How long
    /// initial stabilization takes is a property of the cluster, not of any
    /// policy value: every tend is gated by real network round-trips, and on a
    /// security-enabled cluster every node additionally costs a `LOGIN`
    /// handshake whose server-side password hashing is deliberately slow. A
    /// fixed deadline large enough for a big secured cluster is meaningless
    /// for a small one, and one small enough to fail fast truncates the big
    /// one mid-convergence and hands back an unroutable client.
    ///
    /// So convergence is *proved* where it can be and *inferred* otherwise:
    ///
    /// - A healthy cluster finishes in a single tend. The tend that seeds the
    ///   nodes also fetches their partition maps, and
    ///   [`partition_map_complete`](Self::partition_map_complete) then shows
    ///   directly that every partition has an owner — which also proves no
    ///   data-bearing node is missing, since a node's partitions are only ever
    ///   claimed by that node itself.
    /// - Otherwise there is nothing left to prove, so we watch
    ///   [`ConvergenceState`] instead: while it keeps changing the cluster is
    ///   still converging and we keep tending. Two identical views in a row
    ///   mean it has settled as far as it is going to. This is the path a
    ///   degraded cluster takes — a strong-consistency namespace with
    ///   unavailable partitions can never complete its table, and must not
    ///   block construction forever on that account.
    ///
    /// Termination without a deadline still holds, because every tend performs
    /// a bounded amount of I/O (each info call is bounded by
    /// [`timeout`](field@crate::ClientPolicy::timeout) and each connect by
    /// [`connect_timeout`](field@crate::ClientPolicy::connect_timeout)), so
    /// bounding the number of tends bounds the wait. Two counters do that:
    /// `STABILIZATION_NO_PROGRESS_LIMIT` for a cluster that is reachable but
    /// settles without ever producing a partition table, and
    /// `STABILIZATION_MAX_TENDS` for one whose view never settles at all.
    ///
    /// Returning here does not by itself mean success — it means "converged
    /// or stopped converging". [`Cluster::new`] fails afterwards, under
    /// [`fail_if_not_connected`](field@crate::ClientPolicy::fail_if_not_connected),
    /// only when no node produced a partition map at all; a node that has
    /// not reported its own map yet (one that joined the cluster moments
    /// ago) is picked up by later tends.
    async fn wait_till_stabilized(cluster: Arc<Cluster>) -> Result<()> {
        let sleep_between_tend = Duration::from_millis(1);

        let handle = aerospike_rt::spawn(async move {
            let started = Instant::now();
            let mut previous: Option<ConvergenceState> = None;
            let mut wait = Stabilization::default();

            loop {
                if let Err(err) = cluster.tend().await {
                    log_error_chain!(err, "Error during initial cluster tend");
                }

                let state = cluster.convergence_state();
                let view = TendView {
                    // The cluster view is self-consistent, every known node
                    // has reported a partition map, and that map covers
                    // every partition. There is nothing left to converge
                    // toward, so no second tend is needed to *infer*
                    // stability from an unchanged view: completeness shows
                    // it directly. A healthy cluster ends here on the very
                    // first tend, because the tend that seeds the nodes also
                    // fetches their partition maps.
                    converged: cluster.node_set_agrees()
                        && cluster.partition_map_ready()
                        && cluster.partition_map_complete(),
                    // Two identical views in a row: the node set has
                    // settled, so nothing more is going to arrive on its own.
                    unchanged: previous.as_ref() == Some(&state),
                    no_nodes: state.node_names.is_empty(),
                    map_ready: cluster.partition_map_ready(),
                };
                let outcome = wait.after_tend(view);
                let tends = wait.tends;
                match outcome {
                    None => {}
                    Some(Stabilized::Converged) => debug!(
                        "Cluster converged after {tends} tend(s) in {:?}: {} node(s), {} namespace(s) fully mapped",
                        started.elapsed(),
                        state.node_names.len(),
                        cluster.partition_map.load().len(),
                    ),
                    // Nothing reachable: there is no cluster view to
                    // converge toward, and retrying only delays the per-seed
                    // error report. `fail_if_not_connected` decides what
                    // happens next.
                    Some(Stabilized::NoNodes) => {
                        debug!("Initial stabilization: no reachable nodes after {tends} tend(s)");
                    }
                    // The view has stopped changing short of a complete
                    // table, so waiting longer will not change it. Routable,
                    // but worth saying out loud: some keys may have no owner.
                    Some(Stabilized::Settled) => debug!(
                        "Cluster stabilized after {tends} tend(s) in {:?}: {} node(s), {} namespace(s) mapped, {} partition(s) without a master",
                        started.elapsed(),
                        state.node_names.len(),
                        state.namespaces,
                        cluster.unowned_partitions(),
                    ),
                    // `Cluster::new` reports what this leaves behind.
                    Some(Stabilized::Stalled) => debug!(
                        "Cluster stopped converging after {tends} tend(s) in {:?}: {} of {} node(s) reported partition data, {} namespace(s) mapped (stalled)",
                        started.elapsed(),
                        state.nodes_with_map,
                        state.node_names.len(),
                        state.namespaces,
                    ),
                    Some(Stabilized::GaveUp) => warn!(
                        "Giving up on initial cluster stabilization after {tends} tend(s) in {:?}: the cluster view keeps changing without ever producing a complete partition table",
                        started.elapsed(),
                    ),
                }
                if outcome.is_some() {
                    return;
                }
                previous = Some(state);

                aerospike_rt::sleep(sleep_between_tend).await;
            }
        });

        #[cfg(all(feature = "rt-tokio", not(feature = "rt-async-std")))]
        return handle.await.map_err(|err| {
            Error::invalid_argument(format!("Error during initial cluster tend: {err:?}"))
        });
        #[cfg(all(feature = "rt-async-std", not(feature = "rt-tokio")))]
        return {
            handle.await;
            Ok(())
        };
    }

    /// The cluster name the client was **configured** to validate against
    /// (`ClientPolicy::cluster_name`). `None` unless the user set one. For the
    /// name the servers actually report, see
    /// [`server_cluster_name`](Self::server_cluster_name).
    pub fn cluster_name(&self) -> Option<String> {
        self.client_policy().cluster_name
    }

    /// The cluster name **reported by the servers** on the last tend, or
    /// `None` when no active node reports one (no name configured on the
    /// server, or no node yet). Discovered unconditionally, so it is
    /// available without setting `ClientPolicy::cluster_name`; use it to
    /// select per-cluster settings, and fall back to a default block when it
    /// is `None`. Validation behaviour is unchanged and still opt-in.
    pub fn server_cluster_name(&self) -> Option<String> {
        self.nodes().iter().find_map(|node| node.cluster_name())
    }

    pub fn client_policy(&self) -> ClientPolicy {
        (*self.client_policy.load().clone()).clone()
    }

    /// Append only those hosts that aren't already in the seed list.
    /// Used after cluster stabilization to promote discovered nodes to
    /// fallback seeds without creating duplicates on repeated calls.
    pub fn merge_seeds(&self, new_seeds: &[Host]) {
        let mut seeds = self.seeds.load().to_vec();
        let mut changed = false;
        for host in new_seeds {
            if !seeds.iter().any(|s| s == host) {
                seeds.push(host.clone());
                changed = true;
            }
        }
        if changed {
            self.seeds.store(Arc::new(seeds));
        }
    }

    pub async fn update_rack_ids(&self, node: &Arc<Node>) -> Result<()> {
        const RACK_IDS: &str = "rack-ids";
        let admin_policy = AdminPolicy {
            timeout: self.client_policy.load().timeout,
        };
        // Same tend-connection reuse as `update_partitions`.
        let info_map = node
            .tend_info(&admin_policy, &[RACK_IDS, node::REBALANCE_GENERATION])
            .await?;

        // Reject explicit "rack-ids not supported" replies. The server
        // returns the literal string "ERROR..." (or an empty value) when the
        // feature is disabled, even though `rack_ids` is configured on the
        // client policy. Letting it pass would silently strip the rack table.
        match info_map.get(RACK_IDS) {
            Some(buf) if !buf.is_empty() && !buf.to_uppercase().starts_with("ERROR") => {
                node.parse_rack(buf.as_str())?;
            }
            _ => {
                return Err(Error::bad_response(
                    "ClientPolicy.rack_ids is set, but the server does not support this feature."
                        .to_string(),
                ));
            }
        }

        // We re-update the rebalance generation right now (in case its changed since it was last polled)
        node.update_rebalance_generation(&info_map)?;

        Ok(())
    }

    fn record_seed_error(&self, host: Host, err: &Error) {
        if let Ok(mut errs) = self.last_seed_errors.lock() {
            errs.push((host, err.clone()));
        }
    }

    /// Java's `Peers.clusterInitError`: when the seed pass left exactly one
    /// node and at least one host it tried could not be reached, the client
    /// would start on a seed whose peers it has no route to (a seed reached
    /// through an endpoint that does not front its peers). With
    /// `fail_if_not_connected` that is an error naming every unreachable
    /// host, not a one-node cluster.
    fn peers_not_reachable(&self) -> Option<Error> {
        if self.nodes().len() != 1 {
            return None;
        }
        let errs = self
            .last_seed_errors
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default();
        if errs.is_empty() {
            return None;
        }
        let hosts: Vec<String> = errs
            .iter()
            .map(|(host, _)| format!("{} {}", host.name, host.port))
            .collect();
        Some(Error::connection(format!(
            "Peers not reachable: {}",
            hosts.join(", ")
        )))
    }

    /// The error `Cluster::new` fails with when no seed connected: the
    /// per-seed errors recorded during the most recent `seed_nodes` call in
    /// one connection error, or a generic message when nothing was recorded
    /// (e.g. the seed list was empty). A seed with no alternate address, or
    /// with no translation for its own address under a strict miss mode, is
    /// reported as that error itself, as in Java (`isSeedRejected`).
    fn init_error(&self) -> Error {
        let errs = self
            .last_seed_errors
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default();

        if let Some((_, err)) = errs.iter().find(|(_, e)| seed_rejected(e)) {
            return err.clone();
        }

        if errs.is_empty() {
            return Error::connection(
                "Failed to connect to host(s). The network connection(s) \
                 to cluster nodes may have timed out, or the cluster may \
                 be in a state of flux.",
            );
        }

        let mut sb = String::with_capacity(64 + errs.len() * 80);
        let _ = writeln!(sb, "Failed to connect to [{}] host(s):", errs.len());
        for (host, err) in &errs {
            let _ = writeln!(sb, "  {host} {err}");
        }
        Error::connection(sb)
    }

    pub async fn seed_nodes(&self) -> bool {
        let seed_array = self.seeds.load();

        info!("Seeding the cluster. Seeds count: {}", seed_array.len());

        // Mirrors Java `addSeedAndPeers`: on a full reseed we must drop any
        // alias rows that survived from the previous, now-empty cluster
        // view. Otherwise an old IP can keep mapping to a stale node and
        // distort `peer_exists` lookups in this and future tends.
        //
        // Only on a full reseed. A `seed_only_cluster` short of a seed
        // seeds again on every tend with its other seeds still in the list:
        // their aliases stay, since the list refuses the node validated
        // for a seed it already holds and nothing would write them back.
        if self.nodes().is_empty() {
            self.in_turn("the aliases");
            self.aliases.store(Arc::new(HashMap::new()));
        }

        // Reset the error log for this attempt so `Cluster::new` only sees
        // failures from the most recent seed pass.
        if let Ok(mut errs) = self.last_seed_errors.lock() {
            errs.clear();
        }

        let mut list: Vec<Arc<Node>> = vec![];
        // Fallback retention: a seed whose `peers-…` response is empty
        // might be a new or recovering single-node cluster; keep the
        // already-validated `Node` aside in case no other seed yields a
        // populated peer list. Mirrors Java `NodeValidator.fallback` plus
        // `Cluster.seedNode`'s post-loop `addSeedAndPeers(nv.fallback, …)`.
        let mut fallback: Option<Arc<Node>> = None;

        let seed_only = self.client_policy().seed_only_cluster;
        // The seeds a `seed_only_cluster` holds already: read after the
        // aliases of an empty list were dropped above.
        let held = self.aliases.load();

        for seed in seed_array.iter() {
            // A `seed_only_cluster` seeds on every tend while it is short of
            // a seed. The seeds it holds are not validated again: that would
            // open a connection to each on every tend, for a node the list
            // then refuses. A seed counts as held when its address names an
            // active node. A seed given by hostname is not found here (the
            // aliases are addresses) and is validated as before.
            if seed_only && held.get(seed).is_some_and(|node| node.is_active()) {
                continue;
            }

            let mut seed_node_validator = NodeValidator::new_for_seed(self.client_policy());
            if let Err(err) = seed_node_validator.validate_node(self, seed, false).await {
                self.record_seed_error(seed.clone(), &err);
                if seed_rejected(&err) {
                    warn!("Seed {seed} failed: {err}");
                } else {
                    log_error_chain!(err, "Failed to validate seed host: {}", seed);
                }
                continue;
            }

            // Construct the seed Node up front — Java's
            // `validatePeers → Node.refreshPeers` flow needs a Node so it
            // can issue `peers-…` over its own pool.
            let seed_node = Arc::new(self.create_node(seed_node_validator));

            // Under `seed_only_cluster` peer discovery is the very
            // thing the option disables. Add the seed Node and move on
            // without ever calling `refresh_peers` on it — the seed is
            // also not eligible to be used as a "fallback" since the
            // notion of fallback only matters when peer harvesting was
            // attempted but came back empty.
            if seed_only {
                if !self.find_node_name(&list, seed_node.name()) {
                    list.push(seed_node);
                }
                continue;
            }

            // Pull the rich peer list (`peers-{tls,clear}-{std,alt}`):
            // node names + per-peer multi-host fallback. Use a throwaway
            // `Peers` so any pending generation produced here doesn't bleed
            // into the next tend cycle's accounting.
            let harvest = Peers::new(16, 16);
            harvest.reset_refresh_count();
            if let Err(err) = seed_node.refresh_peers(self, &harvest).await {
                self.record_seed_error(seed.clone(), &err);
                log_error_chain!(err, "Seed peer fetch failed: {}", seed);
                seed_node.close();
                continue;
            }

            // Empty peer list → single-node cluster or recovering node;
            // hold the seed aside as a fallback.
            if harvest.peer_count() == 0 {
                if fallback.is_none() {
                    debug!("Seed {seed} has no peers; retaining as fallback");
                    fallback = Some(seed_node);
                } else {
                    debug!("Discarding additional peerless seed {seed}");
                    seed_node.close();
                }
                continue;
            }

            // Real peer list arrived — abandon the previously retained
            // fallback (only one needs to be alive at a time).
            if let Some(prev) = fallback.take() {
                debug!("Dropping fallback seed in favor of {seed}");
                prev.close();
            }

            // Add the seed itself as a real cluster node.
            if !self.find_node_name(&list, seed_node.name()) {
                list.push(seed_node);
            }

            // Materialize each peer once, as Java's `Node.refreshPeers`
            // does: its addresses are tried in order until one is its own,
            // skipping hosts already proven unreachable in this seed pass
            // (Java's `peers.hasFailed(host)` short-circuit).
            let all_peers = harvest.peers_list();
            for peer in &all_peers {
                if self.find_node_name(&list, &peer.node_name) {
                    continue;
                }

                if peer.alternate_missing {
                    // A warning: the cluster goes on with its other nodes.
                    // When it leaves none, the caller is given the error
                    // itself.
                    warn!("{}", Error::alternate_address_missing(&peer.node_name, None));
                    if let Some(ref source) = peer.from_node_name {
                        harvest.invalidate_pending_generation(source);
                    }
                    continue;
                }

                let settled = self
                    .settle_peer(peer, &all_peers, &list, Tried::Nothing, &harvest, true)
                    .await;
                let Some((host, peer_nv)) = settled else {
                    // A peer that joins on none of its hosts invalidates its
                    // parsing source's pending generation, mirroring Java's
                    // `peersValidated = false` rule. We'll re-parse this
                    // node's peers next tend and retry.
                    if let Some(ref source) = peer.from_node_name {
                        harvest.invalidate_pending_generation(source);
                    }
                    debug!("Peer {} joined on none of its advertised hosts", peer.node_name);
                    continue;
                };

                if peer.node_name != peer_nv.name {
                    warn!(
                        "Peer node `{}` is different than actual node `{}` for host `{}`",
                        peer.node_name, peer_nv.name, host
                    );
                }

                let node = Arc::new(self.create_node(peer_nv));
                node.update_advertised(peer.advertised.clone());
                list.push(node);
            }

            // Commit the seed's `peers-generation` if every peer it parsed
            // was successfully materialized. Mirrors Java's
            // `peersGeneration = parser.generation` inside `Node.refreshPeers`
            // — without this the next tend would re-fetch every seed's
            // peer list because the stored generation would still be `-1`.
            // The new nodes only live in `list` at this point (they haven't
            // been published to `self.nodes()` yet), so look them up there.
            for (name, generation) in harvest.take_pending_generations() {
                if let Some(node) = list.iter().find(|n| n.name() == name) {
                    node.commit_peers_generation(generation);
                }
            }
        }

        // No seed yielded peers; install the fallback as the cluster's
        // single node so the client can still make progress.
        if list.is_empty() {
            if let Some(node) = fallback.take() {
                info!("Using fallback seed node: {}", node.name());
                list.push(node);
            }
        } else if let Some(prev) = fallback.take() {
            // We accumulated a real peer list along the way; the retained
            // fallback is no longer needed.
            prev.close();
        }

        // The aliases are written here, with the nodes and for the nodes the
        // list takes: one written as a node was validated would outlive a
        // node dropped later in this pass, or one the list refuses.
        let taken = self.add_nodes_and_aliases(&list);
        self.name_client_to(&taken).await;
        !list.is_empty()
    }

    fn find_node_name(&self, list: &[Arc<Node>], name: &str) -> bool {
        list.iter().any(|node| node.name() == name)
    }

    fn create_node(&self, nv: NodeValidator) -> Node {
        // Shape the node's metrics with the current metrics policy and enable
        // collection immediately if the cluster already has metrics on (so
        // nodes discovered after `enable_metrics` still record).
        let metrics = Arc::new(NodeMetrics::new((*self.metrics_policy()).clone()));
        if self.metrics_enabled() {
            metrics.set_enabled(true);
        }
        // Shares the cluster's login: nothing is hashed here, and a password change reaches it.
        Node::with_password_hash(
            self.client_policy(),
            Arc::new(nv),
            metrics,
            self.opening_connections.clone(),
            self.buffer_pool.clone(),
            self.hashed_pass.clone(),
        )
    }

    /// Names the client to the nodes the list has just taken. A node that
    /// was made and then dropped, as a second find of a node or as one the
    /// list refused, is not told.
    async fn name_client_to(&self, nodes: &[Arc<Node>]) {
        futures::future::join_all(nodes.iter().map(|node| node.send_user_agent_id())).await;
    }

    // ---- Metrics API ----

    /// Returns the active metrics policy.
    pub fn metrics_policy(&self) -> Arc<MetricsPolicy> {
        self.metrics_policy.load().clone()
    }

    /// Returns whether periodic metrics collection is enabled.
    pub fn metrics_enabled(&self) -> bool {
        self.metrics_enabled.load(Ordering::Relaxed)
    }

    /// Enables metrics collection, (re)shaping every node's histograms to the
    /// given policy.
    pub fn enable_metrics(&self, policy: MetricsPolicy) {
        // The lock of the retained metrics is held from the store of the
        // policy to the last node: a reader of the metrics drains the nodes
        // under the same lock, so it sees them all of the old policy or all
        // of the new one, and a node that joins takes its policy under it.
        let mut metrics = lock(&self.metrics);

        // A unit change invalidates every latency sample already accumulated,
        // here as well as in the nodes' live histograms.
        let unit_changed = self.metrics_policy().latency_unit != policy.latency_unit;
        self.metrics_policy.store(Arc::new(policy.clone()));
        self.metrics_enabled.store(true, Ordering::Relaxed);

        // Reshape retained per-host snapshots.
        for snapshot in metrics.values_mut() {
            let mut reshaped = NodeMetricsSnapshot::new(policy.clone());
            reshaped.aggregate(snapshot);
            if unit_changed {
                // Counters and byte sizes carry over; times do not.
                reshaped.reset_time_histograms();
            }
            *snapshot = reshaped;
        }

        for node in &self.nodes() {
            node.metrics().reshape(&policy);
            node.metrics().set_enabled(true);
        }
    }

    /// Disables metrics collection.
    pub fn disable_metrics(&self) {
        // As `enable_metrics`: one change at a time.
        let _metrics = lock(&self.metrics);
        self.metrics_enabled.store(false, Ordering::Relaxed);
        for node in &self.nodes() {
            node.metrics().set_enabled(false);
        }
    }

    // ---- Dynamic configuration ----

    /// Overlays the cluster's current dynamic `read`-section config (if any) onto a
    /// user-supplied policy. Returns the original borrowed when dynamic config is
    /// off or absent (zero cost); an owned, merged copy otherwise.
    #[cfg_attr(not(feature = "dynamic-config"), allow(clippy::missing_const_for_fn))]
    pub(crate) fn resolve_read<'a>(&self, policy: &'a ReadPolicy) -> Cow<'a, ReadPolicy> {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().read.clone() {
                let mut owned = policy.clone();
                cfg.merge_into(&mut owned);
                return Cow::Owned(owned);
            }
        }
        Cow::Borrowed(policy)
    }

    /// As [`resolve_read`](Self::resolve_read) for the `write` section.
    #[cfg_attr(not(feature = "dynamic-config"), allow(clippy::missing_const_for_fn))]
    pub(crate) fn resolve_write<'a>(&self, policy: &'a WritePolicy) -> Cow<'a, WritePolicy> {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().write.clone() {
                let mut owned = policy.clone();
                cfg.merge_into(&mut owned);
                return Cow::Owned(owned);
            }
        }
        Cow::Borrowed(policy)
    }

    /// As [`resolve_read`](Self::resolve_read) for the `query` section.
    #[cfg_attr(not(feature = "dynamic-config"), allow(clippy::missing_const_for_fn))]
    pub(crate) fn resolve_query<'a>(&self, policy: &'a QueryPolicy) -> Cow<'a, QueryPolicy> {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().query.clone() {
                let mut owned = policy.clone();
                cfg.merge_into(&mut owned);
                return Cow::Owned(owned);
            }
        }
        Cow::Borrowed(policy)
    }

    /// As [`resolve_read`](Self::resolve_read) for the `batch` section.
    #[cfg_attr(not(feature = "dynamic-config"), allow(clippy::missing_const_for_fn))]
    pub(crate) fn resolve_batch<'a>(&self, policy: &'a BatchPolicy) -> Cow<'a, BatchPolicy> {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().batch.clone() {
                let mut owned = policy.clone();
                cfg.merge_into(&mut owned);
                return Cow::Owned(owned);
            }
        }
        Cow::Borrowed(policy)
    }

    /// As [`resolve_read`](Self::resolve_read) for the `txn_verify` section.
    #[cfg_attr(not(feature = "dynamic-config"), allow(clippy::missing_const_for_fn))]
    pub(crate) fn resolve_txn_verify<'a>(
        &self,
        policy: &'a TxnVerifyPolicy,
    ) -> Cow<'a, TxnVerifyPolicy> {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().txn_verify.clone() {
                let mut owned = policy.clone();
                cfg.merge_into(&mut owned);
                return Cow::Owned(owned);
            }
        }
        Cow::Borrowed(policy)
    }

    /// As [`resolve_read`](Self::resolve_read) for the `txn_roll` section.
    #[cfg_attr(not(feature = "dynamic-config"), allow(clippy::missing_const_for_fn))]
    pub(crate) fn resolve_txn_roll<'a>(&self, policy: &'a TxnRollPolicy) -> Cow<'a, TxnRollPolicy> {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().txn_roll.clone() {
                let mut owned = policy.clone();
                cfg.merge_into(&mut owned);
                return Cow::Owned(owned);
            }
        }
        Cow::Borrowed(policy)
    }

    // ---- Per-record batch sub-policy overlays (mirrors Go's batch_read /
    // batch_write / batch_delete / batch_udf sections) ----
    //
    // These overlay the matching dynamic section onto the *effective* per-record
    // policy used by the single-key batch path; the wire (multi-key) path is
    // handled by `patch_batch_wire`. No-ops when the feature/config is absent.

    /// Overlays the `batch_read` section onto a batch read's effective read policy.
    #[cfg_attr(
        not(feature = "dynamic-config"),
        allow(
            unused_variables,
            clippy::missing_const_for_fn,
            clippy::needless_pass_by_ref_mut
        )
    )]
    pub(crate) fn apply_batch_read(&self, policy: &mut ReadPolicy) {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().batch_read.clone() {
                // Only the per-record read fields apply to a single read; the
                // batch wire flags (allow_inline/…) are parent-batch concerns.
                cfg.read.merge_into(policy);
            }
        }
    }

    /// Overlays the `batch_write` section onto a batch write's effective write policy.
    #[cfg_attr(
        not(feature = "dynamic-config"),
        allow(
            unused_variables,
            clippy::missing_const_for_fn,
            clippy::needless_pass_by_ref_mut
        )
    )]
    pub(crate) fn apply_batch_write(&self, policy: &mut WritePolicy) {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = dc.dynamic().batch_write.clone() {
                cfg.merge_into(policy);
            }
        }
    }

    /// Overlays the `batch_delete` section's `send_key`/`durable_delete` onto a
    /// batch delete's effective write policy.
    #[cfg_attr(
        not(feature = "dynamic-config"),
        allow(
            unused_variables,
            clippy::missing_const_for_fn,
            clippy::needless_pass_by_ref_mut
        )
    )]
    pub(crate) fn apply_batch_delete(&self, policy: &mut WritePolicy) {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = &dc.dynamic().batch_delete {
                if let Some(send_key) = cfg.send_key {
                    policy.send_key = send_key;
                }
                if let Some(durable) = cfg.durable_delete {
                    policy.durable_delete = durable;
                }
            }
        }
    }

    /// Overlays the `batch_udf` section's `send_key`/`durable_delete` onto a
    /// batch UDF's effective write policy.
    #[cfg_attr(
        not(feature = "dynamic-config"),
        allow(
            unused_variables,
            clippy::missing_const_for_fn,
            clippy::needless_pass_by_ref_mut
        )
    )]
    pub(crate) fn apply_batch_udf(&self, policy: &mut WritePolicy) {
        #[cfg(feature = "dynamic-config")]
        if let Some(dc) = self.dyn_config.get() {
            if let Some(cfg) = &dc.dynamic().batch_udf {
                if let Some(send_key) = cfg.send_key {
                    policy.send_key = send_key;
                }
                if let Some(durable) = cfg.durable_delete {
                    policy.durable_delete = durable;
                }
            }
        }
    }

    /// Patches the multi-key (wire) batch path in place: per-record `send_key`/
    /// `durable_delete` flags onto each write/delete/UDF op's sub-policy, and the
    /// `batch_read` read modes onto the shared parent base policy (writes ignore
    /// read modes, so this only affects reads). Per-section timeouts are
    /// command-level here and come from the already-resolved parent `batch`
    /// section. No-op when the feature/config is absent.
    #[cfg_attr(
        not(feature = "dynamic-config"),
        allow(
            unused_variables,
            clippy::missing_const_for_fn,
            clippy::needless_pass_by_ref_mut
        )
    )]
    pub(crate) fn patch_batch_wire(
        &self,
        parent: &mut BatchPolicy,
        ops: &mut [(crate::batch::BatchOperation, usize)],
    ) {
        #[cfg(feature = "dynamic-config")]
        {
            use crate::batch::BatchOp;
            let Some(dc) = self.dyn_config.get() else {
                return;
            };
            let dynamic = dc.dynamic();

            if let Some(read_cfg) = &dynamic.batch_read {
                if let Some(base) = &read_cfg.read.base_policy {
                    if let Some(mode) = base.read_mode_ap {
                        parent.base_policy.read_mode_ap = mode;
                    }
                    if let Some(mode) = base.read_mode_sc {
                        parent.base_policy.read_mode_sc = mode;
                    }
                }
                // Batch-command wire flags live on the parent policy; the Go
                // client applies these from the `batch_read` section.
                if let Some(v) = read_cfg.allow_inline {
                    parent.allow_inline = v;
                }
                if let Some(v) = read_cfg.allow_inline_ssd {
                    parent.allow_inline_ssd = v;
                }
                if let Some(v) = read_cfg.respond_all_keys {
                    parent.respond_all_keys = v;
                }
            }

            for (op, _) in ops.iter_mut() {
                match &mut op.kind {
                    BatchOp::Write { policy, .. } => {
                        if let Some(cfg) = &dynamic.batch_write {
                            if let Some(send_key) = cfg.send_key {
                                policy.send_key = send_key;
                            }
                            if let Some(durable) = cfg.durable_delete {
                                policy.durable_delete = durable;
                            }
                        }
                    }
                    BatchOp::Delete { policy } => {
                        if let Some(cfg) = dynamic.batch_delete.clone() {
                            cfg.merge_into(policy);
                        }
                    }
                    BatchOp::Udf { policy, .. } => {
                        if let Some(cfg) = dynamic.batch_udf.clone() {
                            cfg.merge_into(policy);
                        }
                    }
                    // Reads carry no wire-patchable sub-policy here; txn
                    // verify/roll never flow through the public batch wire path.
                    BatchOp::Read { .. } | BatchOp::TxnVerify { .. } | BatchOp::TxnRoll { .. } => {}
                }
            }
        }
    }

    /// Merges the `static.client` section of `doc` into `policy`, the
    /// discovery and translation keys included: the whole section is
    /// validated first, so an invalid setting leaves the policy untouched.
    /// Called before the cluster is built, so that the file's seed provider
    /// and translator shape the first connection.
    #[cfg(feature = "dynamic-config")]
    pub(crate) fn merge_static_config(policy: &mut ClientPolicy, doc: &ConfigDocument) -> Result<()> {
        let Some(static_config) = doc.static_config.as_ref() else {
            return Ok(());
        };
        // Every key is checked before any factory runs, so a file with an
        // invalid setting anywhere builds nothing.
        let resolved = match static_config.client_discovery.as_ref() {
            Some(discovery) => {
                discovery.resolve(policy, false)?;
                Some(discovery.resolve(policy, true)?)
            }
            None => None,
        };
        if let Some(client_cfg) = static_config.client.clone() {
            client_cfg.merge_static_into(policy);
        }
        if let Some(resolved) = resolved {
            resolved.apply(policy);
        }
        Ok(())
    }

    /// Creates a [`DynConfig`] from `provider`, applies `initial` (the
    /// document read before the cluster was built, whose static section is
    /// already in the policy) or else performs the initial load + apply,
    /// stores it, and spawns the watcher task. Called during client
    /// construction, before the client is returned.
    #[cfg(feature = "dynamic-config")]
    pub(crate) async fn attach_dyn_config(
        self: &Arc<Self>,
        provider: Arc<dyn ConfigProvider>,
        initial: Option<ConfigDocument>,
    ) {
        let dyn_config = Arc::new(DynConfig::new(provider));
        match initial {
            Some(doc) => {
                dyn_config.mark_initialized();
                self.apply_config_doc(&dyn_config, doc);
            }
            None => match dyn_config.provider().load().await {
                Ok(Some(doc)) => self.apply_config_doc(&dyn_config, doc),
                Ok(None) => {}
                Err(err) => {
                    log_error_chain!(err, "Error loading initial dynamic configuration");
                }
            },
        }
        // OnceLock: set once at construction; ignore the (impossible) re-set.
        let _ = self.dyn_config.set(dyn_config);
        let handle = aerospike_rt::spawn(Cluster::config_watch_thread(Arc::downgrade(self)));
        *lock(&self.config_watch_task) = Some(handle);
    }

    /// Applies a freshly-loaded config document: the `static` section once (on the
    /// first apply), the dynamic `client`/`metrics` sections every time, and stores
    /// the whole dynamic section for per-command [`resolve_read`](Self::resolve_read)
    /// & friends.
    ///
    /// The discovery and translation keys of `static.client` are validated
    /// on every load, as the other clients do: an invalid setting makes the
    /// whole document invalid, which is logged and the last good
    /// configuration kept. They are applied only with the document read
    /// before the cluster was built (see
    /// [`merge_static_config`](Self::merge_static_config)); afterwards the
    /// running cluster keeps the provider and translator it was constructed
    /// with, and a change takes effect for a new client instance.
    #[cfg(feature = "dynamic-config")]
    fn apply_config_doc(&self, dyn_config: &DynConfig, doc: ConfigDocument) {
        if let Some(discovery) = doc
            .static_config
            .as_ref()
            .and_then(|s| s.client_discovery.as_ref())
        {
            if let Err(err) = discovery.resolve(&self.client_policy.load(), false) {
                warn!("Dynamic configuration failed: {err}. Keeping the current configuration");
                return;
            }
        }

        let first_apply = !dyn_config.mark_initialized();

        if first_apply {
            if let Some(client_cfg) = doc.static_config.as_ref().and_then(|s| s.client.clone()) {
                let mut cp = (*self.client_policy.load().clone()).clone();
                client_cfg.merge_static_into(&mut cp);
                self.client_policy.store(Arc::new(cp));
            }
            if doc
                .static_config
                .as_ref()
                .and_then(|s| s.client_discovery.as_ref())
                .is_some_and(|d| d.discovery.is_some() || d.translation.is_some())
            {
                info!(
                    "static.client.discovery and static.client.translation are applied at client \
                     construction only; the running cluster keeps the seed provider and address \
                     translator it was built with"
                );
            }
        }

        match doc.dynamic {
            Some(dynamic) => {
                if let Some(client_cfg) = dynamic.client.clone() {
                    let mut cp = (*self.client_policy.load().clone()).clone();
                    client_cfg.merge_into(&mut cp);
                    self.client_policy.store(Arc::new(cp));
                }
                if let Some(metrics) = dynamic.metrics.clone() {
                    self.apply_metrics_config(&metrics);
                }
                dyn_config.store_dynamic(dynamic);
            }
            None => dyn_config.store_dynamic(DynamicConfig::default()),
        }
    }

    /// Applies the `dynamic.metrics` section: toggles collection via the existing
    /// metrics API and folds the `extended.operational` block (its `enabled`
    /// flag and latency-histogram overrides) plus any custom labels into the
    /// policy.
    #[cfg(feature = "dynamic-config")]
    fn apply_metrics_config(&self, metrics: &crate::config::MetricsConfig) {
        // Builds the next metrics policy from the current one.
        let next_policy = || {
            let mut policy = (*self.metrics_policy()).clone();
            if let Some(operational) = metrics
                .extended
                .as_ref()
                .and_then(|ext| ext.operational.as_ref())
            {
                operational.policy.clone().merge_into(&mut policy);
                if let Some(on) = operational.enabled {
                    policy.operational = on;
                }
            }
            if let Some(labels) = &metrics.labels {
                // The cross-client schema models labels as a single flat map;
                // `Labels` holds a list of entries (empty maps are dropped).
                policy.labels = crate::metrics::Labels::with_pairs(vec![labels.clone()]);
            }
            policy
        };
        match metrics.enabled {
            Some(false) => self.disable_metrics(),
            Some(true) => self.enable_metrics(next_policy()),
            // No explicit toggle: refine the policy only if already enabled.
            None if self.metrics_enabled() => self.enable_metrics(next_policy()),
            None => {}
        }
    }

    /// Background task: periodically reloads config from the provider and applies
    /// changes until the cluster is closed. Interval comes from
    /// `static.client.config_interval` (minimum 1s).
    #[cfg(feature = "dynamic-config")]
    async fn config_watch_thread(weak: Weak<Cluster>) {
        let Some(dyn_config) = weak.upgrade().and_then(|c| c.dyn_config.get().cloned()) else {
            return;
        };
        debug!("Starting dynamic-config watch task...");
        // The cluster is held only while a document is applied: a client
        // that is dropped without `close` ends this task too.
        loop {
            let Some(interval_ms) = weak
                .upgrade()
                .filter(|c| !c.closed.load(Ordering::Relaxed))
                .map(|c| u64::from(c.client_policy.load().config_interval.max(1000)))
            else {
                break;
            };
            aerospike_rt::sleep(Duration::from_millis(interval_ms)).await;
            let loaded = dyn_config.provider().load().await;
            let Some(cluster) = weak.upgrade().filter(|c| !c.closed.load(Ordering::Relaxed))
            else {
                break;
            };
            match loaded {
                Ok(Some(doc)) => cluster.apply_config_doc(&dyn_config, doc),
                Ok(None) => {}
                Err(err) => {
                    log_error_chain!(err, "Error reloading dynamic configuration");
                }
            }
        }
        debug!("Stopping dynamic-config watch task.");
    }

    /// Records a command that exhausted its retry budget.
    pub fn incr_max_retries_exceeded(&self) {
        if self.metrics_enabled() {
            self.max_retries_exceeded_count
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records a command that exceeded its total timeout.
    pub fn incr_total_timeout_exceeded(&self) {
        if self.metrics_enabled() {
            self.total_timeout_exceeded_count
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records a peer host that failed node validation during tend (Tier 0:
    /// gated on collection being enabled only, never sampled).
    fn incr_node_invalid(&self) {
        if self.metrics_enabled() {
            self.nodes_invalid_count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Drains each node's live metrics and merges them into the per-host
    /// accumulator.
    fn aggregate_node_metrics(&self, nodes: &[Arc<Node>]) {
        let mut metrics = lock(&self.metrics);
        for node in nodes {
            let host = node.host().to_string();
            let drained = node.metrics().get_and_reset();
            match metrics.get_mut(&host) {
                Some(existing) => existing.aggregate(&drained),
                None => {
                    metrics.insert(host, drained);
                }
            }
        }
    }

    /// Aggregates and returns a clone of the per-host statistics, stamping each
    /// active node's connection-pool gauges (open / in-use / in-pool /
    /// recovering) from a live pool walk.
    ///
    /// Deliberately not gated on `metrics_enabled()`: the pool walk is the
    /// spec's always-available part of the pull API (`metrics.md` §5.5.3), so
    /// a snapshot taken while collection is off still carries current gauges
    /// alongside frozen counters.
    pub fn metrics_copy(&self) -> HashMap<String, NodeMetricsSnapshot> {
        let nodes = self.nodes();
        self.aggregate_node_metrics(&nodes);

        // Live gauges per active node: pool walk + the circuit-breaker
        // window's current error count.
        let mut gauges_by_host: HashMap<String, (PoolGauges, u64)> = HashMap::new();
        for node in &nodes {
            gauges_by_host.insert(
                node.host().to_string(),
                (node.pool_gauges(), node.error_rate_count() as u64),
            );
        }

        let metrics = lock(&self.metrics);
        let mut res = HashMap::with_capacity(metrics.len());
        for (host, snapshot) in metrics.iter() {
            let mut copy = snapshot.clone();
            // Active nodes report their current state; removed hosts 0.
            let (pool, error_rate) = gauges_by_host.get(host).copied().unwrap_or_default();
            copy.set_pool_gauges(pool);
            copy.set_error_rate(error_rate);
            res.insert(host.clone(), copy);
        }
        res
    }

    /// Value of the invalid-peer counter (failed node validations during tend).
    pub fn nodes_invalid_count(&self) -> u64 {
        self.nodes_invalid_count.load(Ordering::Relaxed)
    }

    /// Value of the max-retries-exceeded counter.
    pub fn max_retries_exceeded_count(&self) -> u64 {
        self.max_retries_exceeded_count.load(Ordering::Relaxed)
    }

    /// Value of the total-timeout-exceeded counter.
    pub fn total_timeout_exceeded_count(&self) -> u64 {
        self.total_timeout_exceeded_count.load(Ordering::Relaxed)
    }

    /// Builds the per-node reserved labels (`node`, `host`, `cluster`,
    /// `app_id`) merged with the user-provided labels.
    pub fn node_labels(&self) -> Labels {
        let policy = self.metrics_policy();
        let user_labels = &policy.labels;
        let client_policy = self.client_policy();
        // The `cluster` label prefers the configured name and otherwise uses
        // the one the servers report, so an unvalidated cluster is still
        // labelled (metrics.md §4.1: "from the server, or from explicit
        // client config").
        let cluster_name = client_policy
            .cluster_name
            .or_else(|| self.server_cluster_name())
            .unwrap_or_default();
        let app_id = client_policy.application_id.unwrap_or_default();

        let mut labels = Labels::new();
        for node in &self.nodes() {
            let mut entries: HashMap<String, String> = HashMap::new();
            for label_map in user_labels.entries() {
                for (k, v) in label_map {
                    entries.insert(k.clone(), v.clone());
                }
            }
            entries.insert("node".to_string(), node.name().to_string());
            entries.insert("host".to_string(), node.host().to_string());
            entries.insert("cluster".to_string(), cluster_name.clone());
            entries.insert("app_id".to_string(), app_id.clone());
            labels.push(entries);
        }
        labels
    }

    /// Identifies nodes that should be removed from the cluster.
    ///
    /// Following logic:
    /// - Inactive nodes are always removed.
    /// - Single-node clusters: remove after 5 consecutive failures if all peer
    ///   refreshes also failed (refreshCount == 0).
    /// - Multi-node clusters: remove if referenceCount == 0 (not referenced by
    ///   any peer) AND either failing or not in partition map.
    async fn find_nodes_to_remove(&self, peers: &Peers) {
        let refresh_count = peers.refresh_count();
        let nodes = self.nodes();

        for node in &nodes {
            let remove = match tend_rules::removal(
                node.is_active(),
                node.failures(),
                node.reference_count(),
                nodes.len(),
                refresh_count,
            ) {
                Removal::Keep => false,
                Removal::Remove => true,
                // Alive but not referenced: drop it only if it is also not
                // mapped to any partition.
                Removal::RemoveUnlessOwner => !self.find_node_in_partition_map(node.clone()),
                // Not responding: drop it once its hostname has no other
                // address left to move it to.
                Removal::RemoveUnlessMovable => !node.has_move_candidate().await,
            };
            if remove && !peers.contains_node_to_remove(node) {
                peers.add_node_to_remove(node.clone());
            }
        }
    }

    fn add_nodes_and_aliases(&self, friend_list: &[Arc<Node>]) -> Vec<Arc<Node>> {
        // Aliases and the count go to the nodes the list took, not to the
        // ones offered: an alias of a node the list refused would name a
        // node outside the list and keep it alive there.
        let added = self.add_nodes(friend_list);
        for node in &added {
            self.add_aliases(node.clone());
        }
        // A node is given the metrics policy of the moment it is made, and
        // the policy can change before the node is in the list, where a
        // change finds it. It takes the policy of now, under the lock a
        // change holds.
        let metrics = lock(&self.metrics);
        let enabled = self.metrics_enabled();
        let policy = self.metrics_policy();
        for node in &added {
            node.metrics().reshape(&policy);
            node.metrics().set_enabled(enabled);
            if enabled {
                node.metrics().incr_node_added();
            }
        }
        drop(metrics);
        added
    }

    fn remove_nodes_and_aliases(&self, mut nodes_to_remove: Vec<Arc<Node>>) {
        for node in &nodes_to_remove {
            debug!("Removing alias for node {node}");
            for alias in node.aliases() {
                self.remove_alias(&alias, node);
            }
        }
        // Close the node and its idle connections first (each counted as a
        // node-removed close), THEN record the removal and drain the node's
        // final metrics into the per-host accumulator so they survive the
        // node going away (the map keeps removed-host entries, reported with
        // zero open connections). Connections still on loan are closed later
        // by the pool's own teardown and are not observed here.
        for node in &mut nodes_to_remove {
            debug!("Closing node {node}");
            node.close();
        }
        if self.metrics_enabled() {
            for node in &nodes_to_remove {
                node.metrics().incr_node_removed();
            }
            self.aggregate_node_metrics(&nodes_to_remove);
        }
        self.remove_nodes(&nodes_to_remove);
        self.scrub_partition_map(&nodes_to_remove);
    }

    /// Takes the removed nodes out of the partition map: each slot one of
    /// them owned has no owner until another node claims it.
    ///
    /// A slot left pointing at a removed node would do no harm to routing,
    /// which skips a node that is not active. It is scrubbed for what else
    /// reads the map. A slot with a node in it counts as owned, so
    /// [`partition_map_complete`](Self::partition_map_complete), which lets
    /// `Client::new` return early, would call a map complete while some of
    /// its partitions can be routed nowhere. And the map would keep the node
    /// alive for as long as no other node claims its slots, which for a
    /// strong-consistency namespace with unavailable partitions is until the
    /// node comes back.
    ///
    /// The slot keeps its regime, so a claim older than the one scrubbed
    /// still does not take it. The map is copied only when a removed node
    /// owns a slot; a removal is rare, and the copy is the one a tend makes
    /// whenever a partition generation changes. Nodes are compared by
    /// identity, not by name: a node moved to another address is removed and
    /// added under one name in the same tend.
    fn scrub_partition_map(&self, removed: &[Arc<Node>]) {
        let is_removed = |owner: &Option<Arc<Node>>| {
            owner
                .as_ref()
                .is_some_and(|owner| removed.iter().any(|node| Arc::ptr_eq(node, owner)))
        };
        let current = self.partition_map.load();
        if !current
            .values()
            .any(|partitions| partitions.nodes.iter().any(|(_, owner)| is_removed(owner)))
        {
            return;
        }
        let mut scrubbed = (**current).clone();
        for partitions in scrubbed.values_mut() {
            for (_, owner) in &mut partitions.nodes {
                if is_removed(owner) {
                    *owner = None;
                }
            }
        }
        self.in_turn("the partition map");
        self.partition_map.store(Arc::new(scrubbed));
    }

    /// Removes `host` as an alias of `node`. An alias that another node has
    /// taken over since (a server restarted under a new node id on the same
    /// address) is that node's and stays.
    fn remove_alias(&self, host: &Host, node: &Arc<Node>) {
        let mut aliases = self.aliases();
        if aliases.get(host).is_some_and(|owner| Arc::ptr_eq(owner, node)) {
            aliases.remove(host);
            self.in_turn("the aliases");
            self.aliases.store(Arc::new(aliases));
        }
    }

    fn add_aliases(&self, node: Arc<Node>) {
        let mut aliases = self.aliases();
        for alias in node.aliases() {
            aliases.insert(alias, node.clone());
        }
        self.in_turn("the aliases");
        self.aliases.store(Arc::new(aliases));
    }

    fn find_node_in_partition_map(&self, filter: Arc<Node>) -> bool {
        let filter = Some(filter);
        let partitions = self.partition_map.load();
        (*partitions)
            .values()
            .any(|map| map.nodes.iter().any(|(_, node)| *node == filter))
    }

    /// Adds the nodes the list takes and returns them: not one whose name
    /// the list already has, and none at all once a `seed_only_cluster` has
    /// its seeds.
    fn add_nodes(&self, friend_list: &[Arc<Node>]) -> Vec<Arc<Node>> {
        let mut added = Vec::new();
        if friend_list.is_empty() {
            return added;
        }

        let mut nodes = self.nodes();

        // `seed_only_cluster` cap: once all seeds have been validated
        // and added, refuse to grow the cluster view further. Mirrors
        // Go's `addNodes` short-circuit `SeedOnlyCluster && GetSeedCount() == len(nodes)`.
        // Checked for each node, not once for the call: a call that offers
        // more nodes than there is room for takes only the first of them.
        let cap = self
            .client_policy()
            .seed_only_cluster
            .then(|| self.seeds.load().len());

        // Dedup by name — `add_nodes` runs twice in normal flow (init
        // seed pass and tend's add-nodes-and-aliases) so a same-name
        // append must be a no-op. Mirrors Go's `findNodeName` guard
        // inside `Cluster.addNodes`.
        for node in friend_list {
            if cap.is_some_and(|cap| nodes.len() >= cap) {
                break;
            }
            if !nodes.iter().any(|n| n.name() == node.name()) {
                nodes.push(node.clone());
                added.push(node.clone());
            }
        }
        self.set_nodes(nodes);
        added
    }

    fn remove_nodes(&self, nodes_to_remove: &[Arc<Node>]) {
        if nodes_to_remove.is_empty() {
            return;
        }

        let nodes = self.nodes();
        let mut node_array: Vec<Arc<Node>> = vec![];

        for node in &nodes {
            if !nodes_to_remove.contains(node) {
                node_array.push(node.clone());
            }
        }
        self.set_nodes(node_array);
    }

    pub fn is_connected(&self) -> bool {
        let nodes = self.nodes();
        let closed = self.closed.load(Ordering::Relaxed);
        !nodes.is_empty() && !closed
    }

    /// Returns whether the cluster is *routable*: the partition table is
    /// fully formed, so a key can be mapped to a node.
    ///
    /// This is strictly stronger than [`is_connected`](Self::is_connected),
    /// which only reports that nodes are known. A client can have live nodes
    /// and still be unable to route a single command, because routing reads
    /// the partition map, and a node exists in the cluster view from the
    /// moment it is validated — before its map has been fetched.
    /// [`Cluster::new`] waits for this (see
    /// [`wait_till_stabilized`](Self::wait_till_stabilized)), but returns a
    /// client without it when the view stops changing first: a node that
    /// joined the cluster moments ago owns nothing until it reports its map.
    ///
    /// Requires that at least one node is known, that the partition map has
    /// at least one namespace, and that every known node has parsed a
    /// partition map at least once.
    /// The full-range plan of `namespace` built from exactly this snapshot,
    /// if one is kept and every node in it is still active.
    pub(crate) fn full_range_plan(
        &self,
        snapshot: &Arc<PartitionTable>,
        namespace: &str,
    ) -> Option<Arc<FullRangePlan>> {
        let plans = self.full_range_plans.read();
        let plans = plans.as_ref()?;
        if !Arc::ptr_eq(&plans.snapshot, snapshot) {
            return None;
        }
        let plan = plans.by_namespace.get(namespace)?;
        plan.iter()
            .all(|(node, _)| node.is_active())
            .then(|| Arc::clone(plan))
    }

    /// Keeps the full-range plan of `namespace` for this snapshot, dropping
    /// the plans of any earlier one.
    pub(crate) fn keep_full_range_plan(
        &self,
        snapshot: &Arc<PartitionTable>,
        namespace: &str,
        plan: FullRangePlan,
    ) {
        let mut plans = self.full_range_plans.write();
        match plans.as_mut() {
            Some(kept) if Arc::ptr_eq(&kept.snapshot, snapshot) => {
                kept.by_namespace.insert(namespace.to_owned(), Arc::new(plan));
            }
            _ => {
                *plans = Some(FullRangePlans {
                    snapshot: Arc::clone(snapshot),
                    by_namespace: HashMap::from([(namespace.to_owned(), Arc::new(plan))]),
                });
            }
        }
    }

    pub fn partition_map_ready(&self) -> bool {
        let nodes = self.nodes();
        !nodes.is_empty()
            && !self.partition_map.load().is_empty()
            && nodes.iter().all(|n| n.partition_generation() != -1)
    }

    /// Number of partitions, across every mapped namespace, that have no
    /// known master — that is, partitions no command can be routed to.
    ///
    /// Only the master row counts. Replica rows may legitimately be
    /// short-handed (a namespace with replication factor 2 on a single-node
    /// cluster has no prole anywhere), and every routing mode falls back to
    /// the master, so an unowned *master* slot is the only kind that makes a
    /// key unroutable.
    fn unowned_partitions(&self) -> usize {
        self.partition_map
            .load()
            .values()
            .map(|partitions| {
                partitions.nodes.get(..node::PARTITIONS).map_or(
                    // Row shorter than a full partition set: nothing in the
                    // missing tail can be routed either.
                    node::PARTITIONS,
                    |masters| masters.iter().filter(|(_, n)| n.is_none()).count(),
                )
            })
            .sum()
    }

    /// Returns whether the partition table is *complete*: every partition of
    /// every mapped namespace has a known master.
    ///
    /// Stronger than [`partition_map_ready`](Self::partition_map_ready), and
    /// notably stronger than any argument from stability, because a complete
    /// table also proves the client is not missing a node that matters. Each
    /// node claims only the partitions it owns itself, so a partition owned by
    /// an undiscovered node is claimed by nobody and stays unowned here.
    /// Completeness therefore implies we have heard from every node holding
    /// data — no separate "did we find everyone" check is needed to trust
    /// routing.
    ///
    /// The converse does not hold: an incomplete table is not necessarily a
    /// transient state to be waited out. A strong-consistency namespace with
    /// unavailable partitions never reaches completeness, which is why this is
    /// used to *finish* stabilization early rather than to gate it.
    pub fn partition_map_complete(&self) -> bool {
        !self.nodes().is_empty()
            && !self.partition_map.load().is_empty()
            && self.unowned_partitions() == 0
    }

    /// Returns whether the cluster view is self-consistent: every node that
    /// has told us how many peers it has agrees with us about how many nodes
    /// the cluster has.
    ///
    /// Nodes that have not yet refreshed their peers list are skipped — their
    /// peer count is not "zero peers", it is "not asked yet", distinguished by
    /// a peers generation still at its initial `-1`. At least one node must
    /// have reported, otherwise there is nothing to agree with.
    fn node_set_agrees(&self) -> bool {
        let nodes = self.nodes();
        tend_rules::view_agrees(
            nodes
                .iter()
                .map(|node| (node.peers_generation(), node.peers_count())),
            nodes.len(),
        )
    }

    /// Snapshot of the parts of the cluster view whose *stability* means
    /// initial convergence has finished. Compared between tends by
    /// [`wait_till_stabilized`](Self::wait_till_stabilized).
    fn convergence_state(&self) -> ConvergenceState {
        let nodes = self.nodes();
        let mut node_names: Vec<String> = nodes.iter().map(|n| n.name().to_string()).collect();
        node_names.sort_unstable();
        ConvergenceState {
            nodes_with_map: nodes
                .iter()
                .filter(|n| n.partition_generation() != -1)
                .count(),
            node_names,
            namespaces: self.partition_map.load().len(),
        }
    }

    /// Returns whether `namespace` is configured for strong consistency on the
    /// cluster.
    ///
    /// Reads from the in-memory partition map, which the tend loop refreshes
    /// from the `replicas` info command. The map records SC mode per namespace
    /// as `regime != 0`, so this is a synchronous lookup with no network I/O.
    ///
    /// - `Some(true)` — the namespace is an SC namespace.
    /// - `Some(false)` — the namespace is AP.
    /// - `None` — the namespace is not present in the partition map (unknown
    ///   namespace, or partition map not yet populated for this cluster).
    pub fn is_strong_consistency(&self, namespace: &str) -> Option<bool> {
        let map = self.partition_map.load();
        map.get(namespace).map(|p| p.sc_mode)
    }

    pub fn aliases(&self) -> HashMap<Host, Arc<Node>> {
        (*self.aliases.load().clone()).clone()
    }

    pub fn nodes(&self) -> Vec<Arc<Node>> {
        self.nodes.load().nodes.clone()
    }

    /// Whether every known node supports VECTOR.
    pub(crate) fn all_nodes_support_vector(&self) -> bool {
        self.nodes.load().all_nodes_support_vector
    }

    fn set_nodes(&self, new_nodes: Vec<Arc<Node>>) {
        let all_nodes_support_vector = new_nodes
            .iter()
            .all(|node| node.version().supports_vector());
        self.in_turn("the node list");
        self.nodes.store(Arc::new(NodeSnapshot {
            nodes: new_nodes,
            all_nodes_support_vector,
        }));
    }

    pub fn get_random_node(&self) -> Result<Arc<Node>> {
        // Borrowed, not `self.nodes()`: that clones the whole vector, and a
        // `Replica::Random` scan asks once per partition.
        let snapshot = self.nodes.load();
        let node_array = &snapshot.nodes;
        let count = node_array.len();

        // One draw of the shared counter says where to start, and the walk
        // from there asks each node once. A draw for each try let another
        // caller's draw in between land on the same closed node every time.
        let draw = self.node_index.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        partition::first_usable(partition::start_of(draw, count), count, |place| {
            node_array[place].is_active()
        })
        .map(|place| Arc::clone(&node_array[place]))
        .ok_or_else(|| Error::connection("No active node"))
    }

    pub fn get_node_by_name(&self, node_name: &str) -> Result<Arc<Node>> {
        let node_array = self.nodes();

        for node in &node_array {
            if node.name() == node_name {
                return Ok(node.clone());
            }
        }

        Err(Error::invalid_node(format!(
            "Requested node `{node_name}` not found."
        )))
    }

    /// The password hash the cluster logs in with, `None` when its login has no hash.
    pub(crate) fn hashed_pass(&self) -> Option<String> {
        self.hashed_pass.get()
    }

    /// What a connection of the cluster logs in with now.
    pub(crate) fn login(&self) -> Option<crate::net::Login> {
        self.hashed_pass.login()
    }

    /// As [`password_changed`](Self::password_changed), with a hash made
    /// here.
    #[cfg(test)]
    pub(crate) fn update_password(&self, user: &str, password: &str) -> Result<()> {
        let hash = crate::commands::admin_command::AdminCommand::hash_password(password)?;
        self.password_changed(user, password, hash);
        Ok(())
    }

    /// Takes the new password of a user, if the user is the client's own.
    /// `hash` is the hash of `password` that was sent to the server: it is
    /// not made a second time.
    pub(crate) fn password_changed(&self, user: &str, password: &str, hash: String) {
        let auth_mode = { &self.client_policy.load().auth_mode };
        match auth_mode {
            crate::AuthMode::Internal(u, _)
            | crate::AuthMode::External(u, _)
            | crate::AuthMode::ExternalInsecure(u, _)
                if u == user =>
            {
                // The nodes and their queues share this login: their next
                // connections use the new password.
                self.hashed_pass.take(password, hash);
            }
            _ => (),
        }
    }

    pub async fn close(&self) -> Result<()> {
        // One close at a time. A close that finds another at work waits for
        // it here, so that it too returns when nothing of this client runs.
        let _closing = self.closing.lock().await;

        // Mark closed first so any in-flight tend cycle bails early.
        if !self.closed.swap(true, Ordering::SeqCst) {
            // The tend task closes the seed provider and the translator as
            // it exits; a cluster that never started one closes them here.
            if lock(&self.tend_task).is_none() {
                self.seed_refresher.close().await;
                self.peer_retries.stop().await;
                self.close_translator();
            }

            // Actually close the tend channel: locking the Mutex and dropping
            // the *guard* only releases the lock — it doesn't drop the Sender,
            // which is what tend_thread's `try_recv` watches via TryRecvError::
            // Closed. Use Sender::close_channel() to signal closure. The tend
            // thread itself clears `nodes` and `aliases` as its last act before
            // exiting (see `tend_thread`), preserving the single-writer
            // invariant on those fields.
            self.tend_channel.lock().await.close_channel();

            // The watcher only polls, so cancel it outright.
            #[cfg(feature = "dynamic-config")]
            if let Some(handle) = lock(&self.config_watch_task).take() {
                aerospike_rt::abort(handle);
            }
        }

        // The tend task does the node and alias cleanup as its last act:
        // wait for it, so that nothing of this client is still running when
        // `close()` returns. The task is put back when this call is dropped
        // while it waits, for the next `close` to wait for.
        let mut tend = TendToEnd {
            place: &self.tend_task,
            task: lock(&self.tend_task).take(),
        };
        if let Some(task) = tend.task.as_mut() {
            // Tokio hands back a `Result` (a panicked tend task was already
            // logged by the task itself); async-std hands back `()`.
            #[cfg(feature = "rt-tokio")]
            let _ = task.await;
            #[cfg(feature = "rt-async-std")]
            task.await;
            tend.task = None;
        }
        Ok(())
    }
}

/// The tend task while a `close` waits for its end. Dropped before that,
/// it goes back to where it was taken from.
struct TendToEnd<'a> {
    place: &'a std::sync::Mutex<Option<aerospike_rt::task::JoinHandle<()>>>,
    task: Option<aerospike_rt::task::JoinHandle<()>>,
}

impl Drop for TendToEnd<'_> {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            *lock(self.place) = Some(task);
        }
    }
}

/// The tend's bookkeeping of nodes, aliases and the partition map, on a
/// cluster that never connects: the nodes are test nodes and the steps are
/// called as the tend calls them.
#[cfg(test)]
// A reply's rows are given as a slice of ranges, often of one row.
#[allow(clippy::single_range_in_vec_init)]
mod tend_tests {
    use super::*;
    use crate::cluster::partition_tokenizer::PartitionTokenizer;
    use crate::commands::admin_command::AdminCommand;
    use crate::net::Login;
    use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
    use indexmap::IndexMap;

    fn cluster() -> Arc<Cluster> {
        Cluster::new_unconnected(ClientPolicy::default())
    }

    fn node(name: &str, port: u16) -> Arc<Node> {
        Arc::new(Node::test_node_on(name, &Host::new("10.0.0.1", port)))
    }

    fn secured(password: &str) -> ClientPolicy {
        ClientPolicy {
            auth_mode: crate::AuthMode::Internal("worker".into(), password.into()),
            conn_pools_per_node: 4,
            ..ClientPolicy::default()
        }
    }

    fn added_node(cluster: &Cluster, name: &str) -> Node {
        let host = Host::new("10.0.0.1", 3000);
        let policy = cluster.client_policy();
        cluster.create_node(node::test_validator(name, &host, &policy, crate::Version::default()))
    }

    /// One bcrypt hash takes tens of milliseconds on a runtime worker, and a
    /// new node has two tend intervals to become usable: the node and its
    /// four queues take the hash the cluster already has.
    #[test]
    fn adding_a_node_hashes_no_password() {
        let cluster = Cluster::new_unconnected(secured("first"));
        let hashes = || crate::commands::admin_command::PASSWORD_HASHES.with(std::cell::Cell::get);
        let before = hashes();
        let node = added_node(&cluster, "N1");
        assert_eq!(hashes() - before, 0, "passwords hashed to add one node");
        assert_eq!(node.password_hashes(), vec![cluster.hashed_pass(); 5]);
    }

    /// Making a client runs bcrypt once with `Internal`, whose logins send the
    /// hash, and never with the other auth modes (CLIENT-6329). The client then
    /// holds what its logins send: the hash, the password itself, or nothing.
    #[aerospike_macro::test]
    async fn only_an_internal_client_hashes_its_password_when_it_is_made() {
        use crate::AuthMode;

        let hashes = || crate::commands::admin_command::PASSWORD_HASHES.with(std::cell::Cell::get);
        let hash = Login {
            hash: Some(AdminCommand::hash_password("password").unwrap()),
            clear: None,
        };
        let password = Login {
            hash: None,
            clear: Some("password".into()),
        };
        for (auth_mode, hashed, login) in [
            (AuthMode::Internal("ann".into(), "password".into()), 1, Some(hash)),
            (AuthMode::ExternalInsecure("ann".into(), "password".into()), 0, Some(password.clone())),
            // These two are refused without TLS.
            #[cfg(feature = "tls")]
            (AuthMode::External("ann".into(), "password".into()), 0, Some(password)),
            #[cfg(feature = "tls")]
            (AuthMode::Pki, 0, None),
        ] {
            let name = format!("{auth_mode:?}");
            let policy = ClientPolicy {
                auth_mode,
                #[cfg(feature = "tls")]
                tls_policy: Some(crate::policy::TlsPolicy::new(
                    tokio_rustls::rustls::ClientConfig::builder()
                        .with_root_certificates(tokio_rustls::rustls::RootCertStore::empty())
                        .with_no_client_auth(),
                )),
                // With no seed the client opens without a node.
                fail_if_not_connected: false,
                ..ClientPolicy::default()
            };

            let before = hashes();
            let client = crate::Client::new(&policy, &Vec::<Host>::new()).await.unwrap();

            assert_eq!(hashes() - before, hashed, "{name}: bcrypt runs to make the client");
            assert!(client.cluster.login() == login, "{name}: what the client logs in with");
            client.close().await.unwrap();
        }
    }

    /// The command that changes a password has hashed it for the server, and
    /// the cluster takes that hash: none is made to keep it.
    #[test]
    fn a_changed_password_is_kept_with_the_hash_that_was_sent() {
        let cluster = Cluster::new_unconnected(secured("first"));
        let sent = AdminCommand::hash_password("second").unwrap();
        let hashes = || crate::commands::admin_command::PASSWORD_HASHES.with(std::cell::Cell::get);
        let before = hashes();
        cluster.password_changed("worker", "second", sent.clone());
        assert_eq!(hashes() - before, 0, "passwords hashed to keep a changed one");
        assert_eq!(cluster.hashed_pass(), Some(sent));
    }

    /// The policy keeps the password the client was made with. A node added
    /// after the user's password was changed logs in with the new one, on
    /// its tend connection and on every queue.
    #[test]
    fn a_node_added_after_a_password_change_logs_in_with_the_new_password() {
        let cluster = Cluster::new_unconnected(secured("first"));
        cluster.update_password("worker", "second").unwrap();
        let new = AdminCommand::hash_password("second").unwrap();
        assert_eq!(added_node(&cluster, "N1").password_hashes(), vec![Some(new); 5]);
    }

    /// `External` and `ExternalInsecure` log in with the password itself,
    /// which the server passes on to the directory that knows the user.
    /// After the user's password was changed, that is the new one, on the
    /// nodes that were there and on one that is added: the policy keeps the
    /// one the client was made with.
    #[test]
    fn a_changed_password_is_the_one_an_external_login_sends() {
        for auth_mode in [
            crate::AuthMode::External("worker".into(), "first".into()),
            crate::AuthMode::ExternalInsecure("worker".into(), "first".into()),
        ] {
            let name = format!("{auth_mode:?}");
            let clear = |password: &str| {
                Some(Login {
                    hash: None,
                    clear: Some(password.into()),
                })
            };
            let cluster = Cluster::new_unconnected(ClientPolicy { auth_mode, ..secured("first") });
            let there = added_node(&cluster, "N1");
            assert_eq!(cluster.login(), clear("first"), "{name}");

            cluster.update_password("worker", "second").unwrap();
            // Another user's password is not this client's.
            cluster.update_password("someone", "third").unwrap();
            let second = clear("second");
            assert_eq!(cluster.login(), second, "{name}");
            assert_eq!(there.logins(), vec![second.clone(); 5], "{name}");
            assert_eq!(
                added_node(&cluster, "N2").logins(),
                vec![second; 5],
                "{name}"
            );
        }
    }

    /// The server changes a user's own password only when it is given the
    /// one the user has now. After a first change that is the new password,
    /// not the one the client was made with.
    #[test]
    fn a_second_password_change_gives_the_password_of_the_first() {
        let cluster = Cluster::new_unconnected(secured("first"));
        let old = || AdminCommand::old_password_hash(&cluster).unwrap();
        assert_eq!(old(), AdminCommand::hash_password("first").unwrap());
        cluster.update_password("worker", "second").unwrap();
        assert_eq!(old(), AdminCommand::hash_password("second").unwrap());
        // With no user there is no password to give.
        let open = Cluster::new_unconnected(ClientPolicy::default());
        assert_eq!(AdminCommand::old_password_hash(&open).unwrap(), "");
    }

    /// A node that was there before the change opens its later connections
    /// with the new password too: the old one is refused from then on.
    #[test]
    fn a_node_that_was_there_before_a_password_change_logs_in_with_the_new_password() {
        let cluster = Cluster::new_unconnected(secured("first"));
        let node = added_node(&cluster, "N1");
        cluster.update_password("worker", "second").unwrap();
        let new = AdminCommand::hash_password("second").unwrap();
        assert_eq!(node.password_hashes(), vec![Some(new); 5]);
        // Another user's password is not this client's.
        cluster.update_password("someone", "third").unwrap();
        assert_eq!(node.password_hashes(), vec![cluster.hashed_pass(); 5]);
    }

    /// A `replicas` reply for one namespace: a regime, the number of replica
    /// rows it declares, and a bitmap for each row given, every partition in
    /// `owned` set.
    fn replicas_reply(regime: u32, declared: usize, rows: &[std::ops::Range<usize>]) -> PartitionTokenizer {
        let mut reply = format!("test:{regime},{declared}");
        for owned in rows {
            let mut bitmap = vec![0u8; node::PARTITIONS / 8];
            for id in owned.clone() {
                bitmap[id >> 3] |= 0x80 >> (id & 7);
            }
            reply.push(',');
            reply.push_str(&BASE64.encode(&bitmap));
        }
        let mut info = IndexMap::new();
        info.insert(node::PARTITION_GENERATION.to_string(), "1".to_string());
        info.insert("replicas".to_string(), reply);
        PartitionTokenizer::from_info_map(&info).unwrap()
    }

    fn install(cluster: &Cluster, node: &Arc<Node>, reply: &PartitionTokenizer) {
        let mut map = (**cluster.partition_map.load()).clone();
        reply.update_partition(&mut map, node).unwrap();
        cluster.partition_map.store(Arc::new(map));
    }

    /// Every alias names a node of the node list, and every node of the
    /// list is reached by its aliases.
    fn check_aliases(cluster: &Cluster) {
        let nodes = cluster.nodes();
        for (host, node) in cluster.aliases() {
            assert!(
                nodes.iter().any(|n| Arc::ptr_eq(n, &node)),
                "alias {host} names {node}, which is not in the node list"
            );
        }
        let aliases = cluster.aliases();
        for node in &nodes {
            for alias in node.aliases() {
                assert!(
                    aliases.get(&alias).is_some_and(|n| Arc::ptr_eq(n, node)),
                    "node {node} is not reached by its alias {alias}"
                );
            }
        }
    }

    /// A removed node owns nothing: its partitions are unowned until another
    /// node claims them, the map says so, and nothing in the map keeps the
    /// node alive.
    /// The view has one writer at a time: a debug build stops on a write
    /// with no turn held.
    #[cfg(debug_assertions)]
    #[aerospike_macro::test]
    #[should_panic(expected = "the node list written outside a tend")]
    async fn a_write_of_the_view_outside_a_tend_is_caught() {
        let cluster = cluster();
        cluster.add_nodes_and_aliases(&[node("A", 3000)]);
    }

    /// And on a second turn taken while one is held.
    #[cfg(debug_assertions)]
    #[aerospike_macro::test]
    #[should_panic(expected = "two tends run at once")]
    async fn two_tends_at_once_are_caught() {
        let cluster = cluster();
        let _turn = cluster.begin_turn();
        let _second = cluster.begin_turn();
    }

    /// A turn ends when it is dropped, and the next one is taken.
    #[aerospike_macro::test]
    async fn a_turn_ends_when_it_is_dropped() {
        let cluster = cluster();
        drop(cluster.begin_turn());
        assert!(!cluster.tending.load(Ordering::Acquire));
        let _turn = cluster.begin_turn();
        cluster.add_nodes_and_aliases(&[node("A", 3000)]);
        assert_eq!(cluster.nodes().len(), 1);
    }

    #[aerospike_macro::test]
    async fn a_removed_node_is_scrubbed_from_the_partition_map() {
        let cluster = cluster();
        let _turn = cluster.begin_turn();
        let (a, b) = (node("A", 3000), node("B", 3001));
        cluster.add_nodes_and_aliases(&[a.clone(), b.clone()]);
        install(&cluster, &a, &replicas_reply(0, 1, &[0..2048]));
        install(&cluster, &b, &replicas_reply(0, 1, &[2048..4096]));
        assert!(cluster.partition_map_complete());

        cluster.remove_nodes_and_aliases(vec![b.clone()]);

        assert_eq!(cluster.unowned_partitions(), 2048);
        assert!(!cluster.partition_map_complete());
        assert!(!cluster.find_node_in_partition_map(b.clone()));
        assert!(cluster.find_node_in_partition_map(a.clone()));
        assert_eq!(Arc::strong_count(&b), 1, "only this test still holds the node");

        // The regime of a scrubbed slot stays: an older claim does not take it.
        let mut map = (**cluster.partition_map.load()).clone();
        map.get_mut("test").unwrap().nodes[4000].0 = 7;
        cluster.partition_map.store(Arc::new(map));
        cluster.remove_nodes_and_aliases(vec![a]);
        let map = cluster.partition_map.load();
        let slots = &map["test"].nodes;
        assert!(slots.iter().all(|(_, owner)| owner.is_none()));
        assert_eq!(slots[4000].0, 7);
    }

    fn owner(map: &PartitionTable, slot: usize) -> Option<&Arc<Node>> {
        map["test"].nodes[slot].1.as_ref()
    }

    /// A slot goes to the node that claims it at a regime not older than the
    /// one it was taken at, and to no other.
    #[aerospike_macro::test]
    async fn a_slot_changes_hands_only_by_a_claim_of_a_regime_not_older() {
        let (a, b) = (node("A", 3000), node("B", 3001));
        let mut map = PartitionTable::default();
        replicas_reply(5, 1, &[0..4096]).update_partition(&mut map, &a).unwrap();
        a.set_partition_generation(9);

        // An older regime takes nothing, and the owner is not disturbed.
        replicas_reply(4, 1, &[0..4096]).update_partition(&mut map, &b).unwrap();
        assert!((0..4096).all(|slot| Arc::ptr_eq(owner(&map, slot).unwrap(), &a)));
        assert_eq!(a.partition_generation(), 9);

        // The same regime takes what it claims, and nothing else.
        replicas_reply(5, 1, &[100..200]).update_partition(&mut map, &b).unwrap();
        for slot in 0..4096 {
            let expected = if (100..200).contains(&slot) { &b } else { &a };
            assert!(Arc::ptr_eq(owner(&map, slot).unwrap(), expected), "slot {slot}");
        }
        // The node that lost slots is asked for its map again.
        assert_eq!(a.partition_generation(), -1);
        // The node that took them has the generation its reply carried.
        assert_eq!(b.partition_generation(), 1);

        // A node that no longer claims a slot does not empty it: the slot
        // waits for the claim of its new owner.
        replicas_reply(6, 1, &[0..50]).update_partition(&mut map, &a).unwrap();
        assert!(Arc::ptr_eq(owner(&map, 3000).unwrap(), &a));
        assert_eq!(map["test"].nodes[3000].0, 5);
        assert_eq!(map["test"].nodes[10].0, 6);
    }

    /// A reply that fails part-way through leaves the map as it was, entries
    /// of its first namespace included, and commits no generation.
    #[aerospike_macro::test]
    async fn a_reply_that_fails_to_parse_changes_nothing() {
        let (a, b) = (node("A", 3000), node("B", 3001));
        let shared = std::sync::Mutex::new(PartitionTable::default());
        Cluster::merge_partitions(&shared, &replicas_reply(1, 1, &[0..4096]), &a).unwrap();
        a.set_partition_generation(3);

        // A good namespace, then one whose bitmap is cut short.
        let mut bitmap = vec![0xffu8; node::PARTITIONS / 8];
        let good = BASE64.encode(&bitmap);
        bitmap.truncate(100);
        let reply = format!("test:1,1,{good};other:1,1,{}", BASE64.encode(&bitmap));
        let mut info = IndexMap::new();
        info.insert(node::PARTITION_GENERATION.to_string(), "8".to_string());
        info.insert("replicas".to_string(), reply);
        let tokens = PartitionTokenizer::from_info_map(&info).unwrap();

        assert!(Cluster::merge_partitions(&shared, &tokens, &b).is_err());
        let map = shared.lock().unwrap();
        assert_eq!(map.len(), 1, "the namespace of the failed reply is not there");
        assert!((0..4096).all(|slot| Arc::ptr_eq(owner(&map, slot).unwrap(), &a)));
        assert_eq!(b.partition_generation(), -1, "no generation without its map");
    }

    /// Every way of cutting a good reply short, and every byte of it
    /// replaced by a separator or a digit: an error or a map, never a panic.
    #[aerospike_macro::test]
    async fn a_damaged_replicas_reply_is_an_error_not_a_panic() {
        let a = node("A", 3000);
        let bitmap = BASE64.encode(vec![0xa5u8; node::PARTITIONS / 8]);
        let good = format!("test:3,2,{bitmap},{bitmap};bar:0,1,{bitmap}");
        let parse = |reply: String| {
            let mut info = IndexMap::new();
            info.insert(node::PARTITION_GENERATION.to_string(), "1".to_string());
            info.insert("replicas".to_string(), reply);
            let tokens = PartitionTokenizer::from_info_map(&info).unwrap();
            let _ = tokens.update_partition(&mut PartitionTable::default(), &a);
        };
        parse(good.clone());
        for cut in 0..good.len() {
            parse(good[..cut].to_string());
        }
        // The head of each namespace is where the structure is; the bitmaps
        // are sampled.
        let positions = (0..good.len()).filter(|at| *at < 16 || at % 97 == 0 || good.len() - at < 16);
        for at in positions {
            for with in [":", ",", ";", "0", "9", "=", " ", "\n", "-"] {
                let mut damaged = good.clone();
                damaged.replace_range(at..=at, with);
                parse(damaged);
            }
        }
        // Counts no cluster has.
        for replicas in ["0", "257", "4294967296", "18446744073709551616", "-1", ""] {
            parse(format!("test:1,{replicas},{bitmap}"));
        }
        for regime in ["4294967296", "-1", "", "x"] {
            parse(format!("test:{regime},1,{bitmap}"));
        }
    }

    /// A reply that declares two replica rows and carries one bitmap would
    /// leave the second row as it was, with owners no node vouches for.
    #[aerospike_macro::test]
    async fn a_reply_with_fewer_bitmaps_than_it_declares_is_refused() {
        let a = node("A", 3000);
        let mut map = PartitionTable::default();
        assert!(replicas_reply(0, 2, &[0..4096]).update_partition(&mut map, &a).is_err());
        assert!(replicas_reply(0, 2, &[0..4096, 0..0]).update_partition(&mut map, &a).is_ok());
        assert!(replicas_reply(0, 1, &[0..4096, 0..0]).update_partition(&mut map, &a).is_err());
    }

    /// A server restarted with a new node id on the address of the old one:
    /// the new node joins while the old one is failing, and the old one is
    /// removed a tend later. The address is then the new node's.
    #[aerospike_macro::test]
    async fn removing_a_node_keeps_an_alias_another_node_took_over() {
        let cluster = cluster();
        let _turn = cluster.begin_turn();
        let host = Host::new("10.0.0.1", 3000);
        let old = Arc::new(Node::test_node_on("OLD", &host));
        let new = Arc::new(Node::test_node_on("NEW", &host));
        cluster.add_nodes_and_aliases(&[old.clone()]);
        cluster.add_nodes_and_aliases(&[new.clone()]);
        cluster.remove_nodes_and_aliases(vec![old]);

        assert!(cluster.aliases().get(&host).is_some_and(|n| Arc::ptr_eq(n, &new)));
        check_aliases(&cluster);
    }

    /// A node the list refuses, as a second node of a name it has, gets no
    /// alias either: an alias would keep it alive beside the list.
    #[aerospike_macro::test]
    async fn a_node_that_is_not_added_gets_no_alias() {
        let cluster = cluster();
        let _turn = cluster.begin_turn();
        let first = node("A", 3000);
        let second = node("A", 3001);
        cluster.add_nodes_and_aliases(&[first]);
        cluster.add_nodes_and_aliases(&[second.clone()]);

        assert_eq!(cluster.nodes().len(), 1);
        check_aliases(&cluster);
        assert_eq!(Arc::strong_count(&second), 1);
    }

    /// The list takes one node of a name, whatever is offered and in whatever
    /// order, and reports as added the nodes it took.
    #[aerospike_macro::test]
    async fn the_list_takes_one_node_of_a_name() {
        let offers = [node("A", 1), node("B", 2), node("A", 3), node("B", 4), node("A", 5)];
        // Every way of offering the five nodes in two calls, in every rotation.
        for rotation in 0..offers.len() {
            let mut order = offers.to_vec();
            order.rotate_left(rotation);
            for split in 0..=order.len() {
                let cluster = cluster();
                let _turn = cluster.begin_turn();
                let mut taken = cluster.add_nodes(&order[..split]);
                taken.extend(cluster.add_nodes(&order[split..]));
                assert_eq!(
                    Cluster::sorted_names(&cluster.nodes()),
                    ["A", "B"],
                    "rotation {rotation} split {split}"
                );
                assert_eq!(taken.len(), 2);
                for node in &taken {
                    assert!(cluster.nodes().iter().any(|n| Arc::ptr_eq(n, node)));
                }
            }
        }
    }

    /// The list of a seed-only cluster never grows past its seeds.
    #[aerospike_macro::test]
    async fn a_seed_only_cluster_takes_no_more_nodes_than_it_has_seeds() {
        let policy = ClientPolicy {
            seed_only_cluster: true,
            ..ClientPolicy::default()
        };
        let cluster = Cluster::new_unconnected(policy);
        let _turn = cluster.begin_turn();
        cluster.set_seeds(vec![Host::new("10.0.0.1", 1), Host::new("10.0.0.1", 2)]);

        assert_eq!(cluster.add_nodes(&[node("A", 1)]).len(), 1);
        assert_eq!(cluster.add_nodes(&[node("B", 2), node("C", 3)]).len(), 1);
        assert!(cluster.add_nodes(&[node("D", 4)]).is_empty());
        assert_eq!(Cluster::sorted_names(&cluster.nodes()), ["A", "B"]);
    }

    /// A partition counts as unowned when its master row has no node. A
    /// replica row counts for nothing, and a master row shorter than the
    /// partition count is unowned from end to end.
    #[aerospike_macro::test]
    async fn only_the_master_row_decides_whether_a_partition_is_owned() {
        let cluster = cluster();
        let _turn = cluster.begin_turn();
        let owner = node("A", 1);
        cluster.add_nodes_and_aliases(&[owner.clone()]);
        let publish = |rows: Vec<(u32, Option<Arc<Node>>)>, replicas: usize| {
            let mut map = PartitionTable::default();
            map.insert(
                "test".to_string(),
                Partitions {
                    nodes: rows,
                    replicas,
                    sc_mode: false,
                },
            );
            cluster.partition_map.store(Arc::new(map));
        };
        assert!(!cluster.partition_map_complete(), "an empty map is not complete");

        // Masters all owned, the replica row empty.
        let mut rows = vec![(0, Some(owner.clone())); node::PARTITIONS];
        rows.extend(vec![(0, None); node::PARTITIONS]);
        publish(rows.clone(), 2);
        assert_eq!(cluster.unowned_partitions(), 0);
        assert!(cluster.partition_map_complete());

        // One master missing, every replica owned.
        for slot in [0, 1, 4095] {
            let mut rows = rows.clone();
            rows[slot].1 = None;
            for replica in &mut rows[node::PARTITIONS..] {
                replica.1 = Some(owner.clone());
            }
            publish(rows, 2);
            assert_eq!(cluster.unowned_partitions(), 1, "slot {slot}");
            assert!(!cluster.partition_map_complete());
        }

        // A master row that is short.
        publish(vec![(0, Some(owner.clone())); node::PARTITIONS - 1], 1);
        assert_eq!(cluster.unowned_partitions(), node::PARTITIONS);
        assert!(!cluster.partition_map_complete());

        // Two namespaces add up.
        let mut map = (**cluster.partition_map.load()).clone();
        let mut rows = vec![(0, Some(owner)); node::PARTITIONS];
        rows[7].1 = None;
        map.insert(
            "other".to_string(),
            Partitions {
                nodes: rows,
                replicas: 1,
                sc_mode: false,
            },
        );
        cluster.partition_map.store(Arc::new(map));
        assert_eq!(cluster.unowned_partitions(), node::PARTITIONS + 1);
    }
}

/// The metrics of a cluster while its policy changes, on a cluster that
/// never connects: the nodes are test nodes.
#[cfg(test)]
mod metrics_tests {
    use super::*;
    use crate::metrics::{CommandType, LatencyUnit, SyncHistogram};
    use std::time::Duration;

    fn node(name: &str, port: u16) -> Arc<Node> {
        Arc::new(Node::test_node_on(name, &Host::new("10.0.0.1", port)))
    }

    /// The default shape, in this unit.
    fn policy_in(unit: LatencyUnit) -> MetricsPolicy {
        MetricsPolicy { latency_unit: unit, ..MetricsPolicy::millis().with_operational(true) }
    }

    /// The samples of the read histogram that the cluster reports for a host.
    fn reads(cluster: &Cluster, node: &Node) -> u64 {
        let copy = cluster.metrics_copy();
        copy[&node.host().to_string()].command_histogram(CommandType::Get).map_or(0, SyncHistogram::count)
    }

    /// A node that was being made while the metrics were enabled: it was
    /// given the policy of before, and joins the list after. It records as
    /// the others do.
    #[test]
    fn a_node_that_joins_after_the_metrics_were_enabled_records() {
        let cluster = Cluster::new_unconnected(ClientPolicy::default());
        let _turn = cluster.begin_turn();
        let early = node("A", 1);
        cluster.add_nodes_and_aliases(&[early.clone()]);
        // Made under the policy of that time, as `create_node` makes it.
        let late = node("B", 2);
        assert!(!late.metrics().is_enabled());

        cluster.enable_metrics(policy_in(LatencyUnit::Microseconds));
        cluster.add_nodes_and_aliases(&[late.clone()]);
        assert!(early.metrics().is_enabled());
        assert!(late.metrics().is_enabled(), "the node that joined is not counted");
        assert!(late.metrics().is_operational());
        assert_eq!(late.metrics().latency_unit(), LatencyUnit::Microseconds);

        // And one that was made while they were on and joins after they
        // were turned off does not.
        let later = node("C", 3);
        later.metrics().set_enabled(true);
        cluster.disable_metrics();
        cluster.add_nodes_and_aliases(&[later.clone()]);
        assert!(!later.metrics().is_enabled(), "a node records while the metrics are off");
    }

    /// The unit of the times changes while another thread reads the metrics:
    /// after the change, no time taken in the unit of before is reported.
    #[test]
    fn a_change_of_unit_leaves_no_time_in_the_unit_of_before() {
        let cluster = Cluster::new_unconnected(ClientPolicy::default());
        let a = node("A", 1);
        drop((cluster.begin_turn(), cluster.add_nodes_and_aliases(&[a.clone()])));
        let units = [LatencyUnit::Milliseconds, LatencyUnit::Microseconds];
        cluster.enable_metrics(policy_in(units[0]));
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    drop(cluster.metrics_copy());
                }
            });
            let mut mixed = None;
            for round in 1..=20_000 {
                // A read of 5 ms, in the unit of now.
                a.metrics().record_command(CommandType::Get, Duration::from_millis(5));
                cluster.enable_metrics(policy_in(units[round % 2]));
                let left = reads(&cluster, &a);
                if left != 0 {
                    mixed = Some((round, left));
                    break;
                }
            }
            stop.store(true, Ordering::Relaxed);
            assert_eq!(mixed, None, "(round, times of the unit of before that are reported)");
        });
    }

    /// The metrics are turned on by one thread and off by another at the
    /// same moment: when both are done, the nodes all record or none does,
    /// as the cluster says.
    #[test]
    fn metrics_turned_on_and_off_at_once_leave_the_nodes_of_one_mind() {
        let cluster = Cluster::new_unconnected(ClientPolicy::default());
        let nodes: Vec<Arc<Node>> = (1..=64).map(|i| node(&format!("N{i}"), i)).collect();
        drop((cluster.begin_turn(), cluster.add_nodes_and_aliases(&nodes)));
        let mut split = None;
        for round in 1..=2_000 {
            let start = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    start.wait();
                    cluster.enable_metrics(policy_in(LatencyUnit::Milliseconds));
                });
                start.wait();
                cluster.disable_metrics();
            });
            let on = cluster.metrics_enabled();
            let differ = nodes.iter().filter(|n| n.metrics().is_enabled() != on).count();
            if differ != 0 {
                split = Some((round, on, differ));
                break;
            }
        }
        assert_eq!(split, None, "(round, the cluster records, nodes that do the other)");
    }
}
