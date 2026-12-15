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

use crate::commands::QueryExplainCommand;
use std::fmt::Write as FmtWrite;
use std::path::Path;
use std::str;
use std::sync::Arc;
use std::vec::Vec;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};

use aerospike_rt::sleep;

use crate::batch::{BatchExecutor, BatchOperation};
use crate::cluster::{Cluster, Node};
use crate::commands::admin_command::AdminCommand;
use crate::commands::buffer::Buffer;
use crate::commands::{
    DeleteCommand, ExecuteUdfCommand, ExistsCommand, OperateCommand, QueryCommand, ReadCommand,
    ServerCommand, TouchCommand, WriteCommand,
};
use crate::errors::{Error, ErrorKind, Result};
use crate::expressions::Expression;
use crate::net::ToHosts;
use crate::operations::cdt_context::{to_base64, CdtContext};
use crate::operations::{Operation, OperationType};
use crate::policy::Policy;
use crate::policy::{
    AdminPolicy, BatchPolicy, ClientPolicy, QueryPolicy, ReadPolicy, TxnRollPolicy,
    TxnVerifyPolicy, WritePolicy,
};
use crate::query::plan::{QueryPlan, QueryWhereWire, FLAG_EXPLAIN, FLAG_HARD_HINT};
#[cfg(feature = "lua")]
use crate::query::ResultSet;
use crate::query::{
    CallbackCtx, NodePartitions, PartitionFilter, PartitionTracker, QueryHandle, QuerySink,
    StreamEntry, TopKAccumulator,
};
use crate::task::{DropIndexTask, ExecuteTask, IndexTask, RegisterTask, UdfRemoveTask};
use crate::txn::{AbortStatus, CommitStatus, Txn};
use crate::txn_roll::TxnRoll;
use crate::txn_rules::{abort_plan, commit_plan, AbortPlan, CommitPlan};
use crate::{
    BatchRecord, Bin, Bins, CollectionIndexType, IndexType, Key, Privilege, Record, Recordset,
    ResultCode, Role, Statement, UdfLang, User, Value,
};
use aerospike_rt::fs::File;
#[cfg(feature = "rt-tokio")]
use aerospike_rt::io::AsyncReadExt;
use aerospike_rt::time::Duration;
use aerospike_rt::Semaphore;
#[cfg(feature = "rt-async-std")]
use futures::AsyncReadExt;

const MAX_PERMITS: usize = 256;

/// A client for an Aerospike database cluster.
///
/// The client is thread-safe, and a clone is cheap. Every clone shares the
/// same cluster, connection pools and background tasks. Give a clone to each
/// task or thread, and do not open a second client to the same cluster.
/// [`close`](Self::close) shuts that shared cluster down for every clone. A
/// client that is dropped without `close` shuts down within one tend
/// interval after the last clone, and the last query that reads from it,
/// goes away.
///
/// The methods of the client write, read and delete records, run queries and
/// scans, and manage indexes, UDFs, users and roles. A record can have
/// several bins, and a command can write or read a subset of them.
///
/// # See also
///
/// * [`Client::new`] to create a client, [`Client::close`] to shut it down
/// * [`ClientPolicy`] for connection configuration
#[derive(Clone)]
pub struct Client {
    /// Cluster management object holding the cluster map and node connections.
    /// Reached through [`nodes`](Self::nodes), [`node_names`](Self::node_names),
    /// [`get_node`](Self::get_node) and [`random_node`](Self::random_node).
    pub(crate) cluster: Arc<Cluster>,
}

// The client crosses threads by virtue of its fields, never by assertion: a
// field that stops being thread-safe fails this line instead of compiling.
const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Client>();
};

/// Closes a query sink when dropped, so consumers are released whether the
/// producer task finished, failed or panicked. An explicit `close()` at the
/// end of the task used to leave a `Recordset` reader waiting forever after
/// a panic, because the recordset holds both ends of its channel.
struct CloseSinkOnExit(QuerySink);

impl Drop for CloseSinkOnExit {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// What a query round does with one node's failed command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeFailure {
    /// Run the node's partitions again in the next round.
    Retry,
    /// The result stream was ended early: report it; the round isn't complete.
    Terminated,
    /// A failure a retry wouldn't fix: report it.
    Fatal,
    /// A Top-K that can't go on: report the error, no rows, no next round.
    TopKStopped,
}

impl NodeFailure {
    /// `reply_lost`: the node's Top-K reply failed after the request was sent.
    fn classify(is_top_k: bool, reply_lost: bool, err: &Error) -> Self {
        if reply_lost {
            return Self::TopKStopped;
        }
        if matches!(err.kind(), ErrorKind::StreamTerminated) {
            return Self::Terminated;
        }
        // The node's own answer decides, wherever it stands under the
        // wrapper of the command loop. That loop wraps every failure a
        // single-record command would try again as a timeout, a
        // `DEVICE_OVERLOAD` or a `KEY_BUSY` among them, and a query does
        // not go on after those.
        let another = match Self::server_code(err) {
            // A Top-K goes on after no answer of a node: the rows of the
            // other nodes would be partial without the ones this node
            // ranked. The codes a command tries again, the timeout of a
            // server among them, come with `reply_lost` and never reach
            // this line (`top_k_reply_lost`); the others end it here.
            Some(_) if is_top_k => false,
            Some(code) => Self::another_round_after(code),
            // Failed before sending, or the reply was not read.
            None => matches!(
                err.kind(),
                ErrorKind::Timeout | ErrorKind::Io(_) | ErrorKind::Connection
            ),
        };
        if another {
            Self::Retry
        } else if is_top_k {
            Self::TopKStopped
        } else {
            Self::Fatal
        }
    }

    /// Whether a query goes on to another round after a node answered its
    /// request with this result code. The codes are the ones the Java client
    /// goes on after (`PartitionTracker.shouldRetry`), and the code of a node
    /// that does not serve a partition. Any other code ends the query: asking
    /// again would get the same answer, or, for `DEVICE_OVERLOAD` and
    /// `KEY_BUSY`, add to the load that caused it.
    const fn another_round_after(code: ResultCode) -> bool {
        matches!(
            code,
            ResultCode::Timeout
                | ResultCode::IndexNotFound
                | ResultCode::IndexNotReadable
                | ResultCode::PartitionUnavailable
        )
    }

    /// The result code of the server in `err` or in its causes.
    fn server_code(err: &Error) -> Option<ResultCode> {
        let mut next = Some(err);
        while let Some(error) = next {
            if let ErrorKind::Server { rc, .. } = error.kind() {
                return Some(*rc);
            }
            next = error.cause();
        }
        None
    }
}

impl Client {
    /// Creates a client and connects it to the cluster that the seed hosts
    /// belong to.
    ///
    /// For each seed host that answers, the client adds the node to the
    /// cluster map, asks the node for its peers, and adds those nodes too. One
    /// seed is usually enough. The client keeps the other hosts as seeds for
    /// the case that it loses every node.
    ///
    /// The seed hosts are a comma-separated list of host names or IP
    /// addresses, each with an optional port:
    ///
    /// ```text
    /// 10.0.0.1:3000,10.0.0.2:3000,10.0.0.3:3000
    /// ```
    ///
    /// A host without a port uses port 3000.
    ///
    /// # Arguments
    ///
    /// * `policy`: the client policy (timeouts, connection limits,
    ///   authentication). The client refuses an inconsistent policy with an
    ///   error before it makes a connection. Examples are a minimum pool
    ///   larger than the maximum, a tend interval under 250 ms, and TLS for
    ///   the login only without authentication.
    /// * `hosts`: the seed hosts. Any type that implements [`ToHosts`], such
    ///   as the string `"host1:3000,host2:3000"`.
    ///
    /// # Returns
    ///
    /// `Ok(Client)` when the cluster is routable: a seed has connected, peer
    /// discovery has settled, and at least one node has given its partition
    /// map. A node that joined moments before can give its map on a later
    /// tend.
    ///
    /// A healthy cluster reaches that state in one tend. Each tend makes
    /// network round trips, and a login for each node on a cluster with
    /// security on. Construction therefore takes as long as the cluster takes
    /// to converge, and a degraded cluster can need several tends.
    /// [`timeout`](field@ClientPolicy::timeout) bounds each info command, not
    /// the construction. See
    /// [`fail_if_not_connected`](field@ClientPolicy::fail_if_not_connected)
    /// to control the failure.
    ///
    /// # Errors
    ///
    /// * The policy is not valid.
    /// * The client cannot reach a seed host. The error names each seed and
    ///   why it failed.
    /// * The client reaches nodes, but none gives a partition map.
    /// * The seeds left exactly one node, and the client could not reach a
    ///   host that it tried (`Peers not reachable`).
    ///
    /// With
    /// [`fail_if_not_connected`](field@ClientPolicy::fail_if_not_connected)
    /// set to `false`, only the first of these fails construction. The
    /// commands of the returned client fail until the tend connects the
    /// cluster.
    ///
    /// # Dynamic configuration
    ///
    /// With the `dynamic-config` feature and the environment variable
    /// `AEROSPIKE_CLIENT_CONFIG_URL` set, `new` loads that configuration file
    /// and refreshes it in the background. The value is a `scheme://path`
    /// DSN, for example `file:///etc/aerospike/config.yaml`. A path with no
    /// scheme is read as `file://`. When the variable is unset or empty,
    /// dynamic configuration is off. Use
    /// [`new_with_config`](Self::new_with_config) to give a provider in code.
    ///
    /// # See also
    ///
    /// * [`close`](Self::close) to shut down the client
    /// * [`ClientPolicy`] for configuration options
    ///
    /// # Examples
    ///
    /// Using an environment variable to set the list of seed hosts.
    ///
    /// ```rust,edition2021
    /// use aerospike::{Client, ClientPolicy};
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// match Client::new(&ClientPolicy::default(), &hosts).await {
    ///     Ok(client) => { /* use client */ }
    ///     Err(e) => eprintln!("Failed to connect: {}", e),
    /// }
    /// # }
    /// ```
    pub async fn new(policy: &ClientPolicy, hosts: &(dyn ToHosts + Send + Sync)) -> Result<Self> {
        // Auto-enable dynamic configuration when AEROSPIKE_CLIENT_CONFIG_URL is set.
        #[cfg(feature = "dynamic-config")]
        if let Some(provider) = crate::config::provider_from_env() {
            return Self::connect_with_provider(policy, hosts, provider).await;
        }

        Self::connect(policy, hosts).await
    }

    /// Like [`new`](Self::new), with dynamic configuration from the given
    /// [`ConfigProvider`](crate::config::ConfigProvider). The client loads the
    /// policy overrides of the provider at once and refreshes them in the
    /// background. The overrides apply on top of the policy passed to each
    /// command.
    ///
    /// The client reads the file before it seeds the cluster. A seed candidate
    /// provider or an address translator that the file selects therefore
    /// controls the first connection.
    ///
    /// Use [`config::YamlFileProvider`](crate::config::YamlFileProvider) for a
    /// local YAML file, or implement `ConfigProvider` for another source.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// // Requires the `dynamic-config` feature.
    /// use std::sync::Arc;
    /// use aerospike::{Client, ClientPolicy};
    /// use aerospike::config::YamlFileProvider;
    ///
    /// let provider = Arc::new(YamlFileProvider::new("/etc/aerospike/config.yaml"));
    /// let client = Client::new_with_config(
    ///     &ClientPolicy::default(),
    ///     &"127.0.0.1:3000",
    ///     provider,
    /// ).await?;
    /// # Ok::<(), aerospike::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// The same as [`new`](Self::new). A provider that fails its first load
    /// does not fail construction: the client logs the failure and loads again
    /// on the next watch tick. When a setting of the
    /// `static.client.discovery` or `static.client.translation` block of a
    /// file is invalid, the client logs a warning and ignores the whole file.
    /// It then starts on the policy set in code.
    #[cfg(feature = "dynamic-config")]
    pub async fn new_with_config(
        policy: &ClientPolicy,
        hosts: &(dyn ToHosts + Send + Sync),
        provider: std::sync::Arc<dyn crate::config::ConfigProvider>,
    ) -> Result<Self> {
        Self::connect_with_provider(policy, hosts, provider).await
    }

    /// Validates the policy, resolves seed hosts, and brings up the cluster.
    /// Shared by [`new`](Self::new) and [`new_with_config`](Self::new_with_config).
    async fn connect(policy: &ClientPolicy, hosts: &(dyn ToHosts + Send + Sync)) -> Result<Self> {
        let hosts = match policy.validate().and_then(|()| hosts.to_hosts()) {
            Ok(hosts) => hosts,
            Err(error) => {
                // No cluster was made to close the provider and the
                // translator of the policy through.
                Cluster::close_unused(policy).await;
                return Err(error);
            }
        };
        let cluster = Cluster::new(policy.clone(), &hosts).await?;

        Ok(Client { cluster })
    }

    /// [`connect`](Self::connect) with a dynamic configuration provider.
    ///
    /// The file is read first and its `static.client` section merged into the
    /// policy before the cluster is seeded: the seed candidate provider and
    /// address translator a file selects decide which addresses the first
    /// connection goes to, so they cannot be applied afterwards. The same
    /// document is then handed to the config watcher, which applies its
    /// dynamic section and keeps polling.
    #[cfg(feature = "dynamic-config")]
    async fn connect_with_provider(
        policy: &ClientPolicy,
        hosts: &(dyn ToHosts + Send + Sync),
        provider: std::sync::Arc<dyn crate::config::ConfigProvider>,
    ) -> Result<Self> {
        let mut policy = policy.clone();
        let mut initial_doc = None;
        match provider.load().await {
            Ok(Some(doc)) => match Cluster::merge_static_config(&mut policy, &doc) {
                Ok(()) => initial_doc = Some(doc),
                Err(err) => {
                    warn!("Failed to parse {provider:?}: {err}. Ignoring the file");
                }
            },
            Ok(None) => {}
            Err(err) => {
                log_error_chain!(err, "Error loading initial dynamic configuration");
            }
        }
        let hosts = match policy.validate().and_then(|()| hosts.to_hosts()) {
            Ok(hosts) => hosts,
            Err(error) => {
                // As in `connect`. The provider and the translator may be
                // the ones the file selected, which no caller holds.
                Cluster::close_unused(&policy).await;
                return Err(error);
            }
        };
        let cluster = Cluster::new(policy, &hosts).await?;
        cluster.attach_dyn_config(provider, initial_doc).await;

        Ok(Client { cluster })
    }

    /// Closes the connections to the cluster, for this client and every
    /// clone of it. It returns when the tend task has ended, also when
    /// another `close` is already at work.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.close().await {
    ///     Ok(()) => { /* disconnected */ }
    ///     Err(e) => eprintln!("Error closing client: {}", e),
    /// }
    /// # }
    /// ```
    pub async fn close(&self) -> Result<()> {
        self.cluster.close().await?;
        Ok(())
    }

    /// Returns `true` if the client has one node or more and is not closed.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// if client.is_connected() {
    ///     println!("Connected to cluster");
    /// }
    /// # }
    /// ```
    pub fn is_connected(&self) -> bool {
        self.cluster.is_connected()
    }

    /// Returns the version of this client library, for example `"3.1.0"`.
    #[must_use]
    pub const fn client_version() -> &'static str {
        env!("CARGO_PKG_VERSION")
    }

    /// Returns the names of the nodes of the cluster.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let names = client.node_names();
    /// println!("Nodes: {:?}", names);
    /// # }
    /// ```
    pub fn node_names(&self) -> Vec<String> {
        self.cluster
            .nodes()
            .iter()
            .map(|node| node.name().to_owned())
            .collect()
    }

    /// Returns the node with the given name.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.get_node("BB9020011AC420214") {
    ///     Ok(node) => println!("Node: {}", node.name()),
    ///     Err(e) => eprintln!("Node not found: {}", e),
    /// }
    /// # }
    /// ```
    pub fn get_node(&self, name: &str) -> Result<Arc<Node>> {
        self.cluster.get_node_by_name(name)
    }

    /// Sends info commands to a random node and returns the parsed answer.
    /// The map has one entry for each command, in the order of the request.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let policy = ClientPolicy::default();
    /// # let client = Client::new(&policy, &hosts).await.unwrap();
    /// let info = client
    ///     .info(&policy::AdminPolicy::default(), &["build", "edition"])
    ///     .await
    ///     .unwrap();
    /// println!("server build: {:?}", info.get("build"));
    /// # }
    /// ```
    pub async fn info(
        &self,
        policy: &AdminPolicy,
        commands: &[&str],
    ) -> Result<crate::IndexMap<String, String>> {
        let node = self.cluster.get_random_node()?;
        node.info(policy, commands).await
    }

    /// Returns the nodes of the cluster.
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let nodes = client.nodes();
    /// println!("{} node(s) in cluster", nodes.len());
    /// # }
    /// ```
    pub fn nodes(&self) -> Vec<Arc<Node>> {
        self.cluster.nodes()
    }

    /// The cluster name that this client validates nodes against
    /// ([`ClientPolicy::cluster_name`]), or `None` when validation is off.
    pub fn cluster_name(&self) -> Option<String> {
        self.cluster.cluster_name()
    }

    /// A random active node, for commands that any node can answer.
    pub fn random_node(&self) -> Result<Arc<Node>> {
        self.cluster.get_random_node()
    }

    /// The seed list that the client uses when no node is active. It holds
    /// the static seeds merged with the seeds of the seed candidate provider
    /// (see [`ClientPolicy::discovery_merge_policy`]). It also holds the
    /// nodes found after construction, until a refresh replaces the list.
    pub fn seeds(&self) -> Vec<crate::Host> {
        self.cluster.seeds()
    }

    #[doc(hidden)] // test support, not a stable API
    pub fn partition_map_ready(&self) -> bool {
        self.cluster.partition_map_ready()
    }

    /// Whether `namespace` runs in strong-consistency mode on this cluster.
    ///
    /// The client reads the answer from its partition map and does no
    /// network I/O. The call is cheap enough to make before every command, as
    /// the language bindings do to select an AP or SC policy. The tend
    /// refreshes the map, and the answer follows it.
    ///
    /// Returns `Some(true)` for a strong-consistency namespace and
    /// `Some(false)` for an AP namespace. Returns `None` when the namespace
    /// is not in the partition map: the namespace is unknown, or the map is
    /// not filled yet.
    ///
    /// # Example
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.is_strong_consistency("test") {
    ///     Some(true) => println!("test is a strong-consistency namespace"),
    ///     Some(false) => println!("test is an AP namespace"),
    ///     None => println!("no namespace named test"),
    /// }
    /// # }
    /// ```
    pub fn is_strong_consistency(&self, namespace: &str) -> Option<bool> {
        self.cluster.is_strong_consistency(namespace)
    }

    #[doc(hidden)] // test support, not a stable API
    pub fn partition_map_complete(&self) -> bool {
        self.cluster.partition_map_complete()
    }

    /// A client with its seeds and no tend task: it has no node until
    /// [`tend_once`](Self::tend_once) is called, and its cluster view moves
    /// only when it is called.
    ///
    /// # Errors
    ///
    /// The policy does not validate.
    #[doc(hidden)] // test support (the stepped tend tests), not a stable API
    pub fn new_untended(policy: &ClientPolicy, seeds: &[crate::net::Host]) -> Result<Self> {
        policy.validate()?;
        Ok(Self {
            cluster: Cluster::new_untended(policy.clone(), seeds.to_vec())?,
        })
    }

    /// Runs one tend on the caller's task. A panic in it is the caller's.
    ///
    /// # Errors
    ///
    /// The tend failed.
    #[doc(hidden)] // test support (the stepped tend tests), not a stable API
    pub async fn tend_once(&self) -> Result<()> {
        self.cluster.tend().await
    }

    /// Every address a node of the cluster is known by, with its node.
    #[doc(hidden)] // test support (the stepped tend tests), not a stable API
    pub fn aliases(&self) -> std::collections::HashMap<crate::net::Host, Arc<Node>> {
        self.cluster.aliases()
    }

    /// The master of every partition of `namespace` in the client's
    /// partition map, `None` where no node claims the partition; `None` when
    /// the namespace is not mapped.
    #[doc(hidden)] // test support (the L2 discovery rows), not a stable API
    pub fn partition_masters(&self, namespace: &str) -> Option<Vec<Option<Arc<Node>>>> {
        self.cluster.partition_map.load().get(namespace).map(|partitions| {
            partitions
                .nodes
                .iter()
                .take(crate::cluster::node::PARTITIONS)
                .map(|(_, node)| node.clone())
                .collect()
        })
    }

    /// The node a write of `key` with `replica` is sent to.
    ///
    /// # Errors
    ///
    /// No node owns the key's partition.
    #[doc(hidden)] // test support (the L2 discovery rows), not a stable API
    pub fn write_node(&self, key: &Key, replica: crate::policy::Replica) -> Result<Arc<Node>> {
        crate::cluster::partition::Partition::for_write(key, replica).get_node(&self.cluster)
    }

    /// The node a read of `key` with `replica` is sent to.
    ///
    /// # Errors
    ///
    /// No node owns the key's partition.
    #[doc(hidden)] // test support (the L2 discovery rows), not a stable API
    pub fn read_node(&self, key: &Key, replica: crate::policy::Replica) -> Result<Arc<Node>> {
        crate::cluster::partition::Partition::for_read(
            &self.cluster,
            key,
            replica,
            crate::policy::ReadModeSc::Session,
        )
        .get_node(&self.cluster)
    }

    /// The cluster name that the servers report (`cluster-name` info). The
    /// tend reads it whether or not `ClientPolicy::cluster_name` is set.
    /// `None` when the servers have no cluster name, or when no tend has
    /// read a node yet.
    ///
    /// `ClientPolicy::cluster_name` only validates nodes against a name. Use
    /// this method to learn the name without that validation, for example to
    /// select the configuration of a cluster.
    pub fn server_cluster_name(&self) -> Option<String> {
        self.cluster.server_cluster_name()
    }

    /// Turns on the collection of client metrics, and shapes the histograms
    /// of each node to `policy`. The client then records the Tier 0
    /// instruments: pool gauges, connections opened and closed, tend and node
    /// counts. With
    /// [`MetricsPolicy::operational`](crate::metrics::MetricsPolicy::operational)
    /// set, it also records latency, bytes, result codes, retries, errors and
    /// connection failures for each command. Read them with
    /// [`Client::metrics`]. Collection is off by default.
    pub fn enable_metrics(&self, policy: crate::metrics::MetricsPolicy) {
        self.cluster.enable_metrics(policy);
    }

    /// Turns off the collection of client metrics.
    pub fn disable_metrics(&self) {
        self.cluster.disable_metrics();
    }

    /// Returns `true` if the collection of metrics is on.
    pub fn metrics_enabled(&self) -> bool {
        self.cluster.metrics_enabled()
    }

    /// Returns a snapshot of the metrics of the cluster. It holds the metrics
    /// of each node by host, the sum over the cluster (with the node labels),
    /// the node count, and the pool gauges summed over the nodes: open, in
    /// use, in the pool, and recovering.
    ///
    /// The call also works while collection is off. The client reads the pool
    /// gauges from the pools on every call. The counters and histograms hold
    /// what collection gathered when it was last on, or zero.
    pub fn metrics(&self) -> crate::metrics::ClusterMetrics {
        let nodes = self.cluster.metrics_copy();
        let policy = self.cluster.metrics_policy();
        let mut aggregated = crate::metrics::NodeMetricsSnapshot::new((*policy).clone());
        for snapshot in nodes.values() {
            // `aggregate` sums the stamped pool gauges along with the counters.
            aggregated.aggregate(snapshot);
        }
        aggregated.set_labels(self.cluster.node_labels());
        let gauges = aggregated.pool_gauges();

        crate::metrics::ClusterMetrics {
            nodes,
            cluster_aggregated: aggregated,
            total_nodes: self.cluster.nodes().len(),
            open_connections: gauges.total,
            connections_in_use: gauges.in_use(),
            connections_in_pool: gauges.in_pool,
            recover_queue_size: gauges.recovering,
            nodes_invalid: self.cluster.nodes_invalid_count(),
            exceeded_max_retries: self.cluster.max_retries_exceeded_count(),
            exceeded_total_timeout: self.cluster.total_timeout_exceeded_count(),
        }
    }

    /// Reads the record with the given key. `bins` selects all bins, some
    /// bins, or the record header only.
    ///
    /// # Arguments
    ///
    /// * `policy`: the read policy (timeouts, replica selection).
    /// * `key`: the record key (namespace, set, and key or digest).
    /// * `bins`: the bins to return: [`Bins::All`], [`Bins::None`] (the
    ///   header only), or a collection of bin names.
    ///
    /// # Returns
    ///
    /// `Ok(Record)` with the requested bins, or with the header only for
    /// [`Bins::None`]. The key of the record can be `None`: use the key
    /// passed to this call.
    ///
    /// # Errors
    ///
    /// * A server error with [`ResultCode::KeyNotFoundError`] when the record
    ///   does not exist (see
    ///   [`Error::server_result_code`](crate::Error::server_result_code)).
    /// * Other errors for a network, timeout or server failure.
    ///
    /// # Panics
    ///
    /// Panics if the command ends without an error and without a record.
    ///
    /// # See also
    ///
    /// * [`put`](Self::put), [`operate`](Self::operate), [`exists`](Self::exists),
    ///   [`batch`](Self::batch) (reads many keys in one call: prefer it to a
    ///   loop of [`get`](Self::get) calls)
    ///
    /// # Examples
    ///
    /// Read two bins of a record.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.get(&ReadPolicy::default(), &key, ["a", "b"]).await {
    ///     Ok(record)
    ///         => println!("a={:?}", record.bins.get("a")),
    ///     Err(ref err) if err.server_result_code() == Some(ResultCode::KeyNotFoundError)
    ///         => println!("No such record: {}", key),
    ///     Err(err)
    ///         => println!("Error fetching record: {}", err),
    /// }
    /// # }
    /// ```
    ///
    /// Read the time that a record has left to live.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.get(&ReadPolicy::default(), &key, Bins::None).await {
    ///     Ok(record) => {
    ///         match record.time_to_live() {
    ///             None => println!("record never expires"),
    ///             Some(duration) => println!("ttl: {} secs", duration.as_secs()),
    ///         }
    ///     },
    ///     Err(ref err) if err.server_result_code() == Some(ResultCode::KeyNotFoundError)
    ///         => println!("No such record: {}", key),
    ///     Err(err)
    ///         => println!("Error fetching record: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn get(
        &self,
        policy: &ReadPolicy,
        key: &Key,
        bins: impl Into<Bins>,
    ) -> Result<Record> {
        let policy = self.cluster.resolve_read(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(txn.prepare_read(&key.namespace)?),
            None => None,
        };
        let bins = bins.into();
        let mut command = ReadCommand::new(policy, self.cluster.clone(), key, bins);
        command.execute().await?;
        Ok(command.record.unwrap())
    }

    /// Runs a batch of operations (read, write, delete or UDF, one for each
    /// [`Key`]) in one call, and writes the result of each operation into the
    /// operation itself. Read the results with [`BatchOperation::record`],
    /// [`take_record`](BatchOperation::take_record),
    /// [`result_code`](BatchOperation::result_code) and
    /// [`in_doubt`](BatchOperation::in_doubt), or borrow the whole row with
    /// [`BatchOperation::batch_record`].
    ///
    /// The client parses each record into the row of the caller and makes no
    /// copy of the operations or of the records. The slice can be used again
    /// for another call: the call clears the earlier results first. The order
    /// does not change, so the result at a position belongs to the operation
    /// at that position.
    ///
    /// # Arguments
    ///
    /// * `policy`: the batch policy (timeouts, concurrency). It is the parent
    ///   policy of the whole batch. Use [`BatchPolicy::default`] for a batch
    ///   of reads. Use [`BatchPolicy::write_default`], which does not retry,
    ///   for a batch with writes, deletes or UDF calls.
    /// * `ops`: the [`BatchOperation`] rows. The results go into these.
    ///
    /// # Errors
    ///
    /// The outcome of one key is not an error of the call. A key that is not
    /// found, a filtered out record, and a key that the cluster cannot route
    /// are on the row: its result code and its error, with `record()` at
    /// `None`. The call returns the first failure of a whole node as `Err`.
    /// Every row still has its own outcome. A row that a timeout left without
    /// an answer has a `result_code()` of `None`, and a row answered before
    /// the timeout keeps its result.
    ///
    /// A node that refuses a whole batch (`BATCH_DISABLED`,
    /// `BATCH_QUEUES_FULL`, a request it cannot read) fails the call with
    /// its result code, and so do the rows it had not answered.
    ///
    /// After the call every row has a record or an error, whether the call
    /// failed or not. A row that a node left out of an answer that ended
    /// well has an error with
    /// [`ClientResultCode::NoResponse`](crate::ClientResultCode::NoResponse).
    ///
    /// When a batch is tried again, only the rows that have no answer yet
    /// are sent again.
    ///
    /// The call moves the rows out of `ops` while it runs. If the caller
    /// drops the returned future before it completes, `ops` stays without
    /// them: build the operations again before another call. The client
    /// then stops the requests that are on their way, also the requests that
    /// [`Concurrency::Parallel`](crate::policy::Concurrency::Parallel) sends
    /// from tasks of their own. The writes of a transaction that the client
    /// sent stay in doubt, for its commit or its abort.
    ///
    /// # Performance
    ///
    /// When only one key of the batch goes to a node, the client sends that
    /// key to the node as a single-record command, not as a batch. The caller
    /// does not need to count keys or call [`get`](Self::get) or
    /// [`put`](Self::put) for a small batch.
    ///
    /// # See also
    ///
    /// * [`BatchOperation`], [`BatchRecord`], [`get`](Self::get)
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # extern crate aerospike;
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or(String::from("127.0.0.1:3000"));
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let bpolicy = BatchPolicy::default();
    /// let brp = BatchReadPolicy::default();
    /// let key1 = as_key!("test", "test", "key1");
    /// let key2 = as_key!("test", "test", "key2");
    ///
    /// let mut ops = vec![
    ///     BatchOperation::read(&brp, key1, Bins::All),
    ///     BatchOperation::read(&brp, key2, Bins::from(["a", "b"])),
    /// ];
    /// match client.batch(&bpolicy, &mut ops).await {
    ///     Ok(()) => {
    ///         for op in &ops {
    ///             match op.record() {
    ///                 Some(record) => println!("{:?} => {:?}", op.batch_record().key, record.bins),
    ///                 None => println!("No such record: {:?}", op.batch_record().key),
    ///             }
    ///         }
    ///     }
    ///     Err(err) => println!("Error executing batch request: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn batch(&self, policy: &BatchPolicy, ops: &mut [BatchOperation]) -> Result<()> {
        let policy = self.cluster.resolve_batch(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_keys_from_records(
                    self.cluster.clone(),
                    &policy.base_policy,
                    txn,
                    ops,
                )
                .await?,
            ),
            None => None,
        };
        let executor = BatchExecutor::new(self.cluster.clone());
        executor.execute(policy, ops).await
    }

    /// Runs a batch of operations like [`batch`](Self::batch), and gives each
    /// row to `on_row` when its result arrives.
    ///
    /// The hook gets the outcome of every row exactly once. It gets an
    /// answered row when the client parses it, on the task of the node,
    /// before the client reads the rest of the answer. It gets a row that the
    /// server never answers once at the end: a key that the cluster cannot
    /// route, a row of a failed node, a row that a stop left behind. Such a
    /// row has the result code that the client gave it, or `None` if the
    /// client never sent it. `on_row(index, row)` gets the position of the
    /// row in `ops` and the row itself. Return `false` to stop the rest of
    /// the batch.
    ///
    /// The hook is async, and the client awaits it before it reads on. The
    /// hook can do I/O, but the client does not read the answer of that node
    /// while the hook runs, so keep each call short. Calls run at the same
    /// time for different nodes and one after another for one node. A panic
    /// in the hook reaches the caller. If the caller drops the returned
    /// future, the batch stops and the client does not call the hook again.
    ///
    /// # Errors
    ///
    /// The outcome of one key is not an error: it reaches the hook with its
    /// row. An `Err` is the first failure of a whole node. A stop from the
    /// hook returns `Ok(())`.
    pub async fn batch_foreach<F, Fut>(
        &self,
        policy: &BatchPolicy,
        ops: &mut [BatchOperation],
        on_row: F,
    ) -> Result<()>
    where
        F: Fn(usize, &BatchRecord) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = bool> + Send + 'static,
    {
        // Dropping this future — the caller lost interest — stops the hook
        // from firing again and lets running groups wind down.
        struct CancelOnDrop(Arc<crate::batch::BatchHook>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.cancel();
            }
        }

        let policy = self.cluster.resolve_batch(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_keys_from_records(
                    self.cluster.clone(),
                    &policy.base_policy,
                    txn,
                    ops,
                )
                .await?,
            ),
            None => None,
        };

        let hook = Arc::new(crate::batch::BatchHook::new(
            Box::new(move |idx, row| Box::pin(on_row(idx, row))),
            ops.len(),
        ));
        let _guard = CancelOnDrop(Arc::clone(&hook));

        let executor = BatchExecutor::new(self.cluster.clone());
        executor.execute_foreach(policy, ops, hook).await
    }

    /// Writes bins to a record.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout, expiration, generation, and what
    ///   to do when the record exists).
    /// * `key`: the record key (namespace, set, and key or digest).
    /// * `bins`: the bins to write. With the default policy, the other bins of
    ///   an existing record do not change.
    ///
    /// # Errors
    ///
    /// * A server error, for example a generation that does not match.
    /// * An error for a network or timeout failure.
    ///
    /// # See also
    ///
    /// * [`get`](Self::get), [`operate`](Self::operate), [`add`](Self::add),
    ///   [`delete`](Self::delete), [`batch`](Self::batch) (writes many keys
    ///   in one call: prefer it to a loop of [`put`](Self::put) calls)
    ///
    /// # Examples
    ///
    /// Write a record with one integer bin.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("i", 42);
    /// match client.put(&WritePolicy::default(), &key, &vec![bin]).await {
    ///     Ok(()) => println!("Record written"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// # }
    /// ```
    ///
    /// Write a record with an expiration of 10 seconds.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("i", 42);
    /// let mut policy = WritePolicy::default();
    /// policy.expiration = policy::Expiration::Seconds(10);
    /// match client.put(&policy, &key, &vec![bin]).await {
    ///     Ok(()) => println!("Record written"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn put(&self, policy: &WritePolicy, key: &Key, bins: &[Bin]) -> Result<()> {
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            None => None,
        };
        let mut command = WriteCommand::new(
            policy,
            self.cluster.clone(),
            key,
            bins,
            OperationType::Write,
        );
        command.execute().await
    }

    /// Adds integer values to the values of the bins of a record. The call
    /// works for integer values only.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout, expiration, generation).
    /// * `key`: the record key.
    /// * `bins`: the bins with the integer values to add.
    ///
    /// # Errors
    ///
    /// * A server error when a bin holds a value that is not an integer.
    /// * An error for a network or timeout failure.
    ///
    /// # See also
    ///
    /// * [`put`](Self::put), [`operate`](Self::operate)
    ///
    /// # Examples
    ///
    /// Add two integer values to two existing bin values.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bina = as_bin!("a", 1);
    /// let binb = as_bin!("b", 2);
    /// let bins = vec![bina, binb];
    /// match client.add(&WritePolicy::default(), &key, &bins).await {
    ///     Ok(()) => println!("Record updated"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn add(&self, policy: &WritePolicy, key: &Key, bins: &[Bin]) -> Result<()> {
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            None => None,
        };
        let mut command =
            WriteCommand::new(policy, self.cluster.clone(), key, bins, OperationType::Incr);
        command.execute().await
    }

    /// Appends string values to the values of the bins of a record. The call
    /// works for string values only.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout, expiration, generation).
    /// * `key`: the record key.
    /// * `bins`: the bins with the string values to append.
    ///
    /// # Errors
    ///
    /// * A server error when a bin holds a value that is not a string.
    /// * An error for a network or timeout failure.
    ///
    /// # See also
    ///
    /// * [`prepend`](Self::prepend), [`put`](Self::put), [`operate`](Self::operate)
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("log", " new text");
    /// match client.append(&WritePolicy::default(), &key, &[bin]).await {
    ///     Ok(()) => println!("Appended"),
    ///     Err(err) => println!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn append(&self, policy: &WritePolicy, key: &Key, bins: &[Bin]) -> Result<()> {
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            None => None,
        };
        let mut command = WriteCommand::new(
            policy,
            self.cluster.clone(),
            key,
            bins,
            OperationType::Append,
        );
        command.execute().await
    }

    /// Prepends string values to the values of the bins of a record. The call
    /// works for string values only.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout, expiration, generation).
    /// * `key`: the record key.
    /// * `bins`: the bins with the string values to prepend.
    ///
    /// # Errors
    ///
    /// * A server error when a bin holds a value that is not a string.
    /// * An error for a network or timeout failure.
    ///
    /// # See also
    ///
    /// * [`append`](Self::append), [`put`](Self::put), [`operate`](Self::operate)
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("log", "prefix ");
    /// match client.prepend(&WritePolicy::default(), &key, &[bin]).await {
    ///     Ok(()) => println!("Prepended"),
    ///     Err(err) => println!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn prepend(&self, policy: &WritePolicy, key: &Key, bins: &[Bin]) -> Result<()> {
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            None => None,
        };
        let mut command = WriteCommand::new(
            policy,
            self.cluster.clone(),
            key,
            bins,
            OperationType::Prepend,
        );
        command.execute().await
    }

    /// Deletes the record with the given key.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout, generation, durable delete).
    /// * `key`: the key of the record to delete.
    ///
    /// # Returns
    ///
    /// `Ok(true)` if the record existed and the server deleted it. `Ok(false)`
    /// if the record did not exist.
    ///
    /// # Errors
    ///
    /// * A server error, for example a generation that does not match.
    /// * An error for a network or timeout failure.
    ///
    /// # See also
    ///
    /// * [`put`](Self::put), [`get`](Self::get), [`touch`](Self::touch),
    ///   [`batch`](Self::batch) (deletes many keys in one call: prefer it to a
    ///   loop of [`delete`](Self::delete) calls)
    ///
    /// # Examples
    ///
    /// Delete a record.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.delete(&WritePolicy::default(), &key).await {
    ///     Ok(true) => println!("Record deleted"),
    ///     Ok(false) => println!("Record did not exist"),
    ///     Err(err) => println!("Error deleting record: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn delete(&self, policy: &WritePolicy, key: &Key) -> Result<bool> {
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            None => None,
        };
        let mut command = DeleteCommand::new(policy, self.cluster.clone(), key);
        command.execute().await?;
        Ok(command.existed)
    }

    /// Sets the time to expiration of a record to the expiration of the
    /// policy.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout, the expiration to set).
    /// * `key`: the record key.
    ///
    /// # Errors
    ///
    /// * A server error when the record does not exist.
    /// * An error for a network or timeout failure.
    ///
    /// # See also
    ///
    /// * [`put`](Self::put), [`delete`](Self::delete), [`get`](Self::get)
    ///
    /// # Examples
    ///
    /// Set the time to expiration of a record to the default of the namespace.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let mut policy = WritePolicy::default();
    /// policy.expiration = policy::Expiration::NamespaceDefault;
    /// match client.touch(&policy, &key).await {
    ///     Ok(()) => println!("Record expiration updated"),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn touch(&self, policy: &WritePolicy, key: &Key) -> Result<()> {
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            None => None,
        };
        let mut command = TouchCommand::new(policy, self.cluster.clone(), key);
        command.execute().await
    }

    /// Checks whether a record with the given key exists.
    ///
    /// # Arguments
    ///
    /// * `policy`: the read policy (timeouts, replica selection).
    /// * `key`: the record key.
    ///
    /// # Returns
    ///
    /// `Ok(true)` if the record exists, `Ok(false)` if it does not.
    ///
    /// # Errors
    ///
    /// * An error for a network, timeout or server failure.
    ///
    /// # See also
    ///
    /// * [`get`](Self::get), [`put`](Self::put)
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.exists(&ReadPolicy::default(), &key).await {
    ///     Ok(true) => println!("Record exists"),
    ///     Ok(false) => println!("Record does not exist"),
    ///     Err(err) => println!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn exists(&self, policy: &ReadPolicy, key: &Key) -> Result<bool> {
        let policy = self.cluster.resolve_read(policy);
        let policy = policy.as_ref();
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(txn.prepare_read(&key.namespace)?),
            None => None,
        };
        let mut command = ExistsCommand::new(policy, self.cluster.clone(), key);
        command.execute().await?;
        Ok(command.exists)
    }

    /// Runs several read and write operations on one record in one call.
    ///
    /// One call can mix operations on scalar values, lists and maps. The
    /// server runs the operations in the given order.
    ///
    /// A call whose operations are all reads routes like a read. In a
    /// transaction, only a call with a write registers its key as a write.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout, expiration, generation).
    /// * `key`: the record key.
    /// * `ops`: the operations, in order, from
    ///   [`operations`](crate::operations).
    ///
    /// # Returns
    ///
    /// `Ok(Record)` with the results of the operations. The record is empty
    /// when no operation returns a value.
    ///
    /// # Errors
    ///
    /// * A server error with `ParameterError` when `ops` is empty. The client
    ///   sends nothing.
    /// * A server error when an operation fails, for example a key that is
    ///   not found or a generation that does not match.
    /// * An error for a network or timeout failure.
    ///
    /// # Panics
    ///
    /// Panics if the command ends without an error and without a record.
    ///
    /// # See also
    ///
    /// * [`get`](Self::get), [`put`](Self::put),
    ///   [`operations`](crate::operations), [`batch`](Self::batch) (runs
    ///   operations on many keys in one call: prefer it to a loop of
    ///   [`operate`](Self::operate) calls)
    ///
    /// # Examples
    ///
    /// Add an integer value to a bin and read the result in one call.
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// let bin = as_bin!("a", 42);
    /// let ops = vec![
    ///     operations::add(&bin),
    ///     operations::get_bin("a"),
    /// ];
    /// match client.operate(&WritePolicy::default(), &key, &ops).await {
    ///     // One answer per op, in op order; the add answers nil.
    ///     Ok(record) => println!("The new value is {:?}", record.results.unwrap()[1]),
    ///     Err(err) => println!("Error writing record: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn operate(
        &self,
        policy: &WritePolicy,
        key: &Key,
        ops: &[Operation],
    ) -> Result<Record> {
        if ops.is_empty() {
            return Err(Error::server_error_with_message(
                ResultCode::ParameterError,
                "no operations defined",
            ));
        }
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        // Only a write joins the transaction monitor; a read-only operate
        // is prepared like a get, with no monitor round trip and no write
        // intent recorded for a key that is not written. As in Java.
        let _running = match &policy.base_policy.txn {
            Some(txn) if ops.iter().any(Operation::is_write) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            Some(txn) => Some(txn.prepare_read(&key.namespace)?),
            None => None,
        };
        let mut command = OperateCommand::new(policy, self.cluster.clone(), key, ops);
        command.execute().await?;
        Ok(command.read_command.record.unwrap())
    }

    /// Registers a package of user-defined functions (UDF) with the cluster.
    /// The call returns before the registration is complete. The client
    /// registers the package with one random node, and the cluster copies it
    /// to the other nodes.
    ///
    /// Lua is the only UDF language.
    ///
    /// # Arguments
    ///
    /// * `policy`: the admin policy (timeout).
    /// * `udf_body`: the source bytes of the package, for example Lua code.
    /// * `server_path`: the name of the package on the server, for example
    ///   `"example.lua"`.
    /// * `language`: the [`UdfLang`], for example [`UdfLang::Lua`].
    ///
    /// # Returns
    ///
    /// `Ok(RegisterTask)`, to poll or wait until every node has the package.
    ///
    /// # Errors
    ///
    /// * An error when the info command fails, for example for a package
    ///   that the server refuses.
    ///
    /// # See also
    ///
    /// * [`register_udf_from_file`](Self::register_udf_from_file),
    ///   [`remove_udf`](Self::remove_udf), [`execute_udf`](Self::execute_udf),
    ///   [`RegisterTask`]
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # extern crate aerospike;
    /// # use aerospike::*;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let code = r#"
    /// -- Validate value before writing.
    /// function writeWithValidation(r,name,value)
    ///   if (value >= 1 and value <= 10) then
    ///     if not aerospike:exists(r) then
    ///       aerospike:create(r)
    ///     end
    ///     r[name] = value
    ///     aerospike:update(r)
    ///   else
    ///       error("1000:Invalid value")
    ///   end
    /// end
    ///
    /// -- Set a particular bin only if record does not already exist.
    /// function writeUnique(r,name,value)
    ///   if not aerospike:exists(r) then
    ///     aerospike:create(r)
    ///     r[name] = value
    ///     aerospike:update(r)
    ///   end
    /// end
    /// "#;
    ///
    /// match client.register_udf(&AdminPolicy::default(), code.as_bytes(),
    ///                           "example.lua", UdfLang::Lua).await {
    ///     Ok(_task) => { /* wait for task or use it */ }
    ///     Err(err) => println!("Failed to register UDF: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn register_udf(
        &self,
        policy: &AdminPolicy,
        udf_body: &[u8],
        server_path: &str,
        language: UdfLang,
    ) -> Result<RegisterTask> {
        let udf_body = BASE64.encode(udf_body);

        let cmd = format!(
            "udf-put:filename={};content={};content-len={};udf-type={};",
            server_path,
            udf_body,
            udf_body.len(),
            language
        );
        let node = self.cluster.get_random_node()?;
        self.send_info_cmd(policy, node, &cmd, "Error registering UDF")
            .await?;

        Ok(RegisterTask::new(
            Arc::clone(&self.cluster),
            server_path.to_string(),
        ))
    }

    /// Registers a UDF package from a local file. The client reads the file
    /// and calls [`register_udf`](Self::register_udf).
    ///
    /// # Arguments
    ///
    /// * `policy`: the admin policy (timeout).
    /// * `client_path`: the path of the local source file.
    /// * `server_path`: the name of the package on the server, for example
    ///   `"example.lua"`.
    /// * `language`: the [`UdfLang`], for example [`UdfLang::Lua`].
    ///
    /// # Returns
    ///
    /// `Ok(RegisterTask)`, to poll or wait until every node has the package.
    ///
    /// # Errors
    ///
    /// * An error when the client cannot read the file, or when
    ///   [`register_udf`](Self::register_udf) fails.
    ///
    /// # See also
    ///
    /// * [`register_udf`](Self::register_udf), [`remove_udf`](Self::remove_udf)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy, UdfLang};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.register_udf_from_file(
    ///     &AdminPolicy::default(),
    ///     "/path/to/my_udf.lua",
    ///     "my_udf.lua",
    ///     UdfLang::Lua,
    /// ).await {
    ///     Ok(task) => { /* wait for task.wait_till_complete(None).await */ }
    ///     Err(err) => eprintln!("Failed to register UDF from file: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn register_udf_from_file(
        &self,
        policy: &AdminPolicy,
        client_path: &str,
        server_path: &str,
        language: UdfLang,
    ) -> Result<RegisterTask> {
        let path = Path::new(client_path);
        let mut file = File::open(&path).await?;
        let mut udf_body: Vec<u8> = vec![];
        file.read_to_end(&mut udf_body).await?;

        self.register_udf(policy, &udf_body, server_path, language)
            .await
    }

    /// Removes a UDF package from the cluster.
    ///
    /// # Arguments
    ///
    /// * `policy`: the admin policy (timeout).
    /// * `server_path`: the name of the package on the server, for example
    ///   `"example.lua"`.
    ///
    /// # Returns
    ///
    /// `Ok(UdfRemoveTask)`, to poll or wait until no node has the package.
    ///
    /// # Errors
    ///
    /// * An error when the info command fails.
    ///
    /// # See also
    ///
    /// * [`register_udf`](Self::register_udf), [`execute_udf`](Self::execute_udf)
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.remove_udf(&AdminPolicy::default(), "example.lua").await {
    ///     Ok(task) => { /* wait for task.wait_till_complete(None).await */ }
    ///     Err(err) => eprintln!("Failed to remove UDF: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn remove_udf(
        &self,
        policy: &AdminPolicy,
        server_path: &str,
    ) -> Result<UdfRemoveTask> {
        let cmd = format!("udf-remove:filename={server_path};");
        let node = self.cluster.get_random_node()?;
        // Sample response: {"udf-remove:filename=server_path;": "ok"}
        self.send_info_cmd(policy, node, &cmd, "UDF Remove failed")
            .await?;

        Ok(UdfRemoveTask::new(
            Arc::clone(&self.cluster),
            server_path.to_string(),
        ))
    }

    /// Runs a user-defined function on one record and returns its result.
    ///
    /// A UDF call is a write. With a transaction in the policy, the call
    /// runs in the transaction.
    ///
    /// # Arguments
    ///
    /// * `policy`: the write policy (timeout).
    /// * `key`: the key of the record that the UDF works on.
    /// * `package_name`: the name of the UDF package, for example
    ///   `"my_module"`.
    /// * `function_name`: the name of the function to call.
    /// * `args`: the arguments of the function, as [`Value`]s. An empty slice
    ///   means none.
    ///
    /// # Returns
    ///
    /// `Ok(Some(Value))` with the value that the UDF returned, or `Ok(None)`
    /// if the UDF returned nothing.
    ///
    /// # Errors
    ///
    /// * [`ErrorKind::UdfBadResponse`](crate::ErrorKind::UdfBadResponse) when
    ///   the UDF fails or its answer is not valid.
    /// * An error for a network, timeout or server failure.
    ///
    /// # Panics
    ///
    /// Panics if the command ends without an error and without a record.
    ///
    /// # See also
    ///
    /// * [`register_udf`](Self::register_udf), [`remove_udf`](Self::remove_udf)
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::*;
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let key = as_key!("test", "test", "mykey");
    /// match client.execute_udf(
    ///     &WritePolicy::default(),
    ///     &key,
    ///     "my_module",
    ///     "my_function",
    ///     &[as_val!(42)],
    /// ).await {
    ///     Ok(Some(val)) => println!("UDF returned: {:?}", val),
    ///     Ok(None) => println!("UDF returned nothing"),
    ///     Err(err) => println!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn execute_udf(
        &self,
        policy: &WritePolicy,
        key: &Key,
        package_name: &str,
        function_name: &str,
        args: &[Value],
    ) -> Result<Option<Value>> {
        let policy = self.cluster.resolve_write(policy);
        let policy = policy.as_ref();
        // A UDF call is a write: its key joins the transaction monitor before
        // the call, as a put's does.
        let _running = match &policy.base_policy.txn {
            Some(txn) => Some(
                crate::txn_monitor::add_key(self.cluster.clone(), &policy.base_policy, txn, key)
                    .await?,
            ),
            None => None,
        };
        let mut command = ExecuteUdfCommand::new(
            policy,
            self.cluster.clone(),
            key,
            package_name,
            function_name,
            args,
        );

        command.execute().await?;

        let record = command.read_command.record.unwrap();

        // User defined functions don't have to return a value.
        if record.bins.is_empty() {
            return Ok(None);
        }

        for (key, value) in &record.bins {
            if key.contains("SUCCESS") {
                return Ok(Some(value.clone()));
            } else if key.contains("FAILURE") {
                return Err(Error::udf_bad_response(value.to_string()));
            }
        }

        Err(Error::udf_bad_response("Invalid UDF return value"))
    }

    /// Runs a query or a scan on the nodes of the cluster and returns a
    /// [`Recordset`]. A statement without a filter is a scan. Background
    /// tasks read the nodes and put the records on a bounded queue, and the
    /// caller takes them from the queue through the record set.
    ///
    /// # Arguments
    ///
    /// * `policy`: query policy (timeouts, max records, record queue size).
    /// * `partition_filter`: the partitions to query: [`PartitionFilter::all`],
    ///   or one made by id, by range or by key, or the cursor of an earlier
    ///   query.
    /// * `statement`: namespace, set, bins and filter ([`Statement`]).
    ///
    /// # Returns
    ///
    /// `Ok(Arc<Recordset>)`, a shared record set. Read it with
    /// [`Recordset::into_stream`]. The record set closes when the stream is
    /// dropped or ends.
    ///
    /// # Delivery guarantee
    ///
    /// **At least once, and no record is lost.** The resume cursor moves only
    /// for a record that the consumer took from the queue. A query from
    /// [`Recordset::partition_filter`], after a record set that closed early,
    /// gets every record that was not delivered. A record can arrive twice
    /// in two cases. In the first, a retry round reads a range again while
    /// copies of its records are still in the queue. In the second, the
    /// record set has several consumers, and a resumed query reads a record
    /// again that one consumer delivered ahead of the gap of another. The
    /// size of the queue bounds both cases. For exactly-once delivery, use
    /// [`query_foreach`](Self::query_foreach). It has no queue: it calls a
    /// callback, and moves the cursor when the callback returns.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument`, before it asks a node, when the
    /// statement is invalid (an aggregation with an empty package or
    /// function name, or Top-K options that do not fit the statement, the
    /// policy or the cluster). It also fails when the partition filter is
    /// invalid. An error of a node arrives through the record set.
    ///
    /// # See also
    ///
    /// * [`Statement`], [`PartitionFilter`], [`Recordset`]
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # extern crate aerospike;
    /// # use aerospike::*;
    /// # use futures::stream::StreamExt;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or(String::from("127.0.0.1:3000"));
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let stmt = Statement::new("test", "test", Bins::All);
    /// let mut qp = QueryPolicy::default();
    /// qp.max_records = 1000;
    /// let pf = PartitionFilter::all();
    ///
    /// match client.query(&qp, pf, stmt).await {
    ///     Ok(recordset) => {
    ///         let mut stream = recordset.into_stream();
    ///         let mut count = 0u64;
    ///         while let Some(result) = stream.next().await {
    ///             match result {
    ///                 Ok(_record) => count += 1,
    ///                 Err(err) => println!("Error executing query: {}", err),
    ///             }
    ///         }
    ///         println!("Records: {}", count);
    ///     }
    ///     Err(err) => println!("Failed to execute query: {}", err),
    /// }
    /// # }
    /// ```
    // Spawns the per-partition workers on the caller's runtime and may grow a
    // server round trip; the call shape must not change when it does.
    #[allow(clippy::unused_async)]
    pub async fn query(
        &self,
        policy: &QueryPolicy,
        partition_filter: PartitionFilter,
        statement: Statement,
    ) -> Result<Arc<Recordset>> {
        statement.validate()?;
        let statement = Arc::new(statement);

        let policy = self.cluster.resolve_query(policy);
        let policy = policy.as_ref();
        let nodes: Vec<Arc<Node>> = self.cluster.nodes();
        Self::check_top_k_query(policy, &statement, &nodes, &partition_filter)?;
        let t_policy = policy.clone();
        let tracker = PartitionTracker::new(&t_policy, partition_filter, &nodes)?;

        let recordset = Arc::new(Recordset::new(
            policy.record_queue_size,
            policy.max_records,
            usize::MAX, // will be reset later
            tracker.shared(),
        ));

        let sink = QuerySink::Channel(recordset.queue().clone());
        let close_on_exit = CloseSinkOnExit(sink.clone());
        let cluster = self.cluster.clone();
        // A Top-K statement is ranked on every node and merged in the client
        // by one shared accumulator. An order key without `k` runs as a plain
        // query, which the server refuses when it sees the order-by field.
        let top_k = Self::top_k_accumulator(&statement);
        aerospike_rt::spawn(async move {
            Self::execute_query_timeout(cluster, &t_policy, tracker, statement, sink, None, top_k)
                .await;
            drop(close_on_exit);
        });

        Ok(recordset)
    }

    /// Runs a query or a scan and gives each record to `callback`, not to a
    /// [`Recordset`] stream.
    ///
    /// The callback is `async`. The client calls it **on the task that reads
    /// a node, from up to one task per node at the same time**, with each
    /// record or stream error as a `Result<Record>`. A callback whose future
    /// gives `false` stops the query. There is no queue: the client moves
    /// the resume cursor when the future of a call completes. Delivery is
    /// therefore **exactly once**: a query that was stopped and then resumed
    /// from [`QueryHandle::partition_filter`] loses no record and repeats
    /// none. (The stream API, [`query`](Self::query), delivers at least
    /// once.)
    ///
    /// The callback can await, for example a write or a channel send. While
    /// its future is pending, the client does not read from that node, so a
    /// slow callback slows the server stream of that node. Do not block the
    /// thread in the callback. Calls for one node run one at a time, and
    /// calls for different nodes run in parallel.
    ///
    /// After a call gives `false`, the client does not call the callback
    /// again, with a record or with an error, and it does not ask a node that
    /// it has not asked yet. A call that already runs for another node at
    /// that moment runs to its end. A call that starts in the same instant,
    /// before the client sees the stop, can still occur. A callback that
    /// must not run after its own stop keeps a flag and checks it first. No
    /// record is lost: a query from the cursor gives each record that was
    /// not delivered.
    ///
    /// A callback that panics stops its query in the same way. The client
    /// does not call it again, also not with the error. On Tokio,
    /// [`wait`](QueryHandle::wait) returns the error. On async-std, the
    /// panic continues in the task that waits.
    ///
    /// The returned [`QueryHandle`] can [`wait`](QueryHandle::wait) for the
    /// end of the query or [`cancel`](QueryHandle::cancel) it. A handle that
    /// is dropped leaves the query running.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument`, before it asks a node, when the
    /// statement is invalid or sets Top-K, which only [`query`](Self::query)
    /// supports. It also fails when the partition filter is invalid.
    // Spawns the per-partition workers on the caller's runtime and may grow a
    // server round trip; the call shape must not change when it does.
    #[allow(clippy::unused_async)]
    pub async fn query_foreach<F, Fut>(
        &self,
        policy: &QueryPolicy,
        partition_filter: PartitionFilter,
        statement: Statement,
        callback: F,
    ) -> Result<QueryHandle>
    where
        F: Fn(Result<Record>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = bool> + Send + 'static,
    {
        statement.validate()?;
        Self::reject_top_k_on_callback_query(&statement)?;
        let statement = Arc::new(statement);

        let policy = self.cluster.resolve_query(policy);
        let policy = policy.as_ref();
        let nodes: Vec<Arc<Node>> = self.cluster.nodes();
        // An order key without `k` is left for the server to refuse, but only
        // a node that understands it refuses it; an older one runs the query
        // unranked. The same check `query` makes.
        Self::check_order_by_support(&statement, &nodes)?;
        let t_policy = policy.clone();
        let tracker = PartitionTracker::new(&t_policy, partition_filter, &nodes)?;

        let ctx = Arc::new(CallbackCtx::new(
            Box::new(move |res| Box::pin(callback(res))),
            tracker.shared(),
        ));
        let sink = QuerySink::Callback(Arc::clone(&ctx));
        let close_on_exit = CloseSinkOnExit(sink.clone());
        let cluster = self.cluster.clone();
        let task = aerospike_rt::spawn(async move {
            Self::execute_query_timeout(cluster, &t_policy, tracker, statement, sink, None, None)
                .await;
            drop(close_on_exit);
        });

        Ok(QueryHandle {
            ctx,
            task: Some(task),
        })
    }

    /// Phase 1 of internal server-led query selection (field `44` WHERE explain).
    ///
    /// Not part of the end-user query API; bindings use this to implement
    /// two-phase explain → execute inside a single query operation.
    ///
    /// **Caller responsibility:** the binding layer must gate on
    /// [`Version::supports_query_selection`](crate::Version::supports_query_selection)
    /// (via a cluster node's [`Node::version`](crate::Node::version)) before
    /// calling this method. This function does not re-check cluster capability.
    ///
    #[doc(hidden)]
    pub async fn query_explain(
        &self,
        policy: &QueryPolicy,
        namespace: &str,
        set_name: Option<&str>,
        ael: &str,
        index_name_hint: Option<&str>,
        explain_where_flags: Option<u8>,
    ) -> Result<QueryPlan> {
        if namespace.is_empty() {
            return Err(Error::invalid_argument("Empty namespace"));
        }
        if self.cluster.nodes().is_empty() {
            return Err(Error::no_more_connections());
        }

        let flags = explain_where_flags.unwrap_or(FLAG_EXPLAIN);
        if flags & FLAG_HARD_HINT != 0 && index_name_hint.is_none_or(str::is_empty) {
            return Err(Error::invalid_argument(
                "HARD_HINT requires a non-empty index name hint",
            ));
        }

        let explain_where_bytes = QueryWhereWire::for_explain_with_flags(flags, ael)?;
        let policy = self.cluster.resolve_query(policy);
        QueryExplainCommand::new(
            self.cluster.clone(),
            policy.as_ref(),
            namespace.to_owned(),
            set_name.map(str::to_owned),
            explain_where_bytes,
            index_name_hint.map(str::to_owned),
        )
        .execute()
        .await
    }

    /// Phase 2 of internal server-led query selection (execute using a server plan).
    ///
    /// Not part of the end-user query API; bindings call this after phase 1
    /// ([`Self::query_explain`]) with a plan that is not filtered out.
    ///
    /// **Caller responsibility:** capability gating via
    /// [`Version::supports_query_selection`](crate::Version::supports_query_selection);
    /// do not call with a filtered-out plan (orchestration belongs in the binding layer).
    #[doc(hidden)]
    // Spawns the per-partition workers on the caller's runtime and may grow a
    // server round trip; the call shape must not change when it does.
    #[allow(clippy::unused_async)]
    pub async fn query_with_plan(
        &self,
        policy: &QueryPolicy,
        partition_filter: PartitionFilter,
        mut statement: Statement,
        plan: QueryPlan,
    ) -> Result<Arc<Recordset>> {
        if plan.is_filtered_out() {
            return Err(Error::server_error_bare(ResultCode::FilteredOut));
        }

        statement.filter = plan.filter_for_execute()?;

        let execute_where = Some(Arc::from(plan.into_execute_where_bytes()));
        statement.validate()?;
        let statement = Arc::new(statement);

        let policy = self.cluster.resolve_query(policy);
        let policy = policy.as_ref();
        let nodes: Vec<Arc<Node>> = self.cluster.nodes();
        // The same Top-K checks as `query`: a server plan changes the filter,
        // not what a ranked query needs from the policy, the nodes and the
        // partition filter.
        Self::check_top_k_query(policy, &statement, &nodes, &partition_filter)?;
        let t_policy = policy.clone();
        let tracker = PartitionTracker::new(&t_policy, partition_filter, &nodes)?;

        let recordset = Arc::new(Recordset::new(
            policy.record_queue_size,
            policy.max_records,
            usize::MAX, // will be reset later
            tracker.shared(),
        ));

        let sink = QuerySink::Channel(recordset.queue().clone());
        let close_on_exit = CloseSinkOnExit(sink.clone());
        let cluster = self.cluster.clone();
        let top_k = Self::top_k_accumulator(&statement);
        aerospike_rt::spawn(async move {
            Self::execute_query_timeout(
                cluster,
                &t_policy,
                tracker,
                statement,
                sink,
                execute_where,
                top_k,
            )
            .await;
            drop(close_on_exit);
        });

        Ok(recordset)
    }

    /// Runs a stream UDF aggregation query and returns a [`ResultSet`] with
    /// the aggregated values. Requires the `lua` feature.
    ///
    /// The UDF must be registered on the server (see
    /// [`Client::register_udf`]), **and** the client must have its source.
    /// An aggregation runs in two parts. Each node runs the first stream
    /// operations (`map`, `filter`, `aggregate`) and sends its partial
    /// results. The client runs the other operations, from the first
    /// `reduce`, in an embedded Lua 5.4 interpreter and makes the final
    /// result.
    ///
    /// The client reads `<package_name>.lua` from the directory that
    /// [`crate::lua::set_lua_path`] sets (default `"udf"`), unless
    /// [`crate::lua::register_package`] registered the source in memory.
    ///
    /// An aggregation query has no retries: the client ignores
    /// `max_retries`. A partition that the client reads again could give
    /// the same partial result twice.
    ///
    /// # Arguments
    ///
    /// * `policy`: query policy. [`QueryPolicy::record_queue_size`] is also
    ///   the size of the result queue.
    /// * `statement`: namespace, set, bins and filter ([`Statement`]).
    /// * `package_name`: UDF package (module) name.
    /// * `function_name`: stream UDF function to call.
    /// * `function_args`: arguments for the UDF function. Can be empty.
    ///
    /// # Errors
    ///
    /// Fails with `InvalidArgument` when the package name or the function
    /// name is empty, or when the statement has an order key or Top-K. An
    /// error of a node or of the Lua code arrives through the result set.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::*;
    /// # use futures::StreamExt;
    /// # async fn example(client: &Client) -> Result<()> {
    /// aerospike::lua::set_lua_path("tests/udf");
    ///
    /// let stmt = Statement::new("test", "test", Bins::All);
    /// let rs = client
    ///     .query_aggregate(
    ///         &QueryPolicy::default(),
    ///         stmt,
    ///         "sum_example",
    ///         "sum_single_bin",
    ///         &[as_val!("score")],
    ///     )
    ///     .await?;
    /// let mut stream = rs.into_stream();
    /// while let Some(value) = stream.next().await {
    ///     println!("aggregation result: {:?}", value?);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "lua")]
    pub async fn query_aggregate(
        &self,
        policy: &QueryPolicy,
        mut statement: Statement,
        package_name: &str,
        function_name: &str,
        function_args: &[Value],
    ) -> Result<Arc<ResultSet>> {
        use futures::StreamExt;

        statement.set_aggregate_function(package_name, function_name, function_args);
        statement.validate()?;
        Self::reject_top_k_on_aggregation(&statement)?;

        // Disable retries: a retried partition would re-send partial
        // results that were already fed into the aggregation.
        let mut policy = self.cluster.resolve_query(policy).into_owned();
        policy.base_policy.max_retries = 0;

        let result_set = Arc::new(ResultSet::new(policy.record_queue_size));
        let recordset = self
            .query(&policy, PartitionFilter::all(), statement)
            .await?;

        // Server partials -> Lua input stream. Sized like the Java
        // client's input queue.
        let (input_tx, input_rx) = async_channel::bounded::<Value>(500);
        // Lua output stream -> ResultSet pump.
        let (output_tx, output_rx) =
            async_channel::bounded::<Value>(policy.record_queue_size.max(1));
        // Completion/error signal from the Lua pipeline task.
        let (done_tx, done_rx) = async_channel::bounded::<Result<()>>(1);

        // The pipeline runs as an ordinary executor task: mlua's async API
        // makes `stream.read`/`stream.write` await points, so no OS thread
        // is tied up per aggregation.
        let package = package_name.to_owned();
        let function = function_name.to_owned();
        let args: Vec<Value> = function_args.to_vec();
        aerospike_rt::spawn(async move {
            use futures::FutureExt;
            // `output_tx` moves into the pipeline and is dropped when it
            // completes, which ends the output pump below.
            let result = std::panic::AssertUnwindSafe(crate::lua::run_aggregate_pipeline(
                &package, &function, args, input_rx, output_tx,
            ))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                Err(Error::client_error(
                    "Lua aggregation task panicked".to_string(),
                ))
            });
            let _ = done_tx.send(result).await;
        });

        // Pump 1: feed the per-record partial results from the server
        // nodes into the Lua input stream. Dropping `input_tx` closes the
        // input stream, which `stream_iterator` reads as end-of-stream.
        let feed_rs = result_set.queue().clone();
        aerospike_rt::spawn(async move {
            let mut records = recordset.into_stream();
            while let Some(item) = records.next().await {
                let partial = item.and_then(Self::extract_aggregate_value);
                match partial {
                    Ok(value) => {
                        if input_tx.send(value).await.is_err() {
                            // Lua side went away (error/panic); done_rx reports it.
                            break;
                        }
                    }
                    Err(err) => {
                        let _ = feed_rs.push(Err(err)).await;
                        break;
                    }
                }
            }
        });

        // Pump 2: forward the Lua output values to the ResultSet, then
        // surface any pipeline error and close the set.
        let out_rs = result_set.queue().clone();
        aerospike_rt::spawn(async move {
            while let Ok(value) = output_rx.recv().await {
                if out_rs.push(Ok(value)).await.is_err() {
                    break;
                }
            }
            match done_rx.recv().await {
                Ok(Err(err)) => {
                    let _ = out_rs.push(Err(err)).await;
                }
                Ok(Ok(())) => {}
                Err(_) => {
                    let _ = out_rs
                        .push(Err(Error::client_error(
                            "Lua aggregation task terminated unexpectedly".to_string(),
                        )))
                        .await;
                }
            }
            out_rs.close();
        });

        Ok(result_set)
    }

    /// Extract the aggregation partial result from a server record: a
    /// single bin named `SUCCESS` carries the value; `FAILURE` carries a
    /// server-side UDF error message.
    #[cfg(feature = "lua")]
    fn extract_aggregate_value(mut record: Record) -> Result<Value> {
        if let Some(value) = record.bins.swap_remove("SUCCESS") {
            return Ok(value);
        }
        if let Some(reason) = record.bins.swap_remove("FAILURE") {
            return Err(Error::server_error_with_message(
                ResultCode::QueryGeneric,
                format!("aggregation UDF failed on the server: {reason}"),
            ));
        }
        Err(Error::bad_response(format!(
            "aggregation record is missing the SUCCESS bin (bins: {:?})",
            record.bins.keys().collect::<Vec<_>>()
        )))
    }

    /// Applies the operations of the statement to every matching record, as
    /// a background job on the server. The client sends the command to every
    /// node and returns an [`ExecuteTask`] that reports the progress of the
    /// job.
    ///
    /// The filter of the statement selects the records. Without a filter,
    /// the job applies to every record in the namespace and set (a scan).
    /// The operations come from [`Statement::set_operations`]. Use write
    /// operations only.
    ///
    /// # Errors
    ///
    /// A statement without operations fails with `ParameterError`, and one
    /// with an order key or Top-K fails with `InvalidArgument`. In both
    /// cases the client sends nothing.
    ///
    /// An error is in doubt ([`Error::in_doubt`](crate::Error::in_doubt))
    /// when the job may run on a node: a node got the request and did not
    /// answer, or another node took the job. An error that is not in doubt
    /// means that no node runs the job.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::*;
    /// # async fn example(client: &Client) -> Result<()> {
    /// let wpolicy = WritePolicy::default();
    /// let mut statement = Statement::new("ns", "set", Bins::All);
    /// statement.set_operations([operations::put(&Bin::new("bin", Value::Int(42)))]);
    /// let task = client.query_operate(&wpolicy, statement).await?;
    /// task.wait_till_complete(None).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_operate(
        &self,
        write_policy: &WritePolicy,
        statement: Statement,
    ) -> Result<ExecuteTask> {
        if statement.operations.as_ref().is_none_or(Vec::is_empty) {
            return Err(Error::server_error_with_message(
                ResultCode::ParameterError,
                "no operations defined",
            ));
        }
        statement.validate()?;
        Self::reject_top_k_on_background_query(&statement)?;
        let write_policy = self.cluster.resolve_write(write_policy);
        let write_policy = write_policy.as_ref();
        let nodes = self.cluster.nodes();
        if nodes.is_empty() {
            return Err(Error::connection("No connections available".to_string()));
        }

        let task_id: u64 = rand::random();
        let scan = statement.filter().is_none();

        let mut last_err: Option<Error> = None;
        let mut started = false;
        for node in &nodes {
            let mut cmd = ServerCommand::new(
                node.clone(),
                write_policy,
                &statement,
                task_id,
                self.cluster.clone(),
            );
            match cmd.execute().await {
                Ok(()) => started = true,
                Err(err) => last_err = Some(err),
            }
        }

        if let Some(err) = last_err {
            return Err(Self::background_failure(err, started));
        }

        Ok(ExecuteTask::new(self.cluster.clone(), task_id, scan))
    }

    /// Applies a user-defined function to every record that matches the
    /// statement, as a background job on the server. The server returns no
    /// records. The call returns before the job ends: use the returned
    /// [`ExecuteTask`] to wait for the end.
    ///
    /// Without a filter on the statement, the job applies the UDF to every
    /// record in the namespace and set (a scan).
    ///
    /// # Arguments
    ///
    /// * `write_policy`: policy for the background writes.
    /// * `statement`: namespace, set and optional filter.
    /// * `package_name`: UDF package name on the server (registered with
    ///   [`Client::register_udf`]).
    /// * `function_name`: UDF function to call.
    /// * `args`: arguments for the UDF function. Can be empty.
    ///
    /// # Errors
    ///
    /// An empty package name or function name, or a statement with an order
    /// key or Top-K, fails with `InvalidArgument`. The client then sends
    /// nothing.
    ///
    /// An error is in doubt ([`Error::in_doubt`](crate::Error::in_doubt))
    /// when the job may run on a node: a node got the request and did not
    /// answer, or another node took the job. An error that is not in doubt
    /// means that no node runs the job.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::*;
    /// # async fn example(client: &Client) -> Result<()> {
    /// let wpolicy = WritePolicy::default();
    /// let statement = Statement::new("ns", "set", Bins::All);
    /// let task = client.query_execute_udf(
    ///     &wpolicy,
    ///     statement,
    ///     "my_udf_package",
    ///     "my_function",
    ///     &[as_val!(42)],
    /// ).await?;
    /// task.wait_till_complete(None).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn query_execute_udf(
        &self,
        write_policy: &WritePolicy,
        mut statement: Statement,
        package_name: &str,
        function_name: &str,
        args: &[Value],
    ) -> Result<ExecuteTask> {
        Self::reject_top_k_on_background_query(&statement)?;
        statement.set_aggregate_function(package_name, function_name, args);
        statement.validate()?;
        let write_policy = self.cluster.resolve_write(write_policy);
        let write_policy = write_policy.as_ref();
        let nodes = self.cluster.nodes();
        if nodes.is_empty() {
            return Err(Error::connection("No connections available".to_string()));
        }

        let task_id: u64 = rand::random();
        let scan = statement.filter().is_none();

        let mut last_err: Option<Error> = None;
        let mut started = false;
        for node in &nodes {
            let mut cmd = ServerCommand::new_udf(
                node.clone(),
                write_policy,
                &statement,
                task_id,
                self.cluster.clone(),
            );
            match cmd.execute().await {
                Ok(()) => started = true,
                Err(err) => last_err = Some(err),
            }
        }

        if let Some(err) = last_err {
            return Err(Self::background_failure(err, started));
        }

        Ok(ExecuteTask::new(self.cluster.clone(), task_id, scan))
    }

    /// The error of a background query that a node did not take. The job is
    /// sent to every node, so when another node took it the job is running
    /// there and records may change: the error is in doubt, whatever this
    /// node answered.
    fn background_failure(mut error: Error, started_elsewhere: bool) -> Error {
        if started_elsewhere {
            error.force_in_doubt();
        }
        error
    }

    async fn execute_query_timeout(
        cluster: Arc<Cluster>,
        policy: &QueryPolicy,
        tracker: PartitionTracker,
        statement: Arc<Statement>,
        sink: QuerySink,
        execute_where: Option<Arc<[u8]>>,
        top_k: Option<Arc<parking_lot::Mutex<TopKAccumulator>>>,
    ) {
        if policy.total_timeout() > 0 {
            let timed_sink = sink.clone();
            if aerospike_rt::timeout(
                Duration::from_millis(u64::from(policy.total_timeout())),
                Self::execute_query(
                    cluster,
                    policy,
                    tracker,
                    statement,
                    sink,
                    execute_where.clone(),
                    top_k,
                ),
            )
            .await
            .is_err()
            {
                timed_sink
                    .fatal(Error::timeout("Timeout".to_string()))
                    .await;
            }
        } else {
            Self::execute_query(
                cluster,
                policy,
                tracker,
                statement,
                sink,
                execute_where,
                top_k,
            )
            .await;
        }
    }

    /// Runs the query rounds. With `top_k`, every node ranks its rows into the
    /// shared accumulator and the merged result is delivered once the last
    /// round completes; a node that lacks Top-K support fails the query.
    async fn execute_query(
        cluster: Arc<Cluster>,
        policy: &QueryPolicy,
        mut tracker: PartitionTracker,
        statement: Arc<Statement>,
        sink: QuerySink,
        execute_where: Option<Arc<[u8]>>,
        top_k: Option<Arc<parking_lot::Mutex<TopKAccumulator>>>,
    ) {
        let namespace = statement.namespace.clone();
        // Exponential backoff between whole-cluster retry rounds: the sleep
        // interval starts at `sleep_between_retries` and grows by
        // `sleep_multiplier` after each round, mirroring the Go client's
        // scan/query executors.
        let sleep_multiplier = policy.base_policy.sleep_multiplier();
        let mut sleep_interval = policy.base_policy.sleep_between_retries();
        loop {
            let mut timed_out = false;
            let mut faulted = false;
            let mut top_k_stopped = false;
            // A node failed in a way no other round gets past.
            let mut failed = false;
            {
                if let Err(e) = tracker.assign_partitions_to_nodes(&cluster, &namespace) {
                    sink.fatal(e).await;
                    tracker.round_not_assigned();
                    return;
                }

                // Taken by value: each set is *moved* into its node's task and
                // comes back in the join value, so the compiler — not the
                // protocol's word — guarantees one writer at a time.
                let list = tracker.take_node_partitions();
                let mut handles = Vec::with_capacity(list.len());
                sink.set_instances(list.len() + 1); // +1 is for the async executor

                // used for join errors
                let err_sink = sink.clone();

                // A node that joined since the query started may predate
                // Top-K; it would run a plain query and return unranked rows.
                if top_k.is_some() && !Self::nodes_support_top_k(&list) {
                    tracker.restore_node_partitions(list);
                    sink.fatal(Self::top_k_unsupported_error()).await;
                    return;
                }

                if sink.is_active() {
                    let semaphore = Arc::new(Semaphore::new(if policy.max_concurrent_nodes == 0 {
                        MAX_PERMITS
                    } else {
                        policy.max_concurrent_nodes
                    }));

                    for node_partition in list {
                        let semaphore = semaphore.clone();
                        let sink = sink.clone();
                        let policy = policy.clone();
                        let statement = statement.clone();
                        let cluster = cluster.clone();
                        let execute_where = execute_where.clone();
                        let top_k = top_k.clone();
                        let handle = aerospike_rt::spawn(async move {
                            let permit = semaphore.acquire().await;
                            // The query may have been stopped while this
                            // node waited for its turn: it is not asked.
                            let stopped = !sink.is_active();
                            // QueryCommand handles both filtered queries
                            // and filterless scans — set_query writes
                            // the filter fields conditionally.
                            let mut cmd = QueryCommand::new(
                                &policy,
                                statement,
                                sink,
                                node_partition,
                                cluster,
                                top_k,
                                execute_where,
                            );
                            let result = if stopped {
                                Err(Error::stream_terminated(None))
                            } else {
                                cmd.execute().await
                            };

                            drop(permit);
                            // Handed back on every path, error included, so a
                            // failed node still reports what it read and which
                            // of its partitions need retrying.
                            (result, cmd.into_node_partitions())
                        });

                        handles.push(handle);
                    }

                    let mut returned = Vec::with_capacity(handles.len());
                    for outcome in futures::future::join_all(handles).await {
                        // Unwrap the runtime's join wrapper: tokio reports a
                        // panicked or cancelled task here, async-std propagates
                        // the panic instead.
                        #[cfg(feature = "rt-tokio")]
                        let outcome = match outcome {
                            Ok(outcome) => outcome,
                            Err(e) => {
                                // The task died: a panic, in the callback
                                // of the caller or in the client. Another
                                // round would run the same code on the same
                                // records, so the query ends here, as it
                                // does in the Java client when a callback
                                // throws. Its cursor is not done: what that
                                // task had not read is still to read.
                                failed = true;
                                tracker.partition_error();
                                err_sink.task_died(Error::client_error(e.to_string())).await;
                                continue;
                            }
                        };

                        let (result, node_partition) = outcome;
                        let reply_lost = node_partition.top_k_reply_lost;
                        if let Err(e) = result {
                            match NodeFailure::classify(top_k.is_some(), reply_lost, &e) {
                                NodeFailure::Retry => {
                                    timed_out = true;
                                    // The node stream's one attempt failed in
                                    // a way another round may get past. What
                                    // comes back is the command loop's wrapper
                                    // around the failure itself (a socket
                                    // timeout, a refused connection, a server
                                    // TIMEOUT), which is what the tracker
                                    // keeps: if the rounds run out, the error
                                    // says which node failed and how, round by
                                    // round.
                                    tracker.add_error(e.into_cause().unwrap_or_else(|e| e));
                                    // The next round asks the next replica for
                                    // this node's partitions.
                                    PartitionTracker::mark_retry_sequence(&node_partition);
                                }
                                // A cancelled or aborted stream: its
                                // partitions still hold undelivered records,
                                // so the round must not be treated as cleanly
                                // complete — the cursor's `done` flag is a
                                // promise that a resume has nothing left to
                                // fetch.
                                NodeFailure::Terminated => {
                                    faulted = true;
                                    PartitionTracker::mark_rerun(&node_partition);
                                    tracker.partition_error();
                                    err_sink.err(e).await;
                                }
                                // The query ends here, with this error, and
                                // its cursor is not done: the partitions of
                                // this node were not read to their end.
                                NodeFailure::Fatal => {
                                    failed = true;
                                    tracker.partition_error();
                                    // The caller gets the node's answer,
                                    // not the timeout the command loop
                                    // wraps a `KEY_BUSY` in.
                                    let e = if matches!(e.kind(), ErrorKind::Timeout) {
                                        e.into_cause().unwrap_or_else(|e| e)
                                    } else {
                                        e
                                    };
                                    err_sink.fatal(e).await;
                                }
                                // One error to the app, no rows from other
                                // nodes.
                                NodeFailure::TopKStopped => {
                                    tracker.partition_error();
                                    if !top_k_stopped {
                                        top_k_stopped = true;
                                        err_sink.fatal(e).await;
                                    }
                                }
                            }
                        }
                        returned.push(node_partition);
                    }
                    tracker.restore_node_partitions(returned);
                } else {
                    tracker.restore_node_partitions(list);
                }
            };

            // A stopped Top-K sends no partial rows and runs no next round.
            // Neither does a query a node failed for good: asking whether
            // the round is complete would mark the cursor done.
            if top_k_stopped || failed {
                return;
            }

            let done = tracker.is_complete(policy, timed_out, faulted);
            match (done, sink.is_active()) {
                (Ok(true), true) => {
                    if let Some(accumulator) = &top_k {
                        let results = accumulator.lock().take_results();
                        Self::push_top_k_results(results, &sink).await;
                    }
                    return;
                }
                (Ok(_), false) => return,
                // The caller stopped the query: running out of rounds or of
                // time is not its end, and there is no one to tell.
                (Err(_), false) => {
                    tracker.partition_error();
                    return;
                }
                (Err(e), true) => {
                    tracker.partition_error();
                    sink.fatal(e).await;
                    return;
                }
                _ => (),
            }

            if let Some(interval) = sleep_interval {
                sleep(interval).await;
                sleep_interval = Some(crate::commands::retry_rules::next_retry_interval(
                    interval,
                    sleep_multiplier,
                ));
            }

            sink.reset_task_id();
        }
    }

    /// Rejects Top-K options on an aggregation. The nodes stream partial
    /// results of the stream UDF, not records, so ranking them client-side
    /// means nothing; `query`, which the aggregation runs on, would accept
    /// the statement and do exactly that.
    #[cfg_attr(not(feature = "lua"), allow(dead_code))]
    fn reject_top_k_on_aggregation(statement: &Statement) -> Result<()> {
        if statement.has_order_by() || statement.has_top_k() {
            return Err(Error::invalid_argument(
                "order_by is incompatible with aggregate UDFs; use the UDF's own reduce stage"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Rejects Top-K options on background queries.
    fn reject_top_k_on_background_query(statement: &Statement) -> Result<()> {
        if statement.has_order_by() || statement.has_top_k() {
            return Err(Error::invalid_argument(
                "order_by/top_k is only valid on foreground (SELECT-style) queries; background \
                 (UPDATE-style) queries do not produce a result stream"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// The Top-K checks every record-returning query entry point runs on its
    /// resolved policy, before the tracker is built: a Top-K statement needs
    /// bin data and no `max_records`, an order key needs every node to
    /// understand it, and a ranked query cannot continue from a cursor.
    /// `query` and `query_with_plan` both call this; a check added here
    /// covers the server-planned path too.
    fn check_top_k_query(
        policy: &QueryPolicy,
        statement: &Statement,
        nodes: &[Arc<Node>],
        partition_filter: &PartitionFilter,
    ) -> Result<()> {
        Self::validate_top_k_policy(policy, statement)?;
        Self::check_order_by_support(statement, nodes)?;
        if statement.has_top_k() {
            Self::reject_resumed_top_k_filter(partition_filter)?;
        }
        Ok(())
    }

    fn validate_top_k_policy(policy: &QueryPolicy, statement: &Statement) -> Result<()> {
        if !statement.has_top_k() {
            return Ok(());
        }
        if !policy.include_bin_data || statement.bins.is_none() {
            return Err(Error::invalid_argument(
                "Top-K is incompatible with include_bin_data=false".to_string(),
            ));
        }
        if policy.max_records != 0 {
            return Err(Error::invalid_argument(
                "Top-K is incompatible with max_records".to_string(),
            ));
        }
        Ok(())
    }

    fn top_k_unsupported_error() -> Error {
        Error::invalid_argument(
            "order_by/top_k is not supported by all nodes in the cluster".to_string(),
        )
    }

    /// An order key without `k` is left for the server to refuse, but a node
    /// that predates Top-K skips the field and runs a plain query, so a
    /// cluster with such a node fails up front.
    fn check_order_by_support(statement: &Statement, nodes: &[Arc<Node>]) -> Result<()> {
        if statement.has_order_by()
            && (nodes.is_empty() || !nodes.iter().all(|node| node.version().supports_query_top_k()))
        {
            return Err(Self::top_k_unsupported_error());
        }
        Ok(())
    }

    /// A Top-K query ranks the whole set; it cannot continue from a cursor.
    fn reject_resumed_top_k_filter(filter: &PartitionFilter) -> Result<()> {
        let resumed = filter.digest.is_some()
            || filter.partitions.as_ref().is_some_and(|parts| {
                parts
                    .iter()
                    .filter_map(crate::query::PartitionSlot::get)
                    .any(|part| part.lock().digest.is_some())
            });
        if resumed {
            return Err(Error::invalid_argument(
                "Top-K can't resume a partition filter from an earlier query".to_string(),
            ));
        }
        Ok(())
    }

    fn nodes_support_top_k(node_partitions: &[NodePartitions]) -> bool {
        node_partitions
            .iter()
            .all(|np| np.node.version().supports_query_top_k())
    }

    /// Top-K ranks once every node has answered, so it cannot deliver inline.
    fn reject_top_k_on_callback_query(statement: &Statement) -> Result<()> {
        if statement.has_top_k() {
            return Err(Error::invalid_argument(
                "Top-K is only supported by Client::query".to_string(),
            ));
        }
        Ok(())
    }

    /// The accumulator a Top-K statement's node commands share; `None` for a
    /// plain query.
    fn top_k_accumulator(
        statement: &Statement,
    ) -> Option<Arc<parking_lot::Mutex<TopKAccumulator>>> {
        statement.top_k.map(|k| {
            Arc::new(parking_lot::Mutex::new(TopKAccumulator::new(
                statement.order_by.clone(),
                k as usize,
            )))
        })
    }

    /// Delivers the merged, best-first records. A Top-K result moves no resume
    /// cursor, so the entries carry no delivery stamp.
    async fn push_top_k_results(records: Vec<Record>, sink: &QuerySink) {
        match sink {
            QuerySink::Channel(rs) => {
                let batch: Vec<StreamEntry> = records
                    .into_iter()
                    .map(|record| StreamEntry {
                        result: Ok(record),
                        bval: None,
                        stamp: None,
                    })
                    .collect();
                let _ = rs.push_batch(batch).await;
            }
            QuerySink::Callback(ctx) => {
                for record in records {
                    if !ctx.call(Ok(record)).await {
                        sink.close();
                        break;
                    }
                }
            }
        }
    }

    /// Sets the XDR filter of a datacenter and namespace. The filter
    /// expression selects the records that XDR ships to the datacenter.
    /// `None` removes the current filter from the server.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `datacenter`: XDR datacenter name.
    /// * `namespace`: namespace that the filter applies to.
    /// * `filter_expression`: expression that selects the records to ship.
    ///   `None` removes the current filter.
    ///
    /// # Errors
    ///
    /// Fails when the client has no active node, when the node refuses the
    /// command (an invalid expression, for example), or when the node does
    /// not answer it.
    ///
    /// # See also
    ///
    /// * [`Expression`](crate::expressions::Expression)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// // Remove XDR filter for a datacenter/namespace (pass None)
    /// match client.set_xdr_filter(
    ///     &AdminPolicy::default(),
    ///     "DC1",
    ///     "test",
    ///     None,
    /// ).await {
    ///     Ok(()) => { /* filter cleared */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn set_xdr_filter(
        &self,
        policy: &AdminPolicy,
        datacenter: &str,
        namespace: &str,
        filter_expression: Option<&Expression>,
    ) -> Result<()> {
        let node = self.cluster.get_random_node()?;

        let cmd = if let Some(expression) = filter_expression {
            let size = expression.size()?;
            let mut buf = Buffer::new(0);
            buf.resize_buffer(size)?;
            expression.pack(&mut Some(&mut buf))?;
            let exp_str = BASE64.encode(&buf.data_buffer);

            format!("xdr-set-filter:dc={datacenter};namespace={namespace};exp={exp_str}")
        } else {
            format!("xdr-set-filter:dc={datacenter};namespace={namespace};exp=null")
        };

        self.send_info_cmd(policy, node, &cmd, "Error setting XDR filter")
            .await
    }

    /// Removes every record of a set, or of a whole namespace.
    ///
    /// This is much faster than deleting the records one at a time. It needs
    /// Aerospike Server 3.12 or later. See
    /// <https://www.aerospike.com/docs/reference/info#truncate>.
    ///
    /// An empty `set_name` (`""`) truncates every set in `namespace`.
    ///
    /// `before_nanos` is a last-update time in nanoseconds since the Unix
    /// epoch (1970-01-01). When it is greater than zero, the server deletes
    /// only the records that were last updated before that time. Zero
    /// deletes every record.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `namespace`: namespace to truncate.
    /// * `set_name`: set name, or `""` for every set in the namespace.
    /// * `before_nanos`: when greater than zero, delete only records last
    ///   updated before this time (nanoseconds since the epoch). `0` deletes
    ///   all.
    ///
    /// # Errors
    ///
    /// Fails when the client has no active node, when the node refuses the
    /// command, or when the node does not answer it.
    ///
    /// # See also
    ///
    /// * [Truncate reference](https://www.aerospike.com/docs/reference/info#truncate)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// // Truncate all records in set "myset" in namespace "test"
    /// match client.truncate(&AdminPolicy::default(), "test", "myset", 0).await {
    ///     Ok(()) => { /* truncate completed */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn truncate(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        before_nanos: i64,
    ) -> Result<()> {
        let mut cmd = String::with_capacity(160);
        if set_name.is_empty() {
            cmd.push_str("truncate-namespace:namespace=");
        } else {
            cmd.push_str("truncate:namespace=");
        }
        cmd.push_str(namespace);

        if !set_name.is_empty() {
            cmd.push_str(";set=");
            cmd.push_str(set_name);
        }

        if before_nanos > 0 {
            cmd.push_str(";lut=");
            write!(cmd, "{before_nanos}").unwrap();
        }

        let node = self.cluster.get_random_node()?;
        self.send_info_cmd(policy, node, &cmd, "Error truncating ns/set")
            .await
    }

    /// Creates a secondary index on a bin. The call returns before the
    /// server has built the index: wait on the returned task.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `namespace`: namespace of the index.
    /// * `set_name`: set name. Empty for an index on the whole namespace.
    /// * `bin_name`: bin to index.
    /// * `index_name`: unique name of the index.
    /// * `index_type`: [`IndexType`] (for example `Numeric` or `String`).
    /// * `collection_index_type`: [`CollectionIndexType`], for an index on
    ///   list or map elements.
    /// * `ctx`: optional [`CdtContext`](crate::operations::CdtContext) path
    ///   to a nested list or map.
    ///
    /// # Returns
    ///
    /// `Ok(IndexTask)`. Use it to wait until the index is built (see
    /// [`Task::wait_till_complete`](crate::Task::wait_till_complete)).
    ///
    /// # Errors
    ///
    /// Fails when the client has no active node, when the node refuses the
    /// command (the index exists already, or a parameter is invalid), or
    /// when the node does not answer it.
    ///
    /// # See also
    ///
    /// * [`create_index_using_expression`](Self::create_index_using_expression),
    ///   [`drop_index`](Self::drop_index), [`IndexTask`](crate::task::IndexTask)
    ///
    /// # Examples
    ///
    /// This example creates the index `idx_foo_bar_baz` in namespace `foo`,
    /// on set `bar` and bin `baz`:
    ///
    /// ```rust,edition2021
    /// # extern crate aerospike;
    /// # use aerospike::*;
    /// # use std::env;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = env::var("AEROSPIKE_HOSTS").unwrap_or(String::from("127.0.0.1:3000"));
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let policy = AdminPolicy::default();
    ///
    /// match client.create_index_on_bin(
    ///     &policy, "foo", "bar", "baz",
    ///     "idx_foo_bar_baz", IndexType::Numeric, CollectionIndexType::Default, None,
    /// ).await {
    ///     Err(err) => println!("Failed to create index: {}", err),
    ///     Ok(task) => { /* wait for task with task.wait_till_complete(None).await */ }
    /// }
    /// # }
    /// ```
    pub async fn create_index_on_bin(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        bin_name: &str,
        index_name: &str,
        index_type: IndexType,
        collection_index_type: CollectionIndexType,
        ctx: Option<&[CdtContext]>,
    ) -> Result<IndexTask> {
        self.create_index(
            policy,
            namespace,
            set_name,
            bin_name,
            index_name,
            index_type,
            collection_index_type,
            None,
            ctx,
        )
        .await
    }

    /// Creates a secondary index on an expression. The call returns before
    /// the server has built the index: wait on the returned task.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `namespace`: namespace of the index.
    /// * `set_name`: set name. Empty for an index on the whole namespace.
    /// * `index_name`: unique name of the index.
    /// * `index_type`: [`IndexType`] (for example `Numeric` or `String`).
    /// * `collection_index_type`: [`CollectionIndexType`].
    /// * `expression`: the [`Expression`](crate::expressions::Expression)
    ///   that the server indexes.
    ///
    /// # Returns
    ///
    /// `Ok(IndexTask)`. Use it to wait until the index is built.
    ///
    /// # Errors
    ///
    /// Fails when the client has no active node, when the node refuses the
    /// command (the index exists already, or the expression is invalid), or
    /// when the node does not answer it.
    ///
    /// # See also
    ///
    /// * [`create_index_on_bin`](Self::create_index_on_bin),
    ///   [`drop_index`](Self::drop_index), [`crate::expressions`]
    ///
    /// # Examples
    ///
    /// This example creates the index `idx_foo_bar_baz` in namespace `foo`,
    /// on set `bar`, with the expression `int_bin("a") == 500`:
    ///
    /// ```rust,edition2021
    /// # extern crate aerospike;
    /// # use aerospike::expressions::{eq, int_bin, int_val};
    /// # use aerospike::*;
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or(String::from("127.0.0.1:3000"));
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let policy = AdminPolicy::default();
    /// let expression = eq(int_bin("a".to_string()), int_val(500));
    /// match client.create_index_using_expression(
    ///     &policy, "foo", "bar", "idx_foo_bar_baz",
    ///     IndexType::Numeric, CollectionIndexType::Default, &expression,
    /// ).await {
    ///     Err(err) => println!("Failed to create index: {}", err),
    ///     Ok(task) => { /* wait for task with task.wait_till_complete(None).await */ }
    /// }
    /// # }
    /// ```
    pub async fn create_index_using_expression(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        index_name: &str,
        index_type: IndexType,
        collection_index_type: CollectionIndexType,
        expression: &Expression,
    ) -> Result<IndexTask> {
        self.create_index(
            policy,
            namespace,
            set_name,
            "",
            index_name,
            index_type,
            collection_index_type,
            Some(expression),
            None,
        )
        .await
    }

    /// Creates a set index: a secondary index on the records of one set,
    /// with no bin, type, context or expression. The call returns before the
    /// server has built the index: wait on the returned task.
    ///
    /// Requires server 8.1.2 or later
    /// ([`Version::supports_set_index`](crate::Version::supports_set_index)).
    /// The `sindex-admin` role is enough. The older way, the info command
    /// `set-config` with `enable-index=true`, needs the `set-config` role.
    /// [`drop_index`](Self::drop_index) drops a set index like any other
    /// index.
    ///
    /// # Errors
    ///
    /// An empty `set_name` fails with `InvalidArgument` before the client
    /// sends anything. A failure on the server comes back as the server
    /// reports it.
    ///
    /// ```rust,edition2021
    /// # extern crate aerospike;
    /// # use aerospike::*;
    /// # use std::env;
    ///
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = env::var("AEROSPIKE_HOSTS").unwrap_or(String::from("127.0.0.1:3000"));
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let policy = AdminPolicy::default();
    ///
    /// match client.create_set_index(&policy, "test", "demo", "demo_set_idx").await {
    ///     Err(err) => println!("Failed to create set index: {}", err),
    ///     Ok(task) => { /* wait for task with task.wait_till_complete(None).await */ }
    /// }
    /// # }
    /// ```
    pub async fn create_set_index(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        index_name: &str,
    ) -> Result<IndexTask> {
        if set_name.is_empty() {
            return Err(Error::invalid_argument(
                "a set index requires a set name".to_string(),
            ));
        }
        self.create_index(
            policy,
            namespace,
            set_name,
            "",
            index_name,
            IndexType::Numeric,
            CollectionIndexType::Set,
            None,
            None,
        )
        .await
    }

    /// Creates a secondary index on a bin or using expression. This asynchronous server call
    /// returns before the command is complete.
    ///
    /// For internal use only. `bin_name` and expression cannot both be passed.
    async fn create_index(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        bin_name: &str,
        index_name: &str,
        index_type: IndexType,
        collection_index_type: CollectionIndexType,
        expression: Option<&Expression>,
        ctx: Option<&[CdtContext]>,
    ) -> Result<IndexTask> {
        let mut cmd = String::with_capacity(1024);
        let node = self.cluster.get_random_node()?;
        let node_version = node.version();
        if node_version.takes_info_commands_of_8_1() {
            cmd.push_str("sindex-create:namespace=");
        } else {
            cmd.push_str("sindex-create:ns=");
        }
        cmd.push_str(namespace);

        if !set_name.is_empty() {
            cmd.push_str(";set=");
            cmd.push_str(set_name);
        }

        cmd.push_str(";indexname=");
        cmd.push_str(index_name);

        if collection_index_type == CollectionIndexType::Set {
            // A set index takes nothing else: the server rejects a bin, a type,
            // a context or an expression on it (`ERROR:4:type parameter is not
            // supported for set index`). The command is exactly what the Java
            // and Go clients send.
            if !bin_name.is_empty() || expression.is_some() || ctx.is_some_and(|c| !c.is_empty()) {
                return Err(Error::invalid_argument(
                    "a set index takes no bin, expression or context; use create_set_index"
                        .to_string(),
                ));
            }
            cmd.push_str(";indextype=set");
            self.send_info_cmd(policy, node, &cmd, "Create index failed")
                .await?;
            return Ok(IndexTask::new(
                Arc::clone(&self.cluster),
                namespace.to_string(),
                index_name.to_string(),
            ));
        }

        if let Some(ctx) = ctx {
            if !ctx.is_empty() {
                let ctx_str = to_base64(ctx)?;
                cmd.push_str(";context=");
                cmd.push_str(&ctx_str);
            }
        }

        if let Some(expression) = expression {
            let exp_str = expression.base64()?;
            cmd.push_str(";exp=");
            cmd.push_str(&exp_str);
        }

        if CollectionIndexType::Default != collection_index_type {
            cmd.push_str(";indextype=");
            let cit = format!("{collection_index_type}");
            cmd.push_str(&cit);
        }

        if bin_name.is_empty() {
            cmd.push_str(";type=");
        } else if node_version.takes_info_commands_of_8_1() {
            cmd.push_str(";bin=");
            cmd.push_str(bin_name);
            cmd.push_str(";type=");
        } else {
            cmd.push_str(";indexdata=");
            cmd.push_str(bin_name);
            cmd.push(',');
        }

        write!(cmd, "{index_type}").unwrap();

        self.send_info_cmd(policy, node, &cmd, "Create index failed")
            .await?;
        Ok(IndexTask::new(
            Arc::clone(&self.cluster),
            namespace.to_string(),
            index_name.to_string(),
        ))
    }

    /// Drops a secondary index.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `namespace`: namespace of the index.
    /// * `set_name`: set name. Empty for an index on the whole namespace.
    /// * `index_name`: name of the index to drop.
    ///
    /// # Returns
    ///
    /// `Ok(DropIndexTask)`. Use it to wait until every node has dropped the
    /// index.
    ///
    /// # Errors
    ///
    /// Fails when the client has no active node, when the node refuses the
    /// command, or when the node does not answer it.
    ///
    /// # See also
    ///
    /// * [`create_index_on_bin`](Self::create_index_on_bin),
    ///   [`create_index_using_expression`](Self::create_index_using_expression),
    ///   [`DropIndexTask`](crate::task::DropIndexTask)
    ///
    /// # Examples
    ///
    /// ```rust,edition2021
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.drop_index(&AdminPolicy::default(), "test", "myset", "idx_mybin").await {
    ///     Ok(task) => { /* wait for task.wait_till_complete(None).await */ }
    ///     Err(err) => eprintln!("Failed to drop index: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn drop_index(
        &self,
        policy: &AdminPolicy,
        namespace: &str,
        set_name: &str,
        index_name: &str,
    ) -> Result<DropIndexTask> {
        let node = self.cluster.get_random_node()?;
        let node_version = node.version();

        let mut cmd = String::with_capacity(100);

        if node_version.takes_info_commands_of_8_1() {
            cmd.push_str("sindex-delete:namespace=");
        } else {
            cmd.push_str("sindex-delete:ns=");
        }
        cmd.push_str(namespace);

        if !set_name.is_empty() {
            cmd.push_str(";set=");
            cmd.push_str(set_name);
        }

        cmd.push_str(";indexname=");
        cmd.push_str(index_name);

        self.send_info_cmd(policy, node, &cmd, "Drop index failed")
            .await?;
        Ok(DropIndexTask::new(
            Arc::clone(&self.cluster),
            namespace.to_string(),
            index_name.to_string(),
        ))
    }

    /// Sends an info command and turns a non-`ok` response into a server
    /// error prefixed with `context`. A reply that does not hold the command
    /// is no answer to it and fails too. A transport failure on the way
    /// propagates untouched, as it does in the Java client.
    async fn send_info_cmd(
        &self,
        policy: &AdminPolicy,
        node: Arc<Node>,
        cmd: &str,
        context: &str,
    ) -> Result<()> {
        let response = node.info(policy, &[cmd]).await?;
        let Some(response) = response.get(cmd) else {
            return Err(Error::bad_response(format!(
                "{context}: the reply of the node does not hold the command"
            )));
        };
        if response != "ok" && !response.is_empty() {
            return Err(Error::info_command_failure(context, response));
        }

        Ok(())
    }

    /// Creates a user with a password and roles. The client hashes the
    /// clear-text password with bcrypt before it sends it.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `user`: user name.
    /// * `password`: clear-text password. The client sends only its hash.
    /// * `roles`: names of the roles to give the user.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the user exists, for
    /// example) or does not answer. The cluster must have security on. The
    /// server does not check that a role exists: it stores an unknown role
    /// name with the user.
    ///
    /// # See also
    ///
    /// * [`drop_user`](Self::drop_user), [`grant_roles`](Self::grant_roles),
    ///   [`query_users`](Self::query_users)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.create_user(
    ///     &AdminPolicy::default(),
    ///     "newuser",
    ///     "password",
    ///     &["read-write"],
    /// ).await {
    ///     Ok(()) => { /* user created */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn create_user(
        &self,
        policy: &AdminPolicy,
        user: &str,
        password: &str,
        roles: &[&str],
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::create_user(policy, &cluster, user, password, roles).await
    }

    /// Creates a PKI user with roles. A PKI user logs in with TLS and a
    /// certificate, not with a password. Requires Aerospike Server
    /// Enterprise 8.1 or later.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `user`: user name. It usually matches the CN or a SAN of the
    ///   certificate.
    /// * `roles`: names of the roles to give the user.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command or does not answer.
    ///
    /// # See also
    ///
    /// * [`create_user`](Self::create_user), [`drop_user`](Self::drop_user)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.create_pki_user(
    ///     &AdminPolicy::default(),
    ///     "pki_user",
    ///     &["read-write"],
    /// ).await {
    ///     Ok(()) => { /* PKI user created */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn create_pki_user(
        &self,
        policy: &AdminPolicy,
        user: &str,
        roles: &[&str],
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::create_user(policy, &cluster, user, "nopassword", roles).await
    }

    /// Removes a user from the cluster.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `user`: name of the user to remove.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the user does not exist,
    /// for example) or does not answer.
    ///
    /// # See also
    ///
    /// * [`create_user`](Self::create_user), [`query_users`](Self::query_users)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.drop_user(&AdminPolicy::default(), "olduser").await {
    ///     Ok(()) => { /* user removed */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn drop_user(&self, policy: &AdminPolicy, user: &str) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::drop_user(policy, &cluster, user).await
    }

    /// Changes the password of a user. The client hashes the clear-text
    /// password with bcrypt before it sends it.
    ///
    /// When `user` is the user that this client logs in as, the client
    /// changes its own password: it sends the old password that it holds,
    /// and uses the new one for its later logins. For any other user, the
    /// client sets the password as an administrator.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `user`: name of the user whose password changes.
    /// * `password`: new clear-text password. The client sends only its
    ///   hash.
    ///
    /// # Errors
    ///
    /// A client that logs in with [`AuthMode::Pki`](crate::AuthMode::Pki)
    /// fails with a client error and sends nothing. The call also fails
    /// when the server refuses the command (the user does not exist, for
    /// example) or does not answer.
    ///
    /// # See also
    ///
    /// * [`create_user`](Self::create_user)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.change_password(
    ///     &AdminPolicy::default(),
    ///     "myuser",
    ///     "new_password",
    /// ).await {
    ///     Ok(()) => { /* password changed */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn change_password(
        &self,
        policy: &AdminPolicy,
        user: &str,
        password: &str,
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        let auth_mode = self.cluster.client_policy().auth_mode;
        match auth_mode {
            crate::AuthMode::Internal(u, _)
            | crate::AuthMode::External(u, _)
            | crate::AuthMode::ExternalInsecure(u, _)
                if u == user =>
            {
                AdminCommand::change_password(policy, &cluster, user, password).await
            }
            crate::AuthMode::Pki => Err(Error::client_error("Can't change PKI user's password")),
            _ => AdminCommand::set_password(policy, &cluster, user, password).await,
        }
    }

    /// Adds roles to the roles of a user.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `user`: user name.
    /// * `roles`: names of the roles to add.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the user does not exist,
    /// for example) or does not answer. The server does not check that a
    /// role exists: it stores an unknown role name with the user.
    ///
    /// # See also
    ///
    /// * [`revoke_roles`](Self::revoke_roles), [`query_users`](Self::query_users),
    ///   [`create_role`](Self::create_role)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.grant_roles(
    ///     &AdminPolicy::default(),
    ///     "myuser",
    ///     &["read-write", "sys-admin"],
    /// ).await {
    ///     Ok(()) => { /* roles granted */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn grant_roles(
        &self,
        policy: &AdminPolicy,
        user: &str,
        roles: &[&str],
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::grant_roles(policy, &cluster, user, roles).await
    }

    /// Removes roles from the roles of a user.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `user`: user name.
    /// * `roles`: names of the roles to remove.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the user does not exist,
    /// for example) or does not answer.
    ///
    /// # See also
    ///
    /// * [`grant_roles`](Self::grant_roles), [`query_users`](Self::query_users)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.revoke_roles(
    ///     &AdminPolicy::default(),
    ///     "myuser",
    ///     &["sys-admin"],
    /// ).await {
    ///     Ok(()) => { /* roles revoked */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn revoke_roles(
        &self,
        policy: &AdminPolicy,
        user: &str,
        roles: &[&str],
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::revoke_roles(policy, &cluster, user, roles).await
    }

    /// Returns users with their roles. `None` for `user` returns every
    /// user.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `user`: name of one user, or `None` for all users.
    ///
    /// # Returns
    ///
    /// `Ok(Vec<User>)`, the users with their roles.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command or does not answer.
    ///
    /// # See also
    ///
    /// * [`query_roles`](Self::query_roles), [`create_user`](Self::create_user), [`User`]
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.query_users(&AdminPolicy::default(), None).await {
    ///     Ok(users) => println!("{} user(s)", users.len()),
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn query_users(&self, policy: &AdminPolicy, user: Option<&str>) -> Result<Vec<User>> {
        let cluster = self.cluster.clone();
        AdminCommand::query_users(policy, &cluster, user).await
    }

    /// Returns roles with their privileges. `None` for `role` returns every
    /// role.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `role`: name of one role, or `None` for all roles.
    ///
    /// # Returns
    ///
    /// `Ok(Vec<Role>)`, the roles with their privileges.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command or does not answer.
    ///
    /// # See also
    ///
    /// * [`query_users`](Self::query_users), [`create_role`](Self::create_role), [`Role`]
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.query_roles(&AdminPolicy::default(), None).await {
    ///     Ok(roles) => println!("{} role(s)", roles.len()),
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn query_roles(&self, policy: &AdminPolicy, role: Option<&str>) -> Result<Vec<Role>> {
        let cluster = self.cluster.clone();
        AdminCommand::query_roles(policy, &cluster, role).await
    }

    /// Creates a user-defined role. A quota needs `enable-quotas` set to
    /// true in the security configuration of the server. A quota of 0 means
    /// no limit.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `role_name`: name of the role.
    /// * `privileges`: the [`Privilege`]s of the role.
    /// * `allowlist`: IP addresses that can use the role. Empty allows
    ///   every address.
    /// * `read_quota`: maximum reads per second. 0 means no limit.
    /// * `write_quota`: maximum writes per second. 0 means no limit.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the role exists, or a
    /// privilege is invalid, for example) or does not answer.
    /// The client refuses a global-scope privilege that names a namespace or
    /// a set, with a client error, and sends nothing.
    ///
    /// # See also
    ///
    /// * [`drop_role`](Self::drop_role), [`grant_privileges`](Self::grant_privileges),
    ///   [`query_roles`](Self::query_roles)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy, Privilege, PrivilegeCode};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let privileges = [Privilege::new(PrivilegeCode::ReadWrite, None, None)];
    /// match client.create_role(
    ///     &AdminPolicy::default(),
    ///     "custom_role",
    ///     &privileges,
    ///     &[],
    ///     0,
    ///     0,
    /// ).await {
    ///     Ok(()) => { /* role created */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn create_role(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        privileges: &[Privilege],
        allowlist: &[&str],
        read_quota: u32,
        write_quota: u32,
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::create_role(
            policy,
            &cluster,
            role_name,
            privileges,
            allowlist,
            read_quota,
            write_quota,
        )
        .await
    }

    /// Removes a user-defined role.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `role_name`: name of the role to remove.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the role does not exist,
    /// for example) or does not answer.
    ///
    /// # See also
    ///
    /// * [`create_role`](Self::create_role), [`grant_roles`](Self::grant_roles)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.drop_role(&AdminPolicy::default(), "old_role").await {
    ///     Ok(()) => { /* role removed */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn drop_role(&self, policy: &AdminPolicy, role_name: &str) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::drop_role(policy, &cluster, role_name).await
    }

    /// Grants privileges to a user-defined role.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `role_name`: role to modify.
    /// * `privileges`: the [`Privilege`]s to add.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the role does not exist,
    /// or a privilege is invalid, for example) or does not answer.
    /// The client refuses a global-scope privilege that names a namespace or
    /// a set, with a client error, and sends nothing.
    ///
    /// # See also
    ///
    /// * [`revoke_privileges`](Self::revoke_privileges), [`create_role`](Self::create_role),
    ///   [`Privilege`]
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy, Privilege, PrivilegeCode};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let privileges = [Privilege::new(PrivilegeCode::Read, Some("test".to_string()), None)];
    /// match client.grant_privileges(
    ///     &AdminPolicy::default(),
    ///     "my_role",
    ///     &privileges,
    /// ).await {
    ///     Ok(()) => { /* privileges granted */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn grant_privileges(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        privileges: &[Privilege],
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::grant_privileges(policy, &cluster, role_name, privileges).await
    }

    /// Revokes privileges from a user-defined role.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `role_name`: role to modify.
    /// * `privileges`: the [`Privilege`]s to remove.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the role does not exist,
    /// for example) or does not answer.
    ///
    /// # See also
    ///
    /// * [`grant_privileges`](Self::grant_privileges), [`create_role`](Self::create_role)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy, Privilege, PrivilegeCode};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// let privileges = [Privilege::new(PrivilegeCode::Write, None, None)];
    /// match client.revoke_privileges(
    ///     &AdminPolicy::default(),
    ///     "my_role",
    ///     &privileges,
    /// ).await {
    ///     Ok(()) => { /* privileges revoked */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn revoke_privileges(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        privileges: &[Privilege],
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::revoke_privileges(policy, &cluster, role_name, privileges).await
    }

    /// Sets the IP address allowlist of a role. An empty `allowlist` removes
    /// the allowlist that the role has.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `role_name`: role to change.
    /// * `allowlist`: IP addresses or CIDR ranges that can use the role.
    ///   Empty removes the allowlist.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the role does not exist,
    /// for example) or does not answer.
    ///
    /// # See also
    ///
    /// * [`create_role`](Self::create_role), [`set_quotas`](Self::set_quotas)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.set_allowlist(
    ///     &AdminPolicy::default(),
    ///     "my_role",
    ///     &["192.168.1.0/24", "10.0.0.1"],
    /// ).await {
    ///     Ok(()) => { /* allowlist set */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn set_allowlist(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        allowlist: &[&str],
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::set_allowlist(policy, &cluster, role_name, allowlist).await
    }

    /// Sets the limits of reads and writes per second of a role. A quota of
    /// 0 removes that limit. A quota needs `enable-quotas` set to true in
    /// the security configuration of the server.
    ///
    /// # Arguments
    ///
    /// * `policy`: admin policy (timeout).
    /// * `role_name`: role to change.
    /// * `read_quota`: maximum reads per second. 0 removes the limit.
    /// * `write_quota`: maximum writes per second. 0 removes the limit.
    ///
    /// # Errors
    ///
    /// Fails when the server refuses the command (the role does not exist,
    /// or the server has quotas off, for example) or does not answer.
    ///
    /// # See also
    ///
    /// * [`create_role`](Self::create_role), [`set_allowlist`](Self::set_allowlist)
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use aerospike::{Client, ClientPolicy, AdminPolicy};
    /// # #[tokio::main]
    /// # async fn main() {
    /// # let hosts = std::env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| "127.0.0.1:3000".to_string());
    /// # let client = Client::new(&ClientPolicy::default(), &hosts).await.unwrap();
    /// match client.set_quotas(
    ///     &AdminPolicy::default(),
    ///     "my_role",
    ///     1000,
    ///     500,
    /// ).await {
    ///     Ok(()) => { /* quotas set */ }
    ///     Err(err) => eprintln!("Error: {}", err),
    /// }
    /// # }
    /// ```
    pub async fn set_quotas(
        &self,
        policy: &AdminPolicy,
        role_name: &str,
        read_quota: u32,
        write_quota: u32,
    ) -> Result<()> {
        let cluster = self.cluster.clone();
        AdminCommand::set_quotas(policy, &cluster, role_name, read_quota, write_quota).await
    }

    /// Commits a multi-record transaction (MRT). The client verifies the
    /// record versions, marks the transaction as roll-forward, rolls every
    /// written record forward and closes the transaction monitor.
    ///
    /// This call uses default policies for the verify and the roll. Use
    /// [`commit_with_policies`](Self::commit_with_policies) to set timeouts
    /// and retries.
    ///
    /// # Arguments
    /// * `txn`: the transaction to commit (in an `Arc`).
    ///
    /// # Returns
    /// On success, a `CommitStatus`: `Ok`, `AlreadyCommitted` or
    /// `CloseAbandoned`.
    ///
    /// # Errors
    ///
    /// A commit that fails gives `ErrorKind::Commit`, with the records of
    /// each key and an `in_doubt` flag. This includes a roll forward that
    /// the client abandoned: its writes are not visible yet.
    ///
    /// A failure with `in_doubt() == true` leaves the transaction in
    /// [`TxnState::CommitFailed`]. The server can still roll the transaction
    /// forward, so the client refuses [`abort`](Self::abort). The only
    /// recovery is to call `commit` again. When that call finds that the
    /// server already marked the transaction roll-forward, it completes the
    /// roll and returns `AlreadyCommitted`.
    ///
    /// The call fails with `ClientResultCode::TxnFailed`, and sends nothing,
    /// while a command of the transaction or another commit or abort runs.
    ///
    /// A commit of a transaction that was aborted fails with
    /// `ResultCode::MrtAborted`.
    ///
    /// # Dropped futures
    ///
    /// A `commit` future that is dropped while its mark can have reached
    /// the server leaves the transaction in that same state: commit it
    /// again. A future that is dropped later, during the roll forward,
    /// leaves the transaction committed with a roll that is not complete.
    ///
    /// To complete a roll that was dropped, or that failed with
    /// `CommitErrorType::RollForwardAbandoned`, call `commit` again. The
    /// call rolls the writes forward, closes the monitor and returns
    /// `AlreadyCommitted`. Until then, the writes that the roll did not
    /// reach stay locked. Without that call, the server completes the roll
    /// when the transaction expires.
    ///
    /// [`TxnState::CommitFailed`]: crate::txn::TxnState::CommitFailed
    pub async fn commit(&self, txn: &Arc<Txn>) -> Result<CommitStatus> {
        self.commit_with_policies(&TxnVerifyPolicy::default(), &TxnRollPolicy::default(), txn)
            .await
    }

    /// Commits a multi-record transaction with the given verify and roll
    /// policies. See [`commit`](Self::commit).
    pub async fn commit_with_policies(
        &self,
        verify_policy: &TxnVerifyPolicy,
        roll_policy: &TxnRollPolicy,
        txn: &Arc<Txn>,
    ) -> Result<CommitStatus> {
        // Apply any dynamic-config overrides for the txn_verify/txn_roll sections.
        let verify_policy = self.cluster.resolve_txn_verify(verify_policy);
        let verify_policy = verify_policy.as_ref();
        let roll_policy = self.cluster.resolve_txn_roll(roll_policy);
        let roll_policy = roll_policy.as_ref();

        // One commit or abort at a time, and none beside a command of the
        // transaction: a write that is answered after the roll would be left
        // as it is. Held until this call is over or its future is dropped.
        // The tasks of a batch the caller dropped are waited for.
        let _ending = txn.wait_to_end(roll_policy.batch_policy.base_policy.total_timeout).await?;
        let mut tr = TxnRoll::new(self.cluster.clone(), txn.clone());

        match commit_plan(txn.state(), txn.end_finished()) {
            CommitPlan::Verify => {
                tr.verify(verify_policy, roll_policy).await?;
                tr.commit(roll_policy).await
            }
            // A verified transaction goes straight to the roll-forward mark.
            // That is also the only recovery path after an in-doubt commit
            // failure: the verify already passed, so the commit is retried.
            CommitPlan::Mark => tr.commit(roll_policy).await,
            // The mark is behind: a commit whose roll failed or was dropped
            // goes on with it.
            CommitPlan::FinishRoll => tr.finish_commit(roll_policy).await,
            CommitPlan::AlreadyCommitted => Ok(CommitStatus::AlreadyCommitted),
            CommitPlan::RefuseAborted => Err(Error::server_error_with_message(
                ResultCode::MrtAborted,
                "Transaction already aborted",
            )),
        }
    }

    /// Aborts a multi-record transaction (MRT). The client rolls every
    /// written record back and closes the transaction monitor.
    ///
    /// This call uses a default policy for the roll. Use
    /// [`abort_with_policy`](Self::abort_with_policy) to set timeouts and
    /// retries.
    ///
    /// To complete an abort whose future was dropped, or that returned
    /// `AbortStatus::RollBackAbandoned` or `CloseAbandoned`, call `abort`
    /// again. The call rolls the writes back, closes the monitor and returns
    /// `AlreadyAborted`. Without that call, the server rolls the writes back
    /// when the transaction expires.
    ///
    /// # Arguments
    /// * `txn`: the transaction to abort (in an `Arc`).
    ///
    /// # Errors
    ///
    /// The client **refuses** an abort with `ClientResultCode::TxnFailed`
    /// after a commit failed in doubt ([`TxnState::CommitFailed`]). The
    /// server can still roll the transaction forward, and a roll back could
    /// discard writes that the server commits. Call
    /// [`commit`](Self::commit) again.
    ///
    /// An abort of a committed transaction fails with the result code
    /// `MrtCommitted`. The call also fails with
    /// `ClientResultCode::TxnFailed`, and sends nothing, while a command of
    /// the transaction or another commit or abort runs.
    ///
    /// [`TxnState::CommitFailed`]: crate::txn::TxnState::CommitFailed
    pub async fn abort(&self, txn: &Arc<Txn>) -> Result<AbortStatus> {
        self.abort_with_policy(&TxnRollPolicy::default(), txn).await
    }

    /// Aborts a multi-record transaction with the given roll policy. See
    /// [`abort`](Self::abort).
    pub async fn abort_with_policy(
        &self,
        roll_policy: &TxnRollPolicy,
        txn: &Arc<Txn>,
    ) -> Result<AbortStatus> {
        // Apply any dynamic-config override for the txn_roll section.
        let roll_policy = self.cluster.resolve_txn_roll(roll_policy);
        let roll_policy = roll_policy.as_ref();

        // As for a commit: one at a time, and none beside a command.
        let _ending = txn.wait_to_end(roll_policy.batch_policy.base_policy.total_timeout).await?;
        let mut tr = TxnRoll::new(self.cluster.clone(), txn.clone());

        match abort_plan(txn.state(), txn.end_finished()) {
            AbortPlan::RollBack => tr.abort(roll_policy).await,
            // The roll-forward mark may have reached the server: rolling back
            // now could discard writes it is committing. Only a commit retry
            // can resolve the transaction from here.
            AbortPlan::RefuseCommitFailed => {
                Err(Error::txn_failed(crate::txn::COMMIT_FAILED_ABORT_MESSAGE))
            }
            AbortPlan::RefuseCommitted => Err(Error::server_error_with_message(
                ResultCode::MrtCommitted,
                "Transaction already committed",
            )),
            // An abort whose roll failed or was dropped goes on with it.
            AbortPlan::FinishRollBack => {
                Ok(match tr.abort(roll_policy).await? {
                    AbortStatus::Ok => AbortStatus::AlreadyAborted,
                    left => left,
                })
            }
            AbortPlan::AlreadyAborted => Ok(AbortStatus::AlreadyAborted),
        }
    }
}

#[cfg(test)]
mod top_k_execution_tests {
    //! Tests for the Top-K query's client-side checks and result delivery.
    use super::Client;
    use crate::query::{
        NodePartitions, Order, OrderByType, PartitionFilter, PartitionTracker, QuerySink,
        Recordset, TopKAccumulator,
    };
    use crate::{Bins, IndexMap, Key, Record, Result, Statement, Value};
    use futures::executor::block_on;
    use futures::StreamExt;
    use std::sync::Arc;

    fn top_k_statement(bin: &str, direction: Order, k: u32) -> Statement {
        let mut stmt = Statement::new("ns", "set", Bins::All);
        stmt.set_order_by(bin, OrderByType::Integer, direction);
        stmt.set_top_k(k);
        stmt
    }

    fn record(digest_byte: u8, score: i64) -> Record {
        let mut bins = IndexMap::new();
        bins.insert("score".to_string(), Value::Int(score));
        Record::new(
            Some(Key {
                namespace: "ns".to_string(),
                set_name: "set".to_string(),
                user_key: None,
                digest: [digest_byte; 20],
            }),
            bins,
            None,
            1,
            0,
        )
    }

    fn empty_recordset() -> Arc<Recordset> {
        let tracker = PartitionTracker::new(
            &crate::policy::QueryPolicy::default(),
            PartitionFilter::all(),
            &[],
        )
        .expect("tracker");
        Arc::new(Recordset::new(8, 0, 1, tracker.shared()))
    }

    /// Closes and drains a recordset.
    fn close_and_drain(rs: &Arc<Recordset>) -> Vec<Result<Record>> {
        rs.close();
        let mut stream = rs.clone().into_stream();
        block_on(async {
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                out.push(item);
            }
            out
        })
    }

    fn scores(results: Vec<Result<Record>>) -> Vec<i64> {
        results
            .into_iter()
            .map(|r| match r.unwrap().bins["score"] {
                Value::Int(i) => i,
                _ => panic!("expected int"),
            })
            .collect()
    }

    fn node_partitions(version: crate::Version) -> NodePartitions {
        NodePartitions::new(
            Arc::new(crate::cluster::node::test_node_with_version(version)),
            0,
            Arc::new(Vec::new()),
            0,
        )
    }

    // ---- NodeFailure: what a round does with one node's failure ----

    use super::NodeFailure;
    use crate::{Error, ResultCode};

    fn server(rc: ResultCode) -> Error {
        Error::server_error(rc, "node", None)
    }

    /// The wrapper `SingleCommand` returns for any failure it would retry.
    fn wrapped(cause: Error) -> Error {
        cause.wrap(Error::timeout("Timeout"))
    }

    #[test]
    fn a_top_k_whose_reply_was_lost_stops_whatever_the_error() {
        for err in [
            wrapped(Error::timeout("read")),
            wrapped(Error::connection("eof")),
            server(ResultCode::Timeout),
        ] {
            assert_eq!(
                NodeFailure::classify(true, true, &err),
                NodeFailure::TopKStopped,
                "{err}"
            );
        }
    }

    #[test]
    fn a_top_k_that_failed_before_sending_is_retried() {
        // Pre-send failures are wrapped as Timeout and leave the flag unset.
        for cause in [
            Error::connection("connect refused"),
            Error::client_error("max error rate"),
        ] {
            assert_eq!(
                NodeFailure::classify(true, false, &wrapped(cause)),
                NodeFailure::Retry
            );
        }
    }

    #[test]
    fn a_top_k_rejected_by_one_node_stops_with_no_partial_result() {
        for rc in [ResultCode::QueryTimeout, ResultCode::FailForbidden] {
            assert_eq!(
                NodeFailure::classify(true, false, &server(rc)),
                NodeFailure::TopKStopped
            );
        }
    }

    #[test]
    fn a_plain_query_or_scan_keeps_todays_handling() {
        assert_eq!(
            NodeFailure::classify(false, false, &wrapped(Error::timeout("read"))),
            NodeFailure::Retry
        );
        assert_eq!(
            NodeFailure::classify(false, false, &wrapped(Error::connection("eof"))),
            NodeFailure::Retry
        );
        assert_eq!(
            NodeFailure::classify(false, false, &server(ResultCode::QueryTimeout)),
            NodeFailure::Fatal
        );
        assert_eq!(
            NodeFailure::classify(false, false, &Error::stream_terminated(None)),
            NodeFailure::Terminated
        );
    }

    /// The node's own code decides, under the wrapper of the command loop
    /// or without it: the codes the Java client goes on after, and no
    /// other.
    #[test]
    fn a_query_goes_on_after_the_codes_the_java_client_goes_on_after() {
        for rc in [
            ResultCode::Timeout,
            ResultCode::IndexNotFound,
            ResultCode::IndexNotReadable,
            ResultCode::PartitionUnavailable,
        ] {
            assert_eq!(NodeFailure::classify(false, false, &server(rc)), NodeFailure::Retry);
            assert_eq!(
                NodeFailure::classify(false, false, &wrapped(server(rc))),
                NodeFailure::Retry
            );
        }
        for rc in [
            ResultCode::DeviceOverload,
            ResultCode::KeyBusy,
            ResultCode::ParameterError,
        ] {
            assert_eq!(NodeFailure::classify(false, false, &server(rc)), NodeFailure::Fatal);
            assert_eq!(
                NodeFailure::classify(false, false, &wrapped(server(rc))),
                NodeFailure::Fatal
            );
            assert_eq!(
                NodeFailure::classify(true, false, &wrapped(server(rc))),
                NodeFailure::TopKStopped
            );
        }
        // A Top-K goes on after no code of a server, its timeout included:
        // that one comes as a lost reply, and ends it either way.
        for reply_lost in [true, false] {
            assert_eq!(
                NodeFailure::classify(true, reply_lost, &wrapped(server(ResultCode::Timeout))),
                NodeFailure::TopKStopped
            );
        }
        assert_eq!(
            NodeFailure::classify(true, false, &server(ResultCode::IndexNotFound)),
            NodeFailure::TopKStopped
        );
    }

    #[test]
    fn the_codes_another_round_follows() {
        for code in 0..=255u8 {
            let code = ResultCode::from(code);
            assert_eq!(
                NodeFailure::another_round_after(code),
                [
                    ResultCode::Timeout,
                    ResultCode::PartitionUnavailable,
                    ResultCode::IndexNotFound,
                    ResultCode::IndexNotReadable
                ]
                .contains(&code),
                "{code:?}"
            );
        }
    }

    #[test]
    fn a_new_node_partition_set_has_not_lost_a_reply() {
        assert!(!node_partitions(crate::Version::default()).top_k_reply_lost);
    }

    #[test]
    fn the_shared_accumulator_bounds_and_orders_what_every_node_returned() {
        let rs = empty_recordset();
        let stmt = top_k_statement("score", Order::Desc, 2);
        let mut accumulator = TopKAccumulator::new(stmt.order_by, 2);

        // Three nodes' rows, arriving interleaved.
        for (record, lut) in [
            (record(1, 5), 10),
            (record(3, 9), 10),
            (record(2, 1), 10),
            (record(4, 3), 10),
        ] {
            accumulator.accept(record, lut);
        }
        let sink = QuerySink::Channel(rs.queue().clone());
        block_on(Client::push_top_k_results(accumulator.take_results(), &sink));

        assert_eq!(scores(close_and_drain(&rs)), vec![9, 5]);
    }

    #[test]
    fn a_record_two_nodes_returned_keeps_its_later_updated_copy() {
        let rs = empty_recordset();
        let stmt = top_k_statement("score", Order::Desc, 10);
        let mut accumulator = TopKAccumulator::new(stmt.order_by, 10);
        accumulator.accept(record(1, 9), 100); // stale but better ranked
        accumulator.accept(record(1, 1), 200); // later update
        let sink = QuerySink::Channel(rs.queue().clone());
        block_on(Client::push_top_k_results(accumulator.take_results(), &sink));

        assert_eq!(scores(close_and_drain(&rs)), vec![1]);
    }

    #[test]
    fn empty_results_push_nothing() {
        let rs = empty_recordset();
        let sink = QuerySink::Channel(rs.queue().clone());
        block_on(Client::push_top_k_results(Vec::new(), &sink));
        assert!(close_and_drain(&rs).is_empty());
    }

    #[test]
    fn only_a_top_k_statement_gets_an_accumulator() {
        assert!(Client::top_k_accumulator(&top_k_statement("score", Order::Desc, 5)).is_some());
        let mut order_only = Statement::new("ns", "set", Bins::All);
        order_only.set_order_by("score", OrderByType::Integer, Order::Desc);
        assert!(Client::top_k_accumulator(&order_only).is_none());
        assert!(Client::top_k_accumulator(&Statement::new("ns", "set", Bins::All)).is_none());
    }

    #[test]
    fn background_query_guard_rejects_order_by_with_or_without_k() {
        let stmt = top_k_statement("score", Order::Desc, 5);
        let err = Client::reject_top_k_on_background_query(&stmt).unwrap_err();
        assert!(err.to_string().contains("foreground"));

        let mut order_only = Statement::new("ns", "set", Bins::All);
        order_only.set_order_by("score", OrderByType::Integer, Order::Desc);
        assert!(Client::reject_top_k_on_background_query(&order_only).is_err());
    }

    #[test]
    fn background_query_guard_allows_plain_statement() {
        let stmt = Statement::new("ns", "set", Bins::All);
        assert!(Client::reject_top_k_on_background_query(&stmt).is_ok());
    }

    #[test]
    fn callback_query_guard_rejects_top_k_only() {
        let stmt = top_k_statement("score", Order::Desc, 5);
        let err = Client::reject_top_k_on_callback_query(&stmt).unwrap_err();
        assert!(err.to_string().contains("only supported by Client::query"), "{err}");

        let mut order_only = Statement::new("ns", "set", Bins::All);
        order_only.set_order_by("score", OrderByType::Integer, Order::Desc);
        assert!(Client::reject_top_k_on_callback_query(&order_only).is_ok());
    }

    #[test]
    fn aggregation_guard_rejects_top_k_and_an_order_key() {
        let stmt = top_k_statement("score", Order::Desc, 5);
        let err = Client::reject_top_k_on_aggregation(&stmt).unwrap_err();
        assert!(err.to_string().contains("aggregate UDFs"), "{err}");

        let mut order_only = Statement::new("ns", "set", Bins::All);
        order_only.set_order_by("score", OrderByType::Integer, Order::Desc);
        assert!(Client::reject_top_k_on_aggregation(&order_only).is_err());

        let plain = Statement::new("ns", "set", Bins::All);
        assert!(Client::reject_top_k_on_aggregation(&plain).is_ok());
    }

    #[test]
    fn top_k_requires_every_target_node_to_support_it() {
        let capable = vec![node_partitions(crate::Version::new(8, 2, 1, 0))];
        assert!(Client::nodes_support_top_k(&capable));

        let mixed = vec![
            node_partitions(crate::Version::new(8, 2, 1, 0)),
            node_partitions(crate::Version::new(8, 2, 0, 0)),
        ];
        assert!(!Client::nodes_support_top_k(&mixed));
    }

    #[test]
    fn an_order_key_fails_up_front_on_a_cluster_with_an_older_node() {
        let newer = Arc::new(crate::cluster::node::test_node_with_version(
            crate::Version::new(8, 2, 1, 0),
        ));
        let older = Arc::new(crate::cluster::node::test_node_with_version(
            crate::Version::new(8, 1, 3, 0),
        ));

        let stmt = top_k_statement("score", Order::Desc, 5);
        assert!(Client::check_order_by_support(&stmt, &[newer.clone()]).is_ok());
        let err = Client::check_order_by_support(&stmt, &[newer, older.clone()])
            .unwrap_err();
        assert!(err.to_string().contains("not supported by all nodes"), "{err}");
        assert!(Client::check_order_by_support(&stmt, &[]).is_err());

        // An order key alone is checked the same way: the older node would
        // skip the field and run a plain query.
        let mut order_only = Statement::new("ns", "set", Bins::All);
        order_only.set_order_by("score", OrderByType::Integer, Order::Desc);
        assert!(Client::check_order_by_support(&order_only, &[older]).is_err());

        let plain = Statement::new("ns", "set", Bins::All);
        assert!(Client::check_order_by_support(&plain, &[]).is_ok());
    }

    #[test]
    fn top_k_rejects_a_resumed_partition_filter() {
        assert!(Client::reject_resumed_top_k_filter(&PartitionFilter::all()).is_ok());
        assert!(Client::reject_resumed_top_k_filter(&PartitionFilter::by_range(0, 8)).is_ok());

        let key = Key::new("ns", "set", Value::from("k")).unwrap();
        let by_key = PartitionFilter::by_key(&key);
        let err = Client::reject_resumed_top_k_filter(&by_key).unwrap_err();
        assert!(err.to_string().contains("can't resume a partition filter"), "{err}");

        let mut resumed = PartitionFilter::all();
        resumed.partitions = Some(PartitionTracker::init_partitions(0, 4, Some([7; 20])));
        assert!(Client::reject_resumed_top_k_filter(&resumed).is_err());
    }

    #[test]
    fn top_k_rejects_no_bin_data_and_max_records() {
        let statement = top_k_statement("score", Order::Desc, 5);
        let mut no_bin_data = crate::policy::QueryPolicy::default();
        no_bin_data.include_bin_data = false;
        assert!(Client::validate_top_k_policy(&no_bin_data, &statement).is_err());

        let mut max_records = crate::policy::QueryPolicy::default();
        max_records.max_records = 1;
        assert!(Client::validate_top_k_policy(&max_records, &statement).is_err());
    }

    // The one helper both query entry points call runs all three checks, in
    // the order a caller sees them.
    #[test]
    fn the_shared_top_k_check_runs_every_rule() {
        let capable = Arc::new(crate::cluster::node::test_node_with_version(
            crate::Version::new(8, 2, 1, 0),
        ));
        let older = Arc::new(crate::cluster::node::test_node_with_version(
            crate::Version::new(8, 2, 0, 0),
        ));
        let nodes = [capable];
        let policy = crate::policy::QueryPolicy::default();
        let statement = top_k_statement("score", Order::Desc, 5);
        let all = PartitionFilter::all();

        assert!(Client::check_top_k_query(&policy, &statement, &nodes, &all).is_ok());

        let max_records = crate::policy::QueryPolicy {
            max_records: 1,
            ..crate::policy::QueryPolicy::default()
        };
        let err = Client::check_top_k_query(&max_records, &statement, &nodes, &all).unwrap_err();
        assert!(err.to_string().contains("max_records"), "{err}");

        let err = Client::check_top_k_query(&policy, &statement, &[older], &all).unwrap_err();
        assert!(err.to_string().contains("not supported by all nodes"), "{err}");

        let key = Key::new("ns", "set", Value::from("k")).unwrap();
        let err = Client::check_top_k_query(&policy, &statement, &nodes, &PartitionFilter::by_key(&key))
            .unwrap_err();
        assert!(err.to_string().contains("can't resume a partition filter"), "{err}");

        // A plain statement passes every rule whatever the policy or filter.
        let plain = Statement::new("ns", "set", Bins::All);
        assert!(
            Client::check_top_k_query(&max_records, &plain, &[], &PartitionFilter::by_key(&key)).is_ok()
        );
    }
}
