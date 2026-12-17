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

//! Pluggable seed discovery and address translation.
//!
//! Two plugin points decide which addresses the client connects to:
//!
//! - A [`SeedCandidateProvider`] returns the seed hosts that the client
//!   tries when it initializes the cluster, and when it seeds the cluster
//!   again because no node is active. The built-in providers are
//!   [`StaticSeedCandidateProvider`] (the hosts passed to
//!   [`Client::new`](crate::Client::new), the default),
//!   [`DnsSeedCandidateProvider`](dns::DnsSeedCandidateProvider) and, with the
//!   `discovery-aws` feature,
//!   [`AwsEc2TagSeedCandidateProvider`](aws::AwsEc2TagSeedCandidateProvider).
//!   [`ClientPolicy::discovery_merge_policy`](crate::ClientPolicy::discovery_merge_policy)
//!   combines the discovered seeds with the static ones.
//! - An [`AddressTranslator`] changes each address that a server advertises
//!   into the address that the client connects to. The built-in translators
//!   are
//!   [`StaticMapAddressTranslator`] (host to host, the default, built from
//!   [`ClientPolicy::ip_map`](crate::ClientPolicy::ip_map)),
//!   [`PortMapAddressTranslator`] (`host:port` or node name to `host:port`)
//!   and [`PassThroughAddressTranslator`] (every address unchanged).
//!   [`ClientPolicy::translation_on_miss`](crate::ClientPolicy::translation_on_miss)
//!   decides what a miss does.
//!
//! Set both on the [`ClientPolicy`](crate::ClientPolicy) in code, or select
//! them in the YAML configuration file under `static.client.discovery` and
//! `static.client.translation` (see the `dynamic-config` feature and
//! [`ClientPolicy::register_seed_candidate_provider`](crate::ClientPolicy::register_seed_candidate_provider)).
//!
//! # Execution modes
//!
//! The client refreshes a provider whose seeds can change
//! ([`needs_periodic_refresh`](SeedCandidateProvider::needs_periodic_refresh))
//! every
//! [`discovery_refresh_interval`](crate::ClientPolicy::discovery_refresh_interval),
//! in one of two modes
//! ([`discovery_execution_mode`](crate::ClientPolicy::discovery_execution_mode)):
//!
//! * [`Thread`](DiscoveryExecutionMode::Thread), the default. The client
//!   starts one background task that makes every refresh, the first
//!   included, and publishes the seed list. The tend task only reads the
//!   published list and never calls the provider, so a slow provider cannot
//!   stop a tend.
//!
//!   The client measures a refresh against
//!   [`discovery_refresh_timeout`](crate::ClientPolicy::discovery_refresh_timeout)
//!   but does not stop it. A refresh that takes longer logs a warning, and
//!   the client still applies its result. Client construction waits that
//!   long for the first refresh. It then continues with the seeds that the
//!   merge policy leaves, or fails with
//!   [`ErrorKind::SeedDiscoveryFailed`](crate::ErrorKind::SeedDiscoveryFailed)
//!   when none are left. Later seeding uses a first refresh that returns
//!   late.
//!
//!   A tend that finds no active node seeds the cluster again from the list
//!   it has. It also asks the task for a refresh at once and does not wait
//!   for it. It asks at most once per refresh interval, and not while a
//!   refresh runs. [`Client::close`](crate::Client::close) waits for a
//!   running refresh for at most the refresh timeout, then cancels it. The
//!   client closes the provider once.
//! * [`Tend`](DiscoveryExecutionMode::Tend). The client starts no task. The
//!   first refresh runs in the client constructor, and later ones run on
//!   the cluster tend task. The provider must therefore return `true` from
//!   [`supports_deadline`](SeedCandidateProvider::supports_deadline) and
//!   finish within
//!   [`discovery_tend_refresh_deadline`](crate::ClientPolicy::discovery_tend_refresh_deadline).
//!   The client measures the deadline but does not enforce it. A refresh
//!   that runs past it stops the tend until it returns. The client logs and
//!   counts the overrun, and publishes the answer like any other. After
//!   three consecutive overruns, the client disables the provider for the
//!   life of the client and keeps the seed list that the provider published
//!   last. The tend asks for no refresh at once in this mode.
//!
//! The client calls a provider that needs no periodic refresh once, in the
//! client constructor, and starts no task in either mode. `dns` runs in
//! either mode. `aws-tags` runs in thread mode only: a cold EC2 call takes
//! several hundred milliseconds, which is more than a tend can give. A
//! translator runs on the tend task and must work in memory only: no I/O
//! of any kind, including name resolution.
//!
//! # Address collisions
//!
//! Two addresses are the same when their ports are equal and their host
//! names are equal in any case. The client does not resolve names to
//! compare them. When two nodes have the same address after translation,
//! neither node uses it: each node tries its next address, and a live node
//! is kept. The client also skips an address that answers under the name of
//! a node it already has. An address that is the socket of another live
//! node stops the attempt at that peer.
//!
//! A node left with no address of its own is a warning with
//! [`ErrorKind::TranslationCollision`](crate::ErrorKind::TranslationCollision).
//! The warning names the first three shared addresses, the node that has
//! each, and the addresses the client did not try. The client logs each
//! skipped address: as a warning when the translator produced it, and as
//! information when the server advertised it.
//!
//! # Writing a provider
//!
//! ```rust,edition2021
//! use std::sync::{Arc, RwLock};
//! use aerospike::discovery::{SeedCandidateContext, SeedCandidateProvider};
//! use aerospike::{ClientPolicy, Host, Result};
//!
//! /// Seeds the application updates from its own service registry.
//! struct HostListProvider {
//!     hosts: RwLock<Vec<Host>>,
//! }
//!
//! #[async_trait::async_trait]
//! impl SeedCandidateProvider for HostListProvider {
//!     async fn refresh_seed_candidates(&self, _ctx: &SeedCandidateContext) -> Result<Vec<Host>> {
//!         Ok(self.hosts.read().unwrap().clone())
//!     }
//!
//!     // The list changes, so the client re-reads it on the tend task...
//!     fn needs_periodic_refresh(&self) -> bool {
//!         true
//!     }
//!
//!     // ...which is allowed because the refresh does no I/O.
//!     fn supports_deadline(&self) -> bool {
//!         true
//!     }
//! }
//!
//! let provider = Arc::new(HostListProvider {
//!     hosts: RwLock::new(vec![Host::new("192.0.2.1", 3000)]),
//! });
//! let mut policy = ClientPolicy::default();
//! policy.seed_candidate_provider = Some(provider.clone());
//! ```
//!
//! # Writing a translator
//!
//! ```rust,edition2021
//! use std::collections::HashMap;
//! use std::sync::Arc;
//! use aerospike::discovery::{AddressTranslator, Endpoint, TranslationMissMode};
//! use aerospike::{ClientPolicy, Host};
//!
//! /// Maps an advertised `host:port` to the `host:port` to connect to.
//! struct NatTable(HashMap<String, Host>);
//!
//! impl AddressTranslator for NatTable {
//!     fn translate(&self, advertised: &Endpoint) -> Option<Host> {
//!         self.0.get(&format!("{}:{}", advertised.host, advertised.port)).cloned()
//!     }
//! }
//!
//! let mut table = HashMap::new();
//! table.insert("10.0.0.1:3000".to_string(), Host::new("lb.example.com", 30001));
//! let mut policy = ClientPolicy::default();
//! policy.address_translator = Some(Arc::new(NatTable(table)));
//! // A node whose advertised address is not in the table is not connected.
//! policy.translation_on_miss = TranslationMissMode::Strict;
//! ```

#[cfg(feature = "discovery-aws")]
pub mod aws;
// Test hook for the shared conformance fixtures (`tests/conformance.rs`):
// reaches the cluster's translation and seed-refresh seams without a
// cluster. Not API.
#[doc(hidden)]
pub mod conformance;
pub mod dns;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::errors::{Error, Result};
use crate::net::Host;

/// Name of the built-in static seed provider, as the YAML `provider` key
/// spells it.
pub const STATIC_PROVIDER: &str = "static";
/// Name of the built-in DNS seed provider.
pub const DNS_PROVIDER: &str = "dns";
/// Name of the built-in AWS EC2 tag seed provider.
pub const AWS_TAGS_PROVIDER: &str = "aws-tags";
/// The built-in seed provider names, which cannot be registered.
pub const BUILT_IN_PROVIDERS: [&str; 3] = [STATIC_PROVIDER, DNS_PROVIDER, AWS_TAGS_PROVIDER];

/// Name of the built-in static-map translator.
pub const STATIC_MAP_TRANSLATOR: &str = "static-map";
/// Name of the built-in port-map translator.
pub const PORT_MAP_TRANSLATOR: &str = "port-map";
/// Name of the built-in pass-through translator.
pub const PASS_THROUGH_TRANSLATOR: &str = "pass-through";
/// The built-in translator names, which cannot be registered.
pub const BUILT_IN_TRANSLATORS: [&str; 3] = [
    STATIC_MAP_TRANSLATOR,
    PORT_MAP_TRANSLATOR,
    PASS_THROUGH_TRANSLATOR,
];

/// The data that the client gives a [`SeedCandidateProvider`] with each call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeedCandidateContext {
    /// The expected cluster name from
    /// [`ClientPolicy::cluster_name`](crate::ClientPolicy::cluster_name).
    pub cluster_name: Option<String>,
    /// The static seed hosts passed to the client constructor.
    pub configured_seeds: Vec<Host>,
    /// The cluster tend count at the time of the call: 0 at client
    /// initialization, then the number of completed tend iterations. For
    /// information only.
    pub tend_iteration: u64,
}

impl SeedCandidateContext {
    /// Builds a context.
    #[must_use]
    pub fn new(
        cluster_name: Option<String>,
        configured_seeds: impl Into<Vec<Host>>,
        tend_iteration: u64,
    ) -> Self {
        SeedCandidateContext {
            cluster_name,
            configured_seeds: configured_seeds.into(),
            tend_iteration,
        }
    }
}

/// A source of the seed hosts that the client tries when it initializes the
/// cluster, and when it seeds the cluster again because no node is active.
///
/// See the [module documentation](self) for the threading rules and an
/// example. The client uses the returned hosts as seeds, so they must carry
/// the TLS name when TLS is enabled. A host without a TLS name gets the same
/// default as a configured seed: the cluster name when set, otherwise the
/// host name.
#[async_trait::async_trait]
pub trait SeedCandidateProvider: Send + Sync {
    /// Returns the current seed candidates.
    ///
    /// The client calls this once at client initialization with
    /// [`tend_iteration`](SeedCandidateContext::tend_iteration) 0, before it
    /// seeds the cluster. It also calls it on each periodic refresh: from
    /// the discovery task in [`DiscoveryExecutionMode::Thread`], and from the
    /// cluster tend task in [`DiscoveryExecutionMode::Tend`].
    ///
    /// The client logs an error at initialization as a warning and continues
    /// with the seeds that the merge policy leaves. When none are left,
    /// construction fails with
    /// [`ClientResultCode::SeedDiscoveryFailed`](crate::ClientResultCode::SeedDiscoveryFailed).
    /// The client logs an error on a periodic refresh as a warning and keeps
    /// the previous seed list. The client catches a panic and treats it as
    /// an error, here and in [`close`](Self::close).
    ///
    /// An empty list from a periodic refresh is an answer, not a failure.
    /// The client applies the merge policy to it like any other answer.
    /// Under [`SeedMergePolicy::Replace`], an empty refresh therefore leaves
    /// the client with no seed until a later refresh returns hosts. An empty
    /// list at initialization that leaves no seed after the merge fails
    /// construction, as an error does. A host with an empty name or with
    /// port 0 (a port is 1 to 65535) fails the whole answer, as an error
    /// does, unless its name and port are those of a configured seed.
    async fn refresh_seed_candidates(&self, ctx: &SeedCandidateContext) -> Result<Vec<Host>>;

    /// Whether the candidates can change, so that the client must refresh
    /// them periodically. The client calls a provider that returns `false`
    /// once, at construction, and schedules no periodic work for it. The
    /// client calls this method once, at construction.
    fn needs_periodic_refresh(&self) -> bool;

    /// Whether [`refresh_seed_candidates`](Self::refresh_seed_candidates)
    /// honors a deadline: it does no I/O, or it bounds all of its I/O so
    /// that it returns within the time limit that the caller gives. The
    /// client refreshes only such a provider on the tend task
    /// ([`DiscoveryExecutionMode::Tend`]). The client calls this method
    /// once, at construction.
    ///
    /// Optional. The default is `false`: a provider that does not override
    /// this method makes no promise about deadlines and runs in
    /// [`DiscoveryExecutionMode::Thread`] only.
    fn supports_deadline(&self) -> bool {
        false
    }

    /// The longest time that one refresh can take, when the provider bounds
    /// its I/O by a configured timeout. For a provider that needs periodic
    /// refresh, client construction checks it against
    /// [`ClientPolicy::discovery_refresh_timeout`](crate::ClientPolicy::discovery_refresh_timeout)
    /// in thread mode and
    /// [`ClientPolicy::discovery_tend_refresh_deadline`](crate::ClientPolicy::discovery_tend_refresh_deadline)
    /// in tend mode. A timeout above the limit fails construction. `None`
    /// (the default) skips the check.
    fn refresh_timeout(&self) -> Option<Duration> {
        None
    }

    /// The provider to use in `mode`, when that differs from this one.
    ///
    /// Hidden: how a built-in provider takes a default that depends on the
    /// execution mode (the `dns` timeout). Not part of the provider
    /// contract; a custom provider leaves it alone.
    #[doc(hidden)]
    fn for_execution_mode(
        &self,
        _mode: DiscoveryExecutionMode,
    ) -> Option<Arc<dyn SeedCandidateProvider>> {
        None
    }

    /// Releases the resources of the provider. The client calls this once
    /// after [`Client::close`](crate::Client::close), when the last refresh
    /// has returned or the client has cancelled it. The client also calls
    /// it once when construction fails, before it returns the error. The
    /// client logs an error or a panic as a warning. Each client that shares
    /// a provider closes it. The default does nothing.
    async fn close(&self) -> Result<()> {
        Ok(())
    }

    /// The name the client logs for this provider: the YAML name of a
    /// built-in provider, the type name otherwise.
    fn name(&self) -> String {
        std::any::type_name::<Self>().to_string()
    }
}

impl fmt::Debug for dyn SeedCandidateProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SeedCandidateProvider")
            .field(&self.name())
            .finish()
    }
}

/// Two providers are equal when they are the same object. A policy that
/// holds one compares it by identity, as it does for its TLS configuration.
impl PartialEq for dyn SeedCandidateProvider {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::addr_eq(self, other)
    }
}

/// Changes each address that a server advertises into the address that the
/// client connects to.
///
/// See the [module documentation](self) for the threading rules and an
/// example. The translator cannot change the TLS name: the client always
/// uses the TLS name of the advertised endpoint, whatever the returned host
/// carries.
pub trait AddressTranslator: Send + Sync {
    /// Returns the host to connect to for `advertised`, or `None` when the
    /// translator has no mapping for it (a miss). `Some` is a hit, even when
    /// it equals the advertised host and port. The client applies
    /// [`ClientPolicy::translation_on_miss`](crate::ClientPolicy::translation_on_miss)
    /// to a miss.
    ///
    /// The returned port is 1 to 65535. The client treats a host with port 0
    /// as a miss and logs a warning.
    ///
    /// This method runs on the cluster tend task and must work in memory
    /// only: no I/O of any kind, including name resolution. The client
    /// catches a panic: it leaves the address out with a warning, as on a
    /// strict miss, and the tend continues. A panic in
    /// [`on_cluster_view_changed`](Self::on_cluster_view_changed) or
    /// [`close`](Self::close) causes only a warning.
    fn translate(&self, advertised: &Endpoint) -> Option<Host>;

    /// Tells the translator that the cluster view changed, so that it can
    /// drop cached state. Each client instance keeps one counter that starts
    /// at 0. The client adds one for each tend that adds or removes a node,
    /// or changes the address that a node advertises. This applies to a node
    /// from a peers list and to a node from the seeds. The view at
    /// initialization is the starting view, and the client does not call
    /// this method for it. This method runs on the tend task and must work
    /// in memory only. The default does nothing.
    fn on_cluster_view_changed(&self, view_change: u32) {
        let _ = view_change;
    }

    /// Releases the resources of the translator. The client calls this once
    /// after [`Client::close`](crate::Client::close), when no other call to
    /// the translator is in progress. `Client::close` returns after it. The
    /// client also calls it once when construction fails, before it returns
    /// the error. Each client that shares a translator closes it. This
    /// method must work in memory only, like the other methods. The default
    /// does nothing.
    fn close(&self) {}

    /// The name the client logs for this translator: the YAML name of a
    /// built-in translator, the type name otherwise.
    fn name(&self) -> String {
        std::any::type_name::<Self>().to_string()
    }
}

impl fmt::Debug for dyn AddressTranslator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("AddressTranslator")
            .field(&self.name())
            .finish()
    }
}

/// Two translators are equal when they are the same object.
impl PartialEq for dyn AddressTranslator {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::addr_eq(self, other)
    }
}

/// The info command list that returned an advertised address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SourceList {
    /// The standard lists: `peers-clear-std`, `peers-tls-std`,
    /// `service-clear-std`, `service-tls-std`.
    Standard,
    /// The alternate lists: `peers-clear-alt`, `peers-tls-alt`,
    /// `service-clear-alt`, `service-tls-alt`. The server settings
    /// `alternate-access-address` and `alternate-access-port` fill them. The
    /// client uses them when
    /// [`ClientPolicy::use_services_alternate`](crate::ClientPolicy::use_services_alternate)
    /// is set.
    Alternate,
}

/// An address that a server advertised, as an [`AddressTranslator`] gets it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Endpoint {
    /// The name of the node that advertised the address.
    pub node_name: String,
    /// The TLS certificate name of the node, if any.
    pub tls_name: Option<String>,
    /// The advertised host name or IP address.
    pub host: String,
    /// The advertised port.
    pub port: u16,
    /// The info command list the address came from.
    pub source_list: SourceList,
}

impl Endpoint {
    /// Builds an endpoint.
    #[must_use]
    pub fn new(
        node_name: impl Into<String>,
        tls_name: Option<String>,
        host: impl Into<String>,
        port: u16,
        source_list: SourceList,
    ) -> Self {
        Endpoint {
            node_name: node_name.into(),
            tls_name,
            host: host.into(),
            port,
            source_list,
        }
    }

    /// The advertised address as a [`Host`] with the advertised TLS name.
    #[must_use]
    pub fn to_host(&self) -> Host {
        Host {
            name: self.host.clone(),
            tls_name: self.tls_name.clone(),
            port: self.port,
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {}:{} {:?}",
            self.node_name, self.host, self.port, self.source_list
        )
    }
}

/// What the client does when the address translator has no mapping for an
/// advertised endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TranslationMissMode {
    /// Connect to the advertised endpoint unchanged. YAML value:
    /// `pass_through`. The default. When the policy sets a translator, the
    /// client logs the miss as a warning, once for each node and advertised
    /// address. The client remembers at most 4096 of these pairs. It then
    /// clears the record and starts again, so a cluster whose nodes change
    /// address does not grow it without limit.
    #[default]
    PassThrough,
    /// Do not connect to the advertised endpoint. The miss fails with
    /// [`ErrorKind::TranslationMiss`](crate::ErrorKind::TranslationMiss).
    /// The client logs a missed peer as a warning and tries it again on the
    /// next tend. A seed is refused the same way when the translator maps none
    /// of the addresses it advertises for itself. When no seed is left,
    /// client construction fails with the `TranslationMiss` error, so a
    /// strict configuration must map its seeds too. YAML value: `strict`.
    Strict,
}

impl TranslationMissMode {
    /// The YAML spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            TranslationMissMode::PassThrough => "pass_through",
            TranslationMissMode::Strict => "strict",
        }
    }

    /// The YAML spellings, for error messages.
    pub const VALUES: [&'static str; 2] = ["pass_through", "strict"];
}

impl FromStr for TranslationMissMode {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "pass_through" => Ok(TranslationMissMode::PassThrough),
            "strict" => Ok(TranslationMissMode::Strict),
            other => Err(Error::invalid_argument(format!(
                "Invalid translation on_miss value '{other}': valid values: {}",
                Self::VALUES.join(", ")
            ))),
        }
    }
}

impl fmt::Display for TranslationMissMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Where the client runs the refreshes of a seed candidate provider that
/// needs periodic refresh. See the [module documentation](self#execution-modes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum DiscoveryExecutionMode {
    /// One background task of the client makes every refresh, the first
    /// included, and publishes the seed list. The tend task only reads the
    /// list. The default. YAML value: `thread`.
    #[default]
    Thread,
    /// The client starts no task. The first refresh runs in the client
    /// constructor and later ones run on the cluster tend task, each within
    /// [`discovery_tend_refresh_deadline`](crate::ClientPolicy::discovery_tend_refresh_deadline).
    /// The provider must return `true` from
    /// [`supports_deadline`](SeedCandidateProvider::supports_deadline).
    /// YAML value: `tend`.
    Tend,
}

impl DiscoveryExecutionMode {
    /// The YAML spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            DiscoveryExecutionMode::Thread => "thread",
            DiscoveryExecutionMode::Tend => "tend",
        }
    }

    /// The YAML spellings, for error messages.
    pub const VALUES: [&'static str; 2] = ["thread", "tend"];
}

impl FromStr for DiscoveryExecutionMode {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "thread" => Ok(DiscoveryExecutionMode::Thread),
            "tend" => Ok(DiscoveryExecutionMode::Tend),
            other => Err(Error::invalid_argument(format!(
                "Invalid discovery execution_mode value '{other}': valid values: {}",
                Self::VALUES.join(", ")
            ))),
        }
    }
}

impl fmt::Display for DiscoveryExecutionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How the client combines the static and the discovered seeds into the
/// seed list.
///
/// The static seeds are the hosts passed to the client constructor. The
/// discovered seeds are the hosts that the provider returns. The client
/// removes duplicate hosts (same name and port) and keeps the first
/// occurrence. The policy only orders the seed attempts. It does not change
/// node identity. Without a configured provider, every policy gives the
/// static seeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SeedMergePolicy {
    /// Static seeds first, then discovered seeds. An empty discovery result
    /// leaves only the static seeds. Use it to move an existing deployment
    /// to discovery: the static seeds stay a known endpoint until discovery
    /// returns hosts. The default. YAML value: `merge`.
    #[default]
    Merge,
    /// At initialization, as [`Merge`](Self::Merge). After that, the
    /// discovered seeds of each refresh replace the list, and the client no
    /// longer tries the static seeds. An empty refresh empties the list: the
    /// client then has no seed until a later refresh returns hosts. For a new
    /// cloud deployment where the static seeds only bootstrap the client.
    /// YAML value: `replace`.
    Replace,
    /// Discovered seeds only. When discovery returns none, at initialization
    /// or on a refresh, the client uses the static seeds. Use it when the
    /// static seeds are only an emergency fallback. YAML value:
    /// `discovery_only`.
    DiscoveryOnly,
}

impl SeedMergePolicy {
    /// The YAML spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            SeedMergePolicy::Merge => "merge",
            SeedMergePolicy::Replace => "replace",
            SeedMergePolicy::DiscoveryOnly => "discovery_only",
        }
    }

    /// The YAML spellings, for error messages.
    pub const VALUES: [&'static str; 3] = ["merge", "replace", "discovery_only"];

    /// Combines `static_seeds` and `discovered` seeds for this policy.
    /// `init` is true for the call at client initialization.
    #[must_use]
    pub fn merge(self, static_seeds: &[Host], discovered: &[Host], init: bool) -> Vec<Host> {
        match self {
            SeedMergePolicy::Replace if !init => distinct(&[discovered]),
            SeedMergePolicy::DiscoveryOnly => {
                if discovered.is_empty() {
                    distinct(&[static_seeds])
                } else {
                    distinct(&[discovered])
                }
            }
            SeedMergePolicy::Merge | SeedMergePolicy::Replace => {
                distinct(&[static_seeds, discovered])
            }
        }
    }
}

/// The hosts of `lists`, in order, without a second occurrence of the same
/// name and port (the TLS name does not take part, as in Java).
fn distinct(lists: &[&[Host]]) -> Vec<Host> {
    let mut out: Vec<Host> = Vec::new();
    for list in lists {
        for host in *list {
            if !out
                .iter()
                .any(|h| h.name == host.name && h.port == host.port)
            {
                out.push(host.clone());
            }
        }
    }
    out
}

impl FromStr for SeedMergePolicy {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        match s {
            "merge" => Ok(SeedMergePolicy::Merge),
            "replace" => Ok(SeedMergePolicy::Replace),
            "discovery_only" => Ok(SeedMergePolicy::DiscoveryOnly),
            other => Err(Error::invalid_argument(format!(
                "Invalid discovery merge_policy value '{other}': valid values: {}",
                Self::VALUES.join(", ")
            ))),
        }
    }
}

impl fmt::Display for SeedMergePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Applies `translator` to `advertised`, and the miss mode to its answer.
/// Returns the host to connect to, always with the advertised TLS name.
///
/// # Errors
///
/// [`ErrorKind::TranslationMiss`](crate::ErrorKind::TranslationMiss) on a
/// miss under [`TranslationMissMode::Strict`].
pub fn translate(
    translator: &dyn AddressTranslator,
    on_miss: TranslationMissMode,
    advertised: &Endpoint,
) -> Result<Host> {
    translate_noting(translator, on_miss, advertised, None)
}

/// The pass-through misses a client has warned of: a translator set by the
/// user that has no mapping for an address is a likely gap in its map, and
/// the client says so once for each node and advertised address, not on
/// every tend.
///
/// The addresses it remembers are bounded: in a cluster whose nodes come
/// and go at new addresses (pods of Kubernetes) they would gather for as
/// long as the client lives. At [`PASS_THROUGH_MISSES_MAX`] the set is
/// emptied and starts again, so an address that still misses is warned of
/// once more.
#[derive(Debug, Default)]
pub(crate) struct PassThroughMisses {
    seen: Mutex<HashSet<(String, String, u16)>>,
}

/// The most pass-through misses a client remembers having warned of.
pub(crate) const PASS_THROUGH_MISSES_MAX: usize = 4096;

impl PassThroughMisses {
    /// The warning for a pass-through miss on `advertised`, the first time
    /// it is asked for that node and address; `None` afterwards.
    pub(crate) fn first(&self, translator: &str, advertised: &Endpoint) -> Option<String> {
        let key = (advertised.node_name.clone(), advertised.host.clone(), advertised.port);
        {
            let mut seen = crate::locks::lock(&self.seen);
            if seen.contains(&key) {
                return None;
            }
            if seen.len() >= PASS_THROUGH_MISSES_MAX {
                seen.clear();
            }
            seen.insert(key);
        }
        let list = match advertised.source_list {
            SourceList::Alternate => "alternate",
            SourceList::Standard => "standard",
        };
        Some(format!(
            "Address translator {translator} has no mapping for node {} advertised address \
             {}:{} in the {list} list. Connecting to the advertised address because \
             translation.on_miss is pass_through",
            advertised.node_name, advertised.host, advertised.port
        ))
    }
}

/// Runs a call into a translator, giving what its panic said in place of
/// the panic.
pub(crate) fn guarded<T>(call: impl FnOnce() -> T) -> std::result::Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(call)).map_err(|panic| panic_text(&*panic))
}

/// What a panic said.
pub(crate) fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|text| (*text).to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".to_string())
}

/// [`translate`], warning of a pass-through miss the first time `misses`
/// sees it.
pub(crate) fn translate_noting(
    translator: &dyn AddressTranslator,
    on_miss: TranslationMissMode,
    advertised: &Endpoint,
    misses: Option<&PassThroughMisses>,
) -> Result<Host> {
    // A translator is the application's code. One that panics has failed
    // for this address, which the callers leave out as they do a strict
    // miss; the tend that asked goes on.
    let answer = guarded(|| translator.translate(advertised)).map_err(|panic| {
        Error::client_error(format!(
            "Address translator {} panicked for node {} advertised address {}:{}: {panic}. \
             The address is not used",
            translator.name(),
            advertised.node_name,
            advertised.host,
            advertised.port
        ))
    })?;
    // A port is 1 to 65535. A translator that answers port 0 has named no
    // address to connect to, which is a miss, not a host.
    let answer = answer.filter(|host| {
        if host.port == 0 {
            warn!(
                "Address translator {} returned {} with port 0, outside 1-65535, for {}:{}. \
                 Treated as a miss",
                translator.name(),
                host.name,
                advertised.host,
                advertised.port
            );
        }
        host.port != 0
    });
    match answer {
        Some(mut host) => {
            if host.tls_name != advertised.tls_name {
                host.tls_name.clone_from(&advertised.tls_name);
            }
            Ok(host)
        }
        None => match on_miss {
            TranslationMissMode::Strict => {
                Err(Error::translation_miss(advertised, &translator.name()))
            }
            TranslationMissMode::PassThrough => {
                let warning = misses.and_then(|m| m.first(&translator.name(), advertised));
                if let Some(warning) = warning {
                    warn!("{warning}");
                }
                Ok(advertised.to_host())
            }
        },
    }
}

// ---------------------------------------------------------------------------
// Built-in providers and translators
// ---------------------------------------------------------------------------

/// A seed candidate provider over a fixed list of hosts.
///
/// This is the default, over the hosts passed to the client constructor,
/// when
/// [`ClientPolicy::seed_candidate_provider`](crate::ClientPolicy::seed_candidate_provider)
/// is not set. The client calls it once, at construction, and never on the
/// tend task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaticSeedCandidateProvider {
    hosts: Vec<Host>,
}

impl StaticSeedCandidateProvider {
    /// Builds a provider over `hosts`.
    #[must_use]
    pub fn new(hosts: impl Into<Vec<Host>>) -> Self {
        StaticSeedCandidateProvider {
            hosts: hosts.into(),
        }
    }

    /// The fixed hosts.
    #[must_use]
    pub fn hosts(&self) -> &[Host] {
        &self.hosts
    }
}

#[async_trait::async_trait]
impl SeedCandidateProvider for StaticSeedCandidateProvider {
    async fn refresh_seed_candidates(&self, _ctx: &SeedCandidateContext) -> Result<Vec<Host>> {
        Ok(self.hosts.clone())
    }

    /// `false`: the hosts never change.
    fn needs_periodic_refresh(&self) -> bool {
        false
    }

    /// `true`: the provider does no I/O.
    fn supports_deadline(&self) -> bool {
        true
    }

    fn name(&self) -> String {
        STATIC_PROVIDER.to_string()
    }
}

/// An address translator that maps an advertised host name to another host
/// name.
///
/// It keeps the port. This is the default, over
/// [`ClientPolicy::ip_map`](crate::ClientPolicy::ip_map), when
/// [`ClientPolicy::address_translator`](crate::ClientPolicy::address_translator)
/// is not set. YAML: `provider: static-map` with `static_map`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StaticMapAddressTranslator {
    ip_map: Option<HashMap<String, String>>,
}

impl StaticMapAddressTranslator {
    /// Builds a translator over `ip_map`. `None` misses every endpoint.
    #[must_use]
    pub const fn new(ip_map: Option<HashMap<String, String>>) -> Self {
        StaticMapAddressTranslator { ip_map }
    }

    /// The map.
    #[must_use]
    pub const fn ip_map(&self) -> Option<&HashMap<String, String>> {
        self.ip_map.as_ref()
    }
}

impl AddressTranslator for StaticMapAddressTranslator {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        let mapped = self.ip_map.as_ref()?.get(&advertised.host)?;
        Some(Host {
            name: mapped.clone(),
            tls_name: advertised.tls_name.clone(),
            port: advertised.port,
        })
    }

    fn name(&self) -> String {
        STATIC_MAP_TRANSLATOR.to_string()
    }
}

/// An address translator that returns every advertised address unchanged.
///
/// Use it when each server advertises an address and port that the client
/// can reach, as with `use_services_alternate` and `alternate-access-port`.
/// It never misses. YAML: `provider: pass-through`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PassThroughAddressTranslator;

impl AddressTranslator for PassThroughAddressTranslator {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        Some(advertised.to_host())
    }

    fn name(&self) -> String {
        PASS_THROUGH_TRANSLATOR.to_string()
    }
}

/// An address translator that maps an advertised `host:port` or node name
/// to a `host:port`.
///
/// Write an IPv6 host in a key in brackets (`[2001:db8::1]:3000`). A
/// `host:port` key takes precedence over a node name key. YAML:
/// `provider: port-map` with `port_map`.
///
/// On AWS, a Network Load Balancer has at most 50 listeners, and each
/// listener serves one port. A layout that gives every node its own port on
/// one endpoint therefore reaches at most 50 nodes per endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortMapAddressTranslator {
    endpoints: HashMap<String, Host>,
    nodes: HashMap<String, Host>,
}

impl PortMapAddressTranslator {
    /// Builds a translator from `port_map`. Every value, and every key that
    /// holds a colon, must be a `host:port` with the port in 1 to 65535.
    ///
    /// # Errors
    ///
    /// An invalid entry fails with a message that names it.
    pub fn new<K, V>(port_map: impl IntoIterator<Item = (K, V)>) -> Result<Self>
    where
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut endpoints = HashMap::new();
        let mut nodes = HashMap::new();
        for (key, value) in port_map {
            let (key, value) = (key.as_ref(), value.as_ref());
            if key.is_empty() {
                return Err(invalid_entry(key, value, "key is empty"));
            }
            let target = parse_host_port(key, value, value)?;
            if key.contains(':') {
                let advertised = parse_host_port(key, value, key)?;
                if endpoints
                    .insert(endpoint_key(&advertised.name, advertised.port), target)
                    .is_some()
                {
                    return Err(invalid_entry(key, value, "duplicates another key"));
                }
            } else {
                nodes.insert(key.to_string(), target);
            }
        }
        Ok(PortMapAddressTranslator { endpoints, nodes })
    }
}

fn endpoint_key(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn invalid_entry(key: &str, value: &str, reason: &str) -> Error {
    Error::invalid_argument(format!("Invalid port-map entry {key}: {value}: {reason}"))
}

/// Parses `address` (`host:port`, IPv6 host in brackets) for the entry
/// `key: value`.
fn parse_host_port(key: &str, value: &str, address: &str) -> Result<Host> {
    let Some(index) = address.rfind(':') else {
        return Err(invalid_entry(key, value, &format!("{address} is not host:port")));
    };
    let mut host = &address[..index];
    if let Some(inner) = host.strip_prefix('[') {
        host = inner.strip_suffix(']').ok_or_else(|| {
            invalid_entry(
                key,
                value,
                &format!("{address} has an invalid bracketed IPv6 host"),
            )
        })?;
    } else if host.contains(':') {
        return Err(invalid_entry(
            key,
            value,
            &format!("{address} has an IPv6 host that is not in brackets"),
        ));
    }
    if host.is_empty() {
        return Err(invalid_entry(key, value, &format!("{address} has an empty host")));
    }
    let port_str = &address[index + 1..];
    let port: i64 = port_str.parse().map_err(|_| {
        invalid_entry(
            key,
            value,
            &format!("{address} has an invalid port {port_str}"),
        )
    })?;
    if !(1..=65535).contains(&port) {
        return Err(invalid_entry(
            key,
            value,
            &format!("{address} has port {port} out of range 1-65535"),
        ));
    }
    Ok(Host::new(host, port as u16))
}

impl AddressTranslator for PortMapAddressTranslator {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        let target = self
            .endpoints
            .get(&endpoint_key(&advertised.host, advertised.port))
            .or_else(|| self.nodes.get(&advertised.node_name))?;
        Some(Host {
            name: target.name.clone(),
            tls_name: advertised.tls_name.clone(),
            port: target.port,
        })
    }

    fn name(&self) -> String {
        PORT_MAP_TRANSLATOR.to_string()
    }
}

/// A shared provider handle, as [`ClientPolicy`](crate::ClientPolicy) holds
/// it.
pub type SharedSeedCandidateProvider = Arc<dyn SeedCandidateProvider>;
/// A shared translator handle, as [`ClientPolicy`](crate::ClientPolicy) holds
/// it.
pub type SharedAddressTranslator = Arc<dyn AddressTranslator>;

#[cfg(test)]
mod tests {
    use super::*;

    fn h(name: &str, port: u16) -> Host {
        Host::new(name, port)
    }

    fn ep(node: &str, host: &str, port: u16) -> Endpoint {
        Endpoint::new(node, None, host, port, SourceList::Standard)
    }

    fn statics() -> Vec<Host> {
        vec![h("s1", 3000), h("s2", 3000)]
    }

    fn discovered() -> Vec<Host> {
        // The second one equals s2 by name and port but carries a TLS name:
        // dedup ignores the TLS name and keeps the first occurrence.
        vec![h("d1", 3000), Host::new_tls("s2", "tls", 3000), h("d2", 3000)]
    }

    #[test]
    fn merge_order() {
        let p = SeedMergePolicy::Merge;
        let expected = vec![h("s1", 3000), h("s2", 3000), h("d1", 3000), h("d2", 3000)];
        assert_eq!(p.merge(&statics(), &discovered(), true), expected);
        assert_eq!(p.merge(&statics(), &discovered(), false), expected);
        // The static copy of s2 wins, so no TLS name.
        assert_eq!(p.merge(&statics(), &discovered(), true)[1].tls_name, None);
        assert_eq!(p.merge(&statics(), &[], true), statics());
        assert_eq!(p.merge(&statics(), &[], false), statics());
    }

    #[test]
    fn replace_order() {
        let p = SeedMergePolicy::Replace;
        assert_eq!(
            p.merge(&statics(), &discovered(), true),
            vec![h("s1", 3000), h("s2", 3000), h("d1", 3000), h("d2", 3000)]
        );
        let after = p.merge(&statics(), &discovered(), false);
        assert_eq!(
            after,
            vec![h("d1", 3000), Host::new_tls("s2", "tls", 3000), h("d2", 3000)]
        );
        assert_eq!(after[1].tls_name.as_deref(), Some("tls"));
        assert_eq!(p.merge(&statics(), &[], true), statics());
        assert!(p.merge(&statics(), &[], false).is_empty());
    }

    #[test]
    fn discovery_only_order() {
        let p = SeedMergePolicy::DiscoveryOnly;
        let expected = vec![h("d1", 3000), Host::new_tls("s2", "tls", 3000), h("d2", 3000)];
        assert_eq!(p.merge(&statics(), &discovered(), true), expected);
        assert_eq!(p.merge(&statics(), &discovered(), false), expected);
        assert_eq!(p.merge(&statics(), &[], true), statics());
        assert_eq!(p.merge(&statics(), &[], false), statics());
    }

    #[test]
    fn policy_and_miss_mode_parse_their_yaml_names() {
        assert_eq!("merge".parse::<SeedMergePolicy>().unwrap(), SeedMergePolicy::Merge);
        assert_eq!(
            "replace".parse::<SeedMergePolicy>().unwrap(),
            SeedMergePolicy::Replace
        );
        assert_eq!(
            "discovery_only".parse::<SeedMergePolicy>().unwrap(),
            SeedMergePolicy::DiscoveryOnly
        );
        let err = "MERGE".parse::<SeedMergePolicy>().unwrap_err();
        assert!(err.to_string().contains("merge, replace, discovery_only"), "{err}");
        assert_eq!(
            "pass_through".parse::<TranslationMissMode>().unwrap(),
            TranslationMissMode::PassThrough
        );
        assert_eq!(
            "strict".parse::<TranslationMissMode>().unwrap(),
            TranslationMissMode::Strict
        );
        assert!("drop".parse::<TranslationMissMode>().is_err());
        assert_eq!(SeedMergePolicy::default(), SeedMergePolicy::Merge);
        assert_eq!(TranslationMissMode::default(), TranslationMissMode::PassThrough);
    }

    // ---- static-map ----

    #[test]
    fn static_map_hit_replaces_host_name_and_keeps_port_and_tls_name() {
        let map = HashMap::from([("10.0.0.1".to_string(), "192.168.1.1".to_string())]);
        let t = StaticMapAddressTranslator::new(Some(map));
        let advertised = Endpoint::new("n1", Some("tls1".into()), "10.0.0.1", 3100, SourceList::Standard);
        assert_eq!(
            t.translate(&advertised),
            Some(Host::new_tls("192.168.1.1", "tls1", 3100))
        );
        assert_eq!(t.translate(&ep("n1", "10.0.0.9", 3000)), None);
        assert_eq!(StaticMapAddressTranslator::new(None).translate(&ep("n1", "10.0.0.1", 3000)), None);
        assert_eq!(t.name(), "static-map");
    }

    // ---- pass-through ----

    #[test]
    fn pass_through_returns_the_advertised_endpoint_unchanged() {
        let t = PassThroughAddressTranslator;
        assert_eq!(t.translate(&ep("n1", "10.0.0.1", 3000)), Some(h("10.0.0.1", 3000)));
        assert_eq!(t.translate(&ep("n1", "2001:db8::1", 3000)), Some(h("2001:db8::1", 3000)));
        assert_eq!(t.translate(&ep("n1", "node.example.com", 3000)), Some(h("node.example.com", 3000)));
        let tls = Endpoint::new("n1", Some("other".into()), "10.0.0.1", 3000, SourceList::Alternate);
        assert_eq!(t.translate(&tls), Some(Host::new_tls("10.0.0.1", "other", 3000)));
        assert_eq!(t.name(), "pass-through");
    }

    // ---- port-map ----

    fn port_map(entries: &[(&str, &str)]) -> PortMapAddressTranslator {
        PortMapAddressTranslator::new(entries.iter().copied()).expect("valid port map")
    }

    #[test]
    fn port_map_host_port_key_hit_replaces_host_and_port() {
        let t = port_map(&[("10.0.0.1:3000", "lb.example.com:30001")]);
        let advertised = Endpoint::new("n1", Some("tls1".into()), "10.0.0.1", 3000, SourceList::Standard);
        assert_eq!(
            t.translate(&advertised),
            Some(Host::new_tls("lb.example.com", "tls1", 30001))
        );
        // A hit keeps a missing TLS name missing.
        assert_eq!(t.translate(&ep("n1", "10.0.0.1", 3000)), Some(h("lb.example.com", 30001)));
        // Another port misses.
        assert_eq!(t.translate(&ep("n1", "10.0.0.1", 3001)), None);
        assert_eq!(t.name(), "port-map");
    }

    #[test]
    fn port_map_node_name_key_matches_any_advertised_address_of_that_node() {
        let t = port_map(&[("BB9020011AC4202", "lb.example.com:30002")]);
        assert_eq!(
            t.translate(&ep("BB9020011AC4202", "10.0.0.1", 3000)),
            Some(h("lb.example.com", 30002))
        );
        assert_eq!(
            t.translate(&ep("BB9020011AC4202", "10.0.0.7", 4000)),
            Some(h("lb.example.com", 30002))
        );
        assert_eq!(t.translate(&ep("OTHER", "10.0.0.1", 3000)), None);
        assert_eq!(t.translate(&ep("", "10.0.0.1", 3000)), None);
    }

    #[test]
    fn port_map_ipv6_keys_and_values() {
        let t = port_map(&[
            ("[2001:db8::1]:3000", "lb.example.com:30002"),
            ("10.0.0.2:3000", "[2001:db8::9]:30003"),
            ("[2001:db8::3]:3000", "[2001:db8::4]:30004"),
        ]);
        assert_eq!(t.translate(&ep("n", "2001:db8::1", 3000)), Some(h("lb.example.com", 30002)));
        assert_eq!(t.translate(&ep("n", "10.0.0.2", 3000)), Some(h("2001:db8::9", 30003)));
        assert_eq!(t.translate(&ep("n", "2001:db8::3", 3000)), Some(h("2001:db8::4", 30004)));
    }

    #[test]
    fn port_map_host_port_key_takes_precedence_over_node_name() {
        let t = port_map(&[("10.0.0.1:3000", "lb:1"), ("BB9", "lb:2")]);
        assert_eq!(t.translate(&ep("BB9", "10.0.0.1", 3000)), Some(h("lb", 1)));
        assert_eq!(t.translate(&ep("BB9", "10.0.0.2", 3000)), Some(h("lb", 2)));
    }

    #[test]
    fn port_map_empty_map_misses_everything() {
        let t = port_map(&[]);
        assert_eq!(t.translate(&ep("n", "10.0.0.1", 3000)), None);
    }

    #[test]
    fn port_map_invalid_entries_are_rejected_naming_the_entry() {
        let cases: &[(&str, &str, &str)] = &[
            ("", "lb:1", "key is empty"),
            ("10.0.0.1:3000", "lb", "lb is not host:port"),
            ("10.0.0.1:3000", ":30001", ":30001 has an empty host"),
            ("10.0.0.1:3000", "lb:x", "lb:x has an invalid port x"),
            ("10.0.0.1:3000", "lb:0", "lb:0 has port 0 out of range 1-65535"),
            ("10.0.0.1:3000", "lb:65536", "lb:65536 has port 65536 out of range 1-65535"),
            ("2001:db8::1:3000", "lb:1", "has an IPv6 host that is not in brackets"),
            ("[2001:db8::1:3000", "lb:1", "has an invalid bracketed IPv6 host"),
            ("10.0.0.1:x", "lb:1", "10.0.0.1:x has an invalid port x"),
        ];
        for (key, value, reason) in cases {
            let err = PortMapAddressTranslator::new([(*key, *value)]).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains(&format!("Invalid port-map entry {key}: {value}")), "{msg}");
            assert!(msg.contains(reason), "{msg} should contain {reason}");
        }
    }

    #[test]
    fn port_map_equivalent_host_port_keys_are_rejected() {
        let err = PortMapAddressTranslator::new([
            ("[2001:db8::1]:3000", "lb:1"),
            ("[2001:db8::1]:3000", "lb:2"),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("duplicates another key"), "{err}");
    }

    #[test]
    fn port_map_port_range_bounds_are_accepted() {
        let t = port_map(&[("a:1", "lb:65535"), ("b:65535", "lb:1")]);
        assert_eq!(t.translate(&ep("n", "a", 1)), Some(h("lb", 65535)));
        assert_eq!(t.translate(&ep("n", "b", 65535)), Some(h("lb", 1)));
    }

    // ---- translate() with the miss mode ----

    #[test]
    fn translate_applies_the_miss_mode_and_keeps_the_advertised_tls_name() {
        struct Renamer;
        impl AddressTranslator for Renamer {
            fn translate(&self, advertised: &Endpoint) -> Option<Host> {
                (advertised.host == "hit").then(|| Host::new_tls("x", "changed", 9))
            }
        }
        let hit = Endpoint::new("n", Some("adv".into()), "hit", 1, SourceList::Standard);
        let miss = Endpoint::new("n", Some("adv".into()), "miss", 1, SourceList::Alternate);

        // The TLS name on the returned host is replaced by the advertised one.
        let got = translate(&Renamer, TranslationMissMode::Strict, &hit).unwrap();
        assert_eq!(got, Host::new_tls("x", "adv", 9));

        // Pass-through miss: the advertised endpoint unchanged.
        let got = translate(&Renamer, TranslationMissMode::PassThrough, &miss).unwrap();
        assert_eq!(got, Host::new_tls("miss", "adv", 1));

        // Strict miss: a typed error naming the translator and the list.
        let err = translate(&Renamer, TranslationMissMode::Strict, &miss).unwrap_err();
        assert!(matches!(err.kind(), crate::ErrorKind::TranslationMiss));
        assert_eq!(err.result_code(), -25);
        let msg = err.to_string();
        assert!(msg.contains("miss:1"), "{msg}");
        assert!(msg.contains("in the alternate list"), "{msg}");
        assert!(msg.contains("node n"), "{msg}");
        assert!(msg.contains(&Renamer.name()), "{msg}");
        let std_err = translate(&Renamer, TranslationMissMode::Strict, &ep("n", "miss", 1)).unwrap_err();
        assert!(std_err.to_string().contains("in the standard list"));
    }

    /// A translator's answer with port 0 names no address to connect to: it
    /// is a miss, and the miss mode decides what follows.
    #[test]
    fn a_translation_to_port_zero_is_a_miss() {
        struct ToPortZero;
        impl AddressTranslator for ToPortZero {
            fn translate(&self, _: &Endpoint) -> Option<Host> {
                Some(Host::new("lb", 0))
            }
        }
        let advertised = ep("n", "10.0.0.1", 3000);

        let err = translate(&ToPortZero, TranslationMissMode::Strict, &advertised).unwrap_err();
        assert!(matches!(err.kind(), crate::ErrorKind::TranslationMiss), "{err}");

        let got = translate(&ToPortZero, TranslationMissMode::PassThrough, &advertised).unwrap();
        assert_eq!(got, Host::new("10.0.0.1", 3000), "the advertised address, not port 0");
    }

    /// A provider that says nothing about deadlines does not support them.
    #[test]
    fn supports_deadline_defaults_to_false() {
        struct Minimal;
        #[async_trait::async_trait]
        impl SeedCandidateProvider for Minimal {
            async fn refresh_seed_candidates(&self, _: &SeedCandidateContext) -> Result<Vec<Host>> {
                Ok(vec![])
            }
            fn needs_periodic_refresh(&self) -> bool {
                false
            }
        }
        assert!(!Minimal.supports_deadline());
        assert!(
            StaticSeedCandidateProvider::new(vec![]).supports_deadline(),
            "the built-in static provider does no I/O and says so"
        );
    }

    #[test]
    fn custom_translator_name_is_the_type_name_and_built_ins_use_yaml_names() {
        struct Custom;
        impl AddressTranslator for Custom {
            fn translate(&self, _: &Endpoint) -> Option<Host> {
                None
            }
        }
        assert!(Custom.name().ends_with("Custom"));
        let shared: SharedAddressTranslator = Arc::new(PassThroughAddressTranslator);
        assert_eq!(format!("{shared:?}"), "AddressTranslator(\"pass-through\")");
        let provider: SharedSeedCandidateProvider = Arc::new(StaticSeedCandidateProvider::new(vec![]));
        assert_eq!(format!("{provider:?}"), "SeedCandidateProvider(\"static\")");
        // Identity comparison.
        assert!(shared == shared.clone());
        let other: SharedAddressTranslator = Arc::new(PassThroughAddressTranslator);
        assert!(shared != other);
    }

    // A translator that panics is an error for that address, under either
    // miss mode, and the panic goes no further.
    #[test]
    fn a_translator_that_panics_is_an_error_for_that_address() {
        struct Broken;
        impl AddressTranslator for Broken {
            fn translate(&self, advertised: &Endpoint) -> Option<Host> {
                panic!("no table for {}", advertised.node_name)
            }
            fn name(&self) -> String {
                "broken".to_string()
            }
        }
        let asked = Endpoint::new("BB9A", None, "10.0.0.1", 3000, SourceList::Standard);
        for mode in [TranslationMissMode::PassThrough, TranslationMissMode::Strict] {
            let err = translate_noting(&Broken, mode, &asked, None).unwrap_err();
            assert!(
                err.to_string().ends_with(
                    "Address translator broken panicked for node BB9A advertised address \
                     10.0.0.1:3000: no table for BB9A. The address is not used"
                ),
                "{err}"
            );
        }
    }

    /// A pass-through miss is warned of once for a node and an advertised
    /// address, and never for a hit or a strict miss.
    #[test]
    fn a_pass_through_miss_is_warned_of_once_per_node_and_address() {
        struct OnlyHit;
        impl AddressTranslator for OnlyHit {
            fn translate(&self, advertised: &Endpoint) -> Option<Host> {
                (advertised.host == "hit").then(|| Host::new("x", 9))
            }
            fn name(&self) -> String {
                "only-hit".to_string()
            }
        }
        let misses = PassThroughMisses::default();
        let miss = Endpoint::new("BB9A", None, "10.0.0.1", 3000, SourceList::Alternate);
        assert_eq!(
            misses.first("only-hit", &miss).as_deref(),
            Some(
                "Address translator only-hit has no mapping for node BB9A advertised address \
                 10.0.0.1:3000 in the alternate list. Connecting to the advertised address \
                 because translation.on_miss is pass_through"
            )
        );
        assert_eq!(misses.first("only-hit", &miss), None);
        // Another address of the node, and the address on another node.
        assert!(misses.first("only-hit", &ep("BB9A", "10.0.0.1", 3001)).is_some());
        assert!(misses.first("only-hit", &ep("BB9B", "10.0.0.1", 3000)).is_some());
        assert_eq!(misses.first("only-hit", &miss), None);

        // The set does not grow without end: once full it starts again,
        // and an address warned of before is warned of once more.
        let misses = PassThroughMisses::default();
        for port in 0..PASS_THROUGH_MISSES_MAX {
            let port = u16::try_from(port).unwrap();
            assert!(misses.first("only-hit", &ep("BB9A", "10.0.0.2", port)).is_some());
        }
        assert_eq!(crate::locks::lock(&misses.seen).len(), PASS_THROUGH_MISSES_MAX);
        assert!(misses.first("only-hit", &ep("BB9A", "10.0.0.3", 1)).is_some());
        assert_eq!(crate::locks::lock(&misses.seen).len(), 1);
        assert!(misses.first("only-hit", &ep("BB9A", "10.0.0.2", 0)).is_some());
        assert_eq!(misses.first("only-hit", &ep("BB9A", "10.0.0.2", 0)), None);

        // `translate_noting` asks only on a pass-through miss.
        let misses = PassThroughMisses::default();
        let on = Some(&misses);
        let hit = ep("BB9A", "hit", 1);
        let other = ep("BB9A", "other", 1);
        translate_noting(&OnlyHit, TranslationMissMode::PassThrough, &hit, on).unwrap();
        translate_noting(&OnlyHit, TranslationMissMode::Strict, &other, on).unwrap_err();
        assert!(misses.first("only-hit", &other).is_some(), "not noted by a strict miss");
        let third = ep("BB9A", "third", 1);
        let got = translate_noting(&OnlyHit, TranslationMissMode::PassThrough, &third, on).unwrap();
        assert_eq!(got, Host::new("third", 1));
        assert_eq!(misses.first("only-hit", &third), None, "noted by the pass-through miss");
    }

    #[test]
    fn collision_error_lists_three_shared_addresses_and_those_not_tried() {
        let shared: Vec<(Host, String)> = (1..=5)
            .map(|i| (h(&format!("h{i}"), 3000), format!("BB9{i}")))
            .collect();
        let err = Error::translation_collisions("BB9A", &shared[..2], &[], "port-map");
        assert!(
            err.to_string().ends_with(
                "Address translator port-map left node BB9A with no address of its own: \
                 h1:3000 is used by BB91, h2:3000 is used by BB92. Give each node its own \
                 reachable address or mapping"
            ),
            "{err}"
        );
        let err = Error::translation_collisions("BB9A", &shared, &[], "port-map");
        assert!(
            err.to_string().contains(
                ": h1:3000 is used by BB91, h2:3000 is used by BB92, h3:3000 is used by BB93 \
                 and 2 more. Give each node"
            ),
            "{err}"
        );
        let not_tried = [h("own.example.com", 3000), h("10.0.0.9", 3000)];
        let err = Error::translation_collisions("BB9A", &shared[..1], &not_tried, "static-map");
        assert!(
            err.to_string().ends_with(
                "Address translator static-map left node BB9A with no address of its own: \
                 h1:3000 is used by BB91. Not tried: own.example.com:3000, 10.0.0.9:3000. Give \
                 each node its own reachable address or mapping"
            ),
            "{err}"
        );
    }

    #[test]
    fn a_skipped_address_is_a_warning_only_when_the_translator_produced_it() {
        use crate::cluster::peers::Peer;
        use crate::cluster::{shared_owner, skip_line, SharedAddresses};

        // B advertises 10.0.0.2, which the translator turned into C's
        // address; C advertises that address itself.
        let mut b = Peer::new("BB9B", vec![h("127.0.0.1", 3000), h("10.0.0.7", 3000)]);
        b.translated.push(h("127.0.0.1", 3000));
        let c = Peer::new("BB9C", vec![h("127.0.0.1", 3000)]);
        let peers = [b.clone(), c.clone()];

        let (level, line) = skip_line(&b, &b.hosts[0], "BB9C", "static-map");
        assert_eq!(level, log::Level::Warn);
        assert_eq!(
            line,
            "Skip address 127.0.0.1:3000 of node BB9B because node BB9C also has it. Address \
             translator static-map"
        );
        let (level, _) = skip_line(&c, &c.hosts[0], "BB9B", "static-map");
        assert_eq!(level, log::Level::Info);

        // B keeps an address of its own and is no collision; C has none.
        let mut shared = SharedAddresses::default();
        assert_eq!(shared_owner(&b, &b.hosts[0], &peers, &[]).as_deref(), Some("BB9C"));
        assert_eq!(shared_owner(&b, &b.hosts[1], &peers, &[]), None);
        shared.add(&b.hosts[0], "BB9C".to_string());
        assert!(shared.collision(&b, "static-map").is_none());
        let mut shared = SharedAddresses::default();
        shared.add(&c.hosts[0], "BB9B".to_string());
        assert!(shared.collision(&c, "static-map").is_some());

        // The name is compared without regard to case, the port exactly.
        let upper = Peer::new("BB9D", vec![h("LB.Example.com", 3000)]);
        let lower = Peer::new("BB9E", vec![h("lb.example.com", 3000), h("lb.example.com", 3001)]);
        let peers = [upper.clone(), lower.clone()];
        assert_eq!(shared_owner(&upper, &upper.hosts[0], &peers, &[]).as_deref(), Some("BB9E"));
        assert_eq!(shared_owner(&lower, &lower.hosts[1], &peers, &[]), None);
    }

    #[test]
    fn collision_error_names_both_nodes_and_the_translator() {
        let err = Error::translation_collision("BB9B", "BB9C", &h("127.0.0.1", 3000), "static-map");
        assert_eq!(err.result_code(), -26);
        assert!(matches!(err.kind(), crate::ErrorKind::TranslationCollision));
        assert!(
            err.to_string().ends_with(
                "Address translator static-map left node BB9B with no address of its own: \
                 127.0.0.1:3000 is used by BB9C. Give each node its own reachable address or \
                 mapping"
            ),
            "{err}"
        );
        let alt = Error::alternate_address_missing("BB9B", None);
        // Java's `ALTERNATE_ADDRESS_MISSING`.
        assert_eq!(alt.result_code(), -28);
        let code = alt.client_result_code().expect("a client code");
        assert_eq!(code.into_string(), "Alternate address missing");
        assert!(alt.to_string().contains("use_services_alternate"));
        assert!(Error::alternate_address_missing("BB9B", Some(&h("127.0.0.1", 1))).to_string().contains("127.0.0.1:1"));
    }
}
