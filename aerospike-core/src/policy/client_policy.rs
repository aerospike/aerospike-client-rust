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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::commands::admin_command::AdminCommand;
#[cfg(feature = "dynamic-config")]
use crate::config::{AddressTranslatorFactory, DiscoveryRegistry, SeedCandidateProviderFactory};
use crate::discovery::{
    AddressTranslator, DiscoveryExecutionMode, SeedCandidateProvider, SeedMergePolicy,
    TranslationMissMode,
    AWS_TAGS_PROVIDER, DNS_PROVIDER,
};
use crate::errors::{Error, Result};

#[cfg(feature = "tls")]
use tokio_rustls::rustls::ClientConfig;

#[derive(Clone, PartialEq, Eq)]
/// Determines authentication mode.
pub enum AuthMode {
    /// No Authentication will be performed
    None,

    /// Uses internal authentication only when user/password defined. Hashed password is stored
    /// on the server. Do not send clear password. This is the default.
    Internal(String, String),

    /// Uses external authentication (like LDAP) when user/password defined. Specific external authentication is
    /// configured on server. If `TLSConfig` is defined, sends clear password on node login via TLS.
    /// Will return an error if `TLSConfig` is not defined.
    External(String, String),

    /// Uses external authentication (like LDAP) when user/password defined. Specific external
    /// authentication is configured on server. Sends the clear password on node login whether
    /// or not TLS is defined. This mode should only be used for testing purposes because it is
    /// not secure authentication.
    ExternalInsecure(String, String),

    /// Allows authentication and authorization based on a certificate. No user name or
    /// password needs to be configured. Requires TLS and a client certificate.
    /// Requires server version 5.7.0+
    Pki,
}

/// Hand-written so a `{:?}` of a policy never prints a password.
impl std::fmt::Debug for AuthMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuthMode::None => f.write_str("None"),
            AuthMode::Pki => f.write_str("PKI"),
            AuthMode::Internal(user, _) => {
                f.debug_tuple("Internal").field(user).field(&"<redacted>").finish()
            }
            AuthMode::External(user, _) => {
                f.debug_tuple("External").field(user).field(&"<redacted>").finish()
            }
            AuthMode::ExternalInsecure(user, _) => f
                .debug_tuple("ExternalInsecure")
                .field(user)
                .field(&"<redacted>")
                .finish(),
        }
    }
}

/// TLS connection policy for TLS-enabled servers.
///
/// Everything that configures the handshake itself — protocol versions,
/// cipher suites, root certificates, client certificates, revocation — lives
/// in the [`ClientConfig`] this wraps. The policy adds the one setting that
/// is about *when* TLS is used rather than how:
/// [`for_login_only`](Self::for_login_only).
///
/// # Certificate name matching
///
/// The server certificate is matched against the node's TLS name (the
/// `tls_name` of the seed, or of the peer as the server advertised it; the
/// address translator never changes it) as RFC 9525 prescribes, by `rustls`:
/// an IPv4 or IPv6 literal matches only an `iPAddress` subject alternative
/// name holding the same address; any other name matches only a `dNSName`
/// subject alternative name, case-insensitively, where the only wildcard is a
/// left-most label of exactly `*` matching one non-empty label. The subject
/// CN is not an identifier, and there is no legacy fallback to it: a CN-only
/// certificate, or an IP address present only as a `dNSName`, is rejected.
///
/// # Protocol versions
///
/// `rustls` offers TLS 1.3 and TLS 1.2 unless the [`ClientConfig`] is built
/// with `ClientConfig::builder_with_protocol_versions`, and the server
/// picks the newest version it allows. A client limited to a version the
/// server does not allow fails to connect with a TLS protocol error.
///
/// Under TLS 1.3 a server checks the client's certificate after the
/// client's handshake is over, and reports a certificate it refuses on the
/// first read of the connection. When the client presents a certificate
/// over TLS 1.3 and no login follows, it confirms each new connection with
/// one info request before a command uses it, so that a refused
/// certificate fails the connection, as under TLS 1.2, and leaves no write
/// in doubt.
///
/// # Examples
///
/// Using cert files to allow for client authentication.
///
/// ```rust,edition2021,no_run
/// # use rustls::RootCertStore;
/// # use rustls::pki_types::CertificateDer;
/// # use rustls::pki_types::PrivateKeyDer;
/// # use rustls::pki_types::pem::PemObject;
/// # use aerospike::TlsPolicy;
/// let mut root_store = RootCertStore {
///     roots: webpki_roots::TLS_SERVER_ROOTS.into(),
/// };
///
/// root_store.add_parsable_certificates(
///     CertificateDer::pem_file_iter("tls_cacert_file")
///         .expect("Cannot open CA file")
///         .map(|result| result.unwrap()),
/// );
///
/// let client_ca = CertificateDer::from_pem_file("tls_cacert_file").expect("Cannot open CA file");
/// let client_key = PrivateKeyDer::from_pem_file("tls_key_file").expect("Cannot open Key file");
///
/// let config = rustls::ClientConfig::builder()
///     .with_root_certificates(root_store)
///     .with_client_auth_cert(vec![client_ca], client_key)
///     .unwrap();
///
/// let tls_policy = TlsPolicy::new(config);
/// ```
///
/// Using cert files without enforcing client authentication.
///
/// ```rust,edition2021,no_run
/// # use rustls::RootCertStore;
/// # use rustls::pki_types::CertificateDer;
/// # use rustls::pki_types::pem::PemObject;
/// # use aerospike::TlsPolicy;
/// let mut root_store = RootCertStore {
///     roots: webpki_roots::TLS_SERVER_ROOTS.into(),
/// };
///
/// root_store.add_parsable_certificates(
///     CertificateDer::pem_file_iter("tls_cacert_file")
///         .expect("Cannot open CA file")
///         .map(|result| result.unwrap()),
/// );
///
/// let config = rustls::ClientConfig::builder()
///     .with_root_certificates(root_store)
///     .with_no_client_auth();
///
/// let tls_policy = TlsPolicy::new(config);
/// ```
#[cfg(feature = "tls")]
#[derive(Debug, Clone)]
pub struct TlsPolicy {
    /// The TLS handshake configuration: protocol versions, cipher suites,
    /// root certificates, client certificate and revocation.
    pub config: Arc<ClientConfig>,

    /// Encrypt only the authentication exchange, then run the data plane in
    /// cleartext.
    ///
    /// The credential exchange (`LOGIN`) always rides TLS. Once the server
    /// issues a session token the client closes the TLS connection, asks the
    /// node for its non-TLS address (`service-clear-*`) and reconnects there;
    /// every pooled and tend connection afterwards is plain TCP and
    /// authenticates with the token (`AUTHENTICATE`). No connection is ever
    /// downgraded mid-stream: each one is wholly TLS or wholly cleartext for
    /// its lifetime, and credentials never cross a cleartext socket — when
    /// the token expires the client logs in over TLS again.
    ///
    /// **This trades away data-plane encryption.** Records, bin values and
    /// query results travel unencrypted. Enable it only when the network
    /// between client and cluster is already trusted and the cost of
    /// encrypting the data plane has been measured to matter.
    ///
    /// Requires an [`auth_mode`](ClientPolicy::auth_mode) other than
    /// [`AuthMode::None`]: with no login to protect, this would merely
    /// disable TLS, so it is rejected as a misconfiguration.
    ///
    /// Default: `false`.
    pub for_login_only: bool,
}

#[cfg(feature = "tls")]
impl TlsPolicy {
    /// A policy that encrypts every connection with `config`.
    #[must_use]
    pub fn new(config: impl Into<Arc<ClientConfig>>) -> Self {
        TlsPolicy {
            config: config.into(),
            for_login_only: false,
        }
    }

    /// Sets [`for_login_only`](Self::for_login_only). Read its documentation
    /// before enabling it: it leaves the data plane unencrypted.
    #[must_use]
    pub const fn with_login_only(mut self, for_login_only: bool) -> Self {
        self.for_login_only = for_login_only;
        self
    }
}

#[cfg(feature = "tls")]
impl From<ClientConfig> for TlsPolicy {
    fn from(config: ClientConfig) -> Self {
        TlsPolicy::new(config)
    }
}

#[cfg(feature = "tls")]
impl From<Arc<ClientConfig>> for TlsPolicy {
    fn from(config: Arc<ClientConfig>) -> Self {
        TlsPolicy::new(config)
    }
}

/// Two policies are equal when they share the same `rustls` configuration
/// object; `rustls::ClientConfig` itself cannot be compared.
#[cfg(feature = "tls")]
impl PartialEq for TlsPolicy {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.config, &other.config) && self.for_login_only == other.for_login_only
    }
}

/// Minimum allowed value for [`ClientPolicy::tend_interval`], in milliseconds.
pub const TEND_INTERVAL_MIN_MS: u32 = 250;

/// `ClientPolicy` encapsulates parameters for client policy command.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::derive_partial_eq_without_eq)] // `Eq` would hinge on the `tls` feature
#[cfg_attr(feature = "dynamic-config", derive(aerospike_macro::Config))]
#[allow(clippy::struct_excessive_bools)] // a policy is a bag of flags
pub struct ClientPolicy {
    /// User authentication to cluster.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub auth_mode: AuthMode,

    /// TLS connection policy for TLS-enabled servers. `None` (the default)
    /// means plaintext connections.
    ///
    /// See [`TlsPolicy`] for how to build one, and
    /// [`TlsPolicy::for_login_only`] for encrypting only the login exchange
    /// and leaving the data plane in the clear.
    #[cfg(feature = "tls")]
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub tls_policy: Option<TlsPolicy>,

    /// Socket timeout in milliseconds for a single **info/admin command**:
    /// the `info` requests the tend loop issues every cycle (node refresh,
    /// peer discovery, `replicas` partition fetch, rack info, keep-alive
    /// probes) and the client's own info/admin calls
    /// ([`Client::info`](crate::Client::info), index and UDF management,
    /// `truncate`, security commands, …).
    ///
    /// The timeout applies per socket operation within such a command, not to
    /// a whole command or a whole tend cycle: a command that writes a request
    /// and reads a header plus a body allows this long for each of those
    /// steps. Lower it to detect an unresponsive node sooner; raise it for
    /// links with high latency or for `replicas` responses on clusters with
    /// very many namespaces.
    ///
    /// This value also serves as the fallback for
    /// [`connect_timeout`](field@Self::connect_timeout) when that field is
    /// `0`, so it transitively bounds establishing a connection too.
    ///
    /// # This does *not* bound cluster startup
    ///
    /// [`Client::new`](crate::Client::new) does not return until the
    /// partition table is fully formed and stable, and that wait is driven by
    /// the cluster's own convergence — not by this field. A healthy cluster
    /// stabilizes in one tend cycle, but each tend costs network round-trips
    /// and, on a security-enabled cluster, a `LOGIN` handshake per node, so
    /// how long it takes is a property of the cluster's size and
    /// configuration. Bounding
    /// it with a per-command timeout used to truncate convergence on larger
    /// or secured clusters and hand back a client that could not route
    /// anything; see [`ClientPolicy::fail_if_not_connected`](field@Self::fail_if_not_connected)
    /// for the knob that controls startup failure instead.
    ///
    /// Default: 1000
    pub timeout: u32,

    /// Timeout in milliseconds for establishing a connection to a server node:
    /// the TCP connect, TLS handshake, and login/authentication exchange.
    /// Applies everywhere the client opens a connection (seeding, tend,
    /// connection-pool growth, `min_conns_per_node` fill).
    ///
    /// A hostname that resolves to several addresses does not cost one
    /// connect timeout per unreachable address: its addresses are connected
    /// a step apart, the one that last validated first, and the node is
    /// validated on the first connection to complete. The step is 250 ms
    /// for a seed. For a peer found on the tend it is the tend interval,
    /// or this timeout when it is set and shorter, over the number of
    /// addresses, between 100 and 250 ms. Each of those connects has this
    /// timeout; for a peer validated in the tend, with one address or with
    /// several, the connects and the validation after them also end by the
    /// tend interval. A peer that fails there is tried again off the tend,
    /// with no such bound. A node that fails three tends running is tried
    /// on another address of its hostname, one address per tend, within the
    /// smaller of this timeout and half the tend interval.
    ///
    /// `0` (the default) falls back to [`timeout`](field@Self::timeout).
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub connect_timeout: u32,

    /// Timeout in milliseconds for the login/authentication exchange
    /// (`LOGIN` or session-token `AUTHENTICATE`) performed on every freshly
    /// opened connection when the cluster has security enabled.
    ///
    /// `0` falls back to [`connect_timeout`](field@Self::connect_timeout)
    /// (and transitively to [`timeout`](field@Self::timeout)).
    ///
    /// Default: 5000
    pub login_timeout: u32,

    /// Connection idle timeout. Every time a connection is used, its idle
    /// deadline will be extended by this duration. When this deadline is reached,
    /// the connection will be closed and discarded from the connection pool.
    ///
    /// Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
    /// the server will stop automatically reaping based on socket idle timeouts.
    ///
    /// `0` disables the idle check entirely: pooled connections are never
    /// considered idle, so they are neither discarded nor kept alive by the
    /// tend-time reaper.
    ///
    /// Default: 0 (disabled).
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "max_socket_idle", with = crate::config::secs_to_ms)
    )]
    pub idle_timeout: u32,

    /// Minimum number of connections allowed per server node.
    /// Preallocate min connections on client node creation.
    /// The client will periodically allocate new connections if count falls below min connections.
    ///
    /// Server proto-fd-idle-ms may also need to be increased substantially if min connections are defined.
    /// The proto-fd-idle-ms default directs the server to close connections that are idle for 60 seconds
    /// which can defeat the purpose of keeping connections in reserve for a future burst of activity.
    ///
    /// If server proto-fd-idle-ms is changed, client `ClientPolicy.idle_timeout` should also be
    /// changed to be a few seconds less than proto-fd-idle-ms.
    ///
    ///  Servers 8.1+ have deprecated proto-fd-idle-ms. When proto-fd-idle-ms is ultimately removed,
    ///  the server will stop automatically reaping based on socket idle timeouts.
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "min_connections_per_node", startup)
    )]
    pub min_conns_per_node: usize,

    /// Maximum number of synchronous connections allowed per server node.
    ///
    /// Default: 256. Zero is refused when the client is created.
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "max_connections_per_node", startup)
    )]
    pub max_conns_per_node: usize,

    /// Number of connection pools used for each node. Machines with 8 CPU cores or less usually
    /// need only one connection pool per node. Machines with larger number of CPU cores may have
    /// their performance limited by contention for pooled connections. Contention for pooled
    /// connections can be reduced by creating multiple mini connection pools per node.
    ///
    /// Default: 1. Zero is taken as 1.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub conn_pools_per_node: u8,

    /// Cluster-wide cap on the number of connections that may be in the middle
    /// of being opened (TCP connect + TLS + login) at the same time. When a
    /// command finds its node's pool empty, the connection is opened by a
    /// background task while the command retries; this threshold bounds how
    /// many such opens can run concurrently across all nodes, protecting the
    /// cluster from a thundering herd after a cold start or mass disconnect.
    ///
    /// `0` (the default) means unlimited.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub opening_connection_threshold: usize,

    /// Whether [`Client::new`](crate::Client::new) fails when the cluster
    /// does not come up usable.
    ///
    /// With `true` (the default) construction returns an error unless the
    /// cluster is both reachable *and* routable: at least one seed connected,
    /// and every known node has contributed to the partition table. The error
    /// names every seed that failed, or reports that nodes were reachable but
    /// never produced a partition map.
    ///
    /// With `false`, construction succeeds regardless and the tend loop keeps
    /// trying in the background. Commands issued before the cluster becomes
    /// routable fail with `InvalidNamespace` ("partition map empty"), so this
    /// suits long-lived processes that must start before their database is
    /// up and can tolerate early failures.
    ///
    /// Note that this flag decides *whether* to fail, not *how long* to wait:
    /// the wait itself is bounded by the cluster's convergence, not by a
    /// timeout (see [`timeout`](field@Self::timeout)).
    ///
    /// Default: `true`
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub fail_if_not_connected: bool,

    /// Threshold at which the buffer attached to the connection will be shrunk by deallocating
    /// memory instead of just resetting the size of the underlying vec.
    /// Should be set to a value that covers as large a percentile of payload sizes as possible,
    /// while also being small enough not to occupy a significant amount of memory for the life
    /// of the connection pool.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_reclaim_threshold: usize,

    /// Use a tiered buffer pool for connection buffers that grow beyond
    /// `buffer_reclaim_threshold`. Instead of freeing an oversized buffer
    /// (and re-allocating on the next large command), the connection
    /// returns it to a bounded pool of power-of-two size classes shared
    /// by all of this client's connections, and checks buffers out of
    /// that pool when a command needs one. Each client (cluster) owns its
    /// own dedicated pool, sized by the `buffer_pool_*` fields below and
    /// freed when the client is dropped. Pooled buffers that go unused
    /// are aged out within about a minute (a victim-cache scheme driven
    /// by the cluster tend loop). Set to `false` to restore the previous
    /// allocate/`shrink_to_fit` behavior.
    ///
    /// Default: true
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub use_buffer_pool: bool,

    /// Smallest buffer kept by this client's tiered buffer pool. Must be
    /// a power of two, at least 1024.
    ///
    /// Default: 8192 (8 KiB)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_pool_min_size: usize,

    /// Largest buffer kept by this client's tiered buffer pool; larger
    /// buffers are allocated fresh and never retained. Must be a power of
    /// two, >= `buffer_pool_min_size`.
    ///
    /// Default: 1048576 (1 MiB)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_pool_max_size: usize,

    /// Retention budget per pool tier, in bytes: each power-of-two size
    /// class keeps at most `buffer_pool_tier_bytes / tier_size` buffers
    /// (clamped to between 2 and 64). Bounds the pool's worst-case
    /// footprint deterministically.
    ///
    /// Default: 4194304 (4 MiB per tier)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_pool_tier_bytes: usize,

    /// Interval in milliseconds between cluster tends by the maintenance task.
    /// Minimum allowed value is [`TEND_INTERVAL_MIN_MS`] (250 ms); a smaller value is
    /// rejected when the client is created.
    ///
    /// Default: 1000
    pub tend_interval: u32,

    /// Interval in milliseconds between dynamic-configuration reloads by the
    /// config watcher (see the `dynamic-config` feature). Sourced from the
    /// `static.client.config_interval` key (expressed in **seconds** in the
    /// config file). Effective minimum is 1000 ms. Has no effect unless a
    /// dynamic-config provider is active.
    ///
    /// Default: 1000
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "config_interval", with = crate::config::secs_to_ms, startup)
    )]
    pub config_interval: u32,

    /// A IP translation table is used in cases where different clients
    /// use different server IP addresses. This may be necessary when
    /// using clients from both inside and outside a local area
    /// network. Default is no translation.
    /// The key is the IP address returned from friend info requests to other servers.
    /// The value is the real IP address used to connect to the server.
    ///
    /// This is the table of the default
    /// [`StaticMapAddressTranslator`](crate::discovery::StaticMapAddressTranslator);
    /// it is ignored when [`address_translator`](Self::address_translator) is
    /// set. YAML key: `static.client.ip_map`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub ip_map: Option<HashMap<String, String>>,

    /// Source of the seed hosts used to discover the cluster. When set, its
    /// hosts are combined with the seed hosts passed to the client
    /// constructor according to
    /// [`discovery_merge_policy`](Self::discovery_merge_policy). See the
    /// [`discovery`](crate::discovery) module.
    ///
    /// Default: `None`, a
    /// [`StaticSeedCandidateProvider`](crate::discovery::StaticSeedCandidateProvider)
    /// over the seed hosts passed to the client constructor.
    ///
    /// YAML key: `static.client.discovery.provider` (`static`, `dns`,
    /// `aws-tags` or a name registered with
    /// [`register_seed_candidate_provider`](Self::register_seed_candidate_provider)).
    /// A provider built from YAML is built once, at client construction, and
    /// kept when the file is reloaded.
    ///
    /// [`SeedCandidateProvider::close`] is called on the provider once after
    /// [`Client::close`](crate::Client::close).
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub seed_candidate_provider: Option<Arc<dyn SeedCandidateProvider>>,

    /// Translator applied to every server-advertised address before the
    /// client connects to it. When set, [`ip_map`](Self::ip_map) is ignored.
    /// Built-in translators: `static-map`
    /// ([`StaticMapAddressTranslator`](crate::discovery::StaticMapAddressTranslator)),
    /// `port-map`
    /// ([`PortMapAddressTranslator`](crate::discovery::PortMapAddressTranslator))
    /// and `pass-through`
    /// ([`PassThroughAddressTranslator`](crate::discovery::PassThroughAddressTranslator)).
    ///
    /// Default: `None`, a `StaticMapAddressTranslator` over
    /// [`ip_map`](Self::ip_map).
    ///
    /// YAML keys: `static.client.translation.provider` with
    /// `static.client.translation.static_map` or
    /// `static.client.translation.port_map`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub address_translator: Option<Arc<dyn AddressTranslator>>,

    /// Action taken when the address translator has no mapping for a
    /// server-advertised endpoint. Applies to every translator, including the
    /// default built from [`ip_map`](Self::ip_map):
    /// [`PassThrough`](TranslationMissMode::PassThrough) connects to the
    /// advertised endpoint unchanged; [`Strict`](TranslationMissMode::Strict)
    /// does not connect and does not create a node for it, failing the miss
    /// with [`ErrorKind::TranslationMiss`](crate::ErrorKind::TranslationMiss)
    /// (a missed peer is logged at warning level and retried on the next
    /// tend).
    ///
    /// Default: [`TranslationMissMode::PassThrough`]. YAML key:
    /// `static.client.translation.on_miss`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub translation_on_miss: TranslationMissMode,

    /// Where the periodic refreshes of a
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) run, when
    /// its
    /// [`needs_periodic_refresh`](SeedCandidateProvider::needs_periodic_refresh)
    /// returns `true`: on a background task of the client
    /// ([`Thread`](DiscoveryExecutionMode::Thread)), or on the cluster tend
    /// task ([`Tend`](DiscoveryExecutionMode::Tend)). In tend mode the
    /// provider must return `true` from
    /// [`supports_deadline`](SeedCandidateProvider::supports_deadline);
    /// otherwise client construction fails. The `aws-tags` provider runs in
    /// thread mode only. A provider that needs no periodic refresh is called
    /// once, in the client constructor, and no task is started in either
    /// mode.
    ///
    /// Default: [`DiscoveryExecutionMode::Thread`]. YAML key:
    /// `static.client.discovery.execution_mode`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_execution_mode: DiscoveryExecutionMode,

    /// Interval in milliseconds between periodic
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) refreshes.
    /// In thread mode the discovery task refreshes once per interval; in
    /// tend mode the provider is called on the cluster tend task every
    /// `discovery_refresh_interval / tend_interval` tend iterations. The
    /// value must be greater or equal to
    /// [`tend_interval`](Self::tend_interval); otherwise client construction
    /// fails. No periodic refresh is scheduled when the provider does not
    /// need it.
    ///
    /// Default: 30000. YAML key: `static.client.discovery.refresh_interval_ms`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_refresh_interval: u32,

    /// Time in milliseconds one
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) refresh is
    /// expected to finish in, in
    /// [thread mode](DiscoveryExecutionMode::Thread). Measured, not
    /// enforced: a refresh that takes longer logs a warning and its result
    /// is still applied, however often that happens. Two things do wait
    /// this long and no longer: client construction for the first refresh
    /// (it then goes on with the seeds the merge policy leaves, or fails
    /// with [`ErrorKind::SeedDiscoveryFailed`](crate::ErrorKind::SeedDiscoveryFailed)
    /// when none are left, and the refresh is applied when it returns), and
    /// [`Client::close`](crate::Client::close) for a refresh in flight,
    /// which is cancelled after that.
    ///
    /// When the provider needs periodic refresh in thread mode, this value
    /// must be greater than zero, and the timeout of a built-in provider
    /// must not exceed it; otherwise client construction fails. Not used in
    /// tend mode.
    ///
    /// Default: 10000. YAML key: `static.client.discovery.refresh_timeout_ms`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_refresh_timeout: u32,

    /// Deadline in milliseconds for one periodic
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) refresh on
    /// the tend task, in [tend mode](DiscoveryExecutionMode::Tend); not used
    /// in thread mode. The deadline is measured, not enforced: a refresh
    /// that runs past it is not cancelled and holds the tend until it
    /// returns. A warning is logged and the overrun counted; the answer is
    /// still published, and the last good seed list is kept only when the
    /// refresh fails. After three consecutive overruns the provider is no
    /// longer called from the tend for the life of the client instance and
    /// the seed list it published last is kept. A new client instance starts
    /// with no overruns.
    ///
    /// When the provider needs periodic refresh in tend mode, this value
    /// must be greater than zero and less or equal to
    /// [`tend_interval`](Self::tend_interval) / 2, and the timeout of a
    /// built-in provider must not exceed it; otherwise client construction
    /// fails.
    ///
    /// Default: 100. YAML key:
    /// `static.client.discovery.tend_refresh_deadline_ms`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_tend_refresh_deadline: u32,

    /// How the seed hosts passed to the client constructor (static seeds) and
    /// the hosts returned by
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) (discovered
    /// seeds) are combined into the seed list. The seed list is used at
    /// cluster initialization and whenever the client re-seeds because no
    /// node is active; it is rebuilt only when the provider is called. See
    /// [`SeedMergePolicy`].
    ///
    /// Default: [`SeedMergePolicy::Merge`]. YAML key:
    /// `static.client.discovery.merge_policy`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_merge_policy: SeedMergePolicy,

    /// The seed candidate provider and address translator factories a YAML
    /// configuration file can select by name; see
    /// [`register_seed_candidate_provider`](Self::register_seed_candidate_provider)
    /// and
    /// [`register_address_translator`](Self::register_address_translator).
    #[cfg(feature = "dynamic-config")]
    #[config(skip)]
    pub discovery_registry: DiscoveryRegistry,

    /// `UseServicesAlternate` determines if the client should use "services-alternate"
    /// instead of "services" in info request during cluster tending.
    /// "services-alternate" returns server configured external IP addresses that client
    /// uses to talk to nodes. "services-alternate" can be used in place of
    /// providing a client "ipMap".
    /// This feature is recommended instead of using the client-side `IpMap` above.
    ///
    /// "services-alternate" is available with Aerospike Server versions >= 3.7.1.
    ///
    /// Every node is expected to advertise an alternate address. A seed
    /// without one whose standard peers list names other nodes fails
    /// construction with [`ErrorKind::AlternateAddressMissing`](crate::ErrorKind::AlternateAddressMissing):
    /// its peers could not be reached, and no peer would ever name it, so
    /// the client would see a one-node cluster that looks healthy. A seed
    /// without one and without peers is connected, with a warning, since it
    /// is reached by its seed address and re-seeded when it is gone; an
    /// error is logged once if peers appear later. A peer without an
    /// alternate address is logged at error level and not connected.
    #[cfg_attr(feature = "dynamic-config", config(rename = "use_service_alternate"))]
    pub use_services_alternate: bool,

    /// Expected cluster name. If not `None`, server nodes must return this cluster name in order
    /// to join the client's view of the cluster. Should only be set when connecting to servers
    /// that support the "cluster-name" info command.
    ///
    /// This is a *validation* knob only. The name the servers actually report
    /// is discovered on every tend regardless of this setting and is available
    /// through `Client::server_cluster_name`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub cluster_name: Option<String>,

    /// Mark this client as belonging to a rack, and track server rack data. This field is useful when directing read commands to
    /// the server node that contains the key and exists on the same rack as the client.
    /// This serves to lower cloud provider costs when nodes are distributed across different
    /// racks/data centers.
    ///
    /// Racks are tried in **preference order**: node selection scans the
    /// replicas for a node on the first rack in the list, then the second,
    /// and so on, before falling back to any other active node.
    ///
    /// Replica.PreferRack and server rack configuration must
    /// also be set to enable this functionality.
    ///
    /// This one field carries both the switch and the preference list, so
    /// `None` is how rack awareness is turned off. **`Some(vec![])` is
    /// rejected** by validation.
    pub rack_ids: Option<Vec<usize>>,

    /// Application id is used to identify an application so that client operations can be correlated
    /// with server side metrics.
    #[cfg_attr(feature = "dynamic-config", config(rename = "app_id"))]
    pub application_id: Option<String>,

    /// Override the `client_id` in the `user_agent_id` payload sent to each node on connection
    /// validation. When `Some(client_id)`, `client_id` is used verbatim as the
    /// `user-agent-set:value=1,{client_id},{app_id}…` argument (still base64-encoded by the
    /// client before transmission). When `None`, the client falls back to
    /// the default `"rust-<version>"` format.
    /// This is meant to be used in clients that are using the rust client internally,
    /// and should not be used by third-party users.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub custom_client_id: Option<String>,

    /// Maximum number of errors (network errors + server-side `TIMEOUT`,
    /// `DEVICE_OVERLOAD`, `KEY_BUSY`) tolerated against a single node
    /// within one `error_rate_window`. Once the count exceeds this
    /// threshold the client trips a per-node circuit breaker and rejects
    /// further commands targeted at that node with `ResultCode::MaxErrorRate`
    /// until the next reset. Set to `0` to disable the breaker entirely.
    /// Defaults to 100.
    pub max_error_rate: usize,

    /// Number of cluster tend iterations after which each node's error
    /// counter is reset. Smaller values make the breaker more aggressive
    /// (tighter recovery), larger values make it more lenient. Defaults
    /// to 1.
    pub error_rate_window: usize,

    /// Restrict the cluster view to the seed addresses. When `true`:
    ///
    /// - Peer discovery is disabled — nodes returned by `peers` info
    ///   commands are ignored, even if other seeds advertise them.
    /// - Seed nodes are retained across connection failures (the tend
    ///   loop will not remove unresponsive seeds, and will re-seed
    ///   whenever the live node count drops below the seed count).
    /// - Load-balancer detection on seed validation is skipped — the
    ///   client treats the seed address as the canonical service
    ///   endpoint instead of resolving it to a backend node.
    ///
    /// Useful when the client sits behind a fixed VIP / proxy that
    /// fronts the cluster, or in tests that pin to a known seed list.
    /// Defaults to `false`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub seed_only_cluster: bool,
}

impl Default for ClientPolicy {
    fn default() -> ClientPolicy {
        ClientPolicy {
            auth_mode: AuthMode::None,
            timeout: 1_000,
            connect_timeout: 0,
            login_timeout: 5_000,
            idle_timeout: 0,
            min_conns_per_node: 0,
            max_conns_per_node: 256,
            conn_pools_per_node: 1,
            opening_connection_threshold: 0,
            fail_if_not_connected: true,
            tend_interval: 1000,
            config_interval: 1000,
            ip_map: None,
            seed_candidate_provider: None,
            address_translator: None,
            translation_on_miss: TranslationMissMode::PassThrough,
            discovery_execution_mode: DiscoveryExecutionMode::Thread,
            discovery_refresh_interval: 30_000,
            discovery_refresh_timeout: 10_000,
            discovery_tend_refresh_deadline: 100,
            discovery_merge_policy: SeedMergePolicy::Merge,
            #[cfg(feature = "dynamic-config")]
            discovery_registry: DiscoveryRegistry::default(),
            use_services_alternate: false,
            cluster_name: None,
            buffer_reclaim_threshold: 65536,
            use_buffer_pool: true,
            buffer_pool_min_size: crate::net::buffer_pool::DEFAULT_MIN_POOLED_SIZE,
            buffer_pool_max_size: crate::net::buffer_pool::DEFAULT_MAX_POOLED_SIZE,
            buffer_pool_tier_bytes: crate::net::buffer_pool::DEFAULT_PER_TIER_BYTES,
            rack_ids: None,
            application_id: None,
            max_error_rate: 100,
            error_rate_window: 1,
            seed_only_cluster: false,
            custom_client_id: None,

            #[cfg(feature = "tls")]
            tls_policy: None,
        }
    }
}

impl ClientPolicy {
    pub(crate) fn validate(&self) -> Result<()> {
        // Before the password is hashed: FIPS mode runs no bcrypt.
        let fips = crate::fips::is_enabled();
        crate::fips::check_auth_mode(fips, &self.auth_mode)?;
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls_policy {
            crate::fips::check_fips_tls_config(fips, &tls.config)?;
        }

        // Reported here so that the pools and nodes, which hash the same
        // password later, never meet a password bcrypt refuses.
        self.hashed_pass()?;
        if self.max_conns_per_node == 0 {
            return Err(Error::invalid_argument(
                "ClientPolicy.max_conns_per_node is 0: a node allowed no connection can run no \
                 command. Set it to the number of connections a node may hold",
            ));
        }
        if self.min_conns_per_node > self.max_conns_per_node {
            return Err(Error::client_error("minimum number of connections specified in the ClientPolicy is bigger than total connection pool size"));
        }

        // `rack_ids` is both the rack-awareness switch and the preference
        // list. An empty list turns the feature on with nothing to prefer: the
        // node-selection loop runs zero times, so no candidate and no fallback
        // is ever recorded, and every `Replica::PreferRack` read fails node
        // selection and is retried to exhaustion — surfacing as a client
        // timeout that says nothing about the misconfiguration. Refuse it here,
        // where the message can name the field.
        if self.rack_ids.as_ref().is_some_and(Vec::is_empty) {
            return Err(Error::invalid_argument(
                "ClientPolicy.rack_ids is Some([]): rack awareness is enabled with no preferred                  rack. Use None to disable rack awareness, or list at least one rack id",
            ));
        }

        if self.tend_interval < TEND_INTERVAL_MIN_MS {
            return Err(Error::client_error(format!(
                "Invalid tend_interval: {}. min: {}",
                self.tend_interval, TEND_INTERVAL_MIN_MS
            )));
        }

        // External authentication sends the clear password on login, so it
        // must ride over TLS. `ExternalInsecure` explicitly opts out of that
        // requirement (testing only).
        if matches!(self.auth_mode, AuthMode::External(_, _)) {
            #[cfg(feature = "tls")]
            let tls_enabled = self.tls_policy.is_some();
            #[cfg(not(feature = "tls"))]
            let tls_enabled = false;

            if !tls_enabled {
                return Err(Error::client_error(
                    "TLS is required for AuthMode::External. Use AuthMode::ExternalInsecure \
                     to send external credentials without TLS (testing only)",
                ));
            }
        }

        // `for_login_only` lives on the TLS policy, so "login-only without
        // TLS" cannot be expressed at all. What is still expressible, and
        // still wrong, is login-only with no login: that would silently mean
        // "no TLS at all", which a caller asking for login-only TLS plainly
        // did not intend.
        #[cfg(feature = "tls")]
        if self.login_only_active() && !self.auth_enabled() {
            return Err(Error::client_error(
                "TlsPolicy::for_login_only requires authentication (auth_mode other \
                 than AuthMode::None): with no login to protect it would only disable TLS",
            ));
        }

        // PKI authentication identifies the user by the client TLS
        // certificate, so it cannot work at all without a TLS config.
        if matches!(self.auth_mode, AuthMode::Pki) {
            #[cfg(feature = "tls")]
            let tls_enabled = self.tls_policy.is_some();
            #[cfg(not(feature = "tls"))]
            let tls_enabled = false;

            if !tls_enabled {
                return Err(Error::client_error(
                    "TLS is required for AuthMode::Pki: the server identifies the user \
                     by the client TLS certificate",
                ));
            }
        }

        self.validate_discovery()?;

        if self.use_buffer_pool {
            if !self.buffer_pool_min_size.is_power_of_two()
                || !self.buffer_pool_max_size.is_power_of_two()
            {
                return Err(Error::client_error(format!(
                    "buffer_pool_min_size ({}) and buffer_pool_max_size ({}) must be powers of two",
                    self.buffer_pool_min_size, self.buffer_pool_max_size
                )));
            }
            if self.buffer_pool_min_size < 1024
                || self.buffer_pool_min_size > self.buffer_pool_max_size
            {
                return Err(Error::client_error(format!(
                    "invalid buffer pool sizing: min {} must be >= 1024 and <= max {}",
                    self.buffer_pool_min_size, self.buffer_pool_max_size
                )));
            }
            if self.buffer_pool_tier_bytes == 0 {
                return Err(Error::client_error(
                    "buffer_pool_tier_bytes must be greater than 0",
                ));
            }
        }

        Ok(())
    }

    /// The seed candidate provider as the client uses it: a built-in
    /// provider with a default that depends on the execution mode takes it
    /// here. `None` without a provider.
    pub(crate) fn discovery_provider(&self) -> Option<Arc<dyn SeedCandidateProvider>> {
        let provider = self.seed_candidate_provider.as_ref()?;
        let mode = if provider.needs_periodic_refresh() {
            self.discovery_execution_mode
        } else {
            DiscoveryExecutionMode::Tend
        };
        Some(
            provider
                .for_execution_mode(mode)
                .unwrap_or_else(|| Arc::clone(provider)),
        )
    }

    /// The checks a seed candidate provider that needs periodic refresh
    /// imposes. In either mode the refresh interval must not be shorter
    /// than the tend interval. In thread mode the refresh timeout must be
    /// above zero and the provider's own I/O timeout must fit in it. In
    /// tend mode the provider must support a deadline, the deadline must
    /// fit in half a tend interval, and the provider's own I/O timeout must
    /// fit in the deadline. A provider that is called once, at
    /// construction, imposes none.
    fn validate_discovery(&self) -> Result<()> {
        let Some(provider) = self.discovery_provider() else {
            return Ok(());
        };
        if !provider.needs_periodic_refresh() {
            return Ok(());
        }
        let name = provider.name();
        let tend = self.discovery_execution_mode == DiscoveryExecutionMode::Tend;
        if tend && name == AWS_TAGS_PROVIDER {
            return Err(Error::invalid_argument(
                "The aws-tags seed candidate provider runs in discovery execution mode thread \
                 only: an EC2 call does not fit a tend deadline",
            ));
        }
        if tend && !provider.supports_deadline() {
            return Err(Error::invalid_argument(
                "A seed candidate provider that needs periodic refresh must support a deadline \
                 in discovery execution mode tend",
            ));
        }
        if self.discovery_refresh_interval < self.tend_interval {
            return Err(Error::client_error(format!(
                "Discovery refresh interval {} must be greater or equal to the tend interval {}",
                self.discovery_refresh_interval, self.tend_interval
            )));
        }
        let (limit, limit_name) = if tend {
            let half = self.tend_interval / 2;
            if self.discovery_tend_refresh_deadline == 0
                || self.discovery_tend_refresh_deadline > half
            {
                return Err(Error::client_error(format!(
                    "Invalid discovery tend refresh deadline: {}. Must be > 0 and <= tend interval / 2 ({half})",
                    self.discovery_tend_refresh_deadline
                )));
            }
            (
                self.discovery_tend_refresh_deadline,
                "discovery tend refresh deadline",
            )
        } else {
            if self.discovery_refresh_timeout == 0 {
                return Err(Error::client_error(
                    "Invalid discovery refresh timeout: 0. Must be > 0",
                ));
            }
            (self.discovery_refresh_timeout, "discovery refresh timeout")
        };
        if let Some(timeout) = provider.refresh_timeout() {
            let timeout_ms = timeout.as_millis();
            if timeout_ms > u128::from(limit) {
                let label = match name.as_str() {
                    DNS_PROVIDER => "DNS seed provider".to_string(),
                    AWS_TAGS_PROVIDER => "AWS EC2 seed provider".to_string(),
                    other => format!("Seed candidate provider {other}"),
                };
                return Err(Error::client_error(format!(
                    "{label} timeout {timeout_ms} must be less or equal to the {limit_name} {limit}"
                )));
            }
        }
        Ok(())
    }

    /// Registers a seed candidate provider factory under a name. When
    /// `static.client.discovery.provider` in the YAML configuration file
    /// names it, the client calls the factory with the other keys of the
    /// `static.client.discovery` block as its options and sets
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) to the
    /// result. A name that is neither built-in nor registered is an invalid
    /// setting, which makes the whole file invalid.
    ///
    /// The factory is called once, at client construction. A reloaded file
    /// never calls it again: the client keeps the provider it was constructed
    /// with. Cloning the policy copies the registrations.
    ///
    /// # Errors
    ///
    /// An empty name, a built-in name (`static`, `dns`, `aws-tags`) or a name
    /// already registered on this policy.
    #[cfg(feature = "dynamic-config")]
    pub fn register_seed_candidate_provider(
        &mut self,
        name: impl Into<String>,
        factory: SeedCandidateProviderFactory,
    ) -> Result<()> {
        self.discovery_registry.register_provider(name.into(), factory)
    }

    /// Registers an address translator factory under a name. When
    /// `static.client.translation.provider` in the YAML configuration file
    /// names it, the client calls the factory with the other keys of the
    /// `static.client.translation` block as its options and sets
    /// [`address_translator`](Self::address_translator) to the result. The
    /// same rules as
    /// [`register_seed_candidate_provider`](Self::register_seed_candidate_provider)
    /// apply.
    ///
    /// # Errors
    ///
    /// An empty name, a built-in name (`static-map`, `port-map`,
    /// `pass-through`) or a name already registered on this policy.
    #[cfg(feature = "dynamic-config")]
    pub fn register_address_translator(
        &mut self,
        name: impl Into<String>,
        factory: AddressTranslatorFactory,
    ) -> Result<()> {
        self.discovery_registry.register_translator(name.into(), factory)
    }

    /// Whether rack awareness is in effect: configured *and* carrying at least
    /// one rack id.
    ///
    /// [`validate`](Self::validate) rejects `Some([])` at construction, but a
    /// dynamic-config reload can still merge an empty list into a live policy,
    /// and that path cannot return an error. Everything that acts on rack
    /// awareness goes through this predicate so an empty list degrades to
    /// "disabled" instead of breaking node selection.
    pub(crate) fn rack_aware(&self) -> bool {
        self.rack_ids.as_ref().is_some_and(|ids| !ids.is_empty())
    }

    pub(crate) fn application_id(&self) -> &str {
        if let Some(ref app_id) = self.application_id {
            if !app_id.is_empty() {
                return app_id;
            }
        }

        match self.auth_mode {
            crate::AuthMode::Internal(ref user, _)
            | crate::AuthMode::External(ref user, _)
            | crate::AuthMode::ExternalInsecure(ref user, _) => return user,
            _ => (),
        }

        "not-set"
    }

    pub(crate) fn timeout(&self) -> Duration {
        if self.timeout > 0 {
            Duration::from_millis(u64::from(self.timeout))
        } else {
            Duration::from_secs(30)
        }
    }

    /// Timeout for establishing a connection (TCP connect + TLS + auth).
    /// Falls back to [`timeout`](Self::timeout) when `connect_timeout` is `0`.
    pub(crate) fn connect_timeout(&self) -> Duration {
        if self.connect_timeout > 0 {
            Duration::from_millis(u64::from(self.connect_timeout))
        } else {
            self.timeout()
        }
    }

    /// Timeout for the login/authentication exchange on a fresh connection.
    /// Falls back to [`connect_timeout`](Self::connect_timeout) when
    /// `login_timeout` is `0`.
    pub(crate) fn login_timeout(&self) -> Duration {
        if self.login_timeout > 0 {
            Duration::from_millis(u64::from(self.login_timeout))
        } else {
            self.connect_timeout()
        }
    }

    /// Set username and password to use when authenticating to the cluster.
    pub fn set_auth_mode(&mut self, auth_mode: AuthMode) {
        self.auth_mode = auth_mode;
    }

    /// The bcrypt hash of the password the auth mode carries, `None` for the
    /// modes without one. [`validate`](Self::validate) checks that the hash
    /// can be computed, so a password bcrypt refuses is reported when the
    /// client is built rather than at the first connection.
    pub(crate) fn hashed_pass(&self) -> Result<Option<String>> {
        match self.auth_mode {
            AuthMode::External(_, ref password)
            | AuthMode::ExternalInsecure(_, ref password)
            | AuthMode::Internal(_, ref password) => {
                Ok(Some(AdminCommand::hash_password(password)?))
            }
            _ => Ok(None),
        }
    }

    #[cfg(feature = "tls")]
    pub(crate) const fn peers_string(&self) -> &'static str {
        // Keyed on the TLS policy alone, deliberately ignoring
        // `for_login_only` (Java `PeerParser` does the same): peers are
        // discovered by their TLS addresses because each one is validated
        // over TLS first — the login must be encrypted — and only then
        // switched to its cleartext address via `service-clear-*`.
        match (self.tls_policy.is_some(), self.use_services_alternate) {
            (false, true) => "peers-clear-alt",
            (false, false) => "peers-clear-std",
            (true, true) => "peers-tls-alt",
            (true, false) => "peers-tls-std",
        }
    }

    #[cfg(not(feature = "tls"))]
    pub(crate) const fn peers_string(&self) -> &'static str {
        if self.use_services_alternate {
            "peers-clear-alt"
        } else {
            "peers-clear-std"
        }
    }

    /// The standard peers command, whatever `use_services_alternate` says.
    /// Under the alternate list, the standard list names the peers that have
    /// no alternate address.
    pub(crate) const fn standard_peers_string(&self) -> &'static str {
        #[cfg(feature = "tls")]
        if self.tls_policy.is_some() {
            return "peers-tls-std";
        }
        "peers-clear-std"
    }

    #[cfg(feature = "tls")]
    pub(crate) const fn service_string(&self) -> &'static str {
        // Same rule as `peers_string`: the TLS family whenever TLS is
        // configured. (Under `for_login_only` this command is never sent —
        // load-balancer detection is off there.)
        match (self.tls_policy.is_some(), self.use_services_alternate) {
            (false, true) => "service-clear-alt",
            (false, false) => "service-clear-std",
            (true, true) => "service-tls-alt",
            (true, false) => "service-tls-std",
        }
    }

    /// The non-TLS service command, whatever the TLS configuration says. Used
    /// by the `for_login_only` switch to find the node's cleartext address.
    pub(crate) const fn clear_service_string(&self) -> &'static str {
        if self.use_services_alternate {
            "service-clear-alt"
        } else {
            "service-clear-std"
        }
    }

    /// Whether any credential exchange happens at all.
    pub(crate) const fn auth_enabled(&self) -> bool {
        !matches!(self.auth_mode, AuthMode::None)
    }

    /// Whether the data plane runs in cleartext because the TLS policy asks
    /// for [`TlsPolicy::for_login_only`]. Every site that decides "TLS or
    /// not" for a connection consults this.
    #[cfg(feature = "tls")]
    pub(crate) const fn login_only_active(&self) -> bool {
        match &self.tls_policy {
            Some(tls) => tls.for_login_only,
            None => false,
        }
    }

    /// Without the `tls` feature there is no TLS to restrict to the login.
    #[cfg(not(feature = "tls"))]
    pub(crate) const fn login_only_active(&self) -> bool {
        false
    }

    #[cfg(not(feature = "tls"))]
    pub(crate) const fn service_string(&self) -> &'static str {
        if self.use_services_alternate {
            "service-clear-alt"
        } else {
            "service-clear-std"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aerospike_rt::time::Duration;

    /// A node allowed no connection can run no command: every one of them
    /// would wait out its timeout on an empty pool. Refused where the message
    /// can name the field.
    #[test]
    fn a_policy_that_allows_no_connection_is_refused() {
        let policy = ClientPolicy {
            max_conns_per_node: 0,
            ..ClientPolicy::default()
        };
        let err = policy.validate().expect_err("no connection, no client");
        assert!(matches!(err.kind(), crate::ErrorKind::InvalidArgument));
        assert!(err.to_string().contains("max_conns_per_node"), "{err}");

        let policy = ClientPolicy {
            max_conns_per_node: 1,
            ..ClientPolicy::default()
        };
        assert!(policy.validate().is_ok());
    }

    /// A minimal TLS config: enough for the policy layer, which only ever
    /// asks whether one is present.
    #[cfg(feature = "tls")]
    fn some_tls_config() -> ClientConfig {
        ClientConfig::builder()
            .with_root_certificates(tokio_rustls::rustls::RootCertStore::empty())
            .with_no_client_auth()
    }

    /// `for_login_only` living on `TlsPolicy` makes "login-only without TLS"
    /// unrepresentable. What remains checkable is login-only with no login,
    /// which would silently mean "no TLS at all".
    #[cfg(feature = "tls")]
    #[test]
    fn for_login_only_requires_authentication() {
        // TLS, login-only, but no authentication.
        let mut p = ClientPolicy {
            tls_policy: Some(TlsPolicy::new(some_tls_config()).with_login_only(true)),
            ..ClientPolicy::default()
        };
        assert!(matches!(p.auth_mode, AuthMode::None));
        let err = p
            .validate()
            .expect_err("login-only without a login must be rejected");
        assert!(err.to_string().contains("requires authentication"), "{err}");

        // With authentication it is a valid policy, and active.
        p.set_auth_mode(AuthMode::Internal("u".into(), "p".into()));
        p.validate()
            .expect("tls + auth is a valid login-only policy");
        assert!(p.login_only_active());

        // Off by default: a plain TLS policy encrypts everything.
        let plain = ClientPolicy {
            tls_policy: Some(TlsPolicy::new(some_tls_config())),
            ..ClientPolicy::default()
        };
        assert!(!plain.tls_policy.as_ref().unwrap().for_login_only);
        assert!(!plain.login_only_active());
        plain.validate().expect("plain TLS needs no authentication");

        // No TLS at all: nothing to restrict.
        assert!(!ClientPolicy::default().login_only_active());
    }

    /// Peer discovery keys on the TLS policy alone, as Java's `PeerParser`
    /// does: under login-only each peer is still validated over TLS (the
    /// login has to be encrypted), so discovery must hand back the TLS
    /// addresses. The switch to cleartext happens per node afterwards, via
    /// the always-clear `clear_service_string`.
    #[cfg(feature = "tls")]
    #[test]
    fn address_family_follows_tls_policy_not_login_only() {
        let mut p = ClientPolicy::default();

        // No TLS: clear.
        assert_eq!(p.service_string(), "service-clear-std");
        assert_eq!(p.peers_string(), "peers-clear-std");

        // Plain TLS: the TLS family.
        p.tls_policy = Some(TlsPolicy::new(some_tls_config()));
        assert_eq!(p.service_string(), "service-tls-std");
        assert_eq!(p.peers_string(), "peers-tls-std");

        // Login-only: STILL the TLS family — peers are validated over TLS
        // before each is switched to its clear address.
        p.tls_policy = Some(TlsPolicy::new(some_tls_config()).with_login_only(true));
        assert_eq!(p.service_string(), "service-tls-std");
        assert_eq!(p.peers_string(), "peers-tls-std");
        p.use_services_alternate = true;
        assert_eq!(p.service_string(), "service-tls-alt");
        assert_eq!(p.peers_string(), "peers-tls-alt");

        // The switch command is always the clear one, whatever TLS says.
        assert_eq!(p.clear_service_string(), "service-clear-alt");
        p.use_services_alternate = false;
        assert_eq!(p.clear_service_string(), "service-clear-std");
    }

    /// `From<ClientConfig>` keeps the common case a one-liner.
    #[cfg(feature = "tls")]
    #[test]
    fn tls_policy_builds_from_a_bare_client_config() {
        let policy: TlsPolicy = some_tls_config().into();
        assert!(!policy.for_login_only);
        assert!(
            TlsPolicy::new(some_tls_config())
                .with_login_only(true)
                .for_login_only
        );
    }

    #[test]
    fn auth_enabled_tracks_the_auth_mode() {
        let mut p = ClientPolicy::default();
        assert!(!p.auth_enabled(), "AuthMode::None is no authentication");
        p.set_auth_mode(AuthMode::Internal("u".into(), "p".into()));
        assert!(p.auth_enabled());
    }

    #[test]
    fn buffer_pool_sizing_is_validated() {
        let mut p = ClientPolicy::default();
        assert!(p.validate().is_ok());

        p.buffer_pool_min_size = 10_000; // not a power of two
        assert!(p.validate().is_err());

        p.buffer_pool_min_size = 2 * 1024 * 1024; // > max
        assert!(p.validate().is_err());

        p.buffer_pool_min_size = 512; // < 1024
        assert!(p.validate().is_err());

        p.buffer_pool_min_size = 8192;
        p.buffer_pool_tier_bytes = 0;
        assert!(p.validate().is_err());

        // Disabled pool skips the sizing checks entirely.
        p.use_buffer_pool = false;
        assert!(p.validate().is_ok());
    }

    #[test]
    fn connect_timeout_falls_back_to_timeout_when_zero() {
        let policy = ClientPolicy::default();
        assert_eq!(policy.connect_timeout, 0);
        assert_eq!(policy.connect_timeout(), policy.timeout());
    }

    #[test]
    fn connect_timeout_used_when_set() {
        let policy = ClientPolicy {
            connect_timeout: 1_500,
            timeout: 30_000,
            ..ClientPolicy::default()
        };
        assert_eq!(policy.connect_timeout(), Duration::from_millis(1_500));
        // The general timeout is unaffected.
        assert_eq!(policy.timeout(), Duration::from_secs(30));
    }

    #[test]
    fn login_timeout_fallback_chain() {
        // Explicit 0 → falls back to connect_timeout → falls back to timeout.
        let policy = ClientPolicy {
            login_timeout: 0,
            ..ClientPolicy::default()
        };
        assert_eq!(policy.login_timeout(), policy.timeout());

        // connect_timeout set, login_timeout 0 → connect_timeout wins.
        let policy = ClientPolicy {
            login_timeout: 0,
            connect_timeout: 1_500,
            ..ClientPolicy::default()
        };
        assert_eq!(policy.login_timeout(), Duration::from_millis(1_500));

        // login_timeout set → it wins over both.
        let policy = ClientPolicy {
            login_timeout: 700,
            connect_timeout: 1_500,
            ..ClientPolicy::default()
        };
        assert_eq!(policy.login_timeout(), Duration::from_millis(700));
        assert_eq!(policy.connect_timeout(), Duration::from_millis(1_500));
    }

    #[test]
    fn an_empty_rack_id_list_is_rejected() {
        // `Some([])` used to pass validation, enable rack-aware tend work, and
        // then fail every PreferRack read as a client timeout.
        let policy = ClientPolicy {
            rack_ids: Some(Vec::new()),
            ..ClientPolicy::default()
        };
        let err = policy.validate().unwrap_err();

        assert!(
            err.to_string().contains("rack_ids"),
            "the error must name the field: {err}"
        );
        assert_eq!(
            err.result_code(),
            i32::from(u8::from(crate::ResultCode::ParameterError)),
            "a bad policy value is an invalid argument: {err}"
        );

        // Both ways of not asking for an empty preference list stay valid.
        assert!(ClientPolicy {
            rack_ids: None,
            ..ClientPolicy::default()
        }
        .validate()
        .is_ok());
        assert!(ClientPolicy {
            rack_ids: Some(vec![0]),
            ..ClientPolicy::default()
        }
        .validate()
        .is_ok());
    }

    #[test]
    fn rack_awareness_needs_a_rack_to_prefer() {
        // The predicate every rack-aware code path consults. An empty list is
        // unreachable through `Client::new`, but a dynamic-config reload can
        // still produce one, and that path cannot fail.
        let with = |rack_ids| ClientPolicy {
            rack_ids,
            ..ClientPolicy::default()
        };

        assert!(!with(None).rack_aware());
        assert!(!with(Some(Vec::new())).rack_aware());
        assert!(with(Some(vec![0])).rack_aware());
        assert!(with(Some(vec![2, 7])).rack_aware());
    }

    #[test]
    fn external_auth_requires_tls_but_insecure_does_not() {
        // External without a TLS config must be rejected at validation time.
        let policy = ClientPolicy {
            auth_mode: AuthMode::External("user".into(), "pass".into()),
            ..ClientPolicy::default()
        };
        let err = policy.validate().unwrap_err();
        assert!(
            err.to_string().contains("TLS is required"),
            "unexpected error: {err}"
        );

        // ExternalInsecure explicitly opts out of the TLS requirement.
        let policy = ClientPolicy {
            auth_mode: AuthMode::ExternalInsecure("user".into(), "pass".into()),
            ..ClientPolicy::default()
        };
        assert!(policy.validate().is_ok());
    }

    #[test]
    fn pki_auth_requires_tls() {
        // PKI identifies the user by the client TLS certificate, so a
        // policy without a TLS config must be rejected at validation time.
        // Without the `tls` feature there is no way to supply a config, so
        // this branch rejects PKI unconditionally (same shape as the
        // External guard above).
        let policy = ClientPolicy {
            auth_mode: AuthMode::Pki,
            ..ClientPolicy::default()
        };
        let err = policy.validate().unwrap_err();
        assert!(
            err.to_string().contains("TLS is required"),
            "unexpected error: {err}"
        );

        // With a TLS config present, PKI passes validation.
        #[cfg(feature = "tls")]
        {
            use tokio_rustls::rustls::RootCertStore;

            let tls_config = ClientConfig::builder()
                .with_root_certificates(RootCertStore::empty())
                .with_no_client_auth();
            let policy = ClientPolicy {
                auth_mode: AuthMode::Pki,
                tls_policy: Some(TlsPolicy::new(tls_config)),
                ..ClientPolicy::default()
            };
            assert!(policy.validate().is_ok());
        }
    }

    #[test]
    fn external_insecure_uses_same_credentials_as_external() {
        // Both external modes hash the password for the CREDENTIAL field;
        // the login exchange itself is identical (USER + bcrypt CREDENTIAL +
        // CLEAR_PASSWORD) — only the TLS requirement differs.
        let external = ClientPolicy {
            auth_mode: AuthMode::External("user".into(), "pass".into()),
            ..ClientPolicy::default()
        };
        let insecure = ClientPolicy {
            auth_mode: AuthMode::ExternalInsecure("user".into(), "pass".into()),
            ..ClientPolicy::default()
        };
        let hashed = insecure.hashed_pass().unwrap();
        assert!(hashed.is_some());
        assert_eq!(external.hashed_pass().unwrap(), hashed);
        // The user name is reported as the application id for both modes.
        assert_eq!(insecure.application_id(), "user");
    }
}
