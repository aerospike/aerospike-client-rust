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
/// The authentication mode of the client.
pub enum AuthMode {
    /// No authentication. The default.
    None,

    /// Internal authentication with a user name and a password. The server
    /// stores the hashed password, and the client does not send the clear
    /// password.
    Internal(String, String),

    /// External authentication (LDAP, for example) with a user name and a
    /// password. The server configuration selects the external system. The
    /// client sends the clear password at node login, over TLS. Client
    /// construction fails when `ClientPolicy::tls_policy` is not set.
    External(String, String),

    /// External authentication that sends the clear password at node login
    /// with or without TLS. This mode is not secure. Use it for tests only.
    ExternalInsecure(String, String),

    /// Authentication and authorization by the client certificate. It needs
    /// no user name and no password. Client construction fails when
    /// `ClientPolicy::tls_policy` is not set. Requires server version 5.7.0+.
    Pki,
}

/// `Debug` never prints a password: it shows `<redacted>` in its place.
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
/// The [`ClientConfig`] that this policy wraps configures the handshake:
/// protocol versions, cipher suites, root certificates, client certificates
/// and revocation. The policy adds one setting, which decides when the
/// client uses TLS: [`for_login_only`](Self::for_login_only).
///
/// # Certificate name matching
///
/// `rustls` matches the server certificate against the TLS name of the
/// node, as RFC 9525 prescribes. The TLS name is the `tls_name` of the seed,
/// or of the peer as the server advertised it. The address translator never
/// changes it. The rules are:
///
/// - An IPv4 or IPv6 literal matches only an `iPAddress` subject alternative
///   name that holds the same address.
/// - Any other name matches only a `dNSName` subject alternative name, in
///   any case. The only wildcard is a left-most label of exactly `*`, which
///   matches one non-empty label.
/// - The subject CN is not an identifier, and there is no fallback to it.
///   The client rejects a certificate that has only a CN, and an IP address
///   that is present only as a `dNSName`.
///
/// # Protocol versions
///
/// `rustls` offers TLS 1.3 and TLS 1.2, unless the [`ClientConfig`] is built
/// with `ClientConfig::builder_with_protocol_versions`. The server selects
/// the newest version that it allows. A client limited to a version that
/// the server does not allow fails to connect with a TLS protocol error.
///
/// Under TLS 1.3, a server checks the certificate of the client after the
/// handshake of the client is over. It reports a certificate that it
/// refuses on the first read of the connection. When the client presents a
/// certificate over TLS 1.3 and no login follows, the client confirms each
/// new connection with one info request before a command uses it. A
/// refused certificate then fails the connection, as under TLS 1.2, and
/// leaves no write in doubt. A command can still read a fatal TLS alert as
/// the first thing on a TLS 1.3 connection. That command counts its request
/// as never sent: it is not in doubt, and it waits for another connection
/// without a retry.
///
/// # Examples
///
/// Certificate files with client authentication.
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
/// Certificate files without client authentication.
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

    /// Encrypts only the authentication exchange. The data plane then runs in
    /// cleartext.
    ///
    /// The credential exchange (`LOGIN`) always uses TLS. After the server
    /// issues a session token, the client closes the TLS connection and asks
    /// the node for its non-TLS address (`service-clear-*`). It connects there.
    /// Every later pooled and tend connection is plain TCP and authenticates
    /// with the token (`AUTHENTICATE`). The client never downgrades a
    /// connection: each one is TLS or cleartext for its whole life. Credentials
    /// never cross a cleartext socket. When the token expires, the client logs
    /// in over TLS again.
    ///
    /// **This setting gives up data-plane encryption.** Records, bin values and
    /// query results travel unencrypted. Enable it only when the network
    /// between the client and the cluster is trusted, and when measurements
    /// show that the cost of data-plane encryption matters.
    ///
    /// Requires an [`auth_mode`](ClientPolicy::auth_mode) other than
    /// [`AuthMode::None`]. With no login to protect, the setting would only
    /// disable TLS, so client construction rejects it.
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
    /// before you enable it: it leaves the data plane unencrypted.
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
/// object and have the same `for_login_only`. `rustls::ClientConfig` itself
/// cannot be compared.
#[cfg(feature = "tls")]
impl PartialEq for TlsPolicy {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.config, &other.config) && self.for_login_only == other.for_login_only
    }
}

/// Minimum allowed value for [`ClientPolicy::tend_interval`], in milliseconds.
pub const TEND_INTERVAL_MIN_MS: u32 = 250;

/// The settings of a client: authentication, TLS, timeouts, connection
/// pools, buffers, cluster tending and seed discovery.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::derive_partial_eq_without_eq)] // `Eq` would hinge on the `tls` feature
#[cfg_attr(feature = "dynamic-config", derive(aerospike_macro::Config))]
#[allow(clippy::struct_excessive_bools)] // a policy is a bag of flags
pub struct ClientPolicy {
    /// The authentication mode. Default: [`AuthMode::None`].
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub auth_mode: AuthMode,

    /// TLS connection policy for TLS-enabled servers. `None` (the default)
    /// means cleartext connections.
    ///
    /// See [`TlsPolicy`] for how to build one. See
    /// [`TlsPolicy::for_login_only`] to encrypt only the login exchange and
    /// leave the data plane in cleartext.
    #[cfg(feature = "tls")]
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub tls_policy: Option<TlsPolicy>,

    /// Socket timeout in milliseconds for one **info or admin command**. These
    /// are the `info` requests of each tend (node refresh, peer discovery, the
    /// `replicas` partition fetch, rack info, keep-alive probes) and the info
    /// and admin calls of the client ([`Client::info`](crate::Client::info),
    /// index and UDF management, `truncate`, security commands).
    ///
    /// The timeout applies to each socket operation of such a command, not to
    /// the whole command or to a whole tend. A command that writes a request,
    /// reads a header and reads a body allows this long for each step. Lower
    /// the value to detect an unresponsive node sooner. Raise it for links with
    /// high latency, or for `replicas` replies on clusters with very many
    /// namespaces.
    ///
    /// [`connect_timeout`](field@Self::connect_timeout) falls back to this
    /// value when it is `0`, so this value then also bounds a connection open.
    /// When both are `0`, a connection open has 30 seconds.
    ///
    /// # This does *not* bound cluster startup
    ///
    /// [`Client::new`](crate::Client::new) does not return until the partition
    /// table is formed and stable. The convergence of the cluster decides how
    /// long that takes, not this field. A healthy cluster stabilizes in one
    /// tend. Each tend costs network round trips and, on a cluster with
    /// security on, one `LOGIN` for each node. So the time depends on the size
    /// and the configuration of the cluster. See
    /// [`ClientPolicy::fail_if_not_connected`](field@Self::fail_if_not_connected)
    /// for the setting that controls a startup failure.
    ///
    /// Default: 1000
    pub timeout: u32,

    /// Timeout in milliseconds for establishing a connection to a server node:
    /// the TCP connect, TLS handshake, and login/authentication exchange.
    /// Applies everywhere the client opens a connection (seeding, tend,
    /// connection-pool growth, `min_conns_per_node` fill).
    ///
    /// A hostname that resolves to several addresses does not cost one
    /// connect timeout for each unreachable address. The client connects
    /// the addresses a step apart, starting with the one that validated
    /// last, and validates the node on the first connection that completes.
    /// The step is 250 ms for a seed. For a peer found on the tend, the step
    /// is the tend interval (or this timeout, when it is set and shorter)
    /// divided by the number of addresses, between 100 and 250 ms.
    ///
    /// Each of those connects has this timeout. For a peer validated in the
    /// tend, with one address or with several, the connects and the
    /// validation after them also end by the tend interval. The client
    /// tries a peer that fails there again off the tend, without that
    /// bound. When a node fails three tends in a row, the client tries
    /// another address of its hostname: one address per tend, within the
    /// smaller of this timeout and half the tend interval.
    ///
    /// `0` (the default) falls back to [`timeout`](field@Self::timeout).
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub connect_timeout: u32,

    /// Timeout in milliseconds for the login or authentication exchange
    /// (`LOGIN`, or `AUTHENTICATE` with a session token). The client makes this
    /// exchange on every new connection when the cluster has security on.
    ///
    /// `0` falls back to [`connect_timeout`](field@Self::connect_timeout), and
    /// through it to [`timeout`](field@Self::timeout).
    ///
    /// Default: 5000
    pub login_timeout: u32,

    /// Connection idle timeout in milliseconds. When a connection returns to
    /// the pool, its idle deadline is this long from that moment. When the
    /// deadline passes, the client closes the connection and removes it from
    /// the pool. The tend does not close the connections that
    /// [`min_conns_per_node`](Self::min_conns_per_node) reserves: it keeps them
    /// alive with an info request.
    ///
    /// Servers 8.1+ deprecate `proto-fd-idle-ms`. When the server removes that
    /// setting, the server no longer closes idle sockets by itself.
    ///
    /// `0` disables the idle check: the client never treats a pooled
    /// connection as idle, so the tend neither closes it nor keeps it alive.
    ///
    /// Default: 0 (disabled). In a YAML configuration file the value is in
    /// seconds.
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "max_socket_idle", with = crate::config::secs_to_ms)
    )]
    pub idle_timeout: u32,

    /// Minimum number of connections that the client keeps for each node. The
    /// client opens them when it adds the node, and periodically opens new
    /// ones when the count is below the minimum.
    ///
    /// With a minimum set, the server `proto-fd-idle-ms` may need a much
    /// larger value. Its default makes the server close connections that are
    /// idle for 60 seconds, which defeats a reserve kept for a burst of
    /// activity. If you change `proto-fd-idle-ms`, set
    /// [`idle_timeout`](Self::idle_timeout) a few seconds below it.
    ///
    /// Servers 8.1+ deprecate `proto-fd-idle-ms`. When the server removes that
    /// setting, the server no longer closes idle sockets by itself.
    ///
    /// Default: 0. Client construction fails when the value is above
    /// [`max_conns_per_node`](Self::max_conns_per_node).
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "min_connections_per_node", startup)
    )]
    pub min_conns_per_node: usize,

    /// Maximum number of connections for each node, over all of its pools.
    ///
    /// Default: 256. Client construction refuses zero.
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "max_connections_per_node", startup)
    )]
    pub max_conns_per_node: usize,

    /// Number of connection pools for each node. A machine with 8 CPU cores or
    /// fewer usually needs one pool per node. On a machine with more cores,
    /// contention for pooled connections can limit performance. Several small
    /// pools per node reduce that contention.
    ///
    /// Default: 1. Zero means 1.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub conn_pools_per_node: u8,

    /// Cluster-wide limit on the number of connections that the client opens
    /// at the same time (TCP connect, TLS and login). When a command finds
    /// the pool of its node empty, a background task opens the connection
    /// while the command retries. This threshold bounds how many such opens
    /// run at the same time across all nodes. It protects the cluster from
    /// a burst of opens after a cold start or a mass disconnect.
    ///
    /// When the last background open to the node failed and the node holds
    /// no open connection, the command fails at once with the error of that
    /// open. While the node holds a connection, the command waits for one to
    /// return to the pool. An open that started before the node last answered
    /// does not count as a failure of the node.
    ///
    /// `0` (the default) means unlimited.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub opening_connection_threshold: usize,

    /// Whether [`Client::new`](crate::Client::new) fails when the cluster is
    /// not usable at startup.
    ///
    /// With `true` (the default), construction returns an error unless the
    /// cluster is reachable and routable: at least one seed connected, and at
    /// least one node gave a partition map. The error names every seed that
    /// failed, or says that the client reached nodes but none gave a partition
    /// map. A node that joined moments before can report its map on a later
    /// tend. The client starts without that map and logs how many nodes have
    /// no map yet.
    ///
    /// Construction also fails when the seeds left exactly one node and the
    /// client could not reach at least one host it tried. The error,
    /// `Peers not reachable: <host> <port>, ...`, names those hosts. This
    /// occurs when the client reaches a seed through an endpoint that does
    /// not front its peers.
    ///
    /// With `false`, construction succeeds in every case and the tend keeps
    /// trying in the background. A command issued before the cluster is
    /// routable fails with `InvalidNamespace` ("partition map empty"). Use this
    /// for a long-lived process that must start before its database is up and
    /// can accept early failures.
    ///
    /// This flag decides whether construction fails, not how long it waits.
    /// The convergence of the cluster bounds the wait, not a timeout (see
    /// [`timeout`](field@Self::timeout)).
    ///
    /// Default: `true`
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub fail_if_not_connected: bool,

    /// Size above which the client frees the memory of a connection buffer
    /// after use, instead of only resetting its length. Set it to cover as
    /// large a share of the payload sizes as possible, but small enough that
    /// the buffers do not hold much memory for the life of the connection
    /// pool.
    ///
    /// With [`use_buffer_pool`](Self::use_buffer_pool) on, a connection grows
    /// its own buffer only up to this size, and a larger command takes a
    /// buffer from the pool. A connection always keeps up to 1024 bytes,
    /// also when this value is smaller.
    ///
    /// Default: 65536 (64 KiB)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_reclaim_threshold: usize,

    /// Uses a tiered buffer pool for connection buffers that grow past
    /// [`buffer_reclaim_threshold`](Self::buffer_reclaim_threshold). A
    /// connection does not free such a buffer and allocate again for the next
    /// large command. It returns the buffer to a bounded pool of power-of-two
    /// size classes, shared by all connections of this client, and takes a
    /// buffer from that pool when a command needs one. Each client has its own
    /// pool, sized by the `buffer_pool_*` fields, and frees it when the client
    /// is dropped. The tend removes pooled buffers that stay unused for about
    /// a minute. Set to `false` to allocate a large buffer for each large
    /// command and free it afterwards.
    ///
    /// Default: true
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub use_buffer_pool: bool,

    /// Smallest buffer that the buffer pool of this client keeps. Must be a
    /// power of two, at least 1024.
    ///
    /// Default: 8192 (8 KiB)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_pool_min_size: usize,

    /// Largest buffer that the buffer pool of this client keeps. The client
    /// allocates a larger buffer fresh and never keeps it. Must be a power of
    /// two, at least `buffer_pool_min_size`.
    ///
    /// Default: 1048576 (1 MiB)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_pool_max_size: usize,

    /// Memory budget for each pool tier, in bytes. Each power-of-two size class
    /// keeps at most `buffer_pool_tier_bytes / tier_size` buffers, clamped to
    /// between 2 and 64. This bounds the memory that the pool can hold. Must
    /// be greater than 0.
    ///
    /// Default: 4194304 (4 MiB per tier)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub buffer_pool_tier_bytes: usize,

    /// Interval in milliseconds between cluster tends. The minimum is
    /// [`TEND_INTERVAL_MIN_MS`] (250 ms). Client construction rejects a smaller
    /// value.
    ///
    /// Default: 1000
    pub tend_interval: u32,

    /// Interval in milliseconds between reloads of the dynamic configuration
    /// by the config watcher (see the `dynamic-config` feature). The
    /// `static.client.config_interval` key sets it, in **seconds** in the
    /// configuration file. The effective minimum is 1000 ms. It has no effect
    /// unless a dynamic-config provider is active.
    ///
    /// Default: 1000
    #[cfg_attr(
        feature = "dynamic-config",
        config(rename = "config_interval", with = crate::config::secs_to_ms, startup)
    )]
    pub config_interval: u32,

    /// IP translation table, for a client that reaches the servers by other IP
    /// addresses than the servers advertise. This can be necessary for clients
    /// inside and outside a local area network. The key is the IP address that
    /// a server advertises. The value is the IP address that the client
    /// connects to. Default: `None`, no translation.
    ///
    /// This is the table of the default
    /// [`StaticMapAddressTranslator`](crate::discovery::StaticMapAddressTranslator).
    /// The client ignores it when
    /// [`address_translator`](Self::address_translator) is set. YAML key:
    /// `static.client.ip_map`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub ip_map: Option<HashMap<String, String>>,

    /// Source of the seed hosts used to discover the cluster. When set, the
    /// client combines its hosts with the seed hosts passed to the client
    /// constructor, as
    /// [`discovery_merge_policy`](Self::discovery_merge_policy) sets. See the
    /// [`discovery`](crate::discovery) module.
    ///
    /// Default: `None`, a
    /// [`StaticSeedCandidateProvider`](crate::discovery::StaticSeedCandidateProvider)
    /// over the seed hosts passed to the client constructor.
    ///
    /// YAML key: `static.client.discovery.provider` (`static`, `dns`,
    /// `aws-tags` or a name registered with
    /// [`register_seed_candidate_provider`](Self::register_seed_candidate_provider)).
    /// The client builds a provider from YAML once, at client construction, and
    /// keeps it when the file is reloaded.
    ///
    /// The client calls [`SeedCandidateProvider::close`] on the provider once
    /// after [`Client::close`](crate::Client::close).
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub seed_candidate_provider: Option<Arc<dyn SeedCandidateProvider>>,

    /// Translator that the client applies to every address a server
    /// advertises, before it connects to the address. When set, the client
    /// ignores [`ip_map`](Self::ip_map).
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

    /// What the client does when the address translator has no mapping for an
    /// advertised endpoint. This applies to every translator, including the
    /// default built from [`ip_map`](Self::ip_map).
    /// [`PassThrough`](TranslationMissMode::PassThrough) connects to the
    /// advertised endpoint unchanged. [`Strict`](TranslationMissMode::Strict)
    /// does not connect and creates no node for the endpoint. The miss fails
    /// with [`ErrorKind::TranslationMiss`](crate::ErrorKind::TranslationMiss).
    /// The client logs a missed peer as a warning and tries it again on the
    /// next tend. `Strict` applies to the seeds too: see
    /// [`TranslationMissMode::Strict`].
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
    /// task ([`Tend`](DiscoveryExecutionMode::Tend)). In tend mode, the
    /// provider must return `true` from
    /// [`supports_deadline`](SeedCandidateProvider::supports_deadline), or
    /// client construction fails. The `aws-tags` provider runs in thread mode
    /// only. The client calls a provider that needs no periodic refresh once,
    /// in the client constructor, and starts no task in either mode.
    ///
    /// Default: [`DiscoveryExecutionMode::Thread`]. YAML key:
    /// `static.client.discovery.execution_mode`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_execution_mode: DiscoveryExecutionMode,

    /// Interval in milliseconds between periodic
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) refreshes.
    /// In thread mode, the discovery task refreshes once per interval. In tend
    /// mode, the tend task calls the provider every
    /// `discovery_refresh_interval / tend_interval` tends. The value must be
    /// greater than or equal to [`tend_interval`](Self::tend_interval), or
    /// client construction fails. The client schedules no periodic refresh
    /// when the provider does not need it.
    ///
    /// Default: 30000. YAML key: `static.client.discovery.refresh_interval_ms`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_refresh_interval: u32,

    /// Time in milliseconds that one
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) refresh is
    /// expected to take, in [thread mode](DiscoveryExecutionMode::Thread). The
    /// client measures it but does not enforce it: a refresh that takes longer
    /// logs a warning, and the client still applies its result, each time. Two
    /// things wait this long and no longer:
    ///
    /// - Client construction waits for the first refresh. It then continues
    ///   with the seeds that the merge policy leaves, or fails with
    ///   [`ErrorKind::SeedDiscoveryFailed`](crate::ErrorKind::SeedDiscoveryFailed)
    ///   when none are left. The client applies the refresh when it returns.
    /// - [`Client::close`](crate::Client::close) waits for a refresh in flight,
    ///   then cancels it.
    ///
    /// When the provider needs periodic refresh in thread mode, this value
    /// must be greater than zero, and the timeout of a built-in provider must
    /// not exceed it. Otherwise client construction fails. Not used in tend
    /// mode.
    ///
    /// Default: 10000. YAML key: `static.client.discovery.refresh_timeout_ms`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_refresh_timeout: u32,

    /// Deadline in milliseconds for one periodic
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) refresh on
    /// the tend task, in [tend mode](DiscoveryExecutionMode::Tend). Not used in
    /// thread mode. The client measures the deadline but does not enforce it:
    /// it does not cancel a refresh that runs past the deadline, and the
    /// refresh holds the tend until it returns. The client logs a warning,
    /// counts the overrun and still publishes the answer. It keeps the last
    /// good seed list only when the refresh fails. After three consecutive
    /// overruns, the tend no longer calls the provider for the life of the
    /// client instance, and the client keeps the seed list that the provider
    /// published last. A new client instance starts with no overruns.
    ///
    /// When the provider needs periodic refresh in tend mode, this value must
    /// be greater than zero and at most
    /// [`tend_interval`](Self::tend_interval) / 2, and the timeout of a
    /// built-in provider must not exceed it. Otherwise client construction
    /// fails.
    ///
    /// Default: 100. YAML key:
    /// `static.client.discovery.tend_refresh_deadline_ms`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_tend_refresh_deadline: u32,

    /// How the client combines the seed hosts passed to the client constructor
    /// (static seeds) and the hosts that
    /// [`seed_candidate_provider`](Self::seed_candidate_provider) returns
    /// (discovered seeds) into the seed list. The client uses the seed list at
    /// cluster initialization and each time it seeds again because no node is
    /// active. It rebuilds the list only when it calls the provider. See
    /// [`SeedMergePolicy`].
    ///
    /// Default: [`SeedMergePolicy::Merge`]. YAML key:
    /// `static.client.discovery.merge_policy`.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub discovery_merge_policy: SeedMergePolicy,

    /// The seed candidate provider and address translator factories that a
    /// YAML configuration file can select by name. See
    /// [`register_seed_candidate_provider`](Self::register_seed_candidate_provider)
    /// and
    /// [`register_address_translator`](Self::register_address_translator).
    #[cfg(feature = "dynamic-config")]
    #[config(skip)]
    pub discovery_registry: DiscoveryRegistry,

    /// Whether the client uses the alternate addresses that the servers
    /// advertise, instead of the standard ones. The alternate addresses are
    /// the external addresses that the server configuration sets
    /// (`alternate-access-address`). Prefer this to a client-side
    /// [`ip_map`](Self::ip_map).
    ///
    /// The client expects every node to advertise an alternate address. A seed
    /// without one, whose standard peers list names other nodes, fails
    /// construction with
    /// [`ErrorKind::AlternateAddressMissing`](crate::ErrorKind::AlternateAddressMissing).
    /// The client could not reach its peers, and no peer would name it, so the
    /// client would see a one-node cluster that looks healthy. The client
    /// connects a seed without one and without peers, with a warning: it
    /// reaches the node by its seed address and seeds again when the node is
    /// gone. It logs an error once if peers appear later. The client does not
    /// connect a peer without an alternate address, and logs a warning.
    ///
    /// Default: `false`
    #[cfg_attr(feature = "dynamic-config", config(rename = "use_service_alternate"))]
    pub use_services_alternate: bool,

    /// Expected cluster name. When set, a node must report this cluster name
    /// to join the cluster view of the client. Set it only for servers that
    /// support the `cluster-name` info command.
    ///
    /// This setting only validates. The client reads the name that the servers
    /// report on every tend, with or without this setting. See
    /// `Client::server_cluster_name`.
    ///
    /// Default: `None`
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub cluster_name: Option<String>,

    /// The racks that this client prefers. This field is also the switch for
    /// rack awareness. With rack awareness, a read can go to the node that
    /// holds the key and is on the same rack as the client. This lowers cloud
    /// provider costs when the nodes are spread over racks or data centers.
    ///
    /// The client tries the racks in **preference order**. Node selection
    /// looks among the replicas for a node on the first rack in the list, then
    /// on the second, and so on. After that it uses any other active node.
    ///
    /// Rack awareness also needs `Replica::PreferRack` on the policy of the
    /// command, and a rack configuration on the server.
    ///
    /// `None` (the default) turns rack awareness off. Client construction
    /// rejects `Some(vec![])`.
    pub rack_ids: Option<Vec<usize>>,

    /// Identifies the application, so that the server can correlate the
    /// operations of the client with its own metrics. When this is `None` or
    /// empty, the client sends the user name of the
    /// [`auth_mode`](Self::auth_mode), or `not-set` when there is none.
    #[cfg_attr(feature = "dynamic-config", config(rename = "app_id"))]
    pub application_id: Option<String>,

    /// Replaces the client id in the `user-agent-set` payload that the client
    /// sends to each node. The payload is `1,{client_id},{app_id}`, which the
    /// client encodes in base64. With `None` (the default), the client id is
    /// `rust-<version>`.
    ///
    /// This is for products that embed the Rust client. Other users leave it
    /// unset.
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub custom_client_id: Option<String>,

    /// Maximum number of errors that the client accepts from one node within
    /// one [`error_rate_window`](Self::error_rate_window). Network errors
    /// count, and so do the server results `TIMEOUT`, `DEVICE_OVERLOAD` and
    /// `KEY_BUSY`. When the count exceeds this value, the client refuses
    /// further commands to that node with
    /// [`ErrorKind::MaxErrorRate`](crate::ErrorKind::MaxErrorRate) until the
    /// next reset. `0` disables this circuit breaker.
    ///
    /// Default: 100
    pub max_error_rate: usize,

    /// Number of cluster tends after which the client resets the error count
    /// of each node. A smaller window resets the count more often. With `0`,
    /// the client never resets the count.
    ///
    /// Default: 1
    pub error_rate_window: usize,

    /// Restricts the cluster view to the seed addresses. When `true`:
    ///
    /// - The client does not discover peers. It ignores the nodes that the
    ///   `peers` info commands return, also when other seeds advertise them.
    /// - The client keeps the seed nodes across connection failures. The tend
    ///   does not remove a seed that does not respond, and it seeds again when
    ///   the number of live nodes is below the number of seeds. The cluster
    ///   holds at most one node per seed. When a seed address starts to answer
    ///   as another node, the client removes the old node and validates the
    ///   address again on the next tend.
    /// - The client skips load-balancer detection when it validates a seed. It
    ///   uses the seed address as the service endpoint and does not resolve it
    ///   to a backend node.
    ///
    /// Use this when the client is behind a fixed VIP or proxy in front of the
    /// cluster, or in tests that use a fixed seed list.
    ///
    /// Default: `false`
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

    /// Sets the authentication mode, with the user name and password it
    /// carries.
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
