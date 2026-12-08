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

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::str;
use std::vec::Vec;

use aerospike_rt::net::TcpStream;
use aerospike_rt::time::{Duration, Instant};
use futures::future::Either;
use futures::stream::{FuturesUnordered, StreamExt};

use crate::cluster::version_parser::{Version, VersionParser};
use crate::cluster::Cluster;
use crate::commands::Message;
use crate::discovery::{Endpoint, SourceList, TranslationMissMode};
use crate::errors::{Error, Result};
use crate::net::{Connection, Host};
use crate::policy::{AdminPolicy, ClientPolicy};
use crate::ToHosts;

// Validates a Database server node
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone)]
pub struct NodeValidator {
    pub name: String,
    pub aliases: Vec<Host>,
    pub address: String,
    pub client_policy: ClientPolicy,
    pub version: Version,
    /// Cluster name the node reported in its `cluster-name` info response,
    /// normalized by [`normalize_cluster_name`]. Captured unconditionally so
    /// the discovered name is available even when
    /// `ClientPolicy::cluster_name` is unset and no validation runs.
    pub cluster_name: Option<String>,
    /// Session token from the TLS login, kept only when
    /// [`ClientPolicy::for_login_only`](crate::ClientPolicy::for_login_only)
    /// is active: the cleartext connections that follow authenticate with it
    /// instead of sending credentials.
    pub session: Option<crate::commands::admin_command::SessionInfo>,
    /// The node's TLS address, kept under `for_login_only` so the pool can
    /// log in again over TLS when the session expires.
    pub login_host: Option<Host>,
    /// Whether this validator was created for a seed host. When true,
    /// `validate_alias` queries `service-{tls,clear}-{std,alt}` and, if the
    /// seed isn't listed in the response, treats the seed as a load
    /// balancer and rewrites `aliases` to the first reachable real backend.
    pub detect_load_balancer: bool,
    /// Whether this validator was created for a seed host rather than a
    /// discovered peer. A peer is never a lone node: the node that advertised
    /// it is its peer, so the lone-node exemption below does not apply.
    pub seed: bool,
    /// The node was admitted under `use_services_alternate` without an
    /// alternate address, because it had no peers. Its peers' alternate lists
    /// will never name it, so once peers appear it cannot be rediscovered
    /// after a failure; the node logs that when it happens.
    pub alternate_missing: bool,
    /// The name the node was reached through, when that was a hostname and
    /// the node is kept on the address the name resolved to. A node that
    /// stops answering there can be moved to another address of this name.
    pub hostname: Option<String>,
}

/// How long a connect to one address of a hostname is given before the next
/// address is started beside it. Long enough that a healthy address has
/// answered, so a host whose first address is up makes one connect, and
/// short enough that an address that swallows the connect does not hold a
/// new node back for a connect timeout. A seed's addresses are this far
/// apart; a peer's are [`peer_stagger`] apart, which is never more.
pub const STAGGER_DELAY: Duration = Duration::from_millis(250);

/// The least a peer's addresses are apart, however many there are.
pub const STAGGER_DELAY_MIN: Duration = Duration::from_millis(100);

/// How far apart the connects to a peer's `addresses` are started, so that
/// each of them is started inside the time the peer has: that time over the
/// number of addresses, no less than [`STAGGER_DELAY_MIN`] and no more than
/// [`STAGGER_DELAY`]. The time is the tend interval, or the connect timeout
/// when one is set (`connect_timeout` is not 0) and is shorter. Both are in
/// milliseconds.
pub fn peer_stagger(addresses: usize, connect_timeout: u32, tend_interval: u32) -> Duration {
    let budget = if connect_timeout > 0 {
        connect_timeout.min(tend_interval)
    } else {
        tend_interval
    };
    let count = u32::try_from(addresses).unwrap_or(u32::MAX).max(1);
    Duration::from_millis(u64::from(budget / count)).clamp(STAGGER_DELAY_MIN, STAGGER_DELAY)
}

/// Normalizes a `cluster-name` info value: a server without a configured
/// cluster name answers `null` (or nothing), which is "no name", not a name.
pub fn normalize_cluster_name(raw: Option<&String>) -> Option<String> {
    raw.map(|s| s.trim())
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("null"))
        .map(str::to_owned)
}

/// The error for a reply that should hold the node's name and does not.
///
/// A server that refuses the client answers the whole request with one
/// line, `ERROR:<code>:<message>`, whatever was asked: a server with
/// security on says `ERROR:80:not authenticated` to a client that has not
/// logged in. That line is the cause, and it is reported with its code. Any
/// other reply is that of a node with no name.
pub fn no_node_name(info_map: &indexmap::IndexMap<String, String>) -> Error {
    let refusal = match info_map.first() {
        Some((line, value)) if info_map.len() == 1 && value.is_empty() => Some(line),
        _ => None,
    };
    match refusal {
        Some(line) if line.starts_with("ERROR") || line.starts_with("FAIL") => {
            Error::info_command_failure("The node refused the client", line)
        }
        _ => Error::invalid_node("Missing node name".to_string()),
    }
}

// Generates a node validator
impl NodeValidator {
    pub fn new(client_policy: ClientPolicy) -> Self {
        NodeValidator {
            name: String::new(),
            aliases: vec![],
            address: String::new(),
            client_policy,
            version: Version::default(),
            cluster_name: None,
            session: None,
            login_host: None,
            detect_load_balancer: false,
            seed: false,
            alternate_missing: false,
            hostname: None,
        }
    }

    /// Construct a validator that performs load-balancer detection. Use
    /// this when validating user-supplied seed hosts; for peer hosts
    /// discovered through `services`/`peers`, use [`new`](Self::new).
    /// Under `seed_only_cluster` we treat the seed itself as the
    /// canonical service endpoint, so LB detection is suppressed.
    pub fn new_for_seed(client_policy: ClientPolicy) -> Self {
        let seed_only = client_policy.seed_only_cluster;
        let mut nv = Self::new(client_policy);
        nv.detect_load_balancer = !seed_only;
        nv.seed = true;
        nv
    }

    /// Validates the node behind `host`.
    ///
    /// A name with one address is validated on it. A name with several (a
    /// `PrivateLink` endpoint has one per zone) is not walked one address
    /// after another, each with a full connect timeout: an unreachable
    /// address ahead of the live one would hold a new node back for that
    /// long, and the tend with it. The addresses are connected in turn a
    /// short step apart ([`connect_first`]), the one that validated last
    /// time first, and the first that connects is validated on that
    /// connection. A peer's addresses are [`peer_stagger`] apart, a seed's
    /// [`STAGGER_DELAY`].
    ///
    /// `in_tend` says the tend waits on this call: the connects and the
    /// validation after them then end by the tend interval, with one address
    /// as with several, so one host cannot hold the tend for longer. A seed,
    /// a peer found while seeding and a peer retried off the tend have no
    /// such bound: nothing waits behind them but the caller or a background
    /// task, and a peer that needs longer than the tend interval still
    /// joins. Mirrors the Java client's `validateNode` and `seedNode`.
    pub async fn validate_node(
        &mut self,
        cluster: &Cluster,
        host: &Host,
        in_tend: bool,
    ) -> Result<()> {
        self.resolve_aliases(host)
            .await
            .map_err(|e| e.chain_error("Failed to resolve host aliases"))?;

        let key = format!("{}:{}", host.name, host.port);
        let mut remaining = prefer_address(self.aliases(), cluster.valid_address(&key).as_deref());
        let count = remaining.len();
        let staggered = count > 1;
        let timeout = self.client_policy.connect_timeout();
        let tend_interval = Duration::from_millis(u64::from(self.client_policy.tend_interval));
        let deadline = in_tend.then(|| Instant::now() + tend_interval);
        let stagger = if self.seed {
            STAGGER_DELAY
        } else {
            peer_stagger(
                count,
                self.client_policy.connect_timeout,
                self.client_policy.tend_interval,
            )
        };

        let mut last_err = None;
        loop {
            let (alias, connected) = if staggered {
                match connect_first(&mut remaining, timeout, deadline, stagger, probe).await {
                    Some((alias, stream)) => (alias, Some(stream)),
                    None => break,
                }
            } else if remaining.is_empty() {
                break;
            } else {
                (remaining.remove(0), None)
            };

            // The connect that completed is the connection the node is
            // validated on. In the tend, the validation has what is left of
            // the tend interval, as the connects had; at a single address,
            // the connect is part of the validation and has that time too.
            let validation = self.validate_alias(cluster, &alias, connected);
            let validated = match deadline {
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    aerospike_rt::timeout(left, validation).await.unwrap_or_else(|_| {
                        Err(Error::timeout(format!(
                            "Validation of {alias} did not finish within tend interval {}ms",
                            tend_interval.as_millis()
                        )))
                    })
                }
                None => validation.await,
            };
            match validated {
                Ok(()) => {
                    promote_alias(&mut self.aliases, &alias);
                    self.set_hostname(host, &alias);
                    cluster.remember_valid_address(key, alias.name);
                    return Ok(());
                }
                Err(err) => {
                    debug!("Alias {alias} failed: {err:?}");
                    last_err = Some(err);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            let bound = if deadline.is_some() {
                format!(" within tend interval {}ms", tend_interval.as_millis())
            } else {
                String::new()
            };
            Error::connection(format!(
                "No connection to {host} completed for {count} addresses with connect timeout \
                 {}ms{bound}",
                timeout.as_millis()
            ))
        }))
    }

    /// Validates the node at one address of `host`, a hostname, within
    /// `limit` for the connect, the login and the info request together: the
    /// step that moves a failing node to another address of its name.
    pub async fn validate_address(
        &mut self,
        cluster: &Cluster,
        host: &Host,
        alias: &Host,
        limit: Duration,
    ) -> Result<()> {
        self.aliases = vec![alias.clone()];
        match aerospike_rt::timeout(limit, self.validate_alias(cluster, alias, None)).await {
            Ok(result) => result?,
            Err(_) => {
                return Err(Error::timeout(format!(
                    "Validation of {alias} did not finish within {}ms",
                    limit.as_millis()
                )))
            }
        }
        self.set_hostname(host, alias);
        Ok(())
    }

    /// Keeps the name the node was reached through, when it is a hostname
    /// and the node stays on the address that answered. A node that load
    /// balancer detection or a clear-address switch put elsewhere is no
    /// longer at an address of that name.
    fn set_hostname(&mut self, host: &Host, alias: &Host) {
        self.hostname = (is_hostname(&host.name) && self.aliases.first() == Some(alias))
            .then(|| host.name.clone());
    }

    pub fn aliases(&self) -> Vec<Host> {
        self.aliases.clone()
    }

    async fn resolve_aliases(&mut self, host: &Host) -> Result<()> {
        self.aliases = aerospike_rt::lookup_host(host.name.as_ref(), host.port)
            .await?
            .into_iter()
            .map(|addr| {
                Host::new_tls(
                    &addr.ip().to_string(),
                    &host.tls_name.clone().unwrap_or_default(),
                    addr.port(),
                )
            })
            .collect();

        debug!("Resolved aliases for host {}: {:?}", host, self.aliases);
        if self.aliases.is_empty() {
            Err(Error::connection(format!(
                "Failed to find addresses for {host}"
            )))
        } else {
            Ok(())
        }
    }

    /// Validates the node at `alias`, on `connected` when the TCP connection
    /// to it is already made.
    async fn validate_alias(
        &mut self,
        cluster: &Cluster,
        alias: &Host,
        connected: Option<TcpStream>,
    ) -> Result<()> {
        // `for_login_only` keeps exactly one connection encrypted: this one,
        // which carries the credential exchange. Java does the same in
        // `NodeValidator.validateAddress` before handing off to `SwitchClear`.
        let login_only = self.client_policy.login_only_active();
        let login = cluster.login();
        let (mut conn, session) = if login_only {
            Connection::open_tls_login(alias, &self.client_policy, login.as_ref(), connected)
                .await
                .map_err(Error::from)?
        } else {
            (
                Connection::new_on(alias, &self.client_policy, login.as_ref(), connected).await?,
                None,
            )
        };
        if login_only {
            self.session = session;
            self.login_host = Some(alias.clone());
            // The cleartext address is about to be read from the service
            // command, so there is nothing left for load-balancer detection
            // to resolve (Java disables it here for the same reason).
            self.detect_load_balancer = false;
        }
        let admin_policy = AdminPolicy {
            timeout: self.client_policy.timeout,
        };

        // Java skips LB detection for loopback seeds (the LB would never
        // sit on localhost) and only fires on the first validator pass —
        // we mirror that by gating the address command on
        // `detect_load_balancer && !alias.is_loopback()`.
        // Peer discovery is *not* mixed into this request: it goes through
        // the richer `peers-…` info command issued by `Node::refresh_peers`
        // after the seed Node is constructed (Java's `validatePeers →
        // Node.refreshPeers` flow).
        //
        // Under `use_services_alternate` the service command is always sent:
        // the alternate address list must contain the node itself, or it has
        // no alternate access address and cannot be used (Java's
        // `validateAlternateAddress`).
        //
        // Under a strict miss mode a seed is asked as well: its own address
        // must have a translation, as a peer's must (Java's `strictSeed`).
        // Not after a login-only switch, where the address the node is used
        // on was translated already.
        let strict_seed = self.detect_load_balancer
            && cluster.translation_on_miss == TranslationMissMode::Strict;
        let detect = self.detect_load_balancer && !host_is_loopback(alias);
        let alternate = self.client_policy.use_services_alternate;
        let address_command: Option<&'static str> = if detect || alternate || strict_seed {
            Some(cluster.client_policy.load().service_string())
        } else {
            None
        };

        // Under `for_login_only` the node's non-TLS address is fetched in the
        // same round trip that validates it.
        let clear_command: Option<&'static str> = if login_only {
            Some(self.client_policy.clear_service_string())
        } else {
            None
        };

        // Under `use_services_alternate` the standard peers list is read in
        // the same round trip: it decides whether a node with no alternate
        // address is a harmless lone node or a seed hiding its peers.
        let peers_command: Option<&'static str> = if alternate {
            Some(self.client_policy.standard_peers_string())
        } else {
            None
        };

        let mut commands: Vec<&str> = vec!["node", "cluster-name", "build", "partition-generation"];
        if let Some(cmd) = address_command {
            commands.push(cmd);
        }
        if let Some(cmd) = clear_command {
            commands.push(cmd);
        }
        if let Some(cmd) = peers_command {
            commands.push(cmd);
        }

        let info_map = Message::info(&admin_policy, &mut conn, &commands).await?;

        // Validation is a one-shot probe — close the socket now so we
        // don't rely on `Drop` running at a specific point later (matters
        // for debuggability and for parity with Java's try/finally pattern
        // in `NodeValidator.validateAddress`).
        conn.close();
        drop(conn);

        match info_map.get("node") {
            None => return Err(no_node_name(&info_map)),
            Some(node_name) => self.name.clone_from(node_name),
        }

        // Reject nodes whose partition map hasn't been initialized yet
        // (`partition-generation == -1`). Mirrors Java's
        // `NodeValidator.validatePartitionGeneration`: a not-yet-ready
        // node would otherwise get admitted and serve a partial map.
        match info_map.get("partition-generation") {
            None => {
                return Err(Error::invalid_node(String::from(
                    "Missing partition-generation",
                )))
            }
            Some(gen_str) => {
                let gen = gen_str.parse::<i64>().map_err(|_| {
                    Error::invalid_node(format!(
                        "Node {} {} returned invalid partition-generation: {gen_str}",
                        self.name, alias
                    ))
                })?;
                if gen == -1 {
                    return Err(Error::invalid_node(format!(
                        "Node {} {} is not yet fully initialized",
                        self.name, alias
                    )));
                }
            }
        }

        // Discovery is separate from validation: the server's name is kept
        // whatever the policy says, so callers can select per-cluster
        // settings from it; the configured name, when present, is asserted
        // below exactly as before.
        self.cluster_name = normalize_cluster_name(info_map.get("cluster-name"));

        if let Some(ref cluster_name) = cluster.cluster_name() {
            match info_map.get("cluster-name") {
                None => return Err(Error::invalid_node(String::from("Missing cluster name"))),
                Some(info_name) if info_name == cluster_name => {}
                Some(info_name) => {
                    return Err(Error::invalid_node(format!(
                        "Cluster name mismatch: expected={cluster_name},
                                                         got={info_name}"
                    )))
                }
            }
        }

        self.address = alias.address();

        // A node that does not say which build it runs is not let in: its
        // version would read as 0.0.0.0, which is below the minimum and is
        // sent the commands of servers before 8.1.
        let Some(build) = info_map.get("build") else {
            return Err(Error::invalid_node(format!(
                "Node {} {} did not report its build",
                self.name, alias
            )));
        };
        let version = VersionParser::new(build).parse()?;
        // Mirror Java `setFeatures`: reject servers older than 4.9.0.3,
        // which is the minimum required for partition scans. Newer
        // features (query-show, batch-any, partition-query, app-id,
        // …) gracefully degrade — they're checked lazily through
        // `Version::supports_*()` at call time, so no separate feature
        // bitset is maintained.
        if !version.supports_partition_scan() {
            return Err(Error::invalid_node(format!(
                "Node {} {} version {build} < 4.9.0.3. \
                 This client requires server version >= 4.9.0.3",
                self.name, alias
            )));
        }
        self.version = version;

        let service_response = address_command
            .and_then(|cmd| info_map.get(cmd))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty());

        if alternate && service_response.is_none() {
            // A node with no alternate address is invisible to discovery:
            // its peers' alternate lists omit it, so it is never re-added
            // after a failure while they are alive, and the peers it names
            // only in the standard list are never connected, which leaves a
            // seed-only cluster that looks healthy. Both harms need peers.
            // A seed with none is reached by its seed address and re-seeded
            // when it is gone, so refusing it would cost a working
            // connection for nothing; it is admitted and watched instead. A
            // discovered peer always has a peer, the node that named it.
            let names_peers = !self.seed
                || peers_command
                    .and_then(|cmd| info_map.get(cmd))
                    .is_some_and(|s| standard_list_names_peers(s));
            if names_peers {
                return Err(Error::alternate_address_missing(&self.name, Some(alias)));
            }
            log::warn!(
                "Node {} {alias} has no alternate-access-address and use_services_alternate is \
                 true; connected because it has no peers. Configure alternate-access-address \
                 before the cluster grows: a node without one cannot be rediscovered through \
                 its peers",
                self.name
            );
            self.alternate_missing = true;
        }

        // Load-balancer detection: if this validator was created for a seed
        // and the seed isn't listed in the service response, the seed is
        // probably an LB. Replace `self.aliases` with the first reachable
        // real backend. Mirrors Java's `setAddress`.
        //
        // A strict seed that is not looked at for a load balancer (a
        // loopback one) still has its own addresses translated: with a
        // mapping for none of them it is not used.
        if let Some(s) = service_response {
            if detect {
                self.maybe_swap_lb_address(cluster, alias, s).await?;
            } else if strict_seed {
                self.translate_own_addresses(cluster, alias, s)?;
            }
        }

        // The TLS connection has done its one job (the login) and is already
        // closed. Move this node onto its cleartext address for good.
        if let Some(cmd) = clear_command {
            let raw = info_map.get(cmd).cloned().unwrap_or_default();
            self.switch_to_clear_address(cluster, &raw).await?;
        }

        Ok(())
    }

    /// Point this node at a non-TLS address (`for_login_only`).
    ///
    /// Mirrors Java's `SwitchClear`: walk the addresses the node reported,
    /// translate them, and keep the first one that accepts a cleartext
    /// connection authenticated with the session token. Proving the token
    /// works before committing is the point — a clear address that cannot
    /// authenticate is no use, and finding out now beats finding out on the
    /// first command.
    async fn switch_to_clear_address(&mut self, cluster: &Cluster, raw: &str) -> Result<()> {
        let session = self.session.clone();
        for entry in raw.split(';') {
            if entry.trim().is_empty() {
                continue;
            }
            let parsed = match entry.to_hosts() {
                Ok(v) => v,
                Err(e) => {
                    debug!("for_login_only: cannot parse clear service entry `{entry}`: {e}");
                    continue;
                }
            };
            for advertised in parsed {
                // A cleartext endpoint has no TLS name to verify against.
                let endpoint = Endpoint::new(
                    self.name.clone(),
                    None,
                    advertised.name.clone(),
                    advertised.port,
                    self.source_list(),
                );
                let host = match cluster.translate_endpoint(&endpoint) {
                    Ok(host) => host,
                    Err(e) => {
                        Self::log_untranslated("for_login_only", &e);
                        continue;
                    }
                };
                for resolved in aerospike_rt::lookup_host(host.name.as_str(), host.port)
                    .await
                    .unwrap_or_default()
                {
                    let candidate = Host::new(&resolved.ip().to_string(), resolved.port());
                    match Connection::open(&candidate, &self.client_policy, None, session.as_ref())
                        .await
                    {
                        Ok((mut probe, _)) => {
                            probe.close();
                            drop(probe);
                            debug!(
                                "for_login_only: node {} switched to clear address {}",
                                self.name, candidate
                            );
                            self.address = candidate.address();
                            self.aliases = vec![candidate];
                            return Ok(());
                        }
                        Err(e) => {
                            debug!(
                                "for_login_only: clear address {candidate} unusable: {}",
                                Error::from(e)
                            );
                        }
                    }
                }
            }
        }

        Err(Error::invalid_node(format!(
            "for_login_only: node {} reported no usable non-TLS address (service response: `{raw}`)",
            self.name
        )))
    }

    /// The list the node's addresses come from, for the translator.
    const fn source_list(&self) -> SourceList {
        if self.client_policy.use_services_alternate {
            SourceList::Alternate
        } else {
            SourceList::Standard
        }
    }

    /// Logs an address of the node that was left untranslated. A strict
    /// miss is the policy at work; anything else is the translator failing,
    /// which the application has to see.
    fn log_untranslated(what: &str, error: &Error) {
        if matches!(error.kind(), crate::errors::ErrorKind::TranslationMiss) {
            debug!("{what}: {error}");
        } else {
            warn!("{what}: {error}");
        }
    }

    /// Translates the addresses the node advertises for itself (`raw`, the
    /// answer to the service command). A strict miss leaves the address out.
    /// Java's `translateHosts`.
    ///
    /// # Errors
    ///
    /// The first miss, when a mapping was found for no address: the node
    /// cannot be used.
    fn translate_own_addresses(&self, cluster: &Cluster, seed: &Host, raw: &str) -> Result<Vec<Host>> {
        let mut real_hosts: Vec<Host> = Vec::new();
        let mut miss: Option<Error> = None;
        for entry in raw.split(';') {
            if entry.trim().is_empty() {
                continue;
            }
            let parsed = match entry.to_hosts() {
                Ok(v) => v,
                Err(e) => {
                    debug!("LB-detect: cannot parse service entry `{entry}`: {e}");
                    continue;
                }
            };
            for h in parsed {
                let endpoint = Endpoint::new(
                    self.name.clone(),
                    seed.tls_name.clone(),
                    h.name.clone(),
                    h.port,
                    self.source_list(),
                );
                match cluster.translate_endpoint(&endpoint) {
                    Ok(host) => real_hosts.push(host),
                    Err(e) => {
                        Self::log_untranslated("LB-detect", &e);
                        miss.get_or_insert(e);
                    }
                }
            }
        }
        match miss {
            Some(miss) if real_hosts.is_empty() => Err(miss),
            _ => Ok(real_hosts),
        }
    }

    /// # Errors
    ///
    /// A strict miss on every address the seed advertises for itself.
    async fn maybe_swap_lb_address(&mut self, cluster: &Cluster, seed: &Host, raw: &str) -> Result<()> {
        // The service response as Hosts, translated, so seed comparison
        // happens on post-translation values (matches Java).
        let real_hosts = self.translate_own_addresses(cluster, seed, raw)?;

        // Seed found in the response — not an LB. Nothing to do.
        if real_hosts
            .iter()
            .any(|h| h.name == seed.name && h.port == seed.port)
        {
            return Ok(());
        }

        // Seed missing → LB. Find the first real host that accepts a
        // connection and rewrite `self.aliases` to point to it. We don't
        // recurse into a full re-validation: the cluster-level seed loop
        // will re-validate via `services()`/peer-discovery anyway.
        for candidate in &real_hosts {
            for resolved in aerospike_rt::lookup_host(candidate.name.as_str(), candidate.port)
                .await
                .unwrap_or_default()
            {
                let addr_str = resolved.ip().to_string();
                let real_alias = Host::new_tls(
                    &addr_str,
                    &candidate.tls_name.clone().unwrap_or_default(),
                    candidate.port,
                );
                if let Ok(mut probe) = Connection::new(
                    &real_alias,
                    &self.client_policy,
                    cluster.login().as_ref(),
                )
                .await
                {
                    probe.close();
                    drop(probe);
                    info!("Seed {seed} is a load balancer; using real host {real_alias}");
                    self.aliases = vec![real_alias.clone()];
                    self.address = real_alias.address();
                    return Ok(());
                }
            }
        }

        info!(
            "Seed {seed} appears to be a load balancer but no real host was reachable; \
             using the original seed address"
        );
        Ok(())
    }
}

/// `true` when `host.name` resolves to (or already is) a loopback address.
/// Used to skip load-balancer detection for loopback seeds since the LB
/// would never live on localhost.
/// Moves the alias that answered validation to the front of `aliases`, so it
/// becomes the node's primary host (Java's `primaryHost`): a name resolving
/// to several addresses must not leave an unreachable one in front.
///
/// Only when the alias is still in the list. Validation may have replaced
/// the list outright, with the cleartext address under `for_login_only` or
/// the real backend behind a load balancer; the answering alias is then the
/// address the node must *not* be built on, and the list stays as the swap
/// left it.
/// Whether `name` is a hostname, not an address literal.
pub fn is_hostname(name: &str) -> bool {
    !name.contains(':') && name.chars().any(|c| c != '.' && !c.is_ascii_digit())
}

/// The addresses of a name in the order they are tried: the one that last
/// validated first, when the name still resolves to it, then DNS order.
fn prefer_address(mut addresses: Vec<Host>, preferred: Option<&str>) -> Vec<Host> {
    if let Some(at) = preferred.and_then(|ip| addresses.iter().position(|a| a.name == ip)) {
        let first = addresses.remove(at);
        addresses.insert(0, first);
    }
    addresses
}

/// A bare TCP connect to an address. The one that completes first is the
/// connection the node is validated on; the others are dropped.
async fn probe(address: Host) -> std::io::Result<TcpStream> {
    let ip: IpAddr = address
        .name
        .parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    TcpStream::connect(SocketAddr::new(ip, address.port)).await
}

/// Returns the first of `addresses` whose connect completes, with what the
/// connect made, or `None` when every connect fails or times out.
///
/// Connects are started one at a time in list order: the next one when
/// `stagger` has passed since the last was started, or at once when an
/// earlier connect fails. The earlier ones keep running beside it. Each
/// connect has the whole `timeout`, cut short by `deadline` when there is
/// one, and none is started once the deadline has passed. The connects still
/// running when one completes are dropped, which closes them.
///
/// The returned address and the addresses whose connect failed are removed
/// from the list; one still connecting stays, so a caller whose validation
/// of the returned address fails can call again for the rest.
pub async fn connect_first<C, F, T>(
    addresses: &mut Vec<Host>,
    timeout: Duration,
    deadline: Option<Instant>,
    stagger: Duration,
    connect: C,
) -> Option<(Host, T)>
where
    C: Fn(Host) -> F,
    F: Future<Output = std::io::Result<T>>,
{
    let mut pending = FuturesUnordered::new();
    let mut started: Vec<Host> = Vec::new();
    // The earliest the next connect may start.
    let mut start_at = Instant::now();

    loop {
        let now = Instant::now();
        let open = deadline.is_none_or(|deadline| now < deadline);
        let candidate = addresses.iter().find(|a| !started.contains(a)).cloned();

        if let (true, Some(address)) = (open && now >= start_at, candidate.clone()) {
            let limit = deadline.map_or(timeout, |deadline| {
                timeout.min(deadline.saturating_duration_since(now))
            });
            let attempt = connect(address.clone());
            started.push(address.clone());
            pending.push(async move {
                let connected = match aerospike_rt::timeout(limit, attempt).await {
                    Ok(Ok(connected)) => Some(connected),
                    _ => None,
                };
                (address, connected)
            });
            start_at = now + stagger;
            continue;
        }

        // Another connect is due later, unless the deadline comes first.
        let more =
            open && candidate.is_some() && deadline.is_none_or(|deadline| start_at < deadline);
        if pending.is_empty() && !more {
            return None;
        }

        let wait = start_at.saturating_duration_since(now);
        let completed = if pending.is_empty() {
            aerospike_rt::sleep(wait).await;
            continue;
        } else if more {
            let next_start = Box::pin(aerospike_rt::sleep(wait));
            match futures::future::select(pending.next(), next_start).await {
                Either::Left((completed, _)) => completed,
                Either::Right(_) => continue,
            }
        } else {
            pending.next().await
        };

        if let Some((address, connected)) = completed {
            addresses.retain(|a| *a != address);
            if let Some(connected) = connected {
                return Some((address, connected));
            }
            debug!("Address {address} failed to connect");
            // A failed connect lets the next one start at once.
            start_at = Instant::now();
        }
    }
}

fn promote_alias(aliases: &mut Vec<Host>, answered: &Host) {
    if let Some(pos) = aliases.iter().position(|a| a == answered) {
        if pos != 0 {
            let alias = aliases.remove(pos);
            aliases.insert(0, alias);
        }
    }
}

/// Whether a standard peers reply names at least one peer. A reply that
/// does not parse counts as naming peers: it is not evidence of a lone node.
fn standard_list_names_peers(reply: &str) -> bool {
    match crate::cluster::peers_parser::PeersParser::new(reply).parse() {
        Ok(result) => !result.peers.is_empty(),
        Err(_) => true,
    }
}

fn host_is_loopback(host: &Host) -> bool {
    if let Ok(ip) = host.name.parse::<std::net::IpAddr>() {
        return ip.is_loopback();
    }
    matches!(host.name.as_str(), "localhost" | "::1")
}

#[cfg(test)]
mod cluster_name_tests {
    use super::normalize_cluster_name;

    #[test]
    fn normalize_treats_null_and_empty_as_no_name() {
        assert_eq!(normalize_cluster_name(None), None);
        assert_eq!(normalize_cluster_name(Some(&String::new())), None);
        assert_eq!(normalize_cluster_name(Some(&"  ".to_string())), None);
        assert_eq!(normalize_cluster_name(Some(&"null".to_string())), None);
        assert_eq!(normalize_cluster_name(Some(&"NULL".to_string())), None);
        assert_eq!(
            normalize_cluster_name(Some(&" production ".to_string())),
            Some("production".to_string())
        );
    }
}

#[cfg(test)]
mod promote_alias_tests {
    use super::promote_alias;
    use crate::net::Host;

    fn hosts(names: &[&str]) -> Vec<Host> {
        names.iter().map(|n| Host::new(n, 3000)).collect()
    }

    #[test]
    fn the_answering_alias_moves_to_the_front() {
        let mut aliases = hosts(&["::1", "127.0.0.1", "10.0.0.1"]);
        promote_alias(&mut aliases, &Host::new("127.0.0.1", 3000));
        assert_eq!(aliases, hosts(&["127.0.0.1", "::1", "10.0.0.1"]));
    }

    #[test]
    fn an_alias_already_in_front_leaves_the_list_alone() {
        let mut aliases = hosts(&["127.0.0.1", "::1"]);
        promote_alias(&mut aliases, &Host::new("127.0.0.1", 3000));
        assert_eq!(aliases, hosts(&["127.0.0.1", "::1"]));
    }

    // The list validation replaced (the cleartext address under
    // `for_login_only`, the real backend behind a load balancer) is kept:
    // the alias that answered is exactly the address to leave behind.
    #[test]
    fn a_replaced_list_is_not_undone() {
        let mut aliases = hosts(&["127.0.0.1"]);
        promote_alias(&mut aliases, &Host::new_tls("::1", "tls-name", 3151));
        assert_eq!(aliases, hosts(&["127.0.0.1"]));
    }
}

#[cfg(test)]
mod address_order_tests {
    use super::{is_hostname, prefer_address};
    use crate::net::Host;

    fn hosts(names: &[&str]) -> Vec<Host> {
        names.iter().map(|name| Host::new(name, 3000)).collect()
    }

    #[test]
    fn the_address_that_validated_last_is_tried_first() {
        let dns = hosts(&["10.0.0.1", "10.0.0.2", "10.0.0.3"]);
        assert_eq!(
            prefer_address(dns.clone(), Some("10.0.0.3")),
            hosts(&["10.0.0.3", "10.0.0.1", "10.0.0.2"]),
            "the rest keep DNS order"
        );
        assert_eq!(prefer_address(dns.clone(), None), dns);
        assert_eq!(
            prefer_address(dns.clone(), Some("10.0.0.9")),
            dns,
            "an address the name no longer resolves to is not tried"
        );
    }

    #[test]
    fn a_hostname_is_told_from_an_address() {
        for name in ["localhost", "a.example.com", "node-1", "10.0.0.x"] {
            assert!(is_hostname(name), "{name}");
        }
        for name in ["10.0.0.1", "::1", "fe80::1", "2001:db8::2"] {
            assert!(!is_hostname(name), "{name}");
        }
    }
}

/// The staggered connect, with the connects scripted: how long each address
/// takes and whether it connects. Real time, with a short stagger.
#[cfg(all(test, feature = "rt-tokio"))]
mod connect_first_tests {
    use super::connect_first;
    use crate::net::Host;
    use aerospike_rt::time::{Duration, Instant};
    use std::sync::{Arc, Mutex};

    const STAGGER: Duration = Duration::from_millis(60);
    const TIMEOUT: Duration = Duration::from_secs(5);

    #[derive(Clone, Copy)]
    enum Outcome {
        Connects(u64),
        Fails(u64),
        Hangs,
    }

    fn hosts(names: &[&str]) -> Vec<Host> {
        names.iter().map(|name| Host::new(name, 3000)).collect()
    }

    /// What one call did: the address returned, the addresses left in the
    /// list, when each connect was started (milliseconds from the call) and
    /// how long the call took.
    type Run = (Option<String>, Vec<String>, Vec<(String, u128)>, Duration);

    /// Runs `connect_first` over `script`, one outcome per address in list
    /// order.
    fn run(script: &[(&str, Outcome)], timeout: Duration, deadline: Option<Duration>) -> Run {
        let runtime = aerospike_rt::tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut list = hosts(&script.iter().map(|(name, _)| *name).collect::<Vec<_>>());
            let outcomes: Vec<(String, Outcome)> =
                script.iter().map(|(name, o)| ((*name).to_string(), *o)).collect();
            let started = Arc::new(Mutex::new(Vec::new()));
            let begin = Instant::now();
            let connect = |address: Host| {
                let outcome = outcomes.iter().find(|(name, _)| *name == address.name).unwrap().1;
                started
                    .lock()
                    .unwrap()
                    .push((address.name, begin.elapsed().as_millis()));
                async move {
                    match outcome {
                        Outcome::Connects(ms) => {
                            aerospike_rt::sleep(Duration::from_millis(ms)).await;
                            Ok(())
                        }
                        Outcome::Fails(ms) => {
                            aerospike_rt::sleep(Duration::from_millis(ms)).await;
                            Err(std::io::Error::from(std::io::ErrorKind::ConnectionRefused))
                        }
                        Outcome::Hangs => std::future::pending().await,
                    }
                }
            };
            let deadline = deadline.map(|d| begin + d);
            let first = connect_first(&mut list, timeout, deadline, STAGGER, connect).await;
            let took = begin.elapsed();
            let left = list.into_iter().map(|h| h.name).collect();
            let started = started.lock().unwrap().clone();
            (first.map(|(h, ())| h.name), left, started, took)
        })
    }

    /// A peer's addresses are the time it has over their number apart,
    /// between 100 and 250 ms. The time is the tend interval, or a connect
    /// timeout that is set and shorter.
    #[test]
    fn a_peers_addresses_are_its_budget_over_their_number_apart() {
        use super::peer_stagger;
        let ms = |addresses, connect_timeout, tend_interval| {
            peer_stagger(addresses, connect_timeout, tend_interval).as_millis()
        };
        // Tend interval 1 s, no connect timeout: 250 ms up to four
        // addresses, then the interval shared out, never under 100 ms.
        assert_eq!(ms(2, 0, 1000), 250);
        assert_eq!(ms(4, 0, 1000), 250);
        assert_eq!(ms(5, 0, 1000), 200);
        assert_eq!(ms(8, 0, 1000), 125);
        assert_eq!(ms(10, 0, 1000), 100);
        assert_eq!(ms(50, 0, 1000), 100);
        // A connect timeout that is shorter than the tend interval is the
        // budget; a longer one is not.
        assert_eq!(ms(3, 600, 1000), 200);
        assert_eq!(ms(3, 5000, 1000), 250);
        assert_eq!(ms(5, 5000, 1000), 200);
        assert_eq!(ms(2, 150, 1000), 100);
        // A long tend interval does not stretch the step.
        assert_eq!(ms(3, 0, 10_000), 250);
        assert_eq!(ms(1, 0, 1000), 250);
        assert_eq!(ms(0, 0, 1000), 250);
    }

    #[test]
    fn a_first_address_that_answers_is_the_only_connect() {
        let (first, left, started, took) =
            run(&[("a", Outcome::Connects(5)), ("b", Outcome::Connects(5))], TIMEOUT, None);
        assert_eq!(first.as_deref(), Some("a"));
        assert_eq!(left, vec!["b"]);
        assert_eq!(started.len(), 1, "the second address was never dialled: {started:?}");
        assert!(took < STAGGER, "{took:?}");
    }

    #[test]
    fn a_silent_first_address_costs_one_stagger_not_a_connect_timeout() {
        let (first, left, started, took) =
            run(&[("dead", Outcome::Hangs), ("live", Outcome::Connects(5))], TIMEOUT, None);
        assert_eq!(first.as_deref(), Some("live"));
        assert_eq!(left, vec!["dead"], "a connect still running stays for another call");
        assert_eq!(started[1].0, "live");
        assert!(started[1].1 >= STAGGER.as_millis(), "started a stagger later: {started:?}");
        assert!(took < STAGGER * 4, "one stagger, not {TIMEOUT:?}: {took:?}");
    }

    #[test]
    fn an_address_that_refuses_starts_the_next_at_once() {
        let (first, left, started, took) =
            run(&[("refuses", Outcome::Fails(5)), ("live", Outcome::Connects(5))], TIMEOUT, None);
        assert_eq!(first.as_deref(), Some("live"));
        assert!(left.is_empty(), "a failed address leaves the list: {left:?}");
        assert!(started[1].1 < STAGGER.as_millis(), "no wait for the stagger: {started:?}");
        assert!(took < STAGGER, "{took:?}");
    }

    #[test]
    fn a_slow_earlier_address_can_still_win() {
        // The first connects after the second was started, and before it.
        let script = [("slow", Outcome::Connects(80)), ("slower", Outcome::Connects(500))];
        let (first, left, started, _) = run(&script, TIMEOUT, None);
        assert_eq!(first.as_deref(), Some("slow"), "the earlier connect kept running");
        assert_eq!(started.len(), 2);
        assert_eq!(left, vec!["slower"]);
    }

    #[test]
    fn every_address_failing_is_no_address() {
        let script = [("a", Outcome::Fails(5)), ("b", Outcome::Fails(5)), ("c", Outcome::Fails(5))];
        let (first, left, started, took) = run(&script, TIMEOUT, None);
        assert_eq!(first, None);
        assert!(left.is_empty());
        assert_eq!(started.len(), 3);
        assert!(took < STAGGER * 2, "each failure starts the next: {took:?}");
    }

    #[test]
    fn each_connect_has_the_whole_timeout() {
        let timeout = Duration::from_millis(150);
        let (first, left, started, took) =
            run(&[("a", Outcome::Hangs), ("b", Outcome::Hangs)], timeout, None);
        assert_eq!(first, None);
        assert!(left.is_empty(), "a connect that timed out leaves the list: {left:?}");
        assert_eq!(started.len(), 2);
        // The second was started a stagger in and has its own full timeout.
        assert!(took >= timeout + STAGGER, "{took:?}");
        assert!(took < timeout * 3, "{took:?}");
    }

    #[test]
    fn a_deadline_ends_the_attempt_and_starts_nothing_after_it() {
        let deadline = Duration::from_millis(100);
        let script = [("a", Outcome::Hangs), ("b", Outcome::Hangs), ("c", Outcome::Hangs)];
        let (first, left, started, took) = run(&script, TIMEOUT, Some(deadline));
        assert_eq!(first, None);
        assert_eq!(started.len(), 2, "the third was due after the deadline: {started:?}");
        assert_eq!(left, vec!["c"], "an address never dialled is not a failed one");
        assert!(took >= deadline && took < deadline * 3, "the deadline, not {TIMEOUT:?}: {took:?}");
    }
}

#[cfg(test)]
mod no_node_name_tests {
    use super::no_node_name;
    use crate::errors::ErrorKind;
    use crate::ResultCode;
    use indexmap::IndexMap;

    fn reply(lines: &[(&str, &str)]) -> IndexMap<String, String> {
        lines
            .iter()
            .map(|(command, value)| ((*command).to_string(), (*value).to_string()))
            .collect()
    }

    /// A server with security on answers a client that has not logged in
    /// with one line in place of every answer. The error carries its code
    /// and its text. (It was "Missing node name", which names no cause.)
    #[test]
    fn a_refusal_is_reported_with_the_servers_code_and_text() {
        let err = no_node_name(&reply(&[("ERROR:80:not authenticated", "")]));
        assert!(err.matches(&[ResultCode::NotAuthenticated]), "{err:?}");
        assert_eq!(err.result_code(), 80, "{err:?}");
        let text = err.to_string();
        assert!(text.contains("not authenticated"), "{text}");
        assert!(text.contains("refused the client"), "{text}");

        // A refusal with no code is a server error with the server's text.
        let err = no_node_name(&reply(&[("ERROR::role violation", "")]));
        assert!(matches!(err.kind(), ErrorKind::Server { .. }), "{err:?}");
        assert!(err.to_string().contains("role violation"), "{err}");
    }

    /// A reply that answers other commands and not `node` is a node with
    /// no name, whatever the answers say.
    #[test]
    fn a_reply_with_no_name_and_no_refusal_is_a_node_with_no_name() {
        for lines in [
            &[][..],
            &[("build", "8.1.0.0")][..],
            &[("build", "8.1.0.0"), ("ERROR:80:not authenticated", "")][..],
            &[("ERROR", "a value")][..],
            &[("partition-generation", "")][..],
        ] {
            let err = no_node_name(&reply(lines));
            assert!(matches!(err.kind(), ErrorKind::InvalidNode), "{lines:?}: {err:?}");
            assert!(err.to_string().contains("Missing node name"), "{lines:?}: {err}");
        }
    }
}
