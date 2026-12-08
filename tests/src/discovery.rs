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

//! Seed discovery and address translation, driven against fake nodes that
//! speak just enough of the info protocol for the client to seed, tend and
//! discover peers. No Aerospike server is needed.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use aerospike::discovery::{
    AddressTranslator, DiscoveryExecutionMode, Endpoint, PassThroughAddressTranslator,
    PortMapAddressTranslator, SeedCandidateContext, SeedCandidateProvider, SeedMergePolicy,
    TranslationMissMode,
};
use aerospike::{
    Bin, Client, ClientPolicy, ClientResultCode, ErrorKind, Host, Key, Result, Value, WritePolicy,
};

// ---------------------------------------------------------------------------
// A fake node
// ---------------------------------------------------------------------------

/// A TCP server answering info requests from a table of responses.
struct FakeNode {
    addr: SocketAddr,
    responses: Arc<Mutex<HashMap<String, String>>>,
    accepted: Arc<AtomicUsize>,
    requests: Arc<Mutex<Vec<Vec<String>>>>,
    /// Data (non-info) messages received; never answered.
    data_messages: Arc<AtomicUsize>,
    /// How long each info reply is held back.
    reply_delay: Arc<Mutex<Duration>>,
    /// One accept task per listening address, with the tasks of the
    /// connections it accepted, so an address can be cut on its own.
    listeners: Mutex<Vec<Listener>>,
}

struct Listener {
    ip: String,
    accept: tokio::task::JoinHandle<()>,
    connections: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

fn bitmap(all: bool) -> String {
    BASE64.encode(vec![if all { 0xFFu8 } else { 0 }; 512])
}

impl FakeNode {
    async fn start(name: &str) -> FakeNode {
        FakeNode::start_at(name, 0).await
    }

    /// Start on `port`, to take over an address a peer already advertises.
    async fn start_at(name: &str, port: u16) -> FakeNode {
        FakeNode::start_on(name, "127.0.0.1", port)
            .await
            .expect("the IPv4 loopback binds")
    }

    /// Start on one address only. `None` when it cannot be bound here (a
    /// host without an IPv6 loopback).
    async fn start_on(name: &str, ip: &str, port: u16) -> Option<FakeNode> {
        let listener = TcpListener::bind((ip, port)).await.ok()?;
        let addr = listener.local_addr().unwrap();
        let mut table = HashMap::new();
        table.insert("node".to_string(), name.to_string());
        table.insert("build".to_string(), "8.1.0.0".to_string());
        table.insert("cluster-name".to_string(), "null".to_string());
        table.insert("partition-generation".to_string(), "1".to_string());
        table.insert("peers-generation".to_string(), "5".to_string());
        table.insert("rebalance-generation".to_string(), "0".to_string());
        table.insert("peers-clear-std".to_string(), "5,3000,[]".to_string());
        table.insert("peers-clear-alt".to_string(), "5,3000,[]".to_string());
        table.insert("service-clear-std".to_string(), format!("127.0.0.1:{}", addr.port()));
        table.insert("service-clear-alt".to_string(), String::new());
        table.insert("replicas".to_string(), format!("test:0,1,{}", bitmap(true)));
        let responses = Arc::new(Mutex::new(table));
        let accepted = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));

        let node = FakeNode {
            addr,
            responses,
            accepted,
            requests,
            data_messages: Arc::new(AtomicUsize::new(0)),
            reply_delay: Arc::new(Mutex::new(Duration::ZERO)),
            listeners: Mutex::new(Vec::new()),
        };
        node.serve(listener);
        Some(node)
    }

    /// Answer on another address too, at the same port. False when that
    /// address cannot be bound here.
    async fn also_listen(&self, ip: &str) -> bool {
        match TcpListener::bind((ip, self.port())).await {
            Ok(listener) => {
                self.serve(listener);
                true
            }
            Err(_) => false,
        }
    }

    /// Stop answering on `ip`: the listener closes and every connection it
    /// accepted is dropped.
    fn cut(&self, ip: &str) {
        let mut listeners = self.listeners.lock().unwrap();
        if let Some(pos) = listeners.iter().position(|l| l.ip == ip) {
            let listener = listeners.remove(pos);
            listener.accept.abort();
            for connection in listener.connections.lock().unwrap().drain(..) {
                connection.abort();
            }
        }
    }

    fn serve(&self, listener: TcpListener) {
        let ip = listener.local_addr().unwrap().ip().to_string();
        let connections = Arc::new(Mutex::new(Vec::new()));
        let (resp, acc, reqs, conns) = (
            self.responses.clone(),
            self.accepted.clone(),
            self.requests.clone(),
            connections.clone(),
        );
        let data = self.data_messages.clone();
        let delay = self.reply_delay.clone();
        let accept = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                acc.fetch_add(1, Ordering::SeqCst);
                let (resp, reqs, data, delay) =
                    (resp.clone(), reqs.clone(), data.clone(), delay.clone());
                let connection = tokio::spawn(async move {
                    loop {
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
                        if header[1] != 1 {
                            // A data message: counted, never answered.
                            data.fetch_add(1, Ordering::SeqCst);
                            continue;
                        }
                        let text = String::from_utf8_lossy(&payload).into_owned();
                        let commands: Vec<String> =
                            text.lines().filter(|l| !l.is_empty()).map(str::to_string).collect();
                        reqs.lock().unwrap().push(commands.clone());
                        let mut body = String::new();
                        for command in &commands {
                            let key = command.split(':').next().unwrap_or_default();
                            if let Some(value) = resp.lock().unwrap().get(key) {
                                body.push_str(command);
                                body.push('\t');
                                body.push_str(value);
                                body.push('\n');
                            }
                        }
                        let mut out = Vec::with_capacity(8 + body.len());
                        out.push(2);
                        out.push(1);
                        out.extend_from_slice(&(body.len() as u64).to_be_bytes()[2..8]);
                        out.extend_from_slice(body.as_bytes());
                        let wait = *delay.lock().unwrap();
                        if !wait.is_zero() {
                            tokio::time::sleep(wait).await;
                        }
                        if sock.write_all(&out).await.is_err() {
                            return;
                        }
                    }
                });
                conns.lock().unwrap().push(connection);
            }
        });
        self.listeners.lock().unwrap().push(Listener {
            ip,
            accept,
            connections,
        });
    }

    fn port(&self) -> u16 {
        self.addr.port()
    }

    fn host(&self) -> Host {
        Host::new("127.0.0.1", self.port())
    }

    fn set(&self, command: &str, value: &str) -> &Self {
        self.responses
            .lock()
            .unwrap()
            .insert(command.to_string(), value.to_string());
        self
    }

    /// Advertise `peers` (the bracketed list) in the standard peers list.
    fn peers(&self, peers: &str) -> &Self {
        self.set("peers-clear-std", &format!("5,3000,{peers}"))
    }

    /// Advertise `peers` in the alternate peers list.
    fn peers_alt(&self, peers: &str) -> &Self {
        self.set("peers-clear-alt", &format!("5,3000,{peers}"))
    }

    /// Give the node its own alternate address, so it is usable under
    /// `use_services_alternate`.
    fn with_alternate(&self) -> &Self {
        self.set("service-clear-alt", &format!("127.0.0.1:{}", self.port()))
    }

    /// Hold back every info reply by `delay`.
    fn answers_after(&self, delay: Duration) -> &Self {
        *self.reply_delay.lock().unwrap() = delay;
        self
    }

    /// Claim no partition, so the seed keeps every master.
    fn claims_no_partitions(&self) -> &Self {
        self.set("replicas", &format!("test:0,1,{}", bitmap(false)))
    }

    /// Change the advertised peers after construction, bumping the peers
    /// generation so the next tend re-reads the list.
    fn change_peers(&self, peers: &str, generation: u32) -> &Self {
        self.peers(peers);
        self.set("peers-generation", &generation.to_string())
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<Vec<String>> {
        self.requests.lock().unwrap().clone()
    }

    fn received(&self, command: &str) -> bool {
        self.requests()
            .iter()
            .any(|r| r.iter().any(|c| c == command))
    }
}

/// A listener that accepts every connection and never answers, so each
/// validation attempt against it runs out the client's timeout: a peer
/// advertised before its listener serves, as seen through a load balancer.
struct StuckListener {
    addr: SocketAddr,
    accepted: Arc<AtomicUsize>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl StuckListener {
    async fn start() -> StuckListener {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let acc = accepted.clone();
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let Ok((sock, _)) = listener.accept().await else {
                    break;
                };
                acc.fetch_add(1, Ordering::SeqCst);
                held.push(sock);
            }
        });
        StuckListener {
            addr,
            accepted,
            task: Some(task),
        }
    }

    fn port(&self) -> u16 {
        self.addr.port()
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }

    /// Stop listening and drop the held connections; the port is free when
    /// this returns.
    async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for StuckListener {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn policy() -> ClientPolicy {
    ClientPolicy {
        fail_if_not_connected: false,
        timeout: 1000,
        tend_interval: 250,
        ..ClientPolicy::default()
    }
}

async fn connect(policy: &ClientPolicy, seeds: &[&FakeNode]) -> Client {
    let hosts: Vec<Host> = seeds.iter().map(|n| n.host()).collect();
    Client::new(policy, &hosts).await.expect("client connects")
}

fn expect_err(result: Result<Client>) -> aerospike::Error {
    match result {
        Ok(_) => panic!("construction should have failed"),
        Err(e) => e,
    }
}

fn node_names(client: &Client) -> Vec<String> {
    let mut names: Vec<String> = client.nodes().iter().map(|n| n.name().to_string()).collect();
    names.sort();
    names
}

async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while !condition() {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A provider whose answers are scripted per call, recording every context.
struct Scripted {
    answers: Mutex<Vec<Result<Vec<Host>>>>,
    last: Mutex<Option<Result<Vec<Host>>>>,
    contexts: Mutex<Vec<SeedCandidateContext>>,
    calls: AtomicUsize,
    closed: AtomicUsize,
    periodic: bool,
    deadline: bool,
    delay: Duration,
    /// How long the first call takes, when that differs from the others.
    first_delay: Duration,
}

impl Scripted {
    fn new(answers: Vec<Result<Vec<Host>>>, periodic: bool) -> Arc<Self> {
        Arc::new(Scripted {
            answers: Mutex::new(answers),
            last: Mutex::new(None),
            contexts: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
            closed: AtomicUsize::new(0),
            periodic,
            deadline: true,
            delay: Duration::ZERO,
            first_delay: Duration::ZERO,
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

fn clone_result(r: &Result<Vec<Host>>) -> Result<Vec<Host>> {
    match r {
        Ok(hosts) => Ok(hosts.clone()),
        Err(e) => Err(e.clone()),
    }
}

#[async_trait::async_trait]
impl SeedCandidateProvider for Scripted {
    async fn refresh_seed_candidates(&self, ctx: &SeedCandidateContext) -> Result<Vec<Host>> {
        self.contexts.lock().unwrap().push(ctx.clone());
        let first = self.calls.fetch_add(1, Ordering::SeqCst) == 0;
        let delay = if first && !self.first_delay.is_zero() {
            self.first_delay
        } else {
            self.delay
        };
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut answers = self.answers.lock().unwrap();
        let answer = if answers.is_empty() {
            self.last.lock().unwrap().as_ref().map_or(Ok(Vec::new()), clone_result)
        } else {
            answers.remove(0)
        };
        *self.last.lock().unwrap() = Some(clone_result(&answer));
        answer
    }
    fn needs_periodic_refresh(&self) -> bool {
        self.periodic
    }
    fn supports_deadline(&self) -> bool {
        self.deadline
    }
    async fn close(&self) -> Result<()> {
        self.closed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// A translator that records the view changes it is told about, and how
/// often it was closed.
struct Recording {
    inner: PassThroughAddressTranslator,
    changes: Mutex<Vec<u32>>,
    closed: AtomicUsize,
}

impl AddressTranslator for Recording {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        self.inner.translate(advertised)
    }
    fn on_cluster_view_changed(&self, view_change: u32) {
        self.changes.lock().unwrap().push(view_change);
    }
    fn close(&self) {
        self.closed.fetch_add(1, Ordering::SeqCst);
    }
}

// ---------------------------------------------------------------------------
// Seed candidate providers
// ---------------------------------------------------------------------------

#[aerospike_macro::test]
async fn default_seeds_are_the_configured_hosts() {
    let a = FakeNode::start("BB9A").await;
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert_eq!(client.seeds(), vec![a.host()]);
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn merge_policies_order_static_and_discovered_seeds_at_init() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    for (merge_policy, expected_seeds, expected_nodes) in [
        (SeedMergePolicy::Merge, vec![a.host(), b.host()], vec!["BB9A"]),
        (SeedMergePolicy::Replace, vec![a.host(), b.host()], vec!["BB9A"]),
        (SeedMergePolicy::DiscoveryOnly, vec![b.host()], vec!["BB9B"]),
    ] {
        let provider = Scripted::new(vec![Ok(vec![b.host()])], false);
        let p = ClientPolicy {
            seed_candidate_provider: Some(provider.clone()),
            discovery_merge_policy: merge_policy,
            ..policy()
        };
        let client = connect(&p, &[&a]).await;
        assert_eq!(client.seeds(), expected_seeds, "{merge_policy:?}");
        assert_eq!(node_names(&client), expected_nodes, "{merge_policy:?}");
        assert_eq!(provider.calls(), 1, "a non-periodic provider is called once");
        let ctx = provider.contexts.lock().unwrap()[0].clone();
        assert_eq!(ctx.tend_iteration, 0);
        assert_eq!(ctx.configured_seeds, vec![a.host()]);
        assert_eq!(ctx.cluster_name, None);
        client.close().await.unwrap();
        wait_for("provider close", || provider.closed.load(Ordering::SeqCst) == 1).await;
    }
}

#[aerospike_macro::test]
async fn provider_failure_at_init_keeps_the_static_seeds_or_fails_without_them() {
    let a = FakeNode::start("BB9A").await;
    let failing = || Scripted::new(vec![Err(aerospike::Error::client_error("registry down"))], false);
    let p = ClientPolicy {
        seed_candidate_provider: Some(failing()),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    client.close().await.unwrap();

    let p = ClientPolicy {
        seed_candidate_provider: Some(failing()),
        ..policy()
    };
    let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
    assert!(matches!(err.kind(), ErrorKind::SeedDiscoveryFailed), "{err}");
    assert_eq!(err.result_code(), -27);
    assert_eq!(err.client_result_code(), Some(ClientResultCode::SeedDiscoveryFailed));
    assert!(err.to_string().contains("registry down"), "{err}");
    assert!(err.to_string().contains("Merge policy: merge, configured seeds: 0"), "{err}");
}

// A provider that answers with no host leaves the client nothing to connect
// to when the merge leaves no seed either: construction fails as it does
// for a provider that failed, and says what the merge had to work with.
#[aerospike_macro::test]
async fn a_first_refresh_with_no_hosts_and_no_seed_left_fails_construction() {
    let a = FakeNode::start("BB9A").await;
    let empty = || Scripted::new(vec![Ok(vec![])], false);

    // No static seed.
    let p = ClientPolicy { seed_candidate_provider: Some(empty()), ..policy() };
    let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
    assert!(matches!(err.kind(), ErrorKind::SeedDiscoveryFailed), "{err}");
    assert_eq!(err.result_code(), -27);
    assert!(
        err.to_string().contains(
            "returned no hosts and no seed host is left. Merge policy: merge, configured seeds: 0"
        ),
        "{err}"
    );

    // The message names the policy that was set.
    let p = ClientPolicy {
        seed_candidate_provider: Some(empty()),
        discovery_merge_policy: SeedMergePolicy::Replace,
        ..policy()
    };
    let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
    assert_eq!(err.result_code(), -27);
    assert!(err.to_string().contains("Merge policy: replace, configured seeds: 0"), "{err}");

    // Every merge policy keeps a static seed at initialization when the
    // provider has none: the client connects to it.
    for merge in [SeedMergePolicy::Merge, SeedMergePolicy::Replace, SeedMergePolicy::DiscoveryOnly] {
        let p = ClientPolicy {
            seed_candidate_provider: Some(empty()),
            discovery_merge_policy: merge,
            ..policy()
        };
        let client = connect(&p, &[&a]).await;
        assert_eq!(node_names(&client), vec!["BB9A"], "{merge:?}");
        client.close().await.unwrap();
    }

    // The static provider is the seeds themselves: none is no discovery
    // failure, as before.
    let client = Client::new(&policy(), &Vec::<Host>::new()).await.expect("no seeds is not a failure");
    assert!(client.nodes().is_empty());
    client.close().await.unwrap();
}

const MODES: [DiscoveryExecutionMode; 2] =
    [DiscoveryExecutionMode::Thread, DiscoveryExecutionMode::Tend];

#[aerospike_macro::test]
async fn periodic_refresh_applies_the_merge_policy_in_either_mode() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    let c = Host::new("192.0.2.9", 3000);
    for mode in MODES {
        for (merge_policy, expected) in [
            (SeedMergePolicy::Merge, vec![a.host(), c.clone()]),
            (SeedMergePolicy::Replace, vec![c.clone()]),
        ] {
            let provider = Scripted::new(vec![Ok(vec![b.host()]), Ok(vec![c.clone()])], true);
            let p = ClientPolicy {
                seed_candidate_provider: Some(provider.clone()),
                discovery_execution_mode: mode,
                discovery_merge_policy: merge_policy,
                discovery_refresh_interval: 250,
                discovery_tend_refresh_deadline: 100,
                ..policy()
            };
            let client = connect(&p, &[&a]).await;
            // The first periodic refresh can run before construction hands
            // the client back; the initial list is only there to see until
            // the provider's second call.
            let seeds = client.seeds();
            if provider.calls() == 1 {
                assert_eq!(seeds, vec![a.host(), b.host()], "{mode}");
            }
            wait_for("seed refresh", || client.seeds() == expected).await;
            let contexts = provider.contexts.lock().unwrap().clone();
            assert!(contexts.len() >= 2);
            assert_eq!(contexts[0].tend_iteration, 0, "{mode}");
            assert!(contexts[1].tend_iteration > 0, "{mode}");
            client.close().await.unwrap();
            wait_for("provider close", || provider.closed.load(Ordering::SeqCst) == 1).await;
        }
    }
}

// An empty refresh is an answer. Under replace it leaves the client with no
// seed, where it used to keep the list of the refresh before; the node the
// client is on stays, since a seed list is only what a re-seed starts from.
// An answer with a host on port 0 is refused whole: the list before it stays.
#[aerospike_macro::test]
async fn an_empty_refresh_under_replace_publishes_an_empty_seed_list() {
    let a = FakeNode::start("BB9A").await;
    let c = Host::new("192.0.2.9", 3000);
    for mode in MODES {
        let provider = Scripted::new(
            vec![
                Ok(vec![a.host()]),
                Ok(vec![Host::new("192.0.2.7", 3000), Host::new("192.0.2.8", 0)]),
                Ok(vec![c.clone()]),
                Ok(vec![]),
            ],
            true,
        );
        let p = ClientPolicy {
            seed_candidate_provider: Some(provider.clone()),
            discovery_execution_mode: mode,
            discovery_merge_policy: SeedMergePolicy::Replace,
            // Slow enough that a tend reads each list before the next
            // replaces it.
            discovery_refresh_interval: 600,
            discovery_tend_refresh_deadline: 100,
            ..policy()
        };
        let client = connect(&p, &[&a]).await;
        assert_eq!(client.seeds(), vec![a.host()]);
        // The second answer is refused for its port-0 host, so none of its
        // hosts is ever a seed: the next list seen is the third answer.
        wait_for("the third answer", || {
            let seeds = client.seeds();
            assert!(seeds == vec![a.host()] || seeds == vec![c.clone()], "{seeds:?}");
            seeds == vec![c.clone()]
        })
        .await;
        wait_for("the empty answer", || client.seeds().is_empty()).await;
        assert_eq!(node_names(&client), vec!["BB9A"], "the cluster is still served");
        client.close().await.unwrap();
    }
}

#[aerospike_macro::test]
async fn three_consecutive_overruns_disable_the_provider_on_its_last_seeds() {
    let a = FakeNode::start("BB9A").await;
    let b = Host::new("192.0.2.2", 3000);
    let c = Host::new("192.0.2.3", 3000);
    let d = Host::new("192.0.2.4", 3000);
    let mut scripted =
        Scripted::new(vec![Ok(vec![b.clone()]), Ok(vec![c.clone()]), Ok(vec![d.clone()])], true);
    Arc::get_mut(&mut scripted).unwrap().delay = Duration::from_millis(200);
    let provider = scripted;
    let p = ClientPolicy {
        seed_candidate_provider: Some(provider.clone()),
        discovery_execution_mode: DiscoveryExecutionMode::Tend,
        discovery_merge_policy: SeedMergePolicy::Replace,
        discovery_refresh_interval: 250,
        discovery_tend_refresh_deadline: 100,
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    let init = client.seeds();
    assert_eq!(init, vec![a.host(), b.clone()]);
    // Three tend refreshes overrun. Each is waited for and its answer
    // published; then the provider is disabled: no further call, and the
    // seed list stays the last one it gave, not the one of initialization.
    wait_for("the first late answer", || client.seeds() == vec![c.clone()]).await;
    wait_for("provider tripped", || provider.calls() == 4).await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(provider.calls(), 4, "disabled after three overruns");
    assert_eq!(client.seeds(), vec![d]);
    assert_eq!(node_names(&client), vec!["BB9A"], "the cluster is still served");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn discovery_settings_are_validated_at_construction() {
    let a = FakeNode::start("BB9A").await;
    let periodic = || Scripted::new(vec![Ok(vec![])], true);
    let no_deadline = || {
        let mut s = Scripted::new(vec![Ok(vec![])], true);
        Arc::get_mut(&mut s).unwrap().deadline = false;
        s
    };
    let tend = DiscoveryExecutionMode::Tend;
    let cases: Vec<(ClientPolicy, &str)> = vec![
        (
            ClientPolicy {
                seed_candidate_provider: Some(periodic()),
                discovery_refresh_interval: 100,
                ..policy()
            },
            "Discovery refresh interval 100 must be greater or equal to the tend interval 250",
        ),
        (
            ClientPolicy {
                seed_candidate_provider: Some(periodic()),
                discovery_refresh_timeout: 0,
                ..policy()
            },
            "Invalid discovery refresh timeout: 0. Must be > 0",
        ),
        (
            ClientPolicy {
                seed_candidate_provider: Some(Arc::new(
                    aerospike::discovery::dns::DnsSeedCandidateProvider::builder()
                        .names(["seeds.example.com"])
                        .servers(["127.0.0.1:1"])
                        .timeout(300)
                        .build()
                        .unwrap(),
                )),
                discovery_refresh_timeout: 200,
                ..policy()
            },
            "DNS seed provider timeout 300 must be less or equal to the discovery refresh timeout 200",
        ),
        (
            ClientPolicy {
                seed_candidate_provider: Some(periodic()),
                discovery_execution_mode: tend,
                discovery_refresh_interval: 100,
                ..policy()
            },
            "Discovery refresh interval 100 must be greater or equal to the tend interval 250",
        ),
        (
            ClientPolicy {
                seed_candidate_provider: Some(periodic()),
                discovery_execution_mode: tend,
                discovery_tend_refresh_deadline: 0,
                ..policy()
            },
            "Invalid discovery tend refresh deadline: 0. Must be > 0 and <= tend interval / 2 (125)",
        ),
        (
            ClientPolicy {
                seed_candidate_provider: Some(periodic()),
                discovery_execution_mode: tend,
                discovery_tend_refresh_deadline: 126,
                ..policy()
            },
            "Invalid discovery tend refresh deadline: 126",
        ),
        (
            ClientPolicy {
                seed_candidate_provider: Some(no_deadline()),
                discovery_execution_mode: tend,
                ..policy()
            },
            "A seed candidate provider that needs periodic refresh must support a deadline in \
             discovery execution mode tend",
        ),
        (
            ClientPolicy {
                seed_candidate_provider: Some(Arc::new(
                    aerospike::discovery::dns::DnsSeedCandidateProvider::builder()
                        .names(["seeds.example.com"])
                        .servers(["127.0.0.1:1"])
                        .timeout(150)
                        .build()
                        .unwrap(),
                )),
                discovery_execution_mode: tend,
                discovery_tend_refresh_deadline: 100,
                ..policy()
            },
            "DNS seed provider timeout 150 must be less or equal to the discovery tend refresh deadline 100",
        ),
    ];
    for (p, expected) in cases {
        let err = expect_err(Client::new(&p, &vec![a.host()]).await);
        assert!(err.to_string().contains(expected), "{err} should contain {expected}");
    }
    // The checks apply only to a provider that needs periodic refresh.
    for mode in MODES {
        let p = ClientPolicy {
            seed_candidate_provider: Some(Scripted::new(vec![Ok(vec![])], false)),
            discovery_execution_mode: mode,
            discovery_refresh_interval: 100,
            discovery_refresh_timeout: 0,
            discovery_tend_refresh_deadline: 0,
            ..policy()
        };
        connect(&p, &[&a]).await.close().await.unwrap();
    }
    // Thread mode asks for no deadline support, and does not look at the
    // tend deadline.
    let p = ClientPolicy {
        seed_candidate_provider: Some(no_deadline()),
        discovery_tend_refresh_deadline: 0,
        ..policy()
    };
    connect(&p, &[&a]).await.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// Thread mode: the discovery task
// ---------------------------------------------------------------------------

// Construction waits for the first refresh for the refresh timeout and no
// longer. The client then starts on its static seeds, and the refresh is
// used when it returns.
#[aerospike_macro::test]
async fn a_slow_first_refresh_does_not_hold_construction_and_is_applied_later() {
    let a = FakeNode::start("BB9A").await;
    let b = Host::new("192.0.2.2", 3000);
    let mut scripted = Scripted::new(vec![Ok(vec![b.clone()])], true);
    Arc::get_mut(&mut scripted).unwrap().first_delay = Duration::from_millis(1200);
    let provider = scripted;
    let p = ClientPolicy {
        seed_candidate_provider: Some(provider.clone()),
        discovery_refresh_interval: 60_000,
        discovery_refresh_timeout: 200,
        ..policy()
    };
    let begin = tokio::time::Instant::now();
    let client = connect(&p, &[&a]).await;
    let elapsed = begin.elapsed();
    assert!(elapsed < Duration::from_millis(1000), "construction took {elapsed:?}");
    assert_eq!(client.seeds(), vec![a.host()]);
    assert_eq!(node_names(&client), vec!["BB9A"]);
    wait_for("the late first refresh", || client.seeds() == vec![a.host(), b.clone()]).await;
    assert_eq!(provider.calls(), 1);
    client.close().await.unwrap();
    assert_eq!(provider.closed.load(Ordering::SeqCst), 1);
}

#[aerospike_macro::test]
async fn a_slow_first_refresh_with_no_other_seed_fails_construction() {
    let mut scripted = Scripted::new(vec![Ok(vec![Host::new("192.0.2.2", 3000)])], true);
    Arc::get_mut(&mut scripted).unwrap().first_delay = Duration::from_millis(5000);
    let provider = scripted;
    let p = ClientPolicy {
        seed_candidate_provider: Some(provider.clone()),
        discovery_refresh_interval: 60_000,
        discovery_refresh_timeout: 200,
        ..policy()
    };
    let begin = tokio::time::Instant::now();
    let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
    let elapsed = begin.elapsed();
    assert!(matches!(err.kind(), ErrorKind::SeedDiscoveryFailed), "{err}");
    assert_eq!(err.result_code(), -27);
    assert!(
        err.to_string()
            .contains("First refresh did not complete within the discovery refresh timeout 200ms"),
        "{err}"
    );
    assert!(
        elapsed >= Duration::from_millis(200) && elapsed < Duration::from_millis(1000),
        "{elapsed:?}"
    );
    // The refresh in flight is not waited for: it is dropped, and the
    // provider closed.
    wait_for("provider close", || provider.closed.load(Ordering::SeqCst) == 1).await;
    assert_eq!(provider.calls(), 1);
}

// A client that could not be constructed closes its provider once, as a
// closed client does: the caller has no client to close it through. That
// holds for a provider that left no seed and for one whose seeds could not
// be connected to.
#[aerospike_macro::test]
async fn a_failed_construction_closes_the_provider_once() {
    // A port nothing listens on.
    let dead = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        Host::new("127.0.0.1", listener.local_addr().unwrap().port())
    };
    for mode in MODES {
        for periodic in [false, true] {
            let provider = Scripted::new(vec![Ok(vec![])], periodic);
            let p = ClientPolicy {
                seed_candidate_provider: Some(provider.clone()),
                discovery_execution_mode: mode,
                ..policy()
            };
            let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
            assert!(matches!(err.kind(), ErrorKind::SeedDiscoveryFailed), "{mode} {err}");
            wait_for("provider close", || provider.closed.load(Ordering::SeqCst) >= 1).await;

            let unreachable = Scripted::new(vec![Ok(vec![dead.clone()])], periodic);
            let p = ClientPolicy {
                seed_candidate_provider: Some(unreachable.clone()),
                discovery_execution_mode: mode,
                fail_if_not_connected: true,
                ..policy()
            };
            let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
            assert!(!matches!(err.kind(), ErrorKind::SeedDiscoveryFailed), "{mode} {err}");
            wait_for("provider close", || unreachable.closed.load(Ordering::SeqCst) >= 1).await;

            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(provider.closed.load(Ordering::SeqCst), 1, "{mode} periodic={periodic}");
            assert_eq!(unreachable.closed.load(Ordering::SeqCst), 1, "{mode} periodic={periodic}");
        }
    }
}

// The same holds for a construction that fails before anything is
// connected, on a policy that does not validate: the provider and the
// translator are closed once, before the error is returned.
#[aerospike_macro::test]
async fn a_policy_that_does_not_validate_closes_the_provider_and_the_translator_once() {
    for mode in MODES {
        for periodic in [false, true] {
            let provider = Scripted::new(vec![Ok(vec![])], periodic);
            let translator = recording();
            let p = ClientPolicy {
                seed_candidate_provider: Some(provider.clone()),
                address_translator: Some(translator.clone()),
                discovery_execution_mode: mode,
                max_conns_per_node: 0,
                ..policy()
            };
            let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
            assert!(err.to_string().contains("max_conns_per_node"), "{mode} {err}");
            assert_eq!(provider.calls.load(Ordering::SeqCst), 0, "{mode} periodic={periodic}");
            assert_eq!(provider.closed.load(Ordering::SeqCst), 1, "{mode} periodic={periodic}");
            assert_eq!(translator.closed.load(Ordering::SeqCst), 1, "{mode} periodic={periodic}");
        }
    }

    // Seed hosts that cannot be read are refused at the same point.
    let provider = Scripted::new(vec![Ok(vec![])], false);
    let translator = recording();
    let p = ClientPolicy {
        seed_candidate_provider: Some(provider.clone()),
        address_translator: Some(translator.clone()),
        ..policy()
    };
    expect_err(Client::new(&p, &"127.0.0.1:").await);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    assert_eq!(provider.closed.load(Ordering::SeqCst), 1);
    assert_eq!(translator.closed.load(Ordering::SeqCst), 1);
}

// A client with no active node asks for a refresh at once instead of
// waiting out the refresh interval, and reaches the cluster through the
// seed it brings. One such request is made per refresh interval. In tend
// mode none is: the provider is next called when the interval is up.
#[aerospike_macro::test]
async fn a_tend_with_no_active_node_asks_for_an_urgent_refresh() {
    let a = FakeNode::start("BB9A").await;
    let dead = Host::new("127.0.0.1", 1);
    for mode in MODES {
        let provider = Scripted::new(vec![Ok(vec![dead.clone()]), Ok(vec![a.host()])], true);
        let p = ClientPolicy {
            seed_candidate_provider: Some(provider.clone()),
            discovery_execution_mode: mode,
            discovery_merge_policy: SeedMergePolicy::Replace,
            discovery_refresh_interval: 60_000,
            ..policy()
        };
        let client = Client::new(&p, &Vec::<Host>::new()).await.expect("a client with no node");
        assert!(client.nodes().is_empty());
        if mode == DiscoveryExecutionMode::Tend {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            assert_eq!(provider.calls(), 1, "no urgent refresh in tend mode");
            assert!(client.nodes().is_empty());
        } else {
            wait_for("the urgent refresh", || provider.calls() == 2).await;
            wait_for("the node behind the new seed", || node_names(&client) == vec!["BB9A"]).await;
            assert_eq!(client.seeds(), vec![a.host()]);
            assert_eq!(provider.calls(), 2, "one urgent refresh per refresh interval");
        }
        client.close().await.unwrap();
        wait_for("provider close", || provider.closed.load(Ordering::SeqCst) == 1).await;
    }
}

// A slow provider holds no tend in thread mode: the tends go on at their
// own pace while a refresh is in flight, and close waits for that refresh.
#[aerospike_macro::test]
async fn a_slow_refresh_holds_no_tend_and_close_waits_for_it() {
    let a = FakeNode::start("BB9A").await;
    let b = Host::new("192.0.2.2", 3000);
    let mut scripted = Scripted::new(vec![Ok(vec![]), Ok(vec![b.clone()])], true);
    Arc::get_mut(&mut scripted).unwrap().delay = Duration::from_millis(1500);
    Arc::get_mut(&mut scripted).unwrap().first_delay = Duration::from_millis(1);
    let provider = scripted;
    let p = ClientPolicy {
        seed_candidate_provider: Some(provider.clone()),
        discovery_refresh_interval: 250,
        discovery_refresh_timeout: 5000,
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    wait_for("the second refresh to start", || provider.calls() == 2).await;
    // The node keeps being tended while the refresh sleeps.
    let tended = a.requests().len();
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(provider.calls(), 2, "the refresh is still in flight");
    assert!(a.requests().len() >= tended + 2, "tends went on: {} then {}", tended, a.requests().len());

    client.close().await.unwrap();
    assert_eq!(provider.closed.load(Ordering::SeqCst), 1, "closed when close returns");
    assert_eq!(*provider.last.lock().unwrap().as_ref().unwrap().as_ref().unwrap(), vec![b]);
}

// ---------------------------------------------------------------------------
// Address translation
// ---------------------------------------------------------------------------

#[aerospike_macro::test]
async fn strict_miss_drops_the_missed_peer_and_pass_through_keeps_it() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    let c = FakeNode::start("BB9C").await;
    b.claims_no_partitions();
    c.claims_no_partitions();
    a.peers(&format!(
        "[[BB9B,,[10.0.0.2:{}]],[BB9C,,[localhost:{}]]]",
        b.port(),
        c.port()
    ));
    for (on_miss, expected) in [
        (TranslationMissMode::Strict, vec!["BB9A", "BB9B"]),
        (TranslationMissMode::PassThrough, vec!["BB9A", "BB9B", "BB9C"]),
    ] {
        let p = ClientPolicy {
            // The seed's own address is mapped too: a strict seed needs it.
            ip_map: Some(HashMap::from([
                ("10.0.0.2".to_string(), "127.0.0.1".to_string()),
                ("127.0.0.1".to_string(), "127.0.0.1".to_string()),
            ])),
            translation_on_miss: on_miss,
            ..policy()
        };
        let client = connect(&p, &[&a]).await;
        assert_eq!(node_names(&client), expected, "{on_miss:?}");
        client.close().await.unwrap();
    }
}

#[aerospike_macro::test]
async fn port_map_translates_by_endpoint_and_by_node_name() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    let c = FakeNode::start("BB9C").await;
    b.claims_no_partitions();
    c.claims_no_partitions();
    a.peers("[[BB9B,,[10.0.0.2:3000]],[BB9C,,[10.0.0.3:3000]]]");
    let translator = PortMapAddressTranslator::new([
        ("BB9A".to_string(), format!("127.0.0.1:{}", a.port())),
        ("10.0.0.2:3000".to_string(), format!("127.0.0.1:{}", b.port())),
        ("BB9C".to_string(), format!("127.0.0.1:{}", c.port())),
    ])
    .unwrap();
    let p = ClientPolicy {
        address_translator: Some(Arc::new(translator)),
        translation_on_miss: TranslationMissMode::Strict,
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B", "BB9C"]);
    client.close().await.unwrap();
}

/// A strict policy whose port map knows the given nodes, each at its own
/// address.
fn strict_for(mapped: &[&FakeNode]) -> ClientPolicy {
    let table = mapped.iter().map(|node| {
        let address = format!("127.0.0.1:{}", node.port());
        (address.clone(), address)
    });
    ClientPolicy {
        address_translator: Some(Arc::new(PortMapAddressTranslator::new(table).unwrap())),
        translation_on_miss: TranslationMissMode::Strict,
        ..policy()
    }
}

// Under a strict miss mode a seed is a node like any other: one whose own
// advertised address has no mapping is not used, and the next seed is tried.
// The seed used to be taken on the address it was configured with, so a
// client that was told to refuse unmapped nodes was connected to one.
#[aerospike_macro::test]
async fn a_strict_seed_with_no_mapping_for_its_own_address_is_not_used() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;

    let client = connect(&strict_for(&[&b]), &[&a, &b]).await;
    assert_eq!(node_names(&client), vec!["BB9B"]);
    assert!(a.received("service-clear-std"), "the seed is asked for its own address");
    client.close().await.unwrap();

    // Pass-through keeps the seed, and does not ask it.
    let c = FakeNode::start("BB9C").await;
    let p = ClientPolicy { translation_on_miss: TranslationMissMode::PassThrough, ..strict_for(&[&b]) };
    let client = connect(&p, &[&c]).await;
    assert_eq!(node_names(&client), vec!["BB9C"]);
    assert!(!c.received("service-clear-std"));
    client.close().await.unwrap();
}

// With no seed left the client is not made, and the error is the miss
// itself: its code, the node, the address, the list and the translator.
#[aerospike_macro::test]
async fn a_strict_miss_on_every_seed_fails_construction_with_the_miss() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    let p = ClientPolicy { fail_if_not_connected: true, ..strict_for(&[&b]) };

    let err = expect_err(Client::new(&p, &vec![a.host()]).await);
    assert!(matches!(err.kind(), ErrorKind::TranslationMiss), "{err}");
    assert_eq!(err.result_code(), -25);
    let text = err.to_string();
    assert!(
        text.contains(&format!(
            "Address translator port-map has no mapping for node BB9A advertised address \
             127.0.0.1:{} in the standard list",
            a.port()
        )),
        "{text}"
    );

    // The same for a seed that load-balancer detection looks at: the
    // IPv4-mapped form reaches the listener and is not loopback to the check.
    let lb = Host::new("::ffff:127.0.0.1", a.port());
    let err = expect_err(Client::new(&p, &vec![lb]).await);
    assert!(matches!(err.kind(), ErrorKind::TranslationMiss), "{err}");
    assert_eq!(err.result_code(), -25);
}

// A seed that advertises several addresses is used when one of them has a
// mapping: the others are left out, as a peer's are.
#[aerospike_macro::test]
async fn a_strict_seed_with_one_mapped_address_is_used() {
    let a = FakeNode::start("BB9A").await;
    a.set("service-clear-std", &format!("10.9.9.9:3000;127.0.0.1:{}", a.port()));
    let p = ClientPolicy { fail_if_not_connected: true, ..strict_for(&[&a]) };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn static_map_collision_in_one_reply_creates_neither() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    a.peers(&format!(
        "[[BB9B,,[10.0.0.2:{0}]],[BB9C,,[10.0.0.3:{0}]]]",
        b.port()
    ));
    let p = ClientPolicy {
        ip_map: Some(HashMap::from([
            ("10.0.0.2".to_string(), "127.0.0.1".to_string()),
            ("10.0.0.3".to_string(), "127.0.0.1".to_string()),
        ])),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert_eq!(b.accepted(), 0, "neither colliding peer is connected");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn distinct_ports_on_a_shared_host_create_every_peer() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    let c = FakeNode::start("BB9C").await;
    b.claims_no_partitions();
    c.claims_no_partitions();
    a.peers(&format!(
        "[[BB9B,,[10.0.0.2:{}]],[BB9C,,[10.0.0.3:{}]]]",
        b.port(),
        c.port()
    ));
    let p = ClientPolicy {
        ip_map: Some(HashMap::from([
            ("10.0.0.2".to_string(), "127.0.0.1".to_string()),
            ("10.0.0.3".to_string(), "127.0.0.1".to_string()),
        ])),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B", "BB9C"]);
    client.close().await.unwrap();
}

/// The host each node of `client` is connected at, by node name.
fn node_hosts(client: &Client) -> HashMap<String, Host> {
    client.nodes().iter().map(|n| (n.name().to_string(), n.host())).collect()
}

fn pass_through() -> ClientPolicy {
    ClientPolicy {
        address_translator: Some(Arc::new(PassThroughAddressTranslator)),
        ..policy()
    }
}

#[aerospike_macro::test]
async fn an_address_answering_as_a_listed_peer_is_skipped_and_the_listed_peer_joins() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    // Two names, one node behind them. N's only address answers as B, a
    // peer of the same reply: N becomes no node and B joins, in either
    // order of the reply.
    for peers in [
        format!("[[BB9B,,[127.0.0.1:{0}]],[BB9N,,[0.0.0.0:{0}]]]", b.port()),
        format!("[[BB9N,,[0.0.0.0:{0}]],[BB9B,,[127.0.0.1:{0}]]]", b.port()),
    ] {
        a.peers(&peers);
        let client = connect(&pass_through(), &[&a]).await;
        assert_eq!(node_names(&client), vec!["BB9A", "BB9B"], "{peers}");
        client.close().await.unwrap();
    }
}

#[aerospike_macro::test]
async fn a_peer_sharing_one_address_joins_on_its_own_address() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    let c = FakeNode::start("BB9C").await;
    c.claims_no_partitions();
    // C's first address is B's only one. That address is used by neither:
    // B has no address left and becomes no node, C joins on its own.
    a.peers(&format!(
        "[[BB9B,,[127.0.0.1:{0}]],[BB9C,,[127.0.0.1:{0},127.0.0.1:{1}]]]",
        b.port(),
        c.port()
    ));
    let client = connect(&pass_through(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9C"]);
    assert_eq!(node_hosts(&client)["BB9C"], c.host());
    assert_eq!(b.accepted(), 0, "a shared address is never connected");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn hostnames_differing_only_in_case_are_one_address() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    // One address spelled in two cases is one address: both peers have no
    // other, so neither becomes a node and the address is never connected.
    a.peers(&format!("[[BB9N,,[LocalHost:{0}]],[BB9B,,[localhost:{0}]]]", b.port()));
    let client = connect(&pass_through(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert_eq!(b.accepted(), 0, "a shared address is never connected");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn a_peer_whose_address_is_another_nodes_socket_stops_there() {
    let a = FakeNode::start("BB9A").await;
    let l = FakeNode::start("BB9L").await;
    let p = FakeNode::start("BB9P").await;
    l.claims_no_partitions();
    // P's first address is L's socket under another spelling, as two names
    // behind one load balancer are. P stops there: its second address is
    // not tried, and L is kept.
    a.peers(&format!(
        "[[BB9L,,[127.0.0.1:{0}]],[BB9P,,[localhost:{0},127.0.0.1:{1}]]]",
        l.port(),
        p.port()
    ));
    let client = connect(&pass_through(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9L"]);
    assert_eq!(p.accepted(), 0, "the addresses after the collision are not tried");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn an_address_answering_as_a_known_node_on_another_socket_is_skipped() {
    let a = FakeNode::start("BB9A").await;
    let l = FakeNode::start("BB9L").await;
    let alias = FakeNode::start("BB9L").await;
    let p = FakeNode::start("BB9P").await;
    l.claims_no_partitions();
    p.claims_no_partitions();
    // P's first address answers as L, on a socket that is not L's. Only
    // that address is skipped: P joins on its second one and L is kept.
    a.peers(&format!(
        "[[BB9L,,[127.0.0.1:{0}]],[BB9P,,[127.0.0.1:{1},127.0.0.1:{2}]]]",
        l.port(),
        alias.port(),
        p.port()
    ));
    let client = connect(&pass_through(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9L", "BB9P"]);
    let hosts = node_hosts(&client);
    assert_eq!(hosts["BB9L"], l.host());
    assert_eq!(hosts["BB9P"], p.host());
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn pass_through_peer_on_an_unadvertised_node_is_created_under_its_name() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    a.peers(&format!("[[BB9N,,[localhost:{}]]]", b.port()));
    let p = ClientPolicy {
        address_translator: Some(Arc::new(PassThroughAddressTranslator)),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn a_newcomer_colliding_with_a_live_node_is_refused_on_tend() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    a.peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    b.peers(&format!("[[BB9A,,[127.0.0.1:{}]]]", a.port()));
    let p = ClientPolicy {
        address_translator: Some(Arc::new(PassThroughAddressTranslator)),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    let accepted = b.accepted();

    // A later reply names a newcomer at B's address. B is live, so the
    // newcomer never becomes a node and B stays.
    a.change_peers(
        &format!("[[BB9B,,[127.0.0.1:{0}]],[BB9P,,[127.0.0.1:{0}]]]", b.port()),
        6,
    );
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    assert!(client.nodes().iter().all(|n| n.is_active()));
    assert_eq!(b.accepted(), accepted, "the collision is found before connecting");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn translator_is_told_about_node_additions_and_address_changes() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    let translator = recording();
    let p = ClientPolicy {
        address_translator: Some(translator.clone()),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    // The view established at construction is not a change.
    assert!(translator.changes.lock().unwrap().is_empty());

    a.change_peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()), 6);
    wait_for("node B added", || node_names(&client) == vec!["BB9A", "BB9B"]).await;
    wait_for("first view change", || !translator.changes.lock().unwrap().is_empty()).await;
    assert_eq!(translator.changes.lock().unwrap().clone(), vec![1]);

    // The same node advertised at another address is a change too.
    a.change_peers(&format!("[[BB9B,,[0.0.0.0:{}]]]", b.port()), 7);
    wait_for("second view change", || translator.changes.lock().unwrap().len() == 2).await;
    assert_eq!(translator.changes.lock().unwrap().clone(), vec![1, 2]);
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    client.close().await.unwrap();
}

fn recording() -> Arc<Recording> {
    Arc::new(Recording {
        inner: PassThroughAddressTranslator,
        changes: Mutex::new(Vec::new()),
        closed: AtomicUsize::new(0),
    })
}

// A translator is closed once when its client is: `close` returns after it,
// a second `close` does not repeat it, and a client that was never closed
// has not closed it.
#[aerospike_macro::test]
async fn a_closed_client_closes_its_translator_once() {
    let a = FakeNode::start("BB9A").await;
    let translator = recording();
    let p = ClientPolicy {
        address_translator: Some(translator.clone()),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(translator.closed.load(Ordering::SeqCst), 0);
    client.close().await.unwrap();
    assert_eq!(translator.closed.load(Ordering::SeqCst), 1, "closed when close returns");
    client.close().await.unwrap();
    assert_eq!(translator.closed.load(Ordering::SeqCst), 1);
}

// A client that could not be constructed closes its translator once, before
// the error is returned: the caller has no client to close it through. That
// holds when the seed provider left no seed and when no seed answered.
#[aerospike_macro::test]
async fn a_failed_construction_closes_the_translator_once() {
    let translator = recording();
    let p = ClientPolicy {
        address_translator: Some(translator.clone()),
        seed_candidate_provider: Some(Scripted::new(vec![Ok(vec![])], false)),
        ..policy()
    };
    let err = expect_err(Client::new(&p, &Vec::<Host>::new()).await);
    assert!(matches!(err.kind(), ErrorKind::SeedDiscoveryFailed), "{err}");
    assert_eq!(translator.closed.load(Ordering::SeqCst), 1);

    let dead = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        Host::new("127.0.0.1", listener.local_addr().unwrap().port())
    };
    let translator = recording();
    let p = ClientPolicy {
        address_translator: Some(translator.clone()),
        fail_if_not_connected: true,
        ..policy()
    };
    expect_err(Client::new(&p, &vec![dead]).await);
    assert_eq!(translator.closed.load(Ordering::SeqCst), 1);
}

/// A translator that panics for one node, and whenever it is told of a view
/// change or closed.
struct Faulty {
    victim: &'static str,
    asked: AtomicUsize,
}

impl AddressTranslator for Faulty {
    fn translate(&self, advertised: &Endpoint) -> Option<Host> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        assert!(advertised.node_name != self.victim, "no table for {}", self.victim);
        None
    }
    fn on_cluster_view_changed(&self, view_change: u32) {
        panic!("view change {view_change} not expected");
    }
    fn close(&self) {
        panic!("nothing to close");
    }
}

// A translator that panics costs the client the address it was asked about
// and nothing else: the node is not connected, the other nodes of the same
// reply join, the tend goes on, and `close` succeeds. A panic in the view
// change notice or in `close` is no more than a warning.
#[aerospike_macro::test]
async fn a_translator_that_panics_costs_one_address_and_not_the_tend() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    let c = FakeNode::start("BB9C").await;
    b.claims_no_partitions();
    c.claims_no_partitions();
    let translator = Arc::new(Faulty { victim: "BB9B", asked: AtomicUsize::new(0) });
    let p = ClientPolicy {
        address_translator: Some(translator.clone()),
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);

    a.change_peers(
        &format!("[[BB9B,,[127.0.0.1:{}]],[BB9C,,[127.0.0.1:{}]]]", b.port(), c.port()),
        6,
    );
    wait_for("node C added", || node_names(&client) == vec!["BB9A", "BB9C"]).await;
    // The tend is still running: it reads a later peers list too.
    a.change_peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()), 7);
    wait_for("node C removed", || node_names(&client) == vec!["BB9A"]).await;
    assert_eq!(b.accepted(), 0, "the address the translator panicked for was connected");
    client.close().await.expect("close");

    // A seed whose own address the translator panics for is a failed
    // construction with an error, not a panic in the caller. The seed is
    // one that is asked for its own addresses: the IPv4-mapped form reaches
    // the listener and is not loopback to the load balancer check.
    let translator = Arc::new(Faulty { victim: "BB9A", asked: AtomicUsize::new(0) });
    let p = ClientPolicy {
        address_translator: Some(translator.clone()),
        fail_if_not_connected: true,
        ..policy()
    };
    let seed = Host::new("::ffff:127.0.0.1", a.port());
    let err = expect_err(Client::new(&p, &vec![seed]).await);
    assert!(translator.asked.load(Ordering::SeqCst) > 0);
    let text = err.to_string();
    assert!(text.contains("panicked") && text.contains("no table for BB9A"), "{text}");
}

/// A provider whose first refresh panics, and whose close does.
struct Unsteady {
    calls: AtomicUsize,
    later: Vec<Host>,
}

#[async_trait::async_trait]
impl SeedCandidateProvider for Unsteady {
    async fn refresh_seed_candidates(&self, _ctx: &SeedCandidateContext) -> Result<Vec<Host>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(call > 0, "registry answer could not be read");
        Ok(self.later.clone())
    }
    fn needs_periodic_refresh(&self) -> bool {
        true
    }
    fn supports_deadline(&self) -> bool {
        true
    }
    async fn close(&self) -> Result<()> {
        panic!("nothing to close");
    }
}

// A seed provider that panics has failed that refresh and no more: the
// client is constructed on its configured seed, the next refresh is made
// and used, and `close` succeeds though the provider's close panics.
#[aerospike_macro::test]
async fn a_provider_that_panics_fails_one_refresh_and_not_discovery() {
    let a = FakeNode::start("BB9A").await;
    let later = Host::new("192.0.2.9", 3000);
    for mode in MODES {
        let provider = Arc::new(Unsteady { calls: AtomicUsize::new(0), later: vec![later.clone()] });
        let p = ClientPolicy {
            seed_candidate_provider: Some(provider.clone()),
            discovery_execution_mode: mode,
            discovery_refresh_interval: 250,
            discovery_tend_refresh_deadline: 100,
            ..policy()
        };
        let client = connect(&p, &[&a]).await;
        assert_eq!(node_names(&client), vec!["BB9A"], "{mode}");
        wait_for("the refresh after the panic", || client.seeds().contains(&later)).await;
        client.close().await.expect("close");
    }
}

// A peer whose listener never answers is retried off the tend: another peer
// advertised meanwhile joins without waiting out the stuck attempt's timeout.
#[aerospike_macro::test]
async fn a_peer_that_never_answers_does_not_hold_back_another_peer() {
    let a = FakeNode::start("BB9A").await;
    let stuck = StuckListener::start().await;
    a.peers(&format!("[[BB9S,,[127.0.0.1:{}]]]", stuck.port()));
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    // The first attempt ran in the tend and failed; a second connection means
    // the peer is now being retried in the background.
    wait_for("the stuck peer retried", || stuck.accepted() >= 2).await;

    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    let since = std::time::Instant::now();
    a.change_peers(
        &format!(
            "[[BB9S,,[127.0.0.1:{}]],[BB9B,,[127.0.0.1:{}]]]",
            stuck.port(),
            b.port()
        ),
        6,
    );
    wait_for("node B added", || {
        node_names(&client) == vec!["BB9A", "BB9B"]
    })
    .await;
    let waited = since.elapsed();
    assert!(
        waited < Duration::from_millis(1000),
        "B waited {waited:?}, the stuck peer's timeout, to join"
    );
    client.close().await.unwrap();
}

// Once a node answers at a pending peer's address, the background attempt
// that reaches it wakes the tend and the node joins without waiting for the
// next tend interval or for the attempts still stuck.
#[aerospike_macro::test]
async fn a_pending_peer_joins_once_its_address_answers() {
    let a = FakeNode::start("BB9A").await;
    let stuck = StuckListener::start().await;
    let port = stuck.port();
    a.peers(&format!("[[BB9S,,[127.0.0.1:{port}]]]"));
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    wait_for("the stuck peer retried", || stuck.accepted() >= 2).await;

    stuck.stop().await;
    let s = FakeNode::start_at("BB9S", port).await;
    s.claims_no_partitions();
    let since = std::time::Instant::now();
    wait_for("node S added", || {
        node_names(&client) == vec!["BB9A", "BB9S"]
    })
    .await;
    let waited = since.elapsed();
    assert!(
        waited < Duration::from_millis(1000),
        "S waited {waited:?} to join after its address answered"
    );
    client.close().await.unwrap();
}

// A node that keeps failing on the address it was pinned to, while the name
// its peers advertise for it also resolves to an address that answers, is
// validated afresh through that name and moves to the address that answers.
#[aerospike_macro::test]
async fn a_failing_node_moves_to_another_address_of_its_name() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    if !b.also_listen("::1").await {
        eprintln!("skipped: no IPv6 loopback to give the name a second address");
        return;
    }
    a.peers(&format!("[[BB9B,,[localhost:{}]]]", b.port()));
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    let node_b = || client.nodes().into_iter().find(|n| n.name() == "BB9B");
    let pinned = node_b().unwrap().host();
    assert_eq!(pinned.port, b.port());

    // Cut the address the node is pinned to; the other keeps answering.
    b.cut(&pinned.name);
    wait_for("node B moved to the other address", || {
        node_b().is_some_and(|n| n.is_active() && n.host().name != pinned.name)
    })
    .await;
    let moved = node_b().unwrap();
    assert_eq!(moved.host().port, b.port());
    // The cut address dropped its connections, so requests that arrive now
    // come over the other address: the node is tended where it moved.
    let requests_at_move = b.requests().len();
    wait_for("node B tended at its new address", || {
        b.requests().len() > requests_at_move && node_b().is_some_and(|n| n.failures() == 0)
    })
    .await;
    client.close().await.unwrap();
}

// The move is bounded: not before three tends have failed, the node at the
// new address is the same node, and it takes the old one's place in the same
// tend, so the client never holds two nodes of one name.
#[aerospike_macro::test]
async fn a_move_waits_three_tends_and_leaves_one_node_per_name() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    if !b.also_listen("::1").await {
        eprintln!("skipped: no IPv6 loopback to give the name a second address");
        return;
    }
    a.peers(&format!("[[BB9B,,[localhost:{}]]]", b.port()));
    let policy = policy();
    let client = connect(&policy, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    let named_b = || client.nodes().into_iter().filter(|n| n.name() == "BB9B").collect::<Vec<_>>();
    let old = named_b().remove(0);
    let pinned = old.host();

    b.cut(&pinned.name);
    let cut_at = tokio::time::Instant::now();
    let deadline = cut_at + Duration::from_secs(8);
    let mut most = 0;
    loop {
        let now = named_b();
        most = most.max(now.len());
        if now.len() == 1 && now[0].host().name != pinned.name && now[0].is_active() {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node B never moved");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let took = cut_at.elapsed();

    assert_eq!(most, 1, "two nodes of one name were held at once");
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    assert!(!old.is_active(), "the node at the old address was removed with the move");
    // Three failed tends are at least two tend intervals apart.
    let tend = Duration::from_millis(u64::from(policy.tend_interval));
    assert!(took >= tend * 2 - Duration::from_millis(60), "moved after {took:?}, before three tends failed");
    client.close().await.unwrap();
}

// A node no peer names moves too: the move is the node's own hostname's
// doing, not a peer list's. Here the only node of the cluster.
#[aerospike_macro::test]
async fn a_lone_node_moves_to_another_address_of_its_name() {
    let a = FakeNode::start("BB9A").await;
    if !a.also_listen("::1").await {
        eprintln!("skipped: no IPv6 loopback to give the name a second address");
        return;
    }
    let client = Client::new(&policy(), &vec![Host::new("localhost", a.port())])
        .await
        .expect("client connects");
    let node = || client.nodes().into_iter().find(|n| n.name() == "BB9A");
    let pinned = node().unwrap().host();

    a.cut(&pinned.name);
    wait_for("the lone node moved to the other address", || {
        node().is_some_and(|n| n.is_active() && n.host().name != pinned.name && n.failures() == 0)
    })
    .await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    client.close().await.unwrap();
}

// An address of the name that answers as another node is not the node: no
// move, and the other node does not join under this one's name.
#[aerospike_macro::test]
async fn a_node_does_not_move_to_an_address_that_answers_as_another_node() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    b.claims_no_partitions();
    let Some(stranger) = FakeNode::start_on("BB9X", "::1", b.port()).await else {
        eprintln!("skipped: no IPv6 loopback to give the name a second address");
        return;
    };
    stranger.claims_no_partitions();
    a.peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    let node_b = client.nodes().into_iter().find(|n| n.name() == "BB9B").unwrap();
    // The name the node would move along: `localhost` is 127.0.0.1 and ::1.
    node_b.cache_hostname("localhost".to_string());

    b.cut("127.0.0.1");
    wait_for("the other address was asked who it is", || stranger.received("node")).await;
    tokio::time::sleep(Duration::from_millis(600)).await;

    let names = node_names(&client);
    assert!(!names.contains(&"BB9X".to_string()), "{names:?}");
    assert!(
        client.nodes().iter().all(|n| n.host().name != "::1"),
        "no node sits on the address that answered as another node"
    );
    // The node was not given up for the stranger either: a stranger that
    // took its place would be gone again by now, and the node with it.
    assert!(
        client.nodes().iter().any(|n| Arc::ptr_eq(n, &node_b)),
        "the failing node is still the node of its name: {names:?}"
    );
    client.close().await.unwrap();
}

// A name with several addresses, the first of which nothing listens on: the
// refused connect starts the next address at once, and the node is validated
// where it answers. Both orders, since which address the resolver lists
// first is the platform's choice.
#[aerospike_macro::test]
async fn a_name_whose_first_address_is_dead_validates_on_the_next() {
    for ip in ["127.0.0.1", "::1"] {
        let Some(a) = FakeNode::start_on("BB9A", ip, 0).await else {
            eprintln!("skipped {ip}: it cannot be bound here");
            continue;
        };
        let started = tokio::time::Instant::now();
        let client = Client::new(&policy(), &vec![Host::new("localhost", a.port())])
            .await
            .unwrap_or_else(|e| panic!("{}", format!("only {ip} answers: {e}")));
        let took = started.elapsed();

        assert_eq!(node_names(&client), vec!["BB9A"]);
        assert_eq!(client.nodes()[0].host().name, ip);
        assert!(took < Duration::from_millis(900), "{ip}: {took:?}, a connect timeout is 1 s");
        client.close().await.unwrap();
    }
}

/// Whether `localhost` is a name with several addresses here: the cases
/// about such a name have nothing to show on a host where it has one.
async fn localhost_has_several_addresses() -> bool {
    let count = tokio::net::lookup_host("localhost:3000").await.map_or(0, Iterator::count);
    if count < 2 {
        eprintln!("skipped: localhost has {count} address here");
    }
    count > 1
}

// A node reached through a name with several addresses is validated on the
// connection that completed first: it is not closed and opened again, so
// the node sees as many connections as one reached by its address does.
#[aerospike_macro::test]
async fn a_name_with_several_addresses_costs_no_second_connect() {
    if !localhost_has_several_addresses().await {
        return;
    }
    let by_address = FakeNode::start("BB9A").await;
    let client = connect(&policy(), &[&by_address]).await;
    client.close().await.unwrap();

    let by_name = FakeNode::start("BB9B").await;
    let client = Client::new(&policy(), &vec![Host::new("localhost", by_name.port())])
        .await
        .expect("the name connects");
    assert_eq!(node_names(&client), vec!["BB9B"]);
    client.close().await.unwrap();

    assert_eq!(by_name.accepted(), by_address.accepted());
}

// A peer behind a name with several addresses that takes the connection and
// then says nothing holds the tend for the tend interval and no longer: the
// whole validation ends by it, not the connects alone.
#[aerospike_macro::test]
async fn a_peer_that_connects_and_stalls_holds_the_tend_for_one_interval() {
    if !localhost_has_several_addresses().await {
        return;
    }
    let a = FakeNode::start("BB9A").await;
    let stuck = StuckListener::start().await;
    let client = Client::new_untended(&policy(), &[a.host()]).expect("the policy validates");
    client.tend_once().await.expect("the tend returns");
    assert_eq!(node_names(&client), vec!["BB9A"]);

    a.change_peers(&format!("[[BB9B,,[localhost:{}]]]", stuck.port()), 6);
    let started = tokio::time::Instant::now();
    client.tend_once().await.expect("the tend returns");
    let took = started.elapsed();
    assert!(stuck.accepted() > 0, "the peer was connected");
    assert_eq!(node_names(&client), vec!["BB9A"]);
    // The tend interval is 250 ms and the timeout of the login and the info
    // request 1 s.
    assert!(took < Duration::from_millis(600), "{took:?}");
    client.close().await.unwrap();
}

// A seed that takes the connection and never answers the TLS hello fails
// the client within the connect timeout: the handshake does not wait for
// good.
#[cfg(feature = "tls")]
#[aerospike_macro::test]
async fn a_tls_handshake_that_is_never_answered_ends_at_the_connect_timeout() {
    let stuck = StuckListener::start().await;
    let tls = tokio_rustls::rustls::ClientConfig::builder()
        .with_root_certificates(tokio_rustls::rustls::RootCertStore::empty())
        .with_no_client_auth();
    let policy = ClientPolicy {
        fail_if_not_connected: true,
        connect_timeout: 300,
        tls_policy: Some(aerospike::TlsPolicy::new(tls)),
        ..policy()
    };
    let seed = Host::new_tls("127.0.0.1", "localhost", stuck.port());

    let started = tokio::time::Instant::now();
    let made = tokio::time::timeout(Duration::from_secs(5), Client::new(&policy, &vec![seed]))
        .await
        .expect("the client does not wait for the handshake for good");
    let took = started.elapsed();
    assert!(stuck.accepted() > 0, "the seed was connected");
    let err = expect_err(made);
    assert!(err.to_string().contains("TLS handshake"), "{err}");
    assert!(took < Duration::from_secs(2), "{took:?}");
}

// The same holds for a peer listed by one address: the tend interval bounds
// its validation too.
#[aerospike_macro::test]
async fn a_peer_at_one_address_that_connects_and_stalls_holds_the_tend_for_one_interval() {
    let a = FakeNode::start("BB9A").await;
    let stuck = StuckListener::start().await;
    let client = Client::new_untended(&policy(), &[a.host()]).expect("the policy validates");
    client.tend_once().await.expect("the tend returns");
    assert_eq!(node_names(&client), vec!["BB9A"]);

    a.change_peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", stuck.port()), 6);
    let started = tokio::time::Instant::now();
    client.tend_once().await.expect("the tend returns");
    let took = started.elapsed();
    assert!(stuck.accepted() > 0, "the peer was connected");
    assert_eq!(node_names(&client), vec!["BB9A"]);
    // The tend interval is 250 ms and the timeout of the login and the info
    // request 1 s.
    assert!(took < Duration::from_millis(600), "{took:?}");
    client.close().await.unwrap();
}

// A peer that answers, but more slowly than the tend interval allows, fails
// its validation in the tend and joins through a retry off the tend, which
// has the login timeout.
#[aerospike_macro::test]
async fn a_peer_slower_than_the_tend_interval_joins_off_the_tend() {
    let a = FakeNode::start("BB9A").await;
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);

    let b = FakeNode::start("BB9B").await;
    // Over the tend interval of 250 ms, within the login timeout of 1 s.
    b.claims_no_partitions().answers_after(Duration::from_millis(400));
    a.change_peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()), 6);
    wait_for("node B added", || {
        node_names(&client) == vec!["BB9A", "BB9B"]
    })
    .await;
    client.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// Alternate addresses
// ---------------------------------------------------------------------------

// A seed with no alternate address that names peers in its standard list
// would leave a seed-only cluster that looks healthy: refused.
#[aerospike_macro::test]
async fn a_seed_without_an_alternate_address_fails_construction_when_it_has_peers() {
    let a = FakeNode::start("BB9A").await;
    a.peers("[[BB9B,,[127.0.0.1:1]]]");
    let p = ClientPolicy {
        use_services_alternate: true,
        fail_if_not_connected: true,
        ..policy()
    };
    let err = expect_err(Client::new(&p, &vec![a.host()]).await);
    assert!(matches!(err.kind(), ErrorKind::AlternateAddressMissing), "{err}");
    assert_eq!(err.result_code(), -28, "{err}");
    let msg = err.to_string();
    for part in ["BB9A", "use_services_alternate", "alternate-access-address", "set use_services_alternate to false"] {
        assert!(msg.contains(part), "{msg} should contain {part}");
    }
    assert!(a.received("service-clear-alt"));
    assert!(a.received("peers-clear-std"));
    assert!(!a.received("service-clear-std"));

    // Without fail_if_not_connected the client starts with no node.
    let p = ClientPolicy {
        use_services_alternate: true,
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert!(client.nodes().is_empty());
    client.close().await.unwrap();
}

// A lone node with no alternate address loses nothing: the client reaches
// it by its seed address and re-seeds when it is gone. It is connected, and
// a peer that appears later with an alternate address is still added.
#[aerospike_macro::test]
async fn a_lone_seed_without_an_alternate_address_is_connected() {
    let a = FakeNode::start("BB9A").await;
    let p = ClientPolicy {
        use_services_alternate: true,
        fail_if_not_connected: true,
        ..policy()
    };
    let client = Client::new(&p, &vec![a.host()]).await.expect("a lone node connects");
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert!(a.received("service-clear-alt"));
    assert!(a.received("peers-clear-std"));

    let b = FakeNode::start("BB9B").await;
    b.with_alternate().claims_no_partitions();
    a.peers_alt(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    a.change_peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()), 6);
    wait_for("the new peer", || node_names(&client) == ["BB9A", "BB9B"]).await;
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn a_seed_with_an_alternate_address_passes_and_the_flag_off_sends_no_service_command() {
    let a = FakeNode::start("BB9A").await;
    a.with_alternate();
    let p = ClientPolicy {
        use_services_alternate: true,
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    client.close().await.unwrap();

    let b = FakeNode::start("BB9B").await;
    let client = connect(&policy(), &[&b]).await;
    assert_eq!(node_names(&client), vec!["BB9B"]);
    // A loopback seed is never a load balancer, so no service command at all.
    assert!(!b.received("service-clear-std"));
    assert!(!b.received("service-clear-alt"));
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn a_peer_omitted_from_the_alternate_list_is_not_added() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    a.with_alternate();
    b.with_alternate().claims_no_partitions();
    a.peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    a.peers_alt("[]");
    let p = ClientPolicy {
        use_services_alternate: true,
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert_eq!(b.accepted(), 0);
    assert!(a.received("peers-clear-std"));
    assert!(a.received("peers-clear-alt"));
    client.close().await.unwrap();

    // Listed in the alternate list with no hosts: the same.
    a.peers_alt("[[BB9B,,[]]]");
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert_eq!(b.accepted(), 0);
    client.close().await.unwrap();

    // Listed with its address: added.
    a.peers_alt(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn a_peer_without_its_own_alternate_address_is_not_added() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    a.with_alternate();
    b.claims_no_partitions();
    a.peers_alt(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    a.peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    let p = ClientPolicy {
        use_services_alternate: true,
        ..policy()
    };
    let client = connect(&p, &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert!(b.accepted() > 0, "the peer is connected and then refused");
    client.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// The seed's primary host
// ---------------------------------------------------------------------------

// A seed missing from the node's own service list is a load balancer: the
// node is built on the real backend the list names. The seed address that
// answered validation must not be put back in front of it; it was, and the
// node then dialled the load balancer (and, under `for_login_only`, the TLS
// address instead of the cleartext one the same way).
#[aerospike_macro::test]
async fn a_load_balancer_seed_is_replaced_by_the_real_backend() {
    let a = FakeNode::start("BB9A").await;
    // Detection is off for a loopback seed; the IPv4-mapped form reaches the
    // same listener and is not loopback to the check.
    let lb = Host::new("::ffff:127.0.0.1", a.port());
    let client = Client::new(&policy(), &vec![lb]).await.expect("client connects");
    assert_eq!(node_names(&client), vec!["BB9A"]);
    assert!(a.received("service-clear-std"));
    let node = client.nodes().into_iter().next().unwrap();
    assert_eq!(node.host(), a.host());
    assert_eq!(node.address(), a.host().address());
    assert_eq!(node.aliases(), vec![a.host()]);
    client.close().await.unwrap();
}

// The reordering exists for a name that resolves to several addresses: the
// one that answered leads, so the node never dials an unreachable one.
#[aerospike_macro::test]
async fn the_alias_that_answered_leads_a_name_with_several_addresses() {
    let a = FakeNode::start("BB9A").await;
    let client = Client::new(&policy(), &vec![Host::new("localhost", a.port())])
        .await
        .expect("client connects");
    assert_eq!(node_names(&client), vec!["BB9A"]);
    let node = client.nodes().into_iter().next().unwrap();
    assert_eq!(node.host(), a.host());
    let aliases = node.aliases();
    assert_eq!(aliases[0], a.host());
    assert!(aliases.iter().all(|h| h.port == a.port()));
    client.close().await.unwrap();
}

// ---------------------------------------------------------------------------
// YAML configuration
// ---------------------------------------------------------------------------

#[cfg(feature = "dynamic-config")]
mod yaml {
    use super::*;
    use aerospike::config::{ConfigMap, YamlFileProvider};
    use aerospike::discovery::StaticSeedCandidateProvider;
    use std::path::PathBuf;

    fn temp_file(tag: &str, contents: &str) -> PathBuf {
        let mut path = std::env::temp_dir();
        path.push(format!("aerospike-discovery-{}-{tag}.yaml", std::process::id()));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[aerospike_macro::test]
    async fn registered_provider_and_translator_are_built_from_the_file_with_options() {
        let a = FakeNode::start("BB9A").await;
        let b = FakeNode::start("BB9B").await;
        b.claims_no_partitions();
        a.peers(&format!("[[BB9B,,[10.0.0.2:{}]]]", b.port()));
        // The miss mode is strict, so the table names the seed's own
        // address too: a seed with no mapping is refused.
        let path = temp_file(
            "registered",
            "version: 1.2.0\nstatic:\n  client:\n    discovery:\n      provider: consul\n      merge_policy: merge\n      service: aerospike\n    translation:\n      provider: nat-table\n      on_miss: strict\n      table:\n        \"10.0.0.2\": \"127.0.0.1\"\n        \"127.0.0.1\": \"127.0.0.1\"\n",
        );
        let options: Arc<Mutex<Vec<ConfigMap>>> = Arc::new(Mutex::new(Vec::new()));
        let mut p = policy();
        let seed = a.host();
        let o = options.clone();
        p.register_seed_candidate_provider(
            "consul",
            Arc::new(move |opts| {
                o.lock().unwrap().push(opts.clone());
                Ok(Arc::new(StaticSeedCandidateProvider::new(vec![seed.clone()])))
            }),
        )
        .unwrap();
        let o = options.clone();
        p.register_address_translator(
            "nat-table",
            Arc::new(move |opts| {
                o.lock().unwrap().push(opts.clone());
                let table: HashMap<String, String> = opts
                    .get("table")
                    .and_then(|t| t.as_map())
                    .map(|m| {
                        m.iter()
                            .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string()))
                            .collect()
                    })
                    .unwrap();
                Ok(Arc::new(aerospike::discovery::StaticMapAddressTranslator::new(Some(table))))
            }),
        )
        .unwrap();
        let provider = Arc::new(YamlFileProvider::new(path.clone()));
        // No seed in code: the registered provider supplies it.
        let client = Client::new_with_config(&p, &Vec::<Host>::new(), provider)
            .await
            .expect("client from yaml");
        assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
        {
            let options = options.lock().unwrap();
            assert_eq!(options.len(), 2);
            assert_eq!(options[0].get("service").and_then(|v| v.as_str()), Some("aerospike"));
            assert_eq!(options[1].get("on_miss").and_then(|v| v.as_str()), Some("strict"));
        }
        client.close().await.unwrap();
        let _ = std::fs::remove_file(path);
    }

    // A provider and a translator the file selected are closed when the
    // policy does not validate: no caller holds them to close them.
    #[aerospike_macro::test]
    async fn a_refused_policy_closes_what_the_file_selected() {
        let path = temp_file(
            "refused",
            "version: 1.2.0\nstatic:\n  client:\n    discovery:\n      provider: consul\n    translation:\n      provider: nat-table\n",
        );
        let mut p = ClientPolicy { max_conns_per_node: 0, ..policy() };
        let selected = Scripted::new(vec![Ok(vec![])], false);
        let s = selected.clone();
        p.register_seed_candidate_provider("consul", Arc::new(move |_| Ok(s.clone()))).unwrap();
        let translator = recording();
        let t = translator.clone();
        p.register_address_translator("nat-table", Arc::new(move |_| Ok(t.clone()))).unwrap();

        let provider = Arc::new(YamlFileProvider::new(path.clone()));
        let err = expect_err(Client::new_with_config(&p, &Vec::<Host>::new(), provider).await);
        assert!(err.to_string().contains("max_conns_per_node"), "{err}");
        assert_eq!(selected.calls.load(Ordering::SeqCst), 0);
        assert_eq!(selected.closed.load(Ordering::SeqCst), 1);
        assert_eq!(translator.closed.load(Ordering::SeqCst), 1);
        let _ = std::fs::remove_file(path);
    }

    #[aerospike_macro::test]
    async fn an_invalid_discovery_setting_ignores_the_whole_file() {
        let a = FakeNode::start("BB9A").await;
        let path = temp_file(
            "invalid",
            "version: 1.2.0\nstatic:\n  client:\n    discovery:\n      provider: consul\n    translation:\n      on_miss: drop\n",
        );
        let called = Arc::new(AtomicUsize::new(0));
        let mut p = policy();
        let c = called.clone();
        p.register_seed_candidate_provider(
            "consul",
            Arc::new(move |_| {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(Arc::new(StaticSeedCandidateProvider::new(vec![])))
            }),
        )
        .unwrap();
        let provider = Arc::new(YamlFileProvider::new(path.clone()));
        let client = Client::new_with_config(&p, &vec![a.host()], provider)
            .await
            .expect("client starts on the code policy");
        assert_eq!(node_names(&client), vec!["BB9A"]);
        assert_eq!(called.load(Ordering::SeqCst), 0, "nothing from an invalid file is applied");
        client.close().await.unwrap();
        let _ = std::fs::remove_file(path);
    }

    #[aerospike_macro::test]
    async fn a_port_map_from_the_file_shapes_the_first_connection() {
        let a = FakeNode::start("BB9A").await;
        let b = FakeNode::start("BB9B").await;
        b.claims_no_partitions();
        a.peers("[[BB9B,,[10.0.0.2:3000]]]");
        // Strict again: the map names the seed as well as its peer.
        let path = temp_file(
            "port-map",
            &format!(
                "version: 1.2.0\nstatic:\n  client:\n    translation:\n      provider: port-map\n      on_miss: strict\n      port_map:\n        BB9A: \"127.0.0.1:{}\"\n        BB9B: \"127.0.0.1:{}\"\n",
                a.port(),
                b.port()
            ),
        );
        let provider = Arc::new(YamlFileProvider::new(path.clone()));
        let client = Client::new_with_config(&policy(), &vec![a.host()], provider)
            .await
            .expect("client from yaml");
        assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
        client.close().await.unwrap();
        let _ = std::fs::remove_file(path);
    }
}


// CLIENT-5859: a write retried after a client timeout stays on the master,
// also when the timed-out connection left the node's pool empty and the
// retry first waits for a connection to be opened. The replica never sees
// the write.
#[aerospike_macro::test]
async fn a_write_retried_after_a_client_timeout_stays_on_the_master() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    a.peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    b.peers(&format!("[[BB9A,,[127.0.0.1:{}]]]", a.port()));
    a.set("replicas", &format!("test:0,2,{},{}", bitmap(true), bitmap(false)));
    b.set("replicas", &format!("test:0,2,{},{}", bitmap(false), bitmap(true)));
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);

    let mut wp = WritePolicy::default();
    wp.base_policy.socket_timeout = 200;
    wp.base_policy.total_timeout = 1000;
    wp.base_policy.max_retries = 2;
    assert_eq!(wp.base_policy.replica, aerospike::Replica::Sequence);
    let key = Key::new("test", "s", Value::from(1_i64)).unwrap();
    let err = client
        .put(&wp, &key, &[Bin::new("v", Value::from(1_i64))])
        .await
        .expect_err("the master never answers");
    assert!(matches!(err.kind(), ErrorKind::Timeout), "{err}");
    assert_eq!(a.data_messages.load(Ordering::SeqCst), 3, "every attempt on the master: {err}");
    assert_eq!(b.data_messages.load(Ordering::SeqCst), 0, "no attempt on the replica: {err}");
    client.close().await.unwrap();
}

#[aerospike_macro::test]
async fn a_command_to_a_node_refusing_connections_fails_without_waiting_out_its_timeout() {
    let a = FakeNode::start("BB9A").await;
    let b = FakeNode::start("BB9B").await;
    a.peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
    b.peers(&format!("[[BB9A,,[127.0.0.1:{}]]]", a.port()));
    a.claims_no_partitions();
    let client = connect(&policy(), &[&a]).await;
    assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
    wait_for("B's partition map", || all_mastered_by(&client, "BB9B")).await;

    let mut wp = WritePolicy::default();
    wp.base_policy.socket_timeout = 2000;
    wp.base_policy.total_timeout = 2000;
    wp.base_policy.max_retries = 0;
    let key = Key::new("test", "s", Value::from(1_i64)).unwrap();
    let bins = [Bin::new("v", Value::from(1_i64))];

    // A still lists B, so the client keeps B while its address refuses.
    b.cut("127.0.0.1");
    let mut last = String::new();
    for attempt in 0..4 {
        let started = tokio::time::Instant::now();
        let err = client
            .put(&wp, &key, &bins)
            .await
            .expect_err("B refuses connections");
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "attempt {attempt} took {elapsed:?}: {err}"
        );
        last = format!("{err:?}");
    }
    // An attempt may first use up a pooled connection the cut dropped.
    assert!(last.contains("Could not open network connection"), "{last}");
    assert_eq!(b.data_messages.load(Ordering::SeqCst), 0);

    // B answers again: once a refresh succeeds, a command waits for a
    // connection and reaches it. The fake node never answers a write.
    let node = client.get_node("BB9B").unwrap();
    let refreshes = node.refresh_count();
    assert!(b.also_listen("127.0.0.1").await);
    // A refresh of after B listens again: one of before the cut says nothing.
    wait_for("B to be refreshed", || node.refresh_count() > refreshes && node.failures() == 0).await;
    wp.base_policy.socket_timeout = 300;
    wp.base_policy.total_timeout = 300;
    let err = client
        .put(&wp, &key, &bins)
        .await
        .expect_err("B never answers a write");
    assert!(matches!(err.kind(), ErrorKind::Timeout), "{err}");
    assert_eq!(b.data_messages.load(Ordering::SeqCst), 1, "{err}");
    client.close().await.unwrap();
}

// CLIENT-5990: a node that joined the cluster moments before the client is
// created, and has not reported its partition map yet, does not fail
// `Client::new`. The node's map is picked up once it has one.
//
// Two ways to get there: the reported sequence, where the node answers
// partition-generation -1 to its first validation, is validated by a
// background retry a tend later and then lists no peer yet (the server has
// not delivered the peers' service lists), so its map is skipped as a
// possible split node; and a node whose map cannot be read at all yet.
#[aerospike_macro::test]
async fn a_node_without_a_partition_map_yet_does_not_fail_construction() {
    for reported_sequence in [true, false] {
        let a = FakeNode::start("BB9A").await;
        let b = FakeNode::start("BB9B").await;
        a.peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()));
        b.claims_no_partitions();
        if reported_sequence {
            b.set("partition-generation", "-1");
            // A real generation once B has answered its first request.
            let (responses, requests) = (b.responses.clone(), b.requests.clone());
            tokio::spawn(async move {
                while requests.lock().unwrap().is_empty() {
                    tokio::time::sleep(Duration::from_micros(200)).await;
                }
                responses.lock().unwrap().insert("partition-generation".into(), "1".into());
            });
        } else {
            b.responses.lock().unwrap().remove("replicas");
        }
        let p = ClientPolicy {
            fail_if_not_connected: true,
            ..policy()
        };
        let client = Client::new(&p, &vec![a.host()])
            .await
            .unwrap_or_else(|e| panic!("reported_sequence={reported_sequence}: {e}"));
        assert_eq!(node_names(&client), vec!["BB9A", "BB9B"]);
        // A owns every partition, so the client routes from the start.
        assert!(all_mastered_by(&client, "BB9A"));

        // B catches up: it lists its peer and reports a map.
        b.set("replicas", &format!("test:0,1,{}", bitmap(false)));
        b.change_peers(&format!("[[BB9A,,[127.0.0.1:{}]]]", a.port()), 6);
        let node = client.get_node("BB9B").unwrap();
        wait_for("B's partition map", || node.partition_generation() != -1).await;
        client.close().await.unwrap();
    }
}

/// Every master of namespace `test` is the node named `name`.
fn all_mastered_by(client: &Client, name: &str) -> bool {
    client.partition_masters("test").is_some_and(|masters| {
        masters.len() == 4096 && masters.iter().all(|m| m.as_ref().is_some_and(|n| n.name() == name))
    })
}

// CLIENT-5992: the tend that adds a node also installs its partition map,
// also when the node lists no peer yet (it joined moments ago and the server
// has not delivered its peers' service lists). The tend interval is 1 s, so
// a map deferred to the next tend would show as a gap of about 1 s.
#[aerospike_macro::test]
async fn a_node_owns_its_partitions_on_the_tend_that_adds_it() {
    for b_lists_a in [true, false] {
        let a = FakeNode::start("BB9A").await;
        let b = FakeNode::start("BB9B").await;
        let p = ClientPolicy {
            tend_interval: 1000,
            ..policy()
        };
        let client = connect(&p, &[&a]).await;
        assert!(all_mastered_by(&client, "BB9A"));

        // B joins: it masters every partition, A gives them up and
        // advertises B. Peers last, so a tend sees the rest first.
        if b_lists_a {
            b.peers(&format!("[[BB9A,,[127.0.0.1:{}]]]", a.port()));
        }
        a.claims_no_partitions().set("partition-generation", "2");
        a.change_peers(&format!("[[BB9B,,[127.0.0.1:{}]]]", b.port()), 6);

        let mut added = None;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let now = tokio::time::Instant::now();
            assert!(now < deadline, "b_lists_a={b_lists_a}: B never owned its partitions");
            if added.is_none() && node_names(&client).contains(&"BB9B".to_string()) {
                added = Some(now);
            }
            if all_mastered_by(&client, "BB9B") {
                let gap = now - added.expect("owned implies added");
                assert!(gap < Duration::from_millis(500), "b_lists_a={b_lists_a}: owned {gap:?} after added");
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        client.close().await.unwrap();
    }
}
