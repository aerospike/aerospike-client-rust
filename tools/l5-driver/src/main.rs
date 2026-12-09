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

//! The Rust client's driver for the discovery harnesses of
//! `aerospike-client-conformance` (L2 proxy, L3 kind, L5 AWS), to contract
//! version 5 of its `l5-aws/DRIVER.md`.
//!
//! The driver builds one client, applies a fixed load and reports what the
//! client sees as JSON lines on stdout. It measures and reports; it asserts
//! nothing. The harness sends commands on stdin and decides every row.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aerospike::discovery::{
    PassThroughAddressTranslator, PortMapAddressTranslator, TranslationMissMode,
};
use aerospike::{
    AdminPolicy, AuthMode, Bin, Bins, Client, ClientPolicy, Host, Key, Node, ReadPolicy,
    ResultCode, TlsPolicy, Value, WritePolicy,
};
use serde_json::{json, Value as Json};
use tokio::io::{AsyncBufReadExt, BufReader};

const CONTRACT: u32 = 5;
const PARTITIONS: usize = 4096;
/// The routing poll.
const POLL: Duration = Duration::from_millis(10);
/// The heartbeat snapshot.
const HEARTBEAT_MS: u64 = 100;
/// The reachability check: its period and the time a node has to answer.
const REACHABLE_EVERY: Duration = Duration::from_millis(500);
const REACHABLE_WITHIN: Duration = Duration::from_millis(1000);
/// The probe of `watch`: its period, its connect timeout, the rounds in a
/// row that make a listener serving, and the time it gives the node.
const WATCH_EVERY: Duration = Duration::from_millis(10);
const WATCH_CONNECT: Duration = Duration::from_millis(50);
const WATCH_ROUNDS: usize = 3;
const WATCH_LIMIT_MS: u64 = 60_000;
/// How long `quit` waits for the workers.
const QUIT_WAIT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Clock and output
// ---------------------------------------------------------------------------

static START: OnceLock<Instant> = OnceLock::new();
/// Set once `ready` is written: nothing but an `error` precedes it.
static READY: AtomicBool = AtomicBool::new(false);
static OUT: Mutex<()> = Mutex::new(());

/// Milliseconds on the driver's one monotonic clock.
fn now() -> u64 {
    u64::try_from(START.get_or_init(Instant::now).elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Writes one JSON object on its own line, flushed. Its `t` is read here,
/// with the output held: lines are written from many tasks, and a `t` read
/// before the line waits for its turn would go back in the output.
fn emit(mut line: Json) {
    let _guard = OUT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    line["t"] = json!(now());
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

/// The client's warnings and errors as `log` lines; before `ready` they go
/// to stderr, as everything below a warning does.
struct LogLines;

impl log::Log for LogLines {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Warn
    }

    fn log(&self, record: &log::Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        let level = if record.level() == log::Level::Error { "ERROR" } else { "WARN" };
        let message = record.args().to_string();
        if READY.load(Ordering::SeqCst) {
            emit(json!({"type": "log", "t": now(), "level": level, "message": message}));
        } else {
            eprintln!("{level} {message}");
        }
    }

    fn flush(&self) {}
}

// ---------------------------------------------------------------------------
// Flags
// ---------------------------------------------------------------------------

struct Flags {
    seed_host: String,
    seed_port: u16,
    shape: String,
    port_map: Vec<(String, String)>,
    on_miss: TranslationMissMode,
    user: Option<String>,
    tend_interval: u32,
    timeout: u32,
    namespace: String,
    set: String,
    workers: u64,
    keys: u64,
    tls_name: Option<String>,
    tls_ca_file: Option<String>,
}

fn host_port(text: &str) -> Result<(String, u16), String> {
    let (host, port) = text
        .rsplit_once(':')
        .ok_or_else(|| format!("{text} is not HOST:PORT"))?;
    let port = port.parse().map_err(|_| format!("{text} has no valid port"))?;
    if host.is_empty() {
        return Err(format!("{text} has no host"));
    }
    Ok((host.to_string(), port))
}

fn parse_flags(args: &[String]) -> Result<Flags, String> {
    let mut values: HashMap<String, String> = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let name = &args[i];
        let known = [
            "--seed", "--shape", "--port-map", "--on-miss", "--user", "--tend-interval",
            "--timeout", "--namespace", "--set", "--workers", "--keys", "--tls-name",
            "--tls-ca-file",
        ];
        if !known.contains(&name.as_str()) {
            return Err(format!("unknown flag {name}"));
        }
        let value = args.get(i + 1).ok_or_else(|| format!("{name} needs a value"))?;
        values.insert(name.clone(), value.clone());
        i += 2;
    }
    let required = |name: &str| values.get(name).cloned().ok_or_else(|| format!("{name} is required"));
    let number = |name: &str, default: Option<u64>| -> Result<u64, String> {
        match values.get(name) {
            Some(v) => v.parse().map_err(|_| format!("{name} {v} is not a number")),
            None => default.ok_or_else(|| format!("{name} is required")),
        }
    };

    let (seed_host, seed_port) = host_port(&required("--seed")?)?;
    let shape = required("--shape")?;
    if shape != "pass-through" && shape != "port-map" {
        return Err(format!("--shape {shape} is not pass-through or port-map"));
    }
    let mut port_map = Vec::new();
    if let Some(entries) = values.get("--port-map") {
        if shape != "port-map" {
            return Err("--port-map goes with --shape port-map only".to_string());
        }
        for entry in entries.split(',').filter(|e| !e.is_empty()) {
            let (key, target) = entry
                .split_once('=')
                .ok_or_else(|| format!("--port-map entry {entry} is not KEY=HOST:PORT"))?;
            port_map.push((key.to_string(), target.to_string()));
        }
    }
    let on_miss = match values.get("--on-miss").map(String::as_str) {
        None | Some("strict") => TranslationMissMode::Strict,
        Some("pass-through") => TranslationMissMode::PassThrough,
        Some(other) => return Err(format!("--on-miss {other} is not strict or pass-through")),
    };
    let tls_name = values.get("--tls-name").cloned();
    let tls_ca_file = values.get("--tls-ca-file").cloned();
    if tls_ca_file.is_some() != tls_name.is_some() {
        return Err("--tls-name and --tls-ca-file go together".to_string());
    }
    let workers = number("--workers", Some(4))?;
    let keys = number("--keys", Some(1000))?;
    if workers == 0 || keys == 0 {
        return Err("--workers and --keys must be above zero".to_string());
    }
    Ok(Flags {
        seed_host,
        seed_port,
        shape,
        port_map,
        on_miss,
        user: values.get("--user").cloned(),
        tend_interval: u32::try_from(number("--tend-interval", None)?).map_err(|e| e.to_string())?,
        timeout: u32::try_from(number("--timeout", None)?).map_err(|e| e.to_string())?,
        namespace: required("--namespace")?,
        set: required("--set")?,
        workers,
        keys,
        tls_name,
        tls_ca_file,
    })
}

fn tls_policy(ca_file: &str) -> Result<TlsPolicy, String> {
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::CertificateDer;

    let mut roots = rustls::RootCertStore::empty();
    let certificates = CertificateDer::pem_file_iter(ca_file)
        .map_err(|e| format!("cannot open CA file {ca_file}: {e}"))?;
    for certificate in certificates {
        let certificate = certificate.map_err(|e| format!("bad certificate in {ca_file}: {e}"))?;
        roots
            .add(certificate)
            .map_err(|e| format!("bad certificate in {ca_file}: {e}"))?;
    }
    Ok(TlsPolicy::new(
        rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

fn client_policy(flags: &Flags) -> Result<ClientPolicy, String> {
    let mut policy = ClientPolicy {
        timeout: flags.timeout,
        tend_interval: flags.tend_interval,
        fail_if_not_connected: true,
        ..ClientPolicy::default()
    };
    if flags.shape == "pass-through" {
        policy.use_services_alternate = true;
        policy.address_translator = Some(Arc::new(PassThroughAddressTranslator));
    } else {
        let translator = PortMapAddressTranslator::new(flags.port_map.iter().cloned())
            .map_err(|e| format!("--port-map: {e}"))?;
        policy.use_services_alternate = false;
        policy.address_translator = Some(Arc::new(translator));
    }
    policy.translation_on_miss = flags.on_miss;
    if let Some(user) = &flags.user {
        let password = std::env::var("AEROSPIKE_ADMIN_PASSWORD")
            .map_err(|_| "--user needs AEROSPIKE_ADMIN_PASSWORD".to_string())?;
        policy.set_auth_mode(AuthMode::Internal(user.clone(), password));
    }
    if let Some(ca_file) = &flags.tls_ca_file {
        policy.tls_policy = Some(tls_policy(ca_file)?);
    }
    Ok(policy)
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

struct Driver {
    client: Client,
    namespace: String,
    set: String,
    write: WritePolicy,
    read: ReadPolicy,
    tend_interval: Duration,
    workers: u64,
    keys: u64,
    stop: AtomicBool,
    succeeded: AtomicU64,
    failed: AtomicU64,
    /// The largest latency of the commands that started at or after
    /// `reset_at`.
    max_latency: AtomicU64,
    reset_at: AtomicU64,
    last_error: Mutex<Option<String>>,
    /// The latest reachability check, by node name.
    reachable: Mutex<HashMap<String, bool>>,
    unowned: Mutex<Unowned>,
    watching: AtomicBool,
}

/// The stretches in which a partition was unowned, since the last `reset`.
#[derive(Default)]
struct Unowned {
    open_since: Option<u64>,
    longest: u64,
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What the routing poll compares: a snapshot is due when it differs.
#[derive(PartialEq, Eq, Clone)]
struct Routing {
    /// name, host, port, address, active.
    nodes: Vec<(String, String, u16, String, bool)>,
    unowned: usize,
    owners: BTreeMap<String, usize>,
}

/// The IP of a node's `ip:port` address.
fn ip_of(address: &str) -> String {
    address.parse::<SocketAddr>().map_or_else(
        |_| address.rsplit_once(':').map_or(address, |(ip, _)| ip).to_string(),
        |socket| socket.ip().to_string(),
    )
}

impl Driver {
    fn key(&self, name: String) -> Key {
        Key::new(self.namespace.clone(), self.set.clone(), Value::from(name)).expect("a string key")
    }

    async fn put(&self, key: &Key, value: Value) -> aerospike::Result<()> {
        self.client.put(&self.write, key, &[Bin::new("v", value)]).await
    }

    /// Bin `v` of the record, `None` when there is no record: a key that was
    /// never written is an answer, not a failed attempt.
    async fn get(&self, key: &Key) -> aerospike::Result<Option<Value>> {
        match self.client.get(&self.read, key, Bins::All).await {
            Ok(record) => Ok(record.bins.get("v").cloned()),
            Err(e) if e.matches(&[ResultCode::KeyNotFoundError]) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The nodes the client holds and who owns what. A partition is unowned
    /// when its master is missing, not active, or not the node the client
    /// holds under that name.
    fn routing(&self) -> Routing {
        let held: HashMap<String, Arc<Node>> = self
            .client
            .nodes()
            .into_iter()
            .map(|node| (node.name().to_string(), node))
            .collect();
        let mut nodes: Vec<_> = held
            .values()
            .map(|node| {
                let host = node.host();
                (node.name().to_string(), host.name, host.port, ip_of(node.address()), node.is_active())
            })
            .collect();
        nodes.sort();

        let mut owners: BTreeMap<String, usize> = BTreeMap::new();
        let mut unowned = PARTITIONS;
        if let Some(masters) = self.client.partition_masters(&self.namespace) {
            unowned = PARTITIONS.saturating_sub(masters.len());
            for master in masters {
                let owned = master.as_ref().is_some_and(|master| {
                    master.is_active()
                        && held.get(master.name()).is_some_and(|node| Arc::ptr_eq(node, master))
                });
                match master {
                    Some(master) if owned => *owners.entry(master.name().to_string()).or_default() += 1,
                    _ => unowned += 1,
                }
            }
        }
        Routing { nodes, unowned, owners }
    }

    /// Whether the client holds `name`, active, with no partition unowned.
    fn usable(&self, name: &str) -> bool {
        let routing = self.routing();
        routing.unowned == 0 && routing.nodes.iter().any(|node| node.0 == name && node.4)
    }

    fn track_unowned(&self, unowned: usize, at: u64) -> u64 {
        let mut state = lock(&self.unowned);
        if unowned > 0 {
            let since = *state.open_since.get_or_insert(at);
            state.longest.max(at.saturating_sub(since))
        } else {
            if let Some(since) = state.open_since.take() {
                state.longest = state.longest.max(at.saturating_sub(since));
            }
            state.longest
        }
    }

    fn snapshot(&self, reason: &str, routing: &Routing, at: u64) {
        let longest = self.track_unowned(routing.unowned, at);
        let reachable = lock(&self.reachable).clone();
        let nodes: Vec<Json> = routing
            .nodes
            .iter()
            .map(|(name, host, port, address, active)| {
                json!({
                    "name": name,
                    "host": host,
                    "port": port,
                    "address": address,
                    "active": active,
                    "reachable": reachable.get(name),
                })
            })
            .collect();
        emit(json!({
            "type": "snapshot",
            "t": at,
            "reason": reason,
            "nodes": nodes,
            "unowned": routing.unowned,
            "owners": routing.owners,
            "longestUnownedMs": longest,
            "succeeded": self.succeeded.load(Ordering::Relaxed),
            "failed": self.failed.load(Ordering::Relaxed),
            "maxLatencyMs": self.max_latency.load(Ordering::Relaxed),
            "lastError": *lock(&self.last_error),
        }));
    }
}

// ---------------------------------------------------------------------------
// Load
// ---------------------------------------------------------------------------

/// One worker: one command at a time, each tried until it succeeds.
async fn worker(driver: Arc<Driver>, w: u64) {
    let mut i: u64 = 0;
    while !driver.stop.load(Ordering::SeqCst) {
        let k = (w + i * driver.workers) % driver.keys;
        let key = driver.key(format!("load-{k}"));
        let first = now();
        loop {
            let started = now();
            let result = if i % 2 == 0 {
                driver.put(&key, Value::from(i64::try_from(i).unwrap_or(i64::MAX))).await
            } else {
                driver.get(&key).await.map(|_| ())
            };
            match result {
                Ok(()) => {
                    driver.succeeded.fetch_add(1, Ordering::Relaxed);
                    if first >= driver.reset_at.load(Ordering::Relaxed) {
                        driver.max_latency.fetch_max(now().saturating_sub(first), Ordering::Relaxed);
                    }
                    if !READY.load(Ordering::SeqCst) {
                        ready();
                    }
                    break;
                }
                Err(e) => {
                    let message = e.to_string();
                    driver.failed.fetch_add(1, Ordering::Relaxed);
                    *lock(&driver.last_error) = Some(message.clone());
                    if READY.load(Ordering::SeqCst) {
                        emit(json!({
                            "type": "failure",
                            "t": now(),
                            "startedAt": started,
                            "message": message,
                        }));
                    }
                    if driver.stop.load(Ordering::SeqCst) {
                        return;
                    }
                    tokio::time::sleep(driver.tend_interval).await;
                }
            }
        }
        i += 1;
    }
}

static SHAPE: OnceLock<String> = OnceLock::new();

/// Writes `ready`, once: the first line of the output.
fn ready() {
    let _guard = OUT.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if READY.load(Ordering::SeqCst) {
        return;
    }
    let epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let line = json!({
        "type": "ready",
        "t": now(),
        "contract": CONTRACT,
        "epochMs": epoch,
        "client": "rust",
        "clientVersion": env!("CARGO_PKG_VERSION"),
        "shape": SHAPE.get().map_or("", String::as_str),
    });
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
    READY.store(true, Ordering::SeqCst);
}

// ---------------------------------------------------------------------------
// Background tasks
// ---------------------------------------------------------------------------

/// Polls the routing every 10 ms: a `change` snapshot as soon as it
/// differs, a `heartbeat` every 100 ms.
async fn snapshots(driver: Arc<Driver>) {
    let mut last: Option<Routing> = None;
    let mut last_sent = 0;
    let mut tick = tokio::time::interval(POLL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        if !READY.load(Ordering::SeqCst) {
            continue;
        }
        let routing = driver.routing();
        let at = now();
        let changed = last.as_ref().is_some_and(|previous| *previous != routing);
        if changed || last.is_none() || at.saturating_sub(last_sent) >= HEARTBEAT_MS {
            driver.snapshot(if changed { "change" } else { "heartbeat" }, &routing, at);
            last_sent = at;
        } else {
            driver.track_unowned(routing.unowned, at);
        }
        last = Some(routing);
    }
}

/// Asks every node for its name every 500 ms, each on its own task so a
/// slow node delays no other.
async fn reachability(driver: Arc<Driver>) {
    let policy = AdminPolicy { timeout: 1000 };
    loop {
        let nodes = driver.client.nodes();
        let checks: Vec<_> = nodes
            .into_iter()
            .map(|node| {
                tokio::spawn(async move {
                    let answer = tokio::time::timeout(REACHABLE_WITHIN, node.info(&policy, &["node"])).await;
                    let reachable = matches!(
                        &answer,
                        Ok(Ok(map)) if map.get("node").is_some_and(|name| name == node.name())
                    );
                    (node.name().to_string(), reachable)
                })
            })
            .collect();
        let mut latest = HashMap::new();
        for check in checks {
            if let Ok((name, reachable)) = check.await {
                latest.insert(name, reachable);
            }
        }
        *lock(&driver.reachable) = latest;
        tokio::time::sleep(REACHABLE_EVERY).await;
    }
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

/// The tally `serve` and `large` reply with.
#[derive(Default)]
struct Tally {
    written: u64,
    read: u64,
    mismatched: u64,
    failures: u64,
    first_failure: Option<String>,
    max_ms: u64,
}

impl Tally {
    fn fail(&mut self, e: &aerospike::Error) {
        self.failures += 1;
        self.first_failure.get_or_insert_with(|| e.to_string());
    }

    /// One put, then one get, one attempt each.
    async fn put_get(&mut self, driver: &Driver, key: &Key, value: Value) {
        let begin = Instant::now();
        let put = driver.put(key, value.clone()).await;
        self.max_ms = self.max_ms.max(millis(begin.elapsed()));
        match put {
            Ok(()) => self.written += 1,
            Err(e) => self.fail(&e),
        }
        let begin = Instant::now();
        let got = driver.get(key).await;
        self.max_ms = self.max_ms.max(millis(begin.elapsed()));
        match got {
            Ok(Some(found)) if found == value => self.read += 1,
            Ok(_) => self.mismatched += 1,
            Err(e) => self.fail(&e),
        }
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// `serve STEP`: one key in every partition, written and read.
async fn serve(driver: Arc<Driver>, step: String) {
    let begin = Instant::now();
    let mut keys: Vec<Option<Key>> = vec![None; PARTITIONS];
    let mut missing = PARTITIONS;
    let mut i: u64 = 0;
    while missing > 0 {
        let key = driver.key(format!("{step}-{i}"));
        let partition = key.partition_id();
        if keys[partition].is_none() {
            keys[partition] = Some(key);
            missing -= 1;
        }
        i += 1;
    }
    let mut tally = Tally::default();
    for (partition, key) in keys.iter().enumerate() {
        let key = key.as_ref().expect("every partition has a key");
        tally.put_get(&driver, key, Value::from(format!("{step}-{partition}"))).await;
    }
    emit(json!({
        "type": "served",
        "t": now(),
        "step": step,
        "partitions": PARTITIONS,
        "written": tally.written,
        "read": tally.read,
        "mismatched": tally.mismatched,
        "failures": tally.failures,
        "firstFailure": tally.first_failure,
        "elapsedMs": millis(begin.elapsed()),
    }));
}

/// `large STEP BYTES KEYS`: records of a given size, written and read.
async fn large(driver: Arc<Driver>, step: String, bytes: usize, count: u64) {
    let begin = Instant::now();
    let mut tally = Tally::default();
    for i in 0..count {
        let name = format!("{step}-{i}");
        let mut value: String = name.chars().take(bytes).collect();
        let length = value.chars().count();
        value.extend(std::iter::repeat_n('x', bytes.saturating_sub(length)));
        tally.put_get(&driver, &driver.key(name), Value::from(value)).await;
    }
    emit(json!({
        "type": "large",
        "t": now(),
        "step": step,
        "bytes": bytes,
        "keys": count,
        "written": tally.written,
        "read": tally.read,
        "mismatched": tally.mismatched,
        "failures": tally.failures,
        "firstFailure": tally.first_failure,
        "maxMs": tally.max_ms,
        "elapsedMs": millis(begin.elapsed()),
    }));
}

/// One probe round: a connection to every address `host` resolves to, at
/// once. Returns each address and whether it connected, in resolution order.
async fn probe(host: &str, port: u16) -> Vec<(String, bool)> {
    let Ok(resolved) = tokio::net::lookup_host((host, port)).await else {
        return Vec::new();
    };
    let attempts: Vec<_> = resolved
        .map(|address| {
            tokio::spawn(async move {
                let connected = matches!(
                    tokio::time::timeout(WATCH_CONNECT, tokio::net::TcpStream::connect(address)).await,
                    Ok(Ok(_))
                );
                (address.ip().to_string(), connected)
            })
        })
        .collect();
    let mut round = Vec::with_capacity(attempts.len());
    for attempt in attempts {
        if let Ok(result) = attempt.await {
            round.push(result);
        }
    }
    round
}

/// `watch HOST:PORT NODE`: how soon the client uses a node once its
/// listener serves.
async fn watch(driver: Arc<Driver>, host: String, port: u16, node: String) {
    let mut first_connected: Vec<(String, Option<u64>)> = Vec::new();
    let mut last_closed: Option<u64> = None;
    let mut run_start: Option<u64> = None;
    let mut run = 0;
    let serving_at = loop {
        let round_start = now();
        let round = probe(&host, port).await;
        for (address, connected) in &round {
            let position = first_connected.iter().position(|(known, _)| known == address);
            let index = position.unwrap_or_else(|| {
                first_connected.push((address.clone(), None));
                first_connected.len() - 1
            });
            if *connected && first_connected[index].1.is_none() {
                first_connected[index].1 = Some(round_start);
            }
        }
        if !round.is_empty() && round.iter().all(|(_, connected)| *connected) {
            run += 1;
            let start = *run_start.get_or_insert(round_start);
            if run >= WATCH_ROUNDS {
                break start;
            }
        } else {
            run = 0;
            run_start = None;
            last_closed = Some(round_start);
        }
        if driver.stop.load(Ordering::SeqCst) {
            driver.watching.store(false, Ordering::SeqCst);
            return;
        }
        let next = round_start + millis(WATCH_EVERY);
        tokio::time::sleep(Duration::from_millis(next.saturating_sub(now()))).await;
    };

    let mut usable_at = None;
    loop {
        let at = now();
        if driver.usable(&node) {
            usable_at = Some(at);
            break;
        }
        if at.saturating_sub(serving_at) >= WATCH_LIMIT_MS || driver.stop.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(WATCH_EVERY).await;
    }
    let addresses: Vec<Json> = first_connected
        .iter()
        .map(|(address, at)| json!({"address": address, "firstConnectedAt": at}))
        .collect();
    emit(json!({
        "type": "watch",
        "t": now(),
        "address": format!("{host}:{port}"),
        "node": node,
        "servingAt": serving_at,
        "lastClosedAt": last_closed,
        "addresses": addresses,
        "usableAt": usable_at,
        "usableMs": usable_at.map(|at| at.saturating_sub(serving_at)),
        "ownershipChecked": true,
    }));
    driver.watching.store(false, Ordering::SeqCst);
}

fn error_line(message: &str) {
    emit(json!({"type": "error", "t": now(), "message": message}));
}

/// Starts one command. Returns `false` for `quit`. No command holds the
/// reader: each runs on its own task.
fn command(driver: &Arc<Driver>, line: &str) -> bool {
    let words: Vec<&str> = line.split_whitespace().collect();
    match words.as_slice() {
        [] => {}
        ["quit"] => return false,
        ["reset"] => {
            let at = now();
            driver.reset_at.store(at, Ordering::Relaxed);
            driver.max_latency.store(0, Ordering::Relaxed);
            {
                let mut unowned = lock(&driver.unowned);
                unowned.longest = 0;
                if unowned.open_since.is_some() {
                    unowned.open_since = Some(at);
                }
            }
            emit(json!({"type": "reset", "t": at}));
        }
        ["serve", step] => {
            tokio::spawn(serve(driver.clone(), (*step).to_string()));
        }
        ["large", step, bytes, keys] => match (bytes.parse(), keys.parse()) {
            (Ok(bytes), Ok(keys)) => {
                tokio::spawn(large(driver.clone(), (*step).to_string(), bytes, keys));
            }
            _ => error_line(&format!("malformed command: {line}")),
        },
        ["watch", address, node] => match host_port(address) {
            Ok((host, port)) => {
                if driver.watching.swap(true, Ordering::SeqCst) {
                    error_line("a watch is already running");
                } else {
                    tokio::spawn(watch(driver.clone(), host, port, (*node).to_string()));
                }
            }
            Err(e) => error_line(&format!("malformed command: {line}: {e}")),
        },
        _ => error_line(&format!("unknown command: {line}")),
    }
    true
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() {
    START.get_or_init(Instant::now);
    let args: Vec<String> = std::env::args().skip(1).collect();
    let flags = match parse_flags(&args) {
        Ok(flags) => flags,
        Err(reason) => {
            eprintln!("{reason}");
            std::process::exit(2);
        }
    };
    let policy = match client_policy(&flags) {
        Ok(policy) => policy,
        Err(reason) => {
            eprintln!("{reason}");
            std::process::exit(2);
        }
    };
    static LOG: LogLines = LogLines;
    if log::set_logger(&LOG).is_ok() {
        log::set_max_level(log::LevelFilter::Warn);
    }
    let _ = SHAPE.set(flags.shape.clone());

    let seed = match &flags.tls_name {
        Some(tls_name) => Host::new_tls(&flags.seed_host, tls_name, flags.seed_port),
        None => Host::new(&flags.seed_host, flags.seed_port),
    };
    let client = match Client::new(&policy, &vec![seed]).await {
        Ok(client) => client,
        Err(e) => {
            error_line(&format!("the client could not be created: {e}"));
            eprintln!("the client could not be created: {e}");
            std::process::exit(3);
        }
    };

    // The driver retries, so the timing is the same in every client: the
    // client's own retries are off.
    let mut write = WritePolicy::default();
    write.base_policy.max_retries = 0;
    write.base_policy.socket_timeout = flags.timeout;
    write.base_policy.total_timeout = flags.timeout;
    let mut read = ReadPolicy::default();
    read.base_policy.max_retries = 0;
    read.base_policy.socket_timeout = flags.timeout;
    read.base_policy.total_timeout = flags.timeout;

    let driver = Arc::new(Driver {
        client,
        namespace: flags.namespace,
        set: flags.set,
        write,
        read,
        tend_interval: Duration::from_millis(u64::from(flags.tend_interval)),
        workers: flags.workers,
        keys: flags.keys,
        stop: AtomicBool::new(false),
        succeeded: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        max_latency: AtomicU64::new(0),
        reset_at: AtomicU64::new(0),
        last_error: Mutex::new(None),
        reachable: Mutex::new(HashMap::new()),
        unowned: Mutex::new(Unowned::default()),
        watching: AtomicBool::new(false),
    });

    let workers: Vec<_> = (0..driver.workers)
        .map(|w| tokio::spawn(worker(driver.clone(), w)))
        .collect();
    tokio::spawn(snapshots(driver.clone()));
    tokio::spawn(reachability(driver.clone()));

    // End of input means quit.
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        if !command(&driver, line.trim()) {
            break;
        }
    }

    driver.stop.store(true, Ordering::SeqCst);
    let finished = async {
        for worker in workers {
            let _ = worker.await;
        }
    };
    let _ = tokio::time::timeout(QUIT_WAIT, finished).await;
    let _ = tokio::time::timeout(QUIT_WAIT, driver.client.close()).await;
    std::process::exit(0);
}
