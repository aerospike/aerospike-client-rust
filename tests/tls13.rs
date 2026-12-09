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

//! TLS 1.3 beside TLS 1.2, against an Enterprise server whose `protocols`
//! setting is chosen per run by `tests/tls/run_tls13.sh`. The server asks
//! every client for a certificate and has access control off. The run
//! arrives as environment variables:
//!
//! - `TLS13_SERVER`: the versions the server allows, `TLSv1.3`, `TLSv1.2` or
//!   `TLSv1.2,+TLSv1.3`
//! - `TLS13_DIR`: directory with `ca.crt`, the client certificates
//!   `client.crt` / `client.key` and `checker.crt` / `checker.key`, and
//!   `blacklist.txt`, the server's `cert-blacklist` file
//! - `TLS13_CLIENT_SERIAL`: serial number of `client.crt`, in the hex form
//!   the blacklist takes
//! - `TLS13_NAME`, `TLS13_HOST`, `TLS13_PORT`, `TLS13_NAMESPACE`: tls name
//!   and address of the server
//!
//! Without `TLS13_SERVER` the tests skip. `a_rejected_certificate` blacklists
//! `client.crt` for the rest of the server's life, so the script runs it
//! last.

use std::env;
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::version::{TLS12, TLS13};
use rustls::SupportedProtocolVersion;

use aerospike::{Bin, Bins, Client, ClientPolicy, Error, Host, Key, ReadPolicy, ResultCode, TlsPolicy, Value, WritePolicy};

const TIMEOUT_MS: u32 = 5000;
/// Workers of the burst that makes the client open connections.
const BURST_WORKERS: usize = 64;
const BURST: Duration = Duration::from_secs(5);
/// The timeout of a write of the burst.
const BURST_WRITE_TIMEOUT_MS: u32 = 15_000;
/// The least time between two writes of one worker of the burst.
const BURST_PACE: Duration = Duration::from_millis(25);

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn optional(name: &str) -> String {
    env::var(name).unwrap_or_default()
}

fn required(name: &str) -> String {
    let value = optional(name);
    assert!(
        !value.is_empty(),
        "Environment variable {name} is required. Run tests/tls/run_tls13.sh"
    );
    value
}

/// What the server allows: (TLS 1.2, TLS 1.3). `None` when no run is set.
fn server() -> Option<(bool, bool)> {
    let allowed = optional("TLS13_SERVER");
    if allowed.is_empty() {
        println!("TLS13-SKIP: TLS13_SERVER is not set. Run tests/tls/run_tls13.sh");
        return None;
    }
    Some((allowed.contains("TLSv1.2"), allowed.contains("TLSv1.3")))
}

/// A TLS configuration that trusts the run's CA and presents the
/// certificate `name`. `versions` limits what the client offers; `None` is
/// what an application gets that sets only the CA and its certificate.
fn tls_config(name: &str, versions: Option<&[&'static SupportedProtocolVersion]>) -> rustls::ClientConfig {
    let dir = required("TLS13_DIR");
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(
        CertificateDer::pem_file_iter(format!("{dir}/ca.crt"))
            .expect("CA file")
            .map(|c| c.expect("CA certificate")),
    );
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(format!("{dir}/{name}.crt"))
        .expect("client certificate file")
        .map(|c| c.expect("client certificate"))
        .collect();
    let key = PrivateKeyDer::from_pem_file(format!("{dir}/{name}.key")).expect("client key");
    let builder = match versions {
        Some(versions) => rustls::ClientConfig::builder_with_protocol_versions(versions),
        None => rustls::ClientConfig::builder(),
    };
    builder
        .with_root_certificates(roots)
        .with_client_auth_cert(certs, key)
        .expect("client certificate and key")
}

fn tls_policy(name: &str, versions: Option<&[&'static SupportedProtocolVersion]>) -> TlsPolicy {
    TlsPolicy::new(tls_config(name, versions))
}

/// The version a handshake with the server ends on, for the configuration
/// the client is given.
async fn negotiated(config: rustls::ClientConfig) -> Option<rustls::ProtocolVersion> {
    let host = env::var("TLS13_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = required("TLS13_PORT").parse().expect("TLS13_PORT");
    let stream = tokio::net::TcpStream::connect((host.as_str(), port)).await.expect("connect");
    let name = rustls::pki_types::ServerName::try_from(required("TLS13_NAME")).expect("tls name");
    let tls = tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(name, stream)
        .await
        .expect("handshake");
    tls.get_ref().1.protocol_version()
}

fn client_policy(tls: TlsPolicy) -> ClientPolicy {
    ClientPolicy {
        tls_policy: Some(tls),
        timeout: TIMEOUT_MS,
        fail_if_not_connected: true,
        ..ClientPolicy::default()
    }
}

fn seed() -> Vec<Host> {
    let host = env::var("TLS13_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = required("TLS13_PORT").parse().expect("TLS13_PORT");
    vec![Host::new_tls(&host, &required("TLS13_NAME"), port)]
}

fn namespace() -> String {
    env::var("TLS13_NAMESPACE").unwrap_or_else(|_| "test".to_string())
}

/// The error and its cause chain.
fn messages(error: &Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.cause();
    while let Some(e) = cause {
        text.push_str(" <- ");
        text.push_str(&e.to_string());
        cause = e.cause();
    }
    text
}

fn key(name: &str) -> Key {
    Key::new(namespace(), "tls13", Value::from(name)).expect("key")
}

/// Writes and reads back `count` records from eight tasks at once.
async fn load(client: &Client, tag: &str, count: usize) -> Result<(), String> {
    let mut tasks = Vec::new();
    for worker in 0..8 {
        let (client, tag) = (client.clone(), tag.to_string());
        tasks.push(tokio::spawn(async move {
            for i in 0..count / 8 {
                let key = key(&format!("{tag}-{worker}-{i}"));
                let value = Value::from(i as i64);
                client
                    .put(&WritePolicy::default(), &key, &[Bin::new("v", value.clone())])
                    .await
                    .map_err(|e| messages(&e))?;
                let record = client
                    .get(&ReadPolicy::default(), &key, Bins::All)
                    .await
                    .map_err(|e| messages(&e))?;
                if record.bins.get("v") != Some(&value) {
                    return Err(format!("record {worker}-{i} did not round-trip"));
                }
            }
            Ok(())
        }));
    }
    for task in tasks {
        task.await.expect("load task")?;
    }
    Ok(())
}

/// Connects with `versions` and runs a load. `Err` holds the failure.
async fn connect_and_load(tag: &str, versions: Option<&[&'static SupportedProtocolVersion]>) -> Result<(), String> {
    let policy = client_policy(tls_policy("client", versions));
    let client = Client::new(&policy, &seed()).await.map_err(|e| messages(&e))?;
    let loaded = load(&client, tag, 400).await;
    client.close().await.expect("close");
    loaded
}

/// R15. An application that sets only the CA and its certificate uses the
/// version the server picks: TLS 1.3 against a server that allows nothing
/// else, TLS 1.2 against a server without TLS 1.3, with no errors.
#[test]
fn default_settings_use_the_version_the_server_picks() {
    let Some((tls12, tls13)) = server() else { return };
    runtime().block_on(async {
        let outcome = connect_and_load("default", None).await;
        let version = negotiated(tls_config("client", None)).await;
        println!("TLS13-RESULT check=R15 server12={tls12} server13={tls13} version={version:?} outcome={outcome:?}");
        outcome.expect("the default settings connect and run a load with no errors");
        // The newest version both ends allow.
        let expected = if tls13 { rustls::ProtocolVersion::TLSv1_3 } else { rustls::ProtocolVersion::TLSv1_2 };
        assert_eq!(version, Some(expected), "the default settings did not pick the newest version the server allows");
    });
}

/// R16. A client limited to one version connects only to a server that
/// allows it, and fails with a TLS protocol error otherwise. A client with
/// both set connects to either server.
#[test]
fn a_client_limited_to_one_version_connects_only_where_it_is_allowed() {
    let Some((tls12, tls13)) = server() else { return };
    runtime().block_on(async {
        for (name, versions, allowed) in [
            ("only13", &[&TLS13][..], tls13),
            ("only12", &[&TLS12][..], tls12),
            ("both", &[&TLS12, &TLS13][..], true),
        ] {
            let outcome = connect_and_load(name, Some(versions)).await;
            println!("TLS13-RESULT check=R16 client={name} server12={tls12} server13={tls13} outcome={outcome:?}");
            match (allowed, outcome) {
                (true, Ok(())) => {}
                (true, Err(e)) => panic!("{name}: expected to connect: {e}"),
                (false, Ok(())) => panic!("{name}: connected over a version the server does not allow"),
                (false, Err(e)) => {
                    let text = e.to_lowercase();
                    assert!(
                        text.contains("protocolversion") || text.contains("protocol version") || text.contains("incompatible"),
                        "{name}: not a TLS protocol error: {e}"
                    );
                }
            }
        }
    });
}

/// What the burst of R17 did.
#[derive(Default)]
struct Burst {
    ok: AtomicUsize,
    failed: AtomicUsize,
    /// Keys of the writes reported in doubt.
    in_doubt: Mutex<Vec<String>>,
    /// Failures by result code and doubt, with one message of each.
    kinds: Mutex<std::collections::BTreeMap<String, (usize, String)>>,
}

/// R17. With access control off, a client whose certificate is put on the
/// server's blacklist goes on over the connections it has, and every
/// connection it opens from then on is refused. Over TLS 1.3 the client
/// learns of the refusal only when it reads the answer to the first command
/// it sent on the connection, which the server never read. No write may be
/// reported in doubt unless the server has it.
#[test]
fn a_rejected_certificate_leaves_no_write_in_doubt_that_the_server_never_read() {
    let Some((tls12, tls13)) = server() else { return };
    runtime().block_on(async {
        let client = Client::new(&client_policy(tls_policy("client", None)), &seed())
            .await
            .unwrap_or_else(|e| panic!("client: {}", messages(&e)));
        // Reads what the server has, with a certificate that is not refused.
        let checker = Client::new(&client_policy(tls_policy("checker", None)), &seed())
            .await
            .unwrap_or_else(|e| panic!("checker: {}", messages(&e)));

        // A light load, so the client holds a few connections.
        let stop = Arc::new(AtomicBool::new(false));
        let light = tokio::spawn({
            let (client, stop) = (client.clone(), stop.clone());
            async move {
                let mut i = 0_i64;
                while !stop.load(Ordering::SeqCst) {
                    let _ = client.put(&WritePolicy::default(), &key("light"), &[Bin::new("v", Value::from(i))]).await;
                    i += 1;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;

        // The server reads the blacklist again every second
        // (`tls-refresh-period 1`).
        let dir = required("TLS13_DIR");
        let mut blacklist = std::fs::OpenOptions::new()
            .append(true)
            .open(format!("{dir}/blacklist.txt"))
            .expect("blacklist file");
        writeln!(blacklist, "{}", required("TLS13_CLIENT_SERIAL")).expect("blacklist entry");
        drop(blacklist);
        tokio::time::sleep(Duration::from_secs(3)).await;

        // The load rises, and the client opens connections for it.
        let burst = Arc::new(Burst::default());
        let ends = tokio::time::Instant::now() + BURST;
        let mut workers = Vec::new();
        for worker in 0..BURST_WORKERS {
            let (client, burst) = (client.clone(), burst.clone());
            workers.push(tokio::spawn(async move {
                // Longer than the burst: a write on a connection the server
                // accepted is answered, however busy the refused handshakes
                // keep the server, and does not end in a timeout of the
                // client's, which would be in doubt with good reason.
                let mut policy = WritePolicy::default();
                policy.base_policy.total_timeout = BURST_WRITE_TIMEOUT_MS;
                policy.base_policy.socket_timeout = BURST_WRITE_TIMEOUT_MS;
                // One write every `BURST_PACE` at most, so that a run in
                // which writes fail fast does not make more of them: the
                // failures of two runs can be compared.
                let mut pace = tokio::time::interval(BURST_PACE);
                pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let mut i = 0_usize;
                while tokio::time::Instant::now() < ends {
                    pace.tick().await;
                    let name = format!("burst-{worker}-{i}");
                    i += 1;
                    match client.put(&policy, &key(&name), &[Bin::new("v", Value::from(1_i64))]).await {
                        Ok(()) => {
                            burst.ok.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => {
                            burst.failed.fetch_add(1, Ordering::Relaxed);
                            if e.in_doubt() {
                                burst.in_doubt.lock().unwrap().push(name);
                            }
                            let kind = format!("code={:?} in_doubt={}", e.result_code(), e.in_doubt());
                            let mut kinds = burst.kinds.lock().unwrap();
                            kinds.entry(kind).or_insert_with(|| (0, messages(&e))).0 += 1;
                        }
                    }
                }
            }));
        }
        for worker in workers {
            worker.await.expect("burst worker");
        }
        stop.store(true, Ordering::SeqCst);
        light.await.expect("light load");

        // A write in doubt that the server does not have was never read by
        // it: that is the false report.
        let in_doubt = burst.in_doubt.lock().unwrap().clone();
        let mut never_read = 0_usize;
        for name in &in_doubt {
            match checker.get(&ReadPolicy::default(), &key(name), Bins::None).await {
                Ok(_) => {}
                Err(e) if e.matches(&[ResultCode::KeyNotFoundError]) => never_read += 1,
                Err(e) => panic!("checker: {}", messages(&e)),
            }
        }
        let (ok, failed) = (burst.ok.load(Ordering::Relaxed), burst.failed.load(Ordering::Relaxed));
        println!(
            "TLS13-RESULT check=R17 server12={tls12} server13={tls13} ok={ok} failed={failed} in_doubt={} in_doubt_never_read={never_read}",
            in_doubt.len()
        );
        for (kind, (count, sample)) in burst.kinds.lock().unwrap().iter() {
            println!("TLS13-SAMPLE {kind} count={count} {}", sample.replace('\n', " "));
        }
        checker.close().await.expect("close");
        client.close().await.expect("close");

        // The server does refuse the certificate by now.
        let refused = Client::new(&client_policy(tls_policy("client", None)), &seed()).await;
        assert!(refused.is_err(), "the blacklist did not take effect: a new client connected");
        assert_eq!(never_read, 0, "writes were reported in doubt that the server never read");
    });
}
