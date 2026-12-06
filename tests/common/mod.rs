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

#![allow(dead_code)]

use std::collections::HashMap;
use std::env;

use aerospike::CollectionIndexType;
use aerospike::Task;

use rand::distr::Alphanumeric;
use rand::RngExt;

use tokio::sync::{Mutex, OnceCell};

use aerospike::{AdminPolicy, AuthMode, Client, ClientPolicy, Error, Key, ResultCode, WritePolicy};

#[cfg(feature = "tls")]
use rustls::pki_types::pem::PemObject;
#[cfg(feature = "tls")]
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
#[cfg(feature = "tls")]
use rustls::RootCertStore;

lazy_static! {
    static ref AEROSPIKE_HOSTS: String =
        // env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| String::from("127.0.0.1:tls1:3111"));
        env::var("AEROSPIKE_HOSTS").unwrap_or_else(|_| String::from("127.0.0.1:3000"));
    static ref AEROSPIKE_NAMESPACE: String =
        env::var("AEROSPIKE_NAMESPACE").unwrap_or_else(|_| String::from("test"));
    static ref AEROSPIKE_PROP_SET_NAME: String =
        env::var("AEROSPIKE_PROP_SET_NAME").unwrap_or_else(|_| String::from("test"));
    static ref AEROSPIKE_CLUSTER: Option<String> = env::var("AEROSPIKE_CLUSTER").ok();
    static ref AEROSPIKE_USE_SERVICES_ALTERNATE: bool =
        env::var("AEROSPIKE_USE_SERVICES_ALTERNATE").map(|v| v.trim().eq_ignore_ascii_case("true") || v.trim().eq_ignore_ascii_case("1")).unwrap_or(false);
    /// When set (`AEROSPIKE_CLEANUP=true|1`), the test namespace is fully
    /// cleaned (all secondary indexes dropped + namespace truncated) once,
    /// before the first test touches the server.
    static ref AEROSPIKE_CLEANUP: bool =
        env::var("AEROSPIKE_CLEANUP").map(|v| v.trim().eq_ignore_ascii_case("true") || v.trim().eq_ignore_ascii_case("1")).unwrap_or(false);
}

#[cfg(all(feature = "rt-tokio", not(feature = "rt-async-std")))]
lazy_static! {
    pub static ref RUNTIME: tokio::runtime::Runtime = {
        use tokio::runtime;
        // Integration tests run in parallel (`#[test]` threads). A current-thread runtime
        // must not receive concurrent `block_on` calls from multiple threads.
        runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
    };
}

#[cfg(not(feature = "tls"))]
lazy_static! {
    static ref GLOBAL_CLIENT_POLICY: ClientPolicy = {
        let mut policy = ClientPolicy::default();
        if let Ok(user) = env::var("AEROSPIKE_USER") {
            let password = env::var("AEROSPIKE_PASSWORD").unwrap_or_default();
            policy.set_auth_mode(AuthMode::Internal(user, password));
        }
        policy.cluster_name = AEROSPIKE_CLUSTER.clone();
        policy.use_services_alternate = AEROSPIKE_USE_SERVICES_ALTERNATE.clone();
        policy
    };
}

#[cfg(feature = "tls")]
lazy_static! {
    static ref GLOBAL_CLIENT_POLICY: ClientPolicy = {
        let mut policy = ClientPolicy::default();
        if let Ok(user) = env::var("AEROSPIKE_USER") {
            let password = env::var("AEROSPIKE_PASSWORD").unwrap_or_default();
            policy.set_auth_mode(AuthMode::Internal(user, password));
            policy.cluster_name = AEROSPIKE_CLUSTER.clone();
        }
        policy.use_services_alternate = *AEROSPIKE_USE_SERVICES_ALTERNATE;
        if !no_server_tls() {
            policy.tls_policy = Some(aerospike::TlsPolicy::new(tls_config_no_client_auth()));
        }
        policy
    };
    static ref AEROSPIKE_CACERT_FILE: String =
        env::var("AEROSPIKE_CACERT_FILE").unwrap_or_default();
    static ref AEROSPIKE_KEY_FILE: String = env::var("AEROSPIKE_KEY_FILE").unwrap_or_default();
}

/// True when no TLS server is available at all (CA cert not set).
/// Use this to skip tests that require any TLS connection.
#[cfg(feature = "tls")]
pub fn no_server_tls() -> bool {
    AEROSPIKE_CACERT_FILE.is_empty()
}

/// True when mutual TLS (client certificate auth) is not available.
/// Use this to skip tests that require the client to present a certificate.
/// Satisfied only when both AEROSPIKE_CACERT_FILE and AEROSPIKE_KEY_FILE are
/// set AND the server is started with enable-tls-client-auth: "true".
/// Auto-activates tls_client_auth the moment shared-workflows gains that flag.
#[cfg(feature = "tls")]
pub fn no_mutual_tls() -> bool {
    AEROSPIKE_CACERT_FILE.is_empty() || AEROSPIKE_KEY_FILE.is_empty()
}

pub fn hosts() -> &'static str {
    &AEROSPIKE_HOSTS
}

#[cfg(feature = "tls")]
pub fn tls_config() -> rustls::ClientConfig {
    let mut root_store = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.into(),
    };

    root_store.add_parsable_certificates(
        CertificateDer::pem_file_iter(tls_cacert_file())
            .expect("Cannot open CA file")
            .map(|result| result.unwrap()),
    );

    let client_ca = CertificateDer::from_pem_file(tls_cacert_file()).expect("Cannot open CA file");
    let client_key = PrivateKeyDer::from_pem_file(tls_key_file()).expect("Cannot open Key file");

    rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_client_auth_cert(vec![client_ca], client_key)
        .unwrap()
}

#[cfg(feature = "tls")]
pub fn tls_config_no_client_auth() -> rustls::ClientConfig {
    let mut root_store = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.into(),
    };

    root_store.add_parsable_certificates(
        CertificateDer::pem_file_iter(tls_cacert_file())
            .expect("Cannot open CA file")
            .map(|result| result.unwrap()),
    );

    rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth()
}

#[cfg(feature = "tls")]
pub fn tls_cacert_file() -> &'static str {
    &AEROSPIKE_CACERT_FILE
}

#[cfg(feature = "tls")]
pub fn tls_key_file() -> &'static str {
    &AEROSPIKE_KEY_FILE
}

pub fn namespace() -> &'static str {
    &AEROSPIKE_NAMESPACE
}

pub fn prop_setname() -> &'static str {
    &AEROSPIKE_PROP_SET_NAME
}

pub fn prop_setname_multi() -> String {
    format!("{}-multi", prop_setname())
}

pub fn client_policy() -> &'static ClientPolicy {
    &GLOBAL_CLIENT_POLICY
}

static INDEX_OPS: OnceCell<Mutex<()>> = OnceCell::const_new();

/// The suite's one namespace cleanup, run before any test writes anything.
///
/// **Deliberately a `std::sync::Once` and not a `tokio::sync::OnceCell`.** The
/// cell's `get_or_init` documents that a cancelled or panicking initializer
/// hands the job to another waiter — so a test that died while the truncate was
/// in flight could have a *second* truncate fire later, in the middle of the
/// run, deleting sets that other tests had already loaded. That is not
/// hypothetical: it turned the suite intermittently red, in a different test
/// each time. `Once` cannot do it: other threads block until the closure
/// returns, and a panic poisons the gate rather than re-running it.
static SUITE_CLEANUP: std::sync::Once = std::sync::Once::new();

async fn index_ops() -> &'static Mutex<()> {
    INDEX_OPS.get_or_init(|| async { Mutex::new(()) }).await
}

/// Serialize secondary-index admin work. Parallel tests each create unique indexes; without
/// serialization a reused local server can hit [`ResultCode::IndexMaxCount`].
pub async fn lock_index_ops() -> tokio::sync::MutexGuard<'static, ()> {
    index_ops().await.lock().await
}

/// The Top-K queries of the suite against the tests that set the limit of
/// Top-K jobs. The limit (`order-by-jobs-limit`) is one for the whole node:
/// while a test holds it at 1, the node refuses the Top-K of every other test
/// with FORBIDDEN (22).
static TOP_K_JOBS: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// Held by a test while it runs Top-K queries: no test sets the job limit
/// meanwhile. Any number of tests hold it together.
pub async fn top_k_jobs() -> tokio::sync::RwLockReadGuard<'static, ()> {
    TOP_K_JOBS.read().await
}

/// Held by a test that sets the job limit of the node: no other test runs a
/// Top-K meanwhile.
pub async fn top_k_jobs_limited() -> tokio::sync::RwLockWriteGuard<'static, ()> {
    TOP_K_JOBS.write().await
}

async fn list_indexes(client: &Client, namespace: &str) -> Vec<HashMap<String, String>> {
    let node = client
        .random_node()
        .expect("no nodes available");

    let cmd = format!("sindex-list:namespace={namespace}");
    let res = node
        .info(&AdminPolicy::default(), &[&cmd])
        .await
        .expect("sindex info request failed");

    let sindex_str = res.get(&cmd).map(String::as_str).unwrap_or("");

    sindex_str
        .split(';')
        .map(|entry| {
            entry
                .split(':')
                .filter(|kv| !kv.trim().is_empty())
                .filter_map(|kv| kv.split_once('='))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        })
        .collect()
}

/// Drop every secondary index in `namespace` (best-effort).
pub async fn drop_all_indexes(client: &Client, namespace: &str) {
    let policy = AdminPolicy::default();
    for index in list_indexes(client, namespace).await {
        if index.get("ns").map(String::as_str) != Some(namespace) {
            continue;
        }
        let set = index.get("set").map(String::as_str).unwrap_or("");
        let Some(name) = index.get("indexname") else {
            continue;
        };

        let _ = client.drop_index(&policy, namespace, set, name).await;
    }
}

/// Full namespace cleanup: drop every secondary index and truncate the
/// namespace. Runs automatically before the first test when
/// `AEROSPIKE_CLEANUP=true` (see [`AEROSPIKE_CLEANUP`]); callable directly
/// from tests or tools as well.
pub async fn cleanup(client: &Client, namespace: &str) {
    drop_all_indexes(client, namespace).await;
    // Cut off two seconds in the past rather than "now" (`0`). The truncate
    // runs asynchronously on the server against a fixed last-update-time
    // cutoff, and a test's first write can land in the same millisecond as
    // that cutoff and be swept away with the previous run's data — the
    // `batch_delete_row_shape` flake. Everything older than two seconds is
    // still everything a previous run left behind.
    let before_nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos().saturating_sub(2_000_000_000) as i64)
        .unwrap_or(0);
    match client
        .truncate(&AdminPolicy::default(), namespace, "", before_nanos)
        .await
    {
        Ok(_) => println!("cleanup: truncated namespace {namespace}"),
        Err(e) => println!("cleanup: failed to truncate namespace {namespace}: {e}"),
    }
}

/// Once per test binary, before any test touches the server: refuse to run
/// against a node whose set-name table is nearly full (see
/// [`check_set_capacity`]), then — only when `AEROSPIKE_CLEANUP` is set — drop
/// every index and truncate the namespace. Blocks every caller until done.
///
/// Blocking rather than `async` on purpose: the point is that no test proceeds
/// to write while the truncate is in flight, and an `await` in a cancellable
/// future cannot promise that (see [`SUITE_CLEANUP`]). Called from every entry
/// point that hands out a client, so a test cannot reach the server ahead of it.
pub fn ensure_clean_namespace() {
    SUITE_CLEANUP.call_once(|| {
        // On its own thread: this runs inside a test's runtime, and driving
        // another runtime from a runtime thread panics.
        std::thread::scope(|scope| {
            scope
                .spawn(block_on_cleanup)
                .join()
                .expect("suite prelude panicked");
        });
    });
}

/// The server's set-name table (`AS_SET_MAX_COUNT`), the most a namespace can
/// ever hold: set names are never freed, not even by a truncate. Override with
/// `AEROSPIKE_SET_NAME_CAP` to test the guard.
fn set_name_cap() -> usize {
    env::var("AEROSPIKE_SET_NAME_CAP")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4095)
}

/// Set names one full run of this suite mints (every test writes into a fresh
/// random set): ~420 measured on 2026-10-01, rounded up.
const SET_NAMES_PER_RUN: usize = 500;

/// Fail the whole binary up front, with one message, when the namespace cannot
/// absorb another run's worth of set names. Without this the table fills
/// mid-run and every later test fails with `ParameterError` on its first
/// write, which reads as hundreds of unrelated failures.
pub async fn check_set_capacity(client: &Client, namespace: &str) {
    if env::var("AEROSPIKE_IGNORE_SET_CAPACITY").is_ok() {
        return;
    }
    let cmd = format!("sets/{namespace}");
    let Ok(info) = client.info(&AdminPolicy::default(), &[cmd.as_str()]).await else {
        return; // not fatal: the tests will report their own connection problems
    };
    let used = info
        .get(&cmd)
        .map_or(0, |v| v.split(';').filter(|e| !e.trim().is_empty()).count());
    let cap = set_name_cap();
    assert!(
        used + SET_NAMES_PER_RUN <= cap,
        "namespace `{namespace}` has {used} of {cap} set names in use and a full run mints \
         about {SET_NAMES_PER_RUN} more. Set names are never freed (a truncate keeps them), so \
         this run would exhaust the table and every test after that point would fail with \
         ParameterError on its first write. Recreate the node (or point AEROSPIKE_HOSTS at a \
         fresh one). Set AEROSPIKE_IGNORE_SET_CAPACITY=1 to run anyway."
    );
}

#[cfg(all(feature = "rt-tokio", not(feature = "rt-async-std")))]
fn block_on_cleanup() {
    RUNTIME.block_on(cleanup_the_namespace());
}

#[cfg(feature = "rt-async-std")]
fn block_on_cleanup() {
    futures::executor::block_on(cleanup_the_namespace());
}

/// A client of its own, because the caller's client belongs to the caller's
/// runtime and its futures cannot be driven from this one.
async fn cleanup_the_namespace() {
    let client = match Client::new(&GLOBAL_CLIENT_POLICY, &*AEROSPIKE_HOSTS).await {
        Ok(client) => client,
        Err(e) if *AEROSPIKE_CLEANUP => panic!(
            "AEROSPIKE_CLEANUP is set but the namespace could not be cleaned: \
             could not connect to AEROSPIKE_HOSTS={}: {}",
            hosts(),
            e
        ),
        // No cleanup asked for: let each test report the connection failure
        // in its own words.
        Err(_) => return,
    };

    check_set_capacity(&client, namespace()).await;
    if *AEROSPIKE_CLEANUP {
        cleanup(&client, namespace()).await;
    }

    let _ = client.close().await;
}

pub async fn client() -> Client {
    ensure_clean_namespace();

    let client = Client::new(&GLOBAL_CLIENT_POLICY, &*AEROSPIKE_HOSTS)
        .await
        .unwrap_or_else(|e| {
            panic!(
                "integration tests: could not connect to AEROSPIKE_HOSTS={}: {}\n\
                 Start a node or set AEROSPIKE_HOSTS. For Docker/advertised addresses try \
                 AEROSPIKE_USE_SERVICES_ALTERNATE=true (default in this repo's test common).",
                hosts(),
                e
            );
        });
    client
}

pub async fn singleton_client() -> &'static Client {
    ensure_clean_namespace();

    static SHARED_CLIENT: OnceCell<Client> = OnceCell::const_new();

    SHARED_CLIENT
        .get_or_init(|| async {
            // std::panic::set_hook(Box::new(|info| {
            //     //let stacktrace = Backtrace::capture();
            //     let stacktrace = std::backtrace::Backtrace::force_capture();
            //     println!("Got panic. @info:{}\n@stackTrace:{}", info, stacktrace);
            //     std::process::abort();
            // }));
            // console_subscriber::init();
            insert_bins(namespace(), &prop_setname_multi(), 1000)
                .await
                .unwrap();
            let client = Client::new(&GLOBAL_CLIENT_POLICY, &*AEROSPIKE_HOSTS)
                .await
                .unwrap_or_else(|e| {
                    panic!(
                        "singleton_client: could not connect to AEROSPIKE_HOSTS={}: {}\n\
                         Start a node or set AEROSPIKE_HOSTS; see also AEROSPIKE_USE_SERVICES_ALTERNATE.",
                        hosts(),
                        e
                    );
                });

            client
        })
        .await
}

pub fn rand_str(sz: usize) -> String {
    rand::rng()
        .sample_iter(&Alphanumeric)
        .take(sz)
        .map(char::from)
        .collect()
}

pub async fn enterprise_edition() -> bool {
    let client = client().await;
    let node = client.random_node();
    if node.is_err() {
        return false;
    }

    let node = node.unwrap();
    let edition = node.info(&AdminPolicy::default(), &["edition"]).await;
    if edition.is_err() {
        return false;
    }

    if let Some(edition) = edition.unwrap().get("edition") {
        return edition.to_lowercase().contains("enterprise");
    }

    false
}

static CACHED_ENTERPRISE_EDITION: OnceCell<bool> = OnceCell::const_new();

/// Cached [`enterprise_edition`] for hot loops (e.g. proptests).
pub async fn enterprise_edition_cached() -> bool {
    *CACHED_ENTERPRISE_EDITION
        .get_or_init(|| async { enterprise_edition().await })
        .await
}

/// Returns `true` when the test should be skipped (non-Enterprise server).
pub async fn skip_if_not_enterprise(test_name: &str) -> bool {
    if !enterprise_edition_cached().await {
        eprintln!("Skipping {test_name}: requires Aerospike Enterprise Edition");
        return true;
    }
    false
}

/// True when `err` (including cause-chain wrappers) is a client-side timeout.
pub fn is_timeout_error(err: &Error) -> bool {
    if matches!(err.kind(), aerospike::ErrorKind::Timeout) {
        return true;
    }
    let msg = err.to_string();
    if msg.contains("Client Timeout") || msg.contains("timed out") {
        return true;
    }
    std::error::Error::source(err)
        .and_then(|s| s.downcast_ref::<Error>())
        .is_some_and(is_timeout_error)
}

/// True when `err` (including stream termination / chain wrappers) is index-not-found.
pub fn is_index_not_found(err: &Error) -> bool {
    if err.server_result_code() == Some(ResultCode::IndexNotFound) {
        return true;
    }
    let msg = err.to_string();
    if msg.contains("IndexNotFound") || msg.contains("Index not found") {
        return true;
    }
    std::error::Error::source(err)
        .and_then(|s| s.downcast_ref::<Error>())
        .is_some_and(is_index_not_found)
}

/// Check whether the given namespace is configured with strong-consistency.
/// Returns `false` on any communication error so tests that key off this
/// default to the AP-compatible path.
pub async fn namespace_is_sc(client: &aerospike::Client, ns: &str) -> bool {
    let node = match client.random_node() {
        Ok(n) => n,
        Err(_) => return false,
    };
    let info_key = format!("namespace/{ns}");
    match node.info(&AdminPolicy::default(), &[&info_key]).await {
        Ok(map) => map
            .get(&info_key)
            .map(|info| {
                info.contains("strong-consistency=true")
                    || info.contains("strong-consistency-allow-expunge=true")
            })
            .unwrap_or(false),
        Err(_) => false,
    }
}

/// True when the integration-test namespace uses strong consistency (`info namespace/...`).
/// Expands to an `.await` expression; use only inside `async` functions.
macro_rules! namespace_sc {
    ($client:expr) => {
        $crate::common::namespace_is_sc($client, $crate::common::namespace()).await
    };
}

/// Namespace and host behavior for integration tests. Call [`ServerCapabilities::detect`] once at
/// the start of a test (or module setup), then branch or `return` early instead of scattering
/// probes. Use [`namespace_sc!`] when you need to know if the namespace is SC. Explicit client TTL
/// is orthogonal but commonly disallowed when nsup/TTL rules reject `Expiration::Seconds` writes.
#[derive(Clone, Copy, Debug)]
pub struct ServerCapabilities {
    pub explicit_record_ttl_allowed: bool,
    /// Whether the SC namespace allows non-durable ("expunge") deletes on existing
    /// records. Only meaningful when the namespace is SC; `false` on AP namespaces.
    pub sc_allow_expunge: bool,
}

impl ServerCapabilities {
    pub async fn detect(client: &aerospike::Client) -> Self {
        Self {
            explicit_record_ttl_allowed: explicit_record_ttl_probe(client).await,
            sc_allow_expunge: sc_allow_expunge_probe(client).await,
        }
    }
}

static CACHED_SERVER_CAPS: OnceCell<ServerCapabilities> = OnceCell::const_new();

/// Cached [`ServerCapabilities::detect`] for the process. Prefer this in hot loops (e.g. proptests)
/// so each case does not re-run the TTL probe or create new `ttlchk*` sets.
pub async fn server_capabilities_cached(client: &Client) -> ServerCapabilities {
    *CACHED_SERVER_CAPS
        .get_or_init(|| async { ServerCapabilities::detect(client).await })
        .await
}

/// Deletes `key` via [`Client::delete`], setting [`WritePolicy::durable_delete`] on
/// strong-consistency namespaces so the delete is allowed; on AP namespaces, `policy` is used
/// unchanged. Use anywhere a durable delete may be required (setup, teardown, or mid-test), not
/// only at the start of a test.
pub async fn delete_durably(
    client: &Client,
    policy: &WritePolicy,
    key: &Key,
) -> aerospike::Result<bool> {
    let mut p = policy.clone();
    if namespace_sc!(client) {
        p.durable_delete = true;
    }
    client.delete(&p, key).await
}

/// Deletes `key` before test setup on AP namespaces. On strong-consistency namespaces a default
/// `delete` often returns [`aerospike::ResultCode::FailForbidden`]; this becomes a no-op and
/// callers should reset record state with `put` (for example `RecordExistsAction::Replace`).
pub async fn delete_for_test_reset(
    client: &Client,
    policy: &WritePolicy,
    key: &Key,
) -> aerospike::Result<bool> {
    if namespace_sc!(client) {
        Ok(false)
    } else {
        client.delete(policy, key).await
    }
}

async fn explicit_record_ttl_probe(client: &aerospike::Client) -> bool {
    let ns = namespace();
    let set_name = format!("ttlchk{}", rand_str(6));
    let key = aerospike::as_key!(ns, &set_name, 0i64);
    let wpolicy = WritePolicy::new(0, aerospike::Expiration::Seconds(60));
    let bins = vec![aerospike::as_bin!("bin", 0i64)];
    match client.put(&wpolicy, &key, &bins).await {
        Ok(()) => {
            let _ = client.delete(&WritePolicy::default(), &key).await;
            true
        }
        Err(e)
            if matches!(
                e.server_result_code(),
                Some(aerospike::ResultCode::FailForbidden | aerospike::ResultCode::ParameterError)
            ) =>
        {
            false
        }
        Err(e) => panic!("explicit TTL probe put: {}", e),
    }
}

/// Reads `strong-consistency-allow-expunge` straight off the server's own
/// `info namespace/{ns}` output -- it's a config value, not something worth a
/// synthetic behavioral probe like `explicit_record_ttl_probe`.
async fn sc_allow_expunge_probe(client: &aerospike::Client) -> bool {
    let node = match client.random_node() {
        Ok(n) => n,
        Err(_) => return false,
    };
    let info_key = format!("namespace/{}", namespace());
    match node.info(&AdminPolicy::default(), &[&info_key]).await {
        Ok(map) => map
            .get(&info_key)
            .map(|info| info.contains("strong-consistency-allow-expunge=true"))
            .unwrap_or(false),
        Err(_) => false,
    }
}

pub async fn security_enabled() -> bool {
    if !enterprise_edition().await {
        return false;
    }

    let client = client().await;
    let roles = client.query_users(&AdminPolicy::default(), None).await;
    if roles.is_err() {
        return false;
    }

    true
}

pub async fn insert_bins(ns: &str, set_name: &str, num_recs: u32) -> aerospike::Result<()> {
    let client = client().await;
    let wp = WritePolicy::default();
    let ap = AdminPolicy::default();

    client
        .truncate(&AdminPolicy::default(), ns, set_name, 0)
        .await
        .expect("should truncate the set");

    let udf_body = r#"
function echo(rec, val)
  return val
end
"#;

    let task = client
        .register_udf(
            &ap,
            udf_body.as_bytes(),
            "test_udf_proptests1.lua",
            aerospike::UdfLang::Lua,
        )
        .await
        .unwrap();
    task.wait_till_complete(None).await.unwrap();

    for i in 0..num_recs {
        let key = aerospike::as_key!(ns, set_name, i);
        let bins = vec![
            aerospike::as_bin!("bin_i", i),
            aerospike::as_bin!("bin_s", rand_str(3)),
        ];

        client
            .put(&wp, &key, &bins)
            .await
            .expect("Initial put failed");
    }

    let apolicy = AdminPolicy::default();
    let _index_guard = lock_index_ops().await;
    let task = client
        .create_index_on_bin(
            &apolicy,
            ns,
            set_name,
            "bin_i",
            &format!("{}_{}_{}", ns, set_name, "bin_i"),
            aerospike::IndexType::Numeric,
            CollectionIndexType::Default,
            None,
        )
        .await
        .expect("Failed to create index for bin_i");
    task.wait_till_complete(None).await.unwrap();

    let task = client
        .create_index_on_bin(
            &apolicy,
            ns,
            set_name,
            "bin_s",
            &format!("{}_{}_{}", ns, set_name, "bin_s"),
            aerospike::IndexType::String,
            CollectionIndexType::Default,
            None,
        )
        .await
        .expect("Failed to create index for bin_s");
    task.wait_till_complete(None).await.unwrap();
    drop(_index_guard);

    Ok(())
}
