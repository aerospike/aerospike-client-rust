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

//! FIPS 140-3 mode. The mode is one switch for the whole process and cannot
//! be turned off, so these tests have a test binary of their own: every one
//! of them runs after `aerospike::fips::enable`.
//!
//! The first tests need no server: where one is named it is a local listener
//! that never answers, which only shows whether the client dialled. The last
//! two run against the Enterprise
//! server `tests/tls/run_fips.sh` starts, which has access control on and
//! asks every client for a certificate. The run arrives as environment
//! variables:
//!
//! - `FIPS_DIR`: directory with `ca.crt` and the client certificates
//!   `admin.crt` / `admin.key` and `fips-user.crt` / `fips-user.key`. The
//!   common name of each is the user it logs in as.
//! - `FIPS_NAME`, `FIPS_HOST`, `FIPS_PORT`, `FIPS_NAMESPACE`: tls name and
//!   address of the server
//!
//! Without `FIPS_DIR` the server tests fail: they never skip, so a run that
//! passes has made the PKI login.

use std::env;
use std::net::TcpListener;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use aerospike::{
    AdminPolicy, AuthMode, Bin, Bins, Client, ClientPolicy, Error, ErrorKind, Host, Key, ReadPolicy,
    ResultCode, TlsPolicy, Value, WritePolicy,
};

const TIMEOUT_MS: u32 = 5000;
/// The user `admin.crt` creates and `fips-user.crt` logs in as.
const PKI_USER: &str = "fips-user";

fn enable_fips() {
    aerospike::fips::enable().expect("FIPS mode");
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

fn security_scheme_not_supported() -> i32 {
    i32::from(u8::from(ResultCode::SecuritySchemeNotSupported))
}

/// A local port that accepts connections and never answers.
fn silent_server() -> (TcpListener, u16) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener");
    listener.set_nonblocking(true).expect("non-blocking");
    let port = listener.local_addr().expect("address").port();
    (listener, port)
}

/// Whether a client has connected to the silent server.
fn dialled(listener: &TcpListener) -> bool {
    match listener.accept() {
        Ok(_) => true,
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(e) => panic!("accept: {e}"),
    }
}

fn required(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("Environment variable {name} is required. Run tests/tls/run_fips.sh"))
}

fn seed() -> Vec<Host> {
    let host = env::var("FIPS_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = required("FIPS_PORT").parse().expect("FIPS_PORT");
    vec![Host::new_tls(&host, &required("FIPS_NAME"), port)]
}

/// A client that logs in as the user whose certificate is `{user}.crt`. The
/// TLS config is built the way an application builds it, with the plain
/// rustls builder.
async fn pki_client(dir: &str, user: &str) -> Result<Client, Error> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(
        CertificateDer::pem_file_iter(format!("{dir}/ca.crt"))
            .expect("CA file")
            .map(|c| c.expect("CA certificate")),
    );
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(format!("{dir}/{user}.crt"))
        .expect("client certificate file")
        .map(|c| c.expect("client certificate"))
        .collect();
    let key = PrivateKeyDer::from_pem_file(format!("{dir}/{user}.key")).expect("client key");
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(certs, key)
        .expect("client certificate and key");
    assert!(config.fips(), "the TLS config of the login is not FIPS");

    let policy = ClientPolicy {
        auth_mode: AuthMode::Pki,
        tls_policy: Some(TlsPolicy::new(config)),
        timeout: TIMEOUT_MS,
        fail_if_not_connected: true,
        ..ClientPolicy::default()
    };
    Client::new(&policy, &seed()).await
}

/// Waits until the server reports `user` with exactly `roles`. The server
/// answers a create before the user and its roles are readable, so the tests
/// act on the user only from here on.
async fn wait_for_user(admin: &Client, user: &str, roles: &[&str]) {
    let policy = AdminPolicy::default();
    let mut seen = admin.query_users(&policy, Some(user)).await;
    for _ in 0..50 {
        if seen.as_ref().is_ok_and(|users| users.len() == 1 && users[0].roles == roles) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        seen = admin.query_users(&policy, Some(user)).await;
    }
    panic!("the server never reported user {user} with roles {roles:?}; last answer: {seen:?}");
}

#[test]
fn enabling_fips_mode_makes_the_plain_rustls_builder_give_a_fips_config() {
    enable_fips();
    // A second call finds the mode on and succeeds.
    enable_fips();

    let config = rustls::ClientConfig::builder()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
    assert!(config.fips());
}

#[test]
fn internal_authentication_is_refused_in_fips_mode_before_any_connection_is_opened() {
    enable_fips();
    let (listener, port) = silent_server();

    let policy = ClientPolicy {
        auth_mode: AuthMode::Internal("worker".into(), "secret".into()),
        ..ClientPolicy::default()
    };
    let err = runtime()
        .block_on(Client::new(&policy, &vec![Host::new("127.0.0.1", port)]))
        .err()
        .expect("a client with internal authentication was made in FIPS mode");

    assert_eq!(err.result_code(), security_scheme_not_supported(), "{err}");
    let message = err.to_string();
    assert!(message.contains("AuthMode::Internal") && message.contains("FIPS"), "{message}");
    assert!(!dialled(&listener), "the client connected to the server");
}

#[test]
fn a_tls_config_on_a_provider_that_is_not_fips_is_refused_in_fips_mode_before_any_connection_is_opened() {
    enable_fips();
    let (listener, port) = silent_server();
    #[allow(deprecated)]
    let ring = std::sync::Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(ring)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
    assert!(!config.fips());

    let policy = ClientPolicy {
        tls_policy: Some(TlsPolicy::new(config)),
        ..ClientPolicy::default()
    };
    let err = runtime()
        .block_on(Client::new(&policy, &vec![Host::new_tls("127.0.0.1", "any", port)]))
        .err()
        .expect("a client with a TLS config that is not FIPS was made in FIPS mode");

    assert!(matches!(err.kind(), ErrorKind::InvalidArgument), "{err}");
    assert!(err.to_string().contains("FIPS crypto provider"), "{err}");
    assert!(!dialled(&listener), "the client connected to the server");
}

/// FIPS mode refuses bcrypt and TLS that is not FIPS. It does not ask for
/// TLS: a client with neither is let through to the server.
#[test]
fn a_client_with_no_tls_and_no_login_is_not_refused_in_fips_mode() {
    enable_fips();
    let (listener, port) = silent_server();

    let policy = ClientPolicy {
        timeout: 500,
        fail_if_not_connected: false,
        ..ClientPolicy::default()
    };
    let runtime = runtime();
    let client = runtime
        .block_on(Client::new(&policy, &vec![Host::new("127.0.0.1", port)]))
        .expect("a client with no TLS and no login was refused in FIPS mode");

    assert!(dialled(&listener), "the client did not connect to the server");
    runtime.block_on(client.close()).expect("close");
}

#[test]
fn a_pki_user_logs_in_over_fips_tls_and_reads_back_what_it_writes() {
    enable_fips();
    let dir = required("FIPS_DIR");
    runtime().block_on(async {
        // `create_pki_user` runs no bcrypt, so FIPS mode allows it.
        let admin = pki_client(&dir, "admin").await.expect("PKI login of admin");
        let admin_policy = AdminPolicy::default();
        let _ = admin.drop_user(&admin_policy, PKI_USER).await;
        admin
            .create_pki_user(&admin_policy, PKI_USER, &["read-write"])
            .await
            .expect("create the PKI user");
        wait_for_user(&admin, PKI_USER, &["read-write"]).await;
        admin.close().await.expect("close");

        let client = pki_client(&dir, PKI_USER).await.expect("PKI login of the new user");
        let namespace = env::var("FIPS_NAMESPACE").unwrap_or_else(|_| "test".to_string());
        let key = Key::new(namespace, "fips", Value::from("pki-login")).expect("key");
        let value = Value::from("written in FIPS mode");
        client
            .put(&WritePolicy::default(), &key, &[Bin::new("v", value.clone())])
            .await
            .expect("put");
        let record = client.get(&ReadPolicy::default(), &key, Bins::All).await.expect("get");
        assert_eq!(record.bins.get("v"), Some(&value));
        client.close().await.expect("close");
    });
}

#[test]
fn the_commands_that_hash_a_password_are_refused_in_fips_mode_and_change_nothing() {
    enable_fips();
    let dir = required("FIPS_DIR");
    runtime().block_on(async {
        let admin = pki_client(&dir, "admin").await.expect("PKI login of admin");
        let policy = AdminPolicy::default();
        let user = "fips-password-user";

        let created = admin.create_user(&policy, user, "secret", &["read"]).await;
        let changed = admin.change_password(&policy, "admin", "changed").await;
        for (command, outcome) in [("create_user", created), ("change_password", changed)] {
            let err = outcome.err().unwrap_or_else(|| panic!("{command} was accepted in FIPS mode"));
            assert_eq!(err.result_code(), security_scheme_not_supported(), "{command}: {err}");
            assert!(err.to_string().contains("bcrypt"), "{command}: {err}");
        }

        let users = admin.query_users(&policy, None).await.expect("query users");
        assert!(users.iter().all(|u| u.user != user), "create_user reached the server");
        admin.close().await.expect("close");
    });
}
