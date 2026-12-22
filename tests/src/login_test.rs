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

//! What a client sends to log in with external authentication, as the fake
//! node reads it off the wire. The server gives the password to LDAP and has
//! no use for a hash of it, so the client must not send one (CLIENT-6329).
//! No Aerospike server is needed.
//!
//! What each auth mode sends is tested beside `AdminCommand::write_login`.
//! `External` sends the same as `ExternalInsecure`, but only over TLS, which
//! the fake node does not speak.

use std::time::Duration;

use aerospike::{AuthMode, ClientPolicy};

use super::fake_node::{
    budget, client_policy, client_with, cold, put, Act, Admin, Fake, AUTHENTICATE, LOGIN,
};

/// The ids of the fields of a login.
const USER: u8 = 0;
const CLEAR_PASSWORD: u8 = 4;
const SESSION_TOKEN: u8 = 5;

/// Why a server refuses a session token.
const INVALID_CREDENTIAL: u8 = 65;
const EXPIRED_SESSION: u8 = 66;

fn admin(command: u8, fields: &[(u8, &str)]) -> Admin {
    Admin {
        command,
        fields: fields
            .iter()
            .map(|(id, value)| (*id, (*value).to_string()))
            .collect(),
    }
}

/// `ExternalInsecure`: every login sends the user and the password, and none
/// sends a hash:
///
/// 1. when the client joins the cluster it logs in;
/// 2. a connection it opens later gives the session token the login got, and
///    when the server refuses that as expired or as unknown, the client logs
///    in again.
#[aerospike_macro::test]
async fn external_insecure_logins_send_the_password_and_never_a_hash() {
    let login = admin(LOGIN, &[(USER, "ann"), (CLEAR_PASSWORD, "password")]);
    let token = admin(AUTHENTICATE, &[(USER, "ann"), (SESSION_TOKEN, "token")]);
    let node = Fake::start("A1", Act::Code(0)).await;

    let auth_mode = AuthMode::ExternalInsecure("ann".into(), "password".into());
    let client = client_with(
        &ClientPolicy {
            auth_mode,
            ..client_policy()
        },
        &[&node],
    )
    .await;
    assert_eq!(client.node_names(), ["A1"], "the login is taken");
    let sent = sent_until(&node, &login).await;
    assert!(
        sent.iter().all(|admin| *admin == login || *admin == token),
        "to join: {sent:?}"
    );

    for refusal in [EXPIRED_SESSION, INVALID_CREDENTIAL] {
        put(&client, &budget(5, 0, 0, 0))
            .await
            .0
            .expect("a connection, and with it a token");
        node.take_admins();
        node.refuse_session(refusal);
        cold(&client, &node).await;
        let sent = sent_until(&node, &login).await;
        assert!(sent.contains(&token), "the token is tried first: {sent:?}");
        assert!(
            sent.iter().all(|admin| *admin == login || *admin == token),
            "after a token refused with {refusal}: {sent:?}"
        );
    }
    client.close().await.unwrap();
}

/// The admin commands the node received, up to one that is `awaited`: the
/// client opens its connections in the background.
async fn sent_until(node: &Fake, awaited: &Admin) -> Vec<Admin> {
    let mut sent = Vec::new();
    for _ in 0..500 {
        sent.extend(node.take_admins());
        if sent.contains(awaited) {
            return sent;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{awaited:?} was not sent, only {sent:?}");
}
