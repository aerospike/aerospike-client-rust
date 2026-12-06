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

use aerospike::policy::AdminPolicy;

use crate::common;
use aerospike::{Privilege, PrivilegeCode};
use aerospike_rt::sleep;
use aerospike_rt::time::Duration;

#[aerospike_macro::test]
async fn user_management() {
    if !common::security_enabled().await {
        return;
    }

    const USER_NAME: &str = "test_user";
    const ROLE: &str = "user-admin";

    let client = common::client().await;
    let admin_policy = AdminPolicy::default();

    // drop the user if it potentially exists
    let _ = client.drop_user(&admin_policy, USER_NAME).await;

    /* CREATE USER */
    client
        .create_user(&admin_policy, USER_NAME, "something", &[ROLE])
        .await
        .unwrap();

    sleep(Duration::from_secs(1)).await;

    let users = client.query_users(&admin_policy, None).await.unwrap();
    let user = users.iter().find(|u| u.user == USER_NAME).unwrap();
    assert_eq!(user.roles, vec![ROLE]);

    let users = client
        .query_users(&admin_policy, Some(USER_NAME))
        .await
        .unwrap();
    let user = users.iter().find(|u| u.user == USER_NAME).unwrap();
    assert_eq!(user.roles, vec![ROLE]);

    /* GRANT ROLES */
    client
        .grant_roles(&admin_policy, USER_NAME, &[ROLE])
        .await
        .unwrap();

    sleep(Duration::from_secs(1)).await;

    let users = client
        .query_users(&admin_policy, Some(USER_NAME))
        .await
        .unwrap();
    let user = users.iter().find(|u| u.user == USER_NAME).unwrap();
    assert_eq!(user.roles, vec![ROLE]);

    /* REVOKE ROLES */
    client
        .revoke_roles(&admin_policy, USER_NAME, &[ROLE])
        .await
        .unwrap();

    sleep(Duration::from_secs(1)).await;

    let users = client
        .query_users(&admin_policy, Some(USER_NAME))
        .await
        .unwrap();
    let user = users.iter().find(|u| u.user == USER_NAME).unwrap();
    assert_eq!(user.roles.len(), 0);

    /* DROP USER */
    client.drop_user(&admin_policy, USER_NAME).await.unwrap();

    sleep(Duration::from_secs(1)).await;

    let users = client.query_users(&admin_policy, None).await.unwrap();
    let user = users.iter().find(|u| u.user == USER_NAME);
    assert!(user.is_none());
}

#[aerospike_macro::test]
async fn role_management() {
    if !common::security_enabled().await {
        return;
    }

    let namespace: &str = common::namespace();
    let set_name = common::prop_setname();

    const ROLE: &str = "test-role";

    let admin_policy = AdminPolicy::default();

    let privileges = vec![Privilege::new(
        PrivilegeCode::Read,
        Some(namespace.into()),
        Some(set_name.into()),
    )];

    let client = common::client().await;

    let _ = client.drop_role(&admin_policy, ROLE).await;
    sleep(Duration::from_secs(1)).await;

    /* CREATE ROLE */
    client
        .create_role(&admin_policy, ROLE, &privileges, &[], 1000, 5000)
        .await
        .unwrap();

    sleep(Duration::from_secs(1)).await;

    let roles = client.query_roles(&admin_policy, None).await.unwrap();
    let role = roles.iter().find(|r| r.name == ROLE).unwrap();
    assert_eq!(role.privileges, privileges);
    assert_eq!(role.allowlist.len(), 0);
    assert_eq!(role.read_quota, 1000);
    assert_eq!(role.write_quota, 5000);

    let wpriv = Privilege::new(
        PrivilegeCode::Write,
        Some(namespace.into()),
        Some(set_name.into()),
    );

    /* GRANT PRIVILEGES */
    client
        .grant_privileges(&admin_policy, ROLE, std::slice::from_ref(&wpriv))
        .await
        .unwrap();

    sleep(Duration::from_secs(1)).await;

    let roles = client.query_roles(&admin_policy, None).await.unwrap();
    let role = roles.iter().find(|r| r.name == ROLE).unwrap();
    assert_eq!(role.privileges, vec![privileges[0].clone(), wpriv.clone()]);
    assert_eq!(role.allowlist.len(), 0);
    assert_eq!(role.read_quota, 1000);
    assert_eq!(role.write_quota, 5000);

    /* REVOKE PRIVILEGES */
    client
        .revoke_privileges(&admin_policy, ROLE, std::slice::from_ref(&wpriv))
        .await
        .unwrap();

    sleep(Duration::from_secs(1)).await;

    let roles = client.query_roles(&admin_policy, None).await.unwrap();
    let role = roles.iter().find(|r| r.name == ROLE).unwrap();
    assert_eq!(role.privileges, privileges);
    assert_eq!(role.allowlist.len(), 0);
    assert_eq!(role.read_quota, 1000);
    assert_eq!(role.write_quota, 5000);

    /* REVOKE PRIVILEGES */
    client.drop_role(&admin_policy, ROLE).await.unwrap();
    sleep(Duration::from_secs(1)).await;

    let roles = client.query_roles(&admin_policy, None).await.unwrap();
    let role = roles.iter().find(|r| r.name == ROLE);
    assert!(role.is_none())
}

/// An admin command is written into a buffer that starts at 1024 bytes. A
/// role with 30 scoped privileges and an allowlist of 20 addresses is a
/// command of some 2300 bytes: it is sent whole and read back.
#[aerospike_macro::test]
async fn a_role_larger_than_the_first_admin_buffer_is_created() {
    if !common::security_enabled().await {
        return;
    }

    const ROLE: &str = "test-large-role";

    let namespace: &str = common::namespace();
    let admin_policy = AdminPolicy::default();
    let client = common::client().await;

    let privileges: Vec<Privilege> = (0..30)
        .map(|i| {
            Privilege::new(
                PrivilegeCode::Read,
                Some(namespace.into()),
                Some(format!("{i:02}{}", "s".repeat(58))),
            )
        })
        .collect();
    let addresses: Vec<String> = (0..20).map(|i| format!("10.20.{i}.0/24")).collect();
    let allowlist: Vec<&str> = addresses.iter().map(String::as_str).collect();

    let _ = client.drop_role(&admin_policy, ROLE).await;
    sleep(Duration::from_secs(1)).await;

    client
        .create_role(&admin_policy, ROLE, &privileges, &allowlist, 0, 0)
        .await
        .unwrap();
    sleep(Duration::from_secs(1)).await;

    let roles = client.query_roles(&admin_policy, Some(ROLE)).await.unwrap();
    let role = roles.iter().find(|r| r.name == ROLE).unwrap();
    assert_eq!(role.privileges.len(), privileges.len());
    for privilege in &privileges {
        assert!(role.privileges.contains(privilege), "{privilege:?}");
    }
    assert_eq!(role.allowlist, addresses);

    client.drop_role(&admin_policy, ROLE).await.unwrap();
}

/// The admin protocol counts the roles and the privileges of a command,
/// and measures a role name, in one byte each. What does not fit is refused
/// by the client, nothing is sent, and the next command runs as usual.
#[aerospike_macro::test]
async fn admin_counts_and_lengths_past_a_byte_are_refused() {
    if !common::security_enabled().await {
        return;
    }

    const USER: &str = "test-many-roles";
    const ROLE: &str = "test-many-privileges";

    let namespace: &str = common::namespace();
    let admin_policy = AdminPolicy::default();
    let client = common::client().await;
    let invalid = |err: aerospike::Error| {
        assert!(matches!(err.kind(), aerospike::ErrorKind::InvalidArgument), "{err}");
    };

    let roles = vec!["read"; 256];
    invalid(
        client
            .create_user(&admin_policy, USER, "a-pass-1234", &roles)
            .await
            .unwrap_err(),
    );

    let long = "r".repeat(256);
    invalid(
        client
            .create_user(&admin_policy, USER, "a-pass-1234", &[long.as_str()])
            .await
            .unwrap_err(),
    );

    let privileges: Vec<Privilege> = (0..256)
        .map(|i| {
            Privilege::new(
                PrivilegeCode::Read,
                Some(namespace.into()),
                Some(format!("set{i}")),
            )
        })
        .collect();
    invalid(
        client
            .create_role(&admin_policy, ROLE, &privileges, &[], 0, 0)
            .await
            .unwrap_err(),
    );

    // Nothing was sent: neither exists, and the connections still serve.
    let users = client.query_users(&admin_policy, None).await.unwrap();
    assert!(users.iter().all(|u| u.user != USER));
    let roles = client.query_roles(&admin_policy, None).await.unwrap();
    assert!(roles.iter().all(|r| r.name != ROLE));
}

/// A client of `user` with `password`, on the suite's hosts.
async fn client_of(user: &str, password: &str) -> aerospike::Result<aerospike::Client> {
    let mut policy = common::client_policy().clone();
    policy.set_auth_mode(aerospike::AuthMode::Internal(user.into(), password.into()));
    aerospike::Client::new(&policy, &common::hosts()).await
}

/// Makes `user` anew with `password` and the right to read and write, and
/// waits for the node to know it.
async fn fresh_user(admin: &aerospike::Client, user: &str, password: &str) {
    let policy = AdminPolicy::default();
    let _ = admin.drop_user(&policy, user).await;
    sleep(Duration::from_secs(1)).await;
    admin.create_user(&policy, user, password, &["read-write"]).await.unwrap();
    sleep(Duration::from_secs(1)).await;
}

/// The server changes a user's own password when it is given the one the
/// user has now. A client that changes its password twice gives the first
/// new password the second time, not the one it was made with, and goes on
/// working on the connections it has and on new ones.
#[aerospike_macro::test]
async fn a_user_changes_their_own_password_twice() {
    if !common::security_enabled().await {
        return;
    }
    const USER: &str = "pw_twice";
    let admin = common::client().await;
    let policy = AdminPolicy::default();
    fresh_user(&admin, USER, "first-pass").await;

    let client = client_of(USER, "first-pass").await.unwrap();
    let key = aerospike::as_key!(common::namespace(), "pw_twice", 1);
    let bins = [aerospike::as_bin!("a", 1)];
    let wp = aerospike::WritePolicy::default();
    client.put(&wp, &key, &bins).await.unwrap();

    client.change_password(&policy, USER, "second-pass").await.unwrap();
    sleep(Duration::from_secs(1)).await;
    client.change_password(&policy, USER, "third-pass").await.unwrap();
    sleep(Duration::from_secs(1)).await;

    // The client works on, with more connections than it had.
    let rp = aerospike::ReadPolicy::default();
    let reads = (0..16).map(|_| client.get(&rp, &key, aerospike::Bins::All));
    for read in futures::future::join_all(reads).await {
        read.unwrap();
    }
    // The last password is the user's, and no earlier one.
    client_of(USER, "third-pass").await.unwrap().close().await.unwrap();
    for old in ["first-pass", "second-pass"] {
        assert!(client_of(USER, old).await.is_err(), "{old} still logs in");
    }

    client.close().await.unwrap();
    admin.drop_user(&policy, USER).await.unwrap();
}

/// A node gives a session for a login, and a connection opened later shows
/// the session, not the password. When the session has ended the client logs
/// in again: with the password the user has now, on the node it had before
/// the change too.
///
/// Runs when `AEROSPIKE_SESSION_TTL` gives the node's `session-ttl` in
/// seconds (120 is the shortest a node takes), and waits that long.
#[aerospike_macro::test]
async fn a_changed_password_is_used_when_the_session_has_ended() {
    let Some(ttl) = std::env::var("AEROSPIKE_SESSION_TTL").ok().and_then(|s| s.parse::<u64>().ok()) else {
        return;
    };
    if !common::security_enabled().await {
        return;
    }
    const USER: &str = "pw_session";
    let admin = common::client().await;
    let policy = AdminPolicy::default();
    fresh_user(&admin, USER, "first-pass").await;

    let client = client_of(USER, "first-pass").await.unwrap();
    let key = aerospike::as_key!(common::namespace(), "pw_session", 1);
    let bins = [aerospike::as_bin!("a", 1)];
    let wp = aerospike::WritePolicy::default();
    client.put(&wp, &key, &bins).await.unwrap();
    client.change_password(&policy, USER, "second-pass").await.unwrap();

    sleep(Duration::from_secs(ttl + 10)).await;

    let rp = aerospike::ReadPolicy::default();
    // More reads at once than the client has connections: the new ones log
    // in, and the session they would have shown has ended.
    for _ in 0..3 {
        let reads = (0..32).map(|_| client.get(&rp, &key, aerospike::Bins::All));
        for read in futures::future::join_all(reads).await {
            read.unwrap();
        }
    }
    assert!(client.is_connected(), "the client lost its node");

    client.close().await.unwrap();
    admin.drop_user(&policy, USER).await.unwrap();
}

/// A node that joins the cluster after the user's password was changed is
/// new to the client: it has no session there and logs in with the
/// password, on its tend connection and on each connection of its pool. It
/// is the changed password that it gives.
///
/// Runs when `AEROSPIKE_AWAIT_NODE` gives the seconds to wait for a second
/// node: the test starts on a cluster of one node, prints `READY FOR A NODE`
/// when the password is changed, and whoever runs it then starts the second
/// node.
#[aerospike_macro::test]
async fn a_node_that_joins_after_a_password_change_is_given_the_new_password() {
    let Some(wait) = std::env::var("AEROSPIKE_AWAIT_NODE").ok().and_then(|s| s.parse::<u64>().ok()) else {
        return;
    };
    if !common::security_enabled().await {
        return;
    }
    const USER: &str = "pw_join";
    let admin = common::client().await;
    let policy = AdminPolicy::default();
    fresh_user(&admin, USER, "first-pass").await;

    let client = client_of(USER, "first-pass").await.unwrap();
    assert_eq!(client.nodes().len(), 1, "the test starts on one node");
    client.change_password(&policy, USER, "second-pass").await.unwrap();
    sleep(Duration::from_secs(1)).await;

    eprintln!("READY FOR A NODE");
    let mut waited = 0;
    while client.nodes().len() < 2 {
        assert!(waited < wait, "no second node in {wait} s");
        sleep(Duration::from_secs(1)).await;
        waited += 1;
    }
    let first = admin.nodes()[0].name().to_string();
    let joined = client
        .nodes()
        .into_iter()
        .find(|node| node.name() != first)
        .expect("a node other than the first");
    eprintln!("NODE {} joined after {waited} s", joined.name());

    // A connection of the new node's pool logs in, with no session to show.
    let name = joined.info(&policy, &["node"]).await.expect("the new node refuses the client");
    assert_eq!(name["node"], joined.name());

    // Keys enough that both nodes are asked, at once so that each opens
    // more connections than its first; and again until the new node has
    // taken its partitions and serves them on connections of its own.
    let wp = aerospike::WritePolicy::default();
    let rp = aerospike::ReadPolicy::default();
    let keys: Vec<_> = (0..256).map(|i| aerospike::as_key!(common::namespace(), "pw_join", i)).collect();
    let bins = [aerospike::as_bin!("a", 1)];
    let mut rounds = 0;
    while joined.open_connections() < 4 {
        assert!(rounds < wait, "the new node served nothing in {wait} s");
        for put in futures::future::join_all(keys.iter().map(|key| client.put(&wp, key, &bins))).await {
            put.unwrap_or_else(|err| panic!("round {rounds}: {err}"));
        }
        for get in futures::future::join_all(keys.iter().map(|key| client.get(&rp, key, aerospike::Bins::All))).await {
            get.unwrap_or_else(|err| panic!("round {rounds}: {err}"));
        }
        sleep(Duration::from_secs(1)).await;
        rounds += 1;
    }
    eprintln!("NODE {} has {} connections after {rounds} rounds", joined.name(), joined.open_connections());
    assert_eq!(client.nodes().len(), 2, "the client lost a node");

    client.close().await.unwrap();
    admin.drop_user(&policy, USER).await.unwrap();
}
