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
