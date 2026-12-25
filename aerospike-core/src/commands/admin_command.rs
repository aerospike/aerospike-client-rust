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

#![allow(dead_code)]

use std::convert::TryInto;
use std::str;

use aerospike_rt::sleep;

use crate::cluster::{Cluster, Node};
use crate::commands;
use crate::errors::{Error, Result};
use crate::net::Connection;
use crate::net::Login;
use crate::net::PooledConnection;
use crate::policy::AuthMode;
use crate::ResultCode;
use crate::Role;
use crate::User;
use crate::{AdminPolicy, Privilege};

// Commands
const AUTHENTICATE: u8 = 0;
const CREATE_USER: u8 = 1;
const DROP_USER: u8 = 2;
const SET_PASSWORD: u8 = 3;
const CHANGE_PASSWORD: u8 = 4;
const GRANT_ROLES: u8 = 5;
const REVOKE_ROLES: u8 = 6;
const QUERY_USERS: u8 = 9;
const CREATE_ROLE: u8 = 10;
const DROP_ROLE: u8 = 11;
const GRANT_PRIVILEGES: u8 = 12;
const REVOKE_PRIVILEGES: u8 = 13;
const SET_ALLOWLIST: u8 = 14;
const SET_QUOTAS: u8 = 15;
const QUERY_ROLES: u8 = 16;
const LOGIN: u8 = 20;

// Field IDs
const USER: u8 = 0;
const PASSWORD: u8 = 1;
const OLD_PASSWORD: u8 = 2;
const CREDENTIAL: u8 = 3;
const CLEAR_PASSWORD: u8 = 4;
const SESSION_TOKEN: u8 = 5;
const SESSION_TTL: u8 = 6;
const ROLES: u8 = 10;
const ROLE: u8 = 11;
const PRIVILEGES: u8 = 12;
const WHITELIST: u8 = 13;
const READ_QUOTA: u8 = 14;
const WRITE_QUOTA: u8 = 15;
const READ_INFO: u8 = 16;
const WRITE_INFO: u8 = 17;
const CONNECTIONS: u8 = 18;

// Misc
const MSG_VERSION: i64 = 2;
const MSG_TYPE: i64 = 2;

const HEADER_SIZE: usize = 24;
const HEADER_REMAINING: usize = 16;
const RESULT_CODE: usize = 9;
const FIELD_COUNT_OFFSET: usize = 11;
const QUERY_END: usize = 50;

/// Session credentials returned by a successful `LOGIN`. Subsequent
/// connections can authenticate via `AUTHENTICATE` with this token
/// instead of re-running the full login round-trip.
#[derive(Debug, Clone)]
pub struct SessionInfo {
    pub token: Vec<u8>,
    /// Wall-clock instant (monotonic) at which the token must be considered
    /// expired. We pre-subtract 60 s from the server-reported TTL so the
    /// client retires its copy a minute before the server does.
    pub expiration: aerospike_rt::time::Instant,
}

impl SessionInfo {
    pub fn is_expired(&self) -> bool {
        aerospike_rt::time::Instant::now() >= self.expiration
    }
}

pub struct AdminCommand {}

impl AdminCommand {
    pub const fn new() -> Self {
        AdminCommand {}
    }

    async fn execute(policy: &AdminPolicy, mut conn: PooledConnection) -> Result<()> {
        // Write the message header
        conn.buffer.size_buffer()?;
        let size = conn.buffer.data_offset;
        conn.buffer.reset_offset();
        AdminCommand::write_size(&mut conn, size as i64);

        conn.set_socket_timeout(None, policy.timeout());

        // Send command.
        if let Err(err) = conn.flush().await {
            conn.invalidate();
            return Err(err);
        }

        // read header
        if let Err(err) = conn.read_buffer(HEADER_SIZE).await {
            conn.invalidate();
            return Err(err);
        }

        let result_code = conn.buffer.read_u8(Some(RESULT_CODE))?;
        let result_code = ResultCode::from(result_code);
        if result_code != ResultCode::Ok {
            return Err(Error::server_error(result_code, conn.addr.clone(), None));
        }

        conn.reset_state();

        Ok(())
    }

    async fn read_users(policy: &AdminPolicy, mut conn: PooledConnection) -> Result<Vec<User>> {
        // Write the message header
        conn.buffer.size_buffer()?;
        conn.set_socket_timeout(None, policy.timeout());
        let size = conn.buffer.data_offset;
        conn.buffer.reset_offset();
        AdminCommand::write_size(&mut conn, size as i64);

        // Send command.
        if let Err(err) = conn.flush().await {
            conn.invalidate();
            return Err(err);
        }

        let res = AdminCommand::read_user_blocks(&mut conn).await;
        if let Err(err) = res {
            conn.invalidate();
            return Err(err);
        }

        conn.reset_state();
        res
    }

    async fn read_user_blocks(conn: &mut Connection) -> Result<Vec<User>> {
        let mut users = vec![];

        let mut status = 0;
        while status == 0 {
            conn.read_buffer(8).await?;

            let sz = conn.buffer.read_u64(None)?;
            let receive_size = sz & 0xFFFF_FFFF_FFFF;
            if receive_size > 0 {
                conn.read_buffer(receive_size as usize).await?;

                let (res_status, mut list) = AdminCommand::parse_users(conn, receive_size)?;
                users.append(&mut list);
                status = res_status;
            } else {
                break;
            }
        }

        Ok(users)
    }

    fn parse_users(conn: &mut Connection, receive_size: u64) -> Result<(i8, Vec<User>)> {
        let mut users = vec![];

        while (conn.buffer.data_offset as u64) < receive_size {
            conn.buffer.skip(1)?;
            let result_code = conn.buffer.read_u8(None)?;
            if result_code != 0 {
                if result_code == QUERY_END as u8 {
                    return Ok((-1, users));
                }
                return Err(Error::server_error(
                    ResultCode::from(result_code),
                    conn.addr.clone(),
                    None,
                ));
            }

            let mut user_name = String::new();
            let mut roles = vec![];
            let mut read_info = vec![];
            let mut write_info = vec![];
            let mut conns_in_use = 0;

            conn.buffer.skip(1)?;
            let field_count = conn.buffer.read_u8(None)?;
            conn.buffer.skip(HEADER_REMAINING - 4)?;
            for _ in 0..field_count {
                let (id, len) = conn.buffer.read_field_header()?;
                let start = conn.buffer.data_offset;
                match id {
                    USER => user_name = conn.buffer.read_str(len)?,
                    ROLES => roles = AdminCommand::parse_roles(conn)?,
                    READ_INFO => read_info = AdminCommand::parse_info(conn)?,
                    WRITE_INFO => write_info = AdminCommand::parse_info(conn)?,
                    CONNECTIONS => conns_in_use = conn.buffer.read_u32(None)?,
                    _ => {}
                }
                conn.buffer.end_field(start, len)?;
            }

            if user_name.is_empty() && roles.is_empty() {
                continue;
            }

            let user = User {
                user: user_name,
                roles,
                read_info,
                write_info,
                conns_in_use,
            };

            users.push(user);
        }

        Ok((0, users))
    }

    async fn read_roles(policy: &AdminPolicy, mut conn: PooledConnection) -> Result<Vec<Role>> {
        // Write the message header
        conn.buffer.size_buffer()?;
        conn.set_socket_timeout(None, policy.timeout());
        let size = conn.buffer.data_offset();
        conn.buffer.reset_offset();
        AdminCommand::write_size(&mut conn, size as i64);

        // Send command.
        if let Err(err) = conn.flush().await {
            conn.invalidate();
            return Err(err);
        }

        let res = AdminCommand::read_role_blocks(&mut conn).await;
        if let Err(err) = res {
            conn.invalidate();
            return Err(err);
        }

        conn.reset_state();

        res
    }

    async fn read_role_blocks(conn: &mut Connection) -> Result<Vec<Role>> {
        let mut roles = vec![];

        let mut status = 0;
        while status == 0 {
            conn.read_buffer(8).await?;

            let sz = conn.buffer.read_u64(None)?;
            let receive_size = sz & 0xFFFF_FFFF_FFFF;
            if receive_size > 0 {
                conn.read_buffer(receive_size as usize).await?;
                let (res_status, mut list) = AdminCommand::parse_roles_full(conn, receive_size)?;
                roles.append(&mut list);
                status = res_status;
            } else {
                break;
            }
        }
        Ok(roles)
    }

    fn parse_roles_full(conn: &mut Connection, receive_size: u64) -> Result<(i8, Vec<Role>)> {
        let mut roles = vec![];

        while (conn.buffer.data_offset as u64) < receive_size {
            conn.buffer.skip(1)?;
            let result_code = conn.buffer.read_u8(None)?;

            if result_code != 0 {
                if result_code == QUERY_END as u8 {
                    return Ok((-1, roles));
                }
                return Err(Error::server_error(
                    ResultCode::from(result_code),
                    conn.addr.clone(),
                    None,
                ));
            }

            let mut name = String::new();
            let mut privileges = vec![];
            let mut allowlist = vec![];
            let mut read_quota = 0;
            let mut write_quota = 0;

            conn.buffer.skip(1)?;
            let field_count = conn.buffer.read_u8(None)?;
            conn.buffer.skip(HEADER_REMAINING - 4)?;
            for _ in 0..field_count {
                let (id, len) = conn.buffer.read_field_header()?;
                let start = conn.buffer.data_offset;
                match id {
                    ROLE => name = conn.buffer.read_str(len)?,
                    PRIVILEGES => privileges = AdminCommand::parse_privileges(conn, len)?,
                    WHITELIST => allowlist = AdminCommand::parse_allowlist(conn, len)?,
                    READ_QUOTA => read_quota = conn.buffer.read_u32(None)?,
                    WRITE_QUOTA => write_quota = conn.buffer.read_u32(None)?,
                    _ => {}
                }
                conn.buffer.end_field(start, len)?;
            }

            if name.is_empty() && privileges.is_empty() {
                continue;
            }

            let role = Role {
                name,
                privileges,
                allowlist,
                read_quota,
                write_quota,
            };

            roles.push(role);
        }

        Ok((0, roles))
    }

    pub(crate) fn parse_roles(conn: &mut Connection) -> Result<Vec<String>> {
        let mut roles = vec![];

        let size = conn.buffer.read_u8(None)?;
        for _ in 0..size {
            let len = conn.buffer.read_u8(None)? as usize;
            let role = conn.buffer.read_str(len)?;
            roles.push(role);
        }

        Ok(roles)
    }

    /// Parses a role's privileges field, `len` bytes long. Every read stays
    /// inside the field, and the privileges must fill it exactly: a field
    /// they do not match is a bad response, so a misread privilege can
    /// neither take the role's next field for privileges nor read past the
    /// end of the reply.
    pub(crate) fn parse_privileges(conn: &mut Connection, len: usize) -> Result<Vec<Privilege>> {
        conn.buffer.ensure(len)?;
        let end = conn.buffer.data_offset + len;
        let mut privileges = vec![];

        let size = AdminCommand::field_u8(conn, end)?;
        for _ in 0..size {
            let code = AdminCommand::field_u8(conn, end)?.try_into()?;
            let mut privilege = Privilege {
                code,
                namespace: None,
                set_name: None,
            };

            if privilege.code.can_scope() {
                let len = AdminCommand::field_u8(conn, end)? as usize;
                privilege.namespace = Some(AdminCommand::field_str(conn, end, len)?);
                let len = AdminCommand::field_u8(conn, end)? as usize;
                privilege.set_name = Some(AdminCommand::field_str(conn, end, len)?);
            }

            privileges.push(privilege);
        }

        if conn.buffer.data_offset != end {
            return Err(Error::bad_response(format!(
                "privileges field of {len} bytes ends after {} bytes of privileges",
                len - (end - conn.buffer.data_offset)
            )));
        }
        Ok(privileges)
    }

    /// The next byte of a field that ends at `end`.
    fn field_u8(conn: &mut Connection, end: usize) -> Result<u8> {
        if conn.buffer.data_offset >= end {
            return Err(Error::bad_response("privileges field truncated"));
        }
        conn.buffer.read_u8(None)
    }

    /// The next `len` bytes of a field that ends at `end`, as a string.
    fn field_str(conn: &mut Connection, end: usize, len: usize) -> Result<String> {
        if conn.buffer.data_offset + len > end {
            return Err(Error::bad_response("privileges field truncated"));
        }
        conn.buffer.read_str(len)
    }

    /// The comma-separated allowlist field, `length` bytes long.
    ///
    /// Reads the whole field once and splits it, rather than scanning for separators through the
    /// buffer. The previous version called `Buffer::read_str_until(b',', max)` passing `max` as an
    /// *absolute offset* while that helper took a *count*, so it scanned twice as far as the field
    /// and ran off the end of the reply — a panic on a short buffer, and a UTF-8 error on a long one.
    /// The helper had no other caller and has been removed.
    ///
    /// An empty element is skipped, which is what makes a stray comma harmless rather than an
    /// address of `""`.
    pub(crate) fn parse_allowlist(conn: &mut Connection, length: usize) -> Result<Vec<String>> {
        let field = conn.buffer.read_str(length)?;
        Ok(field
            .split(',')
            .filter(|address| !address.is_empty())
            .map(str::to_owned)
            .collect())
    }

    pub(crate) fn parse_info(conn: &mut Connection) -> Result<Vec<u32>> {
        let size = conn.buffer.read_u8(None)? as usize;
        let mut list = Vec::with_capacity(size);

        for _ in 0..size {
            let val = conn.buffer.read_u32(None)?;
            list.push(val);
        }

        Ok(list)
    }

    /// Run a `LOGIN` round-trip and, on success, return the server-issued
    /// session token + expiration. Subsequent connections in the same
    /// pool can then use [`authenticate_session`](Self::authenticate_session)
    /// to skip the full credential exchange. Returns `None` only when
    /// `auth_mode` is `None` (security disabled at the policy level) or
    /// when the server reports `SecurityNotEnabled`.
    pub(crate) async fn authenticate(
        conn: &mut Connection,
        auth_mode: &AuthMode,
        login: Option<&Login>,
    ) -> Result<Option<SessionInfo>> {
        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        if !AdminCommand::write_login(conn, auth_mode, login)? {
            return Ok(None);
        }

        conn.buffer.size_buffer()?;
        let size = conn.buffer.data_offset;
        conn.buffer.reset_offset();
        AdminCommand::write_size(conn, size as i64);

        conn.flush().await?;
        conn.read_buffer(HEADER_SIZE).await?;
        let result_code = conn.buffer.read_u8(Some(RESULT_CODE))?;
        let field_count = conn.buffer.read_u8(Some(FIELD_COUNT_OFFSET))? as usize;
        let result_code = ResultCode::from(result_code);
        if result_code == ResultCode::SecurityNotEnabled {
            // Drain any trailing body the server still queued, then bail —
            // there's no token to extract on a security-disabled cluster.
            let sz = conn.buffer.read_u64(Some(0))?;
            let receive_size = (sz & 0xFFFF_FFFF_FFFF) as i64 - HEADER_REMAINING as i64;
            if receive_size > 0 {
                conn.read_buffer(receive_size as usize).await?;
            }
            return Ok(None);
        }
        if result_code != ResultCode::Ok {
            return Err(Error::server_error(result_code, conn.addr.clone(), None));
        }

        // Parse the body: each field is `len(u32) | id(u8) | bytes(len-1)`.
        let sz = conn.buffer.read_u64(Some(0))?;
        let receive_size = (sz & 0xFFFF_FFFF_FFFF) as i64 - HEADER_REMAINING as i64;
        if receive_size <= 0 || field_count == 0 {
            return Err(Error::server_error(
                result_code,
                "Failed to retrieve session token".to_string(),
                None,
            ));
        }
        conn.read_buffer(receive_size as usize).await?;
        conn.buffer.reset_offset();

        let mut session_token: Option<Vec<u8>> = None;
        let mut session_expiration: Option<aerospike_rt::time::Instant> = None;
        for _ in 0..field_count {
            let raw_len = conn.buffer.read_u32(None)? as usize;
            if raw_len == 0 {
                break;
            }
            let id = conn.buffer.read_u8(None)?;
            let len = raw_len - 1;
            match id {
                SESSION_TOKEN => {
                    session_token = Some(conn.buffer.read_blob(len)?);
                }
                SESSION_TTL => {
                    // 4-byte big-endian unsigned seconds. Subtract 60s so
                    // the client-side TTL expires just before the server
                    // does — same fudge factor as Java.
                    let seconds_raw = i64::from(conn.buffer.read_u32(None)?);
                    let seconds = seconds_raw - 60;
                    if seconds > 0 {
                        session_expiration = Some(
                            aerospike_rt::time::Instant::now()
                                + std::time::Duration::from_secs(seconds as u64),
                        );
                    }
                    // Skip any remaining bytes from this field.
                    if len > 4 {
                        conn.buffer.skip(len - 4)?;
                    }
                }
                _ => conn.buffer.skip(len)?,
            }
        }

        match (session_token, session_expiration) {
            (Some(token), Some(expiration)) => Ok(Some(SessionInfo { token, expiration })),
            // PKI / hashed_pass-only setups won't return a TTL on every
            // build; fall back to a short default so we at least retry
            // login soon rather than caching a permanent token.
            (Some(token), None) => Ok(Some(SessionInfo {
                token,
                expiration: aerospike_rt::time::Instant::now()
                    + std::time::Duration::from_secs(60 * 60), // 1h default
            })),
            _ => Err(Error::server_error(
                result_code,
                "Failed to retrieve session token".to_string(),
                None,
            )),
        }
    }

    /// Run an `AUTHENTICATE` round-trip using a previously-obtained session
    /// token — much cheaper than a fresh login because no credentials are
    /// exchanged. Returns `Ok(true)` on success, `Ok(false)` when the
    /// server rejects the token (caller should fall back to a full
    /// login), or `Err` on transport / parse errors.
    pub(crate) async fn authenticate_session(
        conn: &mut Connection,
        auth_mode: &AuthMode,
        token: &[u8],
    ) -> Result<bool> {
        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        match auth_mode {
            AuthMode::Internal(ref user, _)
            | AuthMode::External(ref user, _)
            | AuthMode::ExternalInsecure(ref user, _) => {
                AdminCommand::write_header(conn, AUTHENTICATE, 2)?;
                AdminCommand::write_field_str(conn, USER, user)?;
                AdminCommand::write_field_bytes(conn, SESSION_TOKEN, token)?;
            }
            AuthMode::Pki => {
                AdminCommand::write_header(conn, AUTHENTICATE, 1)?;
                AdminCommand::write_field_bytes(conn, SESSION_TOKEN, token)?;
            }
            AuthMode::None => return Ok(true),
        }

        conn.buffer.size_buffer()?;
        let size = conn.buffer.data_offset;
        conn.buffer.reset_offset();
        AdminCommand::write_size(conn, size as i64);

        conn.flush().await?;
        conn.read_buffer(HEADER_SIZE).await?;
        let result_code = conn.buffer.read_u8(Some(RESULT_CODE))?;
        let result_code = ResultCode::from(result_code);
        Ok(result_code == ResultCode::Ok || result_code == ResultCode::SecurityNotEnabled)
    }

    /// Acquire a connection, pacing on `ConnectionPoolEmpty` like the data
    /// commands: a background task is opening the connection, so wait briefly
    /// and retry rather than surface the internal signal. Bounded by
    /// `POOL_EMPTY_MAX_WAITS`.
    async fn get_paced_connection(node: &Node) -> Result<PooledConnection> {
        let mut pool_empty_waits = 0;
        loop {
            match node.get_connection(0) {
                Err(err)
                    if err.is_pool_empty() && pool_empty_waits < commands::POOL_EMPTY_MAX_WAITS =>
                {
                    pool_empty_waits += 1;
                    sleep(commands::POOL_EMPTY_WAIT).await;
                }
                other => return other,
            }
        }
    }

    pub(crate) async fn create_user(
        policy: &AdminPolicy,
        cluster: &Cluster,
        user: &str,
        password: &str,
        roles: &[&str],
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, CREATE_USER, 3)?;
        AdminCommand::write_field_str(&mut conn, USER, user)?;
        AdminCommand::write_field_str(&mut conn, PASSWORD, &AdminCommand::hash_password(password)?)?;
        AdminCommand::write_roles(&mut conn, roles)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn drop_user(
        policy: &AdminPolicy,
        cluster: &Cluster,
        user: &str,
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, DROP_USER, 1)?;
        AdminCommand::write_field_str(&mut conn, USER, user)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn set_password(
        policy: &AdminPolicy,
        cluster: &Cluster,
        user: &str,
        password: &str,
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, SET_PASSWORD, 2)?;
        AdminCommand::write_field_str(&mut conn, USER, user)?;
        AdminCommand::write_field_str(&mut conn, PASSWORD, &AdminCommand::hash_password(password)?)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn change_password(
        policy: &AdminPolicy,
        cluster: &Cluster,
        user: &str,
        password: &str,
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, CHANGE_PASSWORD, 3)?;
        AdminCommand::write_field_str(&mut conn, USER, user)?;
        AdminCommand::write_field_str(&mut conn, OLD_PASSWORD, &AdminCommand::old_password_hash(cluster)?)?;

        // Hashed once: the cluster keeps this hash for its next logins.
        let hash = AdminCommand::hash_password(password)?;
        AdminCommand::write_field_str(&mut conn, PASSWORD, &hash)?;

        AdminCommand::execute(policy, conn).await?;
        cluster.password_changed(user, password, hash);
        Ok(())
    }

    /// Writes the login request for the auth mode into the connection's buffer.
    /// Returns `false` if the mode is `None` and there is no login to send.
    fn write_login(
        conn: &mut Connection,
        auth_mode: &AuthMode,
        login: Option<&Login>,
    ) -> Result<bool> {
        let user = match auth_mode {
            AuthMode::Internal(user, _)
            | AuthMode::External(user, _)
            | AuthMode::ExternalInsecure(user, _) => user,
            AuthMode::Pki => {
                AdminCommand::write_header(conn, LOGIN, 0)?;
                return Ok(true);
            }
            AuthMode::None => return Ok(false),
        };
        let (field, credential) = match login {
            Some(Login {
                clear: Some(password),
                ..
            }) => (CLEAR_PASSWORD, password),
            Some(Login {
                hash: Some(hash), ..
            }) => (CREDENTIAL, hash),
            // The client was closed. Do not fall back to the policy's
            // password: it may have been changed since.
            _ => {
                return Err(Error::client_error(
                    "the auth mode needs a password and the client holds none",
                ))
            }
        };

        AdminCommand::write_header(conn, LOGIN, 2)?;
        AdminCommand::write_field_str(conn, USER, user)?;
        AdminCommand::write_field_str(conn, field, credential)?;
        Ok(true)
    }

    /// The hash of the password the user has now, which the server asks for
    /// before it changes the password.
    ///
    /// It is the hash the cluster logs in with, not one of the policy's
    /// password: the policy keeps the password the client was made with,
    /// which is no longer the user's once it has been changed.
    pub(crate) fn old_password_hash(cluster: &Cluster) -> Result<String> {
        match cluster.client_policy().auth_mode {
            AuthMode::Pki => Err(Error::client_error("Can't change PKI user's password")),
            // None with no user, none in a client that was closed, and none
            // with external authentication: the server keeps no password of
            // such a user and refuses to change it, whatever it is given.
            _ => Ok(cluster.hashed_pass().unwrap_or_default()),
        }
    }

    pub(crate) async fn create_role(
        policy: &AdminPolicy,
        cluster: &Cluster,
        role_name: &str,
        privileges: &[Privilege],
        allowlist: &[&str],
        read_quota: u32,
        write_quota: u32,
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        let mut field_count = 1;
        if !privileges.is_empty() {
            field_count += 1;
        }

        if !allowlist.is_empty() {
            field_count += 1;
        }

        if read_quota > 0 {
            field_count += 1;
        }

        if write_quota > 0 {
            field_count += 1;
        }

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, CREATE_ROLE, field_count)?;
        AdminCommand::write_field_str(&mut conn, ROLE, role_name)?;

        if !privileges.is_empty() {
            AdminCommand::write_privileges(&mut conn, privileges)?;
        }

        if !allowlist.is_empty() {
            AdminCommand::write_allowlist(&mut conn, allowlist)?;
        }

        if read_quota > 0 {
            AdminCommand::write_field_u32(&mut conn, READ_QUOTA, read_quota)?;
        }

        if write_quota > 0 {
            AdminCommand::write_field_u32(&mut conn, WRITE_QUOTA, write_quota)?;
        }

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn drop_role(
        policy: &AdminPolicy,
        cluster: &Cluster,
        role_name: &str,
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, DROP_ROLE, 1)?;
        AdminCommand::write_field_str(&mut conn, ROLE, role_name)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn grant_privileges(
        policy: &AdminPolicy,
        cluster: &Cluster,
        role_name: &str,
        privileges: &[Privilege],
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, GRANT_PRIVILEGES, 2)?;
        AdminCommand::write_field_str(&mut conn, ROLE, role_name)?;
        AdminCommand::write_privileges(&mut conn, privileges)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn revoke_privileges(
        policy: &AdminPolicy,
        cluster: &Cluster,
        role_name: &str,
        privileges: &[Privilege],
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, REVOKE_PRIVILEGES, 2)?;
        AdminCommand::write_field_str(&mut conn, ROLE, role_name)?;
        AdminCommand::write_privileges(&mut conn, privileges)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn set_allowlist(
        policy: &AdminPolicy,
        cluster: &Cluster,
        role_name: &str,
        allowlist: &[&str],
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();

        // An empty allowlist means *clear it*, and the way to say that is to send the role alone —
        // one field, not two with an empty second. Sending an empty allowlist field made the server
        // answer `InvalidAllowlist` (73), so a role's allowlist could be set and never removed.
        let field_count = if allowlist.is_empty() { 1 } else { 2 };
        AdminCommand::write_header(&mut conn, SET_ALLOWLIST, field_count)?;
        AdminCommand::write_field_str(&mut conn, ROLE, role_name)?;
        if !allowlist.is_empty() {
            AdminCommand::write_allowlist(&mut conn, allowlist)?;
        }

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn set_quotas(
        policy: &AdminPolicy,
        cluster: &Cluster,
        role_name: &str,
        read_quota: u32,
        write_quota: u32,
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, SET_QUOTAS, 3)?;
        AdminCommand::write_field_str(&mut conn, ROLE, role_name)?;
        AdminCommand::write_field_u32(&mut conn, READ_QUOTA, read_quota)?;
        AdminCommand::write_field_u32(&mut conn, WRITE_QUOTA, write_quota)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn grant_roles(
        policy: &AdminPolicy,
        cluster: &Cluster,
        user: &str,
        roles: &[&str],
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, GRANT_ROLES, 2)?;
        AdminCommand::write_field_str(&mut conn, USER, user)?;
        AdminCommand::write_roles(&mut conn, roles)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn revoke_roles(
        policy: &AdminPolicy,
        cluster: &Cluster,
        user: &str,
        roles: &[&str],
    ) -> Result<()> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();
        AdminCommand::write_header(&mut conn, REVOKE_ROLES, 2)?;
        AdminCommand::write_field_str(&mut conn, USER, user)?;
        AdminCommand::write_roles(&mut conn, roles)?;

        AdminCommand::execute(policy, conn).await
    }

    pub(crate) async fn query_users(
        policy: &AdminPolicy,
        cluster: &Cluster,
        user: Option<&str>,
    ) -> Result<Vec<User>> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();

        if let Some(user) = user {
            AdminCommand::write_header(&mut conn, QUERY_USERS, 1)?;
            AdminCommand::write_field_str(&mut conn, USER, user)?;
        } else {
            AdminCommand::write_header(&mut conn, QUERY_USERS, 0)?;
        }

        AdminCommand::read_users(policy, conn).await
    }

    pub(crate) async fn query_roles(
        policy: &AdminPolicy,
        cluster: &Cluster,
        role: Option<&str>,
    ) -> Result<Vec<Role>> {
        let node = cluster.get_random_node()?;
        let mut conn = AdminCommand::get_paced_connection(&node).await?;

        conn.buffer.resize_buffer(1024)?;
        conn.buffer.reset_offset();

        if let Some(role) = role {
            AdminCommand::write_header(&mut conn, QUERY_ROLES, 1)?;
            AdminCommand::write_field_str(&mut conn, ROLE, role)?;
        } else {
            AdminCommand::write_header(&mut conn, QUERY_ROLES, 0)?;
        }

        AdminCommand::read_roles(policy, conn).await
    }

    // Utility methods

    fn write_size(conn: &mut Connection, size: i64) {
        // Write total size of message which is the current offset.
        let size = (size - 8) | (MSG_VERSION << 56) | (MSG_TYPE << 48);
        conn.buffer.write_u64(size as u64);
    }

    fn write_header(conn: &mut Connection, command: u8, field_count: u8) -> Result<()> {
        conn.buffer.data_offset = 8;
        conn.buffer.reserve(HEADER_REMAINING)?;
        conn.buffer.write_u8(0);
        conn.buffer.write_u8(0);
        conn.buffer.write_u8(command);
        conn.buffer.write_u8(field_count);

        // Authenticate header is almost all zeros
        for _ in 0..(16 - 4) {
            conn.buffer.write_u8(0);
        }
        Ok(())
    }

    /// The header of a field of `size` bytes, after making room for the
    /// whole field: an admin command is written in one pass into a buffer
    /// nobody sized for it.
    fn write_field_header(conn: &mut Connection, id: u8, size: usize) -> Result<()> {
        let declared = u32::try_from(size + 1)
            .map_err(|_| Error::invalid_argument(format!("An admin field of {size} bytes")))?;
        conn.buffer.reserve(4 + size + 1)?;
        conn.buffer.write_u32(declared);
        conn.buffer.write_u8(id);
        Ok(())
    }

    /// A count or a length that the admin protocol carries in one byte.
    fn byte_of(count: usize, what: &str) -> Result<u8> {
        u8::try_from(count).map_err(|_| {
            Error::invalid_argument(format!("{what}: {count} (at most {})", u8::MAX))
        })
    }

    fn write_field_str(conn: &mut Connection, id: u8, s: &str) -> Result<()> {
        AdminCommand::write_field_header(conn, id, s.len())?;
        conn.buffer.write_str(s);
        Ok(())
    }

    fn write_field_u32(conn: &mut Connection, id: u8, v: u32) -> Result<()> {
        AdminCommand::write_field_header(conn, id, 4)?;
        conn.buffer.write_u32(v);
        Ok(())
    }

    fn write_field_bytes(conn: &mut Connection, id: u8, b: &[u8]) -> Result<()> {
        AdminCommand::write_field_header(conn, id, b.len())?;
        conn.buffer.write_bytes(b);
        Ok(())
    }

    fn write_roles(conn: &mut Connection, roles: &[&str]) -> Result<()> {
        let count = AdminCommand::byte_of(roles.len(), "too many roles")?;
        let mut size = 1;
        for role in roles {
            AdminCommand::byte_of(role.len(), "a role name is too long")?;
            size += role.len() + 1; // size + len
        }

        AdminCommand::write_field_header(conn, ROLES, size)?;
        conn.buffer.write_u8(count);
        for role in roles {
            conn.buffer.write_u8(role.len() as u8);
            conn.buffer.write_str(role);
        }
        Ok(())
    }

    fn write_privileges(conn: &mut Connection, privileges: &[Privilege]) -> Result<()> {
        let count = AdminCommand::byte_of(privileges.len(), "too many privileges")?;
        let mut size = 1; // privileges.len()
        for prev in privileges {
            let code = &prev.code;
            size += 1; // code
            if code.can_scope() {
                if prev.set_name.as_ref().map_or(0, |s| s.trim().len()) > 0
                    && prev.namespace.as_ref().map_or(0, |s| s.trim().len()) == 0
                {
                    return Err(Error::client_error(format!(
                        "admin privilege '{code}' has a set scope with an empty namespace."
                    )));
                }

                // Calculate size: namespace first, then set_name (matching Java client order)
                // Always include both fields (even if empty) - server expects them
                size += 1; // namespace length byte (always present)
                if let Some(ref namespace) = prev.namespace {
                    AdminCommand::byte_of(namespace.len(), "a privilege's namespace is too long")?;
                    size += namespace.len();
                }
                size += 1; // set_name length byte (always present)
                if let Some(ref set_name) = prev.set_name {
                    AdminCommand::byte_of(set_name.len(), "a privilege's set name is too long")?;
                    size += set_name.len();
                }
            } else if prev.namespace.as_ref().map_or(0, std::string::String::len)
                + prev.set_name.as_ref().map_or(0, std::string::String::len)
                > 0
            {
                return Err(Error::client_error(format!(
                    "admin global privilege '{code}' can't have a namespace or set"
                )));
            }
        }

        AdminCommand::write_field_header(conn, PRIVILEGES, size)?;
        conn.buffer.write_u8(count);

        for prev in privileges {
            let code = &prev.code;
            conn.buffer.write_u8(u8::from(code));
            if code.can_scope() {
                // Write namespace first, then set_name (matching Java client order)
                // Always write both fields (even if empty) - server expects them
                if let Some(ref namespace) = prev.namespace {
                    conn.buffer.write_u8(namespace.len() as u8);
                    conn.buffer.write_str(namespace);
                } else {
                    conn.buffer.write_u8(0); // Empty namespace
                }
                if let Some(ref set_name) = prev.set_name {
                    conn.buffer.write_u8(set_name.len() as u8);
                    conn.buffer.write_str(set_name);
                } else {
                    conn.buffer.write_u8(0); // Empty set_name
                }
            }
        }
        Ok(())
    }

    /// The allowlist as one comma-separated field.
    ///
    /// Two bugs lived here, and they cancelled each other's *length* so nothing looked wrong on the
    /// wire — the server simply dropped the allowlist and reported an empty one back:
    ///
    /// - The field was tagged `SET_ALLOWLIST`, which is a **command** code. As a field id 14 means
    ///   `READ_QUOTA`, so the addresses arrived where a quota was expected.
    /// - `comma` was left `true` by the size loop, so the write loop emitted a **leading** comma —
    ///   which the seeded `size = 1` then accounted for, hiding the mistake.
    fn write_allowlist(conn: &mut Connection, allowlist: &[&str]) -> Result<()> {
        // The commas are the separators, so there is one fewer of them than there are addresses.
        let size: usize = allowlist.iter().map(|address| address.len()).sum::<usize>()
            + allowlist.len().saturating_sub(1);

        AdminCommand::write_field_header(conn, WHITELIST, size)?;

        for (index, address) in allowlist.iter().enumerate() {
            if index > 0 {
                conn.buffer.write_u8(b',');
            }
            conn.buffer.write_str(address);
        }
        Ok(())
    }

    /// Hash and return the password.
    pub fn hash_password(password: &str) -> Result<String> {
        #[cfg(test)]
        PASSWORD_HASHES.with(|count| count.set(count.get() + 1));
        bcrypt::hash_with_salt(password, PASSWORD_HASH_COST, PASSWORD_SALT)
            .map(|parts| parts.format_for_version(bcrypt::Version::TwoA))
            .map_err(Error::password_hash_failed)
    }
}

#[cfg(test)]
thread_local! {
    /// How many passwords this thread has hashed: a test reads it before and
    /// after a step to tell that the step hashed none.
    pub(crate) static PASSWORD_HASHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The salt every Aerospike client hashes passwords with, so the server
/// compares hashes rather than clear text: `7EqJtq98hPqEX7fNZaFWoO` in
/// bcrypt's base64 alphabet, decoded to the raw 16 bytes the hasher takes.
const PASSWORD_SALT: [u8; 16] = [
    244, 107, 11, 190, 207, 254, 141, 27, 6, 103, 216, 79, 109, 193, 216, 169,
];

/// bcrypt cost (2^10 rounds), fixed by the server-side format.
const PASSWORD_HASH_COST: u32 = 10;

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::{AdminCommand, PASSWORD_HASHES};
    use crate::net::Login;
    use crate::policy::AuthMode;

    /// Known answers produced by the previous hasher (`pwhash 1.0`) with the
    /// same salt, cost and `$2a$` variant; the server stores exactly these.
    #[test]
    fn password_hashes_are_the_aerospike_bcrypt_format() {
        for (password, expected) in [
            ("", "$2a$10$7EqJtq98hPqEX7fNZaFWoOLCkFexA7A9eoJ0Ew.mTDdk.E60D.9zS"),
            ("password", "$2a$10$7EqJtq98hPqEX7fNZaFWoOqUH6KN8IKy3Yk5Kz..RHGKNAUCoP/LG"),
            ("aerospike", "$2a$10$7EqJtq98hPqEX7fNZaFWoOg3vLO9BrDMi.IgzR5fG6wXhnUUDTrIG"),
            ("p@ss w\u{f6}rd", "$2a$10$7EqJtq98hPqEX7fNZaFWoOvOHC3TQiAAgdPnOsxztx/kKSmQ9nwIm"),
            (
                "a-very-long-password-that-exceeds-the-72-byte-bcrypt-limit-by-a-fair-margin-xyz",
                "$2a$10$7EqJtq98hPqEX7fNZaFWoOTJRN/01vjjPR6EbpF8dZ1pUhRxgu35a",
            ),
        ] {
            assert_eq!(AdminCommand::hash_password(password).unwrap(), expected, "{password:?}");
        }
    }

    /// One query-roles reply record: the role name, then its privileges as
    /// the server writes them, a namespace and set only for a scoped code.
    fn role_record(name: &str, privileges: &[(u8, Option<(&str, &str)>)]) -> Vec<u8> {
        let mut body = vec![u8::try_from(privileges.len()).unwrap()];
        for (code, scope) in privileges {
            body.push(*code);
            if let Some((namespace, set)) = scope {
                body.push(u8::try_from(namespace.len()).unwrap());
                body.extend_from_slice(namespace.as_bytes());
                body.push(u8::try_from(set.len()).unwrap());
                body.extend_from_slice(set.as_bytes());
            }
        }
        let mut record = vec![0, 0, 0, 2];
        record.extend_from_slice(&[0; super::HEADER_REMAINING - 4]);
        for (id, data) in [(super::ROLE, name.as_bytes()), (super::PRIVILEGES, &body[..])] {
            record.extend_from_slice(&u32::try_from(data.len() + 1).unwrap().to_be_bytes());
            record.push(id);
            record.extend_from_slice(data);
        }
        record
    }

    async fn parse(reply: Vec<u8>) -> crate::errors::Result<Vec<crate::Role>> {
        let mut conn = crate::net::Connection::new(
            &crate::Host::new("127.0.0.1", 0),
            &crate::ClientPolicy::default(),
            None,
        )
        .await?;
        let size = reply.len() as u64;
        conn.buffer.data_buffer = reply;
        conn.buffer.data_offset = 0;
        AdminCommand::parse_roles_full(&mut conn, size).map(|(_, roles)| roles)
    }

    /// Server 8.2.1 with `--preview backup-restore` reports backup-admin (5)
    /// and restore-admin (6): global codes, so the server writes no
    /// namespace or set for them, and the privilege after them still parses.
    #[aerospike_macro::test]
    async fn backup_and_restore_admin_parse_as_global_privileges() {
        use crate::{Privilege, PrivilegeCode};

        let mut reply = role_record("backup-operator", &[(5, None), (10, Some(("test", "")))]);
        reply.extend(role_record("restore-operator", &[(6, None), (13, Some(("test", "s1")))]));
        let roles = parse(reply).await.expect("both roles parse");
        assert_eq!(roles.len(), 2);
        assert_eq!(roles[0].name, "backup-operator");
        assert_eq!(
            roles[0].privileges,
            vec![
                Privilege::new(PrivilegeCode::BackupAdmin, None, None),
                Privilege::new(PrivilegeCode::Read, Some("test".into()), Some(String::new())),
            ]
        );
        assert_eq!(roles[1].name, "restore-operator");
        assert_eq!(
            roles[1].privileges,
            vec![
                Privilege::new(PrivilegeCode::RestoreAdmin, None, None),
                Privilege::new(PrivilegeCode::Write, Some("test".into()), Some("s1".into())),
            ]
        );
    }

    /// A code this client has no name for is scoped as the server scopes
    /// it: a code below 10 is global, one from 10 up carries a namespace and
    /// set. Either way the privilege after it parses.
    #[aerospike_macro::test]
    async fn unknown_codes_follow_the_server_scope_rule() {
        use crate::PrivilegeCode;

        let reply = role_record("future", &[(8, None), (40, Some(("test", "s"))), (10, Some(("bar", "")))]);
        let roles = parse(reply).await.expect("the role parses");
        let codes: Vec<(PrivilegeCode, Option<String>)> = roles[0]
            .privileges
            .iter()
            .map(|p| (p.code.clone(), p.namespace.clone()))
            .collect();
        assert_eq!(
            codes,
            vec![
                (PrivilegeCode::Unknown(8), None),
                (PrivilegeCode::Unknown(40), Some("test".into())),
                (PrivilegeCode::Read, Some("bar".into())),
            ]
        );
    }

    /// One reply record of `fields`, each written with the length given,
    /// right or wrong: a field is its length, its id and its data.
    fn record(fields: &[(u32, u8, &[u8])]) -> Vec<u8> {
        let mut record = vec![0, 0, 0, u8::try_from(fields.len()).unwrap()];
        record.extend_from_slice(&[0; super::HEADER_REMAINING - 4]);
        for (len, id, data) in fields {
            record.extend_from_slice(&len.to_be_bytes());
            record.push(*id);
            record.extend_from_slice(data);
        }
        record
    }

    async fn parse_users(reply: Vec<u8>) -> crate::errors::Result<Vec<crate::User>> {
        let mut conn = crate::net::Connection::new(
            &crate::Host::new("127.0.0.1", 0),
            &crate::ClientPolicy::default(),
            None,
        )
        .await?;
        let size = reply.len() as u64;
        conn.buffer.data_buffer = reply;
        conn.buffer.data_offset = 0;
        AdminCommand::parse_users(&mut conn, size).map(|(_, users)| users)
    }

    fn is_bad_response<T>(parsed: &crate::errors::Result<T>) -> bool {
        matches!(parsed, Err(e) if matches!(e.kind(), crate::ErrorKind::BadResponse))
    }

    #[aerospike_macro::test]
    async fn a_user_record_is_read() {
        let reply = record(&[
            (4, super::USER, b"ann"),
            (10, super::ROLES, &[2, 3, b'o', b'p', b's', 3, b'd', b'e', b'v']),
            (10, super::READ_INFO, &[2, 0, 0, 0, 7, 0, 0, 0, 8]),
            (5, super::CONNECTIONS, &[0, 0, 0, 9]),
        ]);
        let users = parse_users(reply).await.expect("a well-formed record");
        assert_eq!(users.len(), 1);
        assert_eq!(users[0].user, "ann");
        assert_eq!(users[0].roles, ["ops", "dev"]);
        assert_eq!(users[0].read_info, [7, 8]);
        assert_eq!(users[0].conns_in_use, 9);
    }

    /// A record of a user and one of a role, damaged in every small way:
    /// the users or the roles it holds, or an error.
    #[aerospike_macro::test]
    async fn any_record_is_read_or_refused() {
        let user = record(&[
            (4, super::USER, b"ann"),
            (10, super::ROLES, &[2, 3, b'o', b'p', b's', 3, b'd', b'e', b'v']),
            (10, super::READ_INFO, &[2, 0, 0, 0, 7, 0, 0, 0, 8]),
            (6, super::WRITE_INFO, &[1, 0, 0, 0, 7]),
            (5, super::CONNECTIONS, &[0, 0, 0, 9]),
        ]);
        assert_eq!(parse_users(user.clone()).await.expect("the user is read").len(), 1);
        for damaged in crate::mangle::mangled(&user) {
            let _ = parse_users(damaged).await;
        }

        let mut role = role_record("ops", &[(0, None), (10, Some(("test", "s1")))]);
        role[3] = 5;
        for (id, data) in [
            (super::WHITELIST, &b"10.0.0.1,10.0.0.2"[..]),
            (super::READ_QUOTA, &[0, 0, 0, 5][..]),
            (super::WRITE_QUOTA, &[0, 0, 0, 6][..]),
        ] {
            role.extend(u32::try_from(data.len() + 1).unwrap().to_be_bytes());
            role.push(id);
            role.extend_from_slice(data);
        }
        let roles = parse(role.clone()).await.expect("the role is read");
        assert_eq!(roles[0].allowlist, ["10.0.0.1", "10.0.0.2"]);
        assert_eq!((roles[0].read_quota, roles[0].write_quota), (5, 6));
        for damaged in crate::mangle::mangled(&role) {
            let _ = parse(damaged).await;
        }
    }

    /// A field's length counts its id, so a field of length 0 is not a
    /// field: the length of its data would be one less than nothing.
    #[aerospike_macro::test]
    async fn a_field_of_no_length_is_refused() {
        assert!(is_bad_response(&parse_users(record(&[(0, super::USER, b"ann")])).await));
        assert!(is_bad_response(&parse(record(&[(0, super::ROLE, b"ops")])).await));
    }

    /// A field ends where its length says: what is read from it may not
    /// take more, and a field of an id the client does not know is skipped
    /// only when all of it is in the reply.
    #[aerospike_macro::test]
    async fn a_field_is_held_to_its_length() {
        // A roles field of one byte that says it holds a role of three.
        let roles = record(&[
            (4, super::USER, b"ann"),
            (2, super::ROLES, &[1]),
            (4, super::USER, &[3, b'b', b'o']),
        ]);
        assert!(is_bad_response(&parse_users(roles).await));
        // A counter field of two bytes, read as four.
        let counter = record(&[(4, super::USER, b"ann"), (3, super::CONNECTIONS, &[0, 9])]);
        assert!(is_bad_response(&parse_users(counter).await));
        // A field of an unknown id, longer than the reply.
        assert!(is_bad_response(&parse_users(record(&[(100, 99, b"")])).await));
        assert!(is_bad_response(&parse(record(&[(100, 99, b"")])).await));

        // A field longer than what the client reads from it is skipped to
        // its end, and the field after it is read from the right place.
        let longer = record(&[
            (7, super::CONNECTIONS, &[0, 0, 0, 9, 1, 1]),
            (4, super::USER, b"ann"),
        ]);
        let users = parse_users(longer).await.expect("a longer field is skipped");
        assert_eq!((users[0].user.as_str(), users[0].conns_in_use), ("ann", 9));
    }

    /// A privileges field whose privileges do not fill it exactly is a bad
    /// response: the parse fails instead of reading the next field, or past
    /// the end of the reply, as privileges.
    #[aerospike_macro::test]
    async fn a_privileges_field_that_does_not_match_its_length_is_refused() {
        // A scoped code with its namespace and set cut off.
        let mut reply = role_record("short", &[(10, Some(("test", "s")))]);
        reply.truncate(reply.len() - 3);
        let len_at = reply.len() - 6 - 1 - 4;
        reply[len_at..len_at + 4].copy_from_slice(&4u32.to_be_bytes());
        let err = parse(reply).await.expect_err("a truncated privilege is refused");
        assert!(matches!(err.kind(), crate::ErrorKind::BadResponse), "{err}");

        // A privilege count larger than the field.
        let mut reply = role_record("count", &[(0, None)]);
        let count_at = reply.len() - 2;
        reply[count_at] = 3;
        let err = parse(reply).await.expect_err("a count past the field is refused");
        assert!(matches!(err.kind(), crate::ErrorKind::BadResponse), "{err}");
    }

    async fn connection() -> crate::net::Connection {
        let mut conn = crate::net::Connection::new(
            &crate::Host::new("127.0.0.1", 0),
            &crate::ClientPolicy::default(),
            None,
        )
        .await
        .unwrap();
        // As every admin command starts.
        conn.buffer.resize_buffer(1024).unwrap();
        conn.buffer.reset_offset();
        conn
    }

    /// The fields of the admin request written into `conn`, read the way
    /// the server reads them: as many as the header counts, each of the
    /// length it declares, ending where the request ends.
    fn written(conn: &crate::net::Connection) -> Vec<(u8, Vec<u8>)> {
        let bytes = &conn.buffer.data_buffer[..conn.buffer.data_offset];
        let count = bytes[11];
        let mut at = super::HEADER_SIZE;
        let mut fields = Vec::new();
        for _ in 0..count {
            let size = u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
            assert!(size >= 1, "a field of size 0");
            fields.push((bytes[at + 4], bytes[at + 5..at + 4 + size].to_vec()));
            at += 4 + size;
        }
        assert_eq!(at, bytes.len(), "the fields end where the request ends");
        fields
    }

    /// An admin command is written into a buffer of 1024 bytes that nobody
    /// sized for it. One that needs more gets more.
    #[aerospike_macro::test]
    async fn an_admin_command_larger_than_its_first_buffer_is_written() {
        use crate::{Privilege, PrivilegeCode};

        let mut conn = connection().await;
        let role = "r".repeat(200);
        let privileges: Vec<Privilege> = (0..200)
            .map(|_| Privilege {
                code: PrivilegeCode::ReadWrite,
                namespace: Some("n".repeat(30)),
                set_name: Some("s".repeat(60)),
            })
            .collect();
        let addresses: Vec<String> = (0..300).map(|i| format!("10.20.{i}.0/24")).collect();
        let allowlist: Vec<&str> = addresses.iter().map(String::as_str).collect();

        AdminCommand::write_header(&mut conn, super::CREATE_ROLE, 3).unwrap();
        AdminCommand::write_field_str(&mut conn, super::ROLE, &role).unwrap();
        AdminCommand::write_privileges(&mut conn, &privileges).unwrap();
        AdminCommand::write_allowlist(&mut conn, &allowlist).unwrap();

        let fields = written(&conn);
        assert_eq!(fields[0], (super::ROLE, role.into_bytes()));
        assert_eq!(fields[1].0, super::PRIVILEGES);
        assert_eq!(fields[1].1.len(), 1 + 200 * (1 + 1 + 30 + 1 + 60));
        assert_eq!(fields[2], (super::WHITELIST, addresses.join(",").into_bytes()));
    }

    /// The fields of the login request a client of this auth mode sends, and
    /// how many times it ran bcrypt to make them.
    async fn login_of(auth_mode: AuthMode) -> (Vec<(u8, Vec<u8>)>, usize) {
        let mut conn = connection().await;
        let before = PASSWORD_HASHES.with(Cell::get);
        let login = Login::of(&auth_mode).unwrap();
        assert!(AdminCommand::write_login(&mut conn, &auth_mode, login.as_ref()).unwrap());
        (written(&conn), PASSWORD_HASHES.with(Cell::get) - before)
    }

    /// `Internal`: the server compares the bcrypt hash with the one it
    /// stores, so the login sends the user and the hash. The password itself
    /// never leaves the client.
    #[aerospike_macro::test]
    async fn internal_login_sends_the_user_and_the_hash_but_not_the_password() {
        let (fields, hashed) = login_of(AuthMode::Internal("ann".into(), "password".into())).await;
        let hash = b"$2a$10$7EqJtq98hPqEX7fNZaFWoOqUH6KN8IKy3Yk5Kz..RHGKNAUCoP/LG";
        assert_eq!(
            fields,
            [
                (super::USER, b"ann".to_vec()),
                (super::CREDENTIAL, hash.to_vec())
            ]
        );
        assert_eq!(hashed, 1);
    }

    /// `External` and `ExternalInsecure`: the server passes the password on
    /// to LDAP and has no use for a hash of it (CLIENT-6329), so the login
    /// sends the user and the password, and bcrypt does not run. The two
    /// modes differ in whether they insist on TLS, not in what they send.
    #[aerospike_macro::test]
    async fn external_login_sends_the_user_and_the_password_but_no_hash() {
        for auth_mode in [
            AuthMode::External("ann".into(), "password".into()),
            AuthMode::ExternalInsecure("ann".into(), "password".into()),
        ] {
            let name = format!("{auth_mode:?}");
            let (fields, hashed) = login_of(auth_mode).await;
            assert_eq!(
                fields,
                [
                    (super::USER, b"ann".to_vec()),
                    (super::CLEAR_PASSWORD, b"password".to_vec())
                ],
                "{name}"
            );
            assert_eq!(hashed, 0, "{name} runs no bcrypt");
        }
    }

    /// `Pki`: the server takes the user from the client's certificate and
    /// refuses a login that carries a credential, so the login has no field,
    /// and bcrypt does not run.
    #[aerospike_macro::test]
    async fn pki_login_sends_no_field_and_runs_no_bcrypt() {
        assert_eq!(login_of(AuthMode::Pki).await, (vec![], 0));
    }

    /// Closing a client logs its user out. Until then a login sends the
    /// user's current password. From then on it fails with nothing written:
    /// the policy still has the password the client was made with, and that
    /// is not sent in its place.
    #[aerospike_macro::test]
    async fn a_user_is_logged_out_once_the_client_is_closed() {
        for auth_mode in [
            AuthMode::Internal("ann".into(), "first".into()),
            AuthMode::External("ann".into(), "first".into()),
            AuthMode::ExternalInsecure("ann".into(), "first".into()),
        ] {
            let name = format!("{auth_mode:?}");
            // With no seed the client opens without a node.
            let policy = crate::ClientPolicy {
                auth_mode: auth_mode.clone(),
                fail_if_not_connected: false,
                ..crate::ClientPolicy::default()
            };
            let cluster = crate::cluster::Cluster::new(policy, &[]).await.unwrap();
            cluster.update_password("ann", "second").unwrap();

            let mut conn = connection().await;
            AdminCommand::write_login(&mut conn, &auth_mode, cluster.login().as_ref()).unwrap();
            let (field, secret) = match auth_mode {
                AuthMode::Internal(..) => (
                    super::CREDENTIAL,
                    AdminCommand::hash_password("second").unwrap(),
                ),
                _ => (super::CLEAR_PASSWORD, "second".to_owned()),
            };
            assert_eq!(
                written(&conn)[1],
                (field, secret.into_bytes()),
                "{name}: while open"
            );

            cluster.close().await.unwrap();

            assert!(cluster.login().is_none(), "{name}: the login is forgotten");
            let mut conn = connection().await;
            let error = AdminCommand::write_login(&mut conn, &auth_mode, cluster.login().as_ref())
                .expect_err("a closed client has nothing to log in with");
            assert!(
                matches!(error.kind(), crate::ErrorKind::Client),
                "{name}: {error}"
            );
            assert_eq!(conn.buffer.data_offset, 0, "{name}: nothing is written");
        }
    }

    /// The clear password of an external login is as long as its user made
    /// it, a token of some kilobytes included.
    #[aerospike_macro::test]
    async fn a_login_with_a_long_password_is_written() {
        let password = "p".repeat(5000);
        let (fields, _) = login_of(AuthMode::External("ann".into(), password.clone())).await;
        assert_eq!(fields[1], (super::CLEAR_PASSWORD, password.into_bytes()));
    }

    /// The admin protocol counts roles and privileges, and measures a role
    /// name, a namespace and a set name, in one byte each. What does not
    /// fit is refused, not sent with the number cut.
    #[aerospike_macro::test]
    async fn a_count_or_a_length_past_one_byte_is_refused() {
        use crate::{Privilege, PrivilegeCode};

        let invalid = |result: crate::errors::Result<()>| {
            matches!(result, Err(err) if matches!(err.kind(), crate::ErrorKind::InvalidArgument))
        };
        let scoped = |namespace: usize, set: usize| Privilege {
            code: PrivilegeCode::Read,
            namespace: Some("n".repeat(namespace)),
            set_name: Some("s".repeat(set)),
        };
        let long = "r".repeat(256);

        for (count, fits) in [(255, true), (256, false), (300, false)] {
            let mut conn = connection().await;
            AdminCommand::write_header(&mut conn, super::GRANT_ROLES, 1).unwrap();
            let roles = vec!["role"; count];
            let result = AdminCommand::write_roles(&mut conn, &roles);
            assert_eq!(result.is_ok(), fits, "{count} roles");
            if fits {
                assert_eq!(written(&conn)[0].1[0] as usize, count);
            } else {
                assert!(invalid(result), "{count} roles");
            }

            let mut conn = connection().await;
            AdminCommand::write_header(&mut conn, super::GRANT_PRIVILEGES, 1).unwrap();
            let privileges = vec![scoped(4, 3); count];
            let result = AdminCommand::write_privileges(&mut conn, &privileges);
            assert_eq!(result.is_ok(), fits, "{count} privileges");
            if fits {
                assert_eq!(written(&conn)[0].1[0] as usize, count);
            } else {
                assert!(invalid(result), "{count} privileges");
            }
        }

        let mut conn = connection().await;
        assert!(invalid(AdminCommand::write_roles(&mut conn, &[long.as_str()])));
        assert!(invalid(AdminCommand::write_privileges(&mut conn, &[scoped(256, 1)])));
        assert!(invalid(AdminCommand::write_privileges(&mut conn, &[scoped(1, 256)])));

        let mut conn = connection().await;
        AdminCommand::write_header(&mut conn, super::GRANT_PRIVILEGES, 1).unwrap();
        AdminCommand::write_privileges(&mut conn, &[scoped(255, 255)]).unwrap();
        assert_eq!(written(&conn)[0].1.len(), 1 + 1 + 1 + 255 + 1 + 255);
    }
}
