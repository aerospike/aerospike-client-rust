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

use std::fmt;
use std::sync::Arc;

use hazarc::AtomicArc;

use crate::commands::admin_command::AdminCommand;
use crate::errors::Result;
use crate::policy::{AuthMode, ClientPolicy};

/// What the client logs in with: the hash of its password, or with external
/// authentication the password itself.
///
/// A client has one, shared by its cluster, its nodes and their connection
/// queues. Hashing takes tens of milliseconds, so it is done when the client
/// is made and when the user's password is changed, and never to add a node;
/// and a change reaches every node at once, those already there included.
#[derive(Clone)]
pub struct PasswordHash(Arc<AtomicArc<Option<Login>>>);

/// The credential a login sends, by auth mode: exactly one field is `Some`.
#[derive(Clone, PartialEq, Eq)]
pub struct Login {
    /// The bcrypt hash of the password, for internal authentication.
    pub(crate) hash: Option<String>,
    /// The password itself, for external authentication (LDAP).
    pub(crate) clear: Option<String>,
}

impl Login {
    /// The login of an auth mode, `None` without a password; only `Internal` runs bcrypt.
    pub(crate) fn of(auth_mode: &AuthMode) -> Result<Option<Self>> {
        Ok(match auth_mode {
            AuthMode::Internal(_, password) => Some(Self {
                hash: Some(AdminCommand::hash_password(password)?),
                clear: None,
            }),
            AuthMode::External(_, password) | AuthMode::ExternalInsecure(_, password) => {
                Some(Self {
                    hash: None,
                    clear: Some(password.clone()),
                })
            }
            AuthMode::Pki | AuthMode::None => None,
        })
    }
}

/// Not printed: the hash is as much a credential as the password itself.
impl fmt::Debug for Login {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Login(set)")
    }
}

impl PasswordHash {
    /// Holds the [`Login`] of the policy's auth mode.
    pub(crate) fn of(policy: &ClientPolicy) -> Result<Self> {
        Login::of(&policy.auth_mode).map(Self::holding)
    }

    fn holding(login: Option<Login>) -> Self {
        Self(Arc::new(AtomicArc::from(login)))
    }

    /// As [`of`](Self::of) for a node or a pool a test makes with no
    /// cluster. A password bcrypt refuses gives no login.
    #[cfg(test)]
    pub(crate) fn of_tested(policy: &ClientPolicy) -> Self {
        Self::holding(Login::of(&policy.auth_mode).ok().flatten())
    }

    /// The hash to log in with now, `None` when the login has no hash.
    pub(crate) fn get(&self) -> Option<String> {
        self.login().and_then(|login| login.hash)
    }

    /// What to log in with now.
    pub(crate) fn login(&self) -> Option<Login> {
        (*self.0.load().clone()).clone()
    }

    /// Takes a new password, in the form the login sends it. The caller has
    /// the hash already: one takes tens of milliseconds, and the command that
    /// changed the password has sent this one to the server. A client that
    /// was closed stays without a login.
    pub(crate) fn take(&self, password: &str, hash: String) {
        let Some(login) = self.login() else { return };
        let login = if login.clear.is_some() {
            Login {
                hash: None,
                clear: Some(password.to_owned()),
            }
        } else {
            Login {
                hash: Some(hash),
                clear: None,
            }
        };
        self.0.store(Arc::new(Some(login)));
    }

    /// Forgets the login, when the client is closed.
    pub(crate) fn clear(&self) {
        self.0.store(Arc::new(None));
    }
}

/// The login is a credential, so it is not printed with the node or the queue
/// that holds it.
impl fmt::Debug for PasswordHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.load().is_some() { "PasswordHash(set)" } else { "PasswordHash(none)" })
    }
}
