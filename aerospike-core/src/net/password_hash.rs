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

use crate::errors::Result;
use crate::policy::{AuthMode, ClientPolicy};

/// The hash of the client's password, as a node is given it in a login.
///
/// A client has one, shared by its cluster, its nodes and their connection
/// queues. Hashing takes tens of milliseconds, so it is done when the client
/// is made and when the user's password is changed, and never to add a node;
/// and a change reaches every node at once, those already there included.
#[derive(Clone)]
pub struct PasswordHash(Arc<AtomicArc<Option<Login>>>);

/// What a login gives a node for the password: its hash, and with external
/// authentication the password itself, which the server passes on to the
/// directory that knows the user.
#[derive(Clone, PartialEq, Eq)]
pub struct Login {
    pub(crate) hash: String,
    /// `Some` in the external auth modes only.
    pub(crate) clear: Option<String>,
}

/// Neither is printed: with internal authentication the hash is the
/// credential.
impl fmt::Debug for Login {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Login(set)")
    }
}

impl PasswordHash {
    /// Hashes the password of the policy; `None` in an auth mode that has
    /// no password.
    pub(crate) fn of(policy: &ClientPolicy) -> Result<Self> {
        Ok(Self::holding(policy.hashed_pass()?, policy))
    }

    fn holding(hash: Option<String>, policy: &ClientPolicy) -> Self {
        let clear = match &policy.auth_mode {
            AuthMode::External(_, password) | AuthMode::ExternalInsecure(_, password) => Some(password.clone()),
            _ => None,
        };
        Self(Arc::new(AtomicArc::from(hash.map(|hash| Login { hash, clear }))))
    }

    /// As [`of`](Self::of) for a node or a pool a test makes with no
    /// cluster. `ClientPolicy::validate` has proved the password hashable.
    #[cfg(test)]
    pub(crate) fn of_tested(policy: &ClientPolicy) -> Self {
        Self::holding(policy.hashed_pass().ok().flatten(), policy)
    }

    /// The hash to log in with now.
    pub(crate) fn get(&self) -> Option<String> {
        self.login().map(|login| login.hash)
    }

    /// What to log in with now.
    pub(crate) fn login(&self) -> Option<Login> {
        (*self.0.load().clone()).clone()
    }

    /// Takes a new password with the hash the caller has made of it, and
    /// the password itself where the login sends it. One
    /// hash takes tens of milliseconds, and the command that changed the
    /// password has sent this one to the server.
    pub(crate) fn take(&self, password: &str, hash: String) {
        let clear = self.login().and_then(|login| login.clear).map(|_| password.to_owned());
        self.0.store(Arc::new(Some(Login { hash, clear })));
    }

    /// Forgets the hash, when the client is closed.
    pub(crate) fn clear(&self) {
        self.0.store(Arc::new(None));
    }
}

/// For internal authentication the hash is the credential, so it is not
/// printed with the node or the queue that holds it.
impl fmt::Debug for PasswordHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.load().is_some() { "PasswordHash(set)" } else { "PasswordHash(none)" })
    }
}
