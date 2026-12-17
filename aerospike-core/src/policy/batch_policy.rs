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

use crate::expressions::Expression;
#[cfg(feature = "dynamic-config")]
use crate::policy::BasePolicyConfig;
use crate::policy::{BasePolicy, Concurrency, PolicyLike};


/// `BatchPolicy` holds the settings of a batch command.
///
/// [`default()`](Self::default) is the default for reads (`max_retries` 2).
/// For a batch that contains writes, deletes or UDF calls, use
/// [`write_default()`](Self::write_default), whose `max_retries` is 0.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "dynamic-config", derive(aerospike_macro::Config))]
pub struct BatchPolicy {
    /// The settings that every command policy has.
    #[cfg_attr(feature = "dynamic-config", config(flatten))]
    pub base_policy: BasePolicy,

    /// How the client asks the nodes of the batch: from the task of the
    /// caller, or from one task for each node. See [`Concurrency`].
    ///
    /// Default: `Parallel`
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub concurrency: Concurrency,

    /// Lets the server process the batch in the thread that receives it,
    /// when the server finds that appropriate. If `false`, the server always
    /// processes the batch in separate threads.
    ///
    /// Inline processing is much faster for batch exists and for batch reads
    /// of small records (1 KB or less for each record) on in-memory
    /// namespaces. The server does not process a batch inline on disk-based
    /// namespaces, whatever this field says.
    ///
    /// Inline processing can be unfair to other commands, because the server
    /// can process the whole batch before it starts the next command.
    ///
    /// Default: true
    pub allow_inline: bool,

    /// Lets the server process the batch in the thread that receives it, for
    /// SSD namespaces. If `false`, the server always processes the batch in
    /// separate service threads. A server before 6.0 ignores this field.
    ///
    /// Inline processing can be unfair to other commands, because the server
    /// can process the whole batch before it starts the next command.
    ///
    /// Default: false
    pub allow_inline_ssd: bool, // = false

    /// Whether the server tries every key of the batch after an error of one
    /// key.
    ///
    /// If `true`, the server tries every key, whatever errors the keys before
    /// it had. An error of a node, such as a timeout, stops the keys of that
    /// node. The keys of the other nodes still run.
    ///
    /// If `false`, the server stops the batch on its node at most errors of
    /// a key. `ResultCode::KeyNotFoundError` and `ResultCode::FilteredOut`
    /// never stop the batch. The client never stops the batch on an error of
    /// a node, whatever the [`Concurrency`]: the keys of the other nodes
    /// still run.
    ///
    /// A server before 6.0 does not support this field and uses `false`.
    ///
    /// Default: true
    pub respond_all_keys: bool, //= true;
}

impl BatchPolicy {
    /// Creates a new batch policy instance.
    pub fn new() -> Self {
        BatchPolicy::default()
    }

    /// The default policy for a batch that contains writes. Its `max_retries`
    /// is 0, as in the Java and Go clients, because the server can apply a
    /// retried write twice when the first attempt reached it. Every other
    /// field is the same as in [`default()`](Self::default). Pass it to
    /// [`Client::batch`](crate::Client::batch) when a row is a write, a
    /// delete or a UDF call.
    #[must_use]
    pub fn write_default() -> Self {
        let mut policy = Self::default();
        policy.base_policy.max_retries = 0;
        policy
    }

    /// The filter expression that the server evaluates for every row of the
    /// batch (`base_policy.filter_expression`).
    pub const fn filter_expression(&self) -> Option<&Expression> {
        self.base_policy.filter_expression.as_ref()
    }
}

impl Default for BatchPolicy {
    fn default() -> Self {
        BatchPolicy {
            base_policy: BasePolicy::default(),
            concurrency: Concurrency::Parallel,
            allow_inline: true,
            allow_inline_ssd: false,
            respond_all_keys: true,
        }
    }
}

impl PolicyLike for BatchPolicy {
    fn base(&self) -> &BasePolicy {
        &self.base_policy
    }
}
