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
use crate::policy::{BasePolicy, PolicyLike};
use crate::{CommitLevel, Expiration, GenerationPolicy, RecordExistsAction};

/// `WritePolicy` holds the settings of the write commands.
///
/// Its `max_retries` default is 0, not the 2 of `BasePolicy::default()`.
// A policy is a bag of independent switches; an enum per pair would not read better.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "dynamic-config", derive(aerospike_macro::Config))]
pub struct WritePolicy {
    /// The settings that every command policy has.
    #[cfg_attr(feature = "dynamic-config", config(flatten))]
    pub base_policy: BasePolicy,

    /// What the write does when the record exists already, and when it does
    /// not.
    ///
    /// Default: `RecordExistsAction::Update`
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub record_exists_action: RecordExistsAction,

    /// How the write uses the generation of the record.
    ///
    /// Default: `GenerationPolicy::None` (the generation does not restrict
    /// the write)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub generation_policy: GenerationPolicy,

    /// Which copies of the record the server must write before it answers.
    ///
    /// Default: `CommitLevel::CommitAll` (the server waits for the master
    /// and all the replicas)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub commit_level: CommitLevel,

    /// The expected generation of the record. The generation is the number
    /// of times that the server changed the record, its creation included.
    /// For a write that creates a record, the expected generation is 0.
    ///
    /// Default: 0
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub generation: u32,

    /// The expiration of the record, also known as TTL (time to live): the
    /// number of seconds before the server removes the record.
    ///
    /// Default: `Expiration::NamespaceDefault`
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub expiration: Expiration,

    /// Send the user key with the digest of the key on a write.
    ///
    /// Default: false (the client does not send the user key)
    pub send_key: bool,

    /// For `Client::operate()`, return a result for every operation. Some
    /// operations return no result by default (`operations::lists::clear()`
    /// for example). That makes it hard to find the result of one operation
    /// in the result list of a bin.
    ///
    /// With `respond_per_each_op`, the position of a result in the list of a
    /// bin is the position of its operation among the operations on that
    /// bin. Use it when one `operate` call has several operations on a bin
    /// and some of them return no result by default.
    ///
    /// Default: false
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub respond_per_each_op: bool,

    /// When the command deletes a record, the server keeps a tombstone for
    /// it. The tombstone prevents the return of the deleted record after a
    /// node failure. Aerospike Server Enterprise Edition 3.10+ only.
    ///
    /// Default: false
    pub durable_delete: bool,

    /// The maximum number of records per second that a background query
    /// processes (`Client::query_operate`, `Client::query_execute_udf`).
    /// Every other command ignores it.
    ///
    /// Default: 0 (no limit)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub records_per_second: u32,

    /// Applies the write only when the transaction has not locked the record
    /// yet. When the transaction already holds the lock, the server refuses the
    /// write with [`ResultCode::MrtAlreadyLocked`](crate::ResultCode::MrtAlreadyLocked).
    /// Use it to try a write that is not idempotent again without an abort of
    /// the transaction.
    ///
    /// Default: false
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub on_locking_only: bool,

    /// Write as an XDR client. Some external connectors must act as an XDR
    /// client. If `true`, the client sets the XDR bit of each write.
    ///
    /// Default: false
    pub xdr: bool,
}

impl WritePolicy {
    /// Creates a write policy with this generation and expiration, and the
    /// defaults for every other field.
    pub fn new(gen: u32, exp: Expiration) -> Self {
        Self {
            generation: gen,
            expiration: exp,
            ..WritePolicy::default()
        }
    }

    /// The filter expression, if one is set (`base_policy.filter_expression`).
    pub const fn filter_expression(&self) -> Option<&Expression> {
        self.base_policy.filter_expression.as_ref()
    }
}

impl Default for WritePolicy {
    fn default() -> Self {
        let base_policy = BasePolicy {
            max_retries: 0,
            ..BasePolicy::default()
        };

        WritePolicy {
            base_policy,
            record_exists_action: RecordExistsAction::Update,
            generation_policy: GenerationPolicy::None,
            commit_level: CommitLevel::CommitAll,
            generation: 0,
            expiration: Expiration::NamespaceDefault,
            send_key: false,
            respond_per_each_op: false,
            durable_delete: false,
            records_per_second: 0,
            on_locking_only: false,
            xdr: false,
        }
    }
}

impl PolicyLike for WritePolicy {
    fn base(&self) -> &BasePolicy {
        &self.base_policy
    }
}

#[cfg(test)]
mod tests {
    use crate::policy::{Policy, WritePolicy};

    #[test]
    fn default_write_policy_max_retries_is_zero() {
        let policy = WritePolicy::default();
        assert_eq!(policy.max_retries(), 0);
        assert_eq!(policy.base_policy.max_retries, 0);
    }
}
