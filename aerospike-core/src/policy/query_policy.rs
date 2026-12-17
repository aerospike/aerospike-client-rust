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
use crate::policy::{BasePolicy, Policy, PolicyLike, QueryDuration, StreamPolicy};
use aerospike_rt::time::{Duration, Instant};

/// `QueryPolicy` holds the settings of queries and scans.
///
/// Its defaults differ from `BasePolicy::default()` in two fields:
/// `total_timeout` is 0 (no limit) and `max_retries` is 5.
///
/// # Retries
///
/// A query or scan runs in rounds. When a round fails on some partitions,
/// another round asks the next replica for those partitions only.
/// [`max_retries`](BasePolicy#structfield.max_retries) is the number of rounds after
/// the first. These failures of a node start another round: a timeout, a
/// node that the client cannot reach, `INDEX_NOTFOUND`, `INDEX_NOTREADABLE`
/// and `PARTITION_UNAVAILABLE`. Any other error of a node ends the query
/// with that error, and its cursor is not done. A Top-K query ends at the
/// first error of a node.
///
/// The client refuses [`Replica::Random`](crate::policy::Replica::Random)
/// for a query or scan, with an invalid-argument error, before it asks a
/// node. The server answers a query only from the node that owns the
/// partition.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(feature = "dynamic-config", derive(aerospike_macro::Config))]
pub struct QueryPolicy {
    /// The settings that every command policy has.
    #[cfg_attr(feature = "dynamic-config", config(flatten))]
    pub base_policy: BasePolicy,

    /// The maximum number of nodes that the client asks at the same time.
    /// For example, with 16 nodes in the cluster and `max_concurrent_nodes`
    /// 8, the client asks 8 nodes at the same time. When one node completes,
    /// the client asks the next, until it has asked all 16.
    ///
    /// Default: 0 (the client asks all the nodes at the same time)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub max_concurrent_nodes: usize,

    /// The number of records that the query returns. The client divides this
    /// number by the number of nodes of the query. The query can return less
    /// than `max_records` when the nodes have few records and the counts are
    /// not equal between the nodes.
    ///
    /// Server 4.9 or later.
    ///
    /// Default: 0 (no limit on the record count)
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub max_records: u64,

    /// The number of records that the queue of the query holds. The client
    /// puts the records of all the nodes in one queue, and the caller reads
    /// them from it. When the queue is full, the tasks that read from the
    /// nodes wait until the caller reads records.
    ///
    /// Default: 1024
    pub record_queue_size: usize,

    /// The maximum number of records per second (rps) that each node
    /// returns. Zero means no limit.
    ///
    /// Server 6.0 or later supports `records_per_second` in all primary and
    /// secondary index queries. For a background query, the server
    /// configuration `background-query-max-rps` bounds the value.
    ///
    /// Default: 0
    #[cfg_attr(feature = "dynamic-config", config(skip))]
    pub records_per_second: u32,

    /// The expected duration of the query. The server handles a query in
    /// different ways for different durations. Aggregation queries,
    /// background queries and servers before 6.0 ignore this field.
    ///
    /// Default: `QueryDuration::Long`
    pub expected_duration: QueryDuration,

    /// Whether the query returns bin data. If `false`, the query returns
    /// only the record digests, and the user keys that the server stores.
    ///
    /// `false` removes every bin that the query returns. This includes the
    /// results of the operations set with
    /// [`Statement::set_operations`](crate::Statement::set_operations): the
    /// client still sends the operations and the query still returns the
    /// records, but each record has no bins. The client refuses `false` for
    /// a Top-K query ([`Statement::set_top_k`](crate::Statement::set_top_k))
    /// before it asks a node, because Top-K ranks records by a returned bin.
    ///
    /// Default: `true`
    pub include_bin_data: bool,
}

impl QueryPolicy {
    /// Creates a query policy with the default settings.
    pub fn new() -> Self {
        QueryPolicy::default()
    }

    /// The filter expression, if one is set (`base_policy.filter_expression`).
    pub const fn filter_expression(&self) -> Option<&Expression> {
        self.base_policy.filter_expression.as_ref()
    }
}

impl Default for QueryPolicy {
    fn default() -> Self {
        let mut res = QueryPolicy {
            base_policy: BasePolicy::default(),
            max_concurrent_nodes: 0,
            max_records: 0,
            records_per_second: 0,
            record_queue_size: 1024,
            expected_duration: QueryDuration::Long,
            include_bin_data: true,
        };

        res.base_policy.total_timeout = 0;
        res.base_policy.max_retries = 5;
        res
    }
}

impl PolicyLike for QueryPolicy {
    fn base(&self) -> &BasePolicy {
        &self.base_policy
    }
}

impl StreamPolicy for &QueryPolicy {
    fn max_records(&self) -> Option<u64> {
        if self.max_records > 0 {
            Some(self.max_records)
        } else {
            None
        }
    }
    fn sleep_between_retries(&self) -> Option<Duration> {
        self.base_policy.sleep_between_retries()
    }
    fn deadline(&self) -> Option<Instant> {
        self.base_policy.deadline()
    }
    fn socket_timeout(&self) -> u32 {
        self.base_policy.socket_timeout()
    }
    fn total_timeout(&self) -> u32 {
        self.base_policy.total_timeout
    }
    fn replica(&self) -> crate::policy::Replica {
        self.base_policy.replica
    }
    fn max_retries(&self) -> usize {
        self.base_policy.max_retries
    }
}
