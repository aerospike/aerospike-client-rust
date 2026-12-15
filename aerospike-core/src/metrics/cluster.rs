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

//! The metrics snapshot of the whole cluster.

use std::collections::HashMap;

use super::node_metrics::NodeMetricsSnapshot;

#[cfg(feature = "serialization")]
use serde::Serialize;

/// The statistics of the whole cluster, which [`crate::Client::metrics`]
/// returns.
///
/// In the serialized form, the snapshot of each host is a key next to the
/// `cluster_aggregated_metrics`, `total_nodes` and `open_connections` keys.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serialization", derive(Serialize))]
pub struct ClusterMetrics {
    /// The statistics of each node, by host address.
    #[cfg_attr(feature = "serialization", serde(flatten))]
    pub nodes: HashMap<String, NodeMetricsSnapshot>,

    /// The statistics of all nodes together. It carries the cluster labels.
    #[cfg_attr(
        feature = "serialization",
        serde(rename = "cluster_aggregated_metrics")
    )]
    pub cluster_aggregated: NodeMetricsSnapshot,

    /// The number of active nodes in the cluster.
    #[cfg_attr(feature = "serialization", serde(rename = "total_nodes"))]
    pub total_nodes: usize,

    /// The number of open connections of all nodes (idle, in use, opening or
    /// recovering).
    #[cfg_attr(feature = "serialization", serde(rename = "open_connections"))]
    pub open_connections: u64,

    /// The connections of all nodes that are in use, opening or recovering
    /// (`open_connections - connections_in_pool`). The snapshot reads it live
    /// from the pools, so it can go up or down.
    #[cfg_attr(feature = "serialization", serde(rename = "connections_in_use"))]
    pub connections_in_use: u64,

    /// The idle connections in the pools of all nodes. The snapshot reads it
    /// live.
    #[cfg_attr(feature = "serialization", serde(rename = "connections_in_pool"))]
    pub connections_in_pool: u64,

    /// The connections of all nodes that background timeout-recovery tasks
    /// hold (the `timeout_delay` gauge).
    #[cfg_attr(feature = "serialization", serde(rename = "recover_queue_size"))]
    pub recover_queue_size: u64,

    /// The peer hosts that failed node validation during a tend, counted
    /// over the life of the client while metrics are enabled. A host that
    /// stays unreachable adds one for each tend that tries it.
    #[cfg_attr(feature = "serialization", serde(rename = "nodes_invalid"))]
    pub nodes_invalid: u64,

    /// The number of commands that used all their retries.
    #[cfg_attr(feature = "serialization", serde(rename = "exceeded_max_retries"))]
    pub exceeded_max_retries: u64,

    /// The number of commands that exceeded their total timeout.
    #[cfg_attr(feature = "serialization", serde(rename = "exceeded_total_timeout"))]
    pub exceeded_total_timeout: u64,
}

#[cfg(all(test, feature = "serialization"))]
mod tests {
    use super::*;
    use crate::metrics::MetricsPolicy;
    use std::collections::HashMap;

    #[test]
    fn cluster_metrics_serializes_with_expected_layout() {
        use crate::metrics::PoolGauges;
        let policy = MetricsPolicy::default();
        let mut node = NodeMetricsSnapshot::new(policy.clone());
        node.set_pool_gauges(PoolGauges {
            total: 2,
            in_pool: 1,
            recovering: 0,
        });
        node.set_error_rate(5);
        let mut nodes = HashMap::new();
        nodes.insert("127.0.0.1:3000".to_string(), node);

        let metrics = ClusterMetrics {
            nodes,
            cluster_aggregated: NodeMetricsSnapshot::new(policy),
            total_nodes: 1,
            open_connections: 2,
            connections_in_use: 1,
            connections_in_pool: 1,
            recover_queue_size: 0,
            nodes_invalid: 3,
            exceeded_max_retries: 0,
            exceeded_total_timeout: 0,
        };

        let v = serde_json::to_value(&metrics).unwrap();
        // Per-node entries are flattened at the top level alongside the
        // synthetic keys.
        assert!(v.get("127.0.0.1:3000").is_some());
        assert!(v.get("cluster_aggregated_metrics").is_some());
        assert_eq!(v["total_nodes"], 1);
        assert_eq!(v["open_connections"], 2);
        assert_eq!(v["connections_in_use"], 1);
        assert_eq!(v["connections_in_pool"], 1);
        assert_eq!(v["recover_queue_size"], 0);
        assert_eq!(v["nodes_invalid"], 3);
        assert_eq!(v["exceeded_max_retries"], 0);
        assert_eq!(v["exceeded_total_timeout"], 0);
        // The per-node entry carries the pool and breaker gauges.
        let node = &v["127.0.0.1:3000"];
        assert_eq!(node["open_connections"], 2);
        assert_eq!(node["connections_in_use"], 1);
        assert_eq!(node["connections_in_pool"], 1);
        assert_eq!(node["connections_recovering"], 0);
        assert_eq!(node["error_rate"], 5);
    }
}
