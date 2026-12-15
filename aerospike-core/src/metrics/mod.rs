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

//! Client-side periodic metrics.
//!
//! This subsystem collects operational statistics for each node and for the
//! cluster: connection counts, tend counts, node add and remove counts,
//! command retry and error counts, latency histograms for each command type,
//! and histograms and result-code counts for each namespace and command type.
//!
//! The caller polls the metrics. Enable collection with
//! [`crate::Client::enable_metrics`] and read a snapshot with
//! [`crate::Client::metrics`]. Collection is off by default. One atomic flag
//! guards the recording path, so disabled metrics cost almost nothing.
//!
//! Only the explicit [`crate::Client`] methods control the metrics.
//!
//! # Tiers
//!
//! Enabled metrics turn on **Tier 0**: connection-pool gauges read at
//! snapshot time (`open_connections`, `connections_in_use`,
//! `connections_in_pool`, `connections_recovering`), connection opened and
//! closed counts, and tend and node add and remove counts. None of these is
//! on the command path.
//!
//! The per-command instruments (latency histograms, bytes, result codes,
//! retry and error counters) and the connection failure and close-reason
//! counters are **Tier 1 operational**. [`MetricsPolicy::operational`] turns
//! them on, and [`MetricsPolicy::sampler`] applies to them. The client asks
//! the sampler **once for each user call**, before the first attempt, so it
//! records a retried call whole or not at all.
//!
//! [`crate::Client::metrics`] also works while collection is disabled. The
//! client still reads the pool gauges live, and the counters do not move.
//!
//! # Time resolution
//!
//! The client puts every elapsed time (command latency, connection-acquire
//! time, parse time) in buckets of the [`MetricsPolicy::latency_unit`]
//! resolution. The default is [`LatencyUnit::Milliseconds`] with 7 columns
//! ([`MetricsPolicy::millis`]). [`MetricsPolicy::micros`] selects
//! microseconds with 24 columns. Choose the unit and the column count
//! together: 7 columns of microseconds end at `>32µs`. The bucket boundaries
//! are `<=1, >1, >2, >4, ...` (upper-closed, spaced by `2^latency_shift`).
//! See [`histogram`].
//!
//! Every snapshot reports the unit ([`NodeMetricsSnapshot::latency_unit`],
//! serialized as `latency_unit`), because a reader cannot use the bucket
//! counts without it. A change of unit during collection discards the
//! recorded samples, which the client measured in the other unit. A change
//! of `latency_columns` does the same. With the `dynamic-config` feature,
//! the histogram keys are under `dynamic.metrics.extended.operational`
//! (`enabled`, `latency_unit`, `latency_columns`, `latency_shift`).

pub mod cluster;
pub mod histogram;
pub mod node_metrics;
pub mod policy;

pub use cluster::ClusterMetrics;
pub use histogram::SyncHistogram;
pub use node_metrics::{
    CloseReason, CommandMetric, CommandType, NodeMetrics, NodeMetricsSnapshot, OpenFailure,
    PoolGauges, COMMAND_TYPE_COUNT,
};
#[cfg(feature = "dynamic-config")]
pub use policy::MetricsPolicyConfig;
pub use policy::{
    Labels, LatencyUnit, MetricsPolicy, DEFAULT_LATENCY_COLUMNS, DEFAULT_LATENCY_SHIFT,
    MICROS_LATENCY_COLUMNS, MILLIS_LATENCY_COLUMNS,
};
