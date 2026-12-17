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
//

/// `QueryDuration` is the expected duration of a query. The server handles a
/// query in different ways for different durations.
///
/// Aggregation queries, background queries and servers before 6.0 ignore
/// this value.
#[derive(Debug, PartialEq, Eq, Clone, Default, Copy)]
pub enum QueryDuration {
    /// The query is expected to return more than 100 records for each node.
    /// The server optimizes for a large record set:
    ///
    /// - It can run the query in more than one thread, as its query
    ///   threading configuration says.
    /// - It does not relax read consistency for AP namespaces.
    /// - It adds the query to its query monitor.
    /// - It does not add the overall latency to its latency histogram.
    /// - It does not allow server timeouts.
    #[default]
    Long = 0,

    /// The query is expected to return less than 100 records for each node.
    /// The server optimizes for a small record set:
    ///
    /// - It always runs the query in one thread and ignores its query
    ///   threading configuration.
    /// - It can run the query inline on its service thread.
    /// - It relaxes read consistency for AP namespaces.
    /// - It does not add the query to its query monitor.
    /// - It adds the overall latency to its latency histogram.
    /// - It allows server timeouts. The default server timeout of a short
    ///   query is 1 second.
    Short = 1,

    /// The server handles the query as a `Long` query, but relaxes read
    /// consistency for AP namespaces. A server before 7.1 handles this value
    /// exactly as `Long`.
    LongRelaxAp = 2,
}

// Case-insensitive YAML/config parsing (mirrors the Go client's `ToUpper`).
#[cfg(feature = "dynamic-config")]
impl<'de> serde::Deserialize<'de> for QueryDuration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.to_ascii_uppercase().as_str() {
            "LONG" => Ok(QueryDuration::Long),
            "SHORT" => Ok(QueryDuration::Short),
            "LONG_RELAX_AP" => Ok(QueryDuration::LongRelaxAp),
            other => Err(serde::de::Error::custom(format!(
                "invalid QueryDuration value: {other}"
            ))),
        }
    }
}
