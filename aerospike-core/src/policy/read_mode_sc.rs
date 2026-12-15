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

/// `ReadModeSc` is the read consistency for SC (strong consistency)
/// namespaces.
#[derive(Debug, PartialEq, Eq, Clone, Copy, Default)]
pub enum ReadModeSc {
    /// This client sees only an increasing sequence of record versions. The
    /// client reads only from the master, whatever the `replica` of the
    /// policy. This is the default.
    #[default]
    Session = 0,

    /// All clients see only an increasing sequence of record versions. The
    /// client selects the node by the `replica` of the policy, and uses
    /// `Replica::Sequence` in place of `Replica::PreferRack`.
    Linearize = 1,

    /// The client can read from the master or from any full replica (one
    /// that does not migrate). An increasing sequence of record versions is
    /// not guaranteed.
    AllowReplica = 2,

    /// The client can read from the master, from any full replica (one that
    /// does not migrate) or from unavailable partitions. An increasing
    /// sequence of record versions is not guaranteed.
    AllowUnavailable = 3,
}

// Case-insensitive YAML/config parsing (mirrors the Go client's `ToUpper`).
#[cfg(feature = "dynamic-config")]
impl<'de> serde::Deserialize<'de> for ReadModeSc {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.to_ascii_uppercase().as_str() {
            "SESSION" => Ok(ReadModeSc::Session),
            "LINEARIZE" => Ok(ReadModeSc::Linearize),
            "ALLOW_REPLICA" => Ok(ReadModeSc::AllowReplica),
            "ALLOW_UNAVAILABLE" => Ok(ReadModeSc::AllowUnavailable),
            other => Err(serde::de::Error::custom(format!(
                "invalid ReadModeSc value: {other}"
            ))),
        }
    }
}
