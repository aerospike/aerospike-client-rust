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

/// How a batch asks the nodes that hold its keys: from the task of the
/// caller, or from one task for each node.
///
/// In both modes a batch is over when every node it asked has answered or
/// failed. A node that fails does not stop the others.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Concurrency {
    /// The client asks the nodes from the task of the caller and starts no
    /// task for them. It asks the nodes that hold two keys or more of the
    /// batch at the same time. Then it asks the nodes that hold one key each,
    /// one after another, each with a single-record command. This is the
    /// cheaper mode for a small or medium batch.
    Sequential,

    /// The client asks every node at the same time. With Tokio, each node
    /// that holds two keys or more gets a task of its own, so all the threads
    /// of the runtime serve the nodes. This is the faster mode for a very
    /// large batch. For a small batch, the tasks cost more than they gain.
    #[default]
    Parallel,
}
