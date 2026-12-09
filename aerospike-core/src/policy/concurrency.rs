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
    /// The nodes are asked from the task of the caller, with no task started
    /// for them. The nodes that hold two keys or more of the batch are asked
    /// at the same time; then the nodes that hold one key each are asked one
    /// after another, each with a single-record command. No task is started,
    /// which is the cheaper way for a small or medium batch.
    Sequential,

    /// Every node is asked at the same time. With Tokio, each node that
    /// holds two keys or more gets a task of its own, so the nodes are served
    /// by all the threads of the runtime. That pays for a very large batch;
    /// starting the tasks costs a small one more than it gains.
    #[default]
    Parallel,
}
