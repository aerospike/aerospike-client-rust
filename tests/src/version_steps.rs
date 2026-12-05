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

//! What the client does with the version a node reports, against nodes that
//! report the version a test gives them.
//!
//! The fake nodes are the ones of `retry_steps`. A fake keeps every info
//! command it received, so a test reads the exact command a node of a given
//! version was sent. No Aerospike server is needed.

use super::retry_steps::{client_of, Act, Fake};

/// A node that does not say which build it runs is not let in. Its version
/// would read as 0.0.0.0: older than the oldest server the client supports,
/// and sent the commands of servers before 8.1.
#[aerospike_macro::test]
async fn a_node_that_does_not_report_its_build_is_not_let_in() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.unset("build");
    let client = client_of(&[&node]).await;
    assert!(!node.asked("build").is_empty(), "the node was asked");
    assert!(client.nodes().is_empty(), "a node of no known version is in the cluster");
}
