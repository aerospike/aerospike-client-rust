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
//!
//! `aerospike-core/src/cluster/version_parser.rs` proves how versions are
//! read and compared; these tests check what the client decides from them.

use aerospike::{
    AdminPolicy, Bin, Bins, Client, CollectionIndexType, ErrorKind, IndexType, Order,
    OrderByType, PartitionFilter, QueryPolicy, Statement, Task, Value, Vector, Version,
};

use super::retry_steps::{budget, client, client_of, key, pair, Act, Fake};

/// One node that reports `build`, and a client that asked it in.
async fn node_of(build: &str) -> (Fake, Client) {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.set("build", build);
    let client = client_of(&[&node]).await;
    (node, client)
}

/// A master and a replica that report these builds, and commands with
/// arguments answered `ok`.
async fn pair_of(master: &str, replica: &str) -> (Fake, Fake) {
    let (a, b) = pair().await;
    a.set("build", master).set("*", "ok");
    b.set("build", replica).set("*", "ok");
    (a, b)
}

// ---------------------------------------------------------------------------
// Which nodes are let in
// ---------------------------------------------------------------------------

/// The version of a node is what its `build` begins with, whatever follows
/// the four numbers.
#[aerospike_macro::test]
async fn the_version_of_a_node_is_the_four_numbers_its_build_begins_with() {
    for (build, version) in [
        ("4.9.0.3", Version::new(4, 9, 0, 3)),
        ("8.1.0.0", Version::new(8, 1, 0, 0)),
        ("8.1.3.0-55-g1a2b3c4", Version::new(8, 1, 3, 0)),
        ("10.12.14.16", Version::new(10, 12, 14, 16)),
    ] {
        let (_node, client) = node_of(build).await;
        let nodes = client.nodes();
        assert_eq!(nodes.len(), 1, "build {build}");
        assert_eq!(nodes[0].version(), &version, "build {build}");
    }
}

/// A node older than 4.9.0.3 is not let in, and neither is one whose build
/// does not begin with four numbers.
#[aerospike_macro::test]
async fn a_node_too_old_or_with_no_readable_build_is_not_let_in() {
    for build in ["4.9.0.2", "4.8.9.9", "3.16.0.6", "8.1", "8.1.0", "v8.1.0.0", "8..0.0", ""] {
        let (node, client) = node_of(build).await;
        assert!(!node.asked("build").is_empty(), "build {build:?}: the node was asked");
        assert!(client.nodes().is_empty(), "build {build:?}");
    }
}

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

// ---------------------------------------------------------------------------
// Commands shaped by the version of the node they go to
// ---------------------------------------------------------------------------

/// Servers from 8.1 on take `namespace=` and `bin=`..`type=` in the index
/// commands, older ones `ns=` and `indexdata=`. In a cluster of both, every
/// command has the form of the node it is sent to, and so do the commands
/// that ask each node how far the index is.
#[aerospike_macro::test]
async fn an_index_command_has_the_form_of_the_node_it_is_sent_to() {
    let (old, new) = pair_of("8.0.0.9", "8.1.0.0").await;
    let client = client(&[&old, &new]).await;
    let policy = AdminPolicy::default();

    let mut tasks = Vec::new();
    for _ in 0..12 {
        let task = client
            .create_index_on_bin(&policy, "test", "s", "b", "idx", IndexType::Numeric, CollectionIndexType::Default, None)
            .await
            .expect("the node answers ok");
        tasks.push(task);
        client.drop_index(&policy, "test", "s", "idx").await.expect("the node answers ok");
    }

    let (created_old, created_new) = (old.asked("sindex-create"), new.asked("sindex-create"));
    assert_eq!(created_old.len() + created_new.len(), 12);
    for command in &created_old {
        assert_eq!(command, "sindex-create:ns=test;set=s;indexname=idx;indexdata=b,NUMERIC");
    }
    for command in &created_new {
        assert_eq!(command, "sindex-create:namespace=test;set=s;indexname=idx;bin=b;type=NUMERIC");
    }
    let (dropped_old, dropped_new) = (old.asked("sindex-delete"), new.asked("sindex-delete"));
    assert_eq!(dropped_old.len() + dropped_new.len(), 12);
    for command in &dropped_old {
        assert_eq!(command, "sindex-delete:ns=test;set=s;indexname=idx");
    }
    for command in &dropped_new {
        assert_eq!(command, "sindex-delete:namespace=test;set=s;indexname=idx");
    }

    // The status of the index is asked of every node, each in its own form.
    old.set("sindex/test/idx", "load_pct=100");
    new.set("*", "load_pct=100");
    let status = tasks[0].query_status().await.expect("both nodes answer");
    assert_eq!(status, aerospike::task::Status::Complete);
    assert_eq!(old.asked("sindex/"), ["sindex/test/idx"]);
    assert!(old.asked("sindex-stat").is_empty());
    assert_eq!(new.asked("sindex-stat"), ["sindex-stat:namespace=test;indexname=idx"]);
    assert!(new.asked("sindex/").is_empty());
}

/// The client names itself to a node with `user-agent-set`, a command of
/// server 8.1. An older node is not sent it.
#[aerospike_macro::test]
async fn the_client_names_itself_only_to_a_node_that_knows_the_command() {
    for (build, times) in [("8.0.9.9", 0), ("8.1.0.0", 1), ("8.2.1.0", 1)] {
        let (node, client) = node_of(build).await;
        assert_eq!(client.nodes().len(), 1);
        assert_eq!(node.asked("user-agent-set:value=").len(), times, "build {build}");
    }
}

/// A node is named to once, when it joins the cluster. With two seeds that
/// list each other, each is found twice, as a seed and as the peer of the
/// other; the second find is dropped and is not named to.
#[aerospike_macro::test]
async fn the_client_names_itself_once_to_a_node_found_twice() {
    let (a, b) = pair_of("8.1.0.0", "8.1.0.0").await;
    a.unset("*");
    b.unset("*");
    let client = client_of(&[&a, &b]).await;
    assert_eq!(client.nodes().len(), 2);
    for _ in 0..3 {
        let _ = client.tend_once().await;
    }
    for node in [&a, &b] {
        assert_eq!(node.asked("user-agent-set:value=").len(), 1, "{:?}", node.asked("user-agent-set"));
    }
}

// ---------------------------------------------------------------------------
// What every node must support
// ---------------------------------------------------------------------------

fn vector_bin() -> Bin {
    Bin::new("v", Value::Vector(Vector::float32(vec![1.0, 2.0])))
}

fn in_order() -> Statement {
    let mut statement = Statement::new("test", "s", Bins::All);
    statement.set_order_by("b", OrderByType::Integer, Order::Desc);
    statement.set_top_k(3);
    statement
}

/// A node before 8.2.1 does not know a vector and skips the order of a
/// query. With one such node in the cluster, a write of a vector and a query
/// in order fail before any request is sent, to any node.
#[aerospike_macro::test]
async fn a_vector_and_a_query_in_order_need_every_node_to_know_them() {
    for (master, replica) in [("8.2.0.9", "8.2.1.0"), ("8.2.1.0", "8.2.0.9")] {
        let (a, b) = pair_of(master, replica).await;
        let client = client(&[&a, &b]).await;

        let error = client.put(&budget(0, 0, 0, 0), &key(), &[vector_bin()]).await.expect_err("one node is too old");
        assert!(matches!(error.kind(), ErrorKind::InvalidArgument), "{error:?}");
        let error = client
            .query(&QueryPolicy::default(), PartitionFilter::all(), in_order())
            .await
            .map(|_| ())
            .expect_err("one node is too old");
        assert!(matches!(error.kind(), ErrorKind::InvalidArgument), "{error:?}");
        assert_eq!(a.tries() + b.tries(), 0, "a request was sent");
    }

    // Every node knows them: the write is sent.
    let (a, b) = pair_of("8.2.1.0", "8.2.1.0").await;
    let client = client(&[&a, &b]).await;
    client.put(&budget(0, 0, 0, 0), &key(), &[vector_bin()]).await.expect("the node answers ok");
    assert_eq!(a.tries(), 1);
}
