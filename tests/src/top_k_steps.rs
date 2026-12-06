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

//! A Top-K query against nodes that answer each request the way a test
//! scripted.
//!
//! Every node answers a Top-K with its own best rows and the client keeps
//! the best of them all. The fake nodes are the ones of `retry_steps`, of a
//! build that has Top-K: they answer with ranked rows (a score and a
//! last-update time), close the connection in the middle, or end an answer
//! with a result code, and they keep the order keys and the limit of every
//! request. No Aerospike server is needed.

use aerospike::{Bins, Client, ClientResultCode, Error, Order, OrderByType, PartitionFilter, QueryPolicy, Replica};
use aerospike::{Statement, Value};
use futures::StreamExt;

use super::retry_steps::{client, halves, pair, Asked, Fake, Row, Stream};

const PARAMETER_ERROR: u8 = 4;
const TIMEOUT: u8 = 9;
const PARTITION_UNAVAILABLE: u8 = 11;
const KEY_BUSY: u8 = 14;
const DEVICE_OVERLOAD: u8 = 18;
const FORBIDDEN: u8 = 22;

/// The first build with Top-K.
const BUILD: &str = "8.2.1.0";

/// A policy with this many rounds after the first and no sleep between them.
fn rounds(max_retries: usize) -> QueryPolicy {
    let mut policy = QueryPolicy::default();
    policy.base_policy.max_retries = max_retries;
    policy.base_policy.sleep_between_retries = 0;
    policy.base_policy.socket_timeout = 1000;
    policy
}

/// The `k` records with the greatest score.
fn best(k: u32) -> Statement {
    let mut statement = Statement::new("test", "s", Bins::All);
    statement.set_order_by("score", OrderByType::Integer, Order::Desc);
    statement.set_top_k(k);
    statement
}

/// Two nodes that have Top-K, each the owner of half the partitions, and a
/// client of both.
async fn two_nodes() -> (Fake, Fake, Client) {
    let (even, odd) = halves().await;
    even.set("build", BUILD);
    odd.set("build", BUILD);
    let client = client(&[&even, &odd]).await;
    (even, odd, client)
}

/// What a Top-K gave its caller: the partition, the number and the score of
/// each record in the order they came, and the errors.
struct Outcome {
    rows: Vec<(u16, u8, i64)>,
    errors: Vec<Error>,
}

async fn run(client: &Client, policy: &QueryPolicy, k: u32) -> Outcome {
    let recordset = client.query(policy, PartitionFilter::all(), best(k)).await.expect("the query starts");
    let mut stream = recordset.into_stream();
    let (mut rows, mut errors) = (Vec::new(), Vec::new());
    while let Some(next) = stream.next().await {
        match next {
            Ok(record) => {
                let digest = record.key.as_ref().expect("a key").digest();
                let Value::Int(score) = record.bins["score"] else {
                    panic!("a score is an integer: {:?}", record.bins);
                };
                rows.push((u16::from_le_bytes([digest[0], digest[1]]), digest[2], score));
            }
            Err(error) => errors.push(error),
        }
    }
    Outcome { rows, errors }
}

fn answer(rows: &[Row]) -> Stream {
    Stream::Rows(rows.to_vec())
}

// ---------------------------------------------------------------------------
// The best rows of all the nodes
// ---------------------------------------------------------------------------

/// Each node is asked once, with the order keys and the limit of the
/// statement, and answers with its own best rows. The caller gets the best
/// of them all, best first; of two rows of one score, the one of the
/// smaller digest first.
#[aerospike_macro::test]
async fn a_top_k_is_the_best_rows_of_all_the_nodes_best_first() {
    let (even, odd, client) = two_nodes().await;
    even.stream(answer(&[Row::Ranked(2, 1, 50, 1), Row::Ranked(4, 1, 30, 1), Row::Ranked(2, 2, 10, 1), Row::End(0)]));
    odd.stream(answer(&[Row::Ranked(3, 1, 60, 1), Row::Ranked(1, 1, 50, 1), Row::Ranked(3, 2, 20, 1), Row::End(0)]));

    let outcome = run(&client, &rounds(2), 4).await;
    assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);
    assert_eq!(outcome.rows, [(3, 1, 60), (1, 1, 50), (2, 1, 50), (4, 1, 30)]);

    // One key: an integer (1), descending (1), no flags, the name of the bin.
    let order = [&[1u8, 1, 0, 5][..], b"score"].concat();
    for node in [&even, &odd] {
        assert_eq!(node.top_ks(), [(Some(order.clone()), Some(4))], "{}", node.host());
    }
}

/// A limit that holds every row gives them all, and one that holds none of
/// a node's rows gives none of them.
#[aerospike_macro::test]
async fn a_top_k_gives_no_more_rows_than_its_limit_and_no_fewer_than_there_are() {
    for (k, expected) in [(1, 1), (2, 2), (3, 3), (9, 3)] {
        let (even, odd, client) = two_nodes().await;
        even.stream(answer(&[Row::Ranked(2, 1, 5, 1), Row::End(0)]));
        odd.stream(answer(&[Row::Ranked(3, 1, 9, 1), Row::Ranked(1, 1, 7, 1), Row::End(0)]));
        let outcome = run(&client, &rounds(2), k).await;
        assert!(outcome.errors.is_empty(), "limit {k}: {:?}", outcome.errors);
        assert_eq!(outcome.rows, [(3, 1, 9), (1, 1, 7), (2, 1, 5)][..expected], "limit {k}");
    }
}

/// A partition that moves is read on two nodes, and a record of it comes
/// twice. The caller gets it once: the copy of the later update, even when
/// it ranks worse, and of two copies of one time the better ranked,
/// whichever node answers first.
#[aerospike_macro::test]
async fn a_record_two_nodes_send_comes_once_as_its_later_copy() {
    for ((first, first_time), (second, second_time), kept) in
        [((90, 10), (5, 20), 5), ((5, 20), (90, 10), 5), ((90, 7), (5, 7), 90), ((5, 7), (90, 7), 90)]
    {
        let (even, odd, client) = two_nodes().await;
        even.stream(answer(&[Row::Ranked(5, 1, first, first_time), Row::Ranked(2, 1, 50, 1), Row::End(0)]));
        odd.stream(answer(&[Row::Ranked(5, 1, second, second_time), Row::Ranked(3, 1, 60, 1), Row::End(0)]));
        let outcome = run(&client, &rounds(2), 10).await;
        assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);
        let mut expected = vec![(3, 1, 60), (2, 1, 50), (5, 1, kept)];
        expected.sort_by_key(|row| std::cmp::Reverse(row.2));
        assert_eq!(outcome.rows, expected, "copies {first} at {first_time} and {second} at {second_time}");
    }
}

// ---------------------------------------------------------------------------
// A node that fails
// ---------------------------------------------------------------------------

/// A node's answer is cut off after the request was sent. What the node
/// would have sent is not known, so the best rows are not known: the caller
/// gets one error and no row, although the other node answered, and no node
/// is asked again.
#[aerospike_macro::test]
async fn a_top_k_whose_answer_is_cut_gives_no_row_and_is_not_asked_again() {
    for sent in 0..=2 {
        let (even, odd, client) = two_nodes().await;
        even.stream(answer(&[Row::Ranked(2, 1, 50, 1), Row::End(0)]));
        let mut rows = vec![Row::Ranked(3, 1, 60, 1), Row::Ranked(1, 1, 40, 1)];
        rows.truncate(sent);
        rows.push(Row::Cut);
        odd.stream(Stream::Rows(rows));

        let outcome = run(&client, &rounds(5), 3).await;
        assert_eq!(outcome.errors.len(), 1, "cut after {sent}: {:?}", outcome.errors);
        assert!(outcome.rows.is_empty(), "cut after {sent}: rows of a Top-K that failed: {:?}", outcome.rows);
        assert_eq!((even.queries().len(), odd.queries().len()), (1, 1), "cut after {sent}");
    }
}

/// A result code at the end of a node's answer ends the Top-K: one error,
/// no row, no other round. A plain query goes on after the timeout of a
/// server; a Top-K does not, because the node has already ranked its
/// records and another round would rank them again. Nor does it after the
/// codes a single-record command tries again.
#[aerospike_macro::test]
async fn a_top_k_ends_with_any_code_of_a_node() {
    for code in [PARAMETER_ERROR, TIMEOUT, KEY_BUSY, DEVICE_OVERLOAD, FORBIDDEN] {
        let (even, odd, client) = two_nodes().await;
        even.stream(answer(&[Row::Ranked(2, 1, 50, 1), Row::End(0)]));
        odd.stream(answer(&[Row::Ranked(3, 1, 60, 1), Row::End(code)]));

        let outcome = run(&client, &rounds(5), 3).await;
        assert_eq!(outcome.errors.len(), 1, "code {code}: {:?}", outcome.errors);
        assert!(outcome.rows.is_empty(), "code {code}: rows of a Top-K that failed: {:?}", outcome.rows);
        assert_eq!((even.queries().len(), odd.queries().len()), (1, 1), "code {code}");
    }
}

/// A partition a node does not serve is asked of the other node in the next
/// round, and only that partition. The rows of the first round are kept.
#[aerospike_macro::test]
async fn a_partition_a_node_does_not_serve_is_ranked_from_the_next() {
    let (master, replica) = pair().await;
    master.set("build", BUILD);
    replica.set("build", BUILD);
    let client = client(&[&master, &replica]).await;
    master.stream(answer(&[Row::Ranked(3, 1, 60, 1), Row::Done(3, 0), Row::Done(7, PARTITION_UNAVAILABLE), Row::End(0)]));
    replica.stream(answer(&[Row::Ranked(7, 1, 70, 1), Row::Ranked(7, 2, 10, 1), Row::Done(7, 0), Row::End(0)]));

    let mut policy = rounds(2);
    policy.base_policy.replica = Replica::Sequence;
    let recordset = client
        .query(&policy, PartitionFilter::all(), best(2))
        .await
        .expect("the query starts");
    let rows: Vec<i64> = recordset
        .into_stream()
        .map(|row| match row.expect("no error").bins["score"] {
            Value::Int(score) => score,
            ref other => panic!("a score is an integer: {other:?}"),
        })
        .collect()
        .await;
    assert_eq!(rows, [70, 60]);
    assert_eq!(master.queries().len(), 1);
    assert_eq!(replica.queries(), [Asked { full: vec![7], after: Vec::new(), max: 0 }]);
    assert_eq!(replica.top_ks(), master.top_ks());
}

/// A partition no node serves, round after round: the rounds end, and the
/// caller gets the error and no row, although every other partition was
/// ranked.
#[aerospike_macro::test]
async fn a_top_k_out_of_rounds_gives_no_row() {
    let (master, replica) = pair().await;
    master.set("build", BUILD);
    replica.set("build", BUILD);
    let client = client(&[&master, &replica]).await;
    let refused = [Row::Ranked(3, 1, 60, 1), Row::Done(3, 0), Row::Done(7, PARTITION_UNAVAILABLE), Row::End(0)];
    master.stream(answer(&refused)).stream(answer(&refused[2..]));
    replica.stream(answer(&refused[2..]));

    let mut policy = rounds(2);
    policy.base_policy.replica = Replica::Sequence;
    let outcome = run(&client, &policy, 2).await;
    assert_eq!(outcome.errors.len(), 1, "{:?}", outcome.errors);
    assert!(
        outcome.errors[0].matches_client(&[ClientResultCode::MaxRetriesExceeded]),
        "{}",
        outcome.errors[0]
    );
    assert!(outcome.rows.is_empty(), "rows of a Top-K that failed: {:?}", outcome.rows);
    assert_eq!(master.queries().len() + replica.queries().len(), 3);
}
