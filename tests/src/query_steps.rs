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

//! The rounds of a query or a scan, against nodes that answer each request
//! the way a test scripted.
//!
//! The fake nodes are the ones of `retry_steps`. A fake holds records by
//! partition and answers a query with the ones asked for, each partition
//! from where the request resumes it; or it answers with the rows a test
//! gives it, closes the connection in the middle, or says that it does not
//! serve a partition. It keeps what every request asked for. No Aerospike
//! server is needed.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use aerospike::{Bins, Client, Error, PartitionFilter, QueryPolicy, Statement};
use futures::StreamExt;

use super::retry_steps::{client, split, Act, Asked, Fake, Row, Stream};

const PARAMETER_ERROR: u8 = 4;
const TIMEOUT: u8 = 9;
const PARTITION_UNAVAILABLE: u8 = 11;
const KEY_BUSY: u8 = 14;
const DEVICE_OVERLOAD: u8 = 18;
const INDEX_NOTFOUND: u8 = 201;
const INDEX_NOTREADABLE: u8 = 203;

/// A policy with this many rounds after the first and no sleep between them.
fn rounds(max_retries: usize) -> QueryPolicy {
    let mut policy = QueryPolicy::default();
    policy.base_policy.max_retries = max_retries;
    policy.base_policy.sleep_between_retries = 0;
    policy.base_policy.socket_timeout = 1000;
    policy
}

fn scan() -> Statement {
    Statement::new("test", "s", Bins::All)
}

/// What a query gave its caller: the records by partition and number in the
/// order they came, the errors, and the cursor it left.
struct Outcome {
    records: Vec<(u16, u8)>,
    errors: Vec<Error>,
    cursor: PartitionFilter,
}

/// Runs a query to its end and takes everything it gives.
async fn run(client: &Client, policy: &QueryPolicy, filter: PartitionFilter) -> Outcome {
    let recordset = client.query(policy, filter, scan()).await.expect("the query starts");
    let mut stream = recordset.into_stream();
    let (mut records, mut errors) = (Vec::new(), Vec::new());
    while let Some(next) = stream.next().await {
        match next {
            Ok(record) => {
                let digest = record.key.expect("a key").digest();
                records.push((u16::from_le_bytes([digest[0], digest[1]]), digest[2]));
            }
            Err(error) => errors.push(error),
        }
    }
    let cursor = stream.partition_filter().expect("the query is over");
    Outcome { records, errors, cursor }
}

fn sorted(mut records: Vec<(u16, u8)>) -> Vec<(u16, u8)> {
    records.sort_unstable();
    records
}

// ---------------------------------------------------------------------------
// A query that nothing disturbs
// ---------------------------------------------------------------------------

/// Every record a node holds comes once, and the cursor says the query is
/// done.
#[aerospike_macro::test]
async fn a_scan_gives_every_record_once() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 2).hold(7, 3);
    let client = client(&[&node]).await;
    let outcome = run(&client, &rounds(0), PartitionFilter::all()).await;
    assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);
    assert_eq!(sorted(outcome.records), [(3, 1), (3, 2), (7, 1), (7, 2), (7, 3)]);
    assert!(outcome.cursor.done());
    let asked = node.queries();
    assert_eq!(asked.len(), 1);
    assert_eq!((asked[0].full.len(), asked[0].after.len(), asked[0].max), (4096, 0, 0));
}

// ---------------------------------------------------------------------------
// A node that fails for good
// ---------------------------------------------------------------------------

/// One node answers the query with an error that no other round gets past.
/// The caller gets the error, and the cursor does not say the query is
/// done: the partitions of that node were not read.
#[aerospike_macro::test]
async fn a_query_a_node_refused_is_not_done() {
    let (most, one) = split(9).await;
    most.hold(3, 2);
    one.hold(9, 2);
    one.stream(Stream::Rows(vec![Row::End(PARAMETER_ERROR)]));
    let client = client(&[&most, &one]).await;
    let outcome = run(&client, &rounds(2), PartitionFilter::all()).await;
    assert_eq!(outcome.errors.len(), 1, "{:?}", outcome.errors);
    assert_eq!(sorted(outcome.records), [(3, 1), (3, 2)]);
    assert!(!outcome.cursor.done(), "the cursor of a query that failed on a node says done");

    // A query from that cursor reads what the first did not.
    let again = run(&client, &rounds(2), outcome.cursor).await;
    assert!(again.errors.is_empty(), "{:?}", again.errors);
    assert_eq!(sorted(again.records), [(9, 1), (9, 2)]);
    assert!(again.cursor.done());
}

// ---------------------------------------------------------------------------
// A node that fails and another round
// ---------------------------------------------------------------------------

/// A node's answer is cut off after some of its records. The next round
/// asks for each partition after the last record that came, and every
/// record comes once.
#[aerospike_macro::test]
async fn a_round_after_a_cut_resumes_after_the_last_record() {
    for cut in 0..=5 {
        let node = Fake::start("A1", Act::Code(0)).await;
        node.hold(3, 2).hold(7, 3);
        node.stream(Stream::Held { cut: Some(cut), unavailable: Vec::new() });
        let client = client(&[&node]).await;
        let outcome = run(&client, &rounds(2), PartitionFilter::by_range(0, 16)).await;
        assert!(outcome.errors.is_empty(), "cut {cut}: {:?}", outcome.errors);
        assert_eq!(sorted(outcome.records), [(3, 1), (3, 2), (7, 1), (7, 2), (7, 3)], "cut {cut}");
        assert!(outcome.cursor.done(), "cut {cut}");
        assert_eq!(node.queries().len(), 2, "cut {cut}");
    }
}

/// A partition a node does not serve is asked of the other node in the next
/// round, and only that partition.
#[aerospike_macro::test]
async fn a_partition_a_node_does_not_serve_is_asked_of_the_next() {
    let (master, replica) = super::retry_steps::pair().await;
    master.hold(3, 2).hold(7, 3);
    replica.hold(3, 2).hold(7, 3);
    master.stream(Stream::Held { cut: None, unavailable: vec![7] });
    let client = client(&[&master, &replica]).await;
    let mut policy = rounds(2);
    policy.base_policy.replica = aerospike::Replica::Sequence;
    let outcome = run(&client, &policy, PartitionFilter::by_range(0, 16)).await;
    assert!(outcome.errors.is_empty(), "{:?}", outcome.errors);
    assert_eq!(sorted(outcome.records), [(3, 1), (3, 2), (7, 1), (7, 2), (7, 3)]);
    assert!(outcome.cursor.done());
    assert_eq!(master.queries().len(), 1);
    assert_eq!(replica.queries(), [Asked { full: vec![7], after: Vec::new(), max: 0 }]);
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

/// Two nodes and a limit. One node has fewer records than its share, so its
/// partitions are read to their end; the other gives its share. The next
/// page asks only the node that may have more.
#[aerospike_macro::test]
async fn a_page_asks_only_the_nodes_that_may_have_more() {
    let (most, one) = split(9).await;
    most.hold(3, 1);
    one.hold(9, 5);
    let client = client(&[&most, &one]).await;
    let mut policy = rounds(0);
    policy.max_records = 4;
    let first = run(&client, &policy, PartitionFilter::all()).await;
    assert_eq!(sorted(first.records), [(3, 1), (9, 1), (9, 2)]);
    assert!(!first.cursor.done());
    let second = run(&client, &policy, first.cursor).await;
    assert_eq!(sorted(second.records), [(9, 3), (9, 4), (9, 5)]);
    assert_eq!(most.queries().len(), 1, "a node whose partitions were read to their end was asked again");
    assert_eq!(one.queries()[1], Asked { full: Vec::new(), after: vec![(9, 2)], max: 4 });
}

// ---------------------------------------------------------------------------
// A caller that stops
// ---------------------------------------------------------------------------

/// A callback that says stop is not called again, and the query it stopped
/// did not fail, whatever its retry limit.
#[aerospike_macro::test]
async fn a_callback_that_stops_the_query_is_not_called_again() {
    for max_retries in [0, 2] {
        let node = Fake::start("A1", Act::Code(0)).await;
        node.hold(3, 2).hold(7, 3);
        let client = client(&[&node]).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let mut handle = client
            .query_foreach(&rounds(max_retries), PartitionFilter::by_range(0, 16), scan(), move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
                async { false }
            })
            .await
            .expect("the query starts");
        let ended = handle.wait().await;
        assert_eq!(calls.load(Ordering::SeqCst), 1, "max_retries {max_retries}");
        assert!(ended.is_ok(), "max_retries {max_retries}: {ended:?}");
        let cursor = handle.partition_filter().expect("the query is over");
        assert!(!cursor.done());
    }
}

/// A callback query that a node refused ends with that error.
#[aerospike_macro::test]
async fn a_callback_query_a_node_refused_ends_with_the_error() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.stream(Stream::Rows(vec![Row::End(PARAMETER_ERROR)]));
    let client = client(&[&node]).await;
    let errors = Arc::new(AtomicUsize::new(0));
    let seen = errors.clone();
    let mut handle = client
        .query_foreach(&rounds(2), PartitionFilter::by_range(0, 16), scan(), move |row| {
            if row.is_err() {
                seen.fetch_add(1, Ordering::SeqCst);
            }
            async { true }
        })
        .await
        .expect("the query starts");
    let ended = handle.wait().await;
    assert_eq!(errors.load(Ordering::SeqCst), 1);
    assert!(ended.is_err(), "a query that a node refused ended well");
    assert!(!handle.partition_filter().expect("the query is over").done());
}

/// The task that reads a node's answer dies: here the callback panics in it.
/// The query ends with an error and asks no node again, the callback is not
/// given the record a second time, and the cursor does not say done: the
/// records that task had not read are still to read.
#[aerospike_macro::test]
async fn a_query_whose_node_task_died_ends_and_is_not_done() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 2).hold(7, 3);
    let client = client(&[&node]).await;
    let records = Arc::new(AtomicUsize::new(0));
    let seen = records.clone();
    let mut handle = client
        .query_foreach(&rounds(2), PartitionFilter::by_range(0, 16), scan(), move |row| {
            if row.is_ok() && seen.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("the callback of the test panics on its first record");
            }
            async { true }
        })
        .await
        .expect("the query starts");
    let ended = handle.wait().await;
    assert!(ended.is_err(), "a query that read one record of five ended well");
    assert_eq!(records.load(Ordering::SeqCst), 1, "the callback that panicked was given records again");
    assert_eq!(node.queries().len(), 1, "the node was asked again");
    let cursor = handle.partition_filter().expect("the query is over");
    assert!(!cursor.done(), "one record of five was read and the cursor says done");
}

/// A node ends its answer with a result code. After the server's timeout,
/// an index that is not there or not ready yet, and a partition it does not
/// serve, another round asks again and the query gives every record. Any
/// other code ends the query with that error: a node that is overloaded is
/// not asked again.
#[aerospike_macro::test]
async fn a_query_goes_on_after_some_codes_and_ends_with_the_others() {
    for (code, goes_on) in [
        (TIMEOUT, true),
        (INDEX_NOTFOUND, true),
        (INDEX_NOTREADABLE, true),
        (PARTITION_UNAVAILABLE, true),
        (KEY_BUSY, false),
        (DEVICE_OVERLOAD, false),
        (PARAMETER_ERROR, false),
    ] {
        let node = Fake::start("A1", Act::Code(0)).await;
        node.hold(3, 2);
        node.stream(Stream::Rows(vec![Row::Record(3, 1), Row::End(code)]));
        let client = client(&[&node]).await;
        let outcome = run(&client, &rounds(2), PartitionFilter::by_range(0, 16)).await;
        if goes_on {
            assert!(outcome.errors.is_empty(), "code {code}: {:?}", outcome.errors);
            assert_eq!(outcome.records, [(3, 1), (3, 2)], "code {code}");
            assert!(outcome.cursor.done(), "code {code}");
            assert_eq!(node.queries().len(), 2, "code {code}");
        } else {
            assert_eq!(outcome.errors.len(), 1, "code {code}: {:?}", outcome.errors);
            assert_eq!(outcome.errors[0].result_code(), i32::from(code), "code {code}");
            assert_eq!(outcome.records, [(3, 1)], "code {code}");
            assert!(!outcome.cursor.done(), "code {code}");
            assert_eq!(node.queries().len(), 1, "code {code}: the node was asked again");
        }
    }
}

// ---------------------------------------------------------------------------
// The range
// ---------------------------------------------------------------------------

/// A range that does not fit the partitions is refused, however large.
#[aerospike_macro::test]
async fn a_range_past_the_last_partition_is_refused() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    for (begin, count) in [(4096, 1), (0, 4097), (4095, 2), (0, 0), (1, usize::MAX), (4095, usize::MAX - 4094)] {
        let refused = client.query(&rounds(0), PartitionFilter::by_range(begin, count), scan()).await;
        assert!(refused.is_err(), "({begin}, {count}) was taken");
    }
}

// ---------------------------------------------------------------------------
// A query that writes in the background
// ---------------------------------------------------------------------------

/// A background query changes records, so its failure says whether it may
/// have started: a node that was sent the request and did not answer may be
/// running it, one that refused it is not, and a job one node took is
/// running there whatever the other node said.
#[aerospike_macro::test]
async fn a_background_query_that_may_have_started_is_in_doubt() {
    let mut statement = scan();
    statement.set_operations([aerospike::operations::touch()]);
    let once = super::retry_steps::budget(0, 1000, 300, 0);

    // One node: refused, then not answered.
    for (answer, in_doubt) in [(Act::Code(PARAMETER_ERROR), false), (Act::Close, true)] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = client(&[&node]).await;
        node.next(&[answer]);
        let error = client.query_operate(&once, statement.clone()).await.expect_err("the job is not started");
        assert_eq!(error.in_doubt(), in_doubt, "{answer:?}: {error:?}");
    }

    // Two nodes: one takes the job, the other refuses it.
    for refuses_first in [true, false] {
        let (most, one) = split(9).await;
        let client = client(&[&most, &one]).await;
        most.then(Act::Rows(0));
        one.then(Act::Rows(0));
        let order: Vec<String> = client.nodes().iter().map(|node| node.name().to_string()).collect();
        let refusing = if (order[0] == "A1") == refuses_first { &most } else { &one };
        refusing.then(Act::Code(PARAMETER_ERROR));
        let error = client.query_operate(&once, statement.clone()).await.expect_err("one node refuses");
        assert_eq!(most.tries() + one.tries(), 2, "a node was not asked");
        assert!(error.in_doubt(), "the job runs on one node: {error:?}");
    }
}

/// The last message of a node's answer carries an error. It is the failure
/// of that request, not the end of the answer: the records the node did not
/// send are still to read, and the cursor does not say done.
#[aerospike_macro::test]
async fn an_answer_that_ends_with_an_error_is_not_complete() {
    for code in [PARTITION_UNAVAILABLE, PARAMETER_ERROR] {
        let node = Fake::start("A1", Act::Code(0)).await;
        node.hold(3, 2);
        node.stream(Stream::Rows(vec![Row::Record(3, 1), Row::End(code)]));
        let client = client(&[&node]).await;
        let outcome = run(&client, &rounds(0), PartitionFilter::by_range(0, 16)).await;
        assert_eq!(outcome.records, [(3, 1)], "code {code}");
        assert_eq!(outcome.errors.len(), 1, "code {code}: {:?}", outcome.errors);
        assert!(!outcome.cursor.done(), "code {code}: one record of two came and the cursor says done");

        let again = run(&client, &rounds(0), outcome.cursor).await;
        assert_eq!(again.records, [(3, 2)], "code {code}");
        assert!(again.cursor.done(), "code {code}");
    }
}

// ---------------------------------------------------------------------------
// Every record once, whatever the nodes do
// ---------------------------------------------------------------------------

/// A page whose first round was cut, read by a caller that takes its
/// records after the second round began. The caller took every record of
/// the page, so the next page gives none of them again.
#[aerospike_macro::test]
async fn a_record_taken_after_another_round_began_is_not_given_again() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 2).hold(7, 2);
    node.stream(Stream::Rows(vec![Row::Record(7, 1), Row::Cut]));
    let client = client(&[&node]).await;
    let mut policy = rounds(2);
    policy.max_records = 2;

    let recordset = client.query(&policy, PartitionFilter::by_range(0, 16), scan()).await.expect("the query starts");
    while node.queries().len() < 2 {
        aerospike_rt::sleep(std::time::Duration::from_millis(5)).await;
    }
    aerospike_rt::sleep(std::time::Duration::from_millis(50)).await;
    let mut stream = recordset.into_stream();
    let mut first = Vec::new();
    while let Some(next) = stream.next().await {
        let digest = next.expect("a record").key.expect("a key").digest();
        first.push((u16::from_le_bytes([digest[0], digest[1]]), digest[2]));
    }
    assert_eq!(sorted(first), [(3, 1), (7, 1)]);
    let mut cursor = stream.partition_filter().expect("the query is over");
    let mut rest = Vec::new();
    while !cursor.done() {
        let page = run(&client, &policy, cursor).await;
        assert!(!page.records.is_empty() || page.cursor.done(), "the pages do not end");
        rest.extend(page.records);
        cursor = page.cursor;
    }
    assert_eq!(sorted(rest), [(3, 2), (7, 2)], "a later page repeats a record of the first");
}
