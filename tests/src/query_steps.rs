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
use std::sync::{Arc, Mutex};

use aerospike::{Bins, Client, ClientPolicy, Error, PartitionFilter, QueryPolicy, Statement};
use futures::StreamExt;

use super::retry_steps::{client, client_policy, client_with, split, Act, Asked, Fake, Row, Stream};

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

/// Rounds end: a node that never answers a whole reply is asked
/// `max_retries` more times and the query fails.
#[aerospike_macro::test]
async fn the_rounds_of_a_query_are_bounded() {
    for max_retries in [0, 1, 3] {
        let node = Fake::start("A1", Act::Code(0)).await;
        node.hold(3, 2);
        for _ in 0..8 {
            node.stream(Stream::Held { cut: Some(0), unavailable: Vec::new() });
        }
        let client = client(&[&node]).await;
        let outcome = run(&client, &rounds(max_retries), PartitionFilter::by_range(0, 16)).await;
        assert_eq!(outcome.errors.len(), 1, "{:?}", outcome.errors);
        assert!(outcome.records.is_empty());
        assert!(!outcome.cursor.done());
        assert_eq!(node.queries().len(), max_retries + 1);
    }
}

// ---------------------------------------------------------------------------
// Pages
// ---------------------------------------------------------------------------

/// A query with a limit gives that many records, and a query from its
/// cursor goes on after them, until the cursor says done.
#[aerospike_macro::test]
async fn pages_give_every_record_once() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 2).hold(7, 3).hold(9, 1);
    let client = client(&[&node]).await;
    let mut policy = rounds(0);
    policy.max_records = 2;
    let mut cursor = PartitionFilter::by_range(0, 16);
    let mut all = Vec::new();
    let mut pages = 0;
    while !cursor.done() {
        let page = run(&client, &policy, cursor).await;
        assert!(page.errors.is_empty(), "{:?}", page.errors);
        assert!(page.records.len() <= 2, "{:?}", page.records);
        all.extend(page.records);
        cursor = page.cursor;
        pages += 1;
        assert!(pages < 10, "the pages do not end");
    }
    assert_eq!(sorted(all), [(3, 1), (3, 2), (7, 1), (7, 2), (7, 3), (9, 1)]);
}

/// A page asked from a cursor that says done has no partition left to ask.
/// It ends with the error the Java client throws there, "No nodes were
/// assigned" with the code of an invalid node, and it does so every time:
/// no node is asked, and the cursor is left as it was.
#[aerospike_macro::test]
async fn a_page_from_a_cursor_that_is_done_is_refused_every_time() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 2).hold(7, 3);
    let client = client(&[&node]).await;
    let mut policy = rounds(0);
    policy.max_records = 100;
    let first = run(&client, &policy, PartitionFilter::by_range(0, 16)).await;
    assert!(first.errors.is_empty(), "{:?}", first.errors);
    assert_eq!(first.records.len(), 5);
    assert!(first.cursor.done());

    let mut cursor = first.cursor;
    for call in 1..=3 {
        node.forget();
        let again = run(&client, &policy, cursor).await;
        assert!(again.records.is_empty(), "call {call}: {:?}", again.records);
        assert_eq!(again.errors.len(), 1, "call {call}: {:?}", again.errors);
        let error = &again.errors[0];
        assert!(super::retry_steps::is(error, aerospike::ClientResultCode::InvalidNodeError), "call {call}: {error:?}");
        assert!(error.to_string().contains("No nodes were assigned"), "call {call}: {error}");
        assert!(error.to_string().contains("the cursor is done"), "call {call}: {error}");
        assert!(node.kinds().is_empty(), "call {call}: a node was asked: {:?}", node.kinds());
        assert!(again.cursor.done(), "call {call}: the cursor is no longer done");
        cursor = again.cursor;
    }
}

/// The same without a limit of records, and with the limit on one call only:
/// done means that nothing is left to read, however the next query is
/// asked. (The Java client asks every partition again when there is no
/// limit, and gives an empty result.) A cursor that is not done goes on in
/// both ways, as before.
#[aerospike_macro::test]
async fn a_query_from_a_cursor_that_is_done_is_refused_with_or_without_a_limit() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 2).hold(7, 3);
    let client = client(&[&node]).await;
    let unlimited = rounds(0);
    let mut limited = rounds(0);
    limited.max_records = 100;

    for (first, then) in [(&unlimited, &unlimited), (&limited, &unlimited), (&unlimited, &limited)] {
        let case = format!("first {}, then {}", first.max_records, then.max_records);
        let done = run(&client, first, PartitionFilter::by_range(0, 16)).await;
        assert!(done.errors.is_empty() && done.records.len() == 5 && done.cursor.done(), "{case}");
        let mut cursor = done.cursor;
        for call in 1..=2 {
            node.forget();
            let again = run(&client, then, cursor).await;
            assert!(again.records.is_empty(), "{case}, call {call}: {:?}", again.records);
            assert_eq!(again.errors.len(), 1, "{case}, call {call}: {:?}", again.errors);
            let error = &again.errors[0];
            assert!(super::retry_steps::is(error, aerospike::ClientResultCode::InvalidNodeError), "{case}: {error:?}");
            assert!(error.to_string().contains("the cursor is done"), "{case}: {error}");
            assert!(node.kinds().is_empty(), "{case}, call {call}: a node was asked: {:?}", node.kinds());
            assert!(again.cursor.done(), "{case}, call {call}");
            cursor = again.cursor;
        }
    }

    // A cursor that is not done: a query with no limit reads what is left.
    let mut page = rounds(0);
    page.max_records = 2;
    let part = run(&client, &page, PartitionFilter::by_range(0, 16)).await;
    assert!(!part.cursor.done());
    let rest = run(&client, &unlimited, part.cursor).await;
    assert!(rest.errors.is_empty(), "{:?}", rest.errors);
    assert_eq!(part.records.len() + rest.records.len(), 5);
    assert!(rest.cursor.done());
}

/// A node sends more records than it was asked for. The page gives the
/// limit and no more, and the record that was dropped comes on the next
/// page.
#[aerospike_macro::test]
async fn a_page_never_gives_more_than_its_limit() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 3);
    node.stream(Stream::Rows(vec![
        Row::Record(3, 1),
        Row::Record(3, 2),
        Row::Record(3, 3),
        Row::Done(3, 0),
        Row::End(0),
    ]));
    let client = client(&[&node]).await;
    let mut policy = rounds(0);
    policy.max_records = 2;
    let first = run(&client, &policy, PartitionFilter::by_range(0, 16)).await;
    assert_eq!(first.records, [(3, 1), (3, 2)]);
    assert!(!first.cursor.done(), "a record was dropped and the cursor says done");
    let second = run(&client, &policy, first.cursor).await;
    assert_eq!(second.records, [(3, 3)]);
}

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

/// A caller takes one record and closes the query, after the node has sent
/// everything and the round has ended well. Its cursor does not say done,
/// and a query from it gives the records the caller did not take.
#[aerospike_macro::test]
async fn a_caller_that_stops_reading_loses_no_record() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 3).hold(7, 2);
    let client = client(&[&node]).await;
    let recordset = client.query(&rounds(0), PartitionFilter::by_range(0, 16), scan()).await.expect("the query starts");
    let mut stream = recordset.into_stream();
    let taken = stream.next().await.expect("a record").expect("a record");
    let digest = taken.key.expect("a key").digest();
    let taken = (u16::from_le_bytes([digest[0], digest[1]]), digest[2]);
    // The five records fit the queue, so the query is over by now.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    stream.as_ref().close();
    let cursor = stream.partition_filter().expect("the query is closed");
    assert!(!cursor.done(), "one record of five was taken and the cursor says done");

    let rest = run(&client, &rounds(0), cursor).await;
    assert!(rest.cursor.done());
    let mut all = rest.records;
    all.push(taken);
    assert_eq!(sorted(all), [(3, 1), (3, 2), (3, 3), (7, 1), (7, 2)]);
}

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

/// Each node is read in a task of its own, and each task calls the callback.
/// A task checks whether the query goes on after each call it made, so one
/// that has made none yet did not check: here the nodes are asked one at a
/// time, and the second has its turn when the callback has stopped the
/// query from the first. It is not asked, and the callback is not called
/// with a record of it.
#[aerospike_macro::test]
async fn a_callback_that_stopped_the_query_is_given_no_record_of_another_node() {
    let (most, one) = split(9).await;
    most.hold(3, 1);
    one.hold(9, 5);
    let client = client(&[&most, &one]).await;
    let mut policy = rounds(0);
    policy.max_concurrent_nodes = 1;
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut handle = client
        .query_foreach(&policy, PartitionFilter::all(), scan(), move |row| {
            row.expect("no node fails");
            seen.fetch_add(1, Ordering::SeqCst);
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                false
            }
        })
        .await
        .expect("the query starts");
    let ended = handle.wait().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the callback was called after it stopped the query");
    assert_eq!(most.queries().len() + one.queries().len(), 1, "a node was asked for a query that was stopped");
    assert!(ended.is_ok(), "{ended:?}");
    assert!(!handle.partition_filter().expect("the query is over").done());
}

/// A callback that panicked is not called again: not with the error that
/// ends the query, which `wait` gives, and not with a record of another
/// node. Here the nodes are asked one at a time, and the second has its turn
/// when the callback has panicked on a record of the first: it is not asked.
#[aerospike_macro::test]
async fn a_callback_that_panicked_is_not_called_again() {
    let (most, one) = split(9).await;
    most.hold(3, 1);
    one.hold(9, 5);
    let client = client(&[&most, &one]).await;
    let mut policy = rounds(0);
    policy.max_concurrent_nodes = 1;
    // Every call, with a record or with an error.
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut handle = client
        .query_foreach(&policy, PartitionFilter::all(), scan(), move |_row| {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("the callback of the test panics on its first call");
            }
            async { true }
        })
        .await
        .expect("the query starts");
    let ended = handle.wait().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the callback was called after it panicked");
    assert_eq!(most.queries().len() + one.queries().len(), 1, "a node was asked after the callback panicked");
    assert!(ended.is_err(), "a query whose callback panicked ended well");
    assert!(!handle.partition_filter().expect("the query is over").done());
}

/// The same for a callback that panics where it is awaited, not where it is
/// called.
#[aerospike_macro::test]
async fn a_callback_that_panicked_in_its_future_is_not_called_again() {
    let node = Fake::start("A1", Act::Code(0)).await;
    node.hold(3, 2).hold(7, 3);
    let client = client(&[&node]).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let mut handle = client
        .query_foreach(&rounds(2), PartitionFilter::by_range(0, 16), scan(), move |_row| {
            let first = seen.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                tokio::task::yield_now().await;
                assert!(!first, "the callback of the test panics in its first future");
                true
            }
        })
        .await
        .expect("the query starts");
    let ended = handle.wait().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1, "the callback was called after it panicked");
    assert!(ended.is_err(), "a query whose callback panicked ended well");
}

/// The same for an error: a node that refuses the query, when the callback
/// has stopped it from another node, is not told to the callback, and the
/// query its caller stopped ends without an error.
#[aerospike_macro::test]
async fn a_callback_that_stopped_the_query_is_given_no_error_of_another_node() {
    let (most, one) = split(9).await;
    most.hold(3, 1);
    one.stream(Stream::Rows(vec![Row::End(PARAMETER_ERROR)]));
    let client = client(&[&most, &one]).await;
    let (records, errors) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (seen, failed) = (records.clone(), errors.clone());
    let mut handle = client
        .query_foreach(&rounds(0), PartitionFilter::all(), scan(), move |row| {
            let stops = row.is_ok();
            if stops { &seen } else { &failed }.fetch_add(1, Ordering::SeqCst);
            async move {
                if stops {
                    // The other node has answered by the time the query is stopped.
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                }
                !stops
            }
        })
        .await
        .expect("the query starts");
    let ended = handle.wait().await;
    assert_eq!(records.load(Ordering::SeqCst), 1);
    assert_eq!(errors.load(Ordering::SeqCst), 0, "the callback was given an error after it stopped the query");
    assert!(ended.is_ok(), "{ended:?}");
    assert!(!handle.partition_filter().expect("the query is over").done());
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

/// What a node does to one request of a query.
#[derive(Clone, Copy, Debug)]
enum Trouble {
    /// It answers in full.
    None,
    /// It closes the connection after this many records.
    Cut(usize),
    /// It says that it does not serve this partition.
    Unserved(u16),
    /// It ends its answer with a timeout.
    Timeout,
}

const TROUBLES: [Trouble; 6] = [
    Trouble::None,
    Trouble::Cut(0),
    Trouble::Cut(1),
    Trouble::Cut(4),
    Trouble::Unserved(7),
    Trouble::Timeout,
];

const HELD: [(u16, u8); 5] = [(3, 1), (3, 2), (7, 1), (7, 2), (7, 3)];

fn script(node: &Fake, troubles: &[Trouble]) {
    node.forget_queries();
    for trouble in troubles {
        node.stream(match *trouble {
            Trouble::None => Stream::Held { cut: None, unavailable: Vec::new() },
            Trouble::Cut(records) => Stream::Held { cut: Some(records), unavailable: Vec::new() },
            Trouble::Unserved(partition) => Stream::Held { cut: None, unavailable: vec![partition] },
            Trouble::Timeout => Stream::Rows(vec![Row::End(TIMEOUT)]),
        });
    }
}

/// A master and a replica that hold the same records, and a client of both.
async fn two_nodes() -> (Fake, Fake, Client) {
    let (master, replica) = super::retry_steps::pair().await;
    master.hold(3, 2).hold(7, 3);
    replica.hold(3, 2).hold(7, 3);
    // One client runs every case, and most of them fail a node: the limit
    // on the errors of a node in a window would shut the nodes out.
    let policy = ClientPolicy { max_error_rate: 0, ..client_policy() };
    let client = client_with(&policy, &[&master, &replica]).await;
    (master, replica, client)
}

fn in_sequence(max_retries: usize) -> QueryPolicy {
    let mut policy = rounds(max_retries);
    policy.base_policy.replica = aerospike::Replica::Sequence;
    policy
}

/// Two nodes, each doing any of six things to each of its first two
/// requests: 1296 queries. A query that has the rounds for it gives every
/// record once and fails for nothing.
#[aerospike_macro::test]
async fn every_record_comes_once_whatever_the_nodes_do() {
    let (master, replica, client) = two_nodes().await;
    for a in TROUBLES {
        for b in TROUBLES {
            for c in TROUBLES {
                for d in TROUBLES {
                    script(&master, &[a, b]);
                    script(&replica, &[c, d]);
                    let outcome = run(&client, &in_sequence(4), PartitionFilter::by_range(0, 16)).await;
                    let case = format!("master {a:?} {b:?}, replica {c:?} {d:?}");
                    assert!(outcome.errors.is_empty(), "{case}: {:?}", outcome.errors);
                    assert_eq!(sorted(outcome.records), HELD, "{case}");
                    assert!(outcome.cursor.done(), "{case}");
                }
            }
        }
    }
}

/// The same nodes and a query without the rounds for it. It fails, and a
/// query from its cursor goes on where it stopped: every record comes once
/// over the queries it takes, and a cursor says done only when all came.
#[aerospike_macro::test]
async fn a_query_that_ran_out_of_rounds_goes_on_from_its_cursor() {
    let (master, replica, client) = two_nodes().await;
    for max_retries in [0, 1] {
        for a in TROUBLES {
            for b in TROUBLES {
                for c in TROUBLES {
                    script(&master, &[a, b]);
                    script(&replica, &[c]);
                    let case = format!("max_retries {max_retries}, master {a:?} {b:?}, replica {c:?}");
                    let mut cursor = PartitionFilter::by_range(0, 16);
                    let mut all = Vec::new();
                    let mut queries = 0;
                    while !cursor.done() {
                        let outcome = run(&client, &in_sequence(max_retries), cursor).await;
                        assert_eq!(outcome.cursor.done(), outcome.errors.is_empty(), "{case}: {:?}", outcome.errors);
                        all.extend(outcome.records);
                        cursor = outcome.cursor;
                        queries += 1;
                        assert!(queries < 8, "{case}: the queries do not end");
                    }
                    assert_eq!(sorted(all), HELD, "{case}");
                }
            }
        }
    }
}

/// The same nodes and a query with a limit, page after page: no page gives
/// more than the limit, and every record comes once over the pages.
#[aerospike_macro::test]
async fn pages_give_every_record_once_whatever_the_nodes_do() {
    let (master, replica, client) = two_nodes().await;
    for limit in [1, 2, 3] {
        for a in TROUBLES {
            for b in TROUBLES {
                for c in TROUBLES {
                    script(&master, &[a, b]);
                    script(&replica, &[c]);
                    let case = format!("limit {limit}, master {a:?} {b:?}, replica {c:?}");
                    let mut policy = in_sequence(4);
                    policy.max_records = limit;
                    let mut cursor = PartitionFilter::by_range(0, 16);
                    let mut all = Vec::new();
                    let mut pages = 0;
                    while !cursor.done() {
                        let page = run(&client, &policy, cursor).await;
                        assert!(page.errors.is_empty(), "{case}: {:?}", page.errors);
                        assert!(page.records.len() as u64 <= limit, "{case}: {:?}", page.records);
                        all.extend(page.records);
                        cursor = page.cursor;
                        pages += 1;
                        assert!(pages < 16, "{case}: the pages do not end");
                    }
                    assert_eq!(sorted(all), HELD, "{case}");
                }
            }
        }
    }
}

/// A query that gives its records to a callback, on the same nodes: every
/// record once, and it ends well.
#[aerospike_macro::test]
async fn a_callback_gets_every_record_once_whatever_the_nodes_do() {
    let (master, replica, client) = two_nodes().await;
    for a in TROUBLES {
        for b in TROUBLES {
            for c in TROUBLES {
                script(&master, &[a, b]);
                script(&replica, &[c]);
                let case = format!("master {a:?} {b:?}, replica {c:?}");
                let got = Arc::new(Mutex::new(Vec::new()));
                let seen = got.clone();
                let mut handle = client
                    .query_foreach(&in_sequence(4), PartitionFilter::by_range(0, 16), scan(), move |row| {
                        let digest = row.expect("a record").key.expect("a key").digest();
                        seen.lock().unwrap().push((u16::from_le_bytes([digest[0], digest[1]]), digest[2]));
                        async { true }
                    })
                    .await
                    .expect("the query starts");
                let ended = handle.wait().await;
                assert!(ended.is_ok(), "{case}: {ended:?}");
                assert_eq!(sorted(got.lock().unwrap().clone()), HELD, "{case}");
                assert!(handle.partition_filter().expect("the query is over").done(), "{case}");
            }
        }
    }
}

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
