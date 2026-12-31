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

//! The retry and timeout budget of a command, against nodes that fail on
//! purpose.
//!
//! Each test points a client with no tend task at fake nodes on the loopback.
//! A fake answers the tend from a table, and answers each command the way
//! the test scripted: with a result code, by closing the connection, or not
//! at all. It keeps the time of every command it received and the timeout
//! the command carried, so a test counts the tries of a call and measures
//! the pauses between them. No Aerospike server is needed.
//!
//! `aerospike-core/src/commands/retry_rules.rs` proves the decisions of the
//! retry loop; these tests check that the single-record loop and the batch
//! loop spend the budget those decisions describe.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use aerospike::{Bins, ClientPolicy, ClientResultCode, Error, ErrorKind, Replica};

// The other `*_steps` tests take the fake node from here.
pub(super) use super::fake_node::*;

/// The failed tries a call keeps the errors of (`retry_rules::MOST_FAILURES`).
const MOST_FAILURES: usize = 32;

// ---------------------------------------------------------------------------
// The retry budget
// ---------------------------------------------------------------------------

/// A command whose every try fails is tried once and then once more for each
/// retry, and the error says how many tries were made.
#[aerospike_macro::test]
async fn a_command_is_tried_once_more_than_its_retries() {
    let node = Fake::start("A1", Act::Code(DEVICE_OVERLOAD)).await;
    let client = client(&[&node]).await;
    for max_retries in [0usize, 1, 3] {
        node.forget();
        let (result, _) = put(&client, &budget(max_retries, 0, 0, 0)).await;
        let error = result.expect_err("every try fails");
        assert_eq!(node.tries(), max_retries + 1, "tries with {max_retries} retries");
        assert!(is(&error, ClientResultCode::MaxRetriesExceeded), "{error}");
        assert_eq!(error.iteration(), Some(max_retries as u32 + 1), "{error}");
    }
}

/// The same for a batch.
#[aerospike_macro::test]
async fn a_batch_is_tried_once_more_than_its_retries() {
    let node = Fake::start("A1", Act::Close).await;
    let client = client(&[&node]).await;
    for max_retries in [0usize, 1, 3] {
        node.forget();
        let (error, _) = batch(&client, &batch_budget(max_retries, 0, 0, 0)).await;
        let error = error.expect("every try fails");
        assert_eq!(node.tries(), max_retries + 1, "tries with {max_retries} retries");
        assert!(is(&error, ClientResultCode::MaxRetriesExceeded), "{error}");
        assert_eq!(error.iteration(), Some(max_retries as u32 + 1), "{error}");
    }
}

/// A command and a batch that fail once and then succeed are sent twice.
#[aerospike_macro::test]
async fn a_try_that_succeeds_ends_the_call() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    node.next(&[Act::Code(DEVICE_OVERLOAD)]);
    put(&client, &budget(5, 0, 0, 0)).await.0.expect("the second try succeeds");
    assert_eq!(node.tries(), 2);

    node.forget();
    node.then(Act::Rows(2)).next(&[Act::Close]);
    let (error, _) = batch(&client, &batch_budget(5, 0, 0, 0)).await;
    let error = error.expect("the rows are not found");
    assert_eq!(error.result_code(), 2, "{error}");
    assert_eq!(node.tries(), 2);
}

/// The largest retry count means retries until the deadline, not a call
/// that fails before its first try.
#[aerospike_macro::test]
async fn the_largest_retry_count_retries_until_the_deadline() {
    let node = Fake::start("A1", Act::Code(DEVICE_OVERLOAD)).await;
    let client = client(&[&node]).await;
    let (result, elapsed) = put(&client, &budget(usize::MAX, 300, 0, 20)).await;
    let error = result.expect_err("every try fails");
    assert!(matches!(error.kind(), ErrorKind::Timeout), "{error}");
    assert!(node.tries() > 2, "{} tries", node.tries());
    assert!(elapsed <= Duration::from_millis(300) + SLACK, "{elapsed:?}");

    node.forget();
    node.then(Act::Close);
    let (error, elapsed) = batch(&client, &batch_budget(usize::MAX, 300, 0, 20)).await;
    let error = error.expect("every try fails");
    assert!(matches!(error.kind(), ErrorKind::Timeout), "{error}");
    assert!(node.tries() > 2, "{} tries", node.tries());
    assert!(elapsed <= Duration::from_millis(300) + SLACK, "{elapsed:?}");
}

/// How many errors a cause chain holds under the error itself.
pub(super) fn causes(error: &Error) -> usize {
    std::iter::successors(error.cause(), |cause| cause.cause()).count()
}

/// A call keeps what its last tries failed with, not what every try failed
/// with: its error does not grow with the number of tries.
#[aerospike_macro::test]
async fn a_call_with_many_tries_keeps_the_failures_of_the_last_ones() {
    let node = Fake::start("A1", Act::Code(DEVICE_OVERLOAD)).await;
    // No limit on the node's errors: every try is sent.
    let policy = ClientPolicy { max_error_rate: 0, ..client_policy() };
    let client = client_with(&policy, &[&node]).await;
    let (result, _) = put(&client, &budget(300, 0, 0, 0)).await;
    let error = result.expect_err("every try fails");
    assert_eq!((node.tries(), error.iteration()), (301, Some(301)));
    assert_eq!(error.sub_errors().len(), MOST_FAILURES, "{error}");

    node.forget();
    node.then(Act::Close);
    let (error, _) = batch(&client, &batch_budget(300, 0, 0, 0)).await;
    let error = error.expect("every try fails");
    assert_eq!((node.tries(), error.iteration()), (301, Some(301)));
    assert_eq!(causes(&error), MOST_FAILURES, "{error}");
}

/// Calls that are tried until their deadline with no sleep, against a node
/// that is refused for its errors: every try fails at once, with no I/O. On a
/// runtime of one thread, the calls end at their deadline with an error like
/// any other, and a task that ticks beside them keeps ticking.
#[test]
fn tries_that_fail_at_once_leave_the_thread_to_other_tasks() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let node = Fake::start("A1", Act::Close).await;
        let policy = ClientPolicy { max_error_rate: 1, error_rate_window: 1, ..client_policy() };
        let client = client_with(&policy, &[&node]).await;
        for _ in 0..2 {
            put(&client, &budget(0, 0, 0, 0)).await.0.expect_err("the node closes");
        }
        node.forget();

        let ticks = Arc::new(AtomicUsize::new(0));
        let ticking = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(5)).await;
                ticking.fetch_add(1, Ordering::Relaxed);
            }
        });

        let (result, elapsed) = put(&client, &budget(usize::MAX, 400, 0, 0)).await;
        let error = result.expect_err("the node is refused");
        assert!(matches!(error.kind(), ErrorKind::Timeout), "{error}");
        assert!(is(&error, ClientResultCode::MaxErrorRate), "{error}");
        assert!(elapsed <= Duration::from_millis(400) + SLACK, "{elapsed:?}");
        assert!(error.sub_errors().len() <= MOST_FAILURES);
        let during_the_put = ticks.swap(0, Ordering::Relaxed);
        assert!(during_the_put >= 20, "{during_the_put} ticks in {elapsed:?}");

        let (error, elapsed) = batch(&client, &batch_budget(usize::MAX, 400, 0, 0)).await;
        let error = error.expect("the node is refused");
        assert!(matches!(error.kind(), ErrorKind::Timeout), "{error}");
        assert!(is(&error, ClientResultCode::MaxErrorRate), "{error}");
        assert!(elapsed <= Duration::from_millis(400) + SLACK, "{elapsed:?}");
        assert!(causes(&error) <= MOST_FAILURES, "{} causes", causes(&error));
        let during_the_batch = ticks.load(Ordering::Relaxed);
        assert!(during_the_batch >= 20, "{during_the_batch} ticks in {elapsed:?}");

        assert_eq!(node.tries(), 0);
        ticker.abort();
    });
}

// ---------------------------------------------------------------------------
// The first retry of a command that waited for a connection
// ---------------------------------------------------------------------------

/// A command that finds no connection in the pool waits while one is opened,
/// and the wait is none of its tries: with no retry at all it still succeeds.
#[aerospike_macro::test]
async fn a_wait_for_a_connection_spends_no_retry() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    cold(&client, &node).await;
    let accepted = node.accepted();
    put(&client, &budget(0, 0, 0, 0)).await.0.expect("the one try succeeds");
    assert_eq!((node.tries(), node.accepted()), (1, accepted + 1), "one try, on a new connection");

    cold_for_a_batch(&client, &node).await;
    let accepted = node.accepted();
    node.then(Act::Rows(2));
    let (error, _) = batch(&client, &batch_budget(0, 0, 0, 0)).await;
    assert_eq!(error.expect("the rows are not found").result_code(), 2);
    assert_eq!((node.tries(), node.accepted()), (1, accepted + 1), "one try, on a new connection");
}

/// A command that finds no connection in the pool waits while one is opened.
/// Its first retry is a retry like any other: it sleeps first.
#[aerospike_macro::test]
async fn the_first_retry_after_a_wait_for_a_connection_sleeps() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    cold(&client, &node).await;
    node.next(&[Act::Code(DEVICE_OVERLOAD), Act::Code(DEVICE_OVERLOAD)]);
    put(&client, &budget(5, 0, 0, 300)).await.0.expect("the third try succeeds");
    let pauses = node.pauses();
    assert_eq!(pauses.len(), 2);
    for pause in pauses {
        assert!(pause >= Duration::from_millis(290), "a retry came after {pause:?}");
    }
}

/// And it goes where a retry goes: a write that a node refused is sent to the
/// next replica.
#[aerospike_macro::test]
async fn the_first_retry_after_a_wait_for_a_connection_moves_to_the_next_replica() {
    let (master, replica) = pair().await;
    let client = client(&[&master, &replica]).await;
    assert_eq!(client.nodes().len(), 2);
    cold(&client, &master).await;
    master.then(Act::Code(DEVICE_OVERLOAD));
    let mut policy = budget(1, 0, 0, 0);
    policy.base_policy.replica = Replica::Sequence;
    put(&client, &policy).await.0.expect("the replica takes the write");
    assert_eq!((master.tries(), replica.tries()), (1, 1));
}

// ---------------------------------------------------------------------------
// The deadline
// ---------------------------------------------------------------------------

/// A call with a total timeout returns by it, whatever the node does, and no
/// read waits longer than the socket timeout.
#[aerospike_macro::test]
async fn a_call_returns_by_its_total_timeout() {
    let node = Fake::start("A1", Act::Stall).await;
    let client = client(&[&node]).await;
    for (socket, retries, most_tries) in [(0u32, 0usize, 1usize), (0, 10, 1), (1000, 10, 1), (100, 10, 4)] {
        node.forget();
        let (result, elapsed) = put(&client, &budget(retries, 350, socket, 0)).await;
        let error = result.expect_err("the node never answers");
        assert!(error.is_client_timeout() || is(&error, ClientResultCode::MaxRetriesExceeded), "{error}");
        assert!(elapsed <= Duration::from_millis(350) + SLACK, "socket {socket}: {elapsed:?}");
        assert!(node.tries() <= most_tries, "socket {socket}: {} tries", node.tries());
        if socket == 100 {
            assert!(node.tries() >= 3, "{} tries", node.tries());
            for pause in node.pauses() {
                assert!(pause <= Duration::from_millis(100) + SLACK, "a read waited {pause:?}");
            }
        } else if retries > 0 {
            assert!(elapsed >= Duration::from_millis(330), "socket {socket}: {elapsed:?}");
        }

        node.forget();
        let (error, elapsed) = batch(&client, &batch_budget(retries, 350, socket, 0)).await;
        let error = error.expect("the node never answers");
        assert!(error.is_client_timeout() || is(&error, ClientResultCode::MaxRetriesExceeded), "{error}");
        assert!(elapsed <= Duration::from_millis(350) + SLACK, "batch, socket {socket}: {elapsed:?}");
        assert!(node.tries() <= most_tries, "batch, socket {socket}: {} tries", node.tries());
    }
}

/// The time a call has left bounds its reads too: a second try that starts
/// late in the call does not wait a whole socket timeout.
#[aerospike_macro::test]
async fn a_read_of_a_late_try_ends_at_the_deadline() {
    let node = Fake::start("A1", Act::Stall).await;
    let client = client(&[&node]).await;
    let (result, elapsed) = put(&client, &budget(10, 400, 350, 0)).await;
    result.expect_err("the node never answers");
    assert_eq!(node.tries(), 2);
    assert!(elapsed <= Duration::from_millis(400) + SLACK, "{elapsed:?}");
    assert!(elapsed >= Duration::from_millis(390), "{elapsed:?}");

    node.forget();
    let (error, elapsed) = batch(&client, &batch_budget(10, 400, 350, 0)).await;
    error.expect("the node never answers");
    assert_eq!(node.tries(), 2);
    assert!(elapsed <= Duration::from_millis(400) + SLACK, "{elapsed:?}");
    assert!(elapsed >= Duration::from_millis(390), "{elapsed:?}");
}

/// An answer comes in more than one read: its head, and then its body. The
/// time the call has left bounds them together, not each on its own. Here
/// the head of the answer to a read comes after 300 ms of the 400 the call
/// has, and the body never: the call ends at 400 ms, not at 700.
#[aerospike_macro::test]
async fn the_reads_of_one_answer_end_at_the_deadline_together() {
    // A record with 20 bytes after its header: the head is read first (the
    // 8 bytes of the message and the 22 of the header), then the rest.
    let mut record = header(0, 0, 0);
    record.extend_from_slice(&[0u8; 20]);
    let answer = framed(&record);
    for socket in [0u32, 350, 5000] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = client(&[&node]).await;
        node.pieces(&[
            Piece::Wait(300),
            Piece::Bytes(answer[..30].to_vec()),
            Piece::Wait(3000),
            Piece::Bytes(answer[30..].to_vec()),
        ]);
        let mut read = aerospike::ReadPolicy::default();
        read.base_policy.max_retries = 0;
        read.base_policy.total_timeout = 400;
        read.base_policy.socket_timeout = socket;
        let start = Instant::now();
        let error = client.get(&read, &key(), Bins::All).await.expect_err("the body never comes");
        let elapsed = start.elapsed();
        assert!(error.is_client_timeout(), "socket {socket}: {error}");
        assert!(elapsed <= Duration::from_millis(400) + SLACK, "socket {socket}: {elapsed:?}");
        assert!(elapsed >= Duration::from_millis(390), "socket {socket}: {elapsed:?}");
    }
}

/// A call with no total timeout ends with its retries, each read waiting
/// the socket timeout.
#[aerospike_macro::test]
async fn a_call_with_no_deadline_ends_with_its_retries() {
    let node = Fake::start("A1", Act::Stall).await;
    let client = client(&[&node]).await;
    let (result, elapsed) = put(&client, &budget(2, 0, 80, 0)).await;
    let error = result.expect_err("the node never answers");
    assert!(is(&error, ClientResultCode::MaxRetriesExceeded), "{error}");
    assert_eq!(node.tries(), 3);
    assert!(elapsed <= Duration::from_millis(240) + SLACK, "{elapsed:?}");

    node.forget();
    let (error, elapsed) = batch(&client, &batch_budget(2, 0, 80, 0)).await;
    let error = error.expect("the node never answers");
    assert!(is(&error, ClientResultCode::MaxRetriesExceeded), "{error}");
    assert_eq!(node.tries(), 3);
    assert!(elapsed <= Duration::from_millis(240) + SLACK, "{elapsed:?}");
}

/// A sleep that would end after the deadline is not started: the call ends
/// at once, as timed out, and says what its last try failed with.
#[aerospike_macro::test]
async fn no_sleep_is_started_that_would_end_after_the_deadline() {
    let node = Fake::start("A1", Act::Code(DEVICE_OVERLOAD)).await;
    let client = client(&[&node]).await;
    let (result, elapsed) = put(&client, &budget(5, 800, 0, 5000)).await;
    let error = result.expect_err("every try fails");
    assert!(matches!(error.kind(), ErrorKind::Timeout), "{error}");
    assert_eq!(node.tries(), 1);
    assert!(elapsed <= Duration::from_millis(400), "{elapsed:?}");
    assert_eq!(error.iteration(), Some(1), "{error}");
    assert_eq!(error.message(), Some("Command timed out after 1 tries"));

    node.forget();
    node.then(Act::Close);
    let (error, elapsed) = batch(&client, &batch_budget(5, 800, 0, 5000)).await;
    let error = error.expect("every try fails");
    assert!(matches!(error.kind(), ErrorKind::Timeout), "{error}");
    assert_eq!(node.tries(), 1);
    assert!(elapsed <= Duration::from_millis(400), "{elapsed:?}");
    assert_eq!(error.iteration(), Some(1), "{error}");
}

/// A batch that runs out of time while a node is silent says how many tries
/// it made and what the last one failed with, as a single command does.
#[aerospike_macro::test]
async fn a_call_that_runs_out_of_time_says_what_its_tries_failed_with() {
    let node = Fake::start("A1", Act::Stall).await;
    let client = client(&[&node]).await;
    let (result, _) = put(&client, &budget(10, 350, 100, 0)).await;
    let error = result.expect_err("the node never answers");
    assert!(error.iteration().is_some_and(|tries| tries >= 3), "{error}: {:?}", error.iteration());

    node.forget();
    let (error, _) = batch(&client, &batch_budget(10, 350, 100, 0)).await;
    let error = error.expect("the node never answers");
    assert!(error.iteration().is_some_and(|tries| tries >= 3), "{error}: {:?}", error.iteration());
    assert!(error.cause().is_some(), "{error} names no cause");
}

/// The sleep between two tries starts at the policy's and grows by its
/// multiplier.
#[aerospike_macro::test]
async fn the_sleep_between_tries_grows_by_the_multiplier() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    put(&client, &budget(0, 0, 0, 0)).await.0.expect("the pool is warm after this");

    node.forget();
    node.then(Act::Code(DEVICE_OVERLOAD));
    let mut policy = budget(3, 0, 0, 60);
    policy.base_policy.sleep_multiplier = 2.0;
    put(&client, &policy).await.0.expect_err("every try fails");
    let pauses = node.pauses();
    assert_eq!(pauses.len(), 3);
    for (pause, sleep) in pauses.iter().zip([60u64, 120, 240]) {
        let sleep = Duration::from_millis(sleep);
        assert!(*pause >= sleep - Duration::from_millis(5) && *pause <= sleep + SLACK, "{pause:?} for {sleep:?}");
    }

    node.forget();
    node.then(Act::Close);
    let mut policy = batch_budget(3, 0, 0, 60);
    policy.base_policy.sleep_multiplier = 2.0;
    batch(&client, &policy).await.0.expect("every try fails");
    let pauses = node.pauses();
    assert_eq!(pauses.len(), 3);
    for (pause, sleep) in pauses.iter().zip([60u64, 120, 240]) {
        let sleep = Duration::from_millis(sleep);
        assert!(*pause >= sleep - Duration::from_millis(5) && *pause <= sleep + SLACK, "{pause:?} for {sleep:?}");
    }
}

// ---------------------------------------------------------------------------
// What the server is told
// ---------------------------------------------------------------------------

/// Every try carries the smaller of the socket and the total timeout when
/// the call has a total timeout, and none when it has not.
#[aerospike_macro::test]
async fn every_try_carries_the_timeout_of_the_policy() {
    let node = Fake::start("A1", Act::Code(DEVICE_OVERLOAD)).await;
    let client = client(&[&node]).await;
    for (socket, total, sent) in [(0u32, 0u32, 0u32), (100, 0, 0), (0, 700, 700), (200, 700, 200), (900, 700, 700)] {
        node.forget();
        node.then(Act::Code(DEVICE_OVERLOAD));
        put(&client, &budget(2, total, socket, 0)).await.0.expect_err("every try fails");
        let seen = node.seen();
        assert_eq!(seen.len(), 3);
        for command in seen {
            assert_eq!(command.timeout, sent, "socket {socket}, total {total}");
        }

        node.forget();
        node.then(Act::Close);
        batch(&client, &batch_budget(2, total, socket, 0)).await.0.expect("every try fails");
        let seen = node.seen();
        assert_eq!(seen.len(), 3);
        for command in seen {
            assert_eq!(command.timeout, sent, "batch, socket {socket}, total {total}");
        }
    }
}

// ---------------------------------------------------------------------------
// The circuit breaker
// ---------------------------------------------------------------------------

/// A node over its error limit is sent nothing, a refusal is not one more
/// error, and the node is asked again once the window has ended.
#[aerospike_macro::test]
async fn a_node_over_its_error_limit_is_sent_nothing_until_the_window_ends() {
    let node = Fake::start("A1", Act::Close).await;
    let policy = ClientPolicy { max_error_rate: 2, error_rate_window: 1, ..client_policy() };
    let client = client_with(&policy, &[&node]).await;
    let errors = || client.nodes()[0].error_rate_count();

    for sent in 1..=3 {
        put(&client, &budget(0, 0, 0, 0)).await.0.expect_err("the node closes");
        assert_eq!((node.tries(), errors()), (sent, sent));
    }

    // Over the limit: a single command and a batch are refused, with retries
    // too, and nothing is counted.
    let (result, _) = put(&client, &budget(3, 0, 0, 0)).await;
    let error = result.expect_err("the node is refused");
    assert!(is(&error, ClientResultCode::MaxErrorRate), "{error}");
    let (error, _) = batch(&client, &batch_budget(3, 0, 0, 0)).await;
    assert!(is(&error.expect("the node is refused"), ClientResultCode::MaxErrorRate));
    assert_eq!((node.tries(), errors()), (3, 3));

    client.tend_once().await.expect("the tend returns");
    assert_eq!(errors(), 0);
    node.then(Act::Code(0));
    put(&client, &budget(0, 0, 0, 0)).await.0.expect("the node is asked again");
    assert_eq!(node.tries(), 4);
}
