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

//! What a call leaves behind when its future is dropped before it is over:
//! a caller that puts a timeout of its own around a call, or that selects
//! between a call and something else, drops the future of the call.
//!
//! The fake nodes are the ones of `retry_steps`. No Aerospike server is
//! needed.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use aerospike::operations;
use aerospike::{
    as_bin, as_key, AbortStatus, AdminPolicy, BatchOperation, BatchPolicy, BatchReadPolicy, BatchWritePolicy,
    Bins, Client, ClientResultCode, CommitStatus, Concurrency, Key, ReadPolicy, ResultCode, Txn,
    TxnRollPolicy, TxnState, TxnVerifyPolicy, WritePolicy,
};

use super::retry_steps::{
    batch_budget, budget, client, client_policy, framed, halves, header, is, Act, Fake, Piece,
    Reply,
};

/// Runs `call` for this long and drops it. Panics when the call ends first.
async fn dropped_after<T>(millis: u64, call: impl Future<Output = T>) {
    assert!(
        tokio::time::timeout(Duration::from_millis(millis), call).await.is_err(),
        "the call ended before it was dropped"
    );
}

fn key(id: i64) -> Key {
    as_key!("test", "drop", id)
}

/// A transaction and a write policy that carries it, with no retry and a
/// long timeout: the call is dropped long before it gives up.
fn begin() -> (Arc<Txn>, WritePolicy) {
    let txn = Arc::new(Txn::new());
    let mut write = budget(0, 5000, 5000, 0);
    write.base_policy.txn = Some(txn.clone());
    (txn, write)
}

fn once() -> (TxnVerifyPolicy, TxnRollPolicy) {
    let mut batch = BatchPolicy::default();
    batch.base_policy.max_retries = 0;
    batch.base_policy.total_timeout = 5000;
    batch.base_policy.socket_timeout = 5000;
    (TxnVerifyPolicy { batch_policy: batch.clone() }, TxnRollPolicy { batch_policy: batch })
}

/// A write of a transaction that was sent and whose future is dropped before
/// the answer may have been made: the commit rolls it forward and the abort
/// rolls it back, as they do for a write that timed out, and the transaction
/// is not closed over it.
#[aerospike_macro::test]
async fn a_write_dropped_before_its_answer_is_settled_with_its_transaction() {
    for committed in [true, false] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = client(&[&node]).await;
        let (txn, write) = begin();

        // The key is registered, the write is sent and never answered.
        node.next(&[Act::Deadline, Act::Stall]);
        dropped_after(300, client.put(&write, &key(1), &[as_bin!("a", 1)])).await;
        assert_eq!(node.kinds(), ["add-keys", "write"]);
        assert!(txn.write_in_doubt(), "the transaction was not told of the write");
        assert!(txn.write_exists_for_key(&key(1)), "the write is not one of the transaction");

        node.forget();
        let (verify, roll) = once();
        if committed {
            client.commit_with_policies(&verify, &roll, &txn).await.expect("the steps are answered");
            assert_eq!(node.kinds(), ["mark", "roll-forward"]);
        } else {
            client.abort_with_policy(&roll, &txn).await.expect("the steps are answered");
            assert_eq!(node.kinds(), ["roll-back"]);
        }
    }
}

/// A commit or an abort that is dropped in the middle of its roll, or whose
/// roll fails, has not finished: the records it did not reach stay locked
/// until the transaction expires on the server. The same call made again
/// finishes the roll and closes the monitor; made once more, it has nothing
/// left to do.
#[aerospike_macro::test]
async fn an_end_that_did_not_finish_its_roll_is_finished_by_the_next() {
    for (committed, dropped) in [(true, true), (true, false), (false, true), (false, false)] {
        let case = format!("committed {committed}, dropped {dropped}");
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = client(&[&node]).await;
        let (txn, write) = begin();
        node.next(&[Act::Deadline, Act::Code(0)]);
        client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect("the write is answered");
        node.forget();

        let (verify, roll) = once();
        let roll_step = if dropped { Act::Stall } else { Act::Close };
        if committed {
            node.next(&[Act::Code(0), roll_step]);
            if dropped {
                dropped_after(300, client.commit_with_policies(&verify, &roll, &txn)).await;
            } else {
                client.commit_with_policies(&verify, &roll, &txn).await.expect_err("the roll failed");
            }
            assert_eq!(node.kinds(), ["mark", "roll-forward"], "{case}");
            assert_eq!(txn.state(), TxnState::Committed, "{case}");
        } else {
            node.next(&[roll_step]);
            if dropped {
                dropped_after(300, client.abort_with_policy(&roll, &txn)).await;
            } else {
                let status = client.abort_with_policy(&roll, &txn).await.expect("an abort reports by its status");
                assert_eq!(status, AbortStatus::RollBackAbandoned, "{case}");
            }
            assert_eq!(node.kinds(), ["roll-back"], "{case}");
            assert_eq!(txn.state(), TxnState::Aborted, "{case}");
        }

        // A roll that failed with its request sent left a write in doubt,
        // and the monitor of such a transaction is never closed by the
        // client. A dropped roll told the transaction nothing.
        let closes: &[&str] = if dropped { &["close"] } else { &[] };
        node.forget();
        if committed {
            let status = client.commit_with_policies(&verify, &roll, &txn).await.expect("the roll is answered");
            assert_eq!(status, CommitStatus::AlreadyCommitted, "{case}");
            assert_eq!(node.kinds(), [&["roll-forward"], closes].concat(), "{case}");
        } else {
            let status = client.abort_with_policy(&roll, &txn).await.expect("the roll is answered");
            assert_eq!(status, AbortStatus::AlreadyAborted, "{case}");
            assert_eq!(node.kinds(), [&["roll-back"], closes].concat(), "{case}");
        }

        node.forget();
        if committed {
            let status = client.commit_with_policies(&verify, &roll, &txn).await.expect("nothing to do");
            assert_eq!(status, CommitStatus::AlreadyCommitted, "{case}");
        } else {
            let status = client.abort_with_policy(&roll, &txn).await.expect("nothing to do");
            assert_eq!(status, AbortStatus::AlreadyAborted, "{case}");
        }
        assert!(node.kinds().is_empty(), "{case}: {:?}", node.kinds());
    }
}

/// The first write of a transaction registers its key in the monitor record,
/// which makes that record. When the call is dropped, or gives up, with that
/// command sent and not answered, the server may have made the record: the
/// commit and the abort close it, they do not leave it to expire.
#[aerospike_macro::test]
async fn a_monitor_that_may_have_been_made_is_closed_with_its_transaction() {
    for (dropped, committed) in [(true, true), (true, false), (false, true), (false, false)] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = client(&[&node]).await;
        let (txn, mut write) = begin();

        node.next(&[Act::Stall]);
        if dropped {
            dropped_after(300, client.put(&write, &key(1), &[as_bin!("a", 1)])).await;
        } else {
            write.base_policy.total_timeout = 300;
            write.base_policy.socket_timeout = 300;
            let err = client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect_err("never answered");
            assert!(err.in_doubt(), "{err:?}");
        }
        assert_eq!(node.kinds(), ["add-keys"]);
        assert!(!txn.monitor_exists(), "nothing said the monitor is there");

        node.forget();
        let (verify, roll) = once();
        if committed {
            client.commit_with_policies(&verify, &roll, &txn).await.expect("the steps are answered");
        } else {
            client.abort_with_policy(&roll, &txn).await.expect("the steps are answered");
        }
        assert_eq!(node.kinds(), ["close"], "dropped {dropped}, committed {committed}");
    }

    // A transaction that sent nothing has no monitor to close.
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let (txn, _write) = begin();
    client.abort(&txn).await.expect("nothing to do");
    assert!(node.kinds().is_empty(), "{:?}", node.kinds());
}

/// A commit whose future is dropped while the mark is on its way: the server
/// may have the mark, so the transaction can only be committed again. An
/// abort is refused.
#[aerospike_macro::test]
async fn a_commit_dropped_at_its_mark_can_only_be_committed_again() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let (txn, write) = begin();
    node.next(&[Act::Deadline, Act::Code(0)]);
    client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect("the write is answered");
    node.forget();

    let (verify, roll) = once();
    node.next(&[Act::Stall]);
    dropped_after(300, client.commit_with_policies(&verify, &roll, &txn)).await;
    assert_eq!(node.kinds(), ["mark"]);
    assert_eq!(txn.state(), TxnState::CommitFailed);
    assert!(txn.in_doubt());

    node.forget();
    let refused = client.abort_with_policy(&roll, &txn).await.expect_err("an abort after a mark in doubt");
    assert!(is(&refused, ClientResultCode::TxnFailed), "{refused:?}");
    assert!(node.kinds().is_empty(), "{:?}", node.kinds());

    client.commit_with_policies(&verify, &roll, &txn).await.expect("the commit is tried again");
    assert_eq!(node.kinds(), ["mark", "roll-forward", "close"]);
    assert_eq!(txn.state(), TxnState::Committed);
}

/// Drops a batch of writes of a transaction before its nodes answered, and
/// commits the transaction: every write that was sent is settled with it,
/// and nothing of the batch is still running.
async fn settled_after_its_drop(concurrency: Concurrency) {
    let (even, odd) = halves().await;
    let client = client(&[&even, &odd]).await;
    let txn = Arc::new(Txn::new());
    let mut policy = batch_budget(0, 5000, 5000, 0);
    policy.concurrency = concurrency;
    policy.base_policy.txn = Some(txn.clone());

    // The keys are registered, the batch is sent and never answered.
    for node in [&even, &odd] {
        node.then(Act::Deadline);
        node.batch(&[Reply::Stall]);
    }
    let write = BatchWritePolicy::default();
    let bin = as_bin!("a", 1);
    let keys: Vec<Key> = (1..=8).map(key).collect();
    let mut ops: Vec<BatchOperation> = keys
        .iter()
        .map(|key| BatchOperation::write(&write, key.clone(), vec![operations::put(&bin)]))
        .collect();
    dropped_after(300, client.batch(&policy, &mut ops)).await;
    assert!(even.batch_rows().len() == 1 && odd.batch_rows().len() == 1, "{concurrency:?}");

    // Nothing of the batch is left to run beside a commit.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.metrics().connections_in_use, 0, "{concurrency:?}: the batch is still running");
    assert!(txn.write_in_doubt(), "{concurrency:?}: the transaction was not told of the writes");
    for key in &keys {
        assert!(txn.write_exists_for_key(key), "{concurrency:?}: {key:?} is not a write of the transaction");
    }

    for node in [&even, &odd] {
        node.forget();
        node.then(Act::Found);
    }
    let (verify, roll) = once();
    client.commit_with_policies(&verify, &roll, &txn).await.expect("the steps are answered");
    let mut kinds = [even.kinds(), odd.kinds()].concat();
    kinds.sort_unstable();
    assert_eq!(kinds, ["batch", "batch", "mark"], "{concurrency:?}");
}

/// A batch of writes in a transaction whose future is dropped before its
/// nodes answered: the transaction is told of every write that was sent,
/// and its commit rolls them forward.
#[aerospike_macro::test]
async fn a_batch_dropped_before_its_answers_is_settled_with_its_transaction() {
    settled_after_its_drop(Concurrency::Sequential).await;
}

/// The same with the nodes asked at once, each from a task of its own: the
/// tasks stop with the batch, and no connection is left in use.
#[aerospike_macro::test]
async fn a_batch_asked_at_once_stops_when_it_is_dropped() {
    settled_after_its_drop(Concurrency::Parallel).await;
}

/// A caller that drops a batch asked at once and ends the transaction in the
/// same breath, with no wait between the two: the tasks of the batch are
/// told to stop and have not stopped yet. The commit and the abort wait for
/// them, they are not refused for commands the caller no longer has.
#[aerospike_macro::test]
async fn a_transaction_is_ended_at_once_after_its_batch_was_dropped() {
    for committed in [true, false] {
        // The race is short: many tries, each on new nodes.
        for round in 0..10 {
            let case = format!("committed {committed}, round {round}");
            let (even, odd) = halves().await;
            let client = client(&[&even, &odd]).await;
            let txn = Arc::new(Txn::new());
            let mut policy = batch_budget(0, 5000, 5000, 0);
            policy.concurrency = Concurrency::Parallel;
            policy.base_policy.txn = Some(txn.clone());
            for node in [&even, &odd] {
                node.then(Act::Deadline);
                node.batch(&[Reply::Stall]);
            }
            let write = BatchWritePolicy::default();
            let bin = as_bin!("a", 1);
            let mut ops: Vec<BatchOperation> = (1..=8)
                .map(|id| BatchOperation::write(&write, key(id), vec![operations::put(&bin)]))
                .collect();
            let (verify, roll) = once();

            dropped_after(300, client.batch(&policy, &mut ops)).await;
            for node in [&even, &odd] {
                node.forget();
                node.then(Act::Found);
            }
            if committed {
                client.commit_with_policies(&verify, &roll, &txn).await.unwrap_or_else(|e| panic!("{case}: {e}"));
                assert_eq!(txn.state(), TxnState::Committed, "{case}");
            } else {
                client.abort_with_policy(&roll, &txn).await.unwrap_or_else(|e| panic!("{case}: {e}"));
                assert_eq!(txn.state(), TxnState::Aborted, "{case}");
            }
        }
    }
}

/// A batch of writes in a transaction that ran to its end leaves no doubt
/// behind when it is over: what is told to the transaction for a batch that
/// is dropped is not told for one that was answered.
#[aerospike_macro::test]
async fn a_batch_that_was_answered_leaves_no_doubt() {
    // With a deadline of its own and without one.
    for (concurrency, total) in [Concurrency::Sequential, Concurrency::Parallel].into_iter().flat_map(|c| [(c, 5000), (c, 0)]) {
        let (even, odd) = halves().await;
        let client = client(&[&even, &odd]).await;
        let txn = Arc::new(Txn::new());
        let mut policy = batch_budget(0, total, 5000, 0);
        policy.concurrency = concurrency;
        policy.base_policy.txn = Some(txn.clone());
        for node in [&even, &odd] {
            node.then(Act::Found).then(Act::Found);
        }
        let write = BatchWritePolicy::default();
        let bin = as_bin!("a", 1);
        let mut ops: Vec<BatchOperation> = (1..=8)
            .map(|id| BatchOperation::write(&write, key(id), vec![operations::put(&bin)]))
            .collect();
        client.batch(&policy, &mut ops).await.expect("the nodes answer");
        assert!(ops.iter().all(|op| op.error().is_none()), "{concurrency:?}");
        drop(ops);
        assert!(!txn.write_in_doubt(), "{concurrency:?}, {total}: a write that was answered is in doubt");
    }
}

/// A client that is dropped without `close` leaves nothing running: its
/// tend stops asking the nodes.
#[aerospike_macro::test]
async fn a_client_that_is_dropped_stops_tending() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = Client::new(&client_policy(), &vec![node.host()]).await.expect("the node answers");
    tokio::time::sleep(Duration::from_millis(600)).await;
    let while_alive = node.asked("").len();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(node.asked("").len() > while_alive, "the client does not tend");

    drop(client);
    // A tend that was running ends; no other one starts.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let after_the_drop = node.asked("").len();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(node.asked("").len(), after_the_drop, "the tend of a dropped client goes on");
}

/// Two holders of a client that close it at the same time: both calls
/// return, the tend stops, and a command made after that fails at once
/// with no request to any node.
#[aerospike_macro::test]
async fn a_client_closed_twice_at_once_is_closed_once() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = Arc::new(Client::new(&client_policy(), &vec![node.host()]).await.expect("the node answers"));
    let other = client.clone();
    let (first, second) = tokio::join!(client.close(), other.close());
    first.expect("the first close");
    second.expect("the second close");
    // A close whose future is dropped at once leaves nothing behind either.
    dropped_after(0, async {
        client.close().await.expect("closed already");
        std::future::pending::<()>().await;
    })
    .await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    let after_the_close = node.asked("").len();
    let write = budget(0, 2000, 2000, 0);
    let started = std::time::Instant::now();
    client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect_err("the client is closed");
    assert!(started.elapsed() < Duration::from_millis(500), "the command waited for a closed client");
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert_eq!(node.asked("").len(), after_the_close, "a closed client asks a node");
    assert!(node.kinds().is_empty(), "a closed client sent a command");
}

/// Closes that meet the tend at many moments of its cycle, alone, two at
/// once, after a close that was dropped, and with the tend held in a
/// question to its node. Whenever a close returns, the tend has ended: the
/// list of nodes is empty, which is the last thing the tend does, and the
/// node is not asked again.
#[aerospike_macro::test]
async fn a_close_returns_when_the_tend_has_ended_whenever_it_comes() {
    let mut policy = client_policy();
    policy.timeout = 300;
    for round in 0..20_u64 {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = Arc::new(Client::new(&policy, &vec![node.host()]).await.expect("the node answers"));
        if round % 3 == 2 {
            // The next question of the tend is not answered: it is given 300 ms.
            node.info_pieces(&[Piece::Wait(1)]);
        }
        tokio::time::sleep(Duration::from_millis(round * 37 % 300)).await;

        let other = client.clone();
        match round % 4 {
            0 => {
                let (first, second) = tokio::join!(client.close(), other.close());
                first.expect("the first close");
                second.expect("the second close");
            }
            1 => {
                // Dropped after a moment, when it has not ended by then.
                let _ = tokio::time::timeout(Duration::from_millis(round % 6), other.close()).await;
                client.close().await.expect("the close after a dropped one");
            }
            2 => {
                let first = tokio::spawn(async move { other.close().await });
                client.close().await.expect("the second close");
                assert!(client.nodes().is_empty(), "round {round}: the tend ran when the second close returned");
                first.await.unwrap().expect("the first close");
            }
            _ => {
                let _ = tokio::time::timeout(Duration::from_millis(round % 6), other.close()).await;
                let (first, second) = tokio::join!(client.close(), other.close());
                first.expect("the first close");
                second.expect("the second close");
            }
        }

        assert!(client.nodes().is_empty(), "round {round}: the tend ran when the close returned");
        let asked = node.asked("").len();
        // Two tend intervals.
        tokio::time::sleep(Duration::from_millis(550)).await;
        assert_eq!(node.asked("").len(), asked, "round {round}: the node is asked after the close");
    }
}

/// A call whose future is dropped where no runtime runs (kept after its
/// runtime was left, dropped by a plain thread) does not panic: its
/// connection is closed.
#[test]
fn a_call_dropped_outside_a_runtime_does_not_panic() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (node, client) = runtime.block_on(async {
        let node = Fake::start("A1", Act::Stall).await;
        let client = client(&[&node]).await;
        (node, client)
    });
    // A connection that is not answered in time is given a second for its
    // late answer: the client reads that in a task of its own.
    let mut policy = budget(0, 5000, 5000, 0);
    policy.base_policy.timeout_delay = 1000;
    let key = key(1);
    let bins = [as_bin!("a", 1)];
    let mut call = Box::pin(client.put(&policy, &key, &bins));
    runtime.block_on(async {
        dropped_after(300, &mut call).await;
    });
    assert_eq!(node.kinds(), ["write"]);
    drop(call);
    runtime.block_on(async {
        assert_eq!(client.metrics().connections_in_use, 0, "the connection is not closed");
    });
}

// ---------------------------------------------------------------------------
// The late answer of a call that timed out
// ---------------------------------------------------------------------------

/// A batch that timed out with the head of a message cut: the bytes the
/// client has of that head are not enough to find the end of the answer, so
/// the connection is not used again. The next command gets its own answer.
#[aerospike_macro::test]
async fn a_batch_cut_in_the_head_of_a_message_does_not_leave_its_connection() {
    // The second message of the answer is 304 bytes long. Inside it, record
    // bytes that read as a message of 22 bytes with the end mark, for a
    // reader that took the message for 48 bytes long.
    let mut second = vec![0u8; 304];
    second[48..56].copy_from_slice(&[2, 3, 0, 0, 0, 0, 0, 22]);
    second[56..78].copy_from_slice(&header(0, 1, 0));
    // What is left reads as the answer to a read: a record of generation 7.
    let mut record = header(0, 0, 0);
    record[6..10].copy_from_slice(&7u32.to_be_bytes());
    let record = framed(&record);
    second[78..78 + record.len()].copy_from_slice(&record);
    let head = framed(&second)[..8].to_vec();

    // The read of the head ends at its own timeout, or is dropped with the
    // batch at the deadline of the batch.
    for (cut, socket_timeout) in (1..8).flat_map(|cut| [(cut, 300), (cut, 5000)]) {
        let node = Fake::start("A1", Act::Code(2)).await;
        let client = client(&[&node]).await;
        // A read first: its answer leaves the head of a message in the
        // buffer of the connection, where a reader that looks for the head
        // of the batch message finds bytes that pass for one.
        let mut read = ReadPolicy::default();
        read.base_policy.max_retries = 0;
        client.get(&read, &key(9), Bins::All).await.expect_err("the node has no such record");
        let mut first = framed(&header(0, 0, 0));
        first.extend_from_slice(&head[..cut]);
        let mut rest = head[cut..].to_vec();
        rest.extend_from_slice(&second[..78]);
        node.pieces(&[
            Piece::Bytes(first),
            Piece::Wait(600),
            Piece::Bytes(rest),
            Piece::Wait(600),
            Piece::Bytes(second[78..].to_vec()),
        ]);

        // The answer is late: the batch gives up, and its connection is
        // given two seconds to get the rest of the answer.
        let mut policy = batch_budget(0, 300, socket_timeout, 0);
        policy.base_policy.timeout_delay = 2000;
        let read = BatchReadPolicy::default();
        let mut ops: Vec<BatchOperation> =
            (1..=2).map(|id| BatchOperation::read(&read, key(id), Bins::All)).collect();
        client.batch(&policy, &mut ops).await.expect_err("the answer is late");

        tokio::time::sleep(Duration::from_millis(600)).await;
        let mut read = ReadPolicy::default();
        read.base_policy.max_retries = 0;
        read.base_policy.total_timeout = 2000;
        read.base_policy.socket_timeout = 2000;
        let answer = client.get(&read, &key(3), Bins::All).await;
        let error = answer.expect_err("the node has no such record");
        assert_eq!(
            error.server_result_code(),
            Some(ResultCode::KeyNotFoundError),
            "cut after {cut} byte(s), socket timeout {socket_timeout}: {error:?}"
        );
    }
}

/// A close that finds another close at work waits for it: when it returns,
/// the tend of the client has ended, as it has for the first. The same
/// holds for a close that follows one whose future was dropped.
#[aerospike_macro::test]
async fn a_second_close_returns_when_the_client_is_closed() {
    for dropped in [false, true] {
        let node = Fake::start("A1", Act::Code(0)).await;
        let client = Arc::new(Client::new(&client_policy(), &vec![node.host()]).await.expect("the node answers"));
        // The next question of the tend is not answered: the tend is held in
        // it for the time the client gives an info command. The client tends
        // every 250 ms and gives an info command 1000 ms.
        node.info_pieces(&[Piece::Wait(1)]);
        tokio::time::sleep(Duration::from_millis(400)).await;

        let other = client.clone();
        let first = if dropped {
            dropped_after(50, other.close()).await;
            None
        } else {
            let first = tokio::spawn(async move { other.close().await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert!(!first.is_finished(), "the tend was not held");
            Some(first)
        };
        assert_eq!(client.nodes().len(), 1, "dropped {dropped}");
        client.close().await.expect("the second close");
        // The tend empties the list of nodes as the last thing it does.
        assert!(client.nodes().is_empty(), "dropped {dropped}: the tend was running when the second close returned");
        if let Some(first) = first {
            first.await.unwrap().expect("the first close");
        }
    }
}

/// An info command whose future is dropped in the middle of its answer, on
/// a connection that an earlier command had given a `timeout_delay`: the
/// delay was that command's. The connection is not taken for one that can
/// be read to its end, and the next command gets its own answer.
#[aerospike_macro::test]
async fn an_info_command_that_is_dropped_does_not_leave_its_connection() {
    let node = Fake::start("A1", Act::Code(0)).await;
    let client = client(&[&node]).await;
    let mut write = budget(0, 1000, 1000, 0);
    write.base_policy.timeout_delay = 2000;
    client.put(&write, &key(1), &[as_bin!("a", 1)]).await.expect("the write is answered");

    // The answer to the info command: its body reads as the answer to a
    // read, a record of generation 7.
    let mut record = header(0, 0, 0);
    record[6..10].copy_from_slice(&7u32.to_be_bytes());
    let body = framed(&record);
    let mut head = vec![2, 1];
    head.extend_from_slice(&(body.len() as u64).to_be_bytes()[2..8]);
    node.info_pieces(&[
        Piece::Bytes(head[..4].to_vec()),
        Piece::Wait(500),
        Piece::Bytes(head[4..].to_vec()),
        Piece::Wait(500),
        Piece::Bytes(body),
    ]);
    node.then(Act::Code(2));
    let nodes = client.nodes();
    dropped_after(200, nodes[0].info(&AdminPolicy::default(), &["build"])).await;

    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut read = ReadPolicy::default();
    read.base_policy.max_retries = 0;
    read.base_policy.total_timeout = 2000;
    read.base_policy.socket_timeout = 2000;
    let error = client.get(&read, &key(3), Bins::All).await.expect_err("the node has no such record");
    assert_eq!(error.server_result_code(), Some(ResultCode::KeyNotFoundError), "{error:?}");
}

/// A read whose future is dropped in the middle of the head of its answer:
/// the connection is read on from the byte the read had reached, to the end
/// of that answer, and the next command gets its own answer.
#[aerospike_macro::test]
async fn a_read_dropped_in_the_head_of_its_answer_does_not_leave_its_connection() {
    // The answer: a record of generation 1 with 41 bytes of bins. Its last
    // 30 bytes read as the answer to a read, a record of generation 7.
    let mut record = header(0, 0, 0);
    record[6..10].copy_from_slice(&7u32.to_be_bytes());
    let mut body = header(0, 0, 0);
    body[6..10].copy_from_slice(&1u32.to_be_bytes());
    body.extend_from_slice(&[0u8; 11]);
    body.extend_from_slice(&framed(&record));
    let answer = framed(&body);
    assert_eq!(answer.len(), 71);

    for cut in 1..30 {
        let node = Fake::start("A1", Act::Code(2)).await;
        let client = client(&[&node]).await;
        node.pieces(&[
            Piece::Bytes(answer[..cut].to_vec()),
            Piece::Wait(500),
            Piece::Bytes(answer[cut..41].to_vec()),
            Piece::Wait(500),
            Piece::Bytes(answer[41..].to_vec()),
        ]);
        let mut read = ReadPolicy::default();
        read.base_policy.max_retries = 0;
        read.base_policy.total_timeout = 5000;
        read.base_policy.socket_timeout = 5000;
        read.base_policy.timeout_delay = 2000;
        dropped_after(200, client.get(&read, &key(1), Bins::All)).await;

        tokio::time::sleep(Duration::from_millis(500)).await;
        read.base_policy.timeout_delay = 0;
        let error = client.get(&read, &key(3), Bins::All).await.expect_err("the node has no such record");
        assert_eq!(
            error.server_result_code(),
            Some(ResultCode::KeyNotFoundError),
            "cut after {cut} byte(s): {error:?}"
        );
    }
}

/// The late answer of a call is waited for during `timeout_delay`, and no
/// longer: an answer that keeps coming message by message does not hold the
/// place of its connection in the pool beyond that.
#[aerospike_macro::test]
async fn a_late_answer_is_waited_for_no_longer_than_the_delay() {
    let node = Fake::start("A1", Act::Code(2)).await;
    let client = client(&[&node]).await;
    // One message every 250 ms for four seconds, none of them the last.
    let mut pieces = Vec::new();
    for _ in 0..16 {
        pieces.push(Piece::Wait(250));
        pieces.push(Piece::Bytes(framed(&header(0, 0, 0))));
    }
    node.pieces(&pieces);

    let mut policy = batch_budget(0, 200, 200, 0);
    policy.base_policy.timeout_delay = 1000;
    let read = BatchReadPolicy::default();
    let mut ops: Vec<BatchOperation> =
        (1..=2).map(|id| BatchOperation::read(&read, key(id), Bins::All)).collect();
    client.batch(&policy, &mut ops).await.expect_err("the answer is late");
    let nodes = client.nodes();
    assert_eq!(nodes[0].pool_gauges().recovering, 1, "the late answer is not waited for");

    tokio::time::sleep(Duration::from_millis(1300)).await;
    let gauges = nodes[0].pool_gauges();
    assert_eq!((gauges.recovering, gauges.total), (0, 0), "the late answer is still waited for");
}

/// A batch that gave up before its answer came, and whose answer then comes
/// whole within the delay: the connection is read to the end of that answer
/// and is used again, with no new connection for the next command.
#[aerospike_macro::test]
async fn a_late_answer_that_comes_whole_gives_the_connection_back() {
    let node = Fake::start("A1", Act::Code(2)).await;
    let client = client(&[&node]).await;
    // Two rows in one message, a row in the next, and the end mark in its own.
    let mut rows = header(0, 0, 0);
    rows.extend_from_slice(&header(0, 0, 1));
    node.pieces(&[
        Piece::Wait(400),
        Piece::Bytes(framed(&rows)),
        Piece::Wait(100),
        Piece::Bytes(framed(&header(2, 0, 2))),
        Piece::Bytes(framed(&header(0, 1, 0))),
    ]);

    let mut policy = batch_budget(0, 200, 200, 0);
    policy.base_policy.timeout_delay = 2000;
    let read = BatchReadPolicy::default();
    let mut ops: Vec<BatchOperation> =
        (1..=3).map(|id| BatchOperation::read(&read, key(id), Bins::All)).collect();
    client.batch(&policy, &mut ops).await.expect_err("the answer is late");
    let nodes = client.nodes();
    assert_eq!(nodes[0].pool_gauges().recovering, 1, "the late answer is not waited for");

    tokio::time::sleep(Duration::from_millis(600)).await;
    let gauges = nodes[0].pool_gauges();
    assert_eq!((gauges.recovering, gauges.total, gauges.in_pool), (0, 1, 1), "the connection is lost");
    let accepted = node.accepted();
    let mut read = ReadPolicy::default();
    read.base_policy.max_retries = 0;
    let error = client.get(&read, &key(4), Bins::All).await.expect_err("the node has no such record");
    assert_eq!(error.server_result_code(), Some(ResultCode::KeyNotFoundError), "{error:?}");
    assert_eq!(node.accepted(), accepted, "the command went on a new connection");
}

// ---------------------------------------------------------------------------
// A query whose stream is dropped
// ---------------------------------------------------------------------------

/// A caller takes one record of a query and drops the stream, with far
/// more records to come than the queue holds. The query ends: it lets go
/// of the record set, and with it of the tasks that read the nodes and of
/// their connections. (The task of the query held the record set, and the
/// record set holds both ends of its queue, so a stream dropped without
/// `close` left the queue open with nobody reading it: the tasks waited
/// for room in it for the life of the process.)
#[aerospike_macro::test]
async fn a_query_whose_stream_is_dropped_ends() {
    use aerospike::{PartitionFilter, QueryPolicy, Statement};
    use futures::StreamExt;

    let node = Fake::start("A1", Act::Code(0)).await;
    for partition in 0..64 {
        node.hold(partition, 200);
    }
    let client = client(&[&node]).await;
    let mut policy = QueryPolicy::default();
    policy.base_policy.max_retries = 0;
    policy.record_queue_size = 64;
    let recordset = client
        .query(&policy, PartitionFilter::all(), Statement::new("test", "s", Bins::All))
        .await
        .expect("the query starts");
    let held = Arc::downgrade(&recordset);
    let mut stream = recordset.into_stream();
    stream.next().await.expect("a record").expect("a record");
    drop(stream);

    let node_of_client = client.nodes()[0].clone();
    let idle = || {
        let gauges = node_of_client.pool_gauges();
        gauges.total == gauges.in_pool
    };
    for _ in 0..40 {
        if held.strong_count() == 0 && idle() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(held.strong_count(), 0, "the query still runs, with nobody to read it");
    assert!(idle(), "the query still holds a connection: {:?}", node_of_client.pool_gauges());
}

// ---------------------------------------------------------------------------
// A client that is dropped while it connects
// ---------------------------------------------------------------------------

/// `Client::new` whose future is dropped while it waits for the first
/// answer of its seed leaves nothing behind. The tends that find the
/// cluster run on a task of their own and go on to their end, which the
/// client's timeout bounds; after that the node is not asked again and no
/// connection to it is opened.
#[aerospike_macro::test]
async fn a_client_dropped_while_it_connects_leaves_nothing_behind() {
    let node = Fake::start("A1", Act::Code(0)).await;
    // The first question is not answered: the client gives it 1000 ms.
    node.info_pieces(&[Piece::Wait(1)]);
    dropped_after(100, Client::new(&client_policy(), &vec![node.host()])).await;

    tokio::time::sleep(Duration::from_millis(2500)).await;
    let (asked, accepted) = (node.asked("").len(), node.accepted());
    // Four tend intervals of a client that was left running.
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(node.asked("").len(), asked, "the node is still asked: {:?}", node.asked(""));
    assert_eq!(node.accepted(), accepted, "connections are still opened");
}
